pub mod ack_queue;
pub mod downstream;
pub mod extent;
pub mod metrics;
pub mod producer_state;
pub mod s3;
pub mod s3_codec;
pub mod s3_flusher;
pub mod s3_reader;
pub mod store;
pub mod stream;
pub mod stream_manager_client;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::config::{ExtentNodeConfig, resolve_advertise_ip};
use common::types::{Epoch, HealReplicaAction, StreamId};
use log::info;
use rpc::frame::Frame;
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, interval};

use crate::downstream::DownstreamPool;
use crate::metrics::{
    NodeMetricLabels, OtlpMetricsHandle, ResourceSampler, init_otlp_metrics,
    spawn_prometheus_server_on_listener, spawn_prometheus_server_with_readiness,
};
use crate::s3::S3Client;
use crate::s3_flusher::FlushRequest;
use crate::store::{ExtentNodeStore, ExtentUpdate};
use crate::stream_manager_client::{StreamManagerClient, StreamManagerClientConfig};
use server::RequestHandler;

const MAX_HEALS_PER_TICK: usize = 4;
const MAX_URGENT_HEALS_PER_BATCH: usize = 16;
const MAX_HEAL_BACKOFF: Duration = Duration::from_secs(60);

/// A running ExtentNode with lifecycle management.
///
/// Created via [`ExtentNode::start`], which binds the listener, spawns all background
/// tasks, and returns a handle. Call [`ExtentNode::stop`] for graceful shutdown.
pub struct ExtentNode {
    /// The address this ExtentNode is listening on.
    addr: SocketAddr,
    /// Optional Prometheus/health HTTP listener address (when `metrics_port > 0`).
    metrics_addr: Option<SocketAddr>,
    /// Shared extent store (used on graceful shutdown to reconcile unflushed sealed extents).
    store: Arc<ExtentNodeStore>,
    /// Shutdown signal sender — stops accept loop and periodic tick task first.
    shutdown_tx: broadcast::Sender<()>,
    /// JoinHandles for accept loop and periodic tick task.
    task_handles: Vec<JoinHandle<()>>,
    /// Dedicated shutdown trigger for the S3 flusher drain phase.
    flusher_shutdown_tx: Option<oneshot::Sender<Option<Instant>>>,
    /// JoinHandle for the S3 flusher task (drained before StreamManagerClient disconnects).
    flusher_handle: Option<JoinHandle<()>>,
    /// RAII client managing the StreamManager connection lifecycle.
    /// Sends Disconnect on drop; call `stop()` for guaranteed delivery.
    stream_manager_client: StreamManagerClient,
    /// Downstream connection pool — needs explicit shutdown to abort reader tasks.
    downstream: Arc<DownstreamPool>,
    /// Optional OTLP/HTTP metrics provider flushed on graceful shutdown.
    otlp_metrics: Option<OtlpMetricsHandle>,
    /// Timeout for `SIGTERM` self-isolation (`IsolateNode` RPC) before closing ingress.
    shutdown_isolate_timeout: Duration,
    /// Timeout for draining S3 flushes during graceful shutdown (`SIGTERM`).
    shutdown_flush_timeout: Duration,
}

/// Optional pre-bound TCP listeners passed to [`ExtentNode::start_with_listeners`].
#[derive(Default)]
pub struct ExtentNodeListeners {
    pub rpc: Option<TcpListener>,
    pub metrics: Option<TcpListener>,
}

impl ExtentNode {
    /// Query available and total system memory via sysinfo.
    pub(crate) fn get_memory_info() -> (u64, u64) {
        use sysinfo::System;
        let mut sys = System::new();
        sys.refresh_memory();
        (sys.available_memory(), sys.total_memory())
    }

    /// Start the ExtentNode.
    ///
    /// 1. Bind the listener and determine the actual bound address.
    /// 2. Create ExtentNodeStore and DownstreamPool (direct TCP, no channels).
    /// 3. Spawn the StreamManagerClient (heartbeat lifecycle with RAII Disconnect).
    /// 4. Spawn the accept loop.
    ///
    /// Returns an `ExtentNode` handle for lifecycle management.
    pub async fn start(config: ExtentNodeConfig) -> Self {
        Self::start_with_listeners(config, ExtentNodeListeners::default()).await
    }

    /// Start the ExtentNode using optional pre-bound TCP listeners (avoids bind-drop-rebind races).
    pub async fn start_with_listeners(
        mut config: ExtentNodeConfig,
        listeners: ExtentNodeListeners,
    ) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        let mut task_handles = Vec::new();

        // Query cloud IMDS only when `cloud_vendor` is explicitly configured
        // (`"aws"`, `"gcp"`, `"azure"`, `"aliyun"`, `"tencentcloud"`).
        if !config.cloud_vendor.trim().is_empty() {
            match config.cloud_vendor.parse::<cloud_metadata::CloudVendor>() {
                Ok(vendor) => {
                    let detector = cloud_metadata::MetadataDetector::new();
                    match detector.detect_for_vendor(vendor).await {
                        Ok(spec) => {
                            info!(
                                "detected cloud host spec: vendor={} instance_id={} type={} az={} pricing={:?} cpu={:?} mem={:?} nic_in={:?} nic_out={:?} disks={}",
                                spec.vendor,
                                spec.instance_id,
                                spec.instance_type,
                                spec.availability_zone,
                                spec.pricing_model,
                                spec.cpu_cores,
                                spec.memory_total_bytes,
                                spec.nic_ingress_bytes_per_sec,
                                spec.nic_egress_bytes_per_sec,
                                spec.disks.len(),
                            );
                            if config.availability_zone.is_empty()
                                && !spec.availability_zone.is_empty()
                            {
                                config.availability_zone = spec.availability_zone.clone();
                            }
                            if config.placement_group.is_empty()
                                && let Some(ref pg) = spec.placement_group
                            {
                                config.placement_group = pg.clone();
                            }
                            if config.nic_bandwidth_bytes_per_sec == 0
                                && let Some(bw) = spec.nic_bandwidth_bytes_per_sec()
                            {
                                config.nic_bandwidth_bytes_per_sec = bw;
                            }
                            if config.schedule_ingest_bytes_per_sec == 0
                                && let Some(ing) = spec.nic_ingress_bytes_per_sec
                            {
                                config.schedule_ingest_bytes_per_sec = ing;
                            }
                            if config.schedule_outbound_bytes_per_sec == 0
                                && let Some(eg) = spec.nic_egress_bytes_per_sec
                            {
                                config.schedule_outbound_bytes_per_sec = eg;
                            }
                        }
                        Err(e) => {
                            log::warn!(
                                "cloud IMDS detection for vendor '{vendor}' failed (continuing with local config): {e}"
                            );
                        }
                    }
                }
                Err(e) => {
                    log::warn!("ignoring invalid cloud_vendor config: {e}");
                }
            }
        }

        // Bind listener and resolve the OS-assigned address (especially when port 0 is used).
        let listener = match listeners.rpc {
            Some(l) => l,
            None => TcpListener::bind(&config.listen_addr())
                .await
                .expect("failed to bind ExtentNode listener"),
        };
        let local_addr = listener
            .local_addr()
            .expect("failed to get ExtentNode local address");
        info!("ExtentNode server bound on {local_addr}");

        // Warm up quanta's global hardware-counter calibration before serving traffic.
        let _ = quanta::Instant::now();

        // Create store first (OnceLock for downstream breaks circular dep).
        let mut store_inner = ExtentNodeStore::new();
        store_inner.set_replication_timeout(Duration::from_millis(config.replication_timeout_ms));
        store_inner.set_max_memory_bytes(config.max_memory_bytes);
        let nic_bw = if config.nic_bandwidth_bytes_per_sec > 0 {
            config.nic_bandwidth_bytes_per_sec
        } else {
            cloud_metadata::local::detect_nic_bandwidth_bytes_per_sec().unwrap_or(0)
        };
        store_inner.set_schedule_resource_limits(
            nic_bw,
            config.schedule_ingest_bytes_per_sec,
            config.schedule_outbound_bytes_per_sec,
        );
        store_inner
            .set_idle_shrink_threshold(Duration::from_secs(config.idle_shrink_threshold_secs));
        store_inner.set_flush_interval(Duration::from_secs(config.flush_interval_secs));
        store_inner.set_flushed_cache_ttl(Duration::from_secs(config.flushed_cache_ttl_secs));
        store_inner.set_backpressure_failover_grace(Duration::from_secs(
            config.backpressure_failover_grace_secs,
        ));
        store_inner.set_producer_id_expiration_ms(config.producer_id_expiration_ms);
        store_inner
            .metrics
            .latency
            .set_level(common::stats::StatsLevel::from_str_lossy(
                &config.stats_level,
            ));
        store_inner
            .metrics
            .latency
            .set_slow_threshold_us(config.slow_append_threshold_us);

        // Wire up the extent update channel for autonomous extent creation
        // and periodic progress reporting. The receiver is passed to
        // StreamManagerClient which sends UPDATE_EXTENT frames on a
        // dedicated connection, separate from heartbeats.
        let (update_tx, update_rx) = mpsc::channel::<ExtentUpdate>(1024);
        if !config.stream_manager_addrs.is_empty() {
            store_inner.set_update_tx(update_tx);
        }

        // Initialize S3 client eagerly (async: reads ~/.aws/config and ~/.aws/credentials).
        // Returns None if s3_bucket is empty (S3 flush disabled).
        // Only wire flush_tx when S3 is actually configured so flush_rx is never
        // dropped while flush_tx remains Some(closed_sender).
        let s3_setup = if let Some(s3_client) = S3Client::new(&config.object_storage).await {
            let (flush_tx, flush_rx) = mpsc::channel::<FlushRequest>(1024);
            store_inner.set_flush_tx(flush_tx);
            Some((Arc::new(s3_client), flush_rx))
        } else {
            None
        };

        let store = Arc::new(store_inner);
        store.bind_self_arc();

        // Open and replay the local `io_uring` ring-buffer journal (if configured)
        // BEFORE spawning StreamManagerClient (`Connect`) or accepting client TCP
        // traffic so recovered `JournalS3` epochs are immediately visible to Phase 1
        // `SealExtentNodePrepare` probes on restart.
        let recovered_journal_streams = if !config.journal_path.is_empty() {
            let (reclaim_tx, mut reclaim_rx) =
                mpsc::channel::<(StreamId, common::types::ExtentId)>(1024);
            store.set_reclaim_tx(reclaim_tx);
            let reclaim_store = Arc::clone(&store);
            let mut reclaim_shutdown = shutdown_tx.subscribe();
            task_handles.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        Some((sid, eid)) = reclaim_rx.recv() => {
                            reclaim_store.handle_journal_reclaim(sid, eid).await;
                        }
                        _ = reclaim_shutdown.recv() => break,
                        else => break,
                    }
                }
            }));

            let jcfg = journal::JournalConfig {
                path: std::path::PathBuf::from(&config.journal_path),
                size_bytes: config.journal_size_bytes,
                io_depth: config.journal_io_depth,
                max_batch_bytes: config.journal_max_batch_bytes,
                direct_io: config.journal_direct_io,
                ..journal::JournalConfig::default()
            };
            let sink = Arc::new(crate::store::ExtentNodeJournalSink::new(&store));
            let (engine, batches) = journal::JournalEngine::open_and_replay(jcfg, sink)
                .unwrap_or_else(|e| {
                    panic!(
                        "failed to open ExtentNode journal at '{}': {e}",
                        config.journal_path
                    )
                });
            info!(
                "local JournalS3 ring buffer initialized at {} (direct_io={}, replayed_batches={})",
                config.journal_path,
                engine.is_direct_io(),
                batches.len()
            );
            store.set_journal(Arc::new(engine));
            store.apply_replayed_journal_batches(&batches)
        } else {
            Vec::new()
        };

        // Create DownstreamPool with back-reference to store (for inline watermark processing).
        let downstream = Arc::new(DownstreamPool::with_conns_per_peer(
            Arc::clone(&store),
            config.downstream_conns_per_peer,
        ));
        // Wire pool into store.
        store.set_downstream(Arc::clone(&downstream));

        let (flusher_shutdown_tx, flusher_handle) = if let Some((s3_client, flush_rx)) = s3_setup {
            store.set_s3_client(Arc::clone(&s3_client));

            // Spawn the background S3 flusher task with a dedicated graceful-drain channel
            // so SIGTERM finishes in-flight uploads and drains queued requests within
            // `shutdown_flush_timeout_secs` before disconnecting from StreamManager.
            let flusher_store = Arc::clone(&store);
            let (flusher_tx, flusher_rx) = oneshot::channel();
            let shutdown_timeout = Duration::from_secs(config.shutdown_flush_timeout_secs);
            let flush_concurrency = config.object_storage.s3_flush_concurrency;
            let handle = tokio::spawn(async move {
                crate::s3_flusher::run(
                    s3_client,
                    flusher_store,
                    flush_rx,
                    flusher_rx,
                    shutdown_timeout,
                    flush_concurrency,
                )
                .await;
            });
            (Some(flusher_tx), Some(handle))
        } else {
            (None, None)
        };

        // Resolve advertise_addr: auto-detect IP if bind_ip is 0.0.0.0 and advertise_ip not set.
        // If port was 0 (OS-assigned), use the actual bound port instead.
        let effective_port = if config.port == 0 {
            local_addr.port()
        } else {
            config.port
        };
        let effective_ip = resolve_advertise_ip(&config.bind_ip, &config.advertise_ip);
        let advertise_addr = format!("{effective_ip}:{effective_port}");

        // Resolve node_id: use config value if set, otherwise fall back to advertise_addr.
        let node_id = if config.node_id.is_empty() {
            advertise_addr.clone()
        } else {
            config.node_id.clone()
        };

        // Spawn StreamManagerClient (RAII: sends Disconnect when dropped).
        // Manages two connections: heartbeat (dedicated) and extent updates (dedicated).
        let stream_manager_client = StreamManagerClient::spawn(
            Arc::clone(&store),
            StreamManagerClientConfig {
                node_id: node_id.clone(),
                advertise_addr,
                availability_zone: config.availability_zone.clone(),
                placement_group: config.placement_group.clone(),
                stream_manager_addrs: config.stream_manager_addrs.clone(),
                heartbeat_interval_ms: config.heartbeat_interval_ms,
                rpc_connect_timeout: Duration::from_millis(config.connect_timeout_ms),
                rpc_request_timeout: Duration::from_millis(config.request_timeout_ms),
            },
            update_rx,
        );

        if !recovered_journal_streams.is_empty() && !config.stream_manager_addrs.is_empty() {
            let rec_store = Arc::clone(&store);
            let rec_sm_addrs = config.stream_manager_addrs.clone();
            let rec_shutdown = shutdown_tx.subscribe();
            task_handles.push(tokio::spawn(async move {
                ExtentNodeStore::reconcile_recovered_journal_streams(
                    rec_store,
                    rec_sm_addrs,
                    recovered_journal_streams,
                    rec_shutdown,
                )
                .await;
            }));
        }

        // Initialize resource metrics exporters (Prometheus /metrics + OTLP/HTTP push).
        let metric_labels = NodeMetricLabels {
            node_id,
            availability_zone: config.availability_zone.clone(),
            placement_group: config.placement_group.clone(),
        };
        let resource_sampler = Arc::new(ResourceSampler::new());
        let metrics_addr = if let Some(metrics_listener) = listeners.metrics {
            match spawn_prometheus_server_on_listener(
                metrics_listener,
                Arc::clone(&store),
                Arc::clone(&resource_sampler),
                metric_labels.clone(),
                config.stream_manager_health_addrs.clone(),
                shutdown_tx.subscribe(),
            ) {
                Ok((bound_addr, handle)) => {
                    task_handles.push(handle);
                    Some(bound_addr)
                }
                Err(e) => {
                    log::warn!("failed to inspect pre-bound Prometheus metrics listener: {e}");
                    None
                }
            }
        } else if config.metrics_port > 0 {
            let metrics_bind = format!("{}:{}", config.bind_ip, config.metrics_port);
            match spawn_prometheus_server_with_readiness(
                &metrics_bind,
                Arc::clone(&store),
                Arc::clone(&resource_sampler),
                metric_labels.clone(),
                config.stream_manager_health_addrs.clone(),
                shutdown_tx.subscribe(),
            )
            .await
            {
                Ok((bound_addr, handle)) => {
                    task_handles.push(handle);
                    Some(bound_addr)
                }
                Err(e) => {
                    log::warn!("failed to bind Prometheus metrics server on {metrics_bind}: {e}");
                    None
                }
            }
        } else {
            None
        };
        let otlp_metrics = init_otlp_metrics(
            &config.otlp_metrics_endpoint,
            config.metrics_export_interval_secs,
            Arc::clone(&store),
            resource_sampler,
            &metric_labels,
        );

        // Keep cross-stream reclamation independent of ACK deadlines and idle TTLs.
        if store.arena_budget.max_bytes() != 0 {
            let reclaim_store = Arc::clone(&store);
            let mut shutdown = shutdown_tx.subscribe();
            task_handles.push(tokio::spawn(async move {
                let mut timer = interval(Duration::from_millis(500));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = shutdown.recv() => break,
                        _ = timer.tick() => reclaim_store.reclaim_spares().await,
                    }
                }
            }));
        }

        // Spawn idle-shrink task: injects system tick appends for idle streams.
        // Tick frames flow through the normal handle_append path, participating
        // in leader election and using the same seal-and-create machinery.
        let tick_store = Arc::clone(&store);
        let mut tick_shutdown = shutdown_tx.subscribe();
        let tick_interval_ms = config.heartbeat_interval_ms; // Same cadence as heartbeats
        let ack_sweep_ms = (config.replication_timeout_ms / 2).clamp(25, 100);
        task_handles.push(tokio::spawn(async move {
            let mut ticker = interval(Duration::from_millis(tick_interval_ms as u64));
            let mut ack_sweeper = interval(Duration::from_millis(ack_sweep_ms));
            loop {
                tokio::select! {
                    _ = ack_sweeper.tick() => {
                        // Sweep replication timeouts promptly (~25-100ms) instead of
                        // waiting up to `heartbeat_interval_ms` (5s).
                        tick_store.expire_pending_acks();
                    }
                    _ = ticker.tick() => {
                        // Re-enqueue any sealed S3 extents whose initial flush try_send
                        // was dropped due to transient channel backpressure (Finding 13).
                        tick_store.reconcile_unflushed_extents();
                        // Reclaim flushed S3 extents past `flushed_cache_ttl_secs` on idle streams.
                        tick_store.evict_expired_flushed_extents().await;
                        // Snapshot (StreamId, Epoch) pairs — lightweight read-only scan.
                        let streams = tick_store.stream_epochs();
                        for (stream_id, epoch) in streams {
                            let tick_frame = Frame::system_tick(stream_id, epoch);
                            tick_store.handle_frame(tick_frame, None).await;
                        }
                    }
                    _ = tick_shutdown.recv() => {
                        info!("idle-shrink task received shutdown signal");
                        break;
                    }
                }
            }
        }));

        // Spawn proactive Secondary healing sweeper (`HealReplica`, 0x1D).
        // Handles both:
        // - Periodic minority-Secondary stall sweeps on `RF >= 3` (`secondary_heal_grace_secs`).
        // - Immediate urgent quorum-loss heals on `RF = 2` (when downstream reconnect
        //   fails after a peer crash or when `replication_timeout` expires a PendingAck).
        // Runs on its own task so SM RPC latency never delays `ack_sweeper` or
        // `system_tick`. Uses per-stream exponential backoff and bounded concurrency.
        if config.secondary_heal_grace_secs > 0 && !config.stream_manager_addrs.is_empty() {
            let (urgent_heal_tx, mut urgent_heal_rx) =
                tokio::sync::mpsc::channel::<store::UrgentHealEvent>(256);
            store.set_urgent_heal_tx(urgent_heal_tx);

            let heal_store = Arc::clone(&store);
            let heal_sm_session = stream_manager_client.session();
            let heal_rpc_timeout =
                Duration::from_millis(config.request_timeout_ms).max(Duration::from_secs(2));
            let heal_grace = Duration::from_secs(config.secondary_heal_grace_secs);
            // Sweep at half the grace period (`grace_secs * 1000 / 2 = grace_secs * 500` ms)
            // so detection latency stays close to `grace`, clamped to `[200ms, 1000ms]` (L4).
            let heal_poll_interval =
                Duration::from_millis((config.secondary_heal_grace_secs * 500).clamp(200, 1000));
            let initial_backoff = heal_grace.min(Duration::from_secs(5));
            let mut heal_shutdown = shutdown_tx.subscribe();
            task_handles.push(tokio::spawn(async move {
                let mut sweeper = interval(heal_poll_interval);
                let mut backoff_map: HashMap<StreamId, (Epoch, Instant, Duration)> = HashMap::new();

                loop {
                    let (candidates, max_batch) = tokio::select! {
                        biased;
                        _ = heal_shutdown.recv() => {
                            info!("secondary heal sweeper received shutdown signal");
                            break;
                        }
                        Some(first) = urgent_heal_rx.recv() => {
                            let mut events = vec![first];
                            while let Ok(ev) = urgent_heal_rx.try_recv() {
                                events.push(ev);
                            }
                            let mut seen = std::collections::HashSet::new();
                            let mut expanded = Vec::new();
                            for ev in events {
                                match ev {
                                    store::UrgentHealEvent::PeerConnectFailed { secondary_addr } => {
                                        for (sid, ep, addrs) in
                                            heal_store.rf2_primary_streams_for_secondary(&secondary_addr)
                                        {
                                            if seen.insert((sid, ep)) {
                                                expanded.push((sid, ep, addrs));
                                            }
                                        }
                                    }
                                    store::UrgentHealEvent::QuorumTimeout {
                                        stream_id,
                                        epoch,
                                        secondary_addrs,
                                    } => {
                                        if seen.insert((stream_id, epoch)) {
                                            expanded.push((stream_id, epoch, secondary_addrs));
                                        }
                                    }
                                }
                            }
                            (expanded, MAX_URGENT_HEALS_PER_BATCH)
                        }
                        _ = sweeper.tick() => {
                            // Prune backoff entries ONLY when `prev_epoch` is fenced
                            // (`SealExtentNodePrepare`/`Commit` or `SkippedStaleEpoch`)
                            // or the stream is no longer a local Primary at `prev_epoch`.
                            // Do NOT clear on an empty stall tick so flapping stalls on
                            // the same epoch still escalate toward `MAX_HEAL_BACKOFF` (H2).
                            backoff_map.retain(|sid, (ep, _, _)| {
                                !heal_store.is_epoch_sealed(*sid, *ep)
                                    && heal_store.primary_replica_at(*sid, *ep).is_some()
                            });

                            (
                                heal_store.detect_stalled_secondary_streams(heal_grace),
                                MAX_HEALS_PER_TICK,
                            )
                        }
                    };

                    if candidates.is_empty() {
                        continue;
                    }

                    // Always prune fenced/superseded backoff entries before dispatching.
                    backoff_map.retain(|sid, (ep, _, _)| {
                        !heal_store.is_epoch_sealed(*sid, *ep)
                            && heal_store.primary_replica_at(*sid, *ep).is_some()
                    });

                    let now = Instant::now();
                    let mut to_dispatch = Vec::new();
                    for (stream_id, epoch, stalled_addrs) in candidates {
                        if to_dispatch.len() >= max_batch {
                            break;
                        }
                        if heal_store.is_epoch_sealed(stream_id, epoch)
                            || heal_store.primary_replica_at(stream_id, epoch).is_none()
                        {
                            continue;
                        }
                        if let Some(&(prev_epoch, next_allowed, _)) = backoff_map.get(&stream_id)
                            && prev_epoch == epoch
                            && now < next_allowed
                        {
                            continue;
                        }
                        to_dispatch.push((stream_id, epoch, stalled_addrs));
                    }

                    if to_dispatch.is_empty() {
                        continue;
                    }

                    let futs = to_dispatch.into_iter().map(|(stream_id, epoch, stalled_addrs)| {
                        let heal_store = Arc::clone(&heal_store);
                        let heal_sm_session = Arc::clone(&heal_sm_session);
                        async move {
                            heal_store
                                .metrics
                                .secondary_heals_triggered_total
                                .fetch_add(1, Ordering::Relaxed);
                            let outcome = heal_sm_session
                                .heal_replica(
                                    stream_id,
                                    epoch,
                                    stalled_addrs.clone(),
                                    heal_rpc_timeout,
                                )
                                .await;
                            (stream_id, epoch, stalled_addrs, outcome)
                        }
                    });
                    let outcomes = futures_util::future::join_all(futs).await;
                    let after = Instant::now();

                    for (stream_id, epoch, stalled_addrs, outcome) in outcomes {
                        match outcome {
                            Some((new_epoch, HealReplicaAction::Healed)) => {
                                heal_store
                                    .metrics
                                    .secondary_heals_ok_total
                                    .fetch_add(1, Ordering::Relaxed);
                                info!(
                                    "proactive secondary heal succeeded: stream={} epoch={} -> {} (stalled={:?})",
                                    stream_id, epoch, new_epoch, stalled_addrs
                                );
                                // Hold a short backoff on the old epoch until the
                                // new epoch's `RegisterExtent` lands locally (which
                                // changes `epoch` and invalidates this entry).
                                backoff_map.insert(
                                    stream_id,
                                    (epoch, after + initial_backoff, initial_backoff),
                                );
                            }
                            Some((
                                new_epoch,
                                HealReplicaAction::SkippedStaleEpoch,
                            )) => {
                                if new_epoch.0 > epoch.0 {
                                    // SM authoritatively confirmed `epoch` is superseded
                                    // (e.g., after a network partition where this EN
                                    // missed Phase 1/2 seal RPCs while marked Dead).
                                    // Fence `epoch` and deactivate its `ack_queue` now
                                    // so zombie writes fail fast and `heal_sweeper`
                                    // stops polling permanently without leaking state.
                                    info!(
                                        "proactive secondary heal: SM confirmed stale epoch {} (current={}) for stream {}; fencing stale epoch locally",
                                        epoch, new_epoch, stream_id
                                    );
                                    heal_store.fence_stale_epoch(stream_id, epoch).await;
                                    backoff_map.remove(&stream_id);
                                } else {
                                    let next_backoff = match backoff_map.get(&stream_id) {
                                        Some(&(prev_epoch, _, prev_backoff))
                                            if prev_epoch == epoch =>
                                        {
                                            (prev_backoff * 2).min(MAX_HEAL_BACKOFF)
                                        }
                                        _ => initial_backoff,
                                    };
                                    backoff_map.insert(
                                        stream_id,
                                        (epoch, after + next_backoff, next_backoff),
                                    );
                                }
                            }
                            Some((_, HealReplicaAction::SkippedNoSpare)) | None => {
                                let next_backoff = match backoff_map.get(&stream_id) {
                                    Some(&(prev_epoch, _, prev_backoff)) if prev_epoch == epoch => {
                                        (prev_backoff * 2).min(MAX_HEAL_BACKOFF)
                                    }
                                    _ => initial_backoff,
                                };
                                backoff_map.insert(
                                    stream_id,
                                    (epoch, after + next_backoff, next_backoff),
                                );
                            }
                        }
                    }
                }
            }));
        }

        // Spawn accept loop (plain tokio::spawn — worker pinning is handled
        // at the runtime level via on_thread_start core affinity).
        let server_shutdown = shutdown_tx.subscribe();
        let server_store = Arc::clone(&store);
        let active_conns = Arc::clone(&store.metrics.active_tcp_connections);
        task_handles.push(tokio::spawn(async move {
            server::Server::builder("ExtentNode")
                .listener(listener)
                .handler(server_store)
                .deferred(true)
                .active_connections(active_conns)
                .shutdown(server_shutdown)
                .build()
                .run()
                .await;
        }));

        ExtentNode {
            addr: local_addr,
            metrics_addr,
            store,
            shutdown_tx,
            task_handles,
            flusher_shutdown_tx,
            flusher_handle,
            stream_manager_client,
            downstream,
            otlp_metrics,
            shutdown_isolate_timeout: Duration::from_secs(config.shutdown_isolate_timeout_secs),
            shutdown_flush_timeout: Duration::from_secs(config.shutdown_flush_timeout_secs),
        }
    }

    /// The address this ExtentNode is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The Prometheus/health HTTP server address, if enabled (`metrics_port > 0`).
    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Access the underlying [`ExtentNodeStore`] (diagnostics and tests).
    pub fn store(&self) -> &Arc<ExtentNodeStore> {
        &self.store
    }

    /// Gracefully stop the ExtentNode:
    /// 1. Declaratively self-isolate via a single `IsolateNode(Panic)` RPC to
    ///    StreamManager while TCP ingress is STILL serving Phase 1/2 seal RPCs,
    ///    then watch `DescribeNode` until `NodeController` clears all blocking
    ///    active extents (`!detail.has_blocking_active_extents()`, retrying
    ///    transient `DescribeNode` errors/timeouts until `shutdown_isolate_timeout`).
    /// 2. Atomically reject new Phase 1 `SealExtentNodePrepare` RPCs and await any
    ///    admitted Prepares and in-flight Phase 2 `SealExtentNodeCommit` RPCs.
    /// 3. Stop the TCP accept loop, health server, and periodic tick task.
    /// 4. Local durability fallback (when SM was unreachable or skipped Phase 2):
    ///    seal remaining standalone `RF = 1` S3 active extents, seal remaining
    ///    `RF >= 2` S3 Primaries at their quorum-committed offset while `downstream`
    ///    is still open, promote any pending standalone `RF = 1` extents across all
    ///    epochs, deliver all `UpdateExtentSealed` frames with backpressure, and
    ///    await SM's ACK barrier.
    /// 5. Immediately send `Disconnect` on the heartbeat connection (`CARBON-004`)
    ///    so SM marks this node `Dead` right away.
    /// 6. Enqueue all `FLAG_FLUSH_AUTHORIZED` S3 extents with awaited backpressure
    ///    and drain `s3_flusher` within `shutdown_flush_timeout_secs`.
    /// 7. Drain pending `UpdateExtentFlushed` ACKs on the update connection.
    /// 8. Tear down downstream secondary connections and OTLP metrics.
    pub async fn stop(mut self) {
        info!("ExtentNode stopping...");
        // 1. Declaratively self-isolate (`Draining(Panic)`) via StreamManager while
        //    TCP ingress is still serving SealExtentNodePrepare / SealExtentNodeCommit
        //    RPCs, then watch `DescribeNode` until `NodeController` finishes evacuating
        //    or sealing all active streams (or `shutdown_isolate_timeout` expires).
        let isolate_deadline = Instant::now() + self.shutdown_isolate_timeout;
        if !self.shutdown_isolate_timeout.is_zero() {
            let remaining = isolate_deadline.saturating_duration_since(Instant::now());
            if let Some(initial) = self
                .stream_manager_client
                .isolate_self(remaining.min(Duration::from_secs(3)))
                .await
                && initial.has_blocking_active_extents()
                && !self.store.stream_epochs().is_empty()
            {
                let mut delay = Duration::from_millis(20);
                loop {
                    let now = Instant::now();
                    if now >= isolate_deadline || self.store.stream_epochs().is_empty() {
                        break;
                    }
                    tokio::time::sleep(delay.min(isolate_deadline - now)).await;
                    delay = (delay * 2).min(Duration::from_millis(100));
                    let rem = isolate_deadline.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    match self
                        .stream_manager_client
                        .describe_self(rem.min(Duration::from_secs(2)))
                        .await
                    {
                        Ok(Some(detail)) if !detail.has_blocking_active_extents() => break,
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(e) => {
                            log::warn!(
                                "ExtentNode stop: transient DescribeNode error while watching drain (retrying until deadline): {e}"
                            );
                        }
                    }
                }
            }
        }
        // 2. Atomically reject new Phase 1 `SealExtentNodePrepare` RPCs BEFORE
        //    draining admitted Prepares and in-flight Phase 2 `SealExtentNodeCommit`
        //    RPCs so no late Prepare can fence an epoch whose Commit can no longer
        //    arrive once ingress closes (R2-1).
        self.store.reject_new_seal_prepares();
        if self.store.has_active_seal_prepares() || self.store.has_seal_flush_pending() {
            let now = Instant::now();
            let remaining = isolate_deadline.saturating_duration_since(now);
            let grace = remaining.clamp(Duration::from_millis(500), Duration::from_secs(2));
            let commit_wait_deadline = now + grace;
            while (self.store.has_active_seal_prepares() || self.store.has_seal_flush_pending())
                && Instant::now() < commit_wait_deadline
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        // 3. Stop accept loop and tick task so no new writes arrive.
        let _ = self.shutdown_tx.send(());
        for handle in self.task_handles {
            let _ = handle.await;
        }
        // 4. Fallback (`CARBON-004` + R2-1/R2-2/R2-3 + N=2/RF=2 SealedOnly safety net):
        //    - Seal any remaining standalone RF=1 S3 active extents (including
        //      fenced-but-still-Active ones).
        //    - Seal any remaining RF>=2 S3 Primary active extents that could not
        //      evacuate due to `< quorum` peers (e.g. `N = 2, RF = 2`) at their
        //      exact quorum-committed offset while downstream is still open, so
        //      they flush durably to S3 and avoid Secondary-only fallback seals.
        //    - Promote any standalone RF=1 extents across ALL epochs still holding
        //      `FLAG_SEAL_FLUSH_PENDING`.
        //    Deliver every `UpdateExtentSealed` with awaited backpressure and
        //    confirm SM ACKs before disconnecting.
        let mut shutdown_updates = self
            .store
            .seal_standalone_s3_active_extents_for_shutdown_updates()
            .await;
        let quorum_wait = self
            .store
            .replication_timeout
            .min(Duration::from_millis(500));
        shutdown_updates.extend(
            self.store
                .seal_replicated_s3_primary_extents_for_shutdown(quorum_wait)
                .await,
        );
        shutdown_updates.extend(
            self.store
                .promote_standalone_pending_seal_flushes_for_shutdown(),
        );
        let update_deadline = Instant::now() + Duration::from_secs(5);
        if !shutdown_updates.is_empty()
            && !self
                .store
                .deliver_shutdown_sealed_updates(shutdown_updates, update_deadline)
                .await
        {
            log::warn!(
                "ExtentNode stop: some shutdown UpdateExtentSealed notifications were not enqueued before deadline"
            );
        }
        self.store.reconcile_unflushed_extents();
        let remaining_update_wait = update_deadline.saturating_duration_since(Instant::now());
        if !self
            .stream_manager_client
            .flush_pending_updates(remaining_update_wait.max(Duration::from_secs(2)))
            .await
        {
            log::warn!(
                "ExtentNode stop: flush_pending_updates did not observe SM ACK barrier before timeout"
            );
        }
        // 5. Immediately send Disconnect on the heartbeat connection so SM marks
        //    this node Dead right away instead of keeping it Alive/Draining during S3 drain.
        self.stream_manager_client.disconnect_heartbeat().await;
        // 6. Enqueue ALL `FLAG_FLUSH_AUTHORIZED` unflushed S3 extents with awaited
        //    backpressure (R2-4) while `s3_flusher` is still actively draining
        //    `flush_rx`, then pass the SAME `flush_deadline` into `s3_flusher` so
        //    enqueue + drain share ONE bounded `shutdown_flush_timeout` budget (P2-2).
        let flush_deadline =
            Instant::now() + self.shutdown_flush_timeout.max(Duration::from_secs(5));
        self.store
            .enqueue_all_authorized_flushes_for_shutdown(flush_deadline)
            .await;
        if let Some(tx) = self.flusher_shutdown_tx {
            let _ = tx.send(Some(flush_deadline));
        }
        if let Some(handle) = self.flusher_handle {
            let _ = handle.await;
        }
        // 7. Drain pending UpdateExtentFlushed ACKs and close the update connection.
        self.stream_manager_client.stop_updates().await;
        // 8. Shut down local JournalS3 ring-buffer reactor cleanly (persists latest superblock).
        if let Some(j) = self.store.journal() {
            j.shutdown();
        }
        // 9. Abort downstream reader tasks (they block on TCP reads indefinitely).
        self.downstream.shutdown();
        // 10. Flush and shut down OTLP metrics provider if enabled.
        if let Some(otlp) = self.otlp_metrics {
            otlp.shutdown();
        }
        info!("ExtentNode stopped");
    }

    /// Simulate an abrupt crash: abort all tasks without sending Disconnect.
    ///
    /// This is useful for testing SM failover — the SM will detect the dead node
    /// via expired heartbeat instead of receiving a graceful Disconnect.
    pub fn kill(self) {
        info!("ExtentNode killed (simulated crash)");
        for handle in self.task_handles {
            handle.abort();
        }
        if let Some(handle) = self.flusher_handle {
            handle.abort();
        }
        self.stream_manager_client.abort();
        // Drop everything else — TCP connections will be reset.
    }
}

/// Build a tokio multi-thread runtime with worker threads pinned to the
/// configured CPU cores via `core_affinity`.
///
/// If `config.worker_cores` is empty, uses all available cores (no pinning).
/// Otherwise, creates exactly `len(worker_cores)` worker threads, each pinned
/// to the corresponding core ID.
///
/// The main thread (running the accept loop, SM client, etc.) is NOT pinned —
/// only tokio worker threads are pinned.
pub fn build_runtime(config: &ExtentNodeConfig) -> tokio::runtime::Runtime {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();

    if config.worker_cores.is_empty() {
        // No pinning — use default tokio behavior.
        log::info!("tokio runtime: default worker threads (no core pinning)");
    } else {
        let cores = config.worker_cores.clone();
        let num_workers = cores.len();
        let next_idx = Arc::new(AtomicUsize::new(0));

        builder.worker_threads(num_workers);
        builder.on_thread_start(move || {
            let idx = next_idx.fetch_add(1, Ordering::SeqCst);
            if idx < cores.len() {
                let core_id = core_affinity::CoreId { id: cores[idx] };
                if core_affinity::set_for_current(core_id) {
                    log::info!("tokio worker thread pinned to core {}", cores[idx]);
                } else {
                    log::warn!("failed to pin tokio worker thread to core {}", cores[idx]);
                }
            }
        });

        log::info!(
            "tokio runtime: {} worker threads pinned to cores {:?}",
            num_workers,
            config.worker_cores
        );
    }

    builder.build().expect("failed to build tokio runtime")
}
