pub mod allocator;
pub mod controller;
mod isolate;
pub mod metadata;
pub mod metrics;
pub mod peer;
#[path = "../../common/src/rocksdb_store.rs"]
pub(crate) mod rocksdb_store;
mod router;
pub mod store;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::controller::{ControllerConfig, MetadataGcConfig, run_controller};
use crate::metadata::MetadataStore;
use crate::metadata::raft::RaftMetadataBackend;
use crate::metadata::raft::types::SmPeerNode;
use crate::metrics::{OtlpMetricsHandle, StreamManagerMetrics, init_otlp_metrics};
use crate::peer::client::PeerClientPool;
use crate::peer::server::PeerServer;
use crate::router::{LeaderLeaseState, SmRequestRouter};
use crate::store::StreamManagerStore;
use common::config::{MetadataBackendKind, StreamManagerConfig};
use log::{info, warn};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinHandle;

/// A running StreamManager with lifecycle management.
///
/// Created via [`StreamManager::start`], which initializes the selected metadata
/// backend (MySQL or OpenRaft + RocksDB), binds both the client/EN TCP listener
/// and internal SM-to-SM `raft_port` peer listener, spawns all background tasks,
/// and returns a handle. Call [`StreamManager::stop`] for graceful shutdown.
pub struct StreamManager {
    /// The public client / ExtentNode RPC address this StreamManager is listening on.
    addr: SocketAddr,
    /// The internal SM-to-SM peer / Raft address (`raft_port`) this StreamManager is listening on.
    peer_addr: SocketAddr,
    /// Optional HTTP health/metrics/drain-safety listener address (when `health_port > 0`).
    health_addr: Option<SocketAddr>,
    /// Shutdown signal sender — sending triggers graceful stop of all tasks.
    shutdown_tx: broadcast::Sender<()>,
    /// JoinHandles for all spawned background tasks.
    task_handles: Vec<JoinHandle<()>>,
    /// Optional OTLP/HTTP metrics provider flushed on graceful shutdown.
    otlp_metrics: Option<OtlpMetricsHandle>,
    /// Lock-free StreamManager metrics handle.
    metrics: Arc<metrics::StreamManagerMetrics>,
    /// Underlying pluggable metadata store handle (MySQL or Raft).
    metadata_store: MetadataStore,
}

/// Optional pre-bound TCP listeners passed to [`StreamManager::start_with_listeners`].
#[derive(Default)]
pub struct StreamManagerListeners {
    pub rpc: Option<TcpListener>,
    pub peer: Option<TcpListener>,
    pub health: Option<TcpListener>,
}

impl StreamManager {
    /// Start the StreamManager.
    ///
    /// 1. Bind public RPC listener and internal SM-to-SM `raft_port` listener.
    /// 2. Initialize the configured metadata backend (`mysql` or `raft`).
    /// 3. Spawn the internal peer server (`PeerServer`) and multiplexed RPC server (`SmRequestRouter`).
    /// 4. Bootstrap the Raft cluster on first boot (when `metadata_backend = "raft"`).
    /// 5. Start optional HTTP `/healthz`, `/readyz`, `/metrics`, `/cluster/drain-safe` server.
    /// 6. Start the leadership & controller loop (`run_controller`, which runs
    ///    `reconcile_on_startup` asynchronously upon acquiring leadership).
    pub async fn start(config: StreamManagerConfig) -> Self {
        Self::start_with_listeners(config, StreamManagerListeners::default()).await
    }

    /// Start the StreamManager using optional pre-bound TCP listeners (avoids bind-drop-rebind races).
    pub async fn start_with_listeners(
        config: StreamManagerConfig,
        listeners: StreamManagerListeners,
    ) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        let mut task_handles = Vec::new();

        // 1. Bind public RPC listener and internal SM-to-SM peer listener.
        let listener = match listeners.rpc {
            Some(l) => l,
            None => TcpListener::bind(&config.listen_addr())
                .await
                .expect("failed to bind StreamManager listener"),
        };
        let local_addr = listener
            .local_addr()
            .expect("failed to get StreamManager local address");
        info!("StreamManager server bound on {local_addr}");

        let peer_listener = match listeners.peer {
            Some(l) => l,
            None => TcpListener::bind(&config.raft_listen_addr())
                .await
                .expect("failed to bind StreamManager internal peer/raft listener"),
        };
        let peer_local_addr = peer_listener
            .local_addr()
            .expect("failed to get StreamManager peer local address");
        info!("StreamManager internal peer server bound on {peer_local_addr}");

        let effective_port = if config.port == 0 {
            local_addr.port()
        } else {
            config.port
        };
        let node_id = config.advertise_addr(effective_port);
        let effective_peer_port = if config.effective_raft_bind_port() == 0 {
            peer_local_addr.port()
        } else {
            config.raft.raft_port
        };
        let peer_advertise_addr = config.raft_advertise_addr(effective_peer_port);
        info!("StreamManager node-id={node_id}, peer-addr={peer_advertise_addr}");

        let connect_timeout = Duration::from_millis(config.connect_timeout_ms);
        let request_timeout = Duration::from_millis(config.request_timeout_ms);
        let peer_client = PeerClientPool::new(connect_timeout);

        // 2. Initialize selected metadata backend.
        let (store, snapshot_staging_dir) = match config.metadata_backend {
            MetadataBackendKind::Mysql => {
                let store = MetadataStore::connect_with_max_connections(
                    &config.mysql_url(),
                    config.mysql.mysql_max_connections,
                )
                .await
                .expect("failed to connect to MySQL");
                store.migrate().await.expect("failed to run migrations");
                info!(
                    "StreamManager connected to MySQL: {}:{} (database={}, max_connections={})",
                    config.mysql.mysql_host,
                    config.mysql.mysql_port,
                    config.mysql.mysql_database,
                    config.mysql.mysql_max_connections
                );
                (store, PathBuf::from("/tmp/lake-stream-sm-unused-staging"))
            }
            MetadataBackendKind::Raft => {
                let raft_backend = RaftMetadataBackend::start(
                    &config,
                    peer_advertise_addr.clone(),
                    peer_client.clone(),
                )
                .await
                .expect("failed to start OpenRaft + RocksDB metadata backend");
                let staging_dir = raft_backend.snapshot_staging_dir();
                info!(
                    "StreamManager initialized OpenRaft + RocksDB backend (raft_node_id={}, data_dir={})",
                    config.raft.raft_node_id, config.raft.raft_data_dir
                );
                (MetadataStore::from_raft(raft_backend), staging_dir)
            }
        };

        // 3. Create StreamManagerStore and wrap it with SmRequestRouter for
        //    unified Single-Leader execution + Follower frame forwarding.
        config
            .schedule
            .validate()
            .expect("invalid StreamManager schedule");
        let mut sm =
            StreamManagerStore::with_timeouts(store.clone(), connect_timeout, request_timeout);
        Arc::get_mut(&mut sm.scheduler).expect("new store").config = config.schedule.clone();
        let stream_manager_store = Arc::new(sm);
        let leader_lease = Arc::new(LeaderLeaseState::new());
        let router = Arc::new(SmRequestRouter::new(
            Arc::clone(&stream_manager_store),
            node_id.clone(),
            peer_advertise_addr.clone(),
            peer_client,
            request_timeout,
            config.leadership_lease_duration_secs,
            Arc::clone(&leader_lease),
        ));

        // 4. Spawn internal peer server BEFORE Raft cluster bootstrap so peers
        //    can accept AppendEntries / Vote / ForwardFrame immediately.
        let peer_router = Arc::clone(&router);
        let peer_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            PeerServer::new(
                peer_listener,
                peer_router,
                snapshot_staging_dir,
                peer_shutdown,
            )
            .run()
            .await;
        }));

        if let Some(raft_backend) = store.raft_backend() {
            raft_backend
                .bootstrap_if_needed(
                    &config.raft.raft_peers,
                    SmPeerNode {
                        raft_addr: peer_advertise_addr.clone(),
                        rpc_addr: node_id.clone(),
                    },
                )
                .await
                .expect("failed to bootstrap OpenRaft cluster");
        }

        // 5. Spawn multiplexed public RPC accept loop BEFORE reconciliation so
        //    clients and ExtentNodes are never blocked behind unreachable ENs (#12).
        let server_router = Arc::clone(&router);
        let active_conns = Arc::clone(&stream_manager_store.metrics().active_tcp_connections);
        let server_shutdown = shutdown_tx.subscribe();
        task_handles.push(tokio::spawn(async move {
            server::Server::builder("StreamManager")
                .listener(listener)
                .handler(server_router)
                .multiplexed(true)
                .active_connections(active_conns)
                .shutdown(server_shutdown)
                .build()
                .run()
                .await;
        }));

        // 5b. In MySQL mode, attempt leadership acquisition on startup and run
        //     startup reconciliation synchronously ONLY if this instance won
        //     the leadership lease (never competing with an active Leader from
        //     a standby SM). Subsequent `follower -> leader` failovers run
        //     `reconcile_on_startup` asynchronously in `run_controller`.
        if config.metadata_backend == MetadataBackendKind::Mysql {
            let attempt_started = Instant::now();
            match store
                .try_acquire_leadership(
                    &node_id,
                    &peer_advertise_addr,
                    config.leadership_lease_duration_secs,
                )
                .await
            {
                Ok(true) => {
                    leader_lease.mark_mysql_lease_acquired(
                        attempt_started,
                        config.leadership_lease_duration_secs,
                    );
                    stream_manager_store.metrics().set_leader(true);
                    let boot_lease = Arc::clone(&leader_lease);
                    stream_manager_store
                        .reconcile_on_startup_while(move || boot_lease.has_valid_mysql_lease())
                        .await;
                }
                Ok(false) => {
                    info!(
                        "StreamManager starting as MySQL standby (skipping startup reconciliation)"
                    );
                }
                Err(e) => {
                    warn!("StreamManager initial MySQL leadership check failed: {e}");
                }
            }
        }

        // 6. Optional HTTP health, Prometheus `/metrics`, & cluster drain-safety server
        //    (`CARBON-009` + `CARBON-015`).
        let health_addr = if let Some(health_listener) = listeners.health {
            match spawn_health_server_on_listener(
                health_listener,
                node_id.clone(),
                stream_manager_store.store().clone(),
                Arc::clone(stream_manager_store.metrics()),
                shutdown_tx.subscribe(),
            ) {
                Ok((bound_addr, handle)) => {
                    task_handles.push(handle);
                    Some(bound_addr)
                }
                Err(e) => {
                    warn!("failed to inspect pre-bound StreamManager health listener: {e}");
                    None
                }
            }
        } else if config.health_port > 0 {
            let health_bind = format!("{}:{}", config.bind_ip, config.health_port);
            match spawn_health_server(
                &health_bind,
                node_id.clone(),
                stream_manager_store.store().clone(),
                Arc::clone(stream_manager_store.metrics()),
                shutdown_tx.subscribe(),
            )
            .await
            {
                Ok((bound_addr, handle)) => {
                    task_handles.push(handle);
                    Some(bound_addr)
                }
                Err(e) => {
                    warn!("failed to bind StreamManager health server on {health_bind}: {e}");
                    None
                }
            }
        } else {
            None
        };

        // 7. Optional OTLP/HTTP metrics push (`CARBON-015`).
        let otlp_metrics = init_otlp_metrics(
            &config.otlp_metrics_endpoint,
            config.metrics_export_interval_secs,
            &node_id,
            Arc::clone(stream_manager_store.metrics()),
        );

        // 8. Start Kubernetes-style SM controller & leadership monitor (runs async
        //    `reconcile_on_startup`, NodeController, StreamController, and GcController).
        let controller_sm_store = Arc::clone(&stream_manager_store);
        let controller_interval = Duration::from_millis(config.controller_interval_ms as u64);
        let lease_duration_secs = config.leadership_lease_duration_secs;
        let flush_staleness_threshold_ms = config.flush_staleness_threshold_ms;
        let gc_config = MetadataGcConfig {
            retention_secs: config.metadata_retention_secs,
            interval: Duration::from_secs(config.metadata_gc_interval_secs.max(1)),
            batch_size: config.metadata_gc_batch_size,
        };
        let controller_shutdown = shutdown_tx.subscribe();
        let ctrl_peer_addr = peer_advertise_addr;
        let ctrl_leader_lease = leader_lease;
        let controller_config = ControllerConfig {
            node_id,
            peer_addr: ctrl_peer_addr,
            check_interval: controller_interval,
            lease_duration_secs,
            flush_staleness_threshold_ms,
            gc_config,
        };
        task_handles.push(tokio::spawn(async move {
            run_controller(
                controller_sm_store,
                controller_config,
                ctrl_leader_lease,
                controller_shutdown,
            )
            .await;
        }));

        let metrics = Arc::clone(stream_manager_store.metrics());
        let metadata_store = stream_manager_store.store().clone();
        StreamManager {
            addr: local_addr,
            peer_addr: peer_local_addr,
            health_addr,
            shutdown_tx,
            task_handles,
            otlp_metrics,
            metrics,
            metadata_store,
        }
    }

    /// The public client / ExtentNode RPC address this StreamManager is listening on.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// The internal SM-to-SM peer / Raft address (`raft_port`) this StreamManager is listening on.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    /// The HTTP health / metrics / drain-safety server address, if enabled (`health_port > 0`).
    pub fn health_addr(&self) -> Option<SocketAddr> {
        self.health_addr
    }

    /// Lock-free StreamManager metrics handle.
    pub fn metrics(&self) -> &Arc<metrics::StreamManagerMetrics> {
        &self.metrics
    }

    /// Access the underlying pluggable [`MetadataStore`] handle.
    pub fn metadata_store(&self) -> &MetadataStore {
        &self.metadata_store
    }

    /// Gracefully stop the StreamManager: signal all tasks, transfer/release
    /// leadership, await task completion, and shut down OpenRaft if enabled.
    pub async fn stop(self) {
        info!("StreamManager stopping...");
        let _ = self.shutdown_tx.send(());
        for handle in self.task_handles {
            let _ = handle.await;
        }
        if let Some(raft_backend) = self.metadata_store.raft_backend() {
            raft_backend.shutdown().await;
        }
        if let Some(otlp) = self.otlp_metrics {
            otlp.shutdown();
        }
        info!("StreamManager stopped");
    }
}

/// Spawn a lightweight HTTP/1.1 observability & drain-safety server serving
/// `GET /healthz`, `GET /readyz`, `GET /metrics` (Prometheus exposition format),
/// and `GET /cluster/drain-safe` (`CARBON-009` + `CARBON-015`).
pub async fn spawn_health_server(
    bind_addr: &str,
    node_id: String,
    store: MetadataStore,
    metrics: Arc<StreamManagerMetrics>,
    shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    spawn_health_server_on_listener(listener, node_id, store, metrics, shutdown_rx)
}

/// Like [`spawn_health_server`], serving on a pre-bound [`TcpListener`].
pub fn spawn_health_server_on_listener(
    listener: TcpListener,
    node_id: String,
    store: MetadataStore,
    metrics: Arc<StreamManagerMetrics>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, JoinHandle<()>)> {
    let local_addr = listener.local_addr()?;
    info!(
        "StreamManager health/metrics server listening on http://{local_addr}/healthz (and /metrics)"
    );

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => Some(res),
                _ = shutdown_rx.recv() => None,
            };
            let Some(Ok((mut stream, _))) = accept_res else {
                if accept_res.is_none() {
                    info!("StreamManager health/metrics server stopped");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            };

            let store = store.clone();
            let metrics = Arc::clone(&metrics);
            let node_id = node_id.clone();
            tokio::spawn(async move {
                let mut req_buf = [0u8; 1024];
                let n =
                    match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut req_buf))
                        .await
                    {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => return,
                    };
                let req_line = std::str::from_utf8(&req_buf[..n])
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("");
                let target = req_line.split_whitespace().nth(1).unwrap_or("");
                let (path, query) = target.split_once('?').unwrap_or((target, ""));

                let (status, content_type, body) = match path {
                    "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                    "/readyz" => match store.ping().await {
                        Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                        Err(e) => {
                            metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                            (
                                "503 Service Unavailable",
                                "text/plain; charset=utf-8",
                                format!("metadata unavailable: {e}\n"),
                            )
                        }
                    },
                    "/metrics" => {
                        if let Some(rb) = store.raft_backend() {
                            let (term, applied) = rb.raft_term_and_applied();
                            metrics.set_raft_state(term, applied);
                            metrics.update_rocksdb_metrics_cache(rb.rocksdb_metrics_snapshot());
                        }
                        let inv = match store.get_inventory_metrics().await {
                            Ok(fresh) => {
                                metrics.update_inventory_cache(fresh);
                                fresh
                            }
                            Err(e) => {
                                warn!("SM /metrics inventory query failed: {e}");
                                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                                metrics.cached_inventory()
                            }
                        };
                        (
                            "200 OK",
                            "text/plain; version=0.0.4; charset=utf-8",
                            metrics.render_prometheus(&node_id, &inv),
                        )
                    }
                    "/cluster/drain-safe" => {
                        let exclude_node = query
                            .split('&')
                            .find_map(|kv| kv.strip_prefix("exclude_node="))
                            .filter(|v| !v.is_empty());
                        match store.get_cluster_drain_safety(exclude_node).await {
                            Ok(safety) if safety.is_safe() => (
                                "200 OK",
                                "text/plain; charset=utf-8",
                                "safe=true at_risk_sealed_s3_extents=0 under_replicated_active_s3_extents=0\n"
                                    .to_string(),
                            ),
                            Ok(safety) => (
                                "503 Service Unavailable",
                                "text/plain; charset=utf-8",
                                format!(
                                    "safe=false at_risk_sealed_s3_extents={} under_replicated_active_s3_extents={}\n",
                                    safety.at_risk_sealed_s3_extents,
                                    safety.under_replicated_active_s3_extents,
                                ),
                            ),
                            Err(e) => {
                                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                                (
                                    "503 Service Unavailable",
                                    "text/plain; charset=utf-8",
                                    format!("safe=false error={e}\n"),
                                )
                            }
                        }
                    }
                    _ => (
                        "404 Not Found",
                        "text/plain; charset=utf-8",
                        "not found\n".to_string(),
                    ),
                };

                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    Ok((local_addr, handle))
}
