//! Protocol-agnostic unified streaming broker core built on top of LakeStream.

pub mod atg;
pub mod catalog;
pub mod cluster;
pub mod config;
pub mod coordinator;
pub mod errors;
pub mod mesh;
pub mod metadata;
pub mod metrics;
pub mod partition;
pub mod producer;
pub mod publish;
pub mod record_batch;
pub mod routing;
pub mod security;
pub mod sqs_peer;
pub mod storage;
pub mod sub_router;

use std::io;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use client::ClusterClient;
use log::{debug, warn};
use parking_lot::Mutex;
use partition_client::Managers;
use partition_client::control::Server as PartitionIdentity;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::atg::AdaptiveTrieGeneralization;
use crate::catalog::TopicCatalog;
use crate::cluster::{BrokerRegistry, BrokerRegistryConfig};
use crate::config::{BoundBrokerPorts, BrokerConfig};
use crate::coordinator::GroupCoordinator;
use crate::errors::BrokerError;
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::metadata::BrokerMetadataStore;
use crate::metrics::{BrokerMetrics, ProtocolHealth};
use crate::partition::PartitionRuntime;
use crate::producer::ProducerIdAllocator;
use crate::publish::PublishRouter;
use crate::routing::BindingStore;
use crate::security::SecurityServices;
use crate::sqs_peer::SqsPeerRpc;
use crate::storage::PartitionLogManager;
use crate::sub_router::{ClusterSubRouter, compute_filters_crc32};

/// Optional dependency overrides passed to [`BrokerContext::start_with_options`].
#[derive(Default)]
pub struct BrokerStartOptions {
    /// Custom [`SecurityServices`] bundle (AuthN, AuthZ, Audit). Defaults to
    /// [`SecurityServices::from_config`].
    pub security: Option<Arc<SecurityServices>>,
    /// Optional pre-bound TCP listener for the embedded Partition Server host.
    /// When `Some`, avoids bind-drop-rebind TOCTOU port races in multi-broker tests.
    pub ps_listener: Option<TcpListener>,
}

/// Shared runtime for one `broker`, including its embedded Partition Server and routed KV client.
///
/// Kafka and MQTT share the topic catalog, bindings and publish router. SQS
/// uses the shared KV and stream clients, not the topic or SQL metadata path.
pub struct BrokerContext {
    pub config: BrokerConfig,
    pub store: BrokerMetadataStore,
    pub security: Arc<SecurityServices>,
    pub registry: Arc<BrokerRegistry>,
    pub mesh: Arc<BrokerMesh>,
    pub catalog: Arc<TopicCatalog>,
    pub bindings: Arc<BindingStore>,
    pub atg: Arc<AdaptiveTrieGeneralization>,
    pub log_manager: Arc<PartitionLogManager>,
    /// Routed KV client using local exact-owner dispatch or authenticated peer RPC.
    pub kv: partition_client::PartitionClient,
    partition_runtime: PartitionRuntime,
    pub sub_router: Arc<ClusterSubRouter>,
    pub publish_router: Arc<PublishRouter>,
    pub coordinator: Arc<GroupCoordinator>,
    pub producer_ids: Arc<ProducerIdAllocator>,
    pub metrics: Arc<BrokerMetrics>,
    sqs_peer_rpc: Arc<SqsPeerRpc>,
    sqs_health: OnceLock<Arc<dyn ProtocolHealth>>,
    shutdown_tx: watch::Sender<bool>,
    bg_tasks: Mutex<Vec<JoinHandle<()>>>,
}

fn advertised_kafka_port(bound: u16, advertised: Option<u16>) -> u16 {
    if bound == 0 {
        return 0;
    }
    advertised.unwrap_or(bound)
}

impl BrokerContext {
    /// Connect to MySQL / OceanBase, apply in-place broker schema, bind `BrokerMesh`,
    /// connect to LakeStream StreamManagers, register this broker node, and start shared
    /// background services (including optional `/healthz` + `/readyz` + `/metrics` HTTP server).
    pub async fn start(
        config: BrokerConfig,
        bound_ports: BoundBrokerPorts,
    ) -> Result<Arc<Self>, BrokerError> {
        Self::start_with_options(config, bound_ports, BrokerStartOptions::default()).await
    }

    /// Start [`BrokerContext`] with explicit [`BrokerStartOptions`] (custom `SecurityServices`).
    pub async fn start_with_options(
        config: BrokerConfig,
        mut bound_ports: BoundBrokerPorts,
        options: BrokerStartOptions,
    ) -> Result<Arc<Self>, BrokerError> {
        // Warm up quanta's global hardware-counter calibration before serving traffic.
        let _ = quanta::Instant::now();

        // Reject invalid configuration, missing RPC credentials, or unbindable PS port before
        // connecting to MySQL or creating any SQL/PM side effects.
        config.validate_runtime()?;
        let prepared_ps = PartitionRuntime::prepare(&config, options.ps_listener).await?;
        config.validate_runtime_ports(prepared_ps.port())?;

        let security = options
            .security
            .unwrap_or_else(|| SecurityServices::from_config(&config));
        let store =
            BrokerMetadataStore::connect(&config.mysql_url(), config.mysql_max_connections).await?;
        store.migrate().await?;

        let mesh_listener = TcpListener::bind(&config.mesh_bind_addr()).await?;
        bound_ports.mesh_port = mesh_listener.local_addr()?.port();

        let advertise_host = config.resolved_advertise_host();
        let advertised_ports = BoundBrokerPorts {
            kafka_port: advertised_kafka_port(bound_ports.kafka_port, config.advertise_kafka_port),
            mqtt_port: config.advertise_mqtt_port.unwrap_or(bound_ports.mqtt_port),
            mesh_port: bound_ports.mesh_port,
        };

        let cluster_client = Arc::new(ClusterClient::new(config.stream_manager_addrs.clone()));
        // Best-effort warm-up of the StreamManager RPC connection so the first Produce
        // request does not pay a cold TCP handshake on top of route discovery.
        let _ = tokio::time::timeout(Duration::from_millis(500), cluster_client.ping_sm()).await;
        let metrics = Arc::new(BrokerMetrics::default());
        metrics.apply_config(&config.stats_level, config.slow_request_threshold_us);

        let registry_config = BrokerRegistryConfig {
            cluster_id: config.cluster_id.clone(),
            configured_broker_id: config.broker_id,
            advertise_host,
            ports: advertised_ports,
            ps_endpoint: prepared_ps.endpoint().to_owned(),
            sqs_enabled: config.sqs.is_some(),
            rack: config.rack.clone(),
            heartbeat_interval: Duration::from_millis(config.heartbeat_interval_ms.max(200)),
            broker_ttl: Duration::from_millis(config.broker_ttl_ms.max(1_000)),
        };
        let registry = BrokerRegistry::start(store.clone(), registry_config).await?;

        let rpc_secret = std::env::var(&config.partition.rpc_key_env).unwrap_or_default();
        let sqs_peer_rpc = SqsPeerRpc::new(rpc_secret.as_bytes(), registry.clone());

        let mesh = match BrokerMesh::start_with_sqs_rpc(
            mesh_listener,
            registry.clone(),
            Some(sqs_peer_rpc.clone()),
        ) {
            Ok(mesh) => mesh,
            Err(error) => {
                registry.stop().await;
                return Err(error);
            }
        };
        let bindings = Arc::new(BindingStore::new(store.clone()));
        let _ = bindings.reload().await;

        let catalog = Arc::new(TopicCatalog::new(
            store.clone(),
            cluster_client.clone(),
            bindings.clone(),
            mesh.clone(),
            config.clone(),
        ));

        let atg = Arc::new(AdaptiveTrieGeneralization::new(
            store.clone(),
            cluster_client.clone(),
            &config,
        ));
        let _ = atg.reload().await;

        let partition_runtime = match PartitionRuntime::start(
            prepared_ps,
            &config,
            cluster_client.clone(),
            registry.subscribe_fenced(),
        )
        .await
        {
            Ok(runtime) => runtime,
            Err(source) => {
                mesh.stop().await;
                registry.stop().await;
                return Err(source.into());
            }
        };
        let log_manager = Arc::new(PartitionLogManager::new(cluster_client, metrics.clone()));
        let sub_router = Arc::new(ClusterSubRouter::new());
        let publish_router = Arc::new(PublishRouter::new(
            catalog.clone(),
            bindings.clone(),
            atg.clone(),
            log_manager.clone(),
            sub_router.clone(),
            mesh.clone(),
        ));

        let coordinator = GroupCoordinator::start(
            store.clone(),
            registry.clone(),
            catalog.clone(),
            config.clone(),
        );
        let producer_ids = Arc::new(ProducerIdAllocator::new(store.clone()));

        // Hydrate ClusterSubRouter from MySQL for all currently live peers.
        hydrate_sub_routes(&store, &registry, &sub_router).await;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let kv = partition_runtime.kv.clone();
        let ctx = Arc::new(Self {
            config: config.clone(),
            store,
            security,
            registry,
            mesh,
            catalog,
            bindings,
            atg,
            log_manager,
            kv,
            partition_runtime,
            sub_router,
            publish_router,
            coordinator,
            producer_ids,
            metrics,
            sqs_peer_rpc,
            sqs_health: OnceLock::new(),
            shutdown_tx,
            bg_tasks: Mutex::new(Vec::new()),
        });

        let mut tasks = Vec::new();
        tasks.push(spawn_mesh_control_loop(ctx.clone(), shutdown_rx.clone()));
        tasks.push(spawn_expiry_cleanup_loop(ctx.clone(), shutdown_rx.clone()));

        if config.health_port > 0 {
            let health_addr = format!("{}:{}", config.bind_ip, config.health_port);
            match metrics::spawn_health_server(&health_addr, ctx.clone(), shutdown_rx.clone()).await
            {
                Ok(h) => tasks.push(h),
                Err(e) => warn!("failed to bind broker health server on {health_addr}: {e}"),
            }
        }
        *ctx.bg_tasks.lock() = tasks;

        Ok(ctx)
    }

    pub fn partition_identity(&self) -> &PartitionIdentity {
        self.partition_runtime.identity()
    }

    pub fn partition_managers(&self) -> &Managers {
        self.partition_runtime.managers()
    }

    pub fn hosted_status(&self) -> Vec<(u64, u64)> {
        self.partition_runtime.hosted_status()
    }

    /// Stop accepting new PS range placements before draining protocol listeners.
    pub fn begin_drain(&self) {
        self.partition_runtime.begin_drain();
    }

    pub fn register_sqs_health(&self, health: Arc<dyn ProtocolHealth>) -> io::Result<()> {
        self.sqs_health
            .set(health)
            .map_err(|_| io::Error::other("SQS already registered"))
    }

    /// Snapshot embedded PartitionServer + per-shard metrics.
    pub fn partition_server_metrics(&self) -> partition_server::ServerMetricsSnapshot {
        self.partition_runtime.metrics_snapshot()
    }

    /// Render broker + partition client + embedded PartitionServer Prometheus metrics.
    pub fn render_prometheus(&self) -> String {
        let mut out = self.metrics.render_prometheus();
        let router = self.kv.router_metrics();
        let server = self.partition_server_metrics();
        metrics::append_partition_prometheus(&mut out, router, Some(&server));
        if let Some(sqs) = self.sqs_health.get() {
            out.push_str(&sqs.metrics());
        }
        out
    }

    /// HMAC-authenticated peer RPC channel for SQS owner-broker queue affinity forwarding.
    pub fn sqs_peer_rpc(&self) -> Arc<SqsPeerRpc> {
        Arc::clone(&self.sqs_peer_rpc)
    }

    /// Gracefully stop placement, background loops, coordinator sweepers, embedded PS ranges
    /// and RPC, `BrokerMesh`, then deregister this broker from MySQL.
    pub async fn stop(&self) {
        self.sqs_peer_rpc.clear_handler();
        self.sqs_peer_rpc.evict_all();
        self.partition_runtime.begin_drain();
        let _ = self.shutdown_tx.send(true);
        let tasks: Vec<JoinHandle<()>> = std::mem::take(&mut *self.bg_tasks.lock());
        for h in tasks {
            let _ = h.await;
        }
        self.coordinator.stop().await;
        if let Err(e) = self.partition_runtime.close().await {
            warn!("failed to close broker KV: {e}");
        }
        self.mesh.stop().await;
        self.registry.stop().await;
    }
}

async fn hydrate_sub_routes(
    store: &BrokerMetadataStore,
    registry: &BrokerRegistry,
    sub_router: &ClusterSubRouter,
) {
    for peer in registry.live_brokers() {
        sub_router.set_live_incarnation(peer.broker_id, peer.incarnation_id);
        match store
            .list_broker_routes(peer.broker_id, peer.incarnation_id)
            .await
        {
            Ok(filters) => {
                sub_router.replace_broker_routes(peer.broker_id, peer.incarnation_id, &filters);
            }
            Err(e) => {
                debug!(
                    "failed to hydrate sub routes for broker {}: {e}",
                    peer.broker_id
                );
            }
        }
        if let Ok(shared) = store
            .list_broker_shared_routes(peer.broker_id, peer.incarnation_id)
            .await
        {
            for (group, filter, members) in shared {
                sub_router.update_shared_weight(
                    peer.broker_id,
                    peer.incarnation_id,
                    &group,
                    &filter,
                    members,
                );
            }
        }
    }
}

async fn verify_live_incarnation(ctx: &BrokerContext, broker_id: i32, incarnation_id: u64) -> bool {
    if ctx
        .registry
        .find_broker(broker_id)
        .is_some_and(|b| b.incarnation_id == incarnation_id)
    {
        ctx.sub_router
            .set_live_incarnation(broker_id, incarnation_id);
        return true;
    }
    // Peer may have freshly started/restarted before our periodic heartbeat refresh.
    let _ = ctx.registry.refresh_now().await;
    if ctx
        .registry
        .find_broker(broker_id)
        .is_some_and(|b| b.incarnation_id == incarnation_id)
    {
        ctx.sub_router
            .set_live_incarnation(broker_id, incarnation_id);
        true
    } else {
        false
    }
}

fn spawn_mesh_control_loop(
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = ctx.mesh.subscribe();
        loop {
            tokio::select! {
                res = rx.recv() => {
                    match res {
                        Ok(MeshMsg::SubRouteDelta { broker_id, incarnation_id, added, removed, .. }) => {
                            if verify_live_incarnation(&ctx, broker_id, incarnation_id).await {
                                ctx.sub_router.apply_delta(broker_id, incarnation_id, &added, &removed);
                            }
                        }
                        Ok(MeshMsg::SubRouteDigest { broker_id, incarnation_id, crc32, .. }) => {
                            if !verify_live_incarnation(&ctx, broker_id, incarnation_id).await {
                                continue;
                            }
                            let local_crc = ctx.sub_router.broker_route_digest(broker_id, incarnation_id);
                            if local_crc != crc32 {
                                let db_matched = if let Ok(filters) = ctx
                                    .store
                                    .list_broker_routes(broker_id, incarnation_id)
                                    .await
                                {
                                    if compute_filters_crc32(&filters) == crc32 {
                                        ctx.sub_router.replace_broker_routes(broker_id, incarnation_id, &filters);
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                // If SQL checkpoints are lagging or a checkpoint failed, request the
                                // authoritative RAM snapshot directly from the owning broker instead
                                // of installing stale routes.
                                if !db_matched {
                                    ctx.mesh.send_to_broker(
                                        broker_id,
                                        &MeshMsg::SubRouteSnapshotRequest {
                                            requester_broker_id: ctx.registry.local().broker_id,
                                            target_broker_id: broker_id,
                                            target_incarnation_id: incarnation_id,
                                        },
                                    );
                                }
                            }
                        }
                        Ok(MeshMsg::SubRouteSnapshotRequest {
                            requester_broker_id,
                            target_broker_id,
                            target_incarnation_id,
                        }) => {
                            let local = ctx.registry.local();
                            if target_broker_id == local.broker_id
                                && target_incarnation_id == local.incarnation_id
                            {
                                let filters = ctx
                                    .sub_router
                                    .broker_filters_snapshot(local.broker_id, local.incarnation_id);
                                ctx.mesh.send_to_broker(
                                    requester_broker_id,
                                    &MeshMsg::SubRouteSnapshot {
                                        broker_id: local.broker_id,
                                        incarnation_id: local.incarnation_id,
                                        seq: 0,
                                        filters,
                                    },
                                );
                            }
                        }
                        Ok(MeshMsg::SubRouteSnapshot {
                            broker_id,
                            incarnation_id,
                            filters,
                            ..
                        }) => {
                            if verify_live_incarnation(&ctx, broker_id, incarnation_id).await {
                                ctx.sub_router
                                    .replace_broker_routes(broker_id, incarnation_id, &filters);
                            }
                        }
                        Ok(MeshMsg::SharedRouteUpdate { broker_id, incarnation_id, share_group, filter, local_members }) => {
                            if verify_live_incarnation(&ctx, broker_id, incarnation_id).await {
                                ctx.sub_router.update_shared_weight(broker_id, incarnation_id, &share_group, &filter, local_members);
                            }
                        }
                        Ok(MeshMsg::AtgAdvance { min_epoch }) => {
                            let _ = ctx.atg.reload_if_behind(min_epoch).await;
                        }
                        Ok(MeshMsg::BindingInvalidate) => {
                            ctx.catalog.invalidate_all();
                            let _ = ctx.bindings.reload().await;
                        }
                        Ok(MeshMsg::PartitionHwmAdvance { stream_id, new_hwm }) => {
                            ctx.log_manager.notify_offset(stream_id, new_hwm);
                        }
                        Ok(_) => {}
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            warn!("broker mesh control loop lagged by {n} messages; refreshing routes & ATG");
                            hydrate_sub_routes(&ctx.store, &ctx.registry, &ctx.sub_router).await;
                            let _ = ctx.atg.reload().await;
                            let _ = ctx.bindings.reload().await;
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

fn spawn_expiry_cleanup_loop(
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut rx = ctx.registry.subscribe_expired();
        loop {
            tokio::select! {
                res = rx.recv() => {
                    if let Ok(ev) = res {
                        ctx.sub_router.remove_broker_incarnation(ev.broker_id, ev.incarnation_id);
                        ctx.mesh.evict_peer(ev.broker_id);
                        if ctx.registry.is_controller() {
                            let _ = ctx
                                .store
                                .delete_broker_routes(ev.broker_id, ev.incarnation_id)
                                .await;
                        }
                    }
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}
