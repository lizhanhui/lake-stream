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
pub mod producer;
pub mod publish;
pub mod record_batch;
pub mod routing;
pub mod security;
pub mod storage;
pub mod sub_router;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use client::ClusterClient;
use kv_store::memory::MemoryKvStore;
use kv_store::{KvStore, KvWriteOp};
use log::{debug, warn};
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::atg::AdaptiveTrieGeneralization;
use crate::catalog::TopicCatalog;
use crate::cluster::BrokerRegistry;
use crate::config::{BoundBrokerPorts, BrokerConfig};
use crate::coordinator::GroupCoordinator;
use crate::errors::{BrokerError, InvalidConfigSnafu};
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::metadata::BrokerMetadataStore;
use crate::metrics::BrokerMetrics;
use crate::producer::ProducerIdAllocator;
use crate::publish::PublishRouter;
use crate::routing::BindingStore;
use crate::security::SecurityServices;
use crate::storage::PartitionLogManager;
use crate::sub_router::{ClusterSubRouter, compute_filters_crc32};

/// Optional dependency overrides passed to [`BrokerContext::start_with_options`].
#[derive(Default)]
pub struct BrokerStartOptions {
    /// Custom [`KvStore`] backend (e.g., shared [`MemoryKvStore`] in multi-broker tests).
    pub kv: Option<Arc<dyn KvStore>>,
    /// Custom [`SecurityServices`] bundle (AuthN, AuthZ, Audit). Defaults to
    /// [`SecurityServices::from_config`].
    pub security: Option<Arc<SecurityServices>>,
}

/// Shared protocol-agnostic runtime context for a stateless `lake-broker` node.
///
/// Protocol adapters (`protocol-kafka`, `protocol-mqtt`, and future AMQP/NATS adapters)
/// hold `Arc<BrokerContext>` symmetrically to share the topic catalog, routing bindings,
/// `AdaptiveTrieGeneralization`, LakeStream partition log manager, `BrokerMesh`,
/// `ClusterSubRouter`, `PublishRouter`, external `KvStore`, consumer group coordinator,
/// security/audit services, and cluster membership.
pub struct BrokerContext {
    pub config: BrokerConfig,
    pub store: BrokerMetadataStore,
    pub kv: Arc<dyn KvStore>,
    pub security: Arc<SecurityServices>,
    pub registry: Arc<BrokerRegistry>,
    pub mesh: Arc<BrokerMesh>,
    pub catalog: Arc<TopicCatalog>,
    pub bindings: Arc<BindingStore>,
    pub atg: Arc<AdaptiveTrieGeneralization>,
    pub log_manager: Arc<PartitionLogManager>,
    pub sub_router: Arc<ClusterSubRouter>,
    pub publish_router: Arc<PublishRouter>,
    pub coordinator: Arc<GroupCoordinator>,
    pub producer_ids: Arc<ProducerIdAllocator>,
    pub metrics: Arc<BrokerMetrics>,
    shutdown_tx: watch::Sender<bool>,
    bg_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl BrokerContext {
    /// Connect to MySQL + configured `KvStore`, apply in-place broker schema, bind `BrokerMesh`,
    /// connect to LakeStream StreamManagers, register this broker node, and start shared
    /// background services (including optional `/healthz` + `/readyz` + `/metrics` HTTP server).
    pub async fn start(
        config: BrokerConfig,
        bound_ports: BoundBrokerPorts,
    ) -> Result<Arc<Self>, BrokerError> {
        Self::start_with_options(config, bound_ports, BrokerStartOptions::default()).await
    }

    /// Start [`BrokerContext`] with explicit [`BrokerStartOptions`] (custom `KvStore` and/or
    /// `SecurityServices`).
    pub async fn start_with_options(
        config: BrokerConfig,
        mut bound_ports: BoundBrokerPorts,
        options: BrokerStartOptions,
    ) -> Result<Arc<Self>, BrokerError> {
        let kv = match options.kv {
            Some(kv) => kv,
            None => build_kv_store(&config).await?,
        };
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
            kafka_port: config
                .advertise_kafka_port
                .unwrap_or(bound_ports.kafka_port),
            mqtt_port: config.advertise_mqtt_port.unwrap_or(bound_ports.mqtt_port),
            mesh_port: bound_ports.mesh_port,
        };

        let cluster_client = Arc::new(ClusterClient::new(config.stream_manager_addrs.clone()));
        let metrics = Arc::new(BrokerMetrics::default());

        let registry = BrokerRegistry::start(
            store.clone(),
            config.cluster_id.clone(),
            config.broker_id,
            advertise_host,
            advertised_ports,
            config.rack.clone(),
            Duration::from_millis(config.heartbeat_interval_ms.max(200)),
            Duration::from_millis(config.broker_ttl_ms.max(1_000)),
        )
        .await?;

        let mesh = BrokerMesh::start(mesh_listener, registry.clone())?;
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

        // Hydrate ClusterSubRouter from KvStore for all currently live peers.
        hydrate_sub_routes(&kv, &registry, &sub_router).await;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let ctx = Arc::new(Self {
            config: config.clone(),
            store,
            kv,
            security,
            registry,
            mesh,
            catalog,
            bindings,
            atg,
            log_manager,
            sub_router,
            publish_router,
            coordinator,
            producer_ids,
            metrics,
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

    /// Build the cluster-scoped KV prefix for a broker's persisted subscription routes:
    /// `/{cluster_id}\0route/broker/{broker_id:08x}/{incarnation_id:016x}/`.
    pub fn broker_route_kv_prefix(&self, broker_id: i32, incarnation_id: u64) -> Vec<u8> {
        broker_route_prefix(&self.config.cluster_id, broker_id, incarnation_id)
    }

    /// Gracefully stop background loops, coordinator sweepers, `BrokerMesh`, and deregister
    /// this broker from MySQL.
    pub async fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
        let tasks: Vec<JoinHandle<()>> = std::mem::take(&mut *self.bg_tasks.lock());
        for h in tasks {
            let _ = h.await;
        }
        self.coordinator.stop().await;
        self.mesh.stop().await;
        self.registry.stop().await;
    }
}

pub fn broker_route_prefix(cluster_id: &str, broker_id: i32, incarnation_id: u64) -> Vec<u8> {
    format!("/{cluster_id}\0route/broker/{broker_id:08x}/{incarnation_id:016x}/").into_bytes()
}

async fn build_kv_store(config: &BrokerConfig) -> Result<Arc<dyn KvStore>, BrokerError> {
    match config.kv_backend.to_ascii_lowercase().as_str() {
        "" | "memory" => Ok(Arc::new(MemoryKvStore::new())),
        "tikv" => {
            #[cfg(feature = "tikv")]
            {
                let tikv_cfg = kv_store::tikv::TikvConfig {
                    pd_endpoints: config.tikv_pd_endpoints.clone(),
                    timeout: Duration::from_millis(config.tikv_timeout_ms.max(500)),
                    ca_path: config.tikv_ca_path.as_ref().map(PathBuf::from),
                    cert_path: config.tikv_cert_path.as_ref().map(PathBuf::from),
                    key_path: config.tikv_key_path.as_ref().map(PathBuf::from),
                    keyspace: config.tikv_keyspace.clone(),
                };
                let store = kv_store::tikv::TikvStore::connect(&tikv_cfg).await?;
                Ok(Arc::new(store))
            }
            #[cfg(not(feature = "tikv"))]
            {
                InvalidConfigSnafu {
                    message: "kv_backend = 'tikv' requires the 'tikv' feature",
                }
                .fail()
            }
        }
        other => InvalidConfigSnafu {
            message: format!("unsupported kv_backend '{other}' (expected 'memory' or 'tikv')"),
        }
        .fail(),
    }
}

async fn hydrate_sub_routes(
    kv: &Arc<dyn KvStore>,
    registry: &BrokerRegistry,
    sub_router: &ClusterSubRouter,
) {
    let cluster = registry.cluster_id();
    for peer in registry.live_brokers() {
        sub_router.set_live_incarnation(peer.broker_id, peer.incarnation_id);
        let prefix = broker_route_prefix(cluster, peer.broker_id, peer.incarnation_id);
        match kv.scan_prefix(&prefix, 65_536).await {
            Ok(pairs) => {
                let filters: Vec<String> = pairs
                    .into_iter()
                    .filter_map(|(k, _)| {
                        k.strip_prefix(prefix.as_slice())
                            .and_then(|rest| std::str::from_utf8(rest).ok())
                            .map(str::to_string)
                    })
                    .collect();
                if !filters.is_empty() {
                    sub_router.replace_broker_routes(peer.broker_id, peer.incarnation_id, &filters);
                }
            }
            Err(e) => {
                debug!(
                    "failed to hydrate sub routes for broker {}: {e}",
                    peer.broker_id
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
                                let prefix = ctx.broker_route_kv_prefix(broker_id, incarnation_id);
                                let kv_matched = if let Ok(pairs) = ctx.kv.scan_prefix(&prefix, 65_536).await {
                                    let filters: Vec<String> = pairs
                                        .into_iter()
                                        .filter_map(|(k, _)| {
                                            k.strip_prefix(prefix.as_slice())
                                                .and_then(|rest| std::str::from_utf8(rest).ok())
                                                .map(str::to_string)
                                        })
                                        .collect();
                                    if compute_filters_crc32(&filters) == crc32 {
                                        ctx.sub_router.replace_broker_routes(broker_id, incarnation_id, &filters);
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                // If KV is lagging or a checkpoint failed, request the authoritative
                                // RAM snapshot directly from the owning broker instead of installing stale KV!
                                if !kv_matched {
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
                            hydrate_sub_routes(&ctx.kv, &ctx.registry, &ctx.sub_router).await;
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
                            let prefix = ctx.broker_route_kv_prefix(ev.broker_id, ev.incarnation_id);
                            if let Ok(pairs) = ctx.kv.scan_prefix(&prefix, 65_536).await && !pairs.is_empty() {
                                let ops: Vec<KvWriteOp> = pairs
                                    .into_iter()
                                    .map(|(k, _)| KvWriteOp::Delete { key: k.to_vec() })
                                    .collect();
                                let _ = ctx.kv.write_batch(ops).await;
                            }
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
