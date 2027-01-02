//! Independent control plane for partition maps and opt-in automatic PS failover.
pub mod broker;
pub mod controller;
pub mod errors;
pub mod health;
mod layout;
mod model;
mod mysql;
mod raft;
#[path = "../../common/src/rocksdb_store.rs"]
pub(crate) mod rocksdb_store;
mod router;
pub mod scheduler;
use router::PmRequestRouter;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::RwLock;
mod wire;
pub use common::config::{
    BrokerMetadataConfig, FailoverConfig, MetadataBackendKind, MysqlConfig, PartitionManagerConfig,
    RaftConfig, RaftPeerConfig, RocksDbConfig,
};
use controller::Target;
pub use controller::{FailoverMetricsSnapshot, LivenessTracker};
pub use errors::*;
pub use model::*;
pub use raft::Peer;
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct View {
    pub term: u64,
    pub catalog: Catalog,
}

#[allow(clippy::large_enum_variant)]
enum Backend {
    Mysql(mysql::Store),
    Raft(raft::Store),
}
pub(crate) struct Local {
    peer: Peer,
    cluster: String,
    backend: Backend,
    heartbeat_timeout: Duration,
    registration_gate: RwLock<()>,
    liveness: Arc<controller::LivenessTracker>,
}

pub struct PartitionManager {
    local: Arc<Local>,
    peer_addr: SocketAddr,
    router: PmRequestRouter,
    admission: AdmissionControl,
    metrics: Arc<controller::FailoverMetrics>,
    pm_metrics: Arc<health::PmMetrics>,
    listener: tokio::task::JoinHandle<()>,
    health_server: Option<tokio::task::JoinHandle<()>>,
    reconciler_stop: tokio::sync::watch::Sender<bool>,
    reconciler: tokio::task::JoinHandle<()>,
}

/// Per-class admission semaphores reserving PM control capacity for lifecycle/renewal traffic.
struct AdmissionControl {
    lifecycle: tokio::sync::Semaphore,
    ordinary: tokio::sync::Semaphore,
    bulk: tokio::sync::Semaphore,
}

impl Default for AdmissionControl {
    fn default() -> Self {
        Self {
            lifecycle: tokio::sync::Semaphore::new(64),
            ordinary: tokio::sync::Semaphore::new(128),
            bulk: tokio::sync::Semaphore::new(16),
        }
    }
}

impl AdmissionControl {
    fn try_acquire(
        &self,
        class: partition_api::broker::PmAdmissionClass,
    ) -> Option<tokio::sync::SemaphorePermit<'_>> {
        match class {
            partition_api::broker::PmAdmissionClass::Lifecycle => self.lifecycle.try_acquire().ok(),
            partition_api::broker::PmAdmissionClass::Ordinary => self.ordinary.try_acquire().ok(),
            partition_api::broker::PmAdmissionClass::Bulk => self.bulk.try_acquire().ok(),
        }
    }
}
impl Drop for PartitionManager {
    fn drop(&mut self) {
        let _ = self.reconciler_stop.send(true);
        self.reconciler.abort();
        self.listener.abort();
        if let Some(h) = &self.health_server {
            h.abort();
        }
    }
}
impl PartitionManager {
    pub async fn start(config: PartitionManagerConfig) -> Result<Self> {
        Self::start_with_peer_listener(config, None).await
    }

    /// Start [`PartitionManager`] using an optional pre-bound internal peer/Raft listener.
    pub async fn start_with_peer_listener(
        mut config: PartitionManagerConfig,
        peer_listener: Option<TcpListener>,
    ) -> Result<Self> {
        layout::validate(&mut config)?;
        let cluster = config.cluster.clone();
        if cluster.is_empty() || cluster.len() > 128 {
            return InvalidConfigSnafu {
                message: "invalid PM cluster name",
            }
            .fail();
        }
        let policy = broker::policy_from_config(&config.broker_metadata);
        if let Err(err) = partition_api::broker::validate::validate_policy(&policy) {
            return InvalidConfigSnafu {
                message: format!("invalid [broker_metadata]: {err:?}"),
            }
            .fail();
        }
        let pm_metrics = Arc::new(health::PmMetrics::default());
        let backend_label = match config.metadata_backend {
            MetadataBackendKind::Mysql => "mysql",
            MetadataBackendKind::Raft => "raft",
        };
        let (backend, peer, socket) = match config.metadata_backend {
            MetadataBackendKind::Mysql => {
                config
                    .mysql
                    .validate()
                    .map_err(|message| InvalidConfigSnafu { message }.build())?;
                if config.node_id == 0
                    || config.peer_addr.is_empty()
                    || config.peer_addr.len() > 512
                    || !(500..=60000).contains(&config.lease_ms)
                {
                    return InvalidConfigSnafu {
                        message: "invalid PM node_id, peer_addr or lease_ms",
                    }
                    .fail();
                }
                let socket = match peer_listener {
                    Some(s) => s,
                    None => TcpListener::bind(&config.peer_addr).await?,
                };
                let addr = socket.local_addr()?;
                if addr.ip().is_unspecified() {
                    return InvalidConfigSnafu {
                        message: "PM peer_addr must be reachable",
                    }
                    .fail();
                }
                let peer = Peer {
                    id: config.node_id,
                    addr: addr.to_string(),
                };
                let store = mysql::Store::start(
                    cluster.clone(),
                    &config.mysql.url(),
                    config.mysql.mysql_max_connections,
                    peer.clone(),
                    Duration::from_millis(config.lease_ms),
                    policy,
                )
                .await?;
                (Backend::Mysql(store), peer, socket)
            }
            MetadataBackendKind::Raft => {
                let peer = config
                    .raft
                    .raft_peers
                    .iter()
                    .find(|p| p.node_id == config.raft.raft_node_id)
                    .map(|p| Peer {
                        id: p.node_id,
                        addr: p.raft_addr.clone(),
                    })
                    .ok_or_else(|| {
                        InvalidConfigSnafu {
                            message: "PM node absent from peer list",
                        }
                        .build()
                    })?;
                let (store, socket) = raft::Store::start(
                    cluster.clone(),
                    &config.raft,
                    config.raft_bootstrap,
                    &config.rocksdb,
                    policy,
                    Arc::clone(&pm_metrics),
                    peer_listener,
                )
                .await?;
                (Backend::Raft(store), peer, socket)
            }
        };
        let peer_addr = socket.local_addr()?;
        let liveness = Arc::new(controller::LivenessTracker::default());
        let metrics = Arc::new(controller::FailoverMetrics::default());
        let local = Arc::new(Local {
            backend,
            registration_gate: RwLock::new(()),
            heartbeat_timeout: Duration::from_millis(config.failover.heartbeat_timeout_ms.max(100)),
            cluster,
            peer,
            liveness: liveness.clone(),
        });
        let listener = tokio::spawn(router::listen(socket, Arc::downgrade(&local)));
        let (reconciler_stop, stop_rx) = tokio::sync::watch::channel(false);
        let health_server = if !config.health_listen.trim().is_empty() {
            Some(
                health::spawn_health_server(
                    &config.health_listen,
                    backend_label,
                    Arc::clone(&pm_metrics),
                    metrics.clone(),
                    stop_rx.clone(),
                )
                .await?,
            )
        } else {
            None
        };
        let reconciler = controller::spawn_reconciler(
            local.clone(),
            liveness,
            metrics.clone(),
            config.failover,
            config.tables,
            stop_rx,
        );
        Ok(Self {
            local,
            peer_addr,
            router: PmRequestRouter::default(),
            admission: AdmissionControl::default(),
            metrics,
            pm_metrics,
            listener,
            health_server,
            reconciler_stop,
            reconciler,
        })
    }
    /// The bound internal peer/Raft listener address.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }
    /// Snapshot of automatic PS failover controller counters and active blocked reasons.
    pub fn failover_metrics(&self) -> FailoverMetricsSnapshot {
        self.metrics.snapshot()
    }
    /// Local-only operations for leadership probes and backend tests. RPCs go through the router.
    pub async fn view(&self) -> Result<View> {
        self.local.view().await
    }
    pub async fn execute(&self, command: Command) -> Result<Outcome> {
        self.local.execute(command).await
    }
    pub async fn stop(&self) -> Result<()> {
        let _ = self.reconciler_stop.send(true);
        self.reconciler.abort();
        self.listener.abort();
        if let Some(h) = &self.health_server {
            h.abort();
        }
        self.local.stop().await
    }
}
impl Local {
    pub async fn view(&self) -> Result<View> {
        match &self.backend {
            Backend::Mysql(s) => s.view().await,
            Backend::Raft(s) => s.view().await,
        }
    }
    pub async fn execute(&self, cmd: Command) -> Result<Outcome> {
        let target = match cmd.change {
            // Only the leader reconciler may commit a configured layout.
            Change::BootstrapManaged { .. } | Change::Enroll { .. } => {
                return Ok(Err(Rejection::InvalidRequest));
            }
            Change::Assign {
                partition,
                server_id,
                ..
            }
            | Change::BeginMove {
                partition,
                target: server_id,
                ..
            }
            | Change::BeginFailover {
                partition,
                target: server_id,
                ..
            }
            | Change::RetargetPending {
                partition,
                new_target: server_id,
                ..
            } => Some((partition, Target::New(server_id))),
            Change::Claim {
                partition, session, ..
            } => Some((partition, Target::Claim(session))),
            _ => None,
        };
        if let Some((partition, target)) = target {
            let view = self.view().await?;
            // Older revisions may be lost-ack retries. Let the durable receipt decide those.
            if view.term != cmd.term {
                return Ok(Err(Rejection::StaleTerm));
            }
            if cmd.expected_revision > view.catalog.map.revision {
                return Ok(Err(Rejection::StaleRevision));
            }
            if view.catalog.map.revision == cmd.expected_revision
                && let Some(spec) = view.catalog.find_spec(partition)
                && !self
                    .liveness
                    .accepts_target(&view, spec, target, self.heartbeat_timeout)
            {
                return Ok(Err(Rejection::InvalidServer));
            }
        }
        self.commit(cmd).await
    }

    async fn commit(&self, cmd: Command) -> Result<Outcome> {
        if serde_json::to_vec(&cmd)?.len() > 512 * 1024 {
            return Ok(Err(Rejection::Capacity));
        }
        match &self.backend {
            Backend::Mysql(s) => s.execute(cmd).await,
            Backend::Raft(s) => s.execute(cmd).await,
        }
    }
    pub async fn stop(&self) -> Result<()> {
        match &self.backend {
            Backend::Mysql(s) => s.stop().await,
            Backend::Raft(s) => s.stop().await,
        }
    }
}

pub use partition_api::control::{PmReply as Reply, PmRequest as Request};

impl Local {
    async fn handle(&self, request: Request) -> Result<Reply> {
        match request {
            Request::View => self.view().await.map(|v| {
                Reply::View(ControlView {
                    term: v.term,
                    catalog: v.catalog.into(),
                })
            }),
            Request::Map => self.view().await.map(|v| Reply::Map(v.catalog.map)),
            Request::Execute(cmd) => self.execute(cmd).await.map(Reply::Outcome),
            Request::Directory { cluster } if cluster == self.cluster => {
                let view = self.view().await?;
                let c = view.catalog;
                Ok(Reply::Directory(Directory {
                    heartbeat_timeout_ms: self.heartbeat_timeout.as_millis() as u64,
                    term: view.term,
                    map: c.map,
                    pending: c.pending,
                    sessions: c.sessions,
                    transfers: c.transfers,
                    writer_tokens: c.writer_tokens,
                    recovery_floors: c.recovery_floors,
                }))
            }
            Request::Publish { cluster, command }
                if cluster == self.cluster
                    && matches!(
                        command.change,
                        Change::Ready { .. }
                            | Change::Release { .. }
                            | Change::Claim { .. }
                            | Change::RecordWalFence { .. }
                    ) =>
            {
                self.execute(command).await.map(Reply::Outcome)
            }
            Request::Enroll {
                cluster,
                term,
                expected_revision,
                boot,
            } if cluster == self.cluster => self
                .enroll(term, expected_revision, boot)
                .await
                .map(Reply::Outcome),
            Request::Heartbeat { cluster, report } if cluster == self.cluster => {
                self.heartbeat(report).await
            }
            Request::Broker { cluster, call } if cluster == self.cluster => {
                if let Err(err) =
                    partition_api::broker::validate::validate_broker_call(&cluster, &call)
                {
                    return Ok(Reply::Broker(partition_api::broker::BrokerReply::Rejected(
                        err,
                    )));
                }
                self.handle_broker(call).await
            }
            _ => Ok(Reply::Unavailable),
        }
    }

    async fn handle_broker(&self, call: partition_api::broker::BrokerCall) -> Result<Reply> {
        let reply = match (&self.backend, &call) {
            (Backend::Mysql(s), partition_api::broker::BrokerCall::Query(q)) => {
                s.broker_query(q).await?
            }
            (Backend::Mysql(s), partition_api::broker::BrokerCall::Mutate(m)) => {
                s.broker_mutate(&self.cluster, m).await?
            }
            (Backend::Raft(s), partition_api::broker::BrokerCall::Query(q)) => {
                s.broker_query(q).await?
            }
            (Backend::Raft(s), partition_api::broker::BrokerCall::Mutate(m)) => {
                s.broker_mutate(m).await?
            }
        };
        Ok(Reply::Broker(reply))
    }
}

/// Listener scope enforced on every decoded frame of a PM control connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ListenerScope {
    /// Dedicated lifecycle listener (`lifecycle_listen`): accepts ONLY `PmAdmissionClass::Lifecycle`.
    Lifecycle,
    /// General control listener (`listen`): accepts ONLY `Ordinary` and `Bulk` classes.
    General,
    /// Legacy single-listener test helper accepting all classes.
    All,
}

impl ListenerScope {
    #[inline]
    fn allows(self, class: partition_api::broker::PmAdmissionClass) -> bool {
        use partition_api::broker::PmAdmissionClass;
        match self {
            Self::Lifecycle => matches!(class, PmAdmissionClass::Lifecycle),
            Self::General => matches!(class, PmAdmissionClass::Ordinary | PmAdmissionClass::Bulk),
            Self::All => true,
        }
    }
}

async fn control(
    mut io: tokio::net::TcpStream,
    pm: Arc<PartitionManager>,
    scope: ListenerScope,
) -> Result<()> {
    let _ = io.set_nodelay(true);
    const IDLE_TIMEOUT: Duration = Duration::from_secs(30);
    loop {
        let raw =
            match tokio::time::timeout(IDLE_TIMEOUT, wire::receive_bytes(&mut io, 1024 * 1024))
                .await
            {
                Ok(Ok(raw)) => raw,
                Ok(Err(_)) | Err(_) => return Ok(()),
            };
        let start = partition_api::rpc::now_ms()?;
        let msg = partition_api::fb_codec::pm::decode_control_request(&raw)?;
        let deadline = msg.deadline_ms.unwrap_or(start + 5000);
        let class = msg.request.admission_class();
        if !scope.allows(class) {
            let reply = match msg.request {
                Request::Broker { .. } => {
                    Reply::Broker(partition_api::broker::BrokerReply::Rejected(
                        partition_api::broker::BrokerError::Invalid {
                            message: format!(
                                "request class {class:?} rejected on PM listener scope {scope:?}"
                            ),
                        },
                    ))
                }
                _ => Reply::Unavailable,
            };
            pm.pm_metrics
                .record_outcome(class, health::MetricOutcome::Rejected);
            let encoded = partition_api::fb_codec::pm::encode_control_reply(&reply);
            wire::send_bytes(&mut io, &encoded, 4 * 1024 * 1024).await?;
            continue;
        }
        let reply = match pm.admission.try_acquire(class) {
            Some(_permit) => {
                let req_timeout =
                    Duration::from_millis(deadline.saturating_sub(start).clamp(50, 12_000));
                match tokio::time::timeout(
                    req_timeout,
                    pm.router.dispatch(&pm.local, msg.request, deadline),
                )
                .await
                {
                    Ok(reply) => reply,
                    Err(_) => Reply::Unavailable,
                }
            }
            None => match msg.request {
                Request::Broker { .. } => {
                    Reply::Broker(partition_api::broker::BrokerReply::Rejected(
                        partition_api::broker::BrokerError::Busy,
                    ))
                }
                _ => Reply::Unavailable,
            },
        };
        let outcome = match &reply {
            Reply::Unavailable => health::MetricOutcome::Unavailable,
            Reply::Broker(partition_api::broker::BrokerReply::Rejected(
                partition_api::broker::BrokerError::Busy,
            )) => health::MetricOutcome::Busy,
            Reply::Broker(partition_api::broker::BrokerReply::Rejected(err)) => {
                if matches!(err, partition_api::broker::BrokerError::Fenced) {
                    pm.pm_metrics
                        .fences_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                } else if matches!(err, partition_api::broker::BrokerError::NotCoordinator) {
                    pm.pm_metrics
                        .stale_claims_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                health::MetricOutcome::Rejected
            }
            _ => health::MetricOutcome::Ok,
        };
        pm.pm_metrics.record_outcome(class, outcome);
        let encoded = partition_api::fb_codec::pm::encode_control_reply(&reply);
        wire::send_bytes(&mut io, &encoded, 4 * 1024 * 1024).await?;
    }
}

/// Serve a single PM listener with an explicit [`ListenerScope`] and bounded connection accept cap.
pub async fn serve_scoped(
    socket: TcpListener,
    pm: Arc<PartitionManager>,
    scope: ListenerScope,
    max_conns: usize,
) -> Result<()> {
    let cap = max_conns.max(1);
    let mut jobs = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            Some(_) = jobs.join_next() => {},
            incoming = socket.accept(), if jobs.len() < cap => {
                let (io, _) = incoming?;
                jobs.spawn(control(io, pm.clone(), scope));
            }
        }
    }
}

/// Production dual-listener PM server isolating lifecycle accept/connection budgets from
/// ordinary/bulk broker metadata traffic.
pub async fn serve_dual(
    general_socket: TcpListener,
    lifecycle_socket: TcpListener,
    pm: Arc<PartitionManager>,
) -> Result<()> {
    let general = serve_scoped(general_socket, pm.clone(), ListenerScope::General, 512);
    let lifecycle = serve_scoped(lifecycle_socket, pm, ListenerScope::Lifecycle, 256);
    tokio::select! {
        r = general => r,
        r = lifecycle => r,
    }
}

/// Trusted control network only. Forwarded requests use a separate peer framing domain.
pub async fn serve(socket: TcpListener, pm: Arc<PartitionManager>) -> Result<()> {
    serve_scoped(socket, pm, ListenerScope::All, 512).await
}
