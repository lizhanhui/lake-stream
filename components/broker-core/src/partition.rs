//! Shared KV routing and embedded partition server lifecycle.
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use client::ClusterClient;
use common::config::MAX_REPLICATION_FACTOR;
use partition_client::control::{
    Change, Directory, Pending, PsHeartbeat, PsRangeState, PsRangeStatus, Server,
};
use partition_client::rpc::{Auth, MAX_TIMEOUT_MS};
use partition_client::{
    Error, Managers, PartitionClient, Result, StaleRouteSnafu, StorageSnafu, invalid,
};
use partition_server::{
    DEFAULT_RECEIPT_TTL_MS, GRANT, HostConfig, MIN_RECEIPT_TTL_MS, ManagedOpen, PartitionServer,
    ServerMetricsSnapshot, SlateDbConfig, WalStorageClass,
};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::config::BrokerConfig;

pub const DEFAULT_PARTITION_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_PARTITION_REPLICATION_FACTOR: u8 = 3;
pub const DEFAULT_PARTITION_MAX_IN_FLIGHT: usize = 1;
pub const DEFAULT_PARTITION_KEEPALIVE_MS: u64 = 5_000;
pub const DEFAULT_PARTITION_CONCURRENCY: usize = 64;
pub const DEFAULT_PARTITION_L0_FLUSH_INTERVAL_SECS: u64 = 300;

/// Mandatory embedded Partition Server and routed KV client configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PartitionConfig {
    /// Partition Manager control endpoints (`host:port`).
    pub manager_addrs: Vec<String>,
    /// Partition Server RPC TCP listener port (must be nonzero in TOML; `0` binds ephemeral in tests).
    pub port: u16,
    /// Environment variable name holding the shared PS RPC HMAC key (>= 32 bytes).
    pub rpc_key_env: String,
    /// Client RPC deadline timeout in milliseconds.
    pub timeout_ms: u64,
    /// LakeStream WAL replication factor for hosted ranges (default `3`).
    pub replication_factor: u8,
    /// Maximum concurrent in-flight WAL appends per hosted range (`1..=5`, default `1`).
    pub max_in_flight: usize,
    /// LakeStream WAL producer keepalive interval in milliseconds (default `5000`).
    pub keepalive_ms: u64,
    /// Maximum concurrent RPC dispatch slots on this Partition Server (`1..=4096`, default `64`).
    pub concurrency: usize,
    /// Periodic dirty-only L0 memtable flush interval in seconds (`0` disables; default `300`).
    pub l0_flush_interval_secs: u64,
    /// LakeStream storage class for hosted range WAL streams (`journal_s3` default, or `s3`).
    pub storage_class: WalStorageClass,
    /// Failure domain (AZ / rack) advertised in PS heartbeats for placement/failover spread.
    pub failure_domain: String,
    /// Maximum ranges this host can serve (`0` = default `64`).
    pub capacity_ranges: u32,
    /// Per-group idempotency receipt TTL in milliseconds (`0` = default 1 hour, minimum `60000`).
    pub receipt_ttl_ms: u64,
    /// Optional SlateDB L0 memtable, backpressure, and compactor tuning (`partition.slatedb.*`).
    #[serde(default)]
    pub slatedb: SlateDbConfig,
}

impl Default for PartitionConfig {
    fn default() -> Self {
        Self {
            manager_addrs: Vec::new(),
            port: 0,
            rpc_key_env: String::new(),
            timeout_ms: DEFAULT_PARTITION_TIMEOUT_MS,
            replication_factor: DEFAULT_PARTITION_REPLICATION_FACTOR,
            max_in_flight: DEFAULT_PARTITION_MAX_IN_FLIGHT,
            keepalive_ms: DEFAULT_PARTITION_KEEPALIVE_MS,
            concurrency: DEFAULT_PARTITION_CONCURRENCY,
            l0_flush_interval_secs: DEFAULT_PARTITION_L0_FLUSH_INTERVAL_SECS,
            storage_class: WalStorageClass::JournalS3,
            failure_domain: String::new(),
            capacity_ranges: 0,
            receipt_ttl_ms: DEFAULT_RECEIPT_TTL_MS,
            slatedb: SlateDbConfig::default(),
        }
    }
}

fn invalid_io(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl PartitionConfig {
    pub fn managers(&self, cluster_id: &str) -> Managers {
        Managers {
            cluster: cluster_id.to_owned(),
            endpoints: self.manager_addrs.clone(),
        }
    }

    pub fn bind_addr(&self, bind_ip: &str) -> String {
        format!("{bind_ip}:{}", self.port)
    }

    pub(crate) fn validate(&self, require_port: bool) -> io::Result<()> {
        if self.manager_addrs.is_empty()
            || self.manager_addrs.iter().any(|addr| addr.trim().is_empty())
        {
            return Err(invalid_io("partition.manager_addrs is required"));
        }
        if require_port && self.port == 0 {
            return Err(invalid_io("partition.port must be nonzero"));
        }
        if self.rpc_key_env.trim().is_empty() {
            return Err(invalid_io("partition.rpc_key_env is required"));
        }
        if !(1..=MAX_TIMEOUT_MS).contains(&self.timeout_ms) {
            return Err(invalid_io("invalid partition.timeout_ms"));
        }
        if self.storage_class == WalStorageClass::Memory
            || !(1..=MAX_REPLICATION_FACTOR).contains(&usize::from(self.replication_factor))
        {
            return Err(invalid_io(
                "partition requires a durable WAL and supported replication factor",
            ));
        }
        if !(1..=5).contains(&self.max_in_flight) {
            return Err(invalid_io("partition.max_in_flight must be in 1..=5"));
        }
        if self.keepalive_ms == 0 {
            return Err(invalid_io("partition.keepalive_ms must be nonzero"));
        }
        if !(1..=4096).contains(&self.concurrency) {
            return Err(invalid_io("partition.concurrency must be in 1..=4096"));
        }
        if self.receipt_ttl_ms != 0 && self.receipt_ttl_ms < MIN_RECEIPT_TTL_MS {
            return Err(invalid_io(
                "partition.receipt_ttl_ms must be 0 or at least 60000 ms",
            ));
        }
        self.slatedb
            .validate()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
        Ok(())
    }

    fn host_config(&self, server: Server, listen: String) -> HostConfig {
        HostConfig {
            server,
            listen,
            replication_factor: self.replication_factor,
            max_in_flight: self.max_in_flight,
            keepalive_ms: self.keepalive_ms,
            concurrency: self.concurrency,
            l0_flush_interval_secs: self.l0_flush_interval_secs,
            storage_class: self.storage_class,
            failure_domain: self.failure_domain.clone(),
            capacity_ranges: self.capacity_ranges,
            receipt_ttl_ms: self.receipt_ttl_ms,
            slatedb: self.slatedb.clone(),
            db_cache: None,
        }
    }
}

/// Pre-validated and pre-bound PS resources created before SQL/PM side effects.
pub(crate) struct PreparedPartition {
    auth: Auth,
    server: Arc<PartitionServer>,
    listener: TcpListener,
    listen: String,
    endpoint: String,
    port: u16,
}

impl PreparedPartition {
    pub(crate) fn port(&self) -> u16 {
        self.port
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

/// Owns the embedded Partition Server and routed KV client for a broker.
/// Stop protocol callers before closing it.
pub struct PartitionRuntime {
    pub kv: PartitionClient,
    managers: Managers,
    identity: Server,
    server: Arc<PartitionServer>,
    supervisor_ref: Arc<Supervisor>,
    listener: Mutex<Option<JoinHandle<()>>>,
    stop: watch::Sender<bool>,
    rpc_stop: watch::Sender<bool>,
    draining: Arc<AtomicBool>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    closed: Mutex<bool>,
}

impl Drop for PartitionRuntime {
    fn drop(&mut self) {
        self.draining.store(true, Ordering::Release);
        self.server.stop_admission();
        let _ = self.rpc_stop.send(true);
        let _ = self.stop.send(true);
        if let Some(task) = self.listener.get_mut() {
            task.abort();
        }
    }
}

impl PartitionRuntime {
    pub fn metrics_snapshot(&self) -> ServerMetricsSnapshot {
        self.server.metrics_snapshot()
    }

    pub(crate) fn identity(&self) -> &Server {
        &self.identity
    }

    pub(crate) fn managers(&self) -> &Managers {
        &self.managers
    }

    /// Only currently valid serving grants, never pending or expired assignments.
    pub fn hosted_status(&self) -> Vec<(u64, u64)> {
        self.server.hosted_status()
    }

    /// Stop accepting new range placements while protocol listeners drain.
    pub(crate) fn begin_drain(&self) {
        if !self.draining.swap(true, Ordering::AcqRel) {
            let supervisor = self.supervisor_ref.clone();
            tokio::spawn(async move {
                let _ =
                    tokio::time::timeout(Duration::from_millis(500), supervisor.send_heartbeat())
                        .await;
            });
        }
    }

    /// Stop placement, admission, grant renewal, RPC, supervisor and ranges once.
    pub async fn close(&self) -> Result<()> {
        let mut closed = self.closed.lock().await;
        if *closed {
            return Ok(());
        }
        self.begin_drain();
        self.server.stop_admission();
        let _ = self.rpc_stop.send(true);
        let _ = self.stop.send(true);
        if let Some(task) = self.listener.lock().await.take() {
            let _ = task.await;
        }
        if let Some(task) = self.supervisor.lock().await.take() {
            let _ = task.await;
        }
        let result = self.server.close().await;
        *closed = true;
        result
    }

    /// Validate credentials and prebind the PS RPC listener before SQL or PM side effects.
    pub(crate) async fn prepare(
        broker: &BrokerConfig,
        prebound_listener: Option<TcpListener>,
    ) -> Result<PreparedPartition> {
        let cfg = &broker.partition;
        cfg.validate(false)
            .map_err(|_| invalid("invalid partition configuration"))?;
        let auth =
            Auth::new(std::env::var(&cfg.rpc_key_env).map_err(|_| invalid("missing PS RPC key"))?)?;
        let server =
            Arc::new(PartitionServer::new_with_slatedb(cfg.concurrency, &cfg.slatedb).await?);
        let listener = match prebound_listener {
            Some(l) => l,
            None => TcpListener::bind(cfg.bind_addr(&broker.bind_ip))
                .await
                .map_err(|e| {
                    StorageSnafu {
                        message: e.to_string(),
                    }
                    .build()
                })?,
        };
        let local_addr = listener
            .local_addr()
            .map_err(|_| invalid("invalid PS listener"))?;
        let port = local_addr.port();
        let address = broker.resolved_advertise_host();
        let endpoint = match address.parse::<IpAddr>() {
            Ok(ip) => SocketAddr::new(ip, port).to_string(),
            Err(_) => format!("{}:{port}", address.to_ascii_lowercase()),
        };
        Ok(PreparedPartition {
            auth,
            server,
            listener,
            listen: local_addr.to_string(),
            endpoint,
            port,
        })
    }

    /// Enroll this PS boot with PM, start authenticated RPC and supervisor, and
    /// announce placement readiness before any protocol listener waits on tables.
    pub(crate) async fn start(
        prepared: PreparedPartition,
        broker: &BrokerConfig,
        client: Arc<ClusterClient>,
        fenced: watch::Receiver<bool>,
    ) -> Result<Self> {
        let cfg = &broker.partition;
        let cluster = broker.cluster_id.as_str();
        let pm = cfg.managers(cluster);
        let session = Uuid::new_v4();
        let boot = pm.prepare_enrollment(prepared.endpoint, session).await?;
        let (identity, directory) = pm.enroll(&boot).await?;
        if directory.map.servers.get(&identity.id) != Some(&identity)
            || directory.map.enrolled.get(&identity.id).copied() != Some(session)
        {
            return Err(invalid("PS registration mismatch"));
        }
        let kv = PartitionClient::routed(
            pm.clone(),
            directory.map,
            Some((identity.clone(), prepared.server.clone())),
            prepared.auth.clone(),
            cfg.timeout_ms,
        )?;
        let host = cfg
            .host_config(identity.clone(), prepared.listen)
            .with_db_cache(prepared.server.db_cache());
        let draining = Arc::new(AtomicBool::new(false));
        let (stop, stop_rx) = watch::channel(false);
        let (rpc_stop, rpc_stop_rx) = watch::channel(false);
        let supervisor = Arc::new(Supervisor {
            pm: pm.clone(),
            config: host,
            mqtt_table: broker.mqtt_retained_table_id,
            server: prepared.server.clone(),
            cluster: cluster.to_owned(),
            client,
            session,
            draining: draining.clone(),
            rpc_stop: rpc_stop.clone(),
            loading_ranges: StdMutex::new(BTreeMap::new()),
            failed_loads: StdMutex::new(BTreeMap::new()),
        });
        let listener =
            prepared
                .server
                .listen_with_stop(prepared.listener, prepared.auth, rpc_stop_rx);
        let supervisor_task = tokio::spawn(supervisor.clone().run(stop_rx, fenced));
        // Placement eligibility does not depend on owning any ranges or serving protocols.
        let _ = tokio::time::timeout(Duration::from_millis(500), supervisor.send_heartbeat()).await;
        Ok(Self {
            kv,
            managers: pm,
            identity,
            server: prepared.server,
            supervisor_ref: supervisor,
            listener: Mutex::new(Some(listener)),
            stop,
            rpc_stop,
            draining,
            supervisor: Mutex::new(Some(supervisor_task)),
            closed: Mutex::new(false),
        })
    }
}

struct Supervisor {
    pm: Managers,
    config: HostConfig,
    mqtt_table: u32,
    server: Arc<PartitionServer>,
    cluster: String,
    client: Arc<ClusterClient>,
    session: Uuid,
    draining: Arc<AtomicBool>,
    rpc_stop: watch::Sender<bool>,
    /// Actively loading `(partition_id -> (epoch, operation))`.
    loading_ranges: StdMutex<BTreeMap<u64, (u64, Uuid)>>,
    /// Keep failures visible to PM until it supersedes the operation.
    failed_loads: StdMutex<BTreeMap<u64, PsRangeStatus>>,
}

impl Supervisor {
    fn mine(&self, p: &Pending) -> bool {
        p.assignment.server_id == self.config.server.id
            && p.assignment.incarnation == self.config.server.incarnation
    }

    // Even without an SQS listener this broker can own ranges for SQS peers.
    // Only the cluster's dedicated MQTT table may use a weaker development WAL.
    fn check_durability(&self, p: &Pending) -> Result<()> {
        if p.assignment.range.table.0 != self.mqtt_table
            && (!matches!(
                self.config.storage_class,
                WalStorageClass::JournalS3 | WalStorageClass::S3
            ) || self.config.replication_factor < 3)
        {
            return Err(invalid(
                "non-MQTT broker ranges require JournalS3 or S3 with at least three replicas",
            ));
        }
        Ok(())
    }

    fn report_failure(&self, p: &Pending, error: Error) {
        let partition_id = p.assignment.range.id.0;
        let mut failed = self.failed_loads.lock().unwrap();
        if failed
            .get(&partition_id)
            .is_some_and(|f| f.operation == Some(p.operation))
        {
            return;
        }
        log::error!("partition load {} failed: {error}", p.operation);
        let state = match error {
            Error::Corrupt { .. } => PsRangeState::Blocked,
            _ => PsRangeState::Failed,
        };
        let report = PsRangeStatus {
            partition_id,
            epoch: p.assignment.epoch,
            operation: Some(p.operation),
            state,
            error: error.to_string(),
        };
        failed.insert(partition_id, report);
    }

    async fn load(&self, p: &Pending) -> Result<()> {
        let a = &p.assignment;
        let id = a.range.id.0;
        let session = self.session;
        let claimed = Pending {
            session: Some(session),
            ..p.clone()
        };
        let check = |d: &Directory| {
            d.map.servers.get(&a.server_id) == Some(&self.config.server)
                && d.pending.get(&id) == Some(&claimed)
        };
        let claim = Change::Claim {
            partition: a.range.id,
            operation: p.operation,
            session,
            incarnation: a.incarnation,
        };
        // Only this job can resolve an uncertain Claim. Never start another job
        // from a directory entry that is already claimed, even by this session.
        let d = loop {
            let result = self
                .pm
                .reconcile(claim.clone(), |d| {
                    if check(d) {
                        Ok(true)
                    } else if d.pending.get(&id) == Some(p)
                        && !self.draining.load(Ordering::Acquire)
                    {
                        Ok(false)
                    } else {
                        StaleRouteSnafu.fail()
                    }
                })
                .await;
            if !matches!(result, Ok(()) | Err(Error::Unavailable { .. })) {
                result?;
            }
            match self.pm.directory().await {
                Ok(d) if check(&d) => break d,
                Ok(d) if d.pending.get(&id) != Some(p) => return StaleRouteSnafu.fail(),
                Ok(_) | Err(Error::Unavailable { .. })
                    if !self.draining.load(Ordering::Acquire) =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok(_) => return StaleRouteSnafu.fail(),
                Err(e) => return Err(e),
            }
        };
        // A confirmed creator must finish provisioning even on graceful drain.
        // Its successor can only recover an existing generation, never create it.
        let spec_managed = d
            .map
            .tables
            .get(&a.range.table.0)
            .and_then(|t| {
                t.iter()
                    .find(|s| s.range == a.range && s.generation == a.generation)
            })
            .is_some_and(|s| s.managed_failover);
        let recovery_floor = d.recovery_floors.get(&id).copied().unwrap_or(0);
        let managed = if spec_managed || p.fencing {
            let pre_fenced = if a.epoch > 1 {
                let fence = self
                    .config
                    .fence_wal(
                        &d.map,
                        a,
                        &self.cluster,
                        self.client.clone(),
                        p.writer_token,
                        recovery_floor,
                    )
                    .await?;
                let record_fence = Change::RecordWalFence {
                    partition: a.range.id,
                    operation: p.operation,
                    session,
                    fence: fence.clone(),
                };
                self.pm
                    .reconcile(record_fence, |dir| {
                        if !check(dir) {
                            return StaleRouteSnafu.fail();
                        }
                        Ok(dir
                            .transfers
                            .get(&id)
                            .and_then(|t| t.wal_fence.as_ref())
                            .is_some_and(|existing| existing == &fence))
                    })
                    .await?;
                let fresh = self.pm.directory().await?;
                if !check(&fresh)
                    || fresh.transfers.get(&id).and_then(|t| t.wal_fence.as_ref()) != Some(&fence)
                    || self.draining.load(Ordering::Acquire)
                {
                    return StaleRouteSnafu.fail();
                }
                Some(fence)
            } else {
                None
            };
            Some(ManagedOpen {
                writer_token: p.writer_token,
                recovery_floor,
                pre_fenced,
            })
        } else {
            None
        };
        let loaded = self
            .config
            .load_managed(
                &d.map,
                a.clone(),
                &self.cluster,
                self.client.clone(),
                managed,
            )
            .await?;
        let ready = Change::Ready {
            partition: a.range.id,
            epoch: a.epoch,
            server_id: a.server_id,
            incarnation: a.incarnation,
            session,
            operation: p.operation,
            recovery: loaded.recovery.clone(),
        };
        let granted = |d: &Directory| {
            d.map.servers.get(&a.server_id) == Some(&self.config.server)
                && d.map.routes.get(&id) == Some(a)
                && d.sessions.get(&id) == Some(&session)
        };
        let grant = || async {
            self.pm
                .reconcile(ready.clone(), |d| {
                    if granted(d) {
                        Ok(true)
                    } else if check(d) {
                        Ok(false)
                    } else {
                        StaleRouteSnafu.fail()
                    }
                })
                .await?;
            let start = Instant::now();
            if !granted(&self.pm.directory().await?) {
                return StaleRouteSnafu.fail();
            }
            Ok(start + GRANT)
        };
        // A committed Ready removes the pending entry. Keep the inactive
        // writer until a fresh authoritative read proves or rejects this exact grant.
        let result = loop {
            if self.draining.load(Ordering::Acquire) {
                break StaleRouteSnafu.fail();
            }
            match grant().await {
                Err(Error::Unavailable { .. }) if !self.draining.load(Ordering::Acquire) => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                result => break result,
            }
        };
        match result {
            Ok(until) if !self.draining.load(Ordering::Acquire) => {
                self.server.activate(loaded, until).await
            }
            Ok(_) => {
                loaded.store.close().await?;
                StaleRouteSnafu.fail()
            }
            Err(e) => {
                loaded.store.close().await?;
                Err(e)
            }
        }
    }

    async fn release(
        &self,
        a: &partition_client::Assignment,
        operation: Uuid,
        revision: u64,
    ) -> Result<()> {
        let action = Change::Release {
            partition: a.range.id,
            operation,
            session: self.session,
            revision,
        };
        self.pm
            .reconcile(action, |d| {
                let movement = d
                    .transfers
                    .get(&a.range.id.0)
                    .ok_or_else(|| StaleRouteSnafu.build())?;
                if movement.operation != operation
                    || movement.source != *a
                    || movement.source_session != self.session
                {
                    return StaleRouteSnafu.fail();
                }
                Ok(movement.exclusion.is_some())
            })
            .await
    }

    async fn send_heartbeat(&self) -> Result<u64> {
        let hosted = self.server.hosted_status();
        let hosted_ranges = hosted.len() as u32;
        let mut ranges: Vec<PsRangeStatus> = hosted
            .into_iter()
            .map(|(partition_id, epoch)| PsRangeStatus {
                partition_id,
                epoch,
                operation: None,
                state: PsRangeState::Serving,
                error: String::new(),
            })
            .collect();
        for (&partition_id, &(epoch, op)) in self.loading_ranges.lock().unwrap().iter() {
            ranges.push(PsRangeStatus {
                partition_id,
                epoch,
                operation: Some(op),
                state: PsRangeState::Loading,
                error: String::new(),
            });
        }
        ranges.extend(self.failed_loads.lock().unwrap().values().cloned());
        let capacity_ranges = if self.config.capacity_ranges == 0 {
            64
        } else {
            self.config.capacity_ranges
        };
        let draining = self.draining.load(Ordering::Acquire);
        let report = PsHeartbeat {
            server_id: self.config.server.id,
            incarnation: self.config.server.incarnation,
            session: self.session,
            endpoint: self.config.server.endpoint.clone(),
            ready: !draining,
            draining,
            failure_domain: self.config.failure_domain.clone(),
            storage_class: self.config.storage_class.as_storage_class().as_u8(),
            replication_factor: self.config.replication_factor,
            capacity_ranges,
            hosted_ranges,
            supports_managed_failover: true,
            ranges,
        };
        self.pm.heartbeat(report).await
    }

    /// Keep renewal independent of slow storage work. Only successfully closed
    /// stores are eligible to report release. Never re-open an expired grant.
    async fn run(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        mut fenced: watch::Receiver<bool>,
    ) {
        let mut jobs = tokio::task::JoinSet::new();
        let mut retired = BTreeMap::new();
        let mut loading = BTreeSet::new();
        let mut releasing = BTreeSet::new();
        let mut flushing = false;
        let mut last_l0_flush = Instant::now();
        let l0_flush_interval = (self.config.l0_flush_interval_secs > 0)
            .then(|| Duration::from_secs(self.config.l0_flush_interval_secs));
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            if *fenced.borrow() {
                self.handle_fenced(&mut jobs).await;
                return;
            }
            tokio::select! {
                _ = stop.changed() => {
                    if *stop.borrow() {
                        break;
                    }
                    continue;
                }
                _ = fenced.changed() => {
                    if *fenced.borrow() {
                        self.handle_fenced(&mut jobs).await;
                        return;
                    }
                    continue;
                }
                _ = tick.tick() => {}
            }
            while let Some(done) = jobs.try_join_next() {
                match done {
                    Ok(Work::Drained(a, revision)) => {
                        retired.insert(a.range.id.0, (a, revision));
                    }
                    Ok(Work::Released(id)) => {
                        releasing.remove(&id);
                    }
                    Ok(Work::Loaded(id)) => {
                        loading.remove(&id);
                    }
                    Ok(Work::Flushed) => {
                        flushing = false;
                    }
                    Ok(Work::Failed) => {}
                    Err(e) => log::error!("partition lifecycle task failed: {e}"),
                }
            }
            let draining = self.draining.load(Ordering::Acquire);
            if !draining
                && !flushing
                && let Some(interval) = l0_flush_interval
                && last_l0_flush.elapsed() >= interval
            {
                flushing = true;
                last_l0_flush = Instant::now();
                let server = self.server.clone();
                jobs.spawn(async move {
                    let _ = server.flush_dirty_memtables().await;
                    Work::Flushed
                });
            }
            let _ = tokio::time::timeout(Duration::from_secs(1), self.send_heartbeat()).await;
            let start = Instant::now();
            let snapshot = tokio::time::timeout(Duration::from_secs(2), self.pm.directory())
                .await
                .ok()
                .and_then(Result::ok);
            if *fenced.borrow() {
                self.handle_fenced(&mut jobs).await;
                return;
            }
            for retiring in self
                .server
                .renew(self.session, snapshot.as_ref().map(|d| (d, start)))
            {
                jobs.spawn(async move {
                    match retiring.drain().await {
                        Ok((a, revision)) => Work::Drained(a, revision),
                        Err(e) => {
                            log::error!("partition close failed, withholding release: {e}");
                            Work::Failed
                        }
                    }
                });
            }
            let Some(d) = snapshot else {
                continue;
            };
            // Prune resolved failed-load notices once PM has moved past that operation.
            self.failed_loads.lock().unwrap().retain(|pid, failure| {
                d.pending.get(pid).is_some_and(|p| {
                    Some(p.operation) == failure.operation
                        && p.session.is_none_or(|s| s == self.session)
                })
            });
            for (&id, (a, revision)) in &retired {
                let Some(m) = d.transfers.get(&id) else {
                    continue;
                };
                if m.source != *a
                    || m.source_session != self.session
                    || m.exclusion.is_some()
                    || !releasing.insert(id)
                {
                    continue;
                }
                let (this, a, revision, op) = (self.clone(), a.clone(), *revision, m.operation);
                jobs.spawn(async move {
                    if let Err(e) = this.release(&a, op, revision).await {
                        log::warn!("range {id} release: {e}");
                    }
                    Work::Released(id)
                });
            }
            if draining {
                continue;
            }
            for p in d.pending.values() {
                let pid = p.assignment.range.id.0;
                let epoch = p.assignment.epoch;
                let op = p.operation;
                if !self.mine(p)
                    || p.session.is_some()
                    || self.server.contains(pid)
                    || loading.contains(&pid)
                {
                    continue;
                }
                // A rejected destination must not claim a writer or consume a load slot.
                if let Err(e) = self.check_durability(p) {
                    self.report_failure(p, e);
                    continue;
                }
                if loading.len() >= 2 {
                    break;
                }
                loading.insert(pid);
                self.failed_loads.lock().unwrap().remove(&pid);
                self.loading_ranges.lock().unwrap().insert(pid, (epoch, op));
                let (this, p) = (self.clone(), p.clone());
                jobs.spawn(async move {
                    let res = this.load(&p).await;
                    this.loading_ranges.lock().unwrap().remove(&pid);
                    if let Err(e) = res {
                        this.report_failure(&p, e);
                    }
                    Work::Loaded(pid)
                });
            }
        }
        // Do not cancel an in-progress writer close or manifest claim.
        while jobs.join_next().await.is_some() {}
    }

    async fn handle_fenced(&self, jobs: &mut tokio::task::JoinSet<Work>) {
        self.draining.store(true, Ordering::Release);
        let _ = self.rpc_stop.send(true);
        let _ = tokio::time::timeout(Duration::from_millis(500), self.send_heartbeat()).await;
        for retiring in self.server.retire_all() {
            jobs.spawn(async move {
                match retiring.drain().await {
                    Ok((a, revision)) => Work::Drained(a, revision),
                    Err(e) => {
                        log::error!("partition close failed on fence, withholding release: {e}");
                        Work::Failed
                    }
                }
            });
        }
        let mut drained = Vec::new();
        while let Some(done) = jobs.join_next().await {
            if let Ok(Work::Drained(a, revision)) = done {
                drained.push((a, revision));
            }
        }
        if !drained.is_empty()
            && let Ok(Ok(d)) =
                tokio::time::timeout(Duration::from_secs(2), self.pm.directory()).await
        {
            for (a, revision) in drained {
                let Some(m) = d.transfers.get(&a.range.id.0) else {
                    continue;
                };
                if m.source == a && m.source_session == self.session && m.exclusion.is_none() {
                    let _ = self.release(&a, m.operation, revision).await;
                }
            }
        }
    }
}

enum Work {
    Drained(partition_client::Assignment, u64),
    Released(u64),
    Loaded(u64),
    Flushed,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn missing_partition_config_fails_before_side_effects() {
        let config = BrokerConfig::default();
        assert!(PartitionRuntime::prepare(&config, None).await.is_err());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert!(
            PartitionRuntime::prepare(&config, Some(listener))
                .await
                .is_err()
        );
    }

    #[test]
    fn partition_config_defaults_to_durable_journal_s3_rf3() {
        let cfg = PartitionConfig::default();
        assert_eq!(cfg.storage_class, WalStorageClass::JournalS3);
        assert_eq!(cfg.replication_factor, 3);
        assert_eq!(cfg.timeout_ms, DEFAULT_PARTITION_TIMEOUT_MS);
        assert_eq!(cfg.port, 0);
        assert!(cfg.validate(true).is_err());
    }
}
