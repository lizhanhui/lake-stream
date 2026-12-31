//! Shared KV routing and embedded partition server lifecycle.
use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use broker_kv::control::{
    Change, Directory, Pending, PsHeartbeat, PsRangeState, PsRangeStatus, Server,
};
use broker_kv::rpc::{Auth, MAX_TIMEOUT_MS};
use broker_kv::{Error, Managers, PartitionClient, Result, StaleRouteSnafu, StorageSnafu, invalid};
use client::ClusterClient;
use common::config::MAX_REPLICATION_FACTOR;
use partition_server::{
    GRANT, HostConfig, PartitionServer, PartitionStore, ServerMetricsSnapshot, WalStorageClass,
};
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::config::BrokerConfig;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionConfig {
    pub managers: Managers,
    pub rpc_key_env: String,
    pub timeout_ms: u64,
    pub host: Option<HostConfig>,
}

enum Engine {
    Local(Arc<PartitionStore>),
    Hosted {
        identity: Server,
        server: Arc<PartitionServer>,
        listener: Mutex<Option<JoinHandle<()>>>,
        stop: watch::Sender<bool>,
        draining: Arc<AtomicBool>,
        supervisor: Mutex<Option<JoinHandle<()>>>,
    },
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Self::Hosted {
            listener,
            stop,
            draining,
            ..
        } = self
        {
            draining.store(true, Ordering::Release);
            let _ = stop.send(true);
            if let Some(task) = listener.get_mut() {
                task.abort();
            }
        }
    }
}

/// Owns the storage resources behind a client. Stop all callers before closing it.
pub struct PartitionRuntime {
    pub kv: PartitionClient,
    engine: Option<Engine>,
}

impl PartitionRuntime {
    pub fn metrics_snapshot(&self) -> Option<ServerMetricsSnapshot> {
        match self.engine.as_ref()? {
            Engine::Local(store) => Some(ServerMetricsSnapshot {
                hosted_ranges: 1,
                shards: vec![store.metrics_snapshot()],
                ..Default::default()
            }),
            Engine::Hosted { server, .. } => Some(server.metrics_snapshot()),
        }
    }

    pub(crate) fn identity(&self) -> Option<&Server> {
        match self.engine.as_ref()? {
            Engine::Hosted { identity, .. } => Some(identity),
            Engine::Local(_) => None,
        }
    }

    /// Only currently valid serving grants, never pending or expired assignments.
    pub fn hosted_status(&self) -> Vec<(u64, u64)> {
        match &self.engine {
            Some(Engine::Hosted { server, .. }) => server.hosted_status(),
            _ => Vec::new(),
        }
    }

    pub async fn close(&self) -> Result<()> {
        match &self.engine {
            None => Ok(()),
            Some(Engine::Local(store)) => store.close().await,
            Some(Engine::Hosted {
                server,
                listener,
                stop,
                draining,
                supervisor,
                ..
            }) => {
                draining.store(true, Ordering::Release);
                let _ = stop.send(true);
                if let Some(task) = listener.lock().await.take() {
                    task.abort();
                    let _ = task.await;
                }
                if let Some(task) = supervisor.lock().await.take() {
                    let _ = task.await;
                }
                server.close().await
            }
        }
    }

    pub(crate) async fn start(
        broker: &BrokerConfig,
        client: Arc<ClusterClient>,
        prebound_listener: Option<TcpListener>,
    ) -> Result<Option<Self>> {
        let cluster = broker.cluster_id.as_str();
        let local = broker.local_kv.as_ref();
        let partition = broker.partition.as_ref();
        if prebound_listener.is_some() && partition.and_then(|cfg| cfg.host.as_ref()).is_none() {
            return Err(invalid("PS listener requires partition.host"));
        }
        let cfg = match (local, partition) {
            (None, None) => return Ok(None),
            (Some(_), Some(_)) => return Err(invalid("choose local_kv or partition, not both")),
            (Some(local), None) => {
                let store = Arc::new(PartitionStore::start(local, cluster, client).await?);
                return Ok(Some(Self {
                    kv: PartitionClient::local(store.clone()),
                    engine: Some(Engine::Local(store)),
                }));
            }
            (None, Some(cfg)) => cfg,
        };
        if !(1..=MAX_TIMEOUT_MS).contains(&cfg.timeout_ms) {
            return Err(invalid("invalid PS timeout"));
        }
        let auth =
            Auth::new(std::env::var(&cfg.rpc_key_env).map_err(|_| invalid("missing PS RPC key"))?)?;
        let pm = &cfg.managers;
        let Some(mut host) = cfg.host.clone() else {
            let directory = pm.directory().await?;
            let kv =
                PartitionClient::routed(pm.clone(), directory.map, None, auth, cfg.timeout_ms)?;
            return Ok(Some(Self { kv, engine: None }));
        };
        let listener = match prebound_listener {
            Some(l) => l,
            None => TcpListener::bind(&host.listen).await.map_err(|e| {
                StorageSnafu {
                    message: e.to_string(),
                }
                .build()
            })?,
        };
        let server = Arc::new(PartitionServer::new(host.concurrency)?);
        let session = Uuid::new_v4();
        let automatic = host.server == Server::default();
        let directory = if automatic {
            if !host.partitions.is_empty() || pm.cluster != cluster {
                return Err(invalid(
                    "automatic enrollment requires the broker PM cluster and no static ranges",
                ));
            }
            if host.storage_class == WalStorageClass::Memory
                || !(1..=MAX_REPLICATION_FACTOR).contains(&usize::from(host.replication_factor))
            {
                return Err(invalid(
                    "managed PS requires a durable WAL and supported replication factor",
                ));
            }
            let port = listener
                .local_addr()
                .map_err(|_| invalid("invalid PS listener"))?
                .port();
            let address = broker.resolved_advertise_host();
            let endpoint = match address.parse::<IpAddr>() {
                Ok(ip) => SocketAddr::new(ip, port).to_string(),
                Err(_) => format!("{}:{port}", address.to_ascii_lowercase()),
            };
            let boot = pm.prepare_enrollment(endpoint, session).await?;
            let (identity, directory) = pm.enroll(&boot).await?;
            host.server = identity;
            directory
        } else {
            pm.directory().await?
        };
        if directory.map.servers.get(&host.server.id) != Some(&host.server)
            || directory.map.enrolled.get(&host.server.id).copied() != automatic.then_some(session)
        {
            return Err(invalid("PS registration mismatch"));
        }
        let host_ready = Arc::new(AtomicBool::new(false));
        let host_draining = Arc::new(AtomicBool::new(false));
        let supervisor = Arc::new(Supervisor {
            pm: pm.clone(),
            config: host.clone(),
            mqtt_table: broker.mqtt_retained_table_id,
            server: server.clone(),
            cluster: cluster.to_owned(),
            client,
            session,
            ready: host_ready.clone(),
            draining: host_draining.clone(),
            loading_ranges: StdMutex::new(BTreeMap::new()),
            failed_loads: StdMutex::new(BTreeMap::new()),
        });
        let mut ids = std::collections::BTreeSet::new();
        for spec in &host.partitions {
            let p = directory
                .pending
                .get(&spec.id)
                .ok_or_else(|| StaleRouteSnafu.build())?;
            supervisor.check_durability(p)?;
            if !ids.insert(spec.id) || !supervisor.mine(p) || p.session.is_some() {
                return StaleRouteSnafu.fail();
            }
        }
        let (stop, rx) = watch::channel(false);
        let task = tokio::spawn(supervisor.clone().run(rx));
        let ready = async {
            for id in ids {
                supervisor.load(&directory.pending[&id]).await?;
            }
            let map = pm.directory().await?.map;
            PartitionClient::routed(
                pm.clone(),
                map,
                Some((host.server.clone(), server.clone())),
                auth.clone(),
                cfg.timeout_ms,
            )
        }
        .await;
        match ready {
            Ok(kv) => {
                let listener = server.listen(listener, auth);
                // Only advertise target eligibility AFTER initial configured loads and TCP bind succeed.
                host_ready.store(true, Ordering::Release);
                let _ =
                    tokio::time::timeout(Duration::from_millis(500), supervisor.send_heartbeat())
                        .await;
                let engine = Engine::Hosted {
                    identity: host.server,
                    server,
                    listener: Mutex::new(Some(listener)),
                    stop,
                    draining: host_draining,
                    supervisor: Mutex::new(Some(task)),
                };
                Ok(Some(Self {
                    kv,
                    engine: Some(engine),
                }))
            }
            Err(e) => {
                host_draining.store(true, Ordering::Release);
                let _ = stop.send(true);
                let _ = task.await;
                let _ = server.close().await;
                Err(e)
            }
        }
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
    ready: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    /// Actively loading `(partition_id -> (epoch, operation))`.
    loading_ranges: StdMutex<BTreeMap<u64, (u64, Uuid)>>,
    /// Failed claimed loads `(partition_id -> (epoch, operation, error))` reported in heartbeats.
    failed_loads: StdMutex<BTreeMap<u64, (u64, Uuid, String)>>,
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
            && (self.config.storage_class != WalStorageClass::JournalS3
                || self.config.replication_factor < 3)
        {
            return Err(invalid(
                "non-MQTT broker ranges require JournalS3 with at least three replicas",
            ));
        }
        Ok(())
    }

    async fn load(&self, p: &Pending) -> Result<()> {
        self.check_durability(p)?;
        let a = &p.assignment;
        let id = a.range.id.0;
        let session = self.session;
        let claim = Change::Claim {
            partition: a.range.id,
            operation: p.operation,
            session,
            incarnation: a.incarnation,
        };
        self.pm
            .reconcile(claim, |d| {
                let current = d.pending.get(&id).ok_or_else(|| StaleRouteSnafu.build())?;
                if current.operation != p.operation || current.assignment != *a {
                    return StaleRouteSnafu.fail();
                }
                Ok(current.session == Some(session))
            })
            .await?;
        let check = |d: &Directory| {
            d.map.servers.get(&a.server_id) == Some(&self.config.server)
                && d.pending.get(&id).is_some_and(|entry| {
                    entry.session == Some(session)
                        && entry.operation == p.operation
                        && entry.assignment == *a
                })
        };
        let d = self.pm.directory().await?;
        if !check(&d) {
            return StaleRouteSnafu.fail();
        }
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
        let managed = if (spec_managed || p.fencing) && p.writer_token > 0 {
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
                        let current = dir
                            .pending
                            .get(&id)
                            .ok_or_else(|| StaleRouteSnafu.build())?;
                        if current.operation != p.operation
                            || current.session != Some(session)
                            || current.assignment != *a
                        {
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
                if !check(&fresh) {
                    return StaleRouteSnafu.fail();
                }
                Some(fence)
            } else {
                None
            };
            Some(partition_server::ManagedOpen {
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
            d.map.routes.get(&id) == Some(a) && d.sessions.get(&id) == Some(&session)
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
            match grant().await {
                Err(Error::Unavailable { .. })
                    if self.ready.load(Ordering::Acquire)
                        && !self.draining.load(Ordering::Acquire) =>
                {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                result => break result,
            }
        };
        match result {
            Ok(until) => self.server.activate(loaded, until).await,
            Err(e) => {
                loaded.store.close().await?;
                Err(e)
            }
        }
    }

    async fn release(
        &self,
        a: &broker_kv::Assignment,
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
        for (&partition_id, (epoch, op, err)) in self.failed_loads.lock().unwrap().iter() {
            ranges.push(PsRangeStatus {
                partition_id,
                epoch: *epoch,
                operation: Some(*op),
                state: PsRangeState::Failed,
                error: err.clone(),
            });
        }
        let capacity_ranges = if self.config.capacity_ranges == 0 {
            64
        } else {
            self.config.capacity_ranges
        };
        let report = PsHeartbeat {
            server_id: self.config.server.id,
            incarnation: self.config.server.incarnation,
            session: self.session,
            endpoint: self.config.server.endpoint.clone(),
            ready: self.ready.load(Ordering::Acquire),
            draining: self.draining.load(Ordering::Acquire),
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
    async fn run(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut jobs = tokio::task::JoinSet::new();
        let mut retired = std::collections::BTreeMap::new();
        let mut loading = std::collections::BTreeSet::new();
        let mut releasing = std::collections::BTreeSet::new();
        let mut flushing = false;
        let mut last_l0_flush = Instant::now();
        let l0_flush_interval = (self.config.l0_flush_interval_secs > 0)
            .then(|| Duration::from_secs(self.config.l0_flush_interval_secs));
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _=stop.changed()=>break,
                _=tick.tick()=>{}
            }
            while let Some(done) = jobs.try_join_next() {
                match done {
                    Ok(Work::Drained(a, revision)) => {
                        retired.insert(a.range.id.0, (a, revision));
                    }
                    Ok(Work::Released(id)) => {
                        releasing.remove(&id);
                    }
                    Ok(Work::Loaded(op)) => {
                        loading.remove(&op);
                    }
                    Ok(Work::Flushed) => {
                        flushing = false;
                    }
                    Ok(Work::Failed) => {}
                    Err(e) => log::error!("partition lifecycle task failed: {e}"),
                }
            }
            if !flushing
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
            self.failed_loads.lock().unwrap().retain(|pid, (_, op, _)| {
                d.pending
                    .get(pid)
                    .is_some_and(|p| p.operation == *op && p.session == Some(self.session))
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
            // Startup owns explicit loads, including reopens at epoch > 1.
            // Keep renewing grants but never claim the same writer twice.
            if !self.ready.load(Ordering::Acquire) {
                continue;
            }
            for p in d.pending.values() {
                if loading.len() >= 2 {
                    break;
                }
                if (p.assignment.epoch == 1
                    && !d.map.profiles.contains_key(&p.assignment.range.table.0))
                    || !self.mine(p)
                    || p.session.is_some()
                    || self.server.contains(p.assignment.range.id.0)
                    || !loading.insert(p.operation)
                {
                    continue;
                }
                let pid = p.assignment.range.id.0;
                let epoch = p.assignment.epoch;
                let op = p.operation;
                self.loading_ranges.lock().unwrap().insert(pid, (epoch, op));
                let (this, p) = (self.clone(), p.clone());
                jobs.spawn(async move {
                    let res = this.load(&p).await;
                    this.loading_ranges.lock().unwrap().remove(&pid);
                    if let Err(e) = res {
                        log::error!("partition load {} failed: {e}", p.operation);
                        this.failed_loads
                            .lock()
                            .unwrap()
                            .insert(pid, (epoch, op, e.to_string()));
                    } else {
                        this.failed_loads.lock().unwrap().remove(&pid);
                    }
                    Work::Loaded(p.operation)
                });
            }
        }
        // Do not cancel an in-progress writer close or manifest claim.
        while jobs.join_next().await.is_some() {}
    }
}

enum Work {
    Drained(broker_kv::Assignment, u64),
    Released(u64),
    Loaded(Uuid),
    Flushed,
    Failed,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn broker_allows_disabled_kv_but_not_an_orphan_listener() {
        let client = Arc::new(ClusterClient::new(vec!["127.0.0.1:1".into()]));
        let config = BrokerConfig::default();
        let disabled = PartitionRuntime::start(&config, client.clone(), None)
            .await
            .unwrap();
        assert!(disabled.is_none());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        assert!(
            PartitionRuntime::start(&config, client, Some(listener))
                .await
                .is_err()
        );
    }
}
