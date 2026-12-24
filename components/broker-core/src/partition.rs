//! Assemble the optional broker client and own storage/listener lifetimes here.
use crate::config::BrokerConfig;
use broker_kv::control::{Change, Directory, Pending};
use broker_kv::{
    Managers, PartitionClient, Result, StaleRouteSnafu, StorageSnafu, invalid,
    rpc::{Auth, MAX_TIMEOUT_MS},
};
use client::ClusterClient;
use partition_server::GRANT;
use partition_server::{HostConfig, PartitionServer, PartitionStore};
use serde::Deserialize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, watch};
use tokio::{net::TcpListener, task::JoinHandle};
use uuid::Uuid;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionConfig {
    pub managers: Managers,
    pub rpc_key_env: String,
    pub timeout_ms: u64,
    pub host: Option<HostConfig>,
}

pub(crate) enum Engine {
    Local(Arc<PartitionStore>),
    Hosted(
        Arc<PartitionServer>,
        JoinHandle<()>,
        watch::Sender<bool>,
        Mutex<Option<JoinHandle<()>>>,
    ),
}
impl Engine {
    pub fn metrics_snapshot(&self) -> partition_server::ServerMetricsSnapshot {
        match self {
            Self::Local(store) => {
                let shard = store.metrics_snapshot();
                partition_server::ServerMetricsSnapshot {
                    hosted_ranges: 1,
                    shards: vec![shard],
                    ..Default::default()
                }
            }
            Self::Hosted(server, _, _, _) => server.metrics_snapshot(),
        }
    }

    pub async fn close(&self) -> Result<()> {
        match self {
            Self::Local(store) => store.close().await,
            Self::Hosted(server, listener, stop, supervisor) => {
                let _ = stop.send(true);
                if let Some(task) = supervisor.lock().await.take() {
                    let _ = task.await;
                }
                listener.abort();
                server.close().await
            }
        }
    }
}
impl Drop for Engine {
    fn drop(&mut self) {
        if let Self::Hosted(_, listener, stop, _) = self {
            let _ = stop.send(true);
            listener.abort();
        }
    }
}

pub(crate) async fn start(
    config: &BrokerConfig,
    client: Arc<ClusterClient>,
) -> Result<(Option<PartitionClient>, Option<Engine>)> {
    let cluster = &config.cluster_id;
    let cfg = match (&config.local_kv, &config.partition) {
        (None, None) => return Ok((None, None)),
        (Some(_), Some(_)) => return Err(invalid("choose local_kv or partition, not both")),
        (Some(local), None) => {
            let store = Arc::new(PartitionStore::start(local, cluster, client).await?);
            return Ok((
                Some(PartitionClient::local(store.clone())),
                Some(Engine::Local(store)),
            ));
        }
        (None, Some(cfg)) => cfg,
    };
    if !(1..=MAX_TIMEOUT_MS).contains(&cfg.timeout_ms) {
        return Err(invalid("invalid PS timeout"));
    }
    let auth =
        Auth::new(std::env::var(&cfg.rpc_key_env).map_err(|_| invalid("missing PS RPC key"))?)?;
    let pm = &cfg.managers;
    let directory = pm.directory().await?;
    let Some(host) = &cfg.host else {
        let kv = PartitionClient::routed(pm.clone(), directory.map, None, auth, cfg.timeout_ms)?;
        return Ok((Some(kv), None));
    };
    let listener = TcpListener::bind(&host.listen).await.map_err(|e| {
        StorageSnafu {
            message: e.to_string(),
        }
        .build()
    })?;
    if directory.map.servers.get(&host.server.id) != Some(&host.server) {
        return Err(invalid("PS registration mismatch"));
    }
    let server = Arc::new(PartitionServer::new(host.concurrency)?);
    let supervisor = Arc::new(Supervisor {
        pm: pm.clone(),
        config: host.clone(),
        server: server.clone(),
        cluster: cluster.clone(),
        client,
        session: Uuid::new_v4(),
    });
    let mut ids = std::collections::BTreeSet::new();
    for spec in &host.partitions {
        let p = directory
            .pending
            .get(&spec.id)
            .ok_or_else(|| StaleRouteSnafu.build())?;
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
            Ok((
                Some(kv),
                Some(Engine::Hosted(
                    server,
                    listener,
                    stop,
                    Mutex::new(Some(task)),
                )),
            ))
        }
        Err(e) => {
            let _ = stop.send(true);
            let _ = task.await;
            let _ = server.close().await;
            Err(e)
        }
    }
}

struct Supervisor {
    pm: Managers,
    config: HostConfig,
    server: Arc<PartitionServer>,
    cluster: String,
    client: Arc<ClusterClient>,
    session: Uuid,
}
impl Supervisor {
    fn mine(&self, p: &Pending) -> bool {
        p.assignment.server_id == self.config.server.id
            && p.assignment.incarnation == self.config.server.incarnation
    }

    async fn load(&self, p: &Pending) -> Result<()> {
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
            d.pending.get(&id).is_some_and(|entry| {
                entry.session == Some(session)
                    && entry.operation == p.operation
                    && entry.assignment == *a
            })
        };
        let d = self.pm.directory().await?;
        if !check(&d) {
            return StaleRouteSnafu.fail();
        }
        let loaded = self
            .config
            .load(&d.map, a.clone(), &self.cluster, self.client.clone())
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
        let grant = async {
            self.pm
                .reconcile(ready, |d| {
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
        }
        .await;
        match grant {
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
            for p in d.pending.values() {
                if loading.len() >= 2 {
                    break;
                }
                if p.assignment.epoch == 1
                    || !self.mine(p)
                    || p.session.is_some()
                    || self.server.contains(p.assignment.range.id.0)
                    || !loading.insert(p.operation)
                {
                    continue;
                }
                let (this, p) = (self.clone(), p.clone());
                jobs.spawn(async move {
                    if let Err(e) = this.load(&p).await {
                        log::error!("partition load {} failed: {e}", p.operation);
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
