use crate::{
    OpenMode, PartitionStore, RangeConfig, ShardMetricsSnapshot, SlateDbConfig, WalStorageClass,
    cache::{build_host_cache, build_memory_cache},
    storage_error,
};
use partition_api::{
    control::{Directory, PartitionMap, Recovery, Server},
    rpc::*,
    *,
};
use slatedb_wal::{ClusterClient, slatedb::db_cache::DbCache};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
};
use uuid::Uuid;

/// In-memory runtime settings for an embedded Partition Server host.
/// Constructed from broker `[partition]` config after PM enrollment; never deserialized from TOML.
#[derive(Clone)]
pub struct HostConfig {
    pub server: Server,
    pub listen: String,
    pub replication_factor: u8,
    pub max_in_flight: usize,
    pub keepalive_ms: u64,
    pub concurrency: usize,
    /// Periodic dirty-only L0 memtable flush interval in seconds (`0` disables; default `300`).
    /// Keeps `manifest.replay_after_wal_id` advancing well ahead of StreamManager's age-based
    /// retention window without writing empty SSTs for idle shards.
    pub l0_flush_interval_secs: u64,
    /// LakeStream storage class for hosted range WAL streams (`journal_s3` default, or `s3`/`memory`).
    pub storage_class: WalStorageClass,
    /// Failure domain (AZ / rack) advertised in PS heartbeats for failover target spread.
    pub failure_domain: String,
    /// Maximum ranges this host can serve (`0` = default 64).
    pub capacity_ranges: u32,
    /// Per-group idempotency receipt TTL in milliseconds (`0` = default 1 hour, minimum 60,000 ms).
    pub receipt_ttl_ms: u64,
    /// SlateDB memtable, L0 backpressure, and compactor tuning.
    pub slatedb: SlateDbConfig,
    /// Optional host-level shared SlateDB Foyer cache passed to every loaded range.
    pub db_cache: Option<Arc<dyn DbCache>>,
}

/// Renewed by authoritative PM reads. A delayed response cannot revive an
/// expired grant. Losing the grant never authorizes another writer.
pub use partition_api::control::GRANT;
pub struct Retiring(Arc<Hosted>);
impl Retiring {
    pub async fn drain(self) -> Result<(Assignment, u64)> {
        // Best-effort dirty memtable flush to L0 before closing so the target replays minimal WAL.
        let _ = self.0.store.flush_memtable_if_dirty().await;
        // Best-effort spill of this range's resident cache entries from RAM to Foyer's SSD tier.
        let _ = self.0.store.flush_cache_to_disk().await;
        self.0.store.close().await?;
        Ok((self.0.assignment.clone(), self.0.store.revision().await))
    }
}
struct Hosted {
    assignment: Assignment,
    store: PartitionStore,
    until: Arc<RwLock<Instant>>,
}
impl Hosted {
    fn valid(&self) -> bool {
        Instant::now() < *self.until.read().unwrap()
    }
}

/// Lock-free PartitionServer and per-shard telemetry snapshot.
#[derive(Debug, Clone, Default)]
pub struct ServerMetricsSnapshot {
    pub hosted_ranges: u64,
    pub active_rpc_tasks: u64,
    pub ownership_activations_total: u64,
    pub ownership_retirements_total: u64,
    pub stale_route_rejections_total: u64,
    pub deadline_rejections_total: u64,
    pub throttled_overloaded_total: u64,
    pub shards: Vec<ShardMetricsSnapshot>,
}

#[derive(Default)]
struct ServerMetrics {
    active_rpc_tasks: AtomicU64,
    ownership_activations_total: AtomicU64,
    ownership_retirements_total: AtomicU64,
    stale_route_rejections_total: AtomicU64,
    deadline_rejections_total: AtomicU64,
    throttled_overloaded_total: AtomicU64,
}

pub struct PartitionServer {
    stores: RwLock<BTreeMap<u64, Arc<Hosted>>>,
    slots: Semaphore,
    metrics: ServerMetrics,
    db_cache: Arc<dyn DbCache>,
}

pub struct Loaded {
    pub assignment: Assignment,
    pub store: PartitionStore,
    pub recovery: Option<Recovery>,
}

impl HostConfig {
    /// Attach the shared host-level Foyer cache owned by `PartitionServer`.
    pub fn with_db_cache(mut self, db_cache: Arc<dyn DbCache>) -> Self {
        self.db_cache = Some(db_cache);
        self
    }

    fn resolve_range_config(&self, map: &PartitionMap, a: &Assignment) -> Result<RangeConfig> {
        let spec = map
            .tables
            .get(&a.range.table.0)
            .and_then(|t| {
                t.iter()
                    .find(|p| p.range == a.range && p.generation == a.generation)
            })
            .ok_or_else(|| StaleRouteSnafu.build())?;
        if a.server_id != self.server.id
            || a.incarnation != self.server.incarnation
            || map.servers.get(&self.server.id) != Some(&self.server)
        {
            return StaleRouteSnafu.fail();
        }
        let profile = map.profiles.get(&a.range.table.0);
        if profile.is_some_and(|p| {
            p.storage_class != self.storage_class.as_storage_class().as_u8()
                || p.replication_factor != self.replication_factor
                || !spec.managed_failover
        }) {
            return Err(invalid("PS does not match the committed WAL profile"));
        }
        // Only an unclaimed initial assignment can be retargeted at epoch one.
        // Its writer token may have advanced; a claimed writer's successor always advances epoch.
        let mode = match a.epoch {
            0 => return StaleRouteSnafu.fail(),
            1 => OpenMode::Create,
            _ => OpenMode::Open,
        };
        Ok(RangeConfig {
            mode,
            object_store_url: spec.binding.clone(),
            generation: a.generation.to_string(),
            range: a.range.clone(),
            replication_factor: self.replication_factor,
            max_in_flight: self.max_in_flight,
            keepalive_ms: self.keepalive_ms,
            storage_class: self.storage_class,
            receipt_ttl_ms: self.receipt_ttl_ms,
            slatedb: self.slatedb.clone(),
            db_cache: self.db_cache.clone(),
        })
    }

    /// Execute the durable SM compare-and-advance WAL fence BEFORE `Db::build`
    /// so the caller can persist `Change::RecordWalFence` in PM first.
    pub async fn fence_wal(
        &self,
        map: &PartitionMap,
        a: &Assignment,
        cluster: &str,
        client: Arc<ClusterClient>,
        writer_token: u64,
        recovery_floor: u64,
    ) -> Result<partition_api::control::WalFenceEvidence> {
        let cfg = self.resolve_range_config(map, a)?;
        PartitionStore::fence_wal(&cfg, cluster, client, writer_token, recovery_floor).await
    }

    pub async fn load_managed(
        &self,
        map: &PartitionMap,
        a: Assignment,
        cluster: &str,
        client: Arc<ClusterClient>,
        managed: Option<crate::ManagedOpen>,
    ) -> Result<Loaded> {
        if map.profiles.contains_key(&a.range.table.0) && managed.is_none() {
            return Err(invalid("configured tables require a managed writer claim"));
        }
        let cfg = self.resolve_range_config(map, &a)?;
        let (store, recovery) =
            PartitionStore::load(&cfg, cluster, client, a.epoch > 1, managed).await?;
        Ok(Loaded {
            assignment: a,
            store,
            recovery,
        })
    }
}
async fn wait_stopped(stop: &mut watch::Receiver<bool>) {
    while !*stop.borrow_and_update() {
        if stop.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

impl PartitionServer {
    pub fn new(concurrency: usize) -> Result<Self> {
        if !(1..=4096).contains(&concurrency) {
            return Err(invalid("invalid PS concurrency"));
        }
        let defaults = SlateDbConfig::default();
        Ok(Self {
            stores: RwLock::default(),
            slots: Semaphore::new(concurrency),
            metrics: ServerMetrics::default(),
            db_cache: build_memory_cache(defaults.block_cache_bytes, defaults.meta_cache_bytes),
        })
    }

    /// Construct a `PartitionServer` owning a shared host-level Foyer `SplitCache`
    /// (in-memory `FoyerCache` for Index/Filters + optional RAM/SSD `FoyerHybridCache` for Data).
    pub async fn new_with_slatedb(concurrency: usize, slatedb: &SlateDbConfig) -> Result<Self> {
        if !(1..=4096).contains(&concurrency) {
            return Err(invalid("invalid PS concurrency"));
        }
        let db_cache = build_host_cache(slatedb).await?;
        Ok(Self {
            stores: RwLock::default(),
            slots: Semaphore::new(concurrency),
            metrics: ServerMetrics::default(),
            db_cache,
        })
    }

    /// Shared host-level SlateDB Foyer cache owned by this `PartitionServer`.
    pub fn db_cache(&self) -> Arc<dyn DbCache> {
        self.db_cache.clone()
    }
    pub fn metrics_snapshot(&self) -> ServerMetricsSnapshot {
        let stores = self.stores.read().unwrap();
        let shards: Vec<ShardMetricsSnapshot> = stores
            .values()
            .map(|h| h.store.metrics_snapshot())
            .collect();
        ServerMetricsSnapshot {
            hosted_ranges: shards.len() as u64,
            active_rpc_tasks: self.metrics.active_rpc_tasks.load(Ordering::Relaxed),
            ownership_activations_total: self
                .metrics
                .ownership_activations_total
                .load(Ordering::Relaxed),
            ownership_retirements_total: self
                .metrics
                .ownership_retirements_total
                .load(Ordering::Relaxed),
            stale_route_rejections_total: self
                .metrics
                .stale_route_rejections_total
                .load(Ordering::Relaxed),
            deadline_rejections_total: self
                .metrics
                .deadline_rejections_total
                .load(Ordering::Relaxed),
            throttled_overloaded_total: self
                .metrics
                .throttled_overloaded_total
                .load(Ordering::Relaxed),
            shards,
        }
    }
    /// Snapshot `(partition_id, epoch)` pairs for ranges currently holding an active grant.
    pub fn hosted_status(&self) -> Vec<(u64, u64)> {
        self.stores
            .read()
            .unwrap()
            .iter()
            .filter(|(_, h)| h.valid())
            .map(|(&id, h)| (id, h.assignment.epoch))
            .collect()
    }

    pub async fn activate(&self, loaded: Loaded, until: Instant) -> Result<()> {
        let id = loaded.assignment.range.id.0;
        {
            let mut stores = self.stores.write().unwrap();
            if !self.slots.is_closed()
                && until > Instant::now()
                && let std::collections::btree_map::Entry::Vacant(slot) = stores.entry(id)
            {
                let until = Arc::new(RwLock::new(until));
                let mut store = loaded.store;
                store.set_grant(until.clone());
                slot.insert(Arc::new(Hosted {
                    assignment: loaded.assignment,
                    store,
                    until,
                }));
                self.metrics
                    .ownership_activations_total
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(());
            }
        }
        loaded.store.close().await?;
        StaleRouteSnafu.fail()
    }
    pub fn contains(&self, id: u64) -> bool {
        self.stores.read().unwrap().contains_key(&id)
    }

    /// Flush dirty memtables to L0 across all currently valid hosted ranges.
    pub async fn flush_dirty_memtables(&self) -> usize {
        let hosts: Vec<Arc<Hosted>> = self
            .stores
            .read()
            .unwrap()
            .values()
            .filter(|h| h.valid())
            .cloned()
            .collect();
        let mut flushed = 0usize;
        for host in hosts {
            if !host.valid() {
                continue;
            }
            if matches!(host.store.flush_memtable_if_dirty().await, Ok(true)) {
                flushed += 1;
            }
        }
        flushed
    }
    /// Remove expired/withdrawn owners from admission synchronously. The
    /// caller must finish close before notifying PM of a voluntary release.
    pub fn renew(&self, session: Uuid, snapshot: Option<(&Directory, Instant)>) -> Vec<Retiring> {
        let mut stores = self.stores.write().unwrap();
        let mut retire = vec![];
        stores.retain(|id, host| {
            let mut until = host.until.write().unwrap();
            if *until > Instant::now() {
                match snapshot {
                    None => return true,
                    // A poll started before this range was activated may still
                    // describe its provisional state. Ignore that older sample.
                    Some((_, start)) if start + GRANT < *until => return true,
                    Some((d, start))
                        if d.sessions.get(id) == Some(&session)
                            && d.map.routes.get(id) == Some(&host.assignment)
                            && start + GRANT > Instant::now() =>
                    {
                        *until = start + GRANT;
                        return true;
                    }
                    _ => {}
                }
            }
            *until = Instant::now();
            retire.push(Retiring(host.clone()));
            false
        });
        if !retire.is_empty() {
            self.metrics
                .ownership_retirements_total
                .fetch_add(retire.len() as u64, Ordering::Relaxed);
        }
        retire
    }
    /// Synchronously stop accepting new RPC/local dispatches.
    pub fn stop_admission(&self) {
        self.slots.close();
    }
    /// Synchronously stop accepting new RPC/local dispatches and withdraw all
    /// currently hosted grants so the caller can drain and close each writer.
    pub fn retire_all(&self) -> Vec<Retiring> {
        self.slots.close();
        let entries = std::mem::take(&mut *self.stores.write().unwrap());
        let mut retire = Vec::with_capacity(entries.len());
        let now = Instant::now();
        for host in entries.into_values() {
            *host.until.write().unwrap() = now;
            retire.push(Retiring(host));
        }
        if !retire.is_empty() {
            self.metrics
                .ownership_retirements_total
                .fetch_add(retire.len() as u64, Ordering::Relaxed);
        }
        retire
    }
    pub async fn close(&self) -> Result<()> {
        self.slots.close();
        let entries = std::mem::take(&mut *self.stores.write().unwrap());
        for host in entries.values() {
            *host.until.write().unwrap() = Instant::now();
        }
        let mut result = Ok(());
        for host in entries.into_values() {
            result = result.and(host.store.close().await);
        }
        let cache_close = self.db_cache.close().await.map_err(storage_error);
        result.and(cache_close)
    }
    pub fn listen(self: &Arc<Self>, listener: TcpListener, auth: Auth) -> JoinHandle<()> {
        let (_tx, rx) = watch::channel(false);
        self.listen_with_stop(listener, auth, rx)
    }
    pub fn listen_with_stop(
        self: &Arc<Self>,
        listener: TcpListener,
        auth: Auth,
        mut stop: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let host = self.clone();
        tokio::spawn(async move {
            let mut jobs = JoinSet::new();
            loop {
                tokio::select! {
                    _ = wait_stopped(&mut stop) => break,
                    Some(_) = jobs.join_next() => {},
                    incoming = listener.accept(), if jobs.len() < 64 => {
                        let Ok((io, _)) = incoming else {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            continue;
                        };
                        jobs.spawn(host.clone().handle(io, auth.clone(), stop.clone()));
                    }
                }
            }
            drop(listener);
            let _ = timeout(Duration::from_secs(2), async {
                while jobs.join_next().await.is_some() {}
            })
            .await;
            jobs.abort_all();
            while jobs.join_next().await.is_some() {}
        })
    }
    async fn handle(
        self: Arc<Self>,
        io: TcpStream,
        auth: Auth,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        struct TaskGuard<'a>(&'a AtomicU64);
        impl Drop for TaskGuard<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }
        self.metrics
            .active_rpc_tasks
            .fetch_add(1, Ordering::Relaxed);
        let _guard = TaskGuard(&self.metrics.active_rpc_tasks);
        let _ = io.set_nodelay(true);
        let (reader, mut writer) = io.into_split();
        let mut reader = BufReader::with_capacity(64 * 1024, reader);
        let (reply_tx, mut reply_rx) = mpsc::channel::<bytes::Bytes>(512);
        let writer_task = tokio::spawn(async move {
            let mut batch = Vec::with_capacity(64 * 1024);
            while let Some(first) = reply_rx.recv().await {
                // Zero-copy direct write when no second frame is queued; coalesce otherwise.
                let write_res = match reply_rx.try_recv() {
                    Err(_) => timeout(Duration::from_secs(5), writer.write_all(&first)).await,
                    Ok(second) => {
                        batch.clear();
                        batch.extend_from_slice(&first);
                        batch.extend_from_slice(&second);
                        while batch.len() < 256 * 1024 {
                            match reply_rx.try_recv() {
                                Ok(next) => batch.extend_from_slice(&next),
                                Err(_) => break,
                            }
                        }
                        timeout(Duration::from_secs(5), writer.write_all(&batch)).await
                    }
                };
                if write_res
                    .map_err(|_| ())
                    .and_then(|r| r.map_err(|_| ()))
                    .is_err()
                {
                    break;
                }
            }
        });

        let mut in_flight = JoinSet::new();
        let mut res = Ok(());
        while !self.slots.is_closed() && !*stop.borrow() {
            while in_flight.try_join_next().is_some() {}
            let req = tokio::select! {
                _ = wait_stopped(&mut stop) => break,
                received = timeout(Duration::from_secs(30), auth.receive_request(&mut reader)) => {
                    match received {
                        Ok(Ok(req)) => req,
                        Ok(Err(e)) => {
                            res = Err(e);
                            break;
                        }
                        Err(_) => break,
                    }
                }
            };
            // Fast path: inline point `Get` reads directly on the connection reader task
            // (eliminating per-read task spawn + cross-thread futex wakeups).
            if matches!(req.op, Operation::Get(_)) {
                let exchange = req.exchange;
                let result = self.dispatch(req).await;
                if let Ok(frame) = auth.frame_reply(&Reply { exchange, result }) {
                    match reply_tx.try_send(frame) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(f)) => {
                            if reply_tx.send(f).await.is_err() {
                                break;
                            }
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
            } else {
                let host = Arc::clone(&self);
                let auth = auth.clone();
                let tx = reply_tx.clone();
                in_flight.spawn(async move {
                    let exchange = req.exchange;
                    let result = host.dispatch(req).await;
                    if let Ok(frame) = auth.frame_reply(&Reply { exchange, result }) {
                        let _ = tx.send(frame).await;
                    }
                });
            }
        }
        while in_flight.join_next().await.is_some() {}
        drop(reply_tx);
        let _ = writer_task.await;
        res
    }
}

#[async_trait::async_trait]
impl Dispatch for PartitionServer {
    async fn dispatch(&self, req: Request) -> Result<Response> {
        let host = self
            .stores
            .read()
            .unwrap()
            .get(&req.assignment.range.id.0)
            .cloned()
            .ok_or_else(|| {
                self.metrics
                    .stale_route_rejections_total
                    .fetch_add(1, Ordering::Relaxed);
                StaleRouteSnafu.build()
            })?;
        let store = &host.store;
        if !host.valid() || host.assignment != req.assignment {
            self.metrics
                .stale_route_rejections_total
                .fetch_add(1, Ordering::Relaxed);
            return StaleRouteSnafu.fail();
        }
        let remaining = req.deadline_ms.saturating_sub(now_ms()?);
        if remaining == 0 || remaining > MAX_TIMEOUT_MS {
            self.metrics
                .deadline_rejections_total
                .fetch_add(1, Ordering::Relaxed);
            return DeadlineSnafu.fail();
        }
        let _permit = self.slots.try_acquire().map_err(|_| {
            if self.slots.is_closed() {
                ClosedSnafu.build()
            } else {
                self.metrics
                    .throttled_overloaded_total
                    .fetch_add(1, Ordering::Relaxed);
                OverloadedSnafu.build()
            }
        })?;
        let write = matches!(req.op, Operation::Write { .. });
        let run = async {
            match req.op {
                Operation::Get(key) => store.get(&key).await.map(Response::Record),
                Operation::MultiGet { keys, read_time } => store
                    .multi_get_at(&keys, read_time)
                    .await
                    .map(Response::Records),
                Operation::Write { id, ops } => {
                    store.write_batch(id, &ops).await.map(Response::Revision)
                }
                Operation::Scan {
                    query,
                    limit,
                    cursor,
                    read_time,
                } => {
                    if cursor.as_ref().is_some_and(|c| c.read_time != read_time) {
                        return StaleCursorSnafu.fail();
                    }
                    store
                        .scan_at(query, limit, cursor.map(|c| *c), read_time)
                        .await
                        .map(|page| Response::Page(Box::new(page)))
                }
            }
        };
        let result = timeout(Duration::from_millis(remaining), run)
            .await
            .map_err(|_| {
                if write {
                    UnknownOutcomeSnafu.build()
                } else {
                    DeadlineSnafu.build()
                }
            })?;
        // Never return new success after the old grant expired during I/O.
        if !host.valid() {
            return Err(if write {
                UnknownOutcomeSnafu.build()
            } else {
                StaleRouteSnafu.build()
            });
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;
    #[tokio::test]
    async fn stale_requests_deadlines_and_backpressure_fail_before_mutation() {
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let store = crate::tests::open_range(range.clone()).await;
        let assignment = Assignment {
            range,
            generation: Uuid::new_v4(),
            incarnation: Uuid::new_v4(),
            epoch: 1,
            server_id: 3,
        };
        let host = PartitionServer::new(1).unwrap();
        host.activate(
            Loaded {
                assignment: assignment.clone(),
                store,
                recovery: None,
            },
            Instant::now() + GRANT,
        )
        .await
        .unwrap();
        let key = Key::new(TableId(1), 1, "a", "b");
        let req = Request {
            exchange: Uuid::new_v4(),
            assignment,
            deadline_ms: now_ms().unwrap() + 5000,
            op: Operation::Write {
                id: Uuid::new_v4(),
                ops: vec![Mutation::put(key.clone(), "v")],
            },
        };
        for n in 0..5 {
            let mut stale = req.clone();
            match n {
                0 => stale.assignment.epoch += 1,
                1 => stale.assignment.incarnation = Uuid::new_v4(),
                2 => stale.assignment.generation = Uuid::new_v4(),
                3 => stale.assignment.server_id += 1,
                _ => stale.assignment.range.id = PartitionId(99),
            }
            assert!(matches!(
                host.dispatch(stale).await,
                Err(Error::StaleRoute { .. })
            ));
        }
        let mut expired = req.clone();
        expired.deadline_ms = 0;
        assert!(matches!(
            host.dispatch(expired).await,
            Err(Error::Deadline { .. })
        ));
        let permit = host.slots.acquire().await.unwrap();
        assert!(matches!(
            host.dispatch(req.clone()).await,
            Err(Error::Overloaded { .. })
        ));
        drop(permit);
        let entry = host.stores.read().unwrap()[&1].clone();
        assert!(entry.store.get(&key).await.unwrap().is_none());
        assert!(matches!(
            host.dispatch(req.clone()).await,
            Ok(Response::Revision(1))
        ));
        // Even a matching reply from PM must not revive an expired grant.
        let session = Uuid::new_v4();
        let directory = Directory {
            heartbeat_timeout_ms: 3000,
            term: 2,
            map: PartitionMap {
                routes: BTreeMap::from([(1, req.assignment.clone())]),
                ..Default::default()
            },
            pending: BTreeMap::new(),
            sessions: BTreeMap::from([(1, session)]),
            transfers: BTreeMap::new(),
            writer_tokens: BTreeMap::new(),
            recovery_floors: BTreeMap::new(),
        };
        *entry.until.write().unwrap() = Instant::now();
        let mut retiring = host.renew(session, Some((&directory, Instant::now())));
        assert_eq!(retiring.len(), 1);
        assert!(matches!(
            entry.store.get(&key).await,
            Err(Error::StaleRoute { .. })
        ));
        assert!(matches!(
            host.dispatch(req).await,
            Err(Error::StaleRoute { .. })
        ));
        assert_eq!(retiring.pop().unwrap().drain().await.unwrap().1, 1);
        assert!(
            host.renew(session, Some((&directory, Instant::now())))
                .is_empty()
        );
        assert!(!host.contains(1));
        host.close().await.unwrap();
    }

    #[tokio::test]
    async fn listen_preserves_multi_chunk_frames_larger_than_reader_buffer() {
        let range = RangePartition {
            id: PartitionId(1),
            table: TableId(1),
            lower: None,
            upper: None,
        };
        let store = crate::tests::open_range(range.clone()).await;
        let assignment = Assignment {
            range,
            generation: Uuid::new_v4(),
            incarnation: Uuid::new_v4(),
            epoch: 1,
            server_id: 1,
        };
        let host = Arc::new(PartitionServer::new(8).unwrap());
        host.activate(
            Loaded {
                assignment: assignment.clone(),
                store,
                recovery: None,
            },
            Instant::now() + GRANT,
        )
        .await
        .unwrap();
        let auth = Auth::new(format!(
            "{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        ))
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = host.listen(listener, auth.clone());

        let mut io = TcpStream::connect(addr).await.unwrap();
        let payload = bytes::Bytes::from(vec![b'z'; 128 * 1024]);
        for i in 0..16u64 {
            let req = Request {
                exchange: Uuid::new_v4(),
                assignment: assignment.clone(),
                deadline_ms: now_ms().unwrap() + 5_000,
                op: Operation::Write {
                    id: Uuid::new_v4(),
                    ops: vec![Mutation::put(
                        Key::new(TableId(1), 1, format!("big/{i}"), "v"),
                        payload.clone(),
                    )],
                },
            };
            auth.send_request(&mut io, &req).await.unwrap();
            let reply = auth.receive_reply(&mut io).await.unwrap();
            assert_eq!(reply.exchange, req.exchange);
            assert!(matches!(reply.result, Ok(Response::Revision(_))));
        }

        server_task.abort();
        host.close().await.unwrap();
    }
}
