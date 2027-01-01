use super::{DEFAULT_RECEIPT_TTL_MS, codec, dead_gaps::DeadGapIndex, storage_error};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::future::{join_all, try_join_all};
use partition_api::*;
use slatedb_wal::slatedb::{
    Db, DbCacheManagerOps, WriteBatch,
    config::{DurabilityLevel, FlushOptions, FlushType, PutOptions, ReadOptions, ScanOptions, Ttl},
};
use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use uuid::Uuid;

/// Lock-free per-range metrics snapshot (no raw topic labels).
#[derive(Debug, Clone, Copy, Default)]
pub struct ShardMetricsSnapshot {
    pub partition_id: u64,
    pub table_id: u32,
    pub reads_total: u64,
    pub writes_total: u64,
    pub scans_total: u64,
    pub conflicts_total: u64,
    pub idempotent_replays_total: u64,
    pub write_bytes_total: u64,
    pub pending_requests: u64,
    pub pending_queue_bytes: u64,
    pub await_durable_us_total: u64,
    pub await_durable_count: u64,
    pub await_durable_max_us: u64,
    pub recovery_duration_ms: u64,
    pub recovery_wal_committed_end: u64,
    pub current_revision: u64,
    pub l0_flushes_total: u64,
}

#[derive(Default)]
struct ShardMetrics {
    reads_total: AtomicU64,
    writes_total: AtomicU64,
    scans_total: AtomicU64,
    conflicts_total: AtomicU64,
    idempotent_replays_total: AtomicU64,
    write_bytes_total: AtomicU64,
    pending_requests: AtomicU64,
    pending_queue_bytes: AtomicU64,
    await_durable_us_total: AtomicU64,
    await_durable_count: AtomicU64,
    await_durable_max_us: AtomicU64,
    recovery_duration_ms: AtomicU64,
    recovery_wal_committed_end: AtomicU64,
    current_revision: AtomicU64,
    last_flushed_revision: AtomicU64,
    l0_flushes_total: AtomicU64,
}

struct PendingGuard<'a> {
    metrics: &'a ShardMetrics,
    bytes: u64,
}

impl<'a> PendingGuard<'a> {
    fn new(metrics: &'a ShardMetrics, bytes: u64) -> Self {
        metrics.pending_requests.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            metrics
                .pending_queue_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }
        Self { metrics, bytes }
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.metrics
            .pending_requests
            .fetch_sub(1, Ordering::Relaxed);
        if self.bytes > 0 {
            self.metrics
                .pending_queue_bytes
                .fetch_sub(self.bytes, Ordering::Relaxed);
        }
    }
}

const GROUP_COMMIT_QUEUE_CAP: usize = 1024;
const GROUP_COMMIT_MAX_REQUESTS: usize = 128;
const GROUP_COMMIT_MAX_WAL_BYTES: usize = slatedb_wal::MAX_FRAME_BYTES - 4096;

struct WriteRequest {
    prepared: codec::Prepared,
    ops: Vec<Mutation>,
    batch_bytes: u64,
    wal_delta_bytes: usize,
    reply: oneshot::Sender<Result<u64>>,
}

struct InFlightWriteGuard {
    in_flight: Arc<AtomicU64>,
    drain_notify: Arc<Notify>,
}

impl InFlightWriteGuard {
    fn new(in_flight: Arc<AtomicU64>, drain_notify: Arc<Notify>) -> Self {
        in_flight.fetch_add(1, Ordering::AcqRel);
        Self {
            in_flight,
            drain_notify,
        }
    }
}

impl Drop for InFlightWriteGuard {
    fn drop(&mut self) {
        if self.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drain_notify.notify_waiters();
        }
    }
}

/// Group-committing range store:
/// - Durable reads (`get`, `multi_get`, `scan`) run lock-free against SlateDB `DurabilityLevel::Remote`.
/// - Concurrent writes coalesce inside a dedicated per-range group-commit actor into a single
///   atomic SlateDB `WriteBatch` (preserving per-request monotonic revisions, conditional CAS
///   semantics, group-local receipts, and the 1 MiB WAL frame budget) before awaiting durability
///   concurrently through `LakeWal`.
pub struct PartitionStore {
    db: Arc<Db>,
    write_tx: mpsc::Sender<WriteRequest>,
    close_lock: Arc<Mutex<()>>,
    closed: Arc<AtomicBool>,
    durable_revision: Arc<AtomicU64>,
    durable_tx: Arc<watch::Sender<u64>>,
    in_flight_writes: Arc<AtomicU64>,
    drain_notify: Arc<Notify>,
    pub(crate) grant: Option<Arc<RwLock<Instant>>>,
    grant_cell: Arc<RwLock<Option<Arc<RwLock<Instant>>>>>,
    instance: Uuid,
    range: RangePartition,
    metrics: Arc<ShardMetrics>,
    dead_gaps: Arc<DeadGapIndex>,
}

fn check_grant(grant: Option<&Arc<RwLock<Instant>>>) -> Result<()> {
    if grant.is_some_and(|until| Instant::now() >= *until.read().unwrap()) {
        return StaleRouteSnafu.fail();
    }
    Ok(())
}

fn now_ms() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(storage_error)?
        .as_millis() as u64)
}
#[inline]
async fn read_durable(db: &Db, key: &[u8]) -> Result<Option<Bytes>> {
    let opts = ReadOptions {
        durability_filter: DurabilityLevel::Remote,
        ..Default::default()
    };
    db.get_with_options(key, &opts).await.map_err(storage_error)
}
async fn read_memory(db: &Db, key: &[u8]) -> Result<Option<Bytes>> {
    let opts = ReadOptions {
        durability_filter: DurabilityLevel::Memory,
        ..Default::default()
    };
    db.get_with_options(key, &opts).await.map_err(storage_error)
}

fn decode_memory_meta(raw: Option<&Bytes>) -> Result<Option<(u64, Option<u64>)>> {
    match raw {
        Some(raw) => {
            let rev = codec::decode_revision(raw)?;
            let exp = codec::decode_expiry(raw)?;
            Ok(Some((rev, exp)))
        }
        None => Ok(None),
    }
}

struct GroupCommitContext {
    db: Arc<Db>,
    next_revision: u64,
    receipt_ttl_ms: u64,
    closed: Arc<AtomicBool>,
    durable_revision: Arc<AtomicU64>,
    durable_tx: Arc<watch::Sender<u64>>,
    in_flight_writes: Arc<AtomicU64>,
    drain_notify: Arc<Notify>,
    grant_cell: Arc<RwLock<Option<Arc<RwLock<Instant>>>>>,
    metrics: Arc<ShardMetrics>,
    dead_gaps: Arc<DeadGapIndex>,
}

async fn run_group_commit_loop(mut rx: mpsc::Receiver<WriteRequest>, ctx: GroupCommitContext) {
    let GroupCommitContext {
        db,
        mut next_revision,
        receipt_ttl_ms,
        closed,
        durable_revision,
        durable_tx,
        in_flight_writes,
        drain_notify,
        grant_cell,
        metrics,
        dead_gaps,
    } = ctx;
    let receipt_put_options = PutOptions {
        ttl: Ttl::ExpireAfterMillis(receipt_ttl_ms),
    };
    let mut carry: Option<WriteRequest> = None;

    while let Some(first) = match carry.take() {
        Some(req) => Some(req),
        None => rx.recv().await,
    } {
        let grant = grant_cell.read().unwrap().clone();
        if check_grant(grant.as_ref()).is_err() {
            let _ = first.reply.send(StaleRouteSnafu.fail());
            continue;
        }
        if closed.load(Ordering::Acquire) {
            let _ = first.reply.send(ClosedSnafu.fail());
            continue;
        }

        // Gather all immediately queued writes up to the group-commit request & WAL frame budget
        // with zero artificial linger delay at QD = 1.
        let mut wave = vec![first];
        let mut est_wal_bytes = 52 + 26 + codec::REVISION.len() + 8 + wave[0].wal_delta_bytes;
        while wave.len() < GROUP_COMMIT_MAX_REQUESTS {
            let Ok(next) = rx.try_recv() else { break };
            if est_wal_bytes.saturating_add(next.wal_delta_bytes) > GROUP_COMMIT_MAX_WAL_BYTES {
                carry = Some(next);
                break;
            }
            est_wal_bytes = est_wal_bytes.saturating_add(next.wal_delta_bytes);
            wave.push(next);
        }

        let now = match now_ms() {
            Ok(t) => t,
            Err(e) => {
                for req in wave {
                    let _ = req.reply.send(Err(storage_error(&e)));
                }
                continue;
            }
        };

        let mut merged_batch = WriteBatch::new();
        let mut put_keys: Vec<Bytes> = Vec::new();
        let mut staged_overlay: HashMap<Bytes, Option<(u64, Option<u64>)>> = HashMap::new();
        let mut staged_receipts: HashMap<Bytes, ([u8; 32], u64)> = HashMap::new();
        let mut waiters: Vec<(oneshot::Sender<Result<u64>>, u64, u64)> =
            Vec::with_capacity(wave.len());
        let mut highest_rev = next_revision;
        let mut total_batch_bytes = 0u64;
        let mut accepted_count = 0u64;

        // Prefetch all unique receipt and conditional keys across the wave in parallel.
        // This task is the sole writer to `db`, so snapshotting before sequential CAS
        // evaluation preserves exact ordering while eliminating sequential cold-block stalls.
        let mut prefetch_keys: Vec<Bytes> = Vec::new();
        let mut seen_keys: HashSet<Bytes> = HashSet::new();
        for req in &wave {
            if seen_keys.insert(req.prepared.receipt.clone()) {
                prefetch_keys.push(req.prepared.receipt.clone());
            }
            for (op, key) in req.ops.iter().zip(&req.prepared.keys) {
                if !matches!(op.condition, Condition::Any) && seen_keys.insert(key.clone()) {
                    prefetch_keys.push(key.clone());
                }
            }
        }
        let prefetched_vals = join_all(prefetch_keys.iter().map(|k| read_memory(&db, k))).await;
        let mut prefetched: HashMap<Bytes, std::result::Result<Option<Bytes>, String>> =
            HashMap::with_capacity(prefetch_keys.len());
        for (k, res) in prefetch_keys.into_iter().zip(prefetched_vals) {
            prefetched.insert(k, res.map_err(|e| e.to_string()));
        }

        for req in wave {
            if check_grant(grant.as_ref()).is_err() {
                let _ = req.reply.send(StaleRouteSnafu.fail());
                continue;
            }
            if closed.load(Ordering::Acquire) {
                let _ = req.reply.send(ClosedSnafu.fail());
                continue;
            }

            // 1. Receipt dedup (check staged wave first, then prefetched MemTable/LSM).
            if let Some(&(saved_digest, saved_rev)) = staged_receipts.get(&req.prepared.receipt) {
                if saved_digest != req.prepared.digest {
                    let _ = req.reply.send(RequestMismatchSnafu.fail());
                } else {
                    metrics
                        .idempotent_replays_total
                        .fetch_add(1, Ordering::Relaxed);
                    waiters.push((req.reply, saved_rev, 0));
                }
                continue;
            }
            let receipt_val = match prefetched.get(&req.prepared.receipt) {
                Some(Ok(v)) => Ok(v.clone()),
                Some(Err(msg)) => Err(storage_error(msg)),
                None => read_memory(&db, &req.prepared.receipt).await,
            };
            match receipt_val {
                Ok(Some(mut saved)) => {
                    if saved.len() != 48 && saved.len() != 40 {
                        let _ = req.reply.send(
                            CorruptSnafu {
                                reason: "invalid request receipt",
                            }
                            .fail(),
                        );
                        continue;
                    }
                    let saved_digest = saved.split_to(32);
                    let saved_rev = saved.get_u64();
                    let expired = saved.len() == 8 && saved.get_u64() <= now;
                    if !expired {
                        if saved_digest.as_ref() != req.prepared.digest {
                            let _ = req.reply.send(RequestMismatchSnafu.fail());
                            continue;
                        }
                        let dur = durable_revision.clone();
                        let tx = durable_tx.clone();
                        let cls = closed.clone();
                        let g = grant.clone();
                        let m = metrics.clone();
                        tokio::spawn(async move {
                            match wait_durable_inner(&dur, &tx, &cls, g.as_ref(), saved_rev).await {
                                Ok(()) => {
                                    m.idempotent_replays_total.fetch_add(1, Ordering::Relaxed);
                                    let _ = req.reply.send(Ok(saved_rev));
                                }
                                Err(e) => {
                                    let _ = req.reply.send(Err(e));
                                }
                            }
                        });
                        continue;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    let _ = req.reply.send(Err(e));
                    continue;
                }
            }

            // 2. Evaluate all conditions atomically against `staged_overlay` + prefetched state.
            let mut conflict: Option<usize> = None;
            let mut storage_err: Option<Error> = None;
            for (index, (op, key)) in req.ops.iter().zip(&req.prepared.keys).enumerate() {
                if matches!(op.condition, Condition::Any) {
                    continue;
                }
                let current = match staged_overlay.get(key) {
                    Some(entry) => *entry,
                    None => {
                        let meta = match prefetched.get(key) {
                            Some(Ok(raw)) => decode_memory_meta(raw.as_ref()),
                            Some(Err(msg)) => Err(storage_error(msg)),
                            None => match read_memory(&db, key).await {
                                Ok(raw) => decode_memory_meta(raw.as_ref()),
                                Err(e) => Err(e),
                            },
                        };
                        match meta {
                            Ok(entry) => entry,
                            Err(e) => {
                                storage_err = Some(e);
                                break;
                            }
                        }
                    }
                };
                let is_live = |entry: Option<(u64, Option<u64>)>| {
                    entry.filter(|(_, exp)| exp.is_none_or(|e| e > now))
                };
                let allowed = match op.condition {
                    Condition::Any => true,
                    Condition::Absent => is_live(current).is_none(),
                    Condition::Revision(n) => {
                        if op.is_delete() {
                            current.is_some_and(|(r, _)| r == n)
                        } else {
                            is_live(current).is_some_and(|(r, _)| r == n)
                        }
                    }
                };
                if !allowed {
                    conflict = Some(index);
                    break;
                }
            }
            if let Some(err) = storage_err {
                let _ = req.reply.send(Err(err));
                continue;
            }
            if let Some(index) = conflict {
                metrics.conflicts_total.fetch_add(1, Ordering::Relaxed);
                let _ = req.reply.send(ConflictSnafu { index }.fail());
                continue;
            }

            // 3. Allocate monotonic revision and fold mutations + receipt into `merged_batch`.
            let Some(revision) = next_revision.checked_add(1) else {
                let _ = req.reply.send(Err(invalid("revision exhausted")));
                continue;
            };
            next_revision = revision;
            highest_rev = revision;
            accepted_count += 1;
            total_batch_bytes += req.batch_bytes;

            for (op, key) in req.ops.into_iter().zip(req.prepared.keys) {
                match op.action {
                    MutationAction::Put(v) => {
                        put_keys.push(key.clone());
                        staged_overlay.insert(key.clone(), Some((revision, op.expires_at_ms)));
                        merged_batch.put_bytes(key, codec::encode(&v, revision, op.expires_at_ms));
                    }
                    MutationAction::Delete => {
                        staged_overlay.insert(key.clone(), None);
                        merged_batch.delete(&key);
                    }
                    MutationAction::Check => {}
                }
            }
            let mut receipt_val = BytesMut::with_capacity(48);
            receipt_val.extend_from_slice(&req.prepared.digest);
            receipt_val.put_u64(revision);
            receipt_val.put_u64(now.saturating_add(receipt_ttl_ms));
            staged_receipts.insert(
                req.prepared.receipt.clone(),
                (req.prepared.digest, revision),
            );
            merged_batch.put_bytes_with_options(
                req.prepared.receipt,
                receipt_val.freeze(),
                &receipt_put_options,
            );
            waiters.push((req.reply, revision, req.batch_bytes));
        }

        if accepted_count == 0 {
            continue;
        }
        merged_batch.put(codec::REVISION, highest_rev.to_be_bytes());

        // Punch every Put key out of `dead_gaps` BEFORE submitting to SlateDB and hold
        // the guard until after `await_durable()` so no concurrent scan can skip or
        // cache over an active or newly committed Put.
        let gap_guard = dead_gaps.begin_write(&put_keys);

        // 4. Submit merged WriteBatch to SlateDB (updates MemTable + queues 1 WAL frame).
        let write_started = Instant::now();
        let handle = match db.write(merged_batch).await {
            Ok(h) => h,
            Err(e) => {
                closed.store(true, Ordering::Release);
                durable_tx.send_modify(|_| {});
                let msg = e.to_string();
                for (reply, _, _) in waiters {
                    let _ = reply.send(
                        StorageSnafu {
                            message: msg.clone(),
                        }
                        .fail(),
                    );
                }
                continue;
            }
        };

        // 5. Await WAL durability directly inside the group-commit leader (classic zero-linger
        //    group commit):
        //    - At QD=1, submits immediately with 0us artificial delay.
        //    - Under concurrency (QD=8..128), all writers arriving during the active `JournalS3`
        //      fsync accumulate in `rx` and coalesce into ONE single `WriteBatch` -> ONE single
        //      `LakeWal` frame -> ONE single fsync on the next iteration (bypassing `LakeWal`'s
        //      5-entry per-producer sequence window!).
        let _inflight_guard =
            InFlightWriteGuard::new(in_flight_writes.clone(), drain_notify.clone());
        if let Err(e) = handle.await_durable().await {
            closed.store(true, Ordering::Release);
            durable_tx.send_modify(|_| {});
            let msg = e.to_string();
            for (reply, _, _) in waiters {
                let _ = reply.send(
                    StorageSnafu {
                        message: msg.clone(),
                    }
                    .fail(),
                );
            }
            continue;
        }
        let durable_us = write_started.elapsed().as_micros() as u64;
        drop(gap_guard);
        metrics
            .writes_total
            .fetch_add(accepted_count, Ordering::Relaxed);
        metrics
            .write_bytes_total
            .fetch_add(total_batch_bytes, Ordering::Relaxed);
        metrics
            .await_durable_us_total
            .fetch_add(durable_us, Ordering::Relaxed);
        metrics.await_durable_count.fetch_add(1, Ordering::Relaxed);
        metrics
            .await_durable_max_us
            .fetch_max(durable_us, Ordering::Relaxed);
        metrics
            .current_revision
            .fetch_max(highest_rev, Ordering::AcqRel);
        durable_revision.fetch_max(highest_rev, Ordering::AcqRel);
        durable_tx.send_modify(|r| *r = (*r).max(highest_rev));
        let grant_ok = check_grant(grant.as_ref());
        for (reply, rev, _) in waiters {
            let _ = reply.send(match &grant_ok {
                Ok(()) => Ok(rev),
                Err(_) => StaleRouteSnafu.fail(),
            });
        }
    }
}

async fn wait_durable_inner(
    durable_revision: &AtomicU64,
    durable_tx: &watch::Sender<u64>,
    closed: &AtomicBool,
    grant: Option<&Arc<RwLock<Instant>>>,
    target_rev: u64,
) -> Result<()> {
    if durable_revision.load(Ordering::Acquire) >= target_rev {
        check_grant(grant)?;
        return Ok(());
    }
    let mut rx = durable_tx.subscribe();
    loop {
        if durable_revision.load(Ordering::Acquire) >= target_rev {
            check_grant(grant)?;
            return Ok(());
        }
        if closed.load(Ordering::Acquire) {
            return ClosedSnafu.fail();
        }
        if rx.changed().await.is_err() {
            return ClosedSnafu.fail();
        }
    }
}

impl PartitionStore {
    pub async fn from_db(db: Db, range: RangePartition) -> Result<Self> {
        Self::from_db_with_receipt_ttl(db, range, DEFAULT_RECEIPT_TTL_MS).await
    }

    /// Construct a [`PartitionStore`] with an explicit idempotency-receipt TTL (`> 0` ms).
    pub async fn from_db_with_receipt_ttl(
        db: Db,
        range: RangePartition,
        receipt_ttl_ms: u64,
    ) -> Result<Self> {
        if receipt_ttl_ms == 0 {
            let _ = db.close().await;
            return Err(invalid("receipt_ttl_ms must be > 0"));
        }
        let revision = match read_durable(&db, codec::REVISION).await {
            Ok(Some(mut v)) if v.len() == 8 => v.get_u64(),
            Ok(None) => 0,
            other => {
                let _ = db.close().await;
                return Err(other.err().unwrap_or_else(|| {
                    CorruptSnafu {
                        reason: "invalid revision",
                    }
                    .build()
                }));
            }
        };
        let db = Arc::new(db);
        let metrics = Arc::new(ShardMetrics::default());
        metrics.current_revision.store(revision, Ordering::Relaxed);
        metrics
            .last_flushed_revision
            .store(revision, Ordering::Relaxed);
        let closed = Arc::new(AtomicBool::new(false));
        let durable_revision = Arc::new(AtomicU64::new(revision));
        let (durable_tx, _) = watch::channel(revision);
        let durable_tx = Arc::new(durable_tx);
        let in_flight_writes = Arc::new(AtomicU64::new(0));
        let drain_notify = Arc::new(Notify::new());
        let grant_cell = Arc::new(RwLock::new(None));
        let (write_tx, write_rx) = mpsc::channel(GROUP_COMMIT_QUEUE_CAP);

        let dead_gaps = Arc::new(DeadGapIndex::default());
        let commit_ctx = GroupCommitContext {
            db: Arc::clone(&db),
            next_revision: revision,
            receipt_ttl_ms,
            closed: Arc::clone(&closed),
            durable_revision: Arc::clone(&durable_revision),
            durable_tx: Arc::clone(&durable_tx),
            in_flight_writes: Arc::clone(&in_flight_writes),
            drain_notify: Arc::clone(&drain_notify),
            grant_cell: Arc::clone(&grant_cell),
            metrics: Arc::clone(&metrics),
            dead_gaps: Arc::clone(&dead_gaps),
        };
        tokio::spawn(run_group_commit_loop(write_rx, commit_ctx));

        Ok(Self {
            db,
            write_tx,
            close_lock: Arc::new(Mutex::new(())),
            closed,
            durable_revision,
            durable_tx,
            in_flight_writes,
            drain_notify,
            grant: None,
            grant_cell,
            instance: Uuid::new_v4(),
            range,
            metrics,
            dead_gaps,
        })
    }

    pub(crate) fn set_grant(&mut self, until: Arc<RwLock<Instant>>) {
        *self.grant_cell.write().unwrap() = Some(Arc::clone(&until));
        self.grant = Some(until);
    }

    pub(crate) fn record_recovery_stats(&self, duration_ms: u64, wal_committed_end: u64) {
        self.metrics
            .recovery_duration_ms
            .store(duration_ms, Ordering::Relaxed);
        self.metrics
            .recovery_wal_committed_end
            .store(wal_committed_end, Ordering::Relaxed);
    }

    pub fn metrics_snapshot(&self) -> ShardMetricsSnapshot {
        ShardMetricsSnapshot {
            partition_id: self.range.id.0,
            table_id: self.range.table.0,
            reads_total: self.metrics.reads_total.load(Ordering::Relaxed),
            writes_total: self.metrics.writes_total.load(Ordering::Relaxed),
            scans_total: self.metrics.scans_total.load(Ordering::Relaxed),
            conflicts_total: self.metrics.conflicts_total.load(Ordering::Relaxed),
            idempotent_replays_total: self
                .metrics
                .idempotent_replays_total
                .load(Ordering::Relaxed),
            write_bytes_total: self.metrics.write_bytes_total.load(Ordering::Relaxed),
            pending_requests: self.metrics.pending_requests.load(Ordering::Relaxed),
            pending_queue_bytes: self.metrics.pending_queue_bytes.load(Ordering::Relaxed),
            await_durable_us_total: self.metrics.await_durable_us_total.load(Ordering::Relaxed),
            await_durable_count: self.metrics.await_durable_count.load(Ordering::Relaxed),
            await_durable_max_us: self.metrics.await_durable_max_us.load(Ordering::Relaxed),
            recovery_duration_ms: self.metrics.recovery_duration_ms.load(Ordering::Relaxed),
            recovery_wal_committed_end: self
                .metrics
                .recovery_wal_committed_end
                .load(Ordering::Relaxed),
            current_revision: self.metrics.current_revision.load(Ordering::Relaxed),
            l0_flushes_total: self.metrics.l0_flushes_total.load(Ordering::Relaxed),
        }
    }

    /// Flush the active memtable to L0 SSTs in object storage ONLY when new writes committed
    /// since the last flush. Advances `manifest.replay_after_wal_id` so StreamManager's
    /// age-based retention can reclaim old WAL extents while keeping idle shards free of
    /// empty SST spam.
    pub async fn flush_memtable_if_dirty(&self) -> Result<bool> {
        let cur = self.metrics.current_revision.load(Ordering::Acquire);
        if cur <= self.metrics.last_flushed_revision.load(Ordering::Acquire) {
            return Ok(false);
        }
        self.db
            .flush_with_options(FlushOptions {
                flush_type: FlushType::MemTable,
            })
            .await
            .map_err(storage_error)?;
        self.metrics
            .last_flushed_revision
            .fetch_max(cur, Ordering::AcqRel);
        self.metrics
            .l0_flushes_total
            .fetch_add(1, Ordering::Relaxed);
        Ok(true)
    }
    /// Spill this range's resident memory cache entries to the Foyer SSD disk tier (no-op
    /// when no disk tier is configured), freeing RAM immediately on range retirement.
    pub async fn flush_cache_to_disk(&self) -> Result<()> {
        self.db.flush_cache_to_disk().await.map_err(storage_error)
    }

    #[inline]
    fn check_open(&self) -> Result<()> {
        check_grant(self.grant.as_ref())?;
        if self.closed.load(Ordering::Acquire) {
            return ClosedSnafu.fail();
        }
        Ok(())
    }

    pub fn range(&self) -> &RangePartition {
        &self.range
    }

    #[inline]
    async fn get_durable_at(&self, key: &Bytes, now: u64) -> Result<Option<Record>> {
        match read_durable(&self.db, key).await? {
            Some(b) => codec::decode(b, now),
            None => Ok(None),
        }
    }

    pub(crate) async fn revision(&self) -> u64 {
        self.durable_revision.load(Ordering::Acquire)
    }

    pub async fn close(&self) -> Result<()> {
        let _guard = self.close_lock.lock().await;
        self.closed.store(true, Ordering::Release);
        self.durable_tx.send_modify(|_| {});
        while self.in_flight_writes.load(Ordering::Acquire) > 0 {
            self.drain_notify.notified().await;
        }
        self.db.close().await.map_err(storage_error)
    }
}

#[async_trait::async_trait]
impl Partition for PartitionStore {
    async fn get(&self, key: &Key) -> Result<Option<Record>> {
        let key = codec::key_bytes(key, &self.range)?;
        let _pending = PendingGuard::new(&self.metrics, 0);
        self.metrics.reads_total.fetch_add(1, Ordering::Relaxed);
        self.check_open()?;
        self.get_durable_at(&key, now_ms()?).await
    }
    async fn multi_get(&self, keys: &[Key]) -> Result<Vec<Option<Record>>> {
        self.multi_get_at(keys, now_ms()?).await
    }
    /// Request IDs are unique within a logical group. Retry the same mutations in the same order.
    async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> Result<u64> {
        if id.is_nil() {
            return Err(invalid("nil request ID"));
        }
        self.check_open()?;
        let prepared = codec::prepare(id, ops, &self.range)?;
        let batch_bytes: u64 = ops
            .iter()
            .zip(&prepared.keys)
            .map(|(op, k)| match &op.action {
                MutationAction::Put(v) => (k.len() + v.len()) as u64,
                MutationAction::Delete => k.len() as u64,
                MutationAction::Check => 0,
            })
            .sum();
        let wal_delta_bytes = 26
            + prepared.receipt.len()
            + 48
            + ops
                .iter()
                .zip(&prepared.keys)
                .map(|(op, k)| match &op.action {
                    MutationAction::Put(v) => 26 + k.len() + v.len() + 17,
                    MutationAction::Delete => 26 + k.len(),
                    MutationAction::Check => 0,
                })
                .sum::<usize>();
        let _pending = PendingGuard::new(&self.metrics, batch_bytes);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.write_tx
            .send(WriteRequest {
                prepared,
                ops: ops.to_vec(),
                batch_bytes,
                wal_delta_bytes,
                reply: reply_tx,
            })
            .await
            .map_err(|_| ClosedSnafu.build())?;
        reply_rx.await.map_err(|_| ClosedSnafu.build())?
    }

    async fn scan(&self, query: Query, limit: PageLimit, cursor: Option<Cursor>) -> Result<Page> {
        let local = match cursor {
            None => None,
            Some(Cursor::Local(c)) => Some(c),
            _ => return StaleCursorSnafu.fail(),
        };
        self.scan_at(query, limit, local, now_ms()?).await
    }
}
impl PartitionStore {
    pub(crate) async fn multi_get_at(&self, keys: &[Key], now: u64) -> Result<Vec<Option<Record>>> {
        if keys.len() > codec::MAX_KEYS {
            return Err(invalid("too many keys"));
        }
        let _pending = PendingGuard::new(&self.metrics, 0);
        self.metrics
            .reads_total
            .fetch_add(keys.len() as u64, Ordering::Relaxed);
        self.check_open()?;
        let mut encoded = Vec::with_capacity(keys.len());
        for key in keys {
            encoded.push(codec::key_bytes(key, &self.range)?);
        }
        let result = if encoded.len() <= 1 {
            let mut out = Vec::with_capacity(encoded.len());
            if let Some(k) = encoded.first() {
                out.push(self.get_durable_at(k, now).await?);
            }
            out
        } else {
            try_join_all(encoded.iter().map(|k| self.get_durable_at(k, now))).await?
        };
        let mut bytes = 0usize;
        for record in &result {
            bytes += record.as_ref().map_or(0, |r| r.value.len());
            if bytes > 4 * 1024 * 1024 {
                return Err(invalid("multi-get response exceeds 4 MiB"));
            }
        }
        Ok(result)
    }
    pub(crate) async fn scan_at(
        &self,
        query: Query,
        limit: PageLimit,
        cursor: Option<LocalCursor>,
        read_time: u64,
    ) -> Result<Page> {
        let span = ordered::bounds(&query, &self.range)?;
        if !(1..=codec::MAX_KEYS).contains(&limit.items)
            || !(1..=4 * 1024 * 1024).contains(&limit.bytes)
        {
            return Err(invalid("invalid scan limits"));
        }
        let _pending = PendingGuard::new(&self.metrics, 0);
        self.metrics.scans_total.fetch_add(1, Ordering::Relaxed);
        self.check_open()?;
        let current_rev = self.durable_revision.load(Ordering::Acquire);
        let mut pos = match cursor {
            Some(c)
                if c.instance == self.instance
                    && c.revision == current_rev
                    && c.query == query
                    && span.contains(&c.resume) =>
            {
                c
            }
            Some(_) => return StaleCursorSnafu.fail(),
            None => LocalCursor {
                instance: self.instance,
                revision: current_rev,
                resume: span.start,
                query,
                read_time,
            },
        };
        let (gap_seq, scan_start) = self
            .dead_gaps
            .snapshot_and_advance(pos.resume.clone(), &span.end);
        if scan_start >= span.end {
            return Ok(Page {
                rows: Vec::new(),
                next: None,
            });
        }
        pos.resume = scan_start.clone();
        let opts = ScanOptions {
            durability_filter: DurabilityLevel::Remote,
            cache_blocks: true,
            ..Default::default()
        };
        let mut iter = self
            .db
            .scan_with_options(scan_start.clone()..span.end.clone(), &opts)
            .await
            .map_err(storage_error)?;
        let mut rows = Vec::new();
        let mut remaining = limit.bytes;
        let mut first_entry_seen = false;
        // Bound examined entries even when a prefix consists entirely of expired records.
        for _ in 0..codec::MAX_KEYS {
            let Some(kv) = iter.next().await.map_err(storage_error)? else {
                if !first_entry_seen {
                    self.dead_gaps.record(gap_seq, scan_start, span.end.clone());
                }
                return Ok(Page { rows, next: None });
            };
            if !first_entry_seen {
                first_entry_seen = true;
                if kv.key > scan_start {
                    self.dead_gaps
                        .record(gap_seq, scan_start.clone(), kv.key.clone());
                }
            }
            if let Some(record) = codec::decode(kv.value, pos.read_time)? {
                let key = ordered::decode(kv.key.clone())?;
                let cost = kv.key.len() + record.value.len() + 17;
                if rows.len() >= limit.items || cost > remaining {
                    if rows.is_empty() {
                        return Err(invalid("row exceeds page byte budget"));
                    }
                    pos.resume = kv.key;
                    return Ok(Page {
                        rows,
                        next: Some(Cursor::Local(pos)),
                    });
                }
                remaining -= cost;
                rows.push((key, record));
            }
            let mut resume = BytesMut::from(kv.key.as_ref());
            resume.put_u8(0);
            pos.resume = resume.freeze();
        }
        Ok(Page {
            rows,
            next: (pos.resume < span.end).then_some(Cursor::Local(pos)),
        })
    }
}
