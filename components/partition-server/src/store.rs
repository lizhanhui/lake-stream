use super::{
    DEFAULT_RECEIPT_TTL_MS, codec,
    dead_gaps::DeadGapIndex,
    group_commit::{
        GROUP_COMMIT_QUEUE_CAP, GroupCommitContext, WriteRequest, spawn_group_commit_pipeline,
    },
    storage_error,
};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::future::try_join_all;
use partition_api::*;
use slatedb_wal::slatedb::{
    Db, DbCacheManagerOps,
    config::{DurabilityLevel, FlushOptions, FlushType, ReadOptions, ScanOptions},
};
use std::{
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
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
pub(crate) struct ShardMetrics {
    pub(crate) reads_total: AtomicU64,
    pub(crate) writes_total: AtomicU64,
    pub(crate) scans_total: AtomicU64,
    pub(crate) conflicts_total: AtomicU64,
    pub(crate) idempotent_replays_total: AtomicU64,
    pub(crate) write_bytes_total: AtomicU64,
    pub(crate) pending_requests: AtomicU64,
    pub(crate) pending_queue_bytes: AtomicU64,
    pub(crate) await_durable_us_total: AtomicU64,
    pub(crate) await_durable_count: AtomicU64,
    pub(crate) await_durable_max_us: AtomicU64,
    pub(crate) recovery_duration_ms: AtomicU64,
    pub(crate) recovery_wal_committed_end: AtomicU64,
    pub(crate) current_revision: AtomicU64,
    pub(crate) last_flushed_revision: AtomicU64,
    pub(crate) l0_flushes_total: AtomicU64,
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

/// Group-committing range store:
/// - Durable reads (`get`, `multi_get`, `scan`) run lock-free against SlateDB `DurabilityLevel::Remote`.
/// - Concurrent writes coalesce inside a dedicated per-range group-commit actor into a single
///   atomic SlateDB `WriteBatch` (preserving per-request monotonic revisions, conditional CAS
///   semantics, group-local receipts, and the 1 MiB WAL frame budget) before pipelining WAL
///   durability through an ordered FIFO reaper (`max_in_flight = 1..=5`).
pub struct PartitionStore {
    db: Arc<Db>,
    write_tx: RwLock<Option<mpsc::Sender<WriteRequest>>>,
    shutdown_tx: watch::Sender<bool>,
    leader_handle: Mutex<Option<JoinHandle<()>>>,
    reaper_handle: Mutex<Option<JoinHandle<()>>>,
    close_lock: Arc<Mutex<()>>,
    closed: Arc<AtomicBool>,
    durable_revision: Arc<AtomicU64>,
    durable_tx: Arc<watch::Sender<u64>>,
    pub(crate) grant: Option<Arc<RwLock<Instant>>>,
    grant_cell: Arc<RwLock<Option<Arc<RwLock<Instant>>>>>,
    instance: Uuid,
    range: RangePartition,
    metrics: Arc<ShardMetrics>,
    dead_gaps: Arc<DeadGapIndex>,
}

pub(crate) fn check_grant(grant: Option<&Arc<RwLock<Instant>>>) -> Result<()> {
    if grant.is_some_and(|until| Instant::now() >= *until.read().unwrap()) {
        return StaleRouteSnafu.fail();
    }
    Ok(())
}

pub(crate) fn now_ms() -> Result<u64> {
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

impl PartitionStore {
    pub async fn from_db(db: Db, range: RangePartition) -> Result<Self> {
        Self::from_db_with_options(db, range, DEFAULT_RECEIPT_TTL_MS, 1).await
    }

    /// Construct a [`PartitionStore`] with an explicit idempotency-receipt TTL (`> 0` ms).
    pub async fn from_db_with_receipt_ttl(
        db: Db,
        range: RangePartition,
        receipt_ttl_ms: u64,
    ) -> Result<Self> {
        Self::from_db_with_options(db, range, receipt_ttl_ms, 1).await
    }

    /// Construct a [`PartitionStore`] with explicit receipt TTL and WAL pipeline depth (`1..=5`).
    pub async fn from_db_with_options(
        db: Db,
        range: RangePartition,
        receipt_ttl_ms: u64,
        max_in_flight: usize,
    ) -> Result<Self> {
        Self::from_db_inner(
            db,
            range,
            receipt_ttl_ms,
            max_in_flight,
            #[cfg(test)]
            None,
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn from_db_with_test_hook(
        db: Db,
        range: RangePartition,
        max_in_flight: usize,
        hook: crate::group_commit::TestDurabilityHook,
    ) -> Result<Self> {
        Self::from_db_inner(db, range, DEFAULT_RECEIPT_TTL_MS, max_in_flight, Some(hook)).await
    }

    async fn from_db_inner(
        db: Db,
        range: RangePartition,
        receipt_ttl_ms: u64,
        max_in_flight: usize,
        #[cfg(test)] test_durability_hook: Option<crate::group_commit::TestDurabilityHook>,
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
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let grant_cell = Arc::new(RwLock::new(None));
        let (write_tx, write_rx) = mpsc::channel(GROUP_COMMIT_QUEUE_CAP);

        let dead_gaps = Arc::new(DeadGapIndex::default());
        let commit_ctx = GroupCommitContext {
            db: Arc::clone(&db),
            next_revision: revision,
            receipt_ttl_ms,
            max_in_flight: max_in_flight.clamp(1, 5),
            closed: Arc::clone(&closed),
            shutdown_rx,
            durable_revision: Arc::clone(&durable_revision),
            durable_tx: Arc::clone(&durable_tx),
            grant_cell: Arc::clone(&grant_cell),
            metrics: Arc::clone(&metrics),
            dead_gaps: Arc::clone(&dead_gaps),
            #[cfg(test)]
            test_durability_hook,
        };
        let (leader_handle, reaper_handle) = spawn_group_commit_pipeline(write_rx, commit_ctx);

        Ok(Self {
            db,
            write_tx: RwLock::new(Some(write_tx)),
            shutdown_tx,
            leader_handle: Mutex::new(Some(leader_handle)),
            reaper_handle: Mutex::new(Some(reaper_handle)),
            close_lock: Arc::new(Mutex::new(())),
            closed,
            durable_revision,
            durable_tx,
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
        let _ = self.shutdown_tx.send(true);
        self.durable_tx.send_modify(|_| {});
        // Stop new admissions, join the wave leader (draining any active `db.write()` and
        // closing `reaper_tx`), then join the FIFO reaper (draining every submitted wave's
        // `await_durable()`), BEFORE closing SlateDB.
        let _ = self.write_tx.write().unwrap().take();
        if let Some(handle) = self.leader_handle.lock().await.take() {
            let _ = handle.await;
        }
        if let Some(handle) = self.reaper_handle.lock().await.take() {
            let _ = handle.await;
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
        let tx = self
            .write_tx
            .read()
            .unwrap()
            .clone()
            .ok_or_else(|| ClosedSnafu.build())?;
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(WriteRequest {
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
