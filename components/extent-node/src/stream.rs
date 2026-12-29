mod inner;
mod inspection;
mod io;
mod lifecycle_and_seal;
mod metadata_and_producer;
mod pipeline;
#[cfg(test)]
mod tests;

pub use io::SecondaryRawBatch;
pub(crate) use io::{SecondaryEntry, SecondaryGate};
pub(crate) use lifecycle_and_seal::{ForwardInitOutcome, RegisterExtentSpec};
pub(crate) use metadata_and_producer::{ProducerBatchCommit, ProducerRecordWrite};
pub(crate) use pipeline::{LeaderGuard, OwnedLeaderGuard, StreamWriterState};

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::types::{Epoch, ExtentId, Offset, StorageClass, StreamId, TimestampType};
use crossbeam_channel::{Receiver, Sender, bounded, unbounded};
use smallvec::SmallVec;

use self::pipeline::StreamWriterCell;
use crate::ack_queue::AckQueue;
use crate::downstream::DownstreamSender;
use crate::extent::{ArenaBudget, Extent, ExtentWriter};
use crate::metrics::EnLatencyStats;
use crate::store::{ReplicaInfo, StreamJob, StreamOps};

/// Maximum number of evicted S3 extent metadata entries retained per stream in memory
/// for direct (non-`ClusterClient`) cold reads without an explicit `s3_key`.
const MAX_EVICTED_EXTENT_META: usize = 1024;

/// Maximum number of recent epochs for which the highest evicted extent summary
/// is retained on [`EvictedHistory`] (never evicted by `MAX_EVICTED_EXTENT_META`).
const MAX_TRACKED_EVICTED_EPOCHS: usize = 16;

/// Copy-on-write evicted S3 extent metadata history published inside [`StreamView`].
#[derive(Debug, Clone, Default)]
pub(crate) struct EvictedHistory {
    /// Bounded metadata of flushed S3 extents that have been evicted from memory,
    /// enabling fallback cold reads when callers omit `s3_key`.
    pub evicted_extents: HashMap<ExtentId, EvictedExtentMeta>,
    pub evicted_extents_order: VecDeque<ExtentId>,
    /// Highest evicted extent per recent epoch (`CARBON-003`): allows a Secondary
    /// whose flushed extents were all reclaimed by `flushed_cache_ttl_secs` while
    /// idle to still answer `SealExtentNodePrepare` accurately for its epoch.
    pub latest_evicted_by_epoch: VecDeque<(Epoch, EvictedExtentMeta)>,
    /// Monotonic highest `end_offset` across evicted extents (and epoch registrations),
    /// ensuring `max_offset()` never regresses to `0` when `extents` is empty after
    /// idle TTL eviction (`CARBON-003`).
    pub latest_evicted_end_offset: u64,
    /// Maximum `timestamp_ms` across evicted extents and prior epochs (`RegisterExtent.timestamp_floor_ms`).
    pub evicted_max_timestamp_ms: u64,
    /// True if this stream has evicted extents or began at `start_offset > 0` (prior-epoch history).
    pub has_evicted_history: bool,
}

/// Unified lock-free immutable snapshot of all reader-visible [`Stream`] state.
///
/// Published via [`ArcSwap`] by the single writer on lifecycle transitions
/// (register, rollover, eviction, seal, config update) and merged via `rcu`
/// with external monotonic epoch fences (`mark_epoch_sealed`, `mark_deleted`).
/// Hot-path appends, reads, `QueryOffset`, `LookupTimestamp`, and metrics load
/// this snapshot once with zero `RwLock` atomic RMWs.
#[derive(Debug, Clone)]
pub(crate) struct StreamView {
    pub epoch: Epoch,
    /// Highest fenced epoch (`u64::MAX` = none).
    pub sealed_epoch: u64,
    pub replica: Option<Arc<ReplicaInfo>>,
    /// Lock-free read-only [`Extent`] handles ordered oldest -> newest.
    pub extents: SmallVec<[Extent; 8]>,
    /// Cached per-secondary Sender clones (Primary only).
    pub downstream_txs: SmallVec<[DownstreamSender; 4]>,
    /// Copy-on-write evicted S3 extent metadata history.
    pub evicted: Arc<EvictedHistory>,
    /// Retention GC lower offset floor (`stream.trim_offset`) propagated via `RegisterExtent`.
    pub trim_offset: u64,
    /// Managed WAL writer token (`0` for unmanaged streams, `>= 1` for managed WAL streams).
    pub writer_token: u64,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub next_extent_id: ExtentId,
    pub min_extent_capacity: u32,
    pub max_extent_capacity: u32,
    pub next_extent_capacity: u32,
    pub growth_factor: u8,
    pub active_extent_created_at: Option<Instant>,
    pub max_extents: usize,
    pub enable_extent_pool: bool,
    pub deferred_successor: Option<DeferredSuccessor>,
}

impl StreamView {
    pub(crate) fn initial() -> Self {
        Self {
            epoch: Epoch(0),
            sealed_epoch: u64::MAX,
            replica: None,
            extents: SmallVec::new(),
            downstream_txs: SmallVec::new(),
            evicted: Arc::new(EvictedHistory::default()),
            trim_offset: 0,
            writer_token: 0,
            storage_class: StorageClass::S3,
            timestamp_type: TimestampType::LogAppendTime,
            next_extent_id: ExtentId(0),
            min_extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
            max_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
            next_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
            growth_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
            active_extent_created_at: None,
            max_extents: DEFAULT_CACHE_EXTENTS as usize,
            enable_extent_pool: false,
            deferred_successor: None,
        }
    }

    #[inline(always)]
    pub(crate) fn is_epoch_sealed(&self, epoch: Epoch) -> bool {
        self.sealed_epoch != u64::MAX && (epoch.0 as u64) <= self.sealed_epoch
    }

    /// Returns `true` for unmanaged streams (`writer_token == 0`) or when a managed
    /// WAL append carries the exact current durable writer token (`>= 1`).
    #[inline(always)]
    pub(crate) fn writer_token_matches(&self, token: u64) -> bool {
        self.writer_token == 0 || (token != 0 && token == self.writer_token)
    }

    #[inline(always)]
    pub(crate) fn primary_replica_at(&self, expected_epoch: Epoch) -> Option<&Arc<ReplicaInfo>> {
        if self.epoch != expected_epoch {
            return None;
        }
        self.replica
            .as_ref()
            .filter(|ri| ri.is_primary_at(expected_epoch))
    }

    #[inline(always)]
    pub(crate) fn secondary_replica_at(&self, expected_epoch: Epoch) -> Option<&Arc<ReplicaInfo>> {
        if self.epoch != expected_epoch {
            return None;
        }
        self.replica
            .as_ref()
            .filter(|ri| !ri.is_primary() && ri.epoch == expected_epoch)
    }

    #[inline]
    pub(crate) fn find_extent(&self, extent_id: ExtentId) -> Option<&Extent> {
        self.extents.iter().find(|e| e.id == extent_id)
    }

    #[inline]
    pub(crate) fn max_end_offset(&self) -> Offset {
        if let Some(last) = self.extents.last() {
            last.next_offset()
        } else {
            Offset(self.evicted.latest_evicted_end_offset)
        }
    }

    #[inline]
    pub(crate) fn is_s3_backpressured(&self) -> bool {
        self.max_extents > 0
            && self.extents.len() >= self.max_extents
            && self.storage_class.uses_s3()
            && self.extents.first().is_some_and(|e| !e.is_flushed())
    }

    #[inline]
    pub(crate) fn predicted_growth_capacity(&self) -> u32 {
        if self.max_extent_capacity > 0 && self.growth_factor > 1 {
            self.next_extent_capacity
                .saturating_mul(self.growth_factor as u32)
                .min(self.max_extent_capacity)
        } else {
            self.next_extent_capacity
        }
    }

    #[inline]
    pub(crate) fn extent_pool_active(&self) -> bool {
        self.enable_extent_pool
            || (self.max_extent_capacity > self.min_extent_capacity
                && self.next_extent_capacity >= self.max_extent_capacity)
    }

    #[inline]
    pub(crate) fn has_secondaries(&self) -> bool {
        !self.downstream_txs.is_empty()
    }

    /// The last sealed extent at the given epoch from this snapshot.
    pub(crate) fn last_immutable_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        self.extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.is_immutable())
            .map(|e| {
                let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    min_ts,
                    max_ts,
                )
            })
    }
}

/// Lock-free inbox receiving background pre-allocated standby arenas from
/// `spawn_blocking` without acquiring `in_flight` or any mutex.
struct StandbyInbox {
    tx: Sender<ExtentWriter>,
    rx: Receiver<ExtentWriter>,
    count: AtomicU64,
    bytes: AtomicU64,
}

impl StandbyInbox {
    fn new() -> Self {
        let (tx, rx) = bounded(2);
        Self {
            tx,
            rx,
            count: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    fn try_push(&self, spare: ExtentWriter) -> bool {
        let cap = spare.capacity() as u64;
        if self.tx.try_send(spare).is_ok() {
            self.count.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(cap, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    fn drain(&self, mut f: impl FnMut(ExtentWriter)) {
        while let Ok(spare) = self.rx.try_recv() {
            let cap = spare.capacity() as u64;
            self.count.fetch_sub(1, Ordering::Relaxed);
            self.bytes.fetch_sub(cap, Ordering::Relaxed);
            f(spare);
        }
    }
}

/// Per-stream resource breakdown returned by [`Stream::resource_stats`].
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamResourceStats {
    pub mutable_extents: u64,
    pub immutable_extents: u64,
    pub flushed_extents: u64,
    pub unflushed_immutable_extents: u64,
    pub pool_extents: u64,
    pub arena_active_bytes: u64,
    pub arena_pool_bytes: u64,
    pub arena_written_bytes: u64,
    pub backpressured: bool,
}

/// Reason for sealing the active extent and creating a new one.
/// Controls the capacity scaling heuristic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealReason {
    /// Extent arena is full — stream needs more space. Scale up: multiply capacity.
    ExtentFull,
    /// System tick detected an under-utilized extent (idle > threshold, < 50% full).
    /// Scale down: halve capacity (or jump to min if completely empty).
    IdleShrink,
    /// Time-based flush trigger for a non-empty S3 active extent (bounds RPO).
    /// Keeps capacity unchanged.
    TimeBasedFlush,
    /// Proactive local journal ring-buffer tail reclamation (`StorageClass::JournalS3`).
    /// Seals a quiet pinned extent ahead of ring wrap so it flushes to S3 and unpins `tail_lsn`.
    JournalReclaim,
}

/// Deterministic per-stream jitter (0..25% of `base`) to prevent synchronized
/// seal storms when streams age out together.
pub fn jittered_threshold(stream_id: StreamId, base: Duration) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    let permille = (stream_id.0.wrapping_mul(2_654_435_761) >> 24) as u64 % 250;
    let extra_ms = (base.as_millis() as u64).saturating_mul(permille) / 1000;
    base + Duration::from_millis(extra_ms)
}

/// Drop evicted/reclaimed extents outside locks and off the hot append thread.
/// Large arenas (>= 1 MiB) are handed to `tokio::task::spawn_blocking` when a
/// Tokio runtime is active so `munmap`/TLB shootdowns do not spike append tail
/// latency (`docs/memory-direct-reclaim-latency.pdf`).
pub(crate) fn drop_extents_off_hot_path(extents: Vec<ExtentWriter>) {
    if extents.is_empty() {
        return;
    }
    let has_large = extents.iter().any(|e| e.capacity() >= 1024 * 1024);
    if has_large && let Ok(handle) = tokio::runtime::Handle::try_current() {
        handle.spawn_blocking(move || drop(extents));
    } else {
        drop(extents);
    }
}

/// Lightweight metadata retained after a flushed S3 extent is evicted from
/// memory, allowing cold reads and recovery to locate the object and its timestamps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvictedExtentMeta {
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
}

/// Result of a Primary stream-level timestamp lookup (`LookupTimestamp` without `extent_id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrimaryTimestampLookup {
    /// Resolved directly from Primary RAM (or live tail when `matched_timestamp_ms` is `None`).
    Resolved {
        offset: Offset,
        matched_timestamp_ms: Option<u64>,
    },
    /// Target timestamp may reside in an evicted or prior-epoch S3 extent; caller should ask SM.
    NeedSmFallback,
}

/// Deferred successor extent state recorded when an autonomous `ExtentFull`
/// rollover hits temporary S3 flush backpressure or node `max_memory_bytes`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DeferredSuccessor {
    pub sealed_extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub epoch: Epoch,
    pub deferred_at: Instant,
}

/// A lock-free single-writer stream: an ordered, append-only sequence of messages
/// backed by a list of extents.
///
/// Thread-safe (`Send + Sync`, **zero `Mutex` / `RwLock`**):
/// - All mutations serialize through the per-stream `in_flight` pipeline
///   (`StreamWriterCell` + `LeaderGuard` / `OwnedLeaderGuard`).
/// - All concurrent readers (`Read`, `QueryOffset`, `LookupTimestamp`, metrics,
///   flusher, and hot-path metadata reads) load an immutable [`StreamView`]
///   from [`ArcSwap`] with zero atomic RMWs.
pub struct Stream {
    pub id: StreamId,

    /// Current epoch assigned by Stream Manager.
    epoch: AtomicU32,

    /// Per-stream monotonic accepted ingest counters for opt-in scheduling telemetry.
    pub(crate) schedule_bytes: AtomicU64,
    pub(crate) schedule_ops: AtomicU64,
    /// Replication fanout factor (`rf - 1` when Primary, `0` when Secondary).
    pub(crate) schedule_fanout: AtomicU8,
    /// Highest epoch fenced by an explicit SM seal (`u64::MAX` = none).
    sealed_epoch: AtomicU64,

    /// Permanently set when this stream is deleted.
    deleted: Arc<AtomicBool>,

    /// Unified immutable reader snapshot published via `ArcSwap`.
    view: Arc<ArcSwap<StreamView>>,

    /// Token-gated single-writer cell owning `in_flight` + `UnsafeCell<StreamWriterState>`.
    writer_cell: StreamWriterCell,

    /// High-priority control channel drained by the active leader BEFORE `job_rx`.
    admin_tx: Sender<StreamOps>,
    admin_rx: Receiver<StreamOps>,

    /// FIFO data channel for followers (Primary `AppendJob`s and Secondary `ForwardJob`s).
    job_tx: Sender<StreamJob>,
    job_rx: Receiver<StreamJob>,

    /// Lock-free inbox for background pre-allocated standby arenas.
    standby: Arc<StandbyInbox>,

    /// Lock-free resource stats mirrors updated by the single writer whenever
    /// `state.extent_pool` changes.
    pool_extents: AtomicU64,
    arena_pool_bytes: AtomicU64,

    /// Per-stream ACK queue for quorum-based replication (Primary only).
    ack_queue: OnceLock<AckQueue>,

    /// Node-level per-core lock-free latency stats, bound when registered on the store.
    latency_stats: OnceLock<Arc<EnLatencyStats>>,

    /// Tracks extents with an in-progress S3 flush (both Primary and DR paths).
    flush_in_progress: papaya::HashMap<ExtentId, ()>,

    /// Tracks the highest partial `actual_end_offset` already uploaded to S3
    /// for a lagging DR extent (`CARBON-016`).
    partial_flushed_end: papaya::HashMap<ExtentId, u64>,

    /// Guards against spawning duplicate background standby allocations concurrently.
    prealloc_in_flight: Arc<AtomicBool>,

    /// Monotonic `LogAppendTime` watermark (Unix epoch ms) for this stream.
    last_timestamp_ms: AtomicU64,

    /// Per-stream timestamp assignment policy (`LogAppendTime = 0`, `CreateTime = 1`).
    timestamp_type: AtomicU8,

    /// Lock-free mirror of `max_extent_capacity` for hot-path payload bounds validation.
    max_extent_capacity: AtomicU32,

    /// True once any idempotent producer sequence has been hydrated or recorded
    /// on this stream (skips snapshot capture on non-idempotent streams).
    has_producers: AtomicBool,

    /// Shared node-level atomic arena capacity budget.
    arena_budget: Arc<ArenaBudget>,

    /// Epoch reconstructed from the local `JournalS3` ring-buffer on ExtentNode
    /// startup (`0` = none). Compared against the requested seal epoch so a live
    /// successor epoch `E + 1` on the same node never leaks `recovered_from_journal`.
    recovered_journal_epoch: AtomicU32,

    /// Optional weak back-reference to the owning `ExtentNodeStore` so abnormal
    /// `LeaderGuard` / `OwnedLeaderGuard` drops can spawn the real follower
    /// drainer instead of discarding queued work (PL-001 / PL-002).
    recovery_store: OnceLock<std::sync::Weak<crate::store::ExtentNodeStore>>,
}

// Compile-time assertion that Stream is Send + Sync.
const _: () = {
    fn _assert_send<T: Send>() {}
    fn _assert_sync<T: Sync>() {}
    fn _assert_all() {
        _assert_send::<Stream>();
        _assert_sync::<Stream>();
    }
};

impl Stream {
    /// Create a new stream with an unlimited standalone budget (unit tests).
    pub fn new(id: StreamId) -> Self {
        Self::with_budget(id, Arc::new(ArenaBudget::new(0)))
    }

    /// Create a new stream bound to the node's shared [`ArenaBudget`].
    pub fn with_budget(id: StreamId, arena_budget: Arc<ArenaBudget>) -> Self {
        let (admin_tx, admin_rx) = unbounded();
        let (job_tx, job_rx) = unbounded();
        Self {
            id,
            epoch: AtomicU32::new(0),
            schedule_bytes: AtomicU64::new(0),
            schedule_ops: AtomicU64::new(0),
            schedule_fanout: AtomicU8::new(0),
            sealed_epoch: AtomicU64::new(u64::MAX),
            deleted: Arc::new(AtomicBool::new(false)),
            view: Arc::new(ArcSwap::from_pointee(StreamView::initial())),
            writer_cell: StreamWriterCell::new(),
            admin_tx,
            admin_rx,
            job_tx,
            job_rx,
            standby: Arc::new(StandbyInbox::new()),
            pool_extents: AtomicU64::new(0),
            arena_pool_bytes: AtomicU64::new(0),
            ack_queue: OnceLock::new(),
            latency_stats: OnceLock::new(),
            flush_in_progress: papaya::HashMap::new(),
            partial_flushed_end: papaya::HashMap::new(),
            prealloc_in_flight: Arc::new(AtomicBool::new(false)),
            last_timestamp_ms: AtomicU64::new(0),
            timestamp_type: AtomicU8::new(TimestampType::LogAppendTime.as_u8()),
            max_extent_capacity: AtomicU32::new(DEFAULT_MAX_EXTENT_CAPACITY),
            has_producers: AtomicBool::new(false),
            arena_budget,
            recovered_journal_epoch: AtomicU32::new(0),
            recovery_store: OnceLock::new(),
        }
    }

    #[inline]
    pub fn is_recovered_from_journal_at(&self, epoch: Epoch) -> bool {
        let ep = self.recovered_journal_epoch.load(Ordering::Acquire);
        ep != 0 && ep == epoch.0
    }

    #[inline]
    pub fn set_recovered_journal_epoch(&self, epoch: Epoch) {
        self.recovered_journal_epoch
            .store(epoch.0, Ordering::Release);
    }

    /// Bind the node's per-core latency stats (called once when the stream is registered).
    pub(crate) fn set_latency_stats(&self, stats: Arc<EnLatencyStats>) {
        let _ = self.latency_stats.set(stats);
    }

    /// Attach a weak back-reference to the owning [`ExtentNodeStore`] so
    /// abnormal leader-guard drops can spawn the real drainer.
    pub(crate) fn set_recovery_store(&self, store: std::sync::Weak<crate::store::ExtentNodeStore>) {
        let _ = self.recovery_store.set(store);
    }

    /// Upgrade the weak back-reference to the owning [`ExtentNodeStore`], if bound and alive.
    pub(crate) fn recovery_store(&self) -> Option<Arc<crate::store::ExtentNodeStore>> {
        self.recovery_store.get().and_then(|w| w.upgrade())
    }

    /// Try to acquire single-writer leadership by incrementing `in_flight` by `delta`.
    ///
    /// Returns `Ok(LeaderGuard)` when `prev == 0` (caller is the active leader),
    /// or `Err(prev)` when another leader is already active (caller must enqueue
    /// `delta` items onto `admin_tx` / `job_tx`).
    #[inline(always)]
    pub(crate) fn try_acquire_leader(self: &Arc<Self>, delta: u64) -> Result<LeaderGuard<'_>, u64> {
        let prev = self
            .writer_cell
            .in_flight
            .fetch_add(delta, Ordering::Acquire);
        if prev == 0 {
            Ok(LeaderGuard::new(self, delta))
        } else {
            Err(prev)
        }
    }

    /// Acquire single-writer leadership ONLY if the stream is currently idle (`0 -> 1`).
    /// Used by non-blocking system ticks so they never increment `in_flight` as a follower.
    #[inline(always)]
    pub(crate) fn try_acquire_leader_if_idle(self: &Arc<Self>) -> Option<LeaderGuard<'_>> {
        self.writer_cell
            .in_flight
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| LeaderGuard::new(self, 1))
    }

    /// Execute `f` against `&mut StreamWriterState` for standalone direct `Stream`
    /// methods (used by unit tests outside `ExtentNodeStore`).
    #[inline]
    pub(super) fn with_standalone_state<R>(
        &self,
        f: impl FnOnce(&mut StreamWriterState) -> R,
    ) -> R {
        self.writer_cell.with_standalone_mut(f)
    }

    /// Publish a fresh [`StreamView`] snapshot from `state`, merging external
    /// monotonic `sealed_epoch` and `deleted` flags via `ArcSwap::rcu` and
    /// immediately dropping the superseded `Arc<StreamView>` so evicted
    /// `Extent` handles release promptly.
    pub(super) fn publish_view(&self, state: &StreamWriterState) {
        self.epoch.store(state.epoch.0, Ordering::Release);
        self.max_extent_capacity
            .store(state.max_extent_capacity, Ordering::Release);
        self.timestamp_type
            .store(state.timestamp_type.as_u8(), Ordering::Release);
        let fanout = state
            .replica
            .as_ref()
            .filter(|r| r.is_primary())
            .map_or(0, |r| r.replication_factor.saturating_sub(1));
        self.schedule_fanout.store(fanout, Ordering::Relaxed);
        let old = self.view.rcu(|prev| {
            let ext_sealed = self.sealed_epoch.load(Ordering::Acquire);
            let merged_sealed = match (prev.sealed_epoch, ext_sealed) {
                (u64::MAX, s) => s,
                (p, u64::MAX) => p,
                (p, s) => p.max(s),
            };
            let is_deleted = self.deleted.load(Ordering::Acquire);
            Arc::new(state.build_view(merged_sealed, is_deleted))
        });
        drop(old);
    }

    /// Update lock-free `pool_extents` and `arena_pool_bytes` mirrors from `state`.
    #[inline]
    pub(super) fn sync_pool_stats(&self, state: &StreamWriterState) {
        self.pool_extents
            .store(state.extent_pool.len() as u64, Ordering::Relaxed);
        let pool_bytes: u64 = state.extent_pool.iter().map(|e| e.capacity() as u64).sum();
        self.arena_pool_bytes.store(pool_bytes, Ordering::Relaxed);
    }

    /// Drain any background-preallocated standby arenas from `self.standby` into
    /// `state.extent_pool`, returning any stale or excess arenas to drop off-hot-path.
    pub(super) fn drain_standby_into_pool(
        &self,
        state: &mut StreamWriterState,
    ) -> Vec<ExtentWriter> {
        let mut stale = Vec::new();
        let active = state.extent_pool_active() && state.max_extents > 0;
        let predicted = state.predicted_growth_capacity();
        self.standby.drain(|spare| {
            let cap = spare.capacity();
            if active
                && state.extent_pool.len() < 2
                && !state.extent_pool.iter().any(|e| e.capacity() == cap)
                && (cap == state.next_extent_capacity || cap == predicted)
            {
                state.extent_pool.push_back(spare);
            } else {
                stale.push(spare);
            }
        });
        self.sync_pool_stats(state);
        stale
    }

    /// Fence `epoch` (and any lower epoch) against further appends or autonomous
    /// rollovers once SM initiates a seal for `epoch`.
    pub fn mark_epoch_sealed(&self, epoch: Epoch) {
        let target = epoch.0 as u64;
        let mut cur = self.sealed_epoch.load(Ordering::Acquire);
        loop {
            if cur != u64::MAX && cur >= target {
                break;
            }
            match self.sealed_epoch.compare_exchange_weak(
                cur,
                target,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        let old = self.view.rcu(|prev| {
            let next_sealed = if prev.sealed_epoch == u64::MAX {
                target
            } else {
                prev.sealed_epoch.max(target)
            };
            let mut next = (**prev).clone();
            next.sealed_epoch = next_sealed;
            Arc::new(next)
        });
        drop(old);
    }

    /// Permanently fence all epochs and clear replica info when a stream is deleted.
    pub(crate) fn mark_deleted(&self) {
        let max_ep = u32::MAX as u64;
        self.deleted.store(true, Ordering::Release);
        self.sealed_epoch.store(max_ep, Ordering::Release);
        let old = self.view.rcu(|prev| {
            let mut next = (**prev).clone();
            next.sealed_epoch = max_ep;
            next.replica = None;
            Arc::new(next)
        });
        drop(old);
    }

    /// Whether `epoch` has been fenced by an explicit SM seal.
    #[inline]
    pub fn is_epoch_sealed(&self, epoch: Epoch) -> bool {
        let s = self.sealed_epoch.load(Ordering::Acquire);
        s != u64::MAX && (epoch.0 as u64) <= s
    }

    /// Whether any idempotent producer state has been recorded on this stream.
    #[inline]
    pub(crate) fn has_producers(&self) -> bool {
        self.has_producers.load(Ordering::Acquire)
    }

    pub(crate) fn has_spares(&self) -> bool {
        self.pool_extents.load(Ordering::Relaxed) != 0
            || self.standby.count.load(Ordering::Relaxed) != 0
    }

    /// Only unlinked writers: never modify the published retention window.
    pub(crate) fn release_spares(&self, state: &mut StreamWriterState) {
        let mut dropped: Vec<_> = state.extent_pool.drain(..).collect();
        self.standby.drain(|spare| dropped.push(spare));
        self.sync_pool_stats(state);
        drop_extents_off_hot_path(dropped);
    }

    /// Spawn a background blocking task to pre-allocate one standby arena of
    /// `target_capacity` bytes and deliver it via the lock-free `StandbyInbox`.
    pub(crate) fn maybe_prealloc_standby(&self, target_capacity: u32) {
        if target_capacity == 0 {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.prealloc_in_flight.load(Ordering::Acquire) {
            return;
        }
        // A fixed-size, explicitly pooled stream may warm its next admitted
        // retention slot before pressure sets in. This is not an extra slot.
        let within_window = {
            let view = self.view.load();
            view.storage_class == StorageClass::Memory
                && view.enable_extent_pool
                && view.min_extent_capacity == view.max_extent_capacity
                && view.extents.len() < view.max_extents
                && !self.arena_budget.at_pressure(75)
        };
        let reservation = if within_window {
            self.arena_budget.try_reserve(u64::from(target_capacity))
        } else {
            self.arena_budget
                .try_reserve_standby(u64::from(target_capacity))
        };
        let Some(reservation) = reservation else {
            return;
        };
        if self
            .prealloc_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let weak_standby = Arc::downgrade(&self.standby);
        let weak_view = Arc::downgrade(&self.view);
        let weak_deleted = Arc::downgrade(&self.deleted);
        let flag = Arc::clone(&self.prealloc_in_flight);
        handle.spawn_blocking(move || {
            struct ClearFlag(Arc<AtomicBool>);
            impl Drop for ClearFlag {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _guard = ClearFlag(flag);

            let spare = ExtentWriter::with_capacity_and_budget(
                ExtentId(0),
                Offset(0),
                target_capacity,
                Epoch(0),
                Some(reservation),
            );
            let (Some(standby), Some(view_arc), Some(deleted)) = (
                weak_standby.upgrade(),
                weak_view.upgrade(),
                weak_deleted.upgrade(),
            ) else {
                return;
            };
            if deleted.load(Ordering::Acquire) {
                return;
            }
            let view = view_arc.load();
            if view.extent_pool_active()
                && view.max_extents > 0
                && (view.next_extent_capacity == target_capacity
                    || view.predicted_growth_capacity() == target_capacity)
                && standby.try_push(spare)
            {
                // Re-check after push in case stream was deleted or pooling disabled concurrently.
                if deleted.load(Ordering::Acquire) || !view_arc.load().extent_pool_active() {
                    standby.drain(drop);
                }
            }
        });
    }
}

/// Result of replicating a batch of `Forward` frames onto a Secondary extent.
pub struct ReplicateBatchResult {
    pub entry_count: usize,
    pub offset_span: u32,
    pub total_bytes: u64,
    pub checksum_status: Option<bool>,
    pub last_offset: Option<Offset>,
}

/// Information about an extent that was sealed and rotated to a new extent.
#[derive(Debug, Clone)]
pub struct SealNotification {
    pub sealed_extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub new_extent_id: ExtentId,
    pub epoch: Epoch,
    /// The actual capacity of the newly created extent (adaptive sizing).
    pub new_extent_capacity: u32,
}

/// Outcome of attempting to seal the active extent and allocate a successor.
#[derive(Debug, Clone)]
pub enum SealOutcome {
    /// Active extent sealed and a successor extent was created in the same epoch.
    RolledOver(SealNotification),
    /// Active extent sealed on `ExtentFull`, but successor allocation was blocked
    /// by S3 backpressure or the node-level `max_memory_bytes` budget.
    SealedOnly {
        sealed_extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        epoch: Epoch,
    },
    /// No mutation: a mandatory replication control could not be reserved.
    DownstreamBusy,
    /// No seal occurred (not primary, already sealed, tick not due, or tick seal
    /// deferred while S3 backpressure / memory budget blocks allocation).
    Skipped,
}

impl SealOutcome {
    pub fn into_rolled_over(self) -> Option<SealNotification> {
        match self {
            Self::RolledOver(n) => Some(n),
            _ => None,
        }
    }
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let view = self.view.load();
        f.debug_struct("Stream")
            .field("id", &self.id)
            .field("extents", &view.extents)
            .field("epoch", &self.epoch.load(Ordering::Relaxed))
            .field("next_extent_id", &view.next_extent_id)
            .field("min_extent_capacity", &view.min_extent_capacity)
            .field("max_extent_capacity", &view.max_extent_capacity)
            .field("next_extent_capacity", &view.next_extent_capacity)
            .field("growth_factor", &view.growth_factor)
            .field("max_extents", &view.max_extents)
            .field(
                "in_flight",
                &self.writer_cell.in_flight.load(Ordering::Relaxed),
            )
            .field("has_ack_queue", &self.ack_queue.get().is_some())
            .finish()
    }
}
