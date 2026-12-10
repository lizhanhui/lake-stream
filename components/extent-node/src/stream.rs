mod inner;
mod inspection;
mod io;
mod lifecycle_and_seal;
mod metadata_and_producer;
#[cfg(test)]
mod tests;

pub(crate) use io::SecondaryGate;
pub(crate) use lifecycle_and_seal::ForwardInitOutcome;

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
use crossbeam_channel::{Receiver, Sender, unbounded};
use parking_lot::{Mutex, RwLock};

use crate::ack_queue::AckQueue;
use crate::downstream::DownstreamSender;
use crate::extent::{ArenaBudget, Extent, ExtentWriter};
use crate::store::{AppendJob, ReplicaInfo, StreamOps};

/// Atomic per-stream snapshot of epoch, fence, and replica assignment.
///
/// Published via [`ArcSwap`] on [`Stream`] so hot-path appends, reads,
/// secondary forwards, and watermark updates observe a mutually consistent
/// `(epoch, sealed_epoch, replica)` without any node-wide lock or secondary
/// `replicas` map lookup.
#[derive(Debug, Clone)]
pub(crate) struct StreamRoleState {
    pub epoch: Epoch,
    /// Highest fenced epoch (`u64::MAX` = none).
    pub sealed_epoch: u64,
    pub replica: Option<Arc<ReplicaInfo>>,
}

impl StreamRoleState {
    pub(crate) fn initial() -> Self {
        Self {
            epoch: Epoch(0),
            sealed_epoch: u64::MAX,
            replica: None,
        }
    }

    #[inline(always)]
    pub(crate) fn is_epoch_sealed(&self, epoch: Epoch) -> bool {
        self.sealed_epoch != u64::MAX && (epoch.0 as u64) <= self.sealed_epoch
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
}

/// Deterministic per-stream jitter (0..25% of `base`) to prevent synchronized
/// seal storms when streams age out together.
pub fn jittered_threshold(stream_id: StreamId, base: Duration) -> Duration {
    if base.is_zero() {
        return Duration::ZERO;
    }
    // Knuth multiplicative hash mapped to [0, 250) parts-per-thousand (0..25%).
    let permille = (stream_id.0.wrapping_mul(2_654_435_761) >> 24) as u64 % 250;
    let extra_ms = (base.as_millis() as u64).saturating_mul(permille) / 1000;
    base + Duration::from_millis(extra_ms)
}

/// Drop evicted/reclaimed extents outside locks and off the hot append thread.
/// Large arenas (>= 1 MiB) are handed to `tokio::task::spawn_blocking` when a
/// Tokio runtime is active so `munmap`/TLB shootdowns do not spike append tail
/// latency (`docs/memory-direct-reclaim-latency.pdf`).
fn drop_extents_off_hot_path(extents: Vec<ExtentWriter>) {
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

/// Maximum number of evicted S3 extent metadata entries retained per stream in memory
/// for direct (non-`ClusterClient`) cold reads without an explicit `s3_key`.
const MAX_EVICTED_EXTENT_META: usize = 1024;

/// Maximum number of recent epochs for which the highest evicted extent summary
/// is retained on `StreamInner` (never evicted by `MAX_EVICTED_EXTENT_META`).
const MAX_TRACKED_EVICTED_EPOCHS: usize = 16;

/// Exclusive writer handles for live extents on a [`Stream`], stored outside
/// `StreamInner`'s `RwLock` so hot-path Primary appends and Secondary replication
/// never contend with lock-free readers (`inner.read()`).
///
/// **Lock ordering invariant:** Whenever both `Stream::writers` and `Stream::inner`
/// are required (cold lifecycle transitions only), ALWAYS lock `writers` BEFORE `inner`.
/// Hot-path writes touch ONLY `writers`; hot-path reads touch ONLY `inner`.
struct StreamWriters {
    writers: Vec<ExtentWriter>,
    /// Pool of recycled extent writers ready for reuse. Avoids ~5ms allocation
    /// on extent-full transitions. Only populated when `enable_extent_pool` is true.
    extent_pool: VecDeque<ExtentWriter>,
}

impl StreamWriters {
    #[inline]
    fn active_mut(&mut self) -> Option<&mut ExtentWriter> {
        self.writers.last_mut()
    }

    #[inline]
    fn find_mut(&mut self, extent_id: ExtentId) -> Option<&mut ExtentWriter> {
        self.writers.iter_mut().find(|w| w.id == extent_id)
    }

    fn remove(&mut self, extent_id: ExtentId) -> Option<ExtentWriter> {
        let pos = self.writers.iter().position(|w| w.id == extent_id)?;
        Some(self.writers.remove(pos))
    }

    fn seal_extent(
        &mut self,
        extent_id: ExtentId,
        committed_offset: Option<u64>,
    ) -> Option<(u64, u64)> {
        let last = self.writers.last_mut()?;
        if last.id != extent_id {
            return None;
        }
        if last.state() == common::types::ExtentState::Immutable {
            return None;
        }
        let start_offset = last.start_offset.0;
        let end_offset = last.seal(committed_offset);
        Some((start_offset, end_offset))
    }
}

/// Mutable state protected by `RwLock`. Grouped here so that a single
/// lock acquisition covers all fields that need coordinated mutation.
struct StreamInner {
    /// Lock-free read-only [`Extent`] handles ordered oldest -> newest.
    extents: Vec<Extent>,

    /// Bounded metadata of flushed S3 extents that have been evicted from memory,
    /// enabling fallback cold reads when callers omit `s3_key`.
    evicted_extents: HashMap<ExtentId, EvictedExtentMeta>,
    evicted_extents_order: VecDeque<ExtentId>,

    /// Highest evicted extent per recent epoch (`CARBON-003`): allows a Secondary
    /// whose flushed extents were all reclaimed by `flushed_cache_ttl_secs` while
    /// idle to still answer `SealExtentNodePrepare` accurately for its epoch.
    latest_evicted_by_epoch: VecDeque<(Epoch, EvictedExtentMeta)>,

    /// Monotonic highest `end_offset` across evicted extents (and epoch registrations),
    /// ensuring `max_offset()` never regresses to `0` when `extents` is empty after
    /// idle TTL eviction (`CARBON-003`).
    latest_evicted_end_offset: u64,

    /// Maximum `timestamp_ms` across evicted extents and prior epochs (`RegisterExtent.timestamp_floor_ms`).
    /// Used by the Primary `LookupTimestamp` fast path: if `target_ts > evicted_max_timestamp_ms`,
    /// no evicted/historical extent can contain a matching record.
    evicted_max_timestamp_ms: u64,

    /// True if this stream has evicted extents or began at `start_offset > 0` (prior-epoch history).
    has_evicted_history: bool,

    /// Retention GC lower offset floor (`stream.trim_offset`) propagated via `RegisterExtent`.
    trim_offset: u64,

    /// Next extent ID for autonomous creation within the current epoch.
    /// Initialized to `first_extent_id + 1` when SM sends RegisterExtent.
    next_extent_id: ExtentId,

    /// Minimum extent capacity (floor for adaptive shrink). From SM via RegisterExtent.
    min_extent_capacity: u32,

    /// Maximum extent capacity (ceiling for adaptive growth). From SM via RegisterExtent.
    max_extent_capacity: u32,

    /// Capacity to use for the next autonomously created extent.
    /// Adaptive: grows by `growth_factor` on extent-full, halves on idle-shrink.
    /// Clamped to [min_extent_capacity, max_extent_capacity].
    next_extent_capacity: u32,

    /// Growth factor for adaptive capacity scaling on extent-full.
    /// On extent-full, `next_extent_capacity = min(current * growth_factor, max)`.
    /// Configurable per stream (default 2). Higher values (e.g. 8) reach
    /// steady-state faster with fewer extent transitions.
    growth_factor: u8,

    /// When the current active extent was created (for the 5-minute idle-shrink rule).
    active_extent_created_at: Option<Instant>,

    /// Maximum number of extents to retain. 0 = no limit.
    /// When exceeded, the oldest sealed extents are dropped to free memory.
    max_extents: usize,

    /// Cached per-secondary Sender clones (Primary only).
    /// Populated at RegisterExtent time from DownstreamPool.
    /// Vec since RF is small (1-3); iteration is the hot path.
    downstream_txs: Vec<DownstreamSender>,

    /// Whether extent-pool recycling and background standby pre-allocation are enabled.
    enable_extent_pool: bool,

    /// Storage class for sealed extents: S3 or Memory.
    storage_class: StorageClass,

    /// Deferred successor pending S3 flush / memory backpressure relief.
    /// Set ONLY when an autonomous `ExtentFull` seal returns `SealOutcome::SealedOnly`;
    /// cleared on explicit SM seals, `register_extent*`, or once resumed.
    deferred_successor: Option<DeferredSuccessor>,
}

/// Deferred successor extent state recorded when an autonomous `ExtentFull`
/// rollover hits temporary S3 flush backpressure or node `max_memory_bytes`.
#[derive(Debug, Clone, Copy)]
struct DeferredSuccessor {
    sealed_extent_id: ExtentId,
    start_offset: u64,
    end_offset: u64,
    first_timestamp_ms: u64,
    max_timestamp_ms: u64,
    epoch: Epoch,
    deferred_at: Instant,
}

/// A stream: an ordered, append-only sequence of messages backed by a list of extents.
///
/// Thread-safe (`Send + Sync`). All public methods take `&self`:
/// - Hot-path reads (`epoch`, `in_flight`) use lock-free atomics.
/// - Extent reads (`append`, `read`, `try_append_active`, ...) use `inner.read()`.
/// - Mutations (`seal`, `register_extent`, `seal_and_create_next`, ...) use `inner.write()`.
///
/// The active (last) extent is a lock-free arena. Multiple concurrent appenders
/// can write to it without any external mutex -- offset assignment, payload copy,
/// and commit advancement are all handled by the Extent's internal atomics.
///
/// Each extent maintains an internal index mapping sequence numbers to byte
/// positions (compressed u32 pointers). The index is populated atomically during
/// append and used during read to resolve offsets without client-side byte_pos.
///
/// Pipelined group commit is coordinated at the stream level via `in_flight`,
/// `job_tx`, and `job_rx`. This ensures extent transitions (seal + create) are
/// handled transparently by the stream-level leader without callers needing to
/// know about individual extent boundaries.
pub struct Stream {
    pub id: StreamId,

    /// Current epoch assigned by Stream Manager. AtomicU32 for lock-free
    /// hot-path reads; updated via `register_extent` / `set_epoch` / `set_role_state`.
    epoch: AtomicU32,

    /// Atomic combined snapshot of `(epoch, sealed_epoch, Option<Arc<ReplicaInfo>>)`
    /// updated via `ArcSwap::rcu` / `store` so hot paths never take a node-wide lock
    /// or perform a second `replicas.pin()` map lookup.
    role_state: ArcSwap<StreamRoleState>,

    /// Leader election counter for pipelined group commit (stream-level).
    /// 0 = idle. The leader owns the entire stream, handling extent transitions
    /// and high-priority admin ops inline.
    in_flight: AtomicU64,

    /// High-priority control channel drained by the active leader BEFORE `job_rx`.
    admin_tx: Sender<StreamOps>,
    admin_rx: Receiver<StreamOps>,

    /// Channel for followers to submit append jobs to the active writer.
    job_tx: Sender<AppendJob>,
    job_rx: Receiver<AppendJob>,

    /// Per-stream ACK queue for quorum-based replication (Primary only).
    /// `None` on Secondaries. Initialized once at RegisterExtent time via `OnceLock`.
    /// Has its own internal Mutex — lives outside `inner`'s RwLock to avoid
    /// forcing the append hot path into a write lock.
    ack_queue: OnceLock<AckQueue>,

    /// Tracks extents with an in-progress S3 flush (both Primary and DR paths).
    /// Used to deduplicate concurrent flush requests for the same extent.
    /// Lock-free via papaya::HashMap.
    flush_in_progress: papaya::HashMap<ExtentId, ()>,

    /// Tracks the highest partial `actual_end_offset` already uploaded to S3
    /// for a lagging DR extent (`actual_end_offset < requested end_offset`),
    /// preventing repeated S3 re-encoding and re-PUTs when an extent is
    /// unrecoverable (`CARBON-016`).
    partial_flushed_end: papaya::HashMap<ExtentId, u64>,

    /// Exclusive `!Sync` writer handles and standby extent pool for this stream.
    /// Lives outside `inner`'s `RwLock` so Primary appends and Secondary replication
    /// proceed without taking `inner.read()` and never contend with lock-free readers.
    ///
    /// Strict lock order: always acquire `writers` BEFORE `inner` when both are needed.
    writers: Arc<Mutex<StreamWriters>>,

    /// Mutable state protected by RwLock (Arc-wrapped so background standby
    /// pre-allocation tasks can hold a `Weak` reference without extending
    /// the stream's lifetime).
    inner: Arc<RwLock<StreamInner>>,

    /// Guards against spawning duplicate background standby allocations for
    /// this stream concurrently.
    prealloc_in_flight: Arc<AtomicBool>,

    /// Highest epoch fenced by an explicit SM seal (`u64::MAX` = none).
    /// Prevents concurrent appends or autonomous `seal_and_create` rollovers
    /// from creating new extents in an epoch that SM has already sealed.
    sealed_epoch: AtomicU64,

    /// Monotonic `LogAppendTime` watermark (Unix epoch ms) for this stream.
    /// Single-writer Primary leader computes `max(now_ms, last_timestamp_ms)`;
    /// initialized from `RegisterExtent.timestamp_floor_ms` on epoch transitions
    /// and raised via `fetch_max` during Secondary replication.
    last_timestamp_ms: AtomicU64,

    /// Per-stream timestamp assignment policy (`LogAppendTime = 0`, `CreateTime = 1`).
    /// Stored as a lock-free `AtomicU8` for 0-ns reads on the append hot path.
    timestamp_type: AtomicU8,

    /// Lock-free mirror of `StreamInner::max_extent_capacity` for hot-path payload
    /// size validation without acquiring `self.inner.read()`.
    max_extent_capacity: AtomicU32,

    /// Shared node-level atomic arena capacity budget.
    arena_budget: Arc<ArenaBudget>,

    /// Per-stream idempotent producer sequence/epoch state table (5-batch dedup ring).
    /// Lives outside `inner`'s RwLock so Primary appends never contend with concurrent reads.
    producer_state: parking_lot::Mutex<crate::producer_state::ProducerStateTable>,

    /// Rate-limiter state for `downstream channel full` drop logs (at most 1/sec per stream).
    last_drop_log_ms: AtomicU64,
    suppressed_drop_logs: AtomicU64,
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
    // ── Construction ────────────────────────────────────────────────────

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
            role_state: ArcSwap::from_pointee(StreamRoleState::initial()),
            in_flight: AtomicU64::new(0),
            admin_tx,
            admin_rx,
            job_tx,
            job_rx,
            ack_queue: OnceLock::new(),
            flush_in_progress: papaya::HashMap::new(),
            partial_flushed_end: papaya::HashMap::new(),
            writers: Arc::new(Mutex::new(StreamWriters {
                writers: Vec::new(),
                extent_pool: VecDeque::new(),
            })),
            inner: Arc::new(RwLock::new(StreamInner {
                extents: Vec::new(),
                evicted_extents: HashMap::new(),
                evicted_extents_order: VecDeque::new(),
                latest_evicted_by_epoch: VecDeque::new(),
                latest_evicted_end_offset: 0,
                evicted_max_timestamp_ms: 0,
                has_evicted_history: false,
                trim_offset: 0,
                next_extent_id: ExtentId(0),
                min_extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
                max_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
                next_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
                growth_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
                active_extent_created_at: None,
                max_extents: DEFAULT_CACHE_EXTENTS as usize,
                downstream_txs: Vec::new(),
                enable_extent_pool: false,
                storage_class: StorageClass::S3,
                deferred_successor: None,
            })),
            prealloc_in_flight: Arc::new(AtomicBool::new(false)),
            sealed_epoch: AtomicU64::new(u64::MAX),
            last_timestamp_ms: AtomicU64::new(0),
            timestamp_type: AtomicU8::new(TimestampType::LogAppendTime.as_u8()),
            max_extent_capacity: AtomicU32::new(DEFAULT_MAX_EXTENT_CAPACITY),
            arena_budget,
            producer_state: parking_lot::Mutex::new(
                crate::producer_state::ProducerStateTable::new(),
            ),
            last_drop_log_ms: AtomicU64::new(0),
            suppressed_drop_logs: AtomicU64::new(0),
        }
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
        self.role_state.rcu(|prev| {
            let next_sealed = if prev.sealed_epoch == u64::MAX {
                target
            } else {
                prev.sealed_epoch.max(target)
            };
            StreamRoleState {
                epoch: prev.epoch,
                sealed_epoch: next_sealed,
                replica: prev.replica.clone(),
            }
        });
    }

    /// Permanently fence all epochs and clear replica info when a stream is deleted.
    pub(crate) fn mark_deleted(&self) {
        let max_ep = u32::MAX as u64;
        self.sealed_epoch.store(max_ep, Ordering::Release);
        self.role_state.rcu(|prev| StreamRoleState {
            epoch: prev.epoch,
            sealed_epoch: max_ep,
            replica: None,
        });
    }

    /// Whether `epoch` has been fenced by an explicit SM seal.
    #[inline]
    pub fn is_epoch_sealed(&self, epoch: Epoch) -> bool {
        let s = self.sealed_epoch.load(Ordering::Acquire);
        s != u64::MAX && (epoch.0 as u64) <= s
    }

    /// Spawn a background blocking task to pre-allocate one standby arena of
    /// `target_capacity` bytes and push it into `extent_pool` off the hot path.
    ///
    /// No-op if `target_capacity == 0`, if another pre-allocation is already in
    /// flight for this stream, or if called outside a Tokio runtime (e.g., in
    /// synchronous unit tests).
    fn maybe_prealloc_standby(&self, target_capacity: u32) {
        if target_capacity == 0 {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        // Atomically reserve arena budget BEFORE spawning so in-flight standby
        // allocations can never overshoot `max_memory_bytes` (ISSUE-004).
        let Some(reservation) = self.arena_budget.try_reserve(target_capacity as u64) else {
            return;
        };
        if self
            .prealloc_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let weak_writers = Arc::downgrade(&self.writers);
        let weak_inner = Arc::downgrade(&self.inner);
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
            if let (Some(writers_arc), Some(inner_arc)) =
                (weak_writers.upgrade(), weak_inner.upgrade())
            {
                let mut writers = writers_arc.lock();
                let inner = inner_arc.read();
                if inner.extent_pool_active()
                    && inner.max_extents > 0
                    && writers.extent_pool.len() < 2
                    && !writers
                        .extent_pool
                        .iter()
                        .any(|e| e.capacity() == target_capacity)
                    && (inner.next_extent_capacity == target_capacity
                        || inner.predicted_growth_capacity() == target_capacity)
                {
                    writers.extent_pool.push_back(spare);
                }
                // Otherwise `spare` drops right here on the blocking thread.
            }
        });
    }

    // ── Lock-free accessors (no lock needed) ───────────────────────────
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
        let inner = self.inner.read();
        f.debug_struct("Stream")
            .field("id", &self.id)
            .field("extents", &inner.extents)
            .field("epoch", &self.epoch.load(Ordering::Relaxed))
            .field("next_extent_id", &inner.next_extent_id)
            .field("min_extent_capacity", &inner.min_extent_capacity)
            .field("max_extent_capacity", &inner.max_extent_capacity)
            .field("next_extent_capacity", &inner.next_extent_capacity)
            .field("growth_factor", &inner.growth_factor)
            .field("max_extents", &inner.max_extents)
            .field("in_flight", &self.in_flight.load(Ordering::Relaxed))
            .field("has_ack_queue", &self.ack_queue.get().is_some())
            .finish()
    }
}
