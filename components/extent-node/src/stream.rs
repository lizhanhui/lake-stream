use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::errors::{InternalSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentState, Offset, StorageClass, StreamId, StreamRecord, TimestampType,
};
use crossbeam_channel::{Receiver, Sender, unbounded};
use log::error;
use parking_lot::RwLock;
use rpc::frame::Frame;

use crate::ack_queue::AckQueue;
use crate::downstream::{DownstreamSendError, DownstreamSender};
use crate::extent::{AppendResult, ArenaBudget, ArenaReservation, Extent};
use crate::store::AppendJob;

/// Per-stream resource breakdown returned by [`Stream::resource_stats`].
#[derive(Debug, Clone, Copy, Default)]
pub struct StreamResourceStats {
    pub active_extents: u64,
    pub sealed_extents: u64,
    pub flushed_extents: u64,
    pub unflushed_sealed_extents: u64,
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
fn drop_extents_off_hot_path(extents: Vec<Extent>) {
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

/// Mutable state protected by `RwLock`. Grouped here so that a single
/// lock acquisition covers all fields that need coordinated mutation.
struct StreamInner {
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

    /// Pool of recycled extents ready for reuse. Avoids ~5ms allocation
    /// on extent-full transitions. Only populated when `enable_extent_pool` is true.
    extent_pool: VecDeque<Extent>,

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
}

impl StreamInner {
    /// Find an extent by its ID.
    fn find_extent(&self, extent_id: ExtentId) -> Option<&Extent> {
        self.extents.iter().find(|e| e.id == extent_id)
    }

    /// Seal the last extent if it matches `extent_id` and is active.
    /// Returns `(start_offset, end_offset)` or `None`.
    fn seal_extent(
        &self,
        extent_id: ExtentId,
        committed_offset: Option<u64>,
    ) -> Option<(u64, u64)> {
        let last = self.extents.last()?;
        if last.id != extent_id {
            return None;
        }
        if last.state() == ExtentState::Sealed {
            return None;
        }
        let start_offset = last.start_offset.0;
        let end_offset = last.seal(committed_offset);
        Some((start_offset, end_offset))
    }

    /// Try to create the next extent (write lock must be held by caller).
    ///
    /// Uses `next_extent_capacity` for the new extent (adaptive sizing).
    /// Extent ID is incremented locally — no SM round-trip needed.
    ///
    /// **S3 backpressure**: Before allocating, checks if the stream is at or
    /// over its extent limit with the oldest extent not yet flushed to S3.
    /// In that case, eviction is blocked and creating another extent would
    /// grow memory without bound. Returns `None` — the caller propagates
    /// this as an error so the client seals via SM and gets a new replica
    /// set on different nodes.
    ///
    /// **Memory streams**: Allocation always proceeds; eviction runs after
    /// allocation and cleans up oldest extents unconditionally.
    ///
    /// Returns `Some((new_extent_id, start_offset))` on success, `None` on
    /// backpressure.
    /// Returns true if S3 flush backlog currently blocks allocating another extent.
    fn is_s3_backpressured(&self) -> bool {
        self.max_extents > 0
            && self.extents.len() >= self.max_extents
            && self.storage_class == StorageClass::S3
            && self.extents.first().is_some_and(|e| !e.is_flushed())
    }

    /// Predicted capacity of the next extent if the active extent fills up.
    fn predicted_growth_capacity(&self) -> u32 {
        if self.max_extent_capacity > 0 && self.growth_factor > 1 {
            self.next_extent_capacity
                .saturating_mul(self.growth_factor as u32)
                .min(self.max_extent_capacity)
        } else {
            self.next_extent_capacity
        }
    }

    /// Whether this stream should currently use `extent_pool` recycling and
    /// background standby pre-allocation.
    ///
    /// - Always `true` when explicitly requested via `ExtentPolicy::enable_extent_pool`.
    /// - Otherwise heuristic: off while starting small or ramping up
    ///   (`next_extent_capacity < max_extent_capacity`, avoiding standby memory
    ///   overhead on warm/low-rate streams), and automatically engaged once the
    ///   stream scales up to `max_extent_capacity` (and automatically disengaged
    ///   if `IdleShrink` shrinks it back below `max_extent_capacity`).
    fn extent_pool_active(&self) -> bool {
        self.enable_extent_pool
            || (self.max_extent_capacity > self.min_extent_capacity
                && self.next_extent_capacity >= self.max_extent_capacity)
    }

    /// Whether the stream should asynchronously pre-warm one standby arena of
    /// `target_capacity` in `extent_pool`.
    fn needs_standby_prealloc(&self, target_capacity: u32) -> bool {
        self.extent_pool_active()
            && self.max_extents > 0
            && target_capacity > 0
            && !self
                .extent_pool
                .iter()
                .any(|e| e.capacity() == target_capacity)
    }

    /// Recycle a matching-capacity extent from `extent_pool` in O(1), or
    /// reserve capacity from `budget` and allocate a fresh extent.
    ///
    /// Returns `None` if `budget` cannot accommodate `target_capacity` (after
    /// dropping any stale pool entries and `evicted_candidates`).
    #[allow(clippy::too_many_arguments)]
    fn take_or_alloc_extent(
        &mut self,
        id: ExtentId,
        start_offset: Offset,
        target_capacity: u32,
        epoch: Epoch,
        budget: &Arc<ArenaBudget>,
        evicted_candidates: &mut Vec<Extent>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(Extent, Vec<Extent>)> {
        if let Some(pos) = self
            .extent_pool
            .iter()
            .position(|e| e.capacity() == target_capacity)
        {
            // Release any pre-acquired reservation since we're recycling an
            // already-budgeted arena from the pool.
            drop(pre_reservation);
            let mut recycled = self.extent_pool.remove(pos).unwrap();
            recycled.reset(id, start_offset, epoch);
            return Some((recycled, Vec::new()));
        }

        // Drop stale pool entries whose capacity no longer matches the active
        // target or predicted next growth size so memory isn't retained across
        // ramp-up transitions.
        let predicted = self.predicted_growth_capacity();
        let mut stale = Vec::new();
        let mut idx = 0;
        while idx < self.extent_pool.len() {
            let cap = self.extent_pool[idx].capacity();
            if cap != target_capacity && cap != predicted {
                stale.push(self.extent_pool.remove(idx).unwrap());
            } else {
                idx += 1;
            }
        }

        let reservation =
            match pre_reservation.or_else(|| budget.try_reserve(target_capacity as u64)) {
                Some(r) => r,
                None => {
                    // Synchronously release any just-evicted / stale reservations
                    // so freed budget is immediately available for this allocation.
                    stale.clear();
                    evicted_candidates.clear();
                    // Also release any remaining pooled arenas on this stream if tight.
                    self.extent_pool.clear();
                    budget.try_reserve(target_capacity as u64)?
                }
            };

        Some((
            Extent::with_capacity_and_budget(
                id,
                start_offset,
                target_capacity,
                epoch,
                Some(reservation),
            ),
            stale,
        ))
    }

    /// Evict oldest eligible extents BEFORE pushing a new extent so that a
    /// freshly-flushed matching extent can be recycled immediately on this
    /// rollover rather than allocating a new arena.
    fn pre_evict_before_push(&mut self, stream_id: StreamId) -> Vec<Extent> {
        if self.max_extents == 0 {
            return Vec::new();
        }
        self.evict_oldest_extents_to(stream_id, self.max_extents.saturating_sub(1))
    }

    fn max_end_offset(&self) -> Offset {
        if let Some(last) = self.extents.last() {
            last.next_offset()
        } else {
            Offset(self.latest_evicted_end_offset)
        }
    }

    fn try_create_next_extent(
        &mut self,
        stream_id: StreamId,
        epoch: Epoch,
        budget: &Arc<ArenaBudget>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(ExtentId, Offset, Vec<Extent>)> {
        // S3 backpressure: refuse to allocate if eviction is blocked.
        if self.is_s3_backpressured() {
            return None;
        }

        let end_offset = self.max_end_offset();
        let new_id = self.next_extent_id;
        let target_capacity = self.next_extent_capacity;

        // Evict oldest flushed extent into `extent_pool` first so it can be
        // recycled immediately on this rollover.
        let mut to_drop = self.pre_evict_before_push(stream_id);
        let Some((extent, stale)) = self.take_or_alloc_extent(
            new_id,
            end_offset,
            target_capacity,
            epoch,
            budget,
            &mut to_drop,
            pre_reservation,
        ) else {
            drop_extents_off_hot_path(to_drop);
            return None;
        };
        self.next_extent_id = ExtentId(new_id.0 + 1);
        to_drop.extend(stale);
        self.extents.push(extent);

        self.active_extent_created_at = Some(Instant::now());
        to_drop.extend(self.evict_oldest_extents(stream_id));
        Some((new_id, end_offset, to_drop))
    }

    /// Recycle oldest extents into the pool when count exceeds `max_extents`.
    /// Returns any non-recycled evicted extents so the caller can drop them
    /// AFTER releasing the write lock and off the hot append thread.
    fn evict_oldest_extents(&mut self, stream_id: StreamId) -> Vec<Extent> {
        self.evict_oldest_extents_to(stream_id, self.max_extents)
    }

    /// Recycle oldest extents into the pool while `extents.len() > max_after`
    /// (preserving at least one extent).
    fn evict_oldest_extents_to(&mut self, stream_id: StreamId, max_after: usize) -> Vec<Extent> {
        let mut to_drop = Vec::new();
        if self.max_extents == 0 {
            if self.extents.len() > 4 {
                log::warn!(
                    "stream {} has {} extents but max_extents=0 (no eviction); \
                     memory will grow unbounded",
                    stream_id,
                    self.extents.len(),
                );
            }
            return to_drop;
        }
        let is_s3 = self.storage_class == StorageClass::S3;
        while self.extents.len() > max_after && self.extents.len() > 1 {
            // For S3 streams, only evict extents that have been flushed to S3.
            // The oldest extent is at index 0; if it's not eligible, stop —
            // we can't skip it and evict a newer one (ordering matters).
            if is_s3 && !self.extents[0].is_flushed() {
                break;
            }
            let evicted = self.extents.remove(0);
            if is_s3 && evicted.is_flushed() {
                let start_offset = evicted.start_offset.0;
                let end_offset = evicted.readable_end_offset().0;
                let (first_timestamp_ms, max_timestamp_ms) =
                    evicted.timestamp_bounds().unwrap_or((0, 0));
                self.insert_evicted_meta(
                    EvictedExtentMeta {
                        extent_id: evicted.id,
                        start_offset,
                        end_offset,
                        first_timestamp_ms,
                        max_timestamp_ms,
                    },
                    evicted.epoch,
                );
            }
            // Only pool extents that already match the target capacity.
            // Mismatched extents (from growth transitions) are dropped off the
            // hot path to avoid blocking resize or TLB shootdowns while holding
            // the write lock.
            if self.extent_pool_active()
                && evicted.can_recycle()
                && self.extent_pool.len() < 2
                && evicted.capacity() == self.next_extent_capacity
            {
                self.extent_pool.push_back(evicted);
            } else {
                to_drop.push(evicted);
            }
        }
        to_drop
    }

    fn insert_evicted_meta(&mut self, meta: EvictedExtentMeta, epoch: Epoch) {
        self.latest_evicted_end_offset = self.latest_evicted_end_offset.max(meta.end_offset);
        self.has_evicted_history = true;
        self.evicted_max_timestamp_ms = self.evicted_max_timestamp_ms.max(meta.max_timestamp_ms);
        if let Some((_, existing)) = self
            .latest_evicted_by_epoch
            .iter_mut()
            .find(|(ep, _)| *ep == epoch)
        {
            if meta.extent_id.0 >= existing.extent_id.0 {
                *existing = meta;
            }
        } else {
            self.latest_evicted_by_epoch.push_back((epoch, meta));
            while self.latest_evicted_by_epoch.len() > MAX_TRACKED_EVICTED_EPOCHS {
                self.latest_evicted_by_epoch.pop_front();
            }
        }

        if self.evicted_extents.insert(meta.extent_id, meta).is_none() {
            self.evicted_extents_order.push_back(meta.extent_id);
            while self.evicted_extents.len() > MAX_EVICTED_EXTENT_META {
                if let Some(oldest) = self.evicted_extents_order.pop_front() {
                    self.evicted_extents.remove(&oldest);
                } else {
                    break;
                }
            }
        }
    }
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
    /// hot-path reads; updated via `register_extent` / `set_epoch`.
    epoch: AtomicU32,

    /// Leader election counter for pipelined group commit (stream-level).
    /// 0 = idle. The leader owns the entire stream, handling extent transitions inline.
    in_flight: AtomicU64,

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

    /// Shared node-level atomic arena capacity budget.
    arena_budget: Arc<ArenaBudget>,

    /// Per-stream idempotent producer sequence/epoch state table (5-batch dedup ring).
    /// Lives outside `inner`'s RwLock so Primary appends never contend with concurrent reads.
    producer_state: parking_lot::Mutex<crate::producer_state::ProducerStateTable>,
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
        let (job_tx, job_rx) = unbounded();
        Self {
            id,
            epoch: AtomicU32::new(0),
            in_flight: AtomicU64::new(0),
            job_tx,
            job_rx,
            ack_queue: OnceLock::new(),
            flush_in_progress: papaya::HashMap::new(),
            partial_flushed_end: papaya::HashMap::new(),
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
                extent_pool: VecDeque::new(),
                enable_extent_pool: false,
                storage_class: StorageClass::S3,
                deferred_successor: None,
            })),
            prealloc_in_flight: Arc::new(AtomicBool::new(false)),
            sealed_epoch: AtomicU64::new(u64::MAX),
            last_timestamp_ms: AtomicU64::new(0),
            timestamp_type: AtomicU8::new(TimestampType::LogAppendTime.as_u8()),
            arena_budget,
            producer_state: parking_lot::Mutex::new(
                crate::producer_state::ProducerStateTable::new(),
            ),
        }
    }

    /// Fence `epoch` (and any lower epoch) against further appends or autonomous
    /// rollovers once SM initiates a seal for `epoch`.
    pub fn mark_epoch_sealed(&self, epoch: Epoch) {
        let target = epoch.0 as u64;
        let mut cur = self.sealed_epoch.load(Ordering::Acquire);
        loop {
            if cur != u64::MAX && cur >= target {
                return;
            }
            match self.sealed_epoch.compare_exchange_weak(
                cur,
                target,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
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

            let spare = Extent::with_capacity_and_budget(
                ExtentId(0),
                Offset(0),
                target_capacity,
                Epoch(0),
                Some(reservation),
            );
            if let Some(inner_arc) = weak_inner.upgrade() {
                let mut inner = inner_arc.write();
                if inner.extent_pool_active()
                    && inner.max_extents > 0
                    && inner.extent_pool.len() < 2
                    && !inner
                        .extent_pool
                        .iter()
                        .any(|e| e.capacity() == target_capacity)
                    && (inner.next_extent_capacity == target_capacity
                        || inner.predicted_growth_capacity() == target_capacity)
                {
                    inner.extent_pool.push_back(spare);
                }
                // Otherwise `spare` drops right here on the blocking thread.
            }
        });
    }

    // ── Lock-free accessors (no lock needed) ───────────────────────────

    /// Current epoch of this stream (lock-free atomic load).
    pub fn epoch(&self) -> Epoch {
        Epoch(self.epoch.load(Ordering::Acquire))
    }

    /// Update the epoch (e.g., when RegisterExtent arrives for an already lazily-created extent).
    pub fn set_epoch(&self, epoch: Epoch) {
        self.epoch.store(epoch.0, Ordering::Release);
    }

    /// Allocate the next monotonic server `LogAppendTime` (Unix epoch ms).
    /// Uses atomic `fetch_max` so concurrent `raise_timestamp_floor` calls can
    /// never be overwritten by a stale load-store pair.
    #[inline]
    pub fn next_timestamp_ms(&self) -> u64 {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let prev = self.last_timestamp_ms.fetch_max(now_ms, Ordering::AcqRel);
        now_ms.max(prev)
    }

    /// Monotonically raise the stream's `last_timestamp_ms` floor (safe from any thread).
    #[inline]
    pub fn raise_timestamp_floor(&self, floor_ms: u64) {
        self.last_timestamp_ms.fetch_max(floor_ms, Ordering::AcqRel);
    }

    /// Current monotonic timestamp watermark on this stream.
    #[inline]
    pub fn last_timestamp_ms(&self) -> u64 {
        self.last_timestamp_ms.load(Ordering::Acquire)
    }

    /// Return the per-stream timestamp assignment policy (`LogAppendTime` or `CreateTime`).
    #[inline]
    pub fn timestamp_type(&self) -> TimestampType {
        TimestampType::from_u8(self.timestamp_type.load(Ordering::Acquire))
            .unwrap_or(TimestampType::LogAppendTime)
    }

    /// Set the per-stream timestamp assignment policy (`LogAppendTime` or `CreateTime`).
    #[inline]
    pub fn set_timestamp_type(&self, timestamp_type: TimestampType) {
        self.timestamp_type
            .store(timestamp_type.as_u8(), Ordering::Release);
    }

    /// Apply SM-authoritative epoch metadata (`timestamp_floor_ms`, `trim_offset`)
    /// propagated via `RegisterExtent`.
    pub fn apply_epoch_metadata(&self, timestamp_floor_ms: u64, trim_offset: u64) {
        self.raise_timestamp_floor(timestamp_floor_ms);
        let mut inner = self.inner.write();
        inner.evicted_max_timestamp_ms = inner.evicted_max_timestamp_ms.max(timestamp_floor_ms);
        inner.trim_offset = inner.trim_offset.max(trim_offset);
    }

    /// Return the current SM-propagated `trim_offset` floor for this stream.
    #[inline]
    pub fn trim_offset(&self) -> u64 {
        self.inner.read().trim_offset
    }

    /// Check a single entry's idempotent producer sequence without mutating state.
    pub fn check_producer_sequence(
        &self,
        seq: common::types::EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> crate::producer_state::SequenceCheck {
        if !seq.is_enabled() {
            return crate::producer_state::SequenceCheck::NonIdempotent;
        }
        self.producer_state
            .lock()
            .check_entry(seq, offset_span, now_ms, expiration_ms)
    }

    /// Atomically pre-validate all entries in a multi-entry `AppendBatch` without mutating state.
    pub fn plan_producer_batch(
        &self,
        items: &[(u32, common::types::EntrySequence)],
        now_ms: u64,
        expiration_ms: u64,
    ) -> Result<crate::producer_state::BatchSequencePlan, (common::types::ErrorCode, String)> {
        if items.is_empty() || items.iter().all(|(_, s)| !s.is_enabled()) {
            return Ok(crate::producer_state::BatchSequencePlan::AllNew);
        }
        self.producer_state
            .lock()
            .plan_batch(items, now_ms, expiration_ms)
    }

    /// Record a committed (or replicated) single entry into this stream's `ProducerStateTable`.
    pub fn record_producer_committed(
        &self,
        seq: common::types::EntrySequence,
        base_offset: u64,
        offset_span: u32,
        timestamp_ms: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        if !seq.is_enabled() {
            return;
        }
        self.producer_state.lock().record_committed(
            seq,
            base_offset,
            offset_span,
            timestamp_ms,
            now_ms,
            expiration_ms,
        );
    }

    /// Record a committed (or replicated) batch of 16-byte-framed entries into `ProducerStateTable`.
    #[allow(clippy::too_many_arguments)]
    pub fn record_producer_batch_committed(
        &self,
        sequences: &[common::types::EntrySequence],
        base_offset: u64,
        raw_payload: &[u8],
        entry_count: u32,
        ts_type: TimestampType,
        log_append_ts: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        if sequences.is_empty()
            || sequences.len() != entry_count as usize
            || sequences.iter().all(|s| !s.is_enabled())
        {
            return;
        }
        let mut tbl = self.producer_state.lock();
        let mut pos = 0usize;
        let mut cur_offset = base_offset;
        for &seq in sequences {
            if pos + crate::extent::ENTRY_HEADER_SIZE > raw_payload.len() {
                break;
            }
            let (len, entry_ts, span) = crate::extent::decode_entry_header(&raw_payload[pos..]);
            pos += crate::extent::ENTRY_HEADER_SIZE;
            if pos + len > raw_payload.len() {
                break;
            }
            pos += len;
            let effective_ts = match ts_type {
                TimestampType::LogAppendTime => log_append_ts,
                TimestampType::CreateTime => entry_ts,
            };
            if seq.is_enabled() {
                tbl.record_committed(seq, cur_offset, span, effective_ts, now_ms, expiration_ms);
            }
            cur_offset = cur_offset.saturating_add(span as u64);
        }
    }

    /// Truncate uncommitted producer state entries above `committed_end_offset` (fallback seal).
    pub fn truncate_producer_state(&self, committed_end_offset: u64) {
        self.producer_state
            .lock()
            .truncate_from_offset(committed_end_offset);
    }

    /// Hydrate `ProducerStateTable` from a pre-validated snapshot (used on `RegisterExtent`).
    pub fn set_producer_state_table(&self, table: crate::producer_state::ProducerStateTable) {
        *self.producer_state.lock() = table;
    }

    /// Decode and hydrate `ProducerStateTable` from an SM-provided `RegisterExtent` snapshot blob,
    /// returning `Err` on corrupt magic/version/CRC (`IDP-003`).
    pub fn load_producer_state_snapshot(&self, blob: Option<&[u8]>) -> Result<(), String> {
        let Some(bytes) = blob.filter(|b| !b.is_empty()) else {
            return Ok(());
        };
        let table = crate::producer_state::ProducerStateTable::decode_snapshot(bytes)?;
        *self.producer_state.lock() = table;
        Ok(())
    }

    /// Encode a snapshot of this stream's `ProducerStateTable` (optionally clamped at `max_end_offset`).
    pub fn encode_producer_state_snapshot(
        &self,
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        self.producer_state
            .lock()
            .encode_snapshot(max_end_offset, now_ms, expiration_ms)
    }

    /// Return the stream-level in_flight counter (for pipelined group commit).
    pub(crate) fn in_flight(&self) -> &AtomicU64 {
        &self.in_flight
    }

    /// Return a reference to the job sender channel.
    pub(crate) fn job_tx(&self) -> &Sender<AppendJob> {
        &self.job_tx
    }

    /// Return a reference to the job receiver channel.
    pub(crate) fn job_rx(&self) -> &Receiver<AppendJob> {
        &self.job_rx
    }

    /// Get the AckQueue for this stream (Primary only). Returns `None` on Secondaries.
    pub(crate) fn ack_queue(&self) -> Option<&AckQueue> {
        self.ack_queue.get()
    }

    /// Initialize the AckQueue for this stream (Primary only, idempotent).
    /// Returns a reference to the (possibly pre-existing) AckQueue.
    pub(crate) fn init_ack_queue(
        &self,
        epoch: Epoch,
        required_acks: u32,
        timeout: Duration,
    ) -> &AckQueue {
        let queue = self
            .ack_queue
            .get_or_init(|| AckQueue::with_timeout(required_acks, timeout));
        queue.activate(epoch, required_acks);
        queue
    }

    pub(crate) fn deactivate_ack_queue(&self) {
        if let Some(queue) = self.ack_queue.get() {
            queue.deactivate();
        }
    }

    // ── Read-lock methods ──────────────────────────────────────────────

    /// Append a message to the specified extent. Returns the assigned
    /// offset and byte position within the extent arena.
    ///
    /// Only requires a read lock -- the Extent is internally synchronized (lock-free).
    /// The byte_pos is recorded in the extent's internal index automatically.
    ///
    /// Returns an error if the extent doesn't exist.
    pub fn append(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        let ts = self.next_timestamp_ms();
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        extent.append_entry(payload, 1, ts)
    }

    /// Append a message to the specified extent with an explicit `timestamp_ms` (tests).
    #[cfg(test)]
    pub fn append_with_timestamp(
        &self,
        extent_id: ExtentId,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        self.raise_timestamp_floor(timestamp_ms);
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        extent.append_entry(payload, 1, timestamp_ms)
    }

    /// Append to the active extent (single-writer, called by stream-level leader)
    /// with the resolved `timestamp_ms` (`LogAppendTime` or `CreateTime`) and `offset_span`.
    ///
    /// Returns `Ok((result, extent_id))` on success, or `Err(ExtentFull)` when the
    /// caller should seal + create + retry.
    pub fn try_append_active(
        &self,
        payload: Bytes,
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<(AppendResult, ExtentId), StorageError> {
        let inner = self.inner.read();
        let extent = inner.extents.last().ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: no active extent", self.id),
            }
            .build()
        })?;
        let result = extent.append_entry(payload, offset_span, timestamp_ms)?;
        Ok((result, extent.id))
    }

    /// Execute a closure against the current active extent under a single read lock.
    ///
    /// Used by `handle_append_batch_inner` to amortize `stream.inner.read()` from
    /// N lock acquisitions down to 1 across the entire batch.
    pub fn with_active_extent<F, R>(&self, f: F) -> Result<R, StorageError>
    where
        F: FnOnce(&Extent) -> R,
    {
        let inner = self.inner.read();
        let extent = inner.extents.last().ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: no active extent", self.id),
            }
            .build()
        })?;
        Ok(f(extent))
    }

    /// Replicate a batch of contiguous `Forward` entries targeting the same
    /// `(extent_id, epoch)` under a single `stream.inner.read()` and a single
    /// `extent.replication_lock`.
    pub fn replicate_batch(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<Option<ReplicateBatchResult>, StorageError> {
        let inner = self.inner.read();
        let Some(extent) = inner.find_extent(extent_id) else {
            return Ok(None);
        };
        if extent.epoch != expected_epoch {
            return Ok(None);
        }
        let (entry_count, offset_span, total_bytes, max_ts) = extent.replicate_batch(entries)?;
        self.raise_timestamp_floor(max_ts);
        let checksum_status = extent.try_verify_checksum();
        let last_offset = extent.last_offset();
        Ok(Some(ReplicateBatchResult {
            entry_count,
            offset_span,
            total_bytes,
            checksum_status,
            last_offset,
        }))
    }

    /// Replicate a contiguous `ForwardBatch` payload targeting `(extent_id, expected_epoch)`
    /// under a single `stream.inner.read()` and a single `extent.replication_lock`.
    #[allow(clippy::too_many_arguments)]
    pub fn replicate_raw_batch(
        &self,
        extent_id: ExtentId,
        expected_epoch: Epoch,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        expected_offset_span: u32,
        raw_entries: &[u8],
    ) -> Result<Option<ReplicateBatchResult>, StorageError> {
        let inner = self.inner.read();
        let Some(extent) = inner.find_extent(extent_id) else {
            return Ok(None);
        };
        if extent.epoch != expected_epoch {
            return Ok(None);
        }
        let (entry_count, offset_span, total_bytes, max_ts) = extent.replicate_raw_batch(
            start_offset,
            start_byte_pos,
            entry_count,
            expected_offset_span,
            raw_entries,
        )?;
        self.raise_timestamp_floor(max_ts);
        let checksum_status = extent.try_verify_checksum();
        let last_offset = extent.last_offset();
        Ok(Some(ReplicateBatchResult {
            entry_count,
            offset_span,
            total_bytes,
            checksum_status,
            last_offset,
        }))
    }

    /// Build the one-shot `ForwardInitExtent` frame for `extent_id` while already
    /// holding `self.inner.read()`. Never re-acquires `self.inner`.
    fn build_init_forward_locked(
        &self,
        inner: &StreamInner,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
    ) -> Option<Frame> {
        let ext = inner.find_extent(extent_id)?;
        if !ext.take_init_forward() {
            return None;
        }
        Some(Frame::new(
            rpc::frame::VariableHeader::ForwardInitExtent {
                stream_id: self.id,
                extent_id,
                epoch: epoch.unwrap_or(ext.epoch),
                start_offset: ext.start_offset,
                extent_capacity: ext.capacity(),
                cache_extents: inner.max_extents as u16,
                min_extent_capacity: inner.min_extent_capacity,
                max_extent_capacity: inner.max_extent_capacity,
                extent_growth_factor: inner.growth_factor,
                storage_class: inner.storage_class,
                timestamp_type: self.timestamp_type(),
                enable_extent_pool: inner.enable_extent_pool,
            },
            None,
        ))
    }

    /// Push `frame` to every secondary channel in `txs` (cloning for all but the last).
    fn send_frame_to_all(&self, txs: &[DownstreamSender], frame: Frame, label: &str) {
        let n = txs.len();
        if n == 0 {
            return;
        }
        for tx in &txs[..n - 1] {
            if let Err(DownstreamSendError::Full) = tx.try_send(frame.clone()) {
                log::error!(
                    "downstream channel full for stream={}, dropping {label} (secondary will quarantine until epoch seal)",
                    self.id,
                );
            }
        }
        if let Err(DownstreamSendError::Full) = txs[n - 1].try_send(frame) {
            log::error!(
                "downstream channel full for stream={}, dropping {label} (secondary will quarantine until epoch seal)",
                self.id,
            );
        }
    }

    /// Push a single replication event to all secondary channels under a single
    /// `stream.inner.read()` lock, prepending the one-shot `ForwardInitExtent`
    /// if needed. Returns immediately with no allocation when there are no secondaries.
    pub(crate) fn send_forward_with_init(
        &self,
        extent_id: ExtentId,
        epoch: Option<Epoch>,
        event: Frame,
    ) {
        let inner = self.inner.read();
        if inner.downstream_txs.is_empty() {
            return;
        }

        if let Some(init) = self.build_init_forward_locked(&inner, extent_id, epoch) {
            self.send_frame_to_all(&inner.downstream_txs, init, "ForwardInitExtent");
        }
        self.send_frame_to_all(&inner.downstream_txs, event, "forward frame");
    }

    /// Push a batch of `Forward` frames for a single `(extent_id, epoch)` to all
    /// secondary channels under a single `stream.inner.read()` lock, prepending
    /// the one-shot `ForwardInitExtent` if needed.
    pub(crate) fn send_forward_batch_with_init(
        &self,
        extent_id: ExtentId,
        epoch: Epoch,
        frames: impl IntoIterator<Item = Frame>,
    ) {
        let inner = self.inner.read();
        if inner.downstream_txs.is_empty() {
            return;
        }

        // Prepend ForwardInitExtent once if this extent hasn't been initialized yet.
        if let Some(init) = self.build_init_forward_locked(&inner, extent_id, Some(epoch)) {
            self.send_frame_to_all(&inner.downstream_txs, init, "ForwardInitExtent");
        }

        for frame in frames {
            self.send_frame_to_all(&inner.downstream_txs, frame, "forward frame");
        }
    }

    /// Replicate an entry at the exact position assigned by the primary.
    pub fn replicate(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            error!("Stream: {}, Extent: {} is not found", self.id, extent_id);
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        let res = extent.replicate_entry(offset, byte_pos, offset_span, timestamp_ms, payload)?;
        self.raise_timestamp_floor(timestamp_ms);
        Ok(res)
    }

    /// Zero-copy wire-formatted read slice for `handle_read`: returns
    /// `(base_offset, emitted_entry_count, payload_bytes, wire_bytes)` where `base_offset`
    /// is floor-aligned to the containing entry and `wire_bytes` is a direct zero-copy
    /// slice of the extent's `ArenaBuffer`
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`).
    pub fn read_wire_slice(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: usize,
    ) -> Result<(Offset, u32, u64, Bytes), StorageError> {
        if max_entries == 0 {
            return Ok((offset, 0, 0, Bytes::new()));
        }
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;

        if extent.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    self.id, extent_id
                ),
            }
            .build());
        }

        let end_offset = extent.next_offset().0;
        if let Some(sealed_end) = extent.sealed_limit_end_offset()
            && offset.0 >= extent.start_offset.0
            && offset.0 < sealed_end
            && offset.0 >= end_offset
        {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete at offset {} (local_end={}, sealed_end={})",
                    self.id, extent_id, offset.0, end_offset, sealed_end
                ),
            }
            .build());
        }
        let effective_end = if max_offset > 0 {
            end_offset.min(max_offset)
        } else {
            end_offset
        };
        if offset.0 < extent.start_offset.0 || offset.0 >= effective_end {
            return Ok((offset, 0, 0, Bytes::new()));
        }

        let (base_offset, byte_pos) = extent.lookup_entry_floor(offset).ok_or_else(|| {
            InternalSnafu {
                message: format!("index lookup failed for offset {}", offset.0),
            }
            .build()
        })?;
        let (emitted, payload_bytes, slice) =
            extent.read_wire_slice(byte_pos, base_offset, effective_end, max_entries, max_bytes);
        Ok((base_offset, emitted, payload_bytes, slice))
    }

    /// Read up to `max_entries` entries (floor-aligned to the entry containing `offset`)
    /// within the specified extent.
    pub fn read_records(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;

        if extent.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    self.id, extent_id
                ),
            }
            .build());
        }

        let end_offset = extent.next_offset().0;
        if let Some(sealed_end) = extent.sealed_limit_end_offset()
            && offset.0 >= extent.start_offset.0
            && offset.0 < sealed_end
            && offset.0 >= end_offset
        {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete at offset {} (local_end={}, sealed_end={})",
                    self.id, extent_id, offset.0, end_offset, sealed_end
                ),
            }
            .build());
        }
        if offset.0 < extent.start_offset.0 || offset.0 >= end_offset {
            return Ok(Vec::new());
        }

        let (base_offset, byte_pos) = extent.lookup_entry_floor(offset).ok_or_else(|| {
            InternalSnafu {
                message: format!("index lookup failed for offset {}", offset.0),
            }
            .build()
        })?;
        extent.read_records(byte_pos, base_offset, 0, max_entries)
    }

    /// Primary stream-level timestamp lookup fast path (used by MQTT `SUBSCRIBE`
    /// and hot/idle queries without hitting Stream Manager or S3).
    ///
    /// Bounds visibility to `[max(trim_offset, req_min_offset), quorum_end)` (`CARBON-001`)
    /// and returns `NeedSmFallback` only when `StorageClass::S3` has **untrimmed**
    /// evicted or prior-epoch history (`latest_evicted_end_offset > effective_trim`)
    /// with `target_ts <= evicted_max_timestamp_ms`.
    pub fn lookup_timestamp_primary(
        &self,
        epoch: Epoch,
        standalone: bool,
        req_min_offset: u64,
        target_ts: u64,
    ) -> PrimaryTimestampLookup {
        let inner = self.inner.read();
        let local_max = inner.max_end_offset().0;
        let epoch_start = inner
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(inner.latest_evicted_end_offset);

        let quorum_end = if standalone {
            local_max
        } else {
            self.ack_queue
                .get()
                .and_then(|aq| aq.committed_end_offset(epoch))
                .map(|q| q.min(local_max))
                .unwrap_or_else(|| epoch_start.min(local_max))
        };

        let effective_trim = inner.trim_offset.max(req_min_offset);

        if inner.storage_class == StorageClass::S3
            && inner.has_evicted_history
            && inner.latest_evicted_end_offset > effective_trim
            && target_ts <= inner.evicted_max_timestamp_ms
        {
            return PrimaryTimestampLookup::NeedSmFallback;
        }

        for ext in &inner.extents {
            if ext.is_corrupt() {
                continue;
            }
            if ext.start_offset.0 >= quorum_end {
                break;
            }
            if ext.readable_end_offset().0 <= effective_trim {
                continue;
            }
            if let Some((offset, matched_ts)) =
                ext.lookup_timestamp_in_range(effective_trim, quorum_end, target_ts)
            {
                return PrimaryTimestampLookup::Resolved {
                    offset,
                    matched_timestamp_ms: Some(matched_ts),
                };
            }
        }

        PrimaryTimestampLookup::Resolved {
            offset: Offset(quorum_end.max(effective_trim)),
            matched_timestamp_ms: None,
        }
    }

    /// Extent-scoped in-memory timestamp lookup bounded by `[min_offset, max_offset)`.
    /// Returns `Err` if the extent is absent from RAM, corrupt, or incomplete so the
    /// caller can fall back to stateless S3 cold lookup or peer failover.
    pub fn lookup_timestamp_extent(
        &self,
        extent_id: ExtentId,
        min_offset: u64,
        max_offset: u64,
        target_ts: u64,
    ) -> Result<Option<(Offset, u64)>, StorageError> {
        let inner = self.inner.read();
        let extent = inner.find_extent(extent_id).ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {}: extent {} not found", self.id, extent_id),
            }
            .build()
        })?;
        if extent.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    self.id, extent_id
                ),
            }
            .build());
        }
        let local_end = extent.readable_end_offset().0;
        let expected_end = if max_offset > 0 {
            max_offset
        } else {
            extent.sealed_limit_end_offset().unwrap_or(local_end)
        };
        if extent.is_sealed() && local_end < expected_end {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete (local_end={}, expected_end={})",
                    self.id, extent_id, local_end, expected_end
                ),
            }
            .build());
        }
        let upper = if max_offset > 0 { max_offset } else { u64::MAX };
        Ok(extent.lookup_timestamp_in_range(min_offset, upper, target_ts))
    }

    /// Read `count` messages starting from the given logical `offset` within
    /// the specified extent.
    ///
    /// The server resolves `offset -> byte_pos` internally via the extent's internal index,
    /// so callers only need to provide the logical offset. This keeps byte_pos
    /// as an internal implementation detail invisible to clients.
    pub fn read(
        &self,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
    ) -> Result<Vec<Bytes>, StorageError> {
        Ok(self
            .read_records(extent_id, offset, max_entries)?
            .into_iter()
            .map(|r| r.payload)
            .collect())
    }

    /// Whether this stream can accept appends (its last extent is active/unsealed).
    pub fn is_mutable(&self) -> bool {
        let inner = self.inner.read();
        inner
            .extents
            .last()
            .map(|e| e.state() == ExtentState::Active)
            .unwrap_or(false)
    }

    /// The extent ID of the active (last) extent, or None if no extents.
    pub fn active_extent_id(&self) -> Option<ExtentId> {
        let inner = self.inner.read();
        inner.extents.last().map(|e| e.id)
    }

    /// The extent ID of the last mutable extent at the given epoch.
    /// Returns None if no unsealed extent exists at that epoch.
    pub fn active_extent_at_epoch(&self, epoch: Epoch) -> Option<ExtentId> {
        let inner = self.inner.read();
        inner
            .extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.state() == ExtentState::Active)
            .map(|e| e.id)
    }

    /// Whether the active (last) extent belongs to `epoch`, is unsealed, and
    /// holds at least one committed record (`readable_offset_span() > 0`).
    pub fn has_non_empty_active_extent_at_epoch(&self, epoch: Epoch) -> bool {
        let inner = self.inner.read();
        inner.extents.last().is_some_and(|e| {
            e.epoch == epoch && e.state() == ExtentState::Active && e.readable_offset_span() > 0
        })
    }

    /// The last sealed extent at the given epoch.
    /// Returns `(extent_id, start_offset, end_offset, first_timestamp_ms, max_timestamp_ms)`
    /// or None if no sealed extent exists at that epoch.
    pub fn last_sealed_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        let inner = self.inner.read();
        inner
            .extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.is_sealed())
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

    /// The highest flushed+evicted extent recorded for `epoch`, if any (`CARBON-003`).
    pub fn last_evicted_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        let inner = self.inner.read();
        inner
            .latest_evicted_by_epoch
            .iter()
            .rev()
            .find(|(ep, _)| *ep == epoch)
            .map(|(_, ev)| {
                (
                    ev.extent_id,
                    ev.start_offset,
                    ev.end_offset,
                    ev.first_timestamp_ms,
                    ev.max_timestamp_ms,
                )
            })
    }

    /// The maximum offset (exclusive): the next offset that would be assigned.
    /// Preserves the stream's last evicted offset when all flushed extents have
    /// been reclaimed by `flushed_cache_ttl_secs` (`CARBON-003`).
    pub fn max_offset(&self) -> Offset {
        self.inner.read().max_end_offset()
    }

    /// Quorum-committed exclusive tail offset (High Watermark) for `epoch` on a Primary.
    ///
    /// For standalone (`RF = 1`) streams, equals `max_offset()`. For `RF >= 2`, bounds the
    /// local frontier by `AckQueue::committed_end_offset(epoch)` (falling back to the epoch's
    /// authoritative `start_offset` before any append in `epoch` reaches quorum), ensuring
    /// readers and `QueryOffset` never expose un-quorumed local appends (`CARBON-001`).
    pub fn quorum_committed_offset(&self, epoch: Epoch, standalone: bool) -> Offset {
        let inner = self.inner.read();
        let local_max = inner.max_end_offset().0;
        if standalone {
            return Offset(local_max);
        }
        let epoch_start = inner
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(inner.latest_evicted_end_offset);

        let quorum_end = self
            .ack_queue
            .get()
            .and_then(|aq| aq.committed_end_offset(epoch))
            .map(|q| q.min(local_max))
            .unwrap_or_else(|| epoch_start.min(local_max));
        Offset(quorum_end)
    }

    /// Closure-based access to an extent by ID. Returns `None` if the extent
    /// does not exist; otherwise applies `f` to the extent and returns `Some(R)`.
    ///
    /// Use this instead of the old `find_extent(&self) -> Option<&Extent>` pattern,
    /// which cannot return a reference from behind the RwLock guard.
    pub fn with_extent<F, R>(&self, extent_id: ExtentId, f: F) -> Option<R>
    where
        F: FnOnce(&Extent) -> R,
    {
        let inner = self.inner.read();
        inner.find_extent(extent_id).map(f)
    }

    /// Report extents for this stream that belong to the specified epoch.
    ///
    /// During recovery, SM only cares about extents created in the specified epoch
    /// (extents from prior epochs are already reconciled in MySQL metadata).
    /// Only extents that have passed the write-quorum gate (`is_quorum_sealed()`)
    /// are reported as `Sealed`; unsealed or unquorumed extents are reported as
    /// `Active` with `end_offset = start_offset` so non-quorum offsets never
    /// leak into MySQL metadata (`CARBON-001`).
    pub fn report_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, Offset, u64, ExtentState, u64, u64)> {
        let inner = self.inner.read();
        inner
            .extents
            .iter()
            .filter(|e| e.epoch == epoch)
            .map(|e| {
                if e.is_sealed() && e.is_quorum_sealed() {
                    let end_offset = e.start_offset.0 + e.readable_offset_span();
                    let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                    (
                        e.id,
                        e.start_offset,
                        end_offset,
                        ExtentState::Sealed,
                        min_ts,
                        max_ts,
                    )
                } else {
                    (
                        e.id,
                        e.start_offset,
                        e.start_offset.0,
                        ExtentState::Active,
                        0,
                        0,
                    )
                }
            })
            .collect()
    }

    /// Return `(extent_id, quorum_committed_end_offset)` for this stream's
    /// active extent at `epoch` when at least one quorum-committed record exists
    /// beyond `start_offset`.
    ///
    /// For `RF >= 2` (`!standalone`), bounds the reported progress by `AckQueue`'s
    /// write-quorum frontier so unacknowledged local appends never advance
    /// `extent.end_offset` in MySQL (`CARBON-001`).
    pub fn active_extent_quorum_progress(
        &self,
        epoch: Epoch,
        standalone: bool,
    ) -> Option<(ExtentId, u64)> {
        let (extent_id, start_offset, local_end) = {
            let inner = self.inner.read();
            let ext = inner.extents.last()?;
            if ext.epoch != epoch || ext.state() != ExtentState::Active {
                return None;
            }
            (ext.id, ext.start_offset.0, ext.next_offset().0)
        };
        let committed_end = if standalone {
            local_end
        } else {
            self.ack_queue
                .get()?
                .committed_end_offset(epoch)?
                .min(local_end)
        };
        (committed_end > start_offset).then_some((extent_id, committed_end))
    }

    /// Remove and drop off-lock any non-flushed extents belonging to `epoch`
    /// with `id > max_sealed_extent_id` after SM's Phase 2 `SealExtentNodeCommit`
    /// finalizes `epoch` at `max_sealed_extent_id` (`CARBON-001`).
    pub fn prune_superseded_extents_in_epoch(&self, epoch: Epoch, max_sealed_extent_id: ExtentId) {
        let removed: Vec<Extent> = {
            let mut inner = self.inner.write();
            let mut dropped = Vec::new();
            let mut i = 0;
            while i < inner.extents.len() {
                if inner.extents[i].epoch == epoch
                    && inner.extents[i].id.0 > max_sealed_extent_id.0
                    && !inner.extents[i].is_flushed()
                {
                    let ext = inner.extents.remove(i);
                    self.flush_in_progress.pin().remove(&ext.id);
                    self.partial_flushed_end.pin().remove(&ext.id);
                    dropped.push(ext);
                } else {
                    i += 1;
                }
            }
            dropped
        };
        drop_extents_off_hot_path(removed);
    }

    /// The end_offset of the specified sealed extent.
    /// Used by handle_seal to return committed offset idempotently when the
    /// extent was already sealed (e.g., primary already sealed via extent-full path).
    /// Returns 0 if the extent is not found or not sealed.
    pub fn sealed_end_offset(&self, extent_id: ExtentId) -> u64 {
        let inner = self.inner.read();
        if let Some(extent) = inner.find_extent(extent_id)
            && extent.is_sealed()
        {
            return extent.committed_offset();
        }
        0
    }

    /// Whether this stream has secondary senders (i.e., is Primary with RF >= 2).
    pub(crate) fn has_secondaries(&self) -> bool {
        let inner = self.inner.read();
        !inner.downstream_txs.is_empty()
    }

    /// Push a frame to all secondary channels. Fire-and-forget.
    ///
    /// Called inline from the leader's append path while `in_flight > 0`,
    /// guaranteeing FIFO ordering — no frame from a subsequent leader can
    /// appear in the channel before frames from the current leader.
    pub(crate) fn send_forward(&self, frame: Frame) {
        let inner = self.inner.read();
        self.send_frame_to_all(&inner.downstream_txs, frame, "forward frame");
    }

    /// Whether this stream's active extent should be idle-shrunk.
    ///
    /// Returns `true` if:
    /// - The active extent has been alive longer than `threshold`
    /// - The active extent is less than 50% full
    /// - NOT already at min capacity with zero bytes written (nothing to reclaim)
    pub fn should_idle_shrink(&self, threshold: std::time::Duration) -> bool {
        let inner = self.inner.read();
        let extent = match inner.extents.last() {
            Some(e) if e.state() == ExtentState::Active => e,
            _ => return false,
        };

        // Already at min and empty — nothing to reclaim.
        if inner.next_extent_capacity <= inner.min_extent_capacity && extent.bytes_written() == 0 {
            return false;
        }

        // min_extent_capacity == 0 means adaptive sizing not configured (legacy).
        if inner.min_extent_capacity == 0 {
            return false;
        }

        let created_at = match inner.active_extent_created_at {
            Some(t) => t,
            None => return false,
        };

        if created_at.elapsed() < threshold {
            return false;
        }

        extent.bytes_written() < (extent.capacity() as u64) / 2
    }

    /// Whether this stream's active extent should be sealed for a time-based S3 flush.
    ///
    /// Returns `true` when the stream uses `StorageClass::S3`, has a non-empty
    /// active extent, and the extent's age has reached `threshold` (bounds RPO
    /// per `docs/design.md`).
    pub fn should_time_based_flush(&self, threshold: Duration) -> bool {
        if threshold.is_zero() {
            return false;
        }
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return false;
        }
        let extent = match inner.extents.last() {
            Some(e) if e.state() == ExtentState::Active => e,
            _ => return false,
        };
        if extent.bytes_written() == 0 {
            return false;
        }
        inner
            .active_extent_created_at
            .is_some_and(|t| t.elapsed() >= threshold)
    }

    /// Total arena bytes currently allocated by this stream (active/cached extents + pool).
    pub fn allocated_arena_bytes(&self) -> u64 {
        let inner = self.inner.read();
        let active_bytes: u64 = inner.extents.iter().map(|e| e.capacity() as u64).sum();
        let pool_bytes: u64 = inner.extent_pool.iter().map(|e| e.capacity() as u64).sum();
        active_bytes + pool_bytes
    }

    /// Detailed resource breakdown for this stream under a single `inner.read()`.
    pub fn resource_stats(&self) -> StreamResourceStats {
        let inner = self.inner.read();
        let mut stats = StreamResourceStats {
            pool_extents: inner.extent_pool.len() as u64,
            arena_pool_bytes: inner.extent_pool.iter().map(|e| e.capacity() as u64).sum(),
            backpressured: inner.deferred_successor.is_some() || inner.is_s3_backpressured(),
            ..Default::default()
        };
        let is_s3 = inner.storage_class == StorageClass::S3;
        for ext in &inner.extents {
            stats.arena_active_bytes = stats
                .arena_active_bytes
                .saturating_add(ext.capacity() as u64);
            stats.arena_written_bytes = stats
                .arena_written_bytes
                .saturating_add(ext.bytes_written());
            if ext.is_flushed() {
                stats.flushed_extents += 1;
            } else {
                match ext.state() {
                    ExtentState::Active => stats.active_extents += 1,
                    ExtentState::Sealed => {
                        stats.sealed_extents += 1;
                        if is_s3 {
                            stats.unflushed_sealed_extents += 1;
                        }
                    }
                    ExtentState::Flushed => stats.flushed_extents += 1,
                    ExtentState::Unspecified => {}
                }
            }
        }
        stats
    }

    /// The planned arena capacity for the next autonomously created extent.
    pub fn next_extent_capacity(&self) -> u32 {
        self.inner.read().next_extent_capacity
    }

    /// Return the maximum number of extents to retain (0 = no limit).
    pub fn max_extents(&self) -> usize {
        self.inner.read().max_extents
    }

    /// Return (min_extent_capacity, max_extent_capacity, growth_factor) for this stream.
    pub fn capacity_bounds(&self) -> (u32, u32, u8) {
        let inner = self.inner.read();
        (
            inner.min_extent_capacity,
            inner.max_extent_capacity,
            inner.growth_factor,
        )
    }

    /// Return metadata for a flushed S3 extent that has been evicted from memory.
    pub fn evicted_extent_meta(&self, extent_id: ExtentId) -> Option<EvictedExtentMeta> {
        self.inner.read().evicted_extents.get(&extent_id).copied()
    }

    /// Record metadata for an evicted S3 extent (used by recovery/tests).
    pub fn record_evicted_extent(&self, meta: EvictedExtentMeta) {
        let epoch = self.epoch();
        self.inner.write().insert_evicted_meta(meta, epoch);
    }

    /// Mark `extent_id` as flushed to S3 (optionally validating `expected_epoch`)
    /// and immediately evict any oldest flushed extents exceeding `max_extents`.
    ///
    /// Returns:
    /// - `Some(true)` if the extent was found, epoch matched (or wasn't checked), and marked flushed
    /// - `Some(false)` if the extent was found but its epoch did not match `expected_epoch`
    /// - `None` if `extent_id` does not exist on this stream
    pub fn mark_extent_flushed(
        &self,
        extent_id: ExtentId,
        expected_epoch: Option<Epoch>,
    ) -> Option<bool> {
        let (outcome, to_drop) = {
            let mut inner = self.inner.write();
            let ext = inner.extents.iter().find(|e| e.id == extent_id)?;
            if let Some(expected) = expected_epoch
                && ext.epoch != expected
            {
                return Some(false);
            }
            ext.mark_flushed();
            let to_drop = inner.evict_oldest_extents(self.id);
            (Some(true), to_drop)
        };
        drop_extents_off_hot_path(to_drop);
        outcome
    }

    /// Evict leading flushed S3 extents whose `flushed_at` age is at least `ttl`,
    /// reclaiming arena memory on idle streams even when `extents.len() <= max_extents`.
    ///
    /// Never evicts `Active` or unflushed `Sealed` extents, and drops evicted arenas
    /// directly off-lock (not re-pooling them) so memory is returned to the allocator.
    /// Returns the number of extents evicted.
    pub fn evict_expired_flushed_extents(&self, ttl: Duration) -> usize {
        if ttl.is_zero() {
            return 0;
        }
        let now = Instant::now();
        let (evicted_count, to_drop) = {
            let mut inner = self.inner.write();
            if inner.storage_class != StorageClass::S3 {
                return 0;
            }
            let mut dropped = Vec::new();
            while let Some(oldest) = inner.extents.first() {
                if !oldest.is_flushed() || oldest.state() == ExtentState::Active {
                    break;
                }
                let Some(flushed_at) = oldest.flushed_at() else {
                    break;
                };
                if now.saturating_duration_since(flushed_at) < ttl {
                    break;
                }
                let evicted = inner.extents.remove(0);
                let start_offset = evicted.start_offset.0;
                let end_offset = evicted.readable_end_offset().0;
                let (first_timestamp_ms, max_timestamp_ms) =
                    evicted.timestamp_bounds().unwrap_or((0, 0));
                inner.insert_evicted_meta(
                    EvictedExtentMeta {
                        extent_id: evicted.id,
                        start_offset,
                        end_offset,
                        first_timestamp_ms,
                        max_timestamp_ms,
                    },
                    evicted.epoch,
                );
                dropped.push(evicted);
            }
            let evicted_count = dropped.len();
            // If we reclaimed idle flushed extents, also release idle pooled arenas.
            if evicted_count > 0 {
                dropped.extend(inner.extent_pool.drain(..));
            }
            (evicted_count, dropped)
        };
        drop_extents_off_hot_path(to_drop);
        evicted_count
    }

    /// Return all sealed extents created in `epoch` on this stream that have
    /// reached write quorum, been acknowledged by SM, and have not yet been
    /// flushed to S3: `(extent_id, start_offset, end_offset)`.
    ///
    /// Scoped to `e.epoch == epoch` so a newly promoted Primary never flushes an
    /// older-epoch extent where this node may have been a lagging Secondary
    /// (older-epoch DR flushes are driven exclusively by SM's `FlushExtent` with
    /// SM's authoritative `end_offset`). Also skips corrupt extents and extents
    /// that have not yet passed both quorum-drain and SM-seal-ACK gates.
    pub fn unflushed_sealed_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
            .iter()
            .filter(|e| {
                e.epoch == epoch
                    && e.is_sealed()
                    && e.is_quorum_sealed()
                    && e.is_sm_seal_acked()
                    && !e.is_flushed()
                    && !e.is_corrupt()
            })
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                )
            })
            .collect()
    }

    /// Return all sealed extents created in `epoch` that have reached write
    /// quorum (`FLAG_QUORUM_SEALED`) but have not yet been acknowledged by SM
    /// (`!FLAG_SM_SEAL_ACKED`), together with their successor `(new_extent_id,
    /// new_extent_capacity)` if one was already opened in the same epoch.
    ///
    /// Used by `reconcile_unflushed_extents()` so an `ExtentUpdate::Sealed`
    /// dropped during a transient `update_tx` channel saturation is retried.
    pub fn unacked_quorum_sealed_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, u64, u64, ExtentId, u32, u64, u64)> {
        let inner = self.inner.read();
        let mut out = Vec::new();
        for (i, e) in inner.extents.iter().enumerate() {
            if e.epoch == epoch
                && e.is_sealed()
                && e.is_quorum_sealed()
                && !e.is_sm_seal_acked()
                && !e.is_flushed()
                && !e.is_corrupt()
            {
                let (new_id, new_cap) = inner
                    .extents
                    .get(i + 1)
                    .filter(|next| next.epoch == epoch && next.id.0 == e.id.0 + 1)
                    .map(|next| (next.id, next.capacity()))
                    .unwrap_or((ExtentId(0), 0));
                let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                out.push((
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    new_id,
                    new_cap,
                    min_ts,
                    max_ts,
                ));
            }
        }
        out
    }

    /// Return all sealed unflushed extents in `epoch` regardless of quorum/SM-ACK
    /// flags, used by `handle_seal_commit` where SM has already reconciled and
    /// durably recorded predecessor extents under its authoritative commit.
    pub fn sm_reconciled_unflushed_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
            .iter()
            .filter(|e| e.epoch == epoch && e.is_sealed() && !e.is_flushed() && !e.is_corrupt())
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                )
            })
            .collect()
    }

    /// Clear `FLAG_INIT_FORWARD` on `extent_id` (used when SM eagerly registers
    /// the initial epoch extent on all Secondaries).
    pub fn clear_extent_init_forward(&self, extent_id: ExtentId) {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.clear_init_forward();
        }
    }

    /// Mark `extent_id` as quorum-sealed (`FLAG_QUORUM_SEALED`).
    pub fn mark_extent_quorum_sealed(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.mark_quorum_sealed();
            true
        } else {
            false
        }
    }

    /// Mark `extent_id` as SM-seal-acknowledged (`FLAG_SM_SEAL_ACKED`).
    pub fn mark_extent_sm_seal_acked(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.mark_sm_seal_acked();
            true
        } else {
            false
        }
    }

    /// Mark `extent_id` as flush-authorized (`FLAG_FLUSH_AUTHORIZED`).
    pub fn mark_extent_flush_authorized(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.mark_flush_authorized();
            true
        } else {
            false
        }
    }

    /// Return all sealed S3 extents on this stream whose Primary S3 upload has
    /// been authoritatively authorized (`FLAG_FLUSH_AUTHORIZED`) and not yet
    /// completed (`!is_flushed()`), across both active and sealed epochs (`CARBON-005`).
    pub fn flush_authorized_extents(&self) -> Vec<(ExtentId, u64, u64, Epoch)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
            .iter()
            .filter(|e| {
                e.is_sealed()
                    && e.is_flush_authorized()
                    && !e.is_flushed()
                    && !e.is_corrupt()
                    && e.readable_offset_span() > 0
            })
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    e.epoch,
                )
            })
            .collect()
    }

    /// Return whether any extent in this stream is waiting for SM Phase 2
    /// `SealExtentNodeCommit` to authorize and enqueue its S3 flush.
    pub fn has_seal_flush_pending(&self) -> bool {
        let inner = self.inner.read();
        inner.extents.iter().any(|e| e.is_seal_flush_pending())
    }

    /// Promote any sealed S3 extents across **all** epochs still waiting on Phase 2
    /// `SealExtentNodeCommit` (`FLAG_SEAL_FLUSH_PENDING`) that belonged to a
    /// standalone (`RF = 1`) Primary — along with any unflushed sealed predecessors
    /// in those epochs — to `FLAG_FLUSH_AUTHORIZED` during graceful shutdown
    /// (R2-2 + R2-3).
    ///
    /// Does NOT falsely set `FLAG_SM_SEAL_ACKED` locally; the real SM ACK on
    /// `UpdateExtentSealed` sets `FLAG_SM_SEAL_ACKED`.
    pub fn promote_pending_seal_flushes_for_shutdown(
        &self,
        current_epoch_standalone: bool,
    ) -> Vec<(ExtentId, u64, u64, u64, u64, Epoch)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        let current_epoch = self.epoch();
        let mut pending_standalone_epochs: Vec<Epoch> = Vec::new();
        for ext in &inner.extents {
            if ext.is_seal_flush_pending()
                && (ext.is_standalone_primary()
                    || (current_epoch_standalone && ext.epoch == current_epoch))
                && !pending_standalone_epochs.contains(&ext.epoch)
            {
                pending_standalone_epochs.push(ext.epoch);
            }
        }
        if pending_standalone_epochs.is_empty() {
            return Vec::new();
        }
        let mut promoted = Vec::new();
        for ext in &inner.extents {
            if !pending_standalone_epochs.contains(&ext.epoch)
                || !ext.is_sealed()
                || ext.is_flushed()
                || ext.is_corrupt()
                || ext.readable_offset_span() == 0
            {
                continue;
            }
            let was_pending = ext.take_seal_flush_pending();
            if was_pending || !ext.is_flush_authorized() {
                ext.mark_quorum_sealed();
                ext.mark_flush_authorized();
                let start = ext.start_offset.0;
                let end = start + ext.readable_offset_span();
                let (min_ts, max_ts) = ext.timestamp_bounds().unwrap_or((0, 0));
                promoted.push((ext.id, start, end, min_ts, max_ts, ext.epoch));
            }
        }
        promoted
    }

    /// Return the storage class for this stream.
    pub fn storage_class(&self) -> StorageClass {
        self.inner.read().storage_class
    }

    /// Try to mark an extent as flush-in-progress. Returns `true` if inserted
    /// (caller should proceed with flush), `false` if already in progress (dedup).
    pub fn start_flush(&self, extent_id: ExtentId) -> bool {
        let guard = self.flush_in_progress.pin();
        if guard.contains_key(&extent_id) {
            false
        } else {
            guard.insert(extent_id, ());
            true
        }
    }

    /// Clear the flush-in-progress marker for an extent (flush completed or failed).
    pub fn finish_flush(&self, extent_id: ExtentId) {
        self.flush_in_progress.pin().remove(&extent_id);
    }

    /// Returns `true` if a partial DR S3 upload for `extent_id` at
    /// `actual_end_offset` has already succeeded on this node (`CARBON-016`).
    pub fn is_partial_flushed_at(&self, extent_id: ExtentId, actual_end_offset: u64) -> bool {
        self.partial_flushed_end
            .pin()
            .get(&extent_id)
            .is_some_and(|&prev_end| prev_end == actual_end_offset)
    }

    /// Record that a partial DR S3 upload for `extent_id` succeeded up to
    /// `actual_end_offset` (`CARBON-016`).
    pub fn mark_partial_flushed(&self, extent_id: ExtentId, actual_end_offset: u64) {
        self.partial_flushed_end
            .pin()
            .insert(extent_id, actual_end_offset);
    }

    /// Clear any recorded partial DR S3 upload marker for `extent_id`.
    pub fn clear_partial_flushed(&self, extent_id: ExtentId) {
        self.partial_flushed_end.pin().remove(&extent_id);
    }

    // ── Write-lock methods ─────────────────────────────────────────────

    /// Set the maximum number of extents to retain per stream.
    /// 0 means no limit (default).
    pub fn set_max_extents(&self, max: usize) {
        self.inner.write().max_extents = max;
    }

    /// Set the storage class for this stream.
    pub fn set_storage_class(&self, class: StorageClass) {
        self.inner.write().storage_class = class;
    }

    /// Enable or disable extent-pool recycling and background standby arena
    /// pre-allocation. Disabling immediately drains any existing pooled arenas
    /// off the lock.
    pub fn set_enable_extent_pool(&self, enabled: bool) {
        let to_drop = {
            let mut inner = self.inner.write();
            inner.enable_extent_pool = enabled;
            if !enabled {
                inner.extent_pool.drain(..).collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };
        drop_extents_off_hot_path(to_drop);
    }

    /// Whether extent-pool recycling and standby pre-allocation are enabled.
    pub fn extent_pool_enabled(&self) -> bool {
        self.inner.read().enable_extent_pool
    }

    /// Set the adaptive capacity bounds for this stream.
    /// Called by `try_create_stream` to apply SM-configured capacity policy.
    pub fn set_capacity_bounds(&self, min: u32, max: u32, growth_factor: u8) {
        let mut inner = self.inner.write();
        inner.min_extent_capacity = min;
        inner.max_extent_capacity = max;
        inner.growth_factor = growth_factor;
        // If next_extent_capacity hasn't been set yet (no extents registered),
        // initialize it to min so the first extent starts small.
        if inner.extents.is_empty() {
            inner.next_extent_capacity = min;
        }
    }

    /// Register a new extent on this stream (called when SM sends RegisterExtent
    /// or when a secondary receives ForwardInitExtent).
    ///
    /// `extent_capacity` is the arena size for this specific extent.
    /// For primaries (SM path), this equals `min_extent_capacity` (first extent starts at min).
    /// For secondaries (ForwardInitExtent), this equals the primary's actual extent capacity.
    ///
    /// Stream-level capacity bounds (min, max, growth_factor) are expected to be
    /// already configured by `try_create_stream` / `set_capacity_bounds`.
    pub fn register_extent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) {
        self.epoch.store(epoch.0, Ordering::Release);
        let (to_drop, prealloc_cap) = {
            let mut inner = self.inner.write();
            inner.deferred_successor = None;
            inner.latest_evicted_end_offset = inner.latest_evicted_end_offset.max(start_offset.0);
            if inner.extents.is_empty() && start_offset.0 > 0 {
                inner.has_evicted_history = true;
            }
            inner.next_extent_capacity = extent_capacity;
            inner.next_extent_id = ExtentId(id.0 + 1);
            inner.active_extent_created_at = Some(Instant::now());
            let mut dropped = inner.pre_evict_before_push(self.id);
            let Some((extent, stale)) = inner.take_or_alloc_extent(
                id,
                start_offset,
                extent_capacity,
                epoch,
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop(inner);
                drop_extents_off_hot_path(dropped);
                return;
            };
            dropped.extend(stale);
            inner.extents.push(extent);
            dropped.extend(inner.evict_oldest_extents(self.id));

            let prealloc = inner
                .needs_standby_prealloc(extent_capacity)
                .then_some(extent_capacity);
            (dropped, prealloc)
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
    }

    /// Register an extent only if it does not already exist.
    ///
    /// Acquires the write lock once and performs the existence check and the
    /// insert atomically, so concurrent `ForwardInitExtent` and `Forward`
    /// deliveries cannot both observe "absent" and push duplicate extents.
    ///
    /// Returns `None` if the extent was newly created, or `Some(existing_start_offset)`
    /// if an extent with this id already exists (in which case the caller may
    /// emit a mismatch warning — the existing value is preserved).
    /// Outcome of [`Stream::register_extent_if_absent`].
    pub fn try_register_extent_if_absent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> Result<Option<Offset>, StorageError> {
        let (to_drop, prealloc_cap) = {
            let mut inner = self.inner.write();
            if inner.extents.iter().any(|e| e.id == id) {
                let existing = inner
                    .extents
                    .iter()
                    .find(|e| e.id == id)
                    .map(|e| e.start_offset);
                return Ok(existing);
            }

            let mut dropped = inner.pre_evict_before_push(self.id);
            let Some((extent, stale)) = inner.take_or_alloc_extent(
                id,
                start_offset,
                extent_capacity,
                epoch,
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop(inner);
                drop_extents_off_hot_path(dropped);
                return InternalSnafu {
                    message: "extent node memory budget exceeded",
                }
                .fail();
            };

            self.epoch.store(epoch.0, Ordering::Release);
            inner.deferred_successor = None;
            inner.latest_evicted_end_offset = inner.latest_evicted_end_offset.max(start_offset.0);
            if inner.extents.is_empty() && start_offset.0 > 0 {
                inner.has_evicted_history = true;
            }
            inner.next_extent_capacity = extent_capacity;
            inner.next_extent_id = ExtentId(id.0 + 1);
            inner.active_extent_created_at = Some(Instant::now());
            dropped.extend(stale);
            inner.extents.push(extent);
            dropped.extend(inner.evict_oldest_extents(self.id));

            let prealloc = inner
                .needs_standby_prealloc(extent_capacity)
                .then_some(extent_capacity);
            (dropped, prealloc)
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Ok(None)
    }

    /// Convenience wrapper over [`Self::try_register_extent_if_absent`] used by unit tests.
    #[cfg(test)]
    pub fn register_extent_if_absent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> Option<Offset> {
        self.try_register_extent_if_absent(id, start_offset, epoch, extent_capacity)
            .expect("register_extent_if_absent exceeded budget")
    }

    /// Simplified register_extent for tests and backward compatibility.
    /// Sets capacity bounds on the stream then registers the extent.
    #[cfg(test)]
    pub fn register_extent_simple(
        &self,
        id: ExtentId,
        start_offset: Offset,
        extent_capacity: u32,
        epoch: Epoch,
    ) {
        self.set_capacity_bounds(extent_capacity, extent_capacity, 2);
        self.register_extent(id, start_offset, epoch, extent_capacity);
    }

    /// Seal the extent identified by `extent_id`.
    /// Returns `(start_offset, end_offset)` of the sealed extent, or `None` if:
    /// - no extents exist
    /// - the active extent doesn't match `extent_id`
    /// - the extent is already sealed
    ///
    /// `end_offset` = `start_offset + message_count` (exclusive upper bound).
    ///
    /// If `committed_offset` is `Some`, it's the primary's committed offset propagated
    /// via SM. The sealed extent will accept late forwarded appends up to that offset.
    /// If `None`, the extent uses its local record_count (primary sealing itself).
    ///
    /// After seal, the stream has no active extent until SM sends a new `RegisterExtent`
    /// or the Primary autonomously creates one via `create_next_extent()`.
    pub fn seal(&self, extent_id: ExtentId, committed_offset: Option<u64>) -> Option<(u64, u64)> {
        let mut inner = self.inner.write();
        // Explicit SM/external seal must never auto-resume a deferred successor.
        inner.deferred_successor = None;
        inner.seal_extent(extent_id, committed_offset)
    }

    /// Seal the active extent and create a new one with adaptive capacity.
    ///
    /// - For discretionary tick seals (`IdleShrink`, `TimeBasedFlush`), defers
    ///   without sealing (`SealOutcome::Skipped`) if S3 backpressure blocks
    ///   allocating a successor extent.
    /// - For mandatory `ExtentFull` seals, seals the active extent even if S3
    ///   backpressure blocks creating a successor, returning
    ///   `SealOutcome::SealedOnly` so the caller can still emit `ForwardChecksum`
    ///   + `FlushRequest` and report the real `ExtentId` in `ExtentSealed`.
    ///
    /// Acquires the write lock internally, then drops any evicted or cleared
    /// pool extents outside the lock and off the hot append thread.
    pub fn seal_and_create_next(&self, reason: SealReason) -> SealOutcome {
        let (outcome, to_drop, prealloc_cap) = {
            let mut inner = self.inner.write();
            let Some(active_id) = inner.extents.last().map(|e| e.id) else {
                return SealOutcome::Skipped;
            };
            // Discretionary tick seals must not brick an active writable extent
            // when S3 backpressure or the atomic arena budget prevents obtaining
            // a successor extent (via pool reuse, eviction, or fresh reservation).
            let active_bytes_written = inner.extents.last().map(|e| e.bytes_written()).unwrap_or(0);
            let mut to_drop: Vec<Extent> = Vec::new();
            let mut pre_reservation: Option<ArenaReservation> = None;

            if matches!(reason, SealReason::IdleShrink | SealReason::TimeBasedFlush) {
                if inner.is_s3_backpressured()
                    || inner
                        .extents
                        .last()
                        .is_none_or(|e| e.state() != ExtentState::Active)
                {
                    return SealOutcome::Skipped;
                }
                let planned_cap = match reason {
                    SealReason::IdleShrink => {
                        if active_bytes_written == 0 {
                            inner.min_extent_capacity
                        } else {
                            (inner.next_extent_capacity / 2).max(inner.min_extent_capacity)
                        }
                    }
                    SealReason::TimeBasedFlush => inner.next_extent_capacity,
                    SealReason::ExtentFull => unreachable!(),
                };
                // Pre-evict any already-evictable sealed extents (never touches
                // the active extent) so freed arenas can be recycled or dropped
                // before checking the atomic budget.
                let mut pre_evicted = inner.pre_evict_before_push(self.id);
                let has_pool_match = inner
                    .extent_pool
                    .iter()
                    .any(|e| e.capacity() == planned_cap);
                if !has_pool_match {
                    match self.arena_budget.try_reserve(planned_cap as u64) {
                        Some(res) => pre_reservation = Some(res),
                        None => {
                            // Release just-evicted extents synchronously and retry.
                            pre_evicted.clear();
                            if matches!(reason, SealReason::IdleShrink) {
                                inner.extent_pool.clear();
                            }
                            match self.arena_budget.try_reserve(planned_cap as u64) {
                                Some(res) => pre_reservation = Some(res),
                                None => {
                                    drop(inner);
                                    drop_extents_off_hot_path(pre_evicted);
                                    return SealOutcome::Skipped;
                                }
                            }
                        }
                    }
                }
                to_drop.extend(pre_evicted);
            }

            let Some((start_offset, end_offset)) = inner.seal_extent(active_id, None) else {
                drop(inner);
                drop_extents_off_hot_path(to_drop);
                return SealOutcome::Skipped;
            };
            let (first_timestamp_ms, max_timestamp_ms) = inner
                .find_extent(active_id)
                .and_then(|e| e.timestamp_bounds())
                .unwrap_or((0, 0));

            // Compute next extent capacity based on seal reason.
            match reason {
                SealReason::ExtentFull => {
                    // Scale up: multiply capacity by growth_factor (capped at max).
                    inner.next_extent_capacity = (inner
                        .next_extent_capacity
                        .saturating_mul(inner.growth_factor as u32))
                    .min(inner.max_extent_capacity);
                }
                SealReason::IdleShrink => {
                    if active_bytes_written == 0 {
                        // Completely empty — jump to floor and free pool memory off-lock.
                        inner.next_extent_capacity = inner.min_extent_capacity;
                        to_drop.extend(inner.extent_pool.drain(..));
                    } else {
                        // Partially filled — gradual halve; release standby pool if heuristic
                        // drops back below max_extent_capacity.
                        inner.next_extent_capacity =
                            (inner.next_extent_capacity / 2).max(inner.min_extent_capacity);
                        if !inner.extent_pool_active() {
                            to_drop.extend(inner.extent_pool.drain(..));
                        }
                    }
                }
                SealReason::TimeBasedFlush => {
                    // Preserve current steady-state capacity when sealing purely to bound RPO.
                }
            }

            // try_create_next_extent runs eviction first, then reuses standby/pool
            // or allocates against the atomic ArenaBudget.
            let epoch = Epoch(self.epoch.load(Ordering::Acquire));
            let Some((new_id, _, evicted)) =
                inner.try_create_next_extent(self.id, epoch, &self.arena_budget, pre_reservation)
            else {
                inner.deferred_successor = Some(DeferredSuccessor {
                    sealed_extent_id: active_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    epoch,
                });
                drop(inner);
                drop_extents_off_hot_path(to_drop);
                return SealOutcome::SealedOnly {
                    sealed_extent_id: active_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    epoch,
                };
            };
            inner.deferred_successor = None;
            to_drop.extend(evicted);
            let new_capacity = inner.extents.last().map(|e| e.capacity()).unwrap_or(0);
            let predicted_cap = match reason {
                SealReason::ExtentFull => inner.predicted_growth_capacity(),
                SealReason::IdleShrink | SealReason::TimeBasedFlush => inner.next_extent_capacity,
            };
            let prealloc = inner
                .needs_standby_prealloc(predicted_cap)
                .then_some(predicted_cap);
            (
                SealOutcome::RolledOver(SealNotification {
                    sealed_extent_id: active_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id: new_id,
                    epoch,
                    new_extent_capacity: new_capacity,
                }),
                to_drop,
                prealloc,
            )
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        outcome
    }

    /// Seal the current active extent without allocating a successor (used when
    /// `ExtentFull` hits the node-level `max_memory_bytes` budget).
    pub fn seal_active_only(&self) -> SealOutcome {
        self.seal_active_only_inner(None, true)
    }

    /// Seal the current active extent at an explicit quorum-committed offset
    /// without allocating a successor or setting `deferred_successor` (used on
    /// graceful `SIGTERM` shutdown when no replacement quorum exists, e.g.,
    /// `N = 2, RF = 2`, so the extent can flush to S3 before exit).
    ///
    /// When `committed_end_offset` equals the active extent's `next_offset`,
    /// takes the Primary `seal(None)` path so the incremental CRC32 is finalized
    /// for `ForwardChecksum`.
    pub fn seal_active_only_at_offset(&self, committed_end_offset: u64) -> (SealOutcome, bool) {
        let mut inner = self.inner.write();
        let Some(last) = inner.extents.last() else {
            return (SealOutcome::Skipped, false);
        };
        let active_id = last.id;
        let full_match = committed_end_offset == last.next_offset().0;
        let seal_arg = if full_match {
            None
        } else {
            Some(committed_end_offset)
        };
        let Some((start_offset, end_offset)) = inner.seal_extent(active_id, seal_arg) else {
            return (SealOutcome::Skipped, false);
        };
        let (first_timestamp_ms, max_timestamp_ms) = inner
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));
        let epoch = Epoch(self.epoch.load(Ordering::Acquire));
        inner.deferred_successor = None;
        (
            SealOutcome::SealedOnly {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            },
            full_match,
        )
    }

    fn seal_active_only_inner(
        &self,
        committed_end_offset: Option<u64>,
        set_deferred_successor: bool,
    ) -> SealOutcome {
        let mut inner = self.inner.write();
        let Some(active_id) = inner.extents.last().map(|e| e.id) else {
            return SealOutcome::Skipped;
        };
        let Some((start_offset, end_offset)) = inner.seal_extent(active_id, committed_end_offset)
        else {
            return SealOutcome::Skipped;
        };
        let (first_timestamp_ms, max_timestamp_ms) = inner
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));
        let epoch = Epoch(self.epoch.load(Ordering::Acquire));
        if set_deferred_successor {
            inner.deferred_successor = Some(DeferredSuccessor {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            });
        } else {
            inner.deferred_successor = None;
        }
        SealOutcome::SealedOnly {
            sealed_extent_id: active_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            epoch,
        }
    }

    /// Return `(start_offset, next_offset)` of the active mutable extent at `epoch`,
    /// or `None` if no open active extent exists at `epoch`.
    pub fn active_extent_bounds_at_epoch(&self, epoch: Epoch) -> Option<(u64, u64)> {
        let inner = self.inner.read();
        let last = inner.extents.last()?;
        if last.epoch != epoch || last.is_sealed() {
            return None;
        }
        Some((last.start_offset.0, last.next_offset().0))
    }

    /// Whether this stream has a deferred successor waiting for backpressure relief.
    pub fn has_deferred_successor(&self) -> bool {
        self.inner.read().deferred_successor.is_some()
    }

    /// Clear any pending deferred successor (called on explicit SM seal commit
    /// so an SM-sealed stream cannot auto-resume within the sealed epoch).
    pub fn clear_deferred_successor(&self) {
        self.inner.write().deferred_successor = None;
    }

    /// Attempt to allocate a deferred successor extent once S3 flush or memory
    /// backpressure clears. Returns `Some(SealNotification)` if created so the
    /// caller can report `ExtentUpdate::Sealed` to StreamManager.
    pub fn try_create_deferred_successor(&self) -> Option<SealNotification> {
        let (notif, to_drop, prealloc_cap) = {
            let mut inner = self.inner.write();
            let deferred = inner.deferred_successor?;
            if Epoch(self.epoch.load(Ordering::Acquire)) != deferred.epoch
                || inner.extents.last().map(|e| e.id) != Some(deferred.sealed_extent_id)
            {
                inner.deferred_successor = None;
                return None;
            }
            let (new_id, _, evicted) =
                inner.try_create_next_extent(self.id, deferred.epoch, &self.arena_budget, None)?;
            inner.deferred_successor = None;
            let new_capacity = inner.extents.last().map(|e| e.capacity()).unwrap_or(0);
            let predicted_cap = inner.next_extent_capacity;
            let prealloc = inner
                .needs_standby_prealloc(predicted_cap)
                .then_some(predicted_cap);
            (
                SealNotification {
                    sealed_extent_id: deferred.sealed_extent_id,
                    start_offset: deferred.start_offset,
                    end_offset: deferred.end_offset,
                    first_timestamp_ms: deferred.first_timestamp_ms,
                    max_timestamp_ms: deferred.max_timestamp_ms,
                    new_extent_id: new_id,
                    epoch: deferred.epoch,
                    new_extent_capacity: new_capacity,
                },
                evicted,
                prealloc,
            )
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Some(notif)
    }

    /// Set cached downstream senders (Primary only, called at RegisterExtent time).
    pub(crate) fn set_downstream_txs(&self, txs: Vec<DownstreamSender>) {
        self.inner.write().downstream_txs = txs;
    }

    // ── Test helpers ───────────────────────────────────────────────────

    /// Set the active_extent_created_at timestamp (test only).
    #[cfg(test)]
    pub fn set_active_extent_created_at(&self, time: Option<Instant>) {
        self.inner.write().active_extent_created_at = time;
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

#[cfg(test)]
mod tests {
    use super::*;
    use common::config::DEFAULT_MIN_EXTENT_CAPACITY;

    /// Helper: create a stream with one active extent (simulating RegisterExtent from SM).
    fn new_stream_with_extent(id: StreamId) -> Stream {
        let stream = Stream::new(id);
        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
    }

    #[test]
    fn basic_append_and_read() {
        let stream = new_stream_with_extent(StreamId(1));
        let extent_id = ExtentId(0);
        let r0 = stream
            .append(extent_id, Bytes::from_static(b"msg0"))
            .unwrap();
        let r1 = stream
            .append(extent_id, Bytes::from_static(b"msg1"))
            .unwrap();
        let r2 = stream
            .append(extent_id, Bytes::from_static(b"msg2"))
            .unwrap();

        assert_eq!(r0.offset, Offset(0));
        assert_eq!(r1.offset, Offset(1));
        assert_eq!(r2.offset, Offset(2));
        assert_eq!(stream.max_offset(), Offset(3));

        // Read all 3 from offset 0.
        let msgs = stream.read(extent_id, Offset(0), 3).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
        assert_eq!(msgs[2], Bytes::from_static(b"msg2"));

        // Random access: read msg1 directly via its offset.
        let msgs = stream.read(extent_id, r1.offset, 1).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0], Bytes::from_static(b"msg1"));
    }

    #[test]
    fn read_from_offset() {
        let stream = new_stream_with_extent(StreamId(1));
        let extent_id = ExtentId(0);
        let mut results = Vec::new();
        for i in 0..10 {
            results.push(
                stream
                    .append(extent_id, Bytes::from(format!("msg{i}")))
                    .unwrap(),
            );
        }

        // Read 3 messages starting at offset 5.
        let r5 = &results[5];
        let msgs = stream.read(extent_id, r5.offset, 3).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Bytes::from("msg5"));
        assert_eq!(msgs[1], Bytes::from("msg6"));
        assert_eq!(msgs[2], Bytes::from("msg7"));
    }

    #[test]
    fn read_beyond_end_returns_available() {
        let stream = new_stream_with_extent(StreamId(1));
        let extent_id = ExtentId(0);
        let r = stream
            .append(extent_id, Bytes::from_static(b"only"))
            .unwrap();

        let msgs = stream.read(extent_id, r.offset, 100).unwrap();
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn read_empty_stream() {
        let stream = Stream::new(StreamId(1));
        assert_eq!(stream.max_offset(), Offset(0));

        // Stream with no extents: read returns error (extent not found).
        let result = stream.read(ExtentId(0), Offset(0), 10);
        assert!(result.is_err());
    }

    #[test]
    fn empty_stream_properties() {
        let stream = Stream::new(StreamId(1));
        assert_eq!(stream.max_offset(), Offset(0));
        assert!(!stream.is_mutable());
        assert_eq!(stream.active_extent_id(), None);
        assert!(
            stream
                .append(ExtentId(0), Bytes::from_static(b"fail"))
                .is_err()
        );
    }

    #[test]
    fn seal_and_new() {
        let stream = new_stream_with_extent(StreamId(1));
        let first_extent_id = ExtentId(0);
        // Append 3 messages to first extent.
        for i in 0..3 {
            stream
                .append(first_extent_id, Bytes::from(format!("msg{i}")))
                .unwrap();
        }
        assert_eq!(stream.max_offset(), Offset(3));

        // Seal active extent.
        let (start_offset, end_offset) = stream.seal(first_extent_id, None).unwrap();
        assert_eq!(start_offset, 0);
        assert_eq!(end_offset, 3);

        // After seal, stream has no active extent until register_extent.
        assert!(!stream.is_mutable());

        // Register a new extent (simulating SM sending RegisterExtent).
        let second_extent_id = ExtentId(1);
        stream.register_extent_simple(
            second_extent_id,
            Offset(3),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        assert!(stream.is_mutable());
        assert_eq!(stream.max_offset(), Offset(3)); // new extent is empty

        // Append to the new extent.
        let r = stream
            .append(second_extent_id, Bytes::from_static(b"after-seal"))
            .unwrap();
        assert_eq!(r.offset, Offset(3));
        assert_eq!(r.byte_pos, 0); // new extent, byte_pos starts at 0
        assert_eq!(stream.max_offset(), Offset(4));

        // Read from the new extent.
        let msgs = stream.read(second_extent_id, r.offset, 1).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0], Bytes::from_static(b"after-seal"));
    }

    #[test]
    fn seal_already_sealed_returns_none() {
        let stream = new_stream_with_extent(StreamId(1));
        let first_extent_id = ExtentId(0);
        let r = stream
            .append(first_extent_id, Bytes::from_static(b"a"))
            .unwrap();
        assert_eq!(r.offset, Offset(0));
        stream.seal(first_extent_id, None); // seals extent with 1 msg
        assert_eq!(stream.seal(first_extent_id, None), None); // already sealed, returns None

        // Register a new extent and append.
        let second_extent_id = ExtentId(1);
        stream.register_extent_simple(
            second_extent_id,
            Offset(1),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        let r = stream
            .append(second_extent_id, Bytes::from_static(b"b"))
            .unwrap();
        assert_eq!(r.offset, Offset(1));
        assert_eq!(stream.max_offset(), Offset(2));
    }

    #[test]
    fn evict_oldest_sealed_extents() {
        let stream = Stream::new(StreamId(1));
        stream.set_storage_class(StorageClass::Memory);
        stream.set_max_extents(2);

        // Register extent 0 and append a message.
        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(0), Bytes::from_static(b"msg0"))
            .unwrap();

        // Seal extent 0, register extent 1.
        stream.seal(ExtentId(0), None);
        stream.register_extent_simple(
            ExtentId(1),
            Offset(1),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        // 2 extents (sealed + active) — at limit, no eviction.
        assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());

        // Seal extent 1, register extent 2 — now 3 extents, should evict extent 0.
        stream
            .append(ExtentId(1), Bytes::from_static(b"msg1"))
            .unwrap();
        stream.seal(ExtentId(1), None);
        stream.register_extent_simple(
            ExtentId(2),
            Offset(2),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_none(),
            "extent 0 should be evicted"
        );
        assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
    }

    #[test]
    fn evict_via_create_next_extent() {
        let stream = Stream::new(StreamId(1));
        stream.set_storage_class(StorageClass::Memory);
        stream.set_max_extents(2);

        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();

        // seal_and_create_next triggers eviction via create_next_extent.
        let notif = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        // 2 extents: sealed extent 0 + new active extent 1. At limit.
        assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
        assert!(stream.with_extent(notif.new_extent_id, |_| ()).is_some());

        // Append to new extent, then seal_and_create again.
        stream
            .append(notif.new_extent_id, Bytes::from_static(b"b"))
            .unwrap();
        let notif2 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        // 3 would exceed limit — extent 0 should be evicted.
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_none(),
            "extent 0 should be evicted"
        );
        assert!(stream.with_extent(notif.new_extent_id, |_| ()).is_some());
        assert!(stream.with_extent(notif2.new_extent_id, |_| ()).is_some());
    }

    #[test]
    fn no_eviction_when_limit_is_zero() {
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(0); // 0 means no limit

        for i in 0..5u32 {
            stream.register_extent_simple(
                ExtentId(i),
                Offset(i as u64),
                DEFAULT_MIN_EXTENT_CAPACITY,
                Epoch(0),
            );
            stream
                .append(ExtentId(i), Bytes::from_static(b"x"))
                .unwrap();
            stream.seal(ExtentId(i), None);
        }
        // Register one more active extent.
        stream.register_extent_simple(
            ExtentId(5),
            Offset(5),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );

        // All 6 extents should still be present.
        for i in 0..=5 {
            assert!(stream.with_extent(ExtentId(i), |_| ()).is_some());
        }
    }

    #[test]
    fn evict_unsealed_extents_secondary_scenario() {
        // On secondaries, old extents may not be sealed (autonomous extent-full
        // only seals on the Primary). Eviction should still work for Memory-class streams.
        let stream = Stream::new(StreamId(1));
        stream.set_storage_class(StorageClass::Memory);
        stream.set_max_extents(2);

        // Register extent 0 (not sealed — simulating secondary).
        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );

        // Register extent 1 — 2 extents, at limit.
        stream.register_extent_simple(
            ExtentId(1),
            Offset(100),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());

        // Register extent 2 — 3 extents, exceeds limit.
        // Extent 0 is NOT sealed, but should still be evicted.
        stream.register_extent_simple(
            ExtentId(2),
            Offset(200),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_none(),
            "unsealed extent 0 should be evicted"
        );
        assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
    }

    #[test]
    fn s3_stream_skips_eviction_until_flushed() {
        // S3-class streams must NOT evict extents that haven't been flushed.
        let stream = Stream::new(StreamId(1));
        // Default is StorageClass::S3, verify explicitly.
        assert_eq!(stream.storage_class(), StorageClass::S3);
        stream.set_max_extents(2);

        // Create 3 extents: extent 0 (sealed), extent 1 (sealed), extent 2 (active).
        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();
        stream.seal(ExtentId(0), None);

        stream.register_extent_simple(
            ExtentId(1),
            Offset(1),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(1), Bytes::from_static(b"b"))
            .unwrap();
        stream.seal(ExtentId(1), None);

        stream.register_extent_simple(
            ExtentId(2),
            Offset(2),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );

        // 3 extents exceed limit=2, but extent 0 is not flushed — no eviction.
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_some(),
            "unflushed S3 extent 0 must NOT be evicted"
        );

        // Mark extent 0 as flushed, then trigger eviction by adding extent 3.
        stream.with_extent(ExtentId(0), |ext| ext.mark_flushed());
        stream
            .append(ExtentId(2), Bytes::from_static(b"c"))
            .unwrap();
        stream.seal(ExtentId(2), None);
        stream.register_extent_simple(
            ExtentId(3),
            Offset(3),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );

        // Now extent 0 is flushed — should be evicted.
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_none(),
            "flushed S3 extent 0 should be evicted"
        );
        // Extent 1 is still not flushed — should remain even though we're over limit.
        assert!(
            stream.with_extent(ExtentId(1), |_| ()).is_some(),
            "unflushed S3 extent 1 must NOT be evicted"
        );
        assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(3), |_| ()).is_some());
    }

    #[test]
    fn s3_backpressure_blocks_new_extent_creation() {
        // S3-class stream: when eviction is blocked (unflushed extents),
        // seal_and_create_next should return None (backpressure).
        let stream = Stream::new(StreamId(1));
        assert_eq!(stream.storage_class(), StorageClass::S3);
        stream.set_max_extents(2);

        // Create extent 0, append, seal it (but NOT flushed).
        stream.register_extent_simple(
            ExtentId(0),
            Offset(0),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();
        stream.seal(ExtentId(0), None);

        // Create extent 1 (active) — 2 extents, at limit.
        stream.register_extent_simple(
            ExtentId(1),
            Offset(1),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(1), Bytes::from_static(b"b"))
            .unwrap();

        // Try seal_and_create_next — should seal extent 1 without creating a successor.
        let result = stream.seal_and_create_next(SealReason::ExtentFull);
        assert!(
            matches!(
                result,
                SealOutcome::SealedOnly {
                    sealed_extent_id: ExtentId(1),
                    start_offset: 1,
                    end_offset: 2,
                    epoch: Epoch(0),
                    ..
                }
            ),
            "backpressure on ExtentFull should return SealedOnly with real ExtentId, got {result:?}"
        );

        // Extent 1 should be sealed (seal happened), but no new extent created.
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_some(),
            "extent 0 still present"
        );
        assert!(
            stream.with_extent(ExtentId(1), |_| ()).is_some(),
            "extent 1 still present"
        );

        // Flush both sealed extents (simulating S3 upload completing).
        stream.with_extent(ExtentId(0), |ext| ext.mark_flushed());
        stream.with_extent(ExtentId(1), |ext| ext.mark_flushed());

        // Register a new active extent so we can seal+create again.
        stream.register_extent_simple(
            ExtentId(2),
            Offset(2),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(2), Bytes::from_static(b"c"))
            .unwrap();

        // Now both old extents are flushed — eviction is unblocked.
        let result = stream.seal_and_create_next(SealReason::ExtentFull);
        assert!(
            matches!(result, SealOutcome::RolledOver(_)),
            "after flush, seal_and_create_next should roll over, got {result:?}"
        );
        // Both old extents should be evicted (flushed + over limit).
        assert!(
            stream.with_extent(ExtentId(0), |_| ()).is_none(),
            "flushed extent 0 should be evicted"
        );
        assert!(
            stream.with_extent(ExtentId(1), |_| ()).is_none(),
            "flushed extent 1 should be evicted"
        );
    }

    // ── Adaptive capacity tests ─────────────────────────────────────────

    #[test]
    fn adaptive_growth_on_extent_full() {
        let min_cap: u32 = 256; // tiny for testing
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

        // Fill extent to trigger extent-full on next append.
        // Each record = 4 bytes header + payload. With 256 bytes, we can fit ~25 records of 6 bytes.
        let mut offset = 0u64;
        loop {
            match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
                Ok(r) => offset = r.offset.0 + 1,
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        assert!(offset > 0);

        // Seal with ExtentFull reason — should scale up by growth_factor (2x).
        let notif = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, min_cap * 2);

        // Fill again and seal — should double again.
        loop {
            match stream.append(notif.new_extent_id, Bytes::from_static(b"xx")) {
                Ok(_) => {}
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let notif2 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif2.new_extent_capacity, min_cap * 4);
    }

    #[test]
    fn adaptive_cap_at_max() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 512;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

        // Fill and seal with ExtentFull — doubles to 512.
        loop {
            match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
                Ok(_) => {}
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let notif = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, max_cap);

        // Fill and seal again — should stay at max.
        loop {
            match stream.append(notif.new_extent_id, Bytes::from_static(b"xx")) {
                Ok(_) => {}
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let notif2 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif2.new_extent_capacity, max_cap);
    }

    #[test]
    fn adaptive_shrink_on_idle_partial() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

        // Fill extent to trigger growth (256 → 512 via ExtentFull).
        loop {
            match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
                Ok(_) => {}
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let growth_notif = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(growth_notif.new_extent_capacity, min_cap * 2); // 512

        // Write a small amount to the new extent (less than half).
        stream
            .append(growth_notif.new_extent_id, Bytes::from_static(b"tiny"))
            .unwrap();

        // IdleShrink with partial fill — should halve (512 → 256).
        let notif = stream
            .seal_and_create_next(SealReason::IdleShrink)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, min_cap); // 256 (halved from 512, clamped to min)
    }

    #[test]
    fn adaptive_shrink_empty_jumps_to_min() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);
        // Don't write anything — extent is completely empty.

        let notif = stream
            .seal_and_create_next(SealReason::IdleShrink)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, min_cap);
    }

    #[test]
    fn adaptive_shrink_noop_at_min_empty() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);
        // Artificially set active_extent_created_at to the past.
        stream.set_active_extent_created_at(Some(
            Instant::now() - std::time::Duration::from_secs(600),
        ));

        // Already at min + empty -> should_idle_shrink returns false.
        assert!(!stream.should_idle_shrink(std::time::Duration::from_secs(300)));
    }

    #[test]
    fn adaptive_floor_at_min() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(4);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

        // Write a small amount.
        stream
            .append(ExtentId(0), Bytes::from_static(b"x"))
            .unwrap();

        // IdleShrink — already at min, should stay at min.
        let notif = stream
            .seal_and_create_next(SealReason::IdleShrink)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, min_cap);
    }

    #[test]
    fn extent_pool_resize_on_growth() {
        let min_cap: u32 = 256;
        let max_cap: u32 = 2048;
        let stream = Stream::new(StreamId(1));
        stream.set_max_extents(3);
        stream.set_capacity_bounds(min_cap, max_cap, 2);
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

        // Fill and seal — creates extent at 512, evicts extent 0 into pool (capacity 256).
        loop {
            match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
                Ok(_) => {}
                Err(StorageError::ExtentFull { .. }) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        let notif = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, min_cap * 2);

        // The new extent should have capacity 512 regardless of pool recycling.
        let capacity = stream
            .with_extent(notif.new_extent_id, |e| e.capacity())
            .unwrap();
        assert_eq!(capacity, min_cap * 2);
    }

    #[test]
    fn sealed_replica_read_respects_downward_seal_correction() {
        // WAS §4.3.2: after SM's SealExtentNodeCommit lowers a replica's seal point
        // from 10 to 6, records 6..10 must never be exposed by reads, message_count,
        // next_offset, or committed_data.
        let stream = Stream::new(StreamId(7));
        stream.register_extent_simple(ExtentId(1), Offset(100), 4096, Epoch(0));
        for i in 0..10u64 {
            stream
                .append(ExtentId(1), Bytes::from(format!("rec-{i}")))
                .unwrap();
        }
        stream.seal(ExtentId(1), None);
        stream.with_extent(ExtentId(1), |ext| ext.correct_seal_offset(106));

        assert_eq!(stream.max_offset(), Offset(106));
        assert_eq!(
            stream.with_extent(ExtentId(1), |ext| ext.readable_offset_span()),
            Some(6)
        );
        // Local written count remains 10, while readable_count is bounded to 6.
        assert_eq!(
            stream.with_extent(ExtentId(1), |ext| ext.offset_span()),
            Some(10)
        );
        // Reading from offset 104 with count 10 must return ONLY offsets 104 and 105.
        let msgs = stream.read(ExtentId(1), Offset(104), 10).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].as_ref(), b"rec-4");
        assert_eq!(msgs[1].as_ref(), b"rec-5");
        // Reading at or past the corrected seal boundary returns empty.
        assert!(stream.read(ExtentId(1), Offset(106), 5).unwrap().is_empty());
        // committed_data() must match exact byte length of the first 6 records.
        let expected_bytes: usize = (0..6)
            .map(|i| crate::extent::ENTRY_HEADER_SIZE + format!("rec-{i}").len())
            .sum();
        assert_eq!(
            stream.with_extent(ExtentId(1), |ext| ext.committed_data().len()),
            Some(expected_bytes)
        );
    }

    #[test]
    fn time_based_flush_preserves_capacity_and_jitter_spreads_streams() {
        let stream = Stream::new(StreamId(12));
        stream.set_storage_class(StorageClass::S3);
        stream.set_capacity_bounds(512, 4096, 2);
        stream.register_extent(ExtentId(1), Offset(0), Epoch(0), 1024);

        // Empty extent should NOT trigger time-based flush.
        stream.set_active_extent_created_at(Some(Instant::now() - Duration::from_secs(120)));
        assert!(!stream.should_time_based_flush(Duration::from_secs(60)));

        // Non-empty aged S3 extent triggers time-based flush while keeping capacity unchanged.
        stream
            .append(ExtentId(1), Bytes::from_static(b"dirty"))
            .unwrap();
        assert!(stream.should_time_based_flush(Duration::from_secs(60)));
        let notif = stream
            .seal_and_create_next(SealReason::TimeBasedFlush)
            .into_rolled_over()
            .unwrap();
        assert_eq!(notif.new_extent_capacity, 1024);

        // Jitter produces deterministic values within [base, 1.25 * base) across stream IDs.
        let base = Duration::from_secs(60);
        let j1 = jittered_threshold(StreamId(1), base);
        let j2 = jittered_threshold(StreamId(2), base);
        assert!(j1 >= base && j1 < Duration::from_secs(75));
        assert!(j2 >= base && j2 < Duration::from_secs(75));
        assert_ne!(j1, j2);
    }

    #[test]
    fn tick_seals_skipped_under_s3_backpressure() {
        let stream = Stream::new(StreamId(42));
        stream.set_max_extents(2);
        stream.register_extent_simple(ExtentId(0), Offset(0), 1024, Epoch(0));
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();
        stream.seal(ExtentId(0), None); // sealed, NOT flushed -> arms backpressure at limit=2

        stream.register_extent_simple(ExtentId(1), Offset(1), 1024, Epoch(0));
        stream
            .append(ExtentId(1), Bytes::from_static(b"b"))
            .unwrap();

        // Both discretionary tick reasons must return Skipped without sealing active extent 1.
        assert!(matches!(
            stream.seal_and_create_next(SealReason::TimeBasedFlush),
            SealOutcome::Skipped
        ));
        assert!(matches!(
            stream.seal_and_create_next(SealReason::IdleShrink),
            SealOutcome::Skipped
        ));
        assert!(
            stream.is_mutable(),
            "active extent must remain open and writable after deferred tick seals"
        );
        stream
            .append(ExtentId(1), Bytes::from_static(b"still-writable"))
            .expect("appends must continue succeeding on active extent 1");
    }

    #[test]
    fn mark_extent_flushed_triggers_immediate_count_eviction() {
        let stream = Stream::new(StreamId(43));
        stream.set_max_extents(2);

        // Register 3 extents: 0 (sealed, unflushed), 1 (sealed, unflushed), 2 (active).
        // Because extent 0 is not flushed yet, all 3 remain in memory.
        stream.register_extent_simple(ExtentId(0), Offset(0), 1024, Epoch(0));
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();
        stream.seal(ExtentId(0), None);

        stream.register_extent_simple(ExtentId(1), Offset(1), 1024, Epoch(0));
        stream
            .append(ExtentId(1), Bytes::from_static(b"b"))
            .unwrap();
        stream.seal(ExtentId(1), None);

        stream.register_extent_simple(ExtentId(2), Offset(2), 1024, Epoch(0));
        assert_eq!(stream.inner.read().extents.len(), 3);

        // Epoch mismatch must be rejected without mutating or evicting.
        assert_eq!(
            stream.mark_extent_flushed(ExtentId(0), Some(Epoch(99))),
            Some(false)
        );
        assert_eq!(stream.inner.read().extents.len(), 3);

        // Marking extent 0 flushed immediately evicts it (len 3 -> 2) without needing a new extent.
        assert_eq!(
            stream.mark_extent_flushed(ExtentId(0), Some(Epoch(0))),
            Some(true)
        );
        assert_eq!(stream.inner.read().extents.len(), 2);
        assert!(stream.with_extent(ExtentId(0), |_| ()).is_none());
        let ev = stream.evicted_extent_meta(ExtentId(0)).unwrap();
        assert_eq!(ev.extent_id, ExtentId(0));
        assert_eq!(ev.start_offset, 0);
        assert_eq!(ev.end_offset, 1);
        assert!(ev.first_timestamp_ms > 0);
        assert_eq!(ev.first_timestamp_ms, ev.max_timestamp_ms);
    }

    #[test]
    fn evict_expired_flushed_extents_reclaims_idle_memory_and_respects_ttl() {
        let stream = Stream::new(StreamId(44));
        stream.set_max_extents(4); // count limit would NOT evict 3 extents

        // Extent 0: flushed 10 minutes ago (expired under 300s TTL).
        stream.register_extent_simple(ExtentId(0), Offset(0), 2048, Epoch(0));
        stream
            .append(ExtentId(0), Bytes::from_static(b"old"))
            .unwrap();
        stream.seal(ExtentId(0), None);
        stream.with_extent(ExtentId(0), |e| {
            e.mark_flushed_at(Instant::now() - Duration::from_secs(600));
        });

        // Extent 1: flushed just now (unexpired under 300s TTL).
        stream.register_extent_simple(ExtentId(1), Offset(1), 2048, Epoch(0));
        stream
            .append(ExtentId(1), Bytes::from_static(b"recent"))
            .unwrap();
        stream.seal(ExtentId(1), None);
        stream.with_extent(ExtentId(1), |e| e.mark_flushed());

        // Extent 2: active (must never be evicted).
        stream.register_extent_simple(ExtentId(2), Offset(2), 2048, Epoch(0));

        // Seed 1 standby arena in extent_pool so we verify TTL eviction drains
        // both expired extents AND idle standby pool arenas.
        stream
            .inner
            .write()
            .extent_pool
            .push_back(Extent::with_capacity(
                ExtentId(0),
                Offset(0),
                2048,
                Epoch(0),
            ));

        // 3 extents + 1 standby arena in extent_pool = 4 * 2048 bytes.
        let bytes_before = stream.allocated_arena_bytes();
        assert_eq!(bytes_before, 4 * 2048);

        // TTL = 0 disables TTL eviction.
        assert_eq!(stream.evict_expired_flushed_extents(Duration::ZERO), 0);
        assert_eq!(stream.inner.read().extents.len(), 3);

        // TTL = 300s evicts extent 0 and drains the idle pool arena,
        // preserving extent 1 (fresh) and extent 2 (active).
        let evicted = stream.evict_expired_flushed_extents(Duration::from_secs(300));
        assert_eq!(evicted, 1);
        assert_eq!(stream.inner.read().extents.len(), 2);
        assert!(stream.with_extent(ExtentId(0), |_| ()).is_none());
        assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
        assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
        assert!(stream.evicted_extent_meta(ExtentId(0)).is_some());
        assert_eq!(
            stream.allocated_arena_bytes(),
            2 * 2048,
            "evicted idle extent and pooled standby arena must be freed"
        );
    }

    #[test]
    fn secondary_register_extent_if_absent_recycles_flushed_extent_from_pool() {
        let stream = Stream::new(StreamId(77));
        stream.set_max_extents(2);
        stream.set_storage_class(StorageClass::S3);
        stream.set_enable_extent_pool(true);

        // Register extents 0 and 1 (fills max_extents = 2).
        assert_eq!(
            stream.register_extent_if_absent(ExtentId(0), Offset(0), Epoch(0), 4096),
            None
        );
        assert_eq!(
            stream.register_extent_if_absent(ExtentId(1), Offset(10), Epoch(0), 4096),
            None
        );
        // Capture extent 0's raw arena pointer before flushing.
        let ext0_ptr = stream
            .with_extent(ExtentId(0), |e| e.committed_data().as_ptr() as usize)
            .unwrap();
        stream.seal(ExtentId(0), None);
        stream.with_extent(ExtentId(0), |e| e.mark_flushed());

        // Registering extent 2 on Secondary must evict flushed extent 0 into
        // extent_pool and IMMEDIATELY recycle its arena for extent 2 (zero fresh alloc).
        assert_eq!(
            stream.register_extent_if_absent(ExtentId(2), Offset(20), Epoch(0), 4096),
            None
        );
        let ext2_ptr = stream
            .with_extent(ExtentId(2), |e| e.committed_data().as_ptr() as usize)
            .unwrap();
        assert_eq!(
            ext2_ptr, ext0_ptr,
            "Secondary must recycle flushed extent 0's arena instead of allocating fresh"
        );
        assert_eq!(stream.inner.read().extents.len(), 2);
        assert!(stream.evicted_extent_meta(ExtentId(0)).is_some());
    }

    #[test]
    fn primary_seal_and_create_next_evicts_and_recycles_immediately() {
        let stream = Stream::new(StreamId(88));
        stream.set_max_extents(2);
        stream.set_storage_class(StorageClass::S3);
        stream.set_enable_extent_pool(true);
        stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(0));
        let ext0_ptr = stream
            .with_extent(ExtentId(0), |e| e.committed_data().as_ptr() as usize)
            .unwrap();

        // Roll over to extent 1 (pool is empty in sync test, so fresh alloc).
        stream
            .append(ExtentId(0), Bytes::from_static(b"msg-0"))
            .unwrap();
        let n1 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n1.new_extent_id, ExtentId(1));

        // Mark extent 0 flushed; pool is still empty.
        stream.with_extent(ExtentId(0), |e| e.mark_flushed());
        assert!(stream.inner.read().extent_pool.is_empty());

        // Roll over to extent 2: pre_evict_before_push evicts extent 0 into
        // extent_pool and take_or_alloc_extent immediately recycles extent 0's arena!
        stream
            .append(ExtentId(1), Bytes::from_static(b"msg-1"))
            .unwrap();
        let n2 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n2.new_extent_id, ExtentId(2));
        let ext2_ptr = stream
            .with_extent(ExtentId(2), |e| e.committed_data().as_ptr() as usize)
            .unwrap();
        assert_eq!(
            ext2_ptr, ext0_ptr,
            "Primary must evict flushed extent 0 and recycle its arena immediately"
        );
    }

    #[tokio::test]
    async fn async_standby_prealloc_warms_extent_pool_off_lock() {
        let stream = Stream::new(StreamId(99));
        stream.set_max_extents(4);
        stream.set_enable_extent_pool(true);
        stream.register_extent_if_absent(ExtentId(0), Offset(0), Epoch(0), 4096);

        // Wait briefly for the background spawn_blocking pre-allocation to populate extent_pool.
        let deadline = Instant::now() + Duration::from_secs(2);
        while stream.inner.read().extent_pool.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(stream.inner.read().extent_pool.len(), 1);
        assert_eq!(stream.inner.read().extent_pool[0].capacity(), 4096);

        // Next register_extent_if_absent must consume that pre-warmed standby arena.
        let standby_ptr = stream.inner.read().extent_pool[0].committed_data().as_ptr() as usize;
        stream.register_extent_if_absent(ExtentId(1), Offset(10), Epoch(0), 4096);
        let ext1_ptr = stream
            .with_extent(ExtentId(1), |e| e.committed_data().as_ptr() as usize)
            .unwrap();
        assert_eq!(
            ext1_ptr, standby_ptr,
            "next extent must consume the background-preallocated standby arena"
        );
    }

    #[tokio::test]
    async fn heuristic_extent_pool_activates_only_at_max_capacity_and_drains_on_shrink() {
        // Without explicit `enable_extent_pool`, a stream follows the 3-stage heuristic:
        //   1. Small initial extent (min=1024): NO standby pool allocated.
        //   2. Ramping up (1024 -> 2048 < max=4096): still NO standby pool allocated.
        //   3. Hot steady-state (2048 -> 4096 == max): standby 4096 arena pre-allocated.
        //   4. Idle shrink (4096 -> 2048 < max): standby pool drained immediately.
        let stream = Stream::new(StreamId(101));
        stream.set_max_extents(4);
        stream.set_storage_class(StorageClass::Memory);
        stream.set_capacity_bounds(1024, 4096, 2);
        assert!(!stream.extent_pool_enabled());

        // Stage 1: Initial 1024B extent — no standby pool.
        stream.register_extent(ExtentId(0), Offset(0), Epoch(0), 1024);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            stream.inner.read().extent_pool.is_empty(),
            "stage 1 (min capacity) must not pre-allocate a standby arena"
        );

        // Stage 2: Roll over 1024 -> 2048 (< max=4096) — still no standby pool.
        stream
            .append(ExtentId(0), Bytes::from_static(b"a"))
            .unwrap();
        let n1 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n1.new_extent_capacity, 2048);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            stream.inner.read().extent_pool.is_empty(),
            "stage 2 (ramping < max_capacity) must not pre-allocate a standby arena"
        );

        // Stage 3: Roll over 2048 -> 4096 (== max) — heuristic engages standby pre-allocation!
        stream
            .append(n1.new_extent_id, Bytes::from_static(b"b"))
            .unwrap();
        let n2 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n2.new_extent_capacity, 4096);
        let deadline = Instant::now() + Duration::from_secs(2);
        while stream.inner.read().extent_pool.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            stream.inner.read().extent_pool.len(),
            1,
            "stage 3 (at max_capacity) must pre-warm a standby arena heuristically"
        );
        assert_eq!(stream.inner.read().extent_pool[0].capacity(), 4096);

        // Stage 4: Partial IdleShrink (4096 -> 2048 < max) — drains standby pool!
        stream
            .append(n2.new_extent_id, Bytes::from_static(b"c"))
            .unwrap();
        let n3 = stream
            .seal_and_create_next(SealReason::IdleShrink)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n3.new_extent_capacity, 2048);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            stream.inner.read().extent_pool.is_empty(),
            "stage 4 (idle shrink below max_capacity) must drain standby pool"
        );
    }

    #[test]
    fn s3_backpressure_sealed_only_auto_resumes_when_flush_completes() {
        let stream = Stream::new(StreamId(101));
        stream.set_max_extents(2);
        stream.set_storage_class(StorageClass::S3);
        stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(0));
        stream
            .append(ExtentId(0), Bytes::from_static(b"m0"))
            .unwrap();
        let n1 = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n1.new_extent_id, ExtentId(1));

        // Extent 0 is still unflushed -> max_extents=2 reached -> ExtentFull produces SealedOnly
        // and records a deferred successor.
        stream
            .append(ExtentId(1), Bytes::from_static(b"m1"))
            .unwrap();
        let outcome = stream.seal_and_create_next(SealReason::ExtentFull);
        assert!(matches!(
            outcome,
            SealOutcome::SealedOnly {
                sealed_extent_id: ExtentId(1),
                ..
            }
        ));
        assert!(stream.has_deferred_successor());
        // Still backpressured -> cannot resume yet.
        assert!(stream.try_create_deferred_successor().is_none());

        // Once extent 0 finishes flushing to S3, backpressure clears and
        // try_create_deferred_successor creates extent 2 seamlessly.
        assert_eq!(
            stream.mark_extent_flushed(ExtentId(0), Some(Epoch(0))),
            Some(true)
        );
        let resumed = stream
            .try_create_deferred_successor()
            .expect("must auto-resume once flushed extent frees cache slot");
        assert_eq!(resumed.sealed_extent_id, ExtentId(1));
        assert_eq!(resumed.new_extent_id, ExtentId(2));
        assert!(!stream.has_deferred_successor());

        // Appends succeed immediately on extent 2.
        let (res, eid) = stream
            .try_append_active(Bytes::from_static(b"after-resume"), 1, 1000)
            .unwrap();
        assert_eq!(eid, ExtentId(2));
        assert_eq!(res.offset, Offset(2));
    }
}
