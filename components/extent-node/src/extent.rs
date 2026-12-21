mod arena;
mod index;
mod read_and_seal;
mod replicate;
#[cfg(test)]
mod tests;
mod write;

use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use arc_swap::ArcSwapOption;
use bytes::Bytes;
pub use common::types::ENTRY_HEADER_SIZE;
use common::types::{Epoch, ExtentId, Offset};

use self::arena::{ArenaShared, ArenaWriter};
use self::index::SparseExtentIndex;

/// Byte interval between sparse anchors in [`SparseExtentIndex`] (4 KiB, matching
/// Apache Kafka's default `log.index.interval.bytes`).
///
/// Caps a 256 MiB extent at `65,537` sparse anchors (1 MiB total for both offset
/// and timestamp indices) and an 8 MiB extent at `2,049` anchors (32 KiB total).
pub const INDEX_INTERVAL_BYTES: u32 = 4096;

/// Sentinel value for `limit_offset`: extent is not sealed.
const LIMIT_OPEN: u64 = u64::MAX;

/// Minimum entry size in bytes: 16-byte universal header + 0-byte payload.
const MIN_ENTRY_SIZE: u32 = ENTRY_HEADER_SIZE as u32;

/// Forward-flags bitmap: checked inline during `send_forward()`
/// to guarantee ordering relative to Forward frames.
pub const FLAG_INIT_FORWARD: u16 = 0x01;

/// ForwardChecksum has been received from primary (secondary side).
/// Used by `try_verify_checksum()` to know when to compare.
const FLAG_CHECKSUM_RECEIVED: u16 = 0x02;

/// Extent has been flushed to S3 and is eligible for memory eviction.
/// Set by Primary locally after upload, and by Secondaries on ForwardFlushed.
pub const FLAG_FLUSHED: u16 = 0x04;

/// Extent was sealed on the Primary during SM Phase 1 (`SealExtentNodePrepare`)
/// and is awaiting Phase 2 (`SealExtentNodeCommit`) to enqueue its S3 flush
/// with SM's authoritative committed `end_offset`.
const FLAG_SEAL_FLUSH_PENDING: u16 = 0x08;

/// Secondary CRC32 checksum verification failed — this replica's extent data
/// is corrupted and must never be served to readers or uploaded to S3.
const FLAG_CORRUPT: u16 = 0x10;

/// Autonomous seal has reached write quorum (`Primary + RF/2 Secondaries`), or
/// the extent was sealed under RF=1 / SM-committed seal.
pub const FLAG_QUORUM_SEALED: u16 = 0x20;

/// Stream Manager has acknowledged `UpdateExtentSealed` for this extent (or
/// standalone / SM-directed commit/flush), allowing S3 flush to proceed.
pub const FLAG_SM_SEAL_ACKED: u16 = 0x40;

/// Primary S3 upload has been authoritatively authorized at this extent's
/// current sealed range (via `UpdateExtentAck { epoch_active: true }`,
/// standalone `complete_quorum_seal`, or Phase 2 `SealExtentNodeCommit`),
/// allowing `reconcile_unflushed_extents()` to retry dropped `flush_tx` sends
/// even after the epoch is sealed or Primary role moves (`CARBON-005`).
pub const FLAG_FLUSH_AUTHORIZED: u16 = 0x80;

/// Extent was owned by a standalone (`RF = 1`) Primary when sealed during SM
/// Phase 1 (`SealExtentNodePrepare`), preserving standalone RF=1 shutdown
/// durability even if a newer epoch is subsequently registered on this node.
const FLAG_STANDALONE_PRIMARY: u16 = 0x0100;

/// Result of a single-entry append: base logical offset, offset span, byte
/// position within the arena, and stored timestamp (`LogAppendTime` or `CreateTime`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Base logical offset assigned to this entry.
    pub offset: Offset,
    /// Number of logical offsets spanned by this entry (always 1-based `>= 1`).
    pub offset_span: u32,
    /// Byte position from the beginning of the arena where this entry starts.
    /// Stored as `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`.
    pub byte_pos: u64,
    /// Entry timestamp (Unix epoch milliseconds).
    pub timestamp_ms: u64,
}

/// Result of a batched multi-entry append into an active [`Extent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendBatchExtentResult {
    /// First logical offset assigned to the batch.
    pub base_offset: Offset,
    /// Number of entries written.
    pub entry_count: u32,
    /// Sum of `offset_span` across all entries in the batch.
    pub offset_span: u32,
    /// Starting arena byte position of the batch.
    pub byte_pos: u64,
    /// Exclusive ending arena byte position of the batch.
    pub end_byte_pos: u64,
    /// Maximum entry timestamp observed in the batch (used for `AppendBatchAck` / floor tracking).
    pub max_timestamp_ms: u64,
}

/// Lock-free atomic node-level arena capacity budget (`0` = unlimited).
///
/// Every `Extent` allocation (active Primary, Secondary, autonomous rollover,
/// or background standby pool) reserves capacity atomically via
/// [`ArenaBudget::try_reserve`] before allocating. Dropping an [`Extent`] (or
/// an unused [`ArenaReservation`]) releases the reservation automatically.
pub struct ArenaBudget {
    reserved_bytes: AtomicU64,
    minimum_windows: AtomicU64,
    peer_growth: arc_swap::ArcSwap<std::collections::HashMap<String, u32>>,
    max_bytes: AtomicU64,
    suppress_spares: AtomicBool,
    reclaim_requested: AtomicBool,
    pub(crate) demand_denials: AtomicU64,
    pub(crate) standby_denials: AtomicU64,
}

impl ArenaBudget {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            reserved_bytes: AtomicU64::new(0),
            minimum_windows: AtomicU64::new(0),
            peer_growth: Default::default(),
            max_bytes: AtomicU64::new(max_bytes),
            suppress_spares: AtomicBool::new(false),
            reclaim_requested: AtomicBool::new(false),
            demand_denials: AtomicU64::new(0),
            standby_denials: AtomicU64::new(0),
        }
    }

    pub(crate) fn minimum_windows(&self) -> u64 {
        self.minimum_windows.load(Ordering::Acquire)
    }

    /// Planning only. Real bytes are charged separately, when a writer is allocated.
    pub(crate) fn admit(self: &Arc<Self>, bytes: u64) -> Option<MemoryWindow> {
        let max = self.max_bytes();
        let mut used = self.minimum_windows();
        loop {
            let total = used.checked_add(bytes)?;
            if max != 0 && total > max {
                return None;
            }
            match self.minimum_windows.compare_exchange_weak(
                used,
                total,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => used = actual,
            }
        }
        Some(MemoryWindow {
            budget: Arc::clone(self),
            bytes,
        })
    }

    pub(crate) fn update_peer_growth(&self, hints: std::collections::HashMap<String, u32>) {
        self.peer_growth.store(Arc::new(hints));
    }

    pub(crate) fn growth_limit(&self, peers: &[String]) -> u32 {
        let local = common::types::ArenaReport {
            limit: self.max_bytes(),
            windows: self.minimum_windows(),
        };
        let hints = self.peer_growth.load();
        peers
            .iter()
            .filter_map(|addr| hints.get(addr))
            .copied()
            .fold(local.multiplier(), u32::min)
    }

    pub fn set_max_bytes(&self, max_bytes: u64) {
        self.max_bytes.store(max_bytes, Ordering::Release);
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes.load(Ordering::Acquire)
    }

    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes.load(Ordering::Acquire)
    }

    /// Atomically reserve `bytes` against the budget.
    ///
    /// When `max_bytes == 0` (unlimited), always succeeds while still tracking
    /// `reserved_bytes` accurately. Returns `None` if `reserved + bytes > max_bytes`.
    pub fn try_reserve(self: &Arc<Self>, bytes: u64) -> Option<ArenaReservation> {
        self.reserve(bytes, false)
    }

    pub(crate) fn try_reserve_standby(self: &Arc<Self>, bytes: u64) -> Option<ArenaReservation> {
        self.reserve(bytes, true)
    }

    pub(crate) fn at_pressure(&self, percent: u64) -> bool {
        let max = self.max_bytes();
        max != 0 && u128::from(self.reserved_bytes()) * 100 >= u128::from(max) * u128::from(percent)
    }

    pub(crate) fn take_reclaim_request(&self) -> bool {
        self.reclaim_requested.swap(false, Ordering::AcqRel) || self.at_pressure(85)
    }

    fn reserve(self: &Arc<Self>, bytes: u64, standby: bool) -> Option<ArenaReservation> {
        let mut cur = self.reserved_bytes.load(Ordering::Acquire);
        loop {
            let max = self.max_bytes();
            let next = cur.checked_add(bytes)?;
            let mut resumed_spares = false;
            if standby && max != 0 {
                // Check the projected total on every CAS retry. Concurrent warmups
                // must not consume the headroom reserved for demand allocations.
                let paused = self.suppress_spares.load(Ordering::Acquire);
                if next > max - max.div_ceil(4)
                    || (paused && u128::from(cur) * 100 >= u128::from(max) * 65)
                {
                    self.suppress_spares.store(true, Ordering::Release);
                    self.standby_denials.fetch_add(1, Ordering::Relaxed);
                    return None;
                }
                resumed_spares = paused;
            }
            if max > 0 && next > max {
                self.demand_denials.fetch_add(1, Ordering::Relaxed);
                self.reclaim_requested.store(true, Ordering::Release);
                return None;
            }
            match self.reserved_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if resumed_spares {
                        self.suppress_spares.store(false, Ordering::Release);
                    }
                    return Some(ArenaReservation {
                        budget: Arc::clone(self),
                        bytes,
                    });
                }
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Owned by the registered writer state, not by individual extents or epochs.
pub(crate) struct MemoryWindow {
    budget: Arc<ArenaBudget>,
    pub(crate) bytes: u64,
}

impl Drop for MemoryWindow {
    fn drop(&mut self) {
        self.budget
            .minimum_windows
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// RAII arena capacity reservation against an [`ArenaBudget`].
pub struct ArenaReservation {
    budget: Arc<ArenaBudget>,
    bytes: u64,
}

impl Drop for ArenaReservation {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget
                .reserved_bytes
                .fetch_sub(self.bytes, Ordering::Release);
        }
    }
}

/// Decode a 16-byte universal entry header `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE]`.
#[inline(always)]
pub fn decode_entry_header(header: &[u8]) -> (usize, u64, u32) {
    debug_assert!(header.len() >= ENTRY_HEADER_SIZE);
    let payload_len = u32::from_be_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let timestamp_ms = u64::from_be_bytes([
        header[4], header[5], header[6], header[7], header[8], header[9], header[10], header[11],
    ]);
    let offset_span = u32::from_be_bytes([header[12], header[13], header[14], header[15]]);
    (payload_len, timestamp_ms, offset_span)
}

/// Encode a 16-byte universal entry header `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE]`.
#[inline(always)]
pub fn encode_entry_header(
    payload_len: u32,
    timestamp_ms: u64,
    offset_span: u32,
) -> [u8; ENTRY_HEADER_SIZE] {
    let mut header = [0u8; ENTRY_HEADER_SIZE];
    header[0..4].copy_from_slice(&payload_len.to_be_bytes());
    header[4..12].copy_from_slice(&timestamp_ms.to_be_bytes());
    header[12..16].copy_from_slice(&offset_span.to_be_bytes());
    header
}

/// A lock-free-read extent backed by a pre-allocated contiguous memory arena.
///
/// # Memory Layout (Universal 16-Byte Entry Header)
/// Shared lock-free state of an extent backed by a pre-allocated contiguous
/// demand-paged memory arena (`Send + Sync`, zero `Mutex`).
///
/// # Memory Layout (Universal 16-Byte Entry Header)
///
/// ```text
///   ┌─────────────────────────────────────────────────────────────────────┐
///   │  arena: pre-allocated contiguous buffer (configurable size)         │
///   │                                                                     │
///   │  [len|ts|span|payload][len|ts|span|payload][...][   free space   ]  │
///   │  ^                                         ^                        │
///   │  0                                   committed_bytes                │
///   └─────────────────────────────────────────────────────────────────────┘
/// ```
///
/// Each entry is stored as `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`
/// (`ENTRY_HEADER_SIZE = 16`). This identical format is shared by `AppendBatch`,
/// `Extent` arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks.
///
/// # Structural API Split (Zero `Mutex`)
///
/// - [`Extent`] (`Clone + Send + Sync`): lock-free read-only handle + atomic
///   lifecycle flags. Readers never block writers and never touch a `Mutex`.
/// - [`ExtentWriter`] (`Send`, **`!Sync`**, **`!Clone`**): unique exclusive
///   writer owning the incremental `crc32fast::Hasher` and arena tail cursor.
///   All mutating, primary-seal, checksum-verification, and recycling operations
///   require `&mut ExtentWriter`, enforcing single-writer exclusivity at compile time.
pub struct ExtentShared {
    pub id: ExtentId,

    pub start_offset: Offset,

    /// The epoch under which this extent was created (informational).
    /// Used by `report_extents` to filter extents by epoch during SM recovery.
    pub epoch: Epoch,

    /// Encapsulated demand-paged arena buffer and `committed_bytes` frontier.
    arena: ArenaShared,

    /// Total capacity of the arena in bytes.
    capacity: u32,

    /// Number of stored entries appended. Updated exclusively by [`ExtentWriter`].
    entry_count: AtomicU64,

    /// Committed logical end offset (exclusive): `start_offset + sum(offset_span)`.
    /// All offsets in `[start_offset, committed_offset)` are fully written and indexed.
    committed_offset: AtomicU64,

    /// Sealed exclusive logical end offset for this extent.
    ///
    /// - `LIMIT_OPEN` (`u64::MAX`): extent is **not sealed**, appends proceed normally.
    /// - Any other value `L`: extent is **sealed** at exclusive logical offset `L`
    ///   (always on an exact entry boundary). Appends fitting within `[start_offset, L)`
    ///   are still accepted (late forwarded writes within the primary's committed range);
    ///   appends reaching or exceeding `L` are rejected with `ExtentImmutable`.
    limit_offset: AtomicU64,

    /// Maximum entry timestamp observed across all committed entries (`0` when empty).
    max_timestamp_ms: AtomicU64,

    /// True as long as every committed entry's timestamp was monotonically non-decreasing.
    ts_monotonic: AtomicBool,

    /// 4 KiB byte-sparse dual index mapping logical offsets and per-span maximum
    /// timestamps to arena byte positions.
    index: SparseExtentIndex,

    /// Bitmap of extent lifecycle flags (`AtomicU16`).
    flags: AtomicU16,

    /// Finalized CRC32 checksum.
    finalized_crc32: AtomicU32,

    /// Primary's committed byte count received in `ForwardChecksum` (`u64::MAX` if unset).
    expected_committed_bytes: AtomicU64,

    /// Monotonic timestamp when this extent was marked flushed to S3 (set once).
    flushed_at: OnceLock<Instant>,

    /// Cached idempotent producer state snapshot captured by the single writer
    /// at seal time so `complete_quorum_seal`, `reconcile_unflushed_extents`,
    /// `s3_flusher`, and shutdown never need to lock `ProducerStateTable`.
    sealed_producer_state: ArcSwapOption<SealedProducerState>,

    /// Optional RAII reservation against the node-level [`ArenaBudget`].
    _budget_reservation: Option<ArenaReservation>,
}

/// Cached producer state snapshot captured for a sealed extent at `end_offset`.
#[derive(Debug, Clone)]
pub(crate) struct SealedProducerState {
    pub end_offset: u64,
    pub snapshot: Option<Bytes>,
}

/// Lock-free, read-only handle to an extent (`Clone + Send + Sync`, zero `Mutex`).
///
/// Dereferences to [`ExtentShared`] so callers can access `id`, `start_offset`,
/// `epoch`, and all read / atomic-flag methods directly.
#[derive(Clone)]
pub struct Extent {
    shared: Arc<ExtentShared>,
}

impl Deref for Extent {
    type Target = ExtentShared;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.shared
    }
}

/// Unique exclusive writer handle for an extent (`Send`, **`!Sync`**, **`!Clone`**).
///
/// Owns the incremental `crc32fast::Hasher` and arena tail write frontier directly
/// with **zero `Mutex` overhead**. Dereferences to [`Extent`] for read/getter access.
pub struct ExtentWriter {
    reader: Extent,
    arena_writer: ArenaWriter,
    /// Cached committed entry count (mirrors `ExtentShared::entry_count`).
    entry_count: u64,
    /// Cached committed exclusive logical offset (mirrors `ExtentShared::committed_offset`).
    committed_offset: u64,
    /// Cached max entry timestamp observed (mirrors `ExtentShared::max_timestamp_ms`).
    max_timestamp_ms: u64,
    /// Cached monotonicity flag (mirrors `ExtentShared::ts_monotonic`).
    ts_monotonic: bool,
    /// Cached sparse index length (mirrors `SparseExtentIndex::len`).
    idx_len: usize,
    /// Byte offset of the last inserted sparse index anchor (writer-only).
    idx_last_bp: u32,
    /// Cached per-span max timestamp of the current tail sparse span.
    idx_tail_max: u64,
}

impl Deref for ExtentWriter {
    type Target = Extent;

    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.reader
    }
}

impl ExtentWriter {
    /// Create a new active extent writer with the specified capacity in bytes.
    pub fn with_capacity(id: ExtentId, start_offset: Offset, capacity: u32, epoch: Epoch) -> Self {
        Self::with_capacity_and_budget(id, start_offset, capacity, epoch, None)
    }

    /// Create a new active extent writer backed by an optional RAII [`ArenaReservation`].
    pub fn with_capacity_and_budget(
        id: ExtentId,
        start_offset: Offset,
        capacity: u32,
        epoch: Epoch,
        reservation: Option<ArenaReservation>,
    ) -> Self {
        let (arena, arena_writer) = ArenaShared::allocate(capacity);
        let index = SparseExtentIndex::new(capacity);

        let shared = Arc::new(ExtentShared {
            id,
            start_offset,
            epoch,
            arena,
            capacity,
            entry_count: AtomicU64::new(0),
            committed_offset: AtomicU64::new(start_offset.0),
            limit_offset: AtomicU64::new(LIMIT_OPEN),
            max_timestamp_ms: AtomicU64::new(0),
            ts_monotonic: AtomicBool::new(true),
            index,
            flags: AtomicU16::new(FLAG_INIT_FORWARD),
            finalized_crc32: AtomicU32::new(0),
            expected_committed_bytes: AtomicU64::new(u64::MAX),
            flushed_at: OnceLock::new(),
            sealed_producer_state: ArcSwapOption::empty(),
            _budget_reservation: reservation,
        });

        Self {
            reader: Extent { shared },
            arena_writer,
            entry_count: 0,
            committed_offset: start_offset.0,
            max_timestamp_ms: 0,
            ts_monotonic: true,
            idx_len: 0,
            idx_last_bp: 0,
            idx_tail_max: 0,
        }
    }

    /// Clone a lock-free read-only [`Extent`] handle backed by the same arena.
    #[inline]
    pub fn reader(&self) -> Extent {
        self.reader.clone()
    }

    /// Whether this extent has no outstanding external [`Extent`] reader clones
    /// AND no outstanding reader `Bytes` references, so its arena can be safely
    /// recycled. Uses `Arc::get_mut` (`Acquire` fence) on both `ExtentShared` and
    /// `ArenaBuffer` to synchronize with the last dropping reader.
    pub fn can_recycle(&mut self) -> bool {
        Arc::get_mut(&mut self.reader.shared).is_some_and(|shared| shared.arena.can_recycle())
    }

    /// Reset this extent for reuse with a new identity. O(1) cost — only resets
    /// atomics and the owned CRC32 hasher; arena and sparse index memory are reused
    /// as-is (stale entries beyond `index.len` are never read).
    ///
    /// # Panics
    ///
    /// Panics if any external [`Extent`] reader clone or [`bytes::Bytes`] slice
    /// still references this extent or its arena buffer.
    pub fn reset(&mut self, id: ExtentId, start_offset: Offset, epoch: Epoch) {
        let shared = Arc::get_mut(&mut self.reader.shared)
            .expect("cannot reset Extent while outstanding Extent reader handles still exist");
        shared.arena.reset();
        shared.id = id;
        shared.start_offset = start_offset;
        shared.epoch = epoch;
        shared.entry_count.store(0, Ordering::Relaxed);
        shared
            .committed_offset
            .store(start_offset.0, Ordering::Relaxed);
        shared.limit_offset.store(LIMIT_OPEN, Ordering::Relaxed);
        shared.max_timestamp_ms.store(0, Ordering::Relaxed);
        shared.ts_monotonic.store(true, Ordering::Relaxed);
        shared.index.reset();
        shared.flags.store(FLAG_INIT_FORWARD, Ordering::Relaxed);
        shared.finalized_crc32.store(0, Ordering::Relaxed);
        shared
            .expected_committed_bytes
            .store(u64::MAX, Ordering::Relaxed);
        shared.flushed_at = OnceLock::new();
        shared.sealed_producer_state.store(None);
        self.arena_writer.reset();
        self.entry_count = 0;
        self.committed_offset = start_offset.0;
        self.max_timestamp_ms = 0;
        self.ts_monotonic = true;
        self.idx_len = 0;
        self.idx_last_bp = 0;
        self.idx_tail_max = 0;
    }
}

impl Extent {
    /// Admission must not consume the one-shot marker on a failed reservation.
    pub(crate) fn needs_init_forward(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_INIT_FORWARD != 0
    }

    /// Atomically check and clear the `FLAG_INIT_FORWARD` bit.
    /// Returns `true` if the flag was set (i.e., caller should prepend ForwardInitExtent).
    pub fn take_init_forward(&self) -> bool {
        self.flags.fetch_and(!FLAG_INIT_FORWARD, Ordering::AcqRel) & FLAG_INIT_FORWARD != 0
    }

    /// Clear the `FLAG_INIT_FORWARD` bit unconditionally (used when SM has
    /// already eagerly registered the initial epoch extent on all Secondaries).
    pub fn clear_init_forward(&self) {
        self.flags.fetch_and(!FLAG_INIT_FORWARD, Ordering::AcqRel);
    }

    /// Mark that this sealed extent's range has reached write quorum.
    pub fn mark_quorum_sealed(&self) {
        self.flags.fetch_or(FLAG_QUORUM_SEALED, Ordering::Release);
    }

    /// Whether this sealed extent's range has reached write quorum.
    pub fn is_quorum_sealed(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_QUORUM_SEALED != 0
    }

    /// Mark that Stream Manager has acknowledged `UpdateExtentSealed` (or
    /// directed the flush directly via Commit / DR `FlushExtent`).
    pub fn mark_sm_seal_acked(&self) {
        self.flags.fetch_or(FLAG_SM_SEAL_ACKED, Ordering::Release);
    }

    /// Whether Stream Manager has acknowledged `UpdateExtentSealed` for this extent.
    pub fn is_sm_seal_acked(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_SM_SEAL_ACKED != 0
    }

    /// Mark that S3 upload is authoritatively authorized for this Primary extent.
    pub fn mark_flush_authorized(&self) {
        self.flags
            .fetch_or(FLAG_FLUSH_AUTHORIZED, Ordering::Release);
    }

    /// Whether S3 upload is authoritatively authorized for this Primary extent.
    pub fn is_flush_authorized(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_FLUSH_AUTHORIZED != 0
    }

    /// Mark this extent as flushed to S3 (eligible for memory eviction).
    pub fn mark_flushed(&self) {
        let _ = self.flushed_at.set(Instant::now());
        self.flags.fetch_or(FLAG_FLUSHED, Ordering::Release);
    }

    /// Test helper: mark this extent as flushed with a specific timestamp.
    #[cfg(test)]
    pub fn mark_flushed_at(&self, at: Instant) {
        let _ = self.flushed_at.set(at);
        self.flags.fetch_or(FLAG_FLUSHED, Ordering::Release);
    }

    /// Whether this extent has been flushed to S3.
    pub fn is_flushed(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_FLUSHED != 0
    }

    /// Mark that this Primary extent was sealed in SM Phase 1 (`Prepare`) and
    /// should enqueue its S3 flush when Phase 2 (`Commit`) delivers SM's
    /// authoritative committed `end_offset`.
    pub fn mark_seal_flush_pending(&self) {
        self.flags
            .fetch_or(FLAG_SEAL_FLUSH_PENDING, Ordering::Release);
    }

    /// Atomically take the `FLAG_SEAL_FLUSH_PENDING` marker (returns `true` once).
    pub fn take_seal_flush_pending(&self) -> bool {
        self.flags
            .fetch_and(!FLAG_SEAL_FLUSH_PENDING, Ordering::AcqRel)
            & FLAG_SEAL_FLUSH_PENDING
            != 0
    }

    /// Whether this extent is waiting for SM Phase 2 (`SealExtentNodeCommit`) to
    /// deliver the authoritative `end_offset` and enqueue its S3 flush.
    pub fn is_seal_flush_pending(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_SEAL_FLUSH_PENDING != 0
    }

    /// Record that this extent was owned by a standalone (`RF = 1`) Primary when
    /// sealed in Phase 1, so graceful shutdown can safely promote it even if a
    /// newer epoch is later registered on this node (R2-2).
    pub fn mark_standalone_primary(&self) {
        self.flags
            .fetch_or(FLAG_STANDALONE_PRIMARY, Ordering::Release);
    }

    /// Whether this extent was marked as owned by a standalone (`RF = 1`) Primary.
    pub fn is_standalone_primary(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_STANDALONE_PRIMARY != 0
    }

    /// Mark this extent as corrupted after a Secondary CRC32 verification mismatch.
    pub fn mark_corrupt(&self) {
        self.flags.fetch_or(FLAG_CORRUPT, Ordering::Release);
    }

    /// Whether this extent failed CRC32 verification and is marked corrupted.
    pub fn is_corrupt(&self) -> bool {
        self.flags.load(Ordering::Acquire) & FLAG_CORRUPT != 0
    }

    /// Timestamp when this extent was marked flushed to S3, if flushed.
    pub fn flushed_at(&self) -> Option<Instant> {
        self.flushed_at.get().copied()
    }

    /// Cache the producer state snapshot captured by the single writer when
    /// sealing this extent at `end_offset`.
    pub(crate) fn set_sealed_producer_state(&self, end_offset: u64, snapshot: Option<Bytes>) {
        self.sealed_producer_state
            .store(Some(Arc::new(SealedProducerState {
                end_offset,
                snapshot,
            })));
    }

    /// Return the cached sealed producer state snapshot if one was recorded at
    /// `expected_end_offset`.
    pub(crate) fn sealed_producer_state_at(
        &self,
        expected_end_offset: u64,
    ) -> Option<Option<Bytes>> {
        let guard = self.sealed_producer_state.load();
        guard
            .as_ref()
            .filter(|entry| entry.end_offset == expected_end_offset)
            .map(|entry| entry.snapshot.clone())
    }
}

impl std::fmt::Debug for Extent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extent")
            .field("id", &self.id)
            .field("start_offset", &self.start_offset)
            .field("epoch", &self.epoch)
            .field("capacity", &self.capacity)
            .field("entry_count", &self.entry_count.load(Ordering::Relaxed))
            .field(
                "committed_offset",
                &self.committed_offset.load(Ordering::Relaxed),
            )
            .field(
                "committed_bytes",
                &self.arena.committed_bytes(Ordering::Relaxed),
            )
            .field("limit_offset", &self.limit_offset.load(Ordering::Relaxed))
            .finish()
    }
}

impl std::fmt::Debug for ExtentWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtentWriter")
            .field("extent", &self.reader)
            .finish()
    }
}
