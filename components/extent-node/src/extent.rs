mod index;
mod read_and_seal;
#[cfg(test)]
mod tests;
mod write;

use std::alloc::{Layout, alloc, dealloc};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

pub use common::types::ENTRY_HEADER_SIZE;
use common::types::{Epoch, ExtentId, Offset};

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

/// Owns the raw heap allocation for an extent's arena buffer.
/// Wrapped in `Arc` so that `Bytes` slices keep the buffer alive
/// even after the `Extent` is dropped.
struct ArenaBuffer {
    ptr: NonNull<u8>,
    capacity: u32,
    layout: Layout,
}

// SAFETY: The raw allocation is exclusively managed by ArenaBuffer via Arc.
// No aliased mutable access is possible once shared.
unsafe impl Send for ArenaBuffer {}
unsafe impl Sync for ArenaBuffer {}

impl Drop for ArenaBuffer {
    fn drop(&mut self) {
        // SAFETY: ptr and layout were produced by alloc() in Extent::with_capacity_and_budget().
        unsafe {
            dealloc(self.ptr.as_ptr(), self.layout);
        }
    }
}

/// A reference-counted slice into an `ArenaBuffer`.
/// Implements `Deref<Target=[u8]>` so it can be passed to `Bytes::from_owner()`.
struct OwnedArenaSlice {
    _arena: Arc<ArenaBuffer>,
    ptr: *const u8,
    len: u32,
}

// SAFETY: The underlying memory is owned by Arc<ArenaBuffer> which is Send+Sync.
// The ptr/len describe an immutable view into that allocation.
unsafe impl Send for OwnedArenaSlice {}
unsafe impl Sync for OwnedArenaSlice {}

impl Deref for OwnedArenaSlice {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: ptr is valid for len bytes as long as _arena is alive,
        // and _arena is kept alive by the Arc clone in this struct.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len as usize) }
    }
}

impl AsRef<[u8]> for OwnedArenaSlice {
    fn as_ref(&self) -> &[u8] {
        self.deref()
    }
}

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
    max_bytes: AtomicU64,
}

impl ArenaBudget {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            reserved_bytes: AtomicU64::new(0),
            max_bytes: AtomicU64::new(max_bytes),
        }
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
        let mut cur = self.reserved_bytes.load(Ordering::Acquire);
        loop {
            let max = self.max_bytes.load(Ordering::Acquire);
            let next = cur.saturating_add(bytes);
            if max > 0 && next > max {
                return None;
            }
            match self.reserved_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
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

use self::index::SparseExtentIndex;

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

/// A lock-free extent backed by a pre-allocated contiguous memory arena.
///
/// # Memory Layout (Universal 16-Byte Entry Header)
///
/// ```text
///   ┌─────────────────────────────────────────────────────────────────────┐
///   │  buf: pre-allocated contiguous arena (configurable size)            │
///   │                                                                     │
///   │  [len|ts|span|payload][len|ts|span|payload][...][   free space   ]  │
///   │  ^                                         ^                        │
///   │  0                                   write_cursor                   │
///   └─────────────────────────────────────────────────────────────────────┘
/// ```
///
/// Each entry is stored as `[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`
/// (`ENTRY_HEADER_SIZE = 16`). This identical format is shared by `AppendBatch`,
/// `Extent` arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks.
pub struct Extent {
    pub id: ExtentId,

    pub start_offset: Offset,

    /// The epoch under which this extent was created (informational).
    /// Used by `report_extents` to filter extents by epoch during SM recovery.
    pub epoch: Epoch,

    /// Reference-counted arena buffer. Shared with any outstanding `Bytes`
    /// slices, so the memory is not freed until all readers are done.
    arena: Arc<ArenaBuffer>,

    /// Derived write pointer into the arena (for append writes).
    buf: *mut u8,

    /// Total capacity of the arena in bytes.
    capacity: u32,

    /// Byte position of the next free slot. Updated by the single active writer.
    write_cursor: AtomicU64,

    /// Number of stored entries appended. Updated by the single active writer.
    entry_count: AtomicU64,

    /// Committed logical end offset (exclusive): `start_offset + sum(offset_span)`.
    /// All offsets in `[start_offset, committed_offset)` are fully written and indexed.
    committed_offset: AtomicU64,

    /// Committed byte position: contiguous byte frontier.
    /// Byte offset up to which all entries are fully written.
    committed_bytes: AtomicU64,

    /// Sealed exclusive logical end offset for this extent.
    ///
    /// - `LIMIT_OPEN` (`u64::MAX`): extent is **not sealed**, appends proceed normally.
    /// - Any other value `L`: extent is **sealed** at exclusive logical offset `L`
    ///   (always on an exact entry boundary). Appends fitting within `[start_offset, L)`
    ///   are still accepted (late forwarded writes within the primary's committed range);
    ///   appends reaching or exceeding `L` are rejected with `ExtentSealed`.
    limit_offset: AtomicU64,

    /// Maximum entry timestamp observed across all committed entries (`0` when empty).
    max_timestamp_ms: AtomicU64,

    /// True as long as every committed entry's timestamp was monotonically non-decreasing.
    ts_monotonic: AtomicBool,

    /// 4 KiB byte-sparse dual index mapping logical offsets and per-span maximum
    /// timestamps to arena byte positions.
    index: SparseExtentIndex,

    /// Bitmap of extent lifecycle flags (AtomicU16).
    flags: AtomicU16,

    /// Serializes validation and mutation for Forward frames.
    replication_lock: Mutex<()>,

    /// Incremental CRC32 hasher.
    hasher: UnsafeCell<crc32fast::Hasher>,

    /// Finalized CRC32 checksum.
    finalized_crc32: AtomicU32,

    /// Primary's committed byte count received in `ForwardChecksum` (`u64::MAX` if unset).
    expected_committed_bytes: AtomicU64,

    /// Monotonic timestamp when this extent was marked flushed to S3 (set once).
    flushed_at: OnceLock<Instant>,

    /// Optional RAII reservation against the node-level [`ArenaBudget`].
    _budget_reservation: Option<ArenaReservation>,
}

// SAFETY: The raw write pointer `buf` is derived from Arc<ArenaBuffer> and only
// used for non-overlapping writes mediated by atomic cursors. The ArenaBuffer
// itself is Send+Sync, and all concurrent access is bounded by atomic cursors.
unsafe impl Send for Extent {}
unsafe impl Sync for Extent {}

impl Extent {
    /// Create a new active extent with the specified capacity in bytes.
    pub fn with_capacity(id: ExtentId, start_offset: Offset, capacity: u32, epoch: Epoch) -> Self {
        Self::with_capacity_and_budget(id, start_offset, capacity, epoch, None)
    }

    /// Create a new active extent backed by an optional RAII [`ArenaReservation`].
    pub fn with_capacity_and_budget(
        id: ExtentId,
        start_offset: Offset,
        capacity: u32,
        epoch: Epoch,
        reservation: Option<ArenaReservation>,
    ) -> Self {
        assert!(
            capacity >= MIN_ENTRY_SIZE,
            "extent capacity ({capacity}) must be >= MIN_ENTRY_SIZE ({MIN_ENTRY_SIZE})"
        );
        let layout = Layout::from_size_align(capacity as usize, 8).expect("invalid layout");
        // SAFETY: layout is valid and guaranteed non-zero by the assertion above.
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }

        let arena = Arc::new(ArenaBuffer {
            ptr: NonNull::new(ptr).unwrap(),
            capacity,
            layout,
        });
        let buf = arena.ptr.as_ptr();
        let index = SparseExtentIndex::new(capacity);

        Self {
            id,
            start_offset,
            epoch,
            arena,
            buf,
            capacity,
            write_cursor: AtomicU64::new(0),
            entry_count: AtomicU64::new(0),
            committed_offset: AtomicU64::new(start_offset.0),
            committed_bytes: AtomicU64::new(0),
            limit_offset: AtomicU64::new(LIMIT_OPEN),
            max_timestamp_ms: AtomicU64::new(0),
            ts_monotonic: AtomicBool::new(true),
            index,
            flags: AtomicU16::new(FLAG_INIT_FORWARD),
            replication_lock: Mutex::new(()),
            hasher: UnsafeCell::new(crc32fast::Hasher::new()),
            finalized_crc32: AtomicU32::new(0),
            expected_committed_bytes: AtomicU64::new(u64::MAX),
            flushed_at: OnceLock::new(),
            _budget_reservation: reservation,
        }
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

    /// Whether this extent's arena buffer has no outstanding reader references
    /// and can be safely recycled.
    pub fn can_recycle(&self) -> bool {
        Arc::strong_count(&self.arena) == 1
    }

    /// Reset this extent for reuse with a new identity. O(1) cost — only
    /// resets atomics and the CRC32 hasher; arena and sparse index memory are reused
    /// as-is (stale entries beyond `index.len` are never read).
    pub fn reset(&mut self, id: ExtentId, start_offset: Offset, epoch: Epoch) {
        self.id = id;
        self.start_offset = start_offset;
        self.epoch = epoch;
        self.write_cursor.store(0, Ordering::Relaxed);
        self.entry_count.store(0, Ordering::Relaxed);
        self.committed_offset
            .store(start_offset.0, Ordering::Relaxed);
        self.committed_bytes.store(0, Ordering::Relaxed);
        self.limit_offset.store(LIMIT_OPEN, Ordering::Relaxed);
        self.max_timestamp_ms.store(0, Ordering::Relaxed);
        self.ts_monotonic.store(true, Ordering::Relaxed);
        self.index.reset();
        self.flags.store(FLAG_INIT_FORWARD, Ordering::Relaxed);
        self.finalized_crc32.store(0, Ordering::Relaxed);
        self.expected_committed_bytes
            .store(u64::MAX, Ordering::Relaxed);
        self.flushed_at = OnceLock::new();
        // SAFETY: exclusive access via &mut self — no concurrent readers/writers.
        unsafe {
            *self.hasher.get() = crc32fast::Hasher::new();
        }
    }
}

impl std::fmt::Debug for Extent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extent")
            .field("id", &self.id)
            .field("start_offset", &self.start_offset)
            .field("epoch", &self.epoch)
            .field("capacity", &self.capacity)
            .field("write_cursor", &self.write_cursor.load(Ordering::Relaxed))
            .field("entry_count", &self.entry_count.load(Ordering::Relaxed))
            .field(
                "committed_offset",
                &self.committed_offset.load(Ordering::Relaxed),
            )
            .field(
                "committed_bytes",
                &self.committed_bytes.load(Ordering::Relaxed),
            )
            .field("limit_offset", &self.limit_offset.load(Ordering::Relaxed))
            .finish()
    }
}
