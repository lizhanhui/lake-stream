use std::alloc::{Layout, alloc, dealloc};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use bytes::Bytes;
use common::errors::{
    ExtentFullSnafu, ExtentSealedSnafu, InternalSnafu, InvalidFrameSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu, StorageError,
};
pub use common::types::ENTRY_HEADER_SIZE;
use common::types::{Epoch, ExtentId, ExtentState, Offset, StreamRecord, TimestampType};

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

#[inline]
fn pack_offset_entry(rel_offset: u32, byte_pos: u32) -> u64 {
    ((rel_offset as u64) << 32) | (byte_pos as u64)
}

#[inline]
fn unpack_offset_entry(packed: u64) -> (u32, u32) {
    ((packed >> 32) as u32, packed as u32)
}

#[inline]
fn zeroed_atomic_u64_pair_slice(len: usize) -> Box<[(AtomicU64, AtomicU64)]> {
    const {
        assert!(std::mem::size_of::<(AtomicU64, AtomicU64)>() == std::mem::size_of::<[u64; 2]>());
        assert!(std::mem::align_of::<(AtomicU64, AtomicU64)>() == std::mem::align_of::<[u64; 2]>());
    }
    let raw = vec![[0u64; 2]; len].into_boxed_slice();
    // SAFETY: `(AtomicU64, AtomicU64)` has identical size, alignment, and bit validity to `[u64; 2]`.
    unsafe { Box::from_raw(Box::into_raw(raw) as *mut [(AtomicU64, AtomicU64)]) }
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

/// Heap-allocated, lock-free 4 KiB byte-sparse dual index backing an [`Extent`].
///
/// Mirrors Apache Kafka's `.index` / `.timeindex` and Lake Stream's S3 SST
/// dual sparse indices:
/// - `offset_index[k]` packs `(rel_offset: u32) << 32 | (byte_pos: u32)` for
///   the first entry starting sparse span `k` (spaced by `>= 4 KiB` of arena bytes).
/// - `time_index[k]` stores the **per-span maximum timestamp** of entries starting
///   inside span `k`, supporting both monotonic `LogAppendTime` and out-of-order
///   `CreateTime` timestamp lookups lock-free while scanning at most 2 spans (`<= 8 KiB`)
///   and never suffering prefix-max inflation from earlier spans.
struct SparseExtentIndex {
    /// Interleaved `(packed_offset_entry, span_max_ts)` pairs so every 4 KiB anchor
    /// update touches a single cache line and a single TLB entry instead of two
    /// 512 KiB-apart arrays.
    entries: Box<[(AtomicU64, AtomicU64)]>,
    len: AtomicU32,
    last_byte_pos: AtomicU32,
}

impl SparseExtentIndex {
    fn new(extent_capacity: u32) -> Self {
        let slots = (extent_capacity as usize).div_ceil(INDEX_INTERVAL_BYTES as usize) + 1;
        Self {
            entries: zeroed_atomic_u64_pair_slice(slots),
            len: AtomicU32::new(0),
            last_byte_pos: AtomicU32::new(0),
        }
    }

    /// O(1) reset for extent pool recycling (1 ns, zero `memset`).
    #[inline]
    fn reset(&self) {
        self.len.store(0, Ordering::Relaxed);
        self.last_byte_pos.store(0, Ordering::Relaxed);
    }

    #[inline]
    fn len(&self) -> usize {
        self.len.load(Ordering::Acquire) as usize
    }

    #[cfg(test)]
    #[inline]
    fn capacity(&self) -> usize {
        self.entries.len()
    }

    /// Record a committed entry into the sparse index (single-writer only).
    ///
    /// Inserts a new anchor when `len == 0` or `byte_pos - last_byte_pos >= 4096`,
    /// otherwise updates the current tail span's per-span maximum `entries[len - 1].1`.
    #[inline]
    fn record_entry(&self, rel_offset: u32, byte_pos: u32, timestamp_ms: u64) {
        let len = self.len.load(Ordering::Relaxed) as usize;
        if len == 0
            || byte_pos.saturating_sub(self.last_byte_pos.load(Ordering::Relaxed))
                >= INDEX_INTERVAL_BYTES
        {
            debug_assert!(len < self.entries.len());
            self.entries[len]
                .0
                .store(pack_offset_entry(rel_offset, byte_pos), Ordering::Relaxed);
            self.entries[len].1.store(timestamp_ms, Ordering::Relaxed);
            self.last_byte_pos.store(byte_pos, Ordering::Relaxed);
            self.len.store((len + 1) as u32, Ordering::Release);
        } else {
            let prev = self.entries[len - 1].1.load(Ordering::Relaxed);
            if timestamp_ms > prev {
                self.entries[len - 1]
                    .1
                    .store(timestamp_ms, Ordering::Release);
            }
        }
    }

    /// Begin a register-cached batch update of the sparse index (single-writer only).
    /// Returns `(len, last_byte_pos, tail_span_max_ts)`.
    #[inline(always)]
    fn begin_batch(&self) -> (usize, u32, u64) {
        let len = self.len.load(Ordering::Relaxed) as usize;
        let last_bp = self.last_byte_pos.load(Ordering::Relaxed);
        let tail_max = if len > 0 {
            self.entries[len - 1].1.load(Ordering::Relaxed)
        } else {
            0
        };
        (len, last_bp, tail_max)
    }

    /// Record one entry into a register-cached batch update (single-writer only).
    /// Defers the `len` `Release` publish until [`Self::commit_batch`].
    #[inline(always)]
    fn record_entry_batched(
        &self,
        len: &mut usize,
        last_bp: &mut u32,
        tail_max: &mut u64,
        rel_offset: u32,
        byte_pos: u32,
        timestamp_ms: u64,
    ) {
        if *len == 0 || byte_pos.saturating_sub(*last_bp) >= INDEX_INTERVAL_BYTES {
            debug_assert!(*len < self.entries.len());
            self.entries[*len]
                .0
                .store(pack_offset_entry(rel_offset, byte_pos), Ordering::Relaxed);
            self.entries[*len].1.store(timestamp_ms, Ordering::Relaxed);
            *last_bp = byte_pos;
            *tail_max = timestamp_ms;
            *len += 1;
        } else if timestamp_ms > *tail_max {
            *tail_max = timestamp_ms;
            self.entries[*len - 1]
                .1
                .store(timestamp_ms, Ordering::Relaxed);
        }
    }

    /// Publish all entries recorded via [`Self::record_entry_batched`] with a single
    /// `Release` store on `len` (plus `committed_offset` `Release` in caller).
    #[inline(always)]
    fn commit_batch(&self, orig_len: usize, new_len: usize, last_bp: u32) {
        if new_len != orig_len {
            self.last_byte_pos.store(last_bp, Ordering::Relaxed);
            self.len.store(new_len as u32, Ordering::Release);
        }
    }

    #[inline]
    fn offset_entry(&self, idx: usize) -> (u32, u32) {
        unpack_offset_entry(self.entries[idx].0.load(Ordering::Acquire))
    }

    #[inline]
    fn time_entry(&self, idx: usize) -> u64 {
        self.entries[idx].1.load(Ordering::Acquire)
    }

    /// Binary-search `0..idx_len` for the last anchor `k` whose `rel_offset <= target_rel`.
    #[inline]
    fn floor_span(&self, target_rel: u32, idx_len: usize) -> Option<usize> {
        if idx_len == 0 {
            return None;
        }
        // Standard upper-bound binary search: first index with anchor_rel > target_rel.
        let mut lo = 0usize;
        let mut hi = idx_len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (anchor_rel, _) = self.offset_entry(mid);
            if anchor_rel <= target_rel {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo.checked_sub(1)
    }

    /// Find the first span `k` in `first_span..=last_span` whose per-span max
    /// `time_index[k] >= target_ts`.
    ///
    /// - When `monotonic` is `true` (all `LogAppendTime` extents and monotonic
    ///   `CreateTime` extents), per-span maxima are guaranteed non-decreasing so
    ///   binary search runs in `O(log S)` (`<= 16` steps even on 256 MiB extents).
    /// - When `monotonic` is `false` (out-of-order `CreateTime`), falls back to
    ///   a linear walk over `first_span..=last_span`.
    #[inline]
    fn first_span_ge_timestamp(
        &self,
        first_span: usize,
        last_span: usize,
        target_ts: u64,
        monotonic: bool,
    ) -> Option<usize> {
        if monotonic {
            let mut lo = first_span;
            let mut hi = last_span + 1;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if self.time_entry(mid) < target_ts {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            (lo <= last_span).then_some(lo)
        } else {
            (first_span..=last_span).find(|&k| self.time_entry(k) >= target_ts)
        }
    }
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

    /// Current wall-clock time in Unix epoch milliseconds (used by test convenience wrappers).
    fn wall_clock_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    /// Record timestamp max/monotonicity for a newly written entry (single-writer only).
    #[inline]
    fn track_timestamp_single_writer(&self, timestamp_ms: u64) {
        let prev_max = self.max_timestamp_ms.load(Ordering::Relaxed);
        if timestamp_ms < prev_max {
            self.ts_monotonic.store(false, Ordering::Release);
        } else if timestamp_ms > prev_max {
            self.max_timestamp_ms.store(timestamp_ms, Ordering::Release);
        }
    }

    /// Convenience wrapper for tests: append a single-offset record using wall-clock time.
    pub fn append(&self, payload: Bytes) -> Result<AppendResult, StorageError> {
        self.append_entry(payload, 1, Self::wall_clock_ms())
    }

    /// Single-writer append of one entry spanning `offset_span` (`>= 1`) logical offsets.
    ///
    /// # Safety contract
    ///
    /// Must be called by at most one thread at a time (guaranteed in production by
    /// stream-level `in_flight` leader election).
    pub fn append_entry(
        &self,
        payload: Bytes,
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }

        let current_offset = self.committed_offset.load(Ordering::Relaxed);
        let new_offset = current_offset
            .checked_add(offset_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        // Check seal limit.
        let limit_offset = self.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        // Guard per-extent u32 relative offset invariant (triggers ~10us autonomous rollover).
        let rel_offset_u64 = current_offset - self.start_offset.0;
        let new_rel_offset_u64 = rel_offset_u64 + offset_span as u64;
        if new_rel_offset_u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }
        let rel_offset = rel_offset_u64 as u32;

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;

        // 1. Check arena byte capacity and reserve slot.
        let byte_pos = self.write_cursor.load(Ordering::Relaxed);
        if byte_pos + entry_len as u64 > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }
        self.write_cursor
            .store(byte_pos + entry_len as u64, Ordering::Relaxed);

        let entries = self.entry_count.load(Ordering::Relaxed);
        self.entry_count.store(entries + 1, Ordering::Relaxed);

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);

        // 2. Write entry into reserved region.
        unsafe {
            let dst = self.buf.add(byte_pos as usize);
            std::ptr::copy_nonoverlapping(header.as_ptr(), dst, ENTRY_HEADER_SIZE);
            if payload_len > 0 {
                std::ptr::copy_nonoverlapping(
                    payload.as_ref().as_ptr(),
                    dst.add(ENTRY_HEADER_SIZE),
                    payload_len,
                );
            }
        }

        // 3. Update incremental CRC32 with the exact written bytes.
        unsafe {
            let h = &mut *self.hasher.get();
            h.update(&header);
            if payload_len > 0 {
                h.update(&payload);
            }
        }

        // 4. Publish committed state in strict order:
        //    bytes -> timestamp bounds -> sparse index -> committed_offset.
        let new_committed_bytes = byte_pos + entry_len as u64;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);
        self.track_timestamp_single_writer(timestamp_ms);
        self.index
            .record_entry(rel_offset, byte_pos as u32, timestamp_ms);
        self.committed_offset.store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset: Offset(current_offset),
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Return a zero-copy `Bytes` slice of `[start_byte_pos..end_byte_pos)` directly
    /// backed by this extent's `Arc<ArenaBuffer>`.
    #[inline]
    pub fn committed_slice(&self, start_byte_pos: u64, end_byte_pos: u64) -> Bytes {
        self.arena_as_bytes()
            .slice(start_byte_pos as usize..end_byte_pos as usize)
    }

    /// Validate that `raw_entries` contains exactly `entry_count` contiguous
    /// universally framed 16-byte-header entries
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`)
    /// whose total byte length equals `raw_entries.len()`, every `offset_span >= 1`,
    /// total offset span fits in `u32`, and (when `max_entry_bytes` is `Some(cap)`)
    /// every entry's header+payload fits in `cap`.
    ///
    /// Returns `(total_offset_span, max_timestamp_ms_seen)`.
    fn validate_universal_batch_inner(
        raw_entries: &[u8],
        entry_count: u32,
        max_entry_bytes: Option<usize>,
    ) -> Result<(u32, u64), StorageError> {
        let mut pos = 0usize;
        let mut total_span = 0u32;
        let mut max_ts = 0u64;
        for idx in 0..entry_count {
            if pos + ENTRY_HEADER_SIZE > raw_entries.len() {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated entry batch payload: expected {entry_count} entries, truncated at entry {idx} header"
                    ),
                }
                .build());
            }
            let (payload_len, ts, span) = decode_entry_header(&raw_entries[pos..]);
            if span == 0 {
                return Err(InvalidFrameSnafu {
                    message: format!("entry {idx} in batch has invalid offset_span=0"),
                }
                .build());
            }
            if let Some(max_cap) = max_entry_bytes
                && ENTRY_HEADER_SIZE.saturating_add(payload_len) > max_cap
            {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "batch entry {idx} size ({payload_len} + {ENTRY_HEADER_SIZE}B header) exceeds max_extent_capacity ({max_cap})"
                    ),
                }
                .build());
            }
            total_span = total_span.checked_add(span).ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "batch total offset_span exceeds u32::MAX",
                }
                .build()
            })?;
            max_ts = max_ts.max(ts);
            pos += ENTRY_HEADER_SIZE;
            if pos + payload_len > raw_entries.len() {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated entry batch payload: entry {idx} declares {payload_len} bytes, only {} remaining",
                        raw_entries.len() - pos
                    ),
                }
                .build());
            }
            pos += payload_len;
        }
        if pos != raw_entries.len() {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "malformed entry batch payload: {} trailing byte(s) after {entry_count} entries",
                    raw_entries.len() - pos
                ),
            }
            .build());
        }
        Ok((total_span, max_ts))
    }

    fn validate_universal_batch(
        raw_entries: &[u8],
        entry_count: u32,
    ) -> Result<(u32, u64), StorageError> {
        Self::validate_universal_batch_inner(raw_entries, entry_count, None)
    }

    /// Pre-validate a universally framed `AppendBatch` payload against the stream's
    /// maximum extent capacity before touching the active extent (preventing
    /// unnecessary rollovers and non-atomic partial batch commits on oversized entries).
    ///
    /// Returns `(total_offset_span, client_max_timestamp_ms)` for single-pass handoff
    /// to [`Self::append_entries_batch_prevalidated`].
    pub(crate) fn validate_batch_entry_sizes(
        raw_entries: &[u8],
        entry_count: u32,
        max_entry_bytes: usize,
    ) -> Result<(u32, u64), StorageError> {
        Self::validate_universal_batch_inner(raw_entries, entry_count, Some(max_entry_bytes))
    }

    /// Single-writer contiguous batch append of `entry_count` universally framed
    /// 16-byte-header entries (`[len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`).
    ///
    /// - Under [`TimestampType::LogAppendTime`]: stamps `log_append_ts_ms` on every entry
    ///   in the batch (overwriting any client-supplied timestamp).
    /// - Under [`TimestampType::CreateTime`]: preserves every entry's client timestamp
    ///   verbatim (including `0`) with zero header rewrites — pure single `memcpy` + SIMD CRC32.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn append_entries_batch(
        &self,
        raw_entries: &[u8],
        entry_count: u32,
        timestamp_type: TimestampType,
        log_append_ts_ms: u64,
    ) -> Result<AppendBatchExtentResult, StorageError> {
        if entry_count == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entries_batch requires entry_count > 0",
            }
            .build());
        }
        let (total_span, client_max_ts) = Self::validate_universal_batch(raw_entries, entry_count)?;
        self.append_entries_batch_prevalidated(
            raw_entries,
            entry_count,
            total_span,
            client_max_ts,
            timestamp_type,
            log_append_ts_ms,
        )
    }

    /// Single-pass hot-path batch append where `raw_entries` has already been validated
    /// by [`Self::validate_batch_entry_sizes`] (avoiding duplicate header decoding).
    pub(crate) fn append_entries_batch_prevalidated(
        &self,
        raw_entries: &[u8],
        entry_count: u32,
        total_span: u32,
        client_max_ts: u64,
        timestamp_type: TimestampType,
        log_append_ts_ms: u64,
    ) -> Result<AppendBatchExtentResult, StorageError> {
        if entry_count == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entries_batch requires entry_count > 0",
            }
            .build());
        }

        let current_offset = self.committed_offset.load(Ordering::Relaxed);
        let new_offset = current_offset
            .checked_add(total_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        let limit_offset = self.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let rel_base_u64 = current_offset - self.start_offset.0;
        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let byte_pos = self.write_cursor.load(Ordering::Relaxed);
        let batch_bytes = raw_entries.len() as u64;
        if byte_pos + batch_bytes > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        // 1. Copy into arena, enforce stream TimestampType, populate SparseExtentIndex
        //    in CPU registers, and compute single SIMD CRC32 over the finalized slice.
        let (orig_idx_len, mut idx_last_bp, mut idx_tail_max) = self.index.begin_batch();
        let mut idx_len = orig_idx_len;
        let mut rel_offset = rel_base_u64 as u32;
        let max_ts = unsafe {
            let base_ptr = self.buf.add(byte_pos as usize);
            let max_ts = match timestamp_type {
                TimestampType::LogAppendTime => {
                    // Single-pass copy + inline timestamp stamp: writes each entry's
                    // header and payload into the arena exactly once (avoiding re-dirtying
                    // header cache lines after a large memcpy that exceeds L1d).
                    let ts_bytes = log_append_ts_ms.to_be_bytes();
                    let mut rel = 0usize;
                    let src_ptr = raw_entries.as_ptr();
                    for _ in 0..entry_count {
                        let hdr = &raw_entries[rel..rel + ENTRY_HEADER_SIZE];
                        let payload_len =
                            u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                        let span = u32::from_be_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
                        let dst = base_ptr.add(rel);
                        std::ptr::copy_nonoverlapping(src_ptr.add(rel), dst, 4);
                        std::ptr::copy_nonoverlapping(ts_bytes.as_ptr(), dst.add(4), 8);
                        std::ptr::copy_nonoverlapping(src_ptr.add(rel + 12), dst.add(12), 4);
                        if payload_len > 0 {
                            std::ptr::copy_nonoverlapping(
                                src_ptr.add(rel + ENTRY_HEADER_SIZE),
                                dst.add(ENTRY_HEADER_SIZE),
                                payload_len,
                            );
                        }
                        self.index.record_entry_batched(
                            &mut idx_len,
                            &mut idx_last_bp,
                            &mut idx_tail_max,
                            rel_offset,
                            (byte_pos as usize + rel) as u32,
                            log_append_ts_ms,
                        );
                        rel += ENTRY_HEADER_SIZE + payload_len;
                        rel_offset += span;
                    }
                    self.track_timestamp_single_writer(log_append_ts_ms);
                    log_append_ts_ms
                }
                TimestampType::CreateTime => {
                    // Pure single contiguous memcpy (zero header rewrites!).
                    std::ptr::copy_nonoverlapping(
                        raw_entries.as_ptr(),
                        base_ptr,
                        raw_entries.len(),
                    );
                    let mut prev_max = self.max_timestamp_ms.load(Ordering::Relaxed);
                    let mut broke_monotonic = false;
                    let mut rel = 0usize;
                    for _ in 0..entry_count {
                        let (payload_len, ts, span) = decode_entry_header(&raw_entries[rel..]);
                        if ts < prev_max {
                            broke_monotonic = true;
                        } else if ts > prev_max {
                            prev_max = ts;
                        }
                        self.index.record_entry_batched(
                            &mut idx_len,
                            &mut idx_last_bp,
                            &mut idx_tail_max,
                            rel_offset,
                            (byte_pos as usize + rel) as u32,
                            ts,
                        );
                        rel += ENTRY_HEADER_SIZE + payload_len;
                        rel_offset += span;
                    }
                    if broke_monotonic {
                        self.ts_monotonic.store(false, Ordering::Release);
                    }
                    self.max_timestamp_ms.store(prev_max, Ordering::Release);
                    client_max_ts
                }
            };
            let written = std::slice::from_raw_parts(base_ptr, raw_entries.len());
            (&mut *self.hasher.get()).update(written);
            max_ts
        };

        // 3. Publish cursors and sparse index (single Release per frontier).
        let new_byte_pos = byte_pos + batch_bytes;
        let new_entries = self.entry_count.load(Ordering::Relaxed) + entry_count as u64;
        self.write_cursor.store(new_byte_pos, Ordering::Relaxed);
        self.entry_count.store(new_entries, Ordering::Relaxed);
        self.committed_bytes.store(new_byte_pos, Ordering::Release);
        self.index.commit_batch(orig_idx_len, idx_len, idx_last_bp);
        self.committed_offset.store(new_offset, Ordering::Release);

        Ok(AppendBatchExtentResult {
            base_offset: Offset(current_offset),
            entry_count,
            offset_span: total_span,
            byte_pos,
            end_byte_pos: new_byte_pos,
            max_timestamp_ms: max_ts,
        })
    }

    /// Replicate one entry at the exact logical offset, byte position, offset span,
    /// and timestamp assigned by the primary.
    pub fn replicate_entry(
        &self,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "replicate_entry requires offset_span >= 1",
            }
            .build());
        }

        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if offset.0 < self.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward: offset {} < extent start_offset {}",
                    offset.0, self.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(self.committed_offset.load(Ordering::Acquire));
        if offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: self.id,
                expected_offset,
                received_offset: offset,
            }
            .build());
        }

        let expected_byte_pos = self.committed_bytes.load(Ordering::Acquire);
        if byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: self.id,
                expected_byte_pos,
                received_byte_pos: byte_pos,
            }
            .build());
        }

        let new_offset = offset.0.checked_add(offset_span as u64).ok_or_else(|| {
            InvalidFrameSnafu {
                message: "replicated offset overflow",
            }
            .build()
        })?;
        let limit_offset = self.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let rel_offset_u64 = offset.0 - self.start_offset.0;
        if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;
        if byte_pos + entry_len as u64 > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
        unsafe {
            let dst = self.buf.add(byte_pos as usize);
            std::ptr::copy_nonoverlapping(header.as_ptr(), dst, ENTRY_HEADER_SIZE);
            if payload_len > 0 {
                std::ptr::copy_nonoverlapping(
                    payload.as_ref().as_ptr(),
                    dst.add(ENTRY_HEADER_SIZE),
                    payload_len,
                );
            }
            let h = &mut *self.hasher.get();
            h.update(&header);
            if payload_len > 0 {
                h.update(&payload);
            }
        }

        let entries = self.entry_count.load(Ordering::Relaxed);
        self.entry_count.store(entries + 1, Ordering::Relaxed);
        let new_committed_bytes = byte_pos + entry_len as u64;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);
        self.track_timestamp_single_writer(timestamp_ms);
        self.index
            .record_entry(rel_offset_u64 as u32, byte_pos as u32, timestamp_ms);
        self.committed_offset.store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset,
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Replicate a batch of contiguous single `Forward` entries
    /// `(offset, byte_pos, offset_span, timestamp_ms, payload)` under a single
    /// `replication_lock` acquisition.
    ///
    /// Returns `(entry_count, total_offset_span, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_batch(
        &self,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<(usize, u32, u64, u64), StorageError> {
        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut expected_offset = self.committed_offset.load(Ordering::Acquire);
        let mut expected_byte_pos = self.committed_bytes.load(Ordering::Acquire);
        let mut count = self.entry_count.load(Ordering::Relaxed);
        let limit_offset = self.limit_offset.load(Ordering::Acquire);
        let mut total_span = 0u32;
        let mut total_payload_bytes = 0u64;
        let mut max_ts = 0u64;

        for &(offset, byte_pos, offset_span, timestamp_ms, payload) in entries {
            if offset_span == 0 {
                return Err(InvalidFrameSnafu {
                    message: "replicate_batch requires offset_span >= 1",
                }
                .build());
            }
            if offset.0 < self.start_offset.0 {
                return Err(InternalSnafu {
                    message: format!(
                        "stale forward: offset {} < extent start_offset {}",
                        offset.0, self.start_offset.0
                    ),
                }
                .build());
            }
            if offset.0 != expected_offset {
                return Err(ReplicationGapSnafu {
                    extent_id: self.id,
                    expected_offset: Offset(expected_offset),
                    received_offset: offset,
                }
                .build());
            }
            if byte_pos != expected_byte_pos {
                return Err(ReplicationPositionMismatchSnafu {
                    extent_id: self.id,
                    expected_byte_pos,
                    received_byte_pos: byte_pos,
                }
                .build());
            }

            let new_offset = offset.0.checked_add(offset_span as u64).ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "replicated offset overflow",
                }
                .build()
            })?;
            if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
                return Err(ExtentSealedSnafu { extent_id: self.id }.build());
            }

            let rel_offset_u64 = offset.0 - self.start_offset.0;
            if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
                return Err(ExtentFullSnafu { extent_id: self.id }.build());
            }

            let payload_len = payload.len();
            let entry_len = ENTRY_HEADER_SIZE + payload_len;
            if byte_pos + entry_len as u64 > self.capacity as u64 {
                return Err(ExtentFullSnafu { extent_id: self.id }.build());
            }

            let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
            unsafe {
                let dst = self.buf.add(byte_pos as usize);
                std::ptr::copy_nonoverlapping(header.as_ptr(), dst, ENTRY_HEADER_SIZE);
                if payload_len > 0 {
                    std::ptr::copy_nonoverlapping(
                        payload.as_ptr(),
                        dst.add(ENTRY_HEADER_SIZE),
                        payload_len,
                    );
                }
                let h = &mut *self.hasher.get();
                h.update(&header);
                if payload_len > 0 {
                    h.update(payload);
                }
            }

            count += 1;
            self.entry_count.store(count, Ordering::Relaxed);
            let new_committed_bytes = byte_pos + entry_len as u64;
            self.committed_bytes
                .store(new_committed_bytes, Ordering::Release);
            self.track_timestamp_single_writer(timestamp_ms);
            self.index
                .record_entry(rel_offset_u64 as u32, byte_pos as u32, timestamp_ms);
            self.committed_offset.store(new_offset, Ordering::Release);

            expected_offset = new_offset;
            expected_byte_pos = new_committed_bytes;
            total_span = total_span.saturating_add(offset_span);
            total_payload_bytes += payload_len as u64;
            max_ts = max_ts.max(timestamp_ms);
        }

        Ok((entries.len(), total_span, total_payload_bytes, max_ts))
    }

    /// Replicate a contiguous `ForwardBatch` payload
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`)
    /// at `(start_offset, start_byte_pos)` under a single `replication_lock`:
    /// single contiguous `memcpy` + single SIMD `crc32.update` + sparse index update.
    ///
    /// Returns `(entry_count, total_offset_span, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_raw_batch(
        &self,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        expected_offset_span: u32,
        raw_arena_entries: &[u8],
    ) -> Result<(usize, u32, u64, u64), StorageError> {
        if entry_count == 0 {
            return Err(InvalidFrameSnafu {
                message: "replicate_raw_batch requires entry_count > 0",
            }
            .build());
        }

        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        if start_offset.0 < self.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward batch: offset {} < extent start_offset {}",
                    start_offset.0, self.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(self.committed_offset.load(Ordering::Acquire));
        if start_offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: self.id,
                expected_offset,
                received_offset: start_offset,
            }
            .build());
        }

        let expected_byte_pos = self.committed_bytes.load(Ordering::Acquire);
        if start_byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: self.id,
                expected_byte_pos,
                received_byte_pos: start_byte_pos,
            }
            .build());
        }

        let (total_span, max_ts) = Self::validate_universal_batch(raw_arena_entries, entry_count)?;
        if expected_offset_span != 0 && total_span != expected_offset_span {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "ForwardBatch offset_span mismatch: header declared {expected_offset_span}, payload sums to {total_span}"
                ),
            }
            .build());
        }

        let new_offset = start_offset
            .0
            .checked_add(total_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "replicated batch offset overflow",
                }
                .build()
            })?;
        let limit_offset = self.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let rel_base_u64 = start_offset.0 - self.start_offset.0;
        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let batch_bytes = raw_arena_entries.len() as u64;
        if start_byte_pos + batch_bytes > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        unsafe {
            let dst = self.buf.add(start_byte_pos as usize);
            std::ptr::copy_nonoverlapping(raw_arena_entries.as_ptr(), dst, raw_arena_entries.len());
            (&mut *self.hasher.get()).update(raw_arena_entries);
        }

        let new_entries = self.entry_count.load(Ordering::Relaxed) + entry_count as u64;
        self.entry_count.store(new_entries, Ordering::Relaxed);
        let new_committed_bytes = start_byte_pos + batch_bytes;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);

        let (orig_idx_len, mut idx_last_bp, mut idx_tail_max) = self.index.begin_batch();
        let mut idx_len = orig_idx_len;
        let mut prev_max = self.max_timestamp_ms.load(Ordering::Relaxed);
        let mut broke_monotonic = false;
        let mut rel = 0usize;
        let mut rel_offset = rel_base_u64 as u32;
        let mut total_payload_bytes = 0u64;
        for _ in 0..entry_count {
            let (payload_len, ts, span) = decode_entry_header(&raw_arena_entries[rel..]);
            if ts < prev_max {
                broke_monotonic = true;
            } else if ts > prev_max {
                prev_max = ts;
            }
            self.index.record_entry_batched(
                &mut idx_len,
                &mut idx_last_bp,
                &mut idx_tail_max,
                rel_offset,
                (start_byte_pos as usize + rel) as u32,
                ts,
            );
            total_payload_bytes += payload_len as u64;
            rel += ENTRY_HEADER_SIZE + payload_len;
            rel_offset += span;
        }
        if broke_monotonic {
            self.ts_monotonic.store(false, Ordering::Release);
        }
        self.max_timestamp_ms.store(prev_max, Ordering::Release);
        self.index.commit_batch(orig_idx_len, idx_len, idx_last_bp);
        self.committed_offset.store(new_offset, Ordering::Release);

        Ok((
            entry_count as usize,
            total_span,
            total_payload_bytes,
            max_ts,
        ))
    }

    /// Resolve a logical `offset` within `[start_offset, readable_end_offset)` to
    /// the floor-aligned containing entry `(entry_base_offset, entry_byte_pos)` where
    /// `entry_base_offset <= offset < entry_base_offset + entry.offset_span`.
    ///
    /// Runs in O(log S) over `SparseExtentIndex` + at most a 4 KiB linear header walk
    /// (0 scan steps for >= 4 KiB Kafka `RecordBatch`es).
    pub fn lookup_entry_floor(&self, offset: Offset) -> Option<(Offset, u64)> {
        let readable_end = self.readable_end_offset().0;
        if offset.0 < self.start_offset.0 || offset.0 >= readable_end {
            return None;
        }
        let committed_bytes = self.committed_bytes.load(Ordering::Acquire) as usize;
        let idx_len = self.index.len();
        let target_rel = u32::try_from(offset.0 - self.start_offset.0).ok()?;
        let span_idx = self.index.floor_span(target_rel, idx_len)?;
        let (anchor_rel, anchor_byte_pos) = self.index.offset_entry(span_idx);

        let mut pos = anchor_byte_pos as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
        // SAFETY: `committed_bytes <= self.capacity` and Acquire load on `committed_bytes`
        // synchronizes with writer's Release store after arena copy.
        let arena = unsafe { std::slice::from_raw_parts(self.buf, committed_bytes) };

        while pos + ENTRY_HEADER_SIZE <= committed_bytes && cur_offset < readable_end {
            let (payload_len, _ts, span) = decode_entry_header(&arena[pos..]);
            let next_pos = pos + ENTRY_HEADER_SIZE + payload_len;
            if next_pos > committed_bytes {
                break;
            }
            let next_offset = cur_offset + span as u64;
            if offset.0 < next_offset {
                return Some((Offset(cur_offset), pos as u64));
            }
            pos = next_pos;
            cur_offset = next_offset;
        }
        None
    }

    /// Resolve the exact exclusive logical end offset and arena byte end for all
    /// complete committed entries strictly below `end_offset` (used by `committed_data()`
    /// and `ExtentFlushSnapshot` for DR downward trims).
    ///
    /// - O(1) fast path when `end_offset >= committed_offset` (returns `(committed_offset, committed_bytes)`).
    /// - Uses `committed_offset` rather than `limit_offset` so it remains valid even after
    ///   `correct_seal_offset` lowered `limit_offset` to `end_offset`.
    /// - If `end_offset` straddles a multi-offset entry, stops before that entry so
    ///   the returned `(complete_end_offset, byte_end)` always lies on an exact entry boundary.
    pub fn complete_prefix_end_for_offset(&self, end_offset: u64) -> Option<(u64, u64)> {
        if end_offset <= self.start_offset.0 {
            return Some((self.start_offset.0, 0));
        }
        let committed_offset = self.committed_offset.load(Ordering::Acquire);
        let committed_bytes = self.committed_bytes.load(Ordering::Acquire);
        if end_offset >= committed_offset {
            return Some((committed_offset, committed_bytes));
        }

        let idx_len = self.index.len();
        let target_rel = u32::try_from(end_offset - self.start_offset.0).ok()?;
        let span_idx = self.index.floor_span(target_rel, idx_len)?;
        let (anchor_rel, anchor_byte_pos) = self.index.offset_entry(span_idx);

        let mut pos = anchor_byte_pos as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
        let cb = committed_bytes as usize;
        let arena = unsafe { std::slice::from_raw_parts(self.buf, cb) };

        while pos + ENTRY_HEADER_SIZE <= cb && cur_offset < end_offset {
            let (payload_len, _ts, span) = decode_entry_header(&arena[pos..]);
            let next_pos = pos + ENTRY_HEADER_SIZE + payload_len;
            if next_pos > cb {
                break;
            }
            let next_offset = cur_offset + span as u64;
            if next_offset > end_offset {
                // Stop before any entry that would extend past `end_offset`.
                break;
            }
            pos = next_pos;
            cur_offset = next_offset;
        }
        Some((cur_offset, pos as u64))
    }

    /// Resolve the exact exclusive byte end in the arena for all complete committed
    /// entries strictly below `end_offset`.
    pub fn byte_end_for_offset(&self, end_offset: u64) -> Option<u64> {
        self.complete_prefix_end_for_offset(end_offset)
            .map(|(_, bp)| bp)
    }

    /// Read up to `max_entries` entries starting from `(start_byte_pos, base_offset)`,
    /// strictly bounded by `max_offset` (exclusive; `0` = extent's `readable_end_offset`).
    ///
    /// Returns zero-copy `StreamRecord`s referencing the arena buffer.
    pub fn read_records(
        &self,
        start_byte_pos: u64,
        base_offset: Offset,
        max_offset: u64,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let effective_end = if max_offset > 0 {
            self.readable_end_offset().0.min(max_offset)
        } else {
            self.readable_end_offset().0
        };
        let committed_byte_pos = self.committed_bytes.load(Ordering::Acquire) as usize;
        let mut pos = start_byte_pos as usize;
        let mut cur_offset = base_offset.0;

        if max_entries == 0 || pos >= committed_byte_pos || cur_offset >= effective_end {
            return Ok(Vec::new());
        }

        let mut result = Vec::with_capacity((max_entries as usize).min(1024));
        let arena = self.arena_as_bytes();

        for _ in 0..max_entries {
            if pos + ENTRY_HEADER_SIZE > committed_byte_pos || cur_offset >= effective_end {
                break;
            }
            let (len, timestamp_ms, offset_span) = decode_entry_header(&arena[pos..]);
            let next_offset = cur_offset.saturating_add(offset_span as u64);
            if next_offset > effective_end {
                break;
            }
            let payload_start = pos + ENTRY_HEADER_SIZE;
            let payload_end = payload_start + len;
            if payload_end > committed_byte_pos {
                break;
            }

            result.push(StreamRecord {
                offset: Offset(cur_offset),
                offset_span,
                timestamp_ms,
                payload: arena.slice(payload_start..payload_end),
            });
            pos = payload_end;
            cur_offset = next_offset;
        }

        Ok(result)
    }

    /// Zero-copy wire slice for `ReadResp` bulk payload: walks up to `max_entries`
    /// entries starting at `(start_byte_pos, base_offset)` strictly below `effective_end`
    /// without exceeding `max_bytes` (always emitting at least 1 entry if available).
    ///
    /// Returns `(emitted_entry_count, total_payload_bytes, arena_wire_slice)`.
    /// Because the arena format `[len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]`
    /// matches `ReadResp` identically, `handle_read` transmits the slice directly via `writev`.
    pub fn read_wire_slice(
        &self,
        start_byte_pos: u64,
        base_offset: Offset,
        max_offset: u64,
        max_entries: u32,
        max_bytes: usize,
    ) -> (u32, u64, Bytes) {
        let effective_end = if max_offset > 0 {
            self.readable_end_offset().0.min(max_offset)
        } else {
            self.readable_end_offset().0
        };
        let committed_byte_pos = self.committed_bytes.load(Ordering::Acquire) as usize;
        let start_pos = start_byte_pos as usize;
        let mut cur_offset = base_offset.0;
        if max_entries == 0 || start_pos >= committed_byte_pos || cur_offset >= effective_end {
            return (0, 0, Bytes::new());
        }

        let arena = self.arena_as_bytes();
        let mut pos = start_pos;
        let mut emitted = 0u32;
        let mut payload_bytes = 0u64;

        for _ in 0..max_entries {
            if pos + ENTRY_HEADER_SIZE > committed_byte_pos || cur_offset >= effective_end {
                break;
            }
            let (len, _ts, offset_span) = decode_entry_header(&arena[pos..]);
            let next_offset = cur_offset.saturating_add(offset_span as u64);
            if next_offset > effective_end {
                break;
            }
            let entry_end = pos + ENTRY_HEADER_SIZE + len;
            if entry_end > committed_byte_pos {
                break;
            }
            let next_total = entry_end - start_pos;
            if emitted > 0 && next_total > max_bytes {
                break;
            }
            emitted += 1;
            payload_bytes += len as u64;
            pos = entry_end;
            cur_offset = next_offset;
        }

        if emitted == 0 {
            (0, 0, Bytes::new())
        } else {
            (emitted, payload_bytes, arena.slice(start_pos..pos))
        }
    }

    /// Convenience helper for tests: read up to `max_entries` payloads starting from `byte_pos`.
    pub fn read(&self, byte_pos: u64, max_entries: u32) -> Result<Vec<Bytes>, StorageError> {
        let base_offset = self
            .offset_at_byte_pos(byte_pos)
            .unwrap_or(self.start_offset);
        Ok(self
            .read_records(byte_pos, base_offset, 0, max_entries)?
            .into_iter()
            .map(|r| r.payload)
            .collect())
    }

    /// Helper used only by `Extent::read(byte_pos, ...)` test wrapper to find the
    /// logical offset corresponding to `byte_pos`.
    fn offset_at_byte_pos(&self, target_byte_pos: u64) -> Option<Offset> {
        let committed_bytes = self.committed_bytes.load(Ordering::Acquire) as usize;
        let target = target_byte_pos as usize;
        if target >= committed_bytes {
            return None;
        }
        let idx_len = self.index.len();
        if idx_len == 0 {
            return None;
        }
        // Binary search sparse anchors by byte_pos.
        let mut lo = 0usize;
        let mut hi = idx_len;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (_, bp) = self.index.offset_entry(mid);
            if (bp as usize) <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let span_idx = lo.checked_sub(1)?;
        let (anchor_rel, anchor_bp) = self.index.offset_entry(span_idx);
        let mut pos = anchor_bp as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
        let arena = unsafe { std::slice::from_raw_parts(self.buf, committed_bytes) };
        while pos < target && pos + ENTRY_HEADER_SIZE <= committed_bytes {
            let (len, _ts, span) = decode_entry_header(&arena[pos..]);
            pos += ENTRY_HEADER_SIZE + len;
            cur_offset += span as u64;
        }
        (pos == target).then_some(Offset(cur_offset))
    }

    /// Return `(first_timestamp_ms, max_timestamp_ms)` for the readable prefix
    /// `[start_offset, min(end_offset, readable_end_offset))`, or `None` if empty.
    ///
    /// - `first_timestamp_ms` is always O(1) (entry 0's inline header at `byte_pos = 0`).
    /// - `max_timestamp_ms` is O(1) for full committed extents, or O(log S) + <= 4 KiB
    ///   for downward-trimmed DR/quorum prefixes (even under out-of-order `CreateTime`).
    pub fn timestamp_bounds_up_to(&self, end_offset: u64) -> Option<(u64, u64)> {
        let readable_end = self.readable_end_offset().0.min(end_offset);
        if readable_end <= self.start_offset.0 {
            return None;
        }
        let committed_bytes = self.committed_bytes.load(Ordering::Acquire) as usize;
        if committed_bytes < ENTRY_HEADER_SIZE {
            return None;
        }
        let arena = unsafe { std::slice::from_raw_parts(self.buf, committed_bytes) };
        let (_, first_ts, first_span) = decode_entry_header(&arena[0..]);
        // If even entry 0 extends past `readable_end`, there are zero complete
        // entries in `[start_offset, readable_end)`.
        if self.start_offset.0.saturating_add(first_span as u64) > readable_end {
            return None;
        }

        let committed_offset = self.committed_offset.load(Ordering::Acquire);
        if readable_end >= committed_offset {
            let max_ts = self.max_timestamp_ms.load(Ordering::Acquire);
            return Some((first_ts, max_ts));
        }

        // Trimmed prefix path (cold seal/DR/quorum path):
        if self.ts_monotonic.load(Ordering::Acquire) {
            let (entry_base, last_bp) = self.lookup_entry_floor(Offset(readable_end - 1))?;
            let (_, mut max_ts, last_span) = decode_entry_header(&arena[last_bp as usize..]);
            if entry_base.0.saturating_add(last_span as u64) > readable_end {
                // Exclude straddling entry; step back to the preceding complete entry
                // (guaranteed to exist since entry 0 fits within `readable_end`).
                let (_, prev_bp) = self.lookup_entry_floor(Offset(entry_base.0 - 1))?;
                let (_, prev_ts, _) = decode_entry_header(&arena[prev_bp as usize..]);
                max_ts = prev_ts;
            }
            return Some((first_ts, max_ts));
        }

        // Out-of-order CreateTime + downward trimmed prefix: max over per-span
        // `time_index[0..last_span]` + <= 4 KiB scan of `last_span`.
        let idx_len = self.index.len();
        let last_rel = u32::try_from(readable_end - 1 - self.start_offset.0).ok()?;
        let last_span = self.index.floor_span(last_rel, idx_len)?;
        let mut max_ts = 0u64;
        for k in 0..last_span {
            max_ts = max_ts.max(self.index.time_entry(k));
        }
        let (anchor_rel, anchor_bp) = self.index.offset_entry(last_span);
        let mut pos = anchor_bp as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
        while pos + ENTRY_HEADER_SIZE <= committed_bytes && cur_offset < readable_end {
            let (len, ts, span) = decode_entry_header(&arena[pos..]);
            let next_offset = cur_offset + span as u64;
            if next_offset > readable_end {
                break;
            }
            max_ts = max_ts.max(ts);
            pos += ENTRY_HEADER_SIZE + len;
            cur_offset = next_offset;
        }
        Some((first_ts, max_ts))
    }

    /// Return `(first_timestamp_ms, max_timestamp_ms)` across all externally
    /// readable entries in this extent, or `None` if empty.
    pub fn timestamp_bounds(&self) -> Option<(u64, u64)> {
        self.timestamp_bounds_up_to(self.readable_end_offset().0)
    }

    /// Lock-free search over `[max(start_offset, min_offset), min(readable_end_offset, max_offset_exclusive))`
    /// for the earliest entry whose `timestamp_ms >= target_ts`.
    ///
    /// Uses `SparseExtentIndex`'s per-span max `time_index` to skip non-matching
    /// 4 KiB spans without touching arena bytes, scanning at most 2 spans (`<= 8 KiB`)
    /// in L1 cache. Exact for both monotonic `LogAppendTime` and out-of-order `CreateTime`.
    pub fn lookup_timestamp_in_range(
        &self,
        min_offset: u64,
        max_offset_exclusive: u64,
        target_ts: u64,
    ) -> Option<(Offset, u64)> {
        let readable_end = self.readable_end_offset().0.min(max_offset_exclusive);
        let lo_offset = self.start_offset.0.max(min_offset);
        if lo_offset >= readable_end {
            return None;
        }

        // O(1) upper-bound rejection across the whole extent.
        if self.max_timestamp_ms.load(Ordering::Acquire) < target_ts {
            return None;
        }

        let committed_bytes = self.committed_bytes.load(Ordering::Acquire) as usize;
        let idx_len = self.index.len();
        if idx_len == 0 || committed_bytes < ENTRY_HEADER_SIZE {
            return None;
        }

        let lo_rel = u32::try_from(lo_offset - self.start_offset.0).ok()?;
        let last_rel = u32::try_from(readable_end - 1 - self.start_offset.0).ok()?;
        let first_span = self.index.floor_span(lo_rel, idx_len)?;
        let last_span = self.index.floor_span(last_rel, idx_len)?;

        let arena = unsafe { std::slice::from_raw_parts(self.buf, committed_bytes) };
        let monotonic = self.ts_monotonic.load(Ordering::Acquire);
        let mut span_idx = first_span;
        while let Some(candidate_span) = self
            .index
            .first_span_ge_timestamp(span_idx, last_span, target_ts, monotonic)
        {
            let (anchor_rel, anchor_bp) = self.index.offset_entry(candidate_span);
            let mut pos = anchor_bp as usize;
            let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
            let span_byte_limit = if candidate_span + 1 >= idx_len {
                committed_bytes
            } else {
                let (_, next_bp) = self.index.offset_entry(candidate_span + 1);
                (next_bp as usize).min(committed_bytes)
            };

            while pos + ENTRY_HEADER_SIZE <= span_byte_limit && cur_offset < readable_end {
                let (len, ts, span) = decode_entry_header(&arena[pos..]);
                let next_pos = pos + ENTRY_HEADER_SIZE + len;
                if next_pos > committed_bytes {
                    break;
                }
                let next_offset = cur_offset + span as u64;
                if next_offset > readable_end {
                    break;
                }
                // Match entries whose range overlaps `[lo_offset, readable_end)`.
                // Clamp the returned offset to `lo_offset` so a mid-batch `min_offset`
                // never returns an offset below the requested lower bound (follow-up
                // floor-aligned `read` still resolves the full containing batch).
                if next_offset > lo_offset && ts >= target_ts {
                    return Some((Offset(cur_offset.max(lo_offset)), ts));
                }
                pos = next_pos;
                cur_offset = next_offset;
            }

            if candidate_span >= last_span {
                break;
            }
            span_idx = candidate_span + 1;
        }

        None
    }

    /// Create a `Bytes` view of the entire arena buffer.
    fn arena_as_bytes(&self) -> Bytes {
        let arena = Arc::clone(&self.arena);
        let ptr = arena.ptr.as_ptr() as *const u8;
        let len = arena.capacity;
        Bytes::from_owner(OwnedArenaSlice {
            _arena: arena,
            ptr,
            len,
        })
    }

    /// Seal this extent by setting `limit_offset` to the maximum exclusive logical
    /// offset it will accept.
    ///
    /// - If `committed_offset` is `Some(offset)` (SM/secondary path): seals at
    ///   `offset.max(self.start_offset.0)`.
    /// - If `None` (primary path, all writers drained): seals at the current
    ///   `committed_offset` and finalizes the incremental CRC32.
    pub fn seal(&self, committed_offset: Option<u64>) -> u64 {
        if let Some(offset) = committed_offset {
            let target = offset.max(self.start_offset.0);
            match self.limit_offset.compare_exchange(
                LIMIT_OPEN,
                target,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => target,
                Err(existing) => existing,
            }
        } else {
            let preliminary = self.committed_offset.load(Ordering::Acquire);
            match self.limit_offset.compare_exchange(
                LIMIT_OPEN,
                preliminary,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => {}
                Err(existing) => return existing,
            }

            let final_offset = self.committed_offset.load(Ordering::Acquire);
            if final_offset > preliminary {
                self.limit_offset.store(final_offset, Ordering::Release);
            }

            self.finalize_crc32();
            final_offset
        }
    }

    /// Whether this extent is sealed.
    pub fn is_sealed(&self) -> bool {
        self.limit_offset.load(Ordering::Acquire) != LIMIT_OPEN
    }

    /// Correct the seal point downward to an authoritative committed offset (DR path).
    pub fn correct_seal_offset(&self, end_offset: u64) {
        let target = end_offset.max(self.start_offset.0);
        loop {
            let current = self.limit_offset.load(Ordering::Acquire);
            if current == LIMIT_OPEN || current <= target {
                return;
            }
            match self.limit_offset.compare_exchange(
                current,
                target,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(_) => continue,
            }
        }
    }

    /// Returns the finalized CRC32 checksum computed incrementally during primary
    /// appends, or `None` if this extent has not been sealed on the primary path.
    pub fn finalized_crc32(&self) -> Option<u32> {
        let crc = self.finalized_crc32.load(Ordering::Acquire);
        if crc == 0 && self.limit_offset.load(Ordering::Acquire) == LIMIT_OPEN {
            return None;
        }
        Some(crc)
    }

    /// Finalize the incremental CRC32 hasher and store the result.
    fn finalize_crc32(&self) {
        let crc = unsafe { (*self.hasher.get()).clone().finalize() };
        self.finalized_crc32.store(crc, Ordering::Release);
    }

    /// Store the primary's CRC32 checksum and committed byte count from a
    /// `ForwardChecksum` frame.
    pub fn store_primary_checksum_with_bytes(&self, crc32: u32, committed_bytes: u64) {
        self.finalized_crc32.store(crc32, Ordering::Release);
        self.expected_committed_bytes
            .store(committed_bytes, Ordering::Release);
        self.flags
            .fetch_or(FLAG_CHECKSUM_RECEIVED, Ordering::Release);
    }

    /// Attempt to verify the CRC32 checksum against the primary's value.
    pub fn try_verify_checksum(&self) -> Option<bool> {
        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let flags = self.flags.load(Ordering::Acquire);
        if flags & FLAG_CHECKSUM_RECEIVED == 0 {
            return None;
        }

        let mut limit = self.limit_offset.load(Ordering::Acquire);
        let committed = self.committed_offset.load(Ordering::Acquire);
        if limit == LIMIT_OPEN {
            let expected_bytes = self.expected_committed_bytes.load(Ordering::Acquire);
            if expected_bytes == u64::MAX {
                return None;
            }
            let local_bytes = self.committed_bytes.load(Ordering::Acquire);
            if local_bytes < expected_bytes {
                return None;
            }
            match self.limit_offset.compare_exchange(
                LIMIT_OPEN,
                committed,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => limit = committed,
                Err(existing) => limit = existing,
            }
        }
        if committed < limit {
            return None;
        }

        let local_crc = unsafe { (*self.hasher.get()).clone().finalize() };
        let primary_crc = self.finalized_crc32.load(Ordering::Acquire);
        Some(local_crc == primary_crc)
    }

    /// The extent state (Active or Sealed).
    pub fn state(&self) -> ExtentState {
        if self.is_sealed() {
            ExtentState::Sealed
        } else {
            ExtentState::Active
        }
    }

    /// Number of stored entries committed locally in this extent.
    pub fn entry_count(&self) -> u64 {
        self.entry_count.load(Ordering::Acquire)
    }

    /// Logical offset span committed locally in this extent (`committed_offset - start_offset`).
    pub fn offset_span(&self) -> u64 {
        self.committed_offset.load(Ordering::Acquire) - self.start_offset.0
    }

    /// Exclusive upper bound of externally readable logical offsets in this extent,
    /// bounded by `limit_offset` when sealed (WAS §4.3.2).
    pub fn readable_end_offset(&self) -> Offset {
        let committed = self.committed_offset.load(Ordering::Acquire);
        let limit = self.limit_offset.load(Ordering::Acquire);
        Offset(committed.min(limit))
    }

    /// Externally readable logical offset span (`readable_end_offset - start_offset`).
    pub fn readable_offset_span(&self) -> u64 {
        self.readable_end_offset()
            .0
            .saturating_sub(self.start_offset.0)
    }

    /// If this extent is sealed (`limit_offset != LIMIT_OPEN`), returns its authoritative
    /// sealed exclusive upper offset; otherwise `None`.
    pub fn sealed_limit_end_offset(&self) -> Option<u64> {
        let limit = self.limit_offset.load(Ordering::Acquire);
        (limit != LIMIT_OPEN).then_some(limit)
    }

    /// The next logical offset (exclusive upper bound of readable entries).
    pub fn next_offset(&self) -> Offset {
        self.readable_end_offset()
    }

    /// The last valid logical offset in this extent (inclusive), or `None` if empty.
    pub fn last_offset(&self) -> Option<Offset> {
        let span = self.readable_offset_span();
        if span == 0 {
            None
        } else {
            Some(Offset(self.start_offset.0 + span - 1))
        }
    }

    /// The current locally committed exclusive offset (for diagnostics).
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset.load(Ordering::Acquire)
    }

    /// Total bytes written (`write_cursor` position).
    pub fn bytes_written(&self) -> u64 {
        self.write_cursor.load(Ordering::Relaxed)
    }

    /// Arena capacity in bytes.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Return a contiguous `Bytes` view of all externally readable entry data in the arena.
    /// Respects any downward seal-offset correction (WAS §4.3.2).
    pub fn committed_data(&self) -> Bytes {
        let committed = self.committed_offset.load(Ordering::Acquire);
        let limit = self.limit_offset.load(Ordering::Acquire);
        let cb = if limit != LIMIT_OPEN && limit < committed {
            match self.byte_end_for_offset(limit) {
                Some(bp) => bp as usize,
                None => {
                    log::error!(
                        "Extent::committed_data: byte_end_for_offset({}) returned None for extent={} (start={}, committed={}); failing closed",
                        limit,
                        self.id,
                        self.start_offset,
                        committed,
                    );
                    debug_assert!(
                        false,
                        "byte_end_for_offset must succeed for valid seal limit"
                    );
                    0
                }
            }
        } else {
            self.committed_bytes.load(Ordering::Acquire) as usize
        };
        if cb == 0 {
            return Bytes::new();
        }
        let arena = self.arena_as_bytes();
        arena.slice(0..cb)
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_and_read() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let r0 = ext.append(Bytes::from_static(b"msg0")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"msg1")).unwrap();
        let r2 = ext.append(Bytes::from_static(b"msg2")).unwrap();

        assert_eq!(r0.offset, Offset(0));
        assert_eq!(r1.offset, Offset(1));
        assert_eq!(r2.offset, Offset(2));
        assert_eq!(r0.offset_span, 1);
        assert_eq!(r0.byte_pos, 0);
        // "msg0" = 4 bytes payload, entry = 16 + 4 = 20 bytes
        assert_eq!(r1.byte_pos, 20);
        assert_eq!(r2.byte_pos, 40);
        assert_eq!(ext.entry_count(), 3);
        assert_eq!(ext.offset_span(), 3);
        assert_eq!(ext.next_offset(), Offset(3));

        let msgs = ext.read(r0.byte_pos, 3).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
        assert_eq!(msgs[1], Bytes::from_static(b"msg1"));
        assert_eq!(msgs[2], Bytes::from_static(b"msg2"));
    }

    #[test]
    fn read_from_middle() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let _r0 = ext.append(Bytes::from_static(b"aaa")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"bbbbbb")).unwrap();
        let _r2 = ext.append(Bytes::from_static(b"cc")).unwrap();

        let msgs = ext.read(r1.byte_pos, 2).unwrap();
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0], Bytes::from_static(b"bbbbbb"));
        assert_eq!(msgs[1], Bytes::from_static(b"cc"));
    }

    #[test]
    fn read_out_of_range_returns_empty() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let msgs = ext.read(0, 10).unwrap();
        assert!(msgs.is_empty());

        ext.append(Bytes::from_static(b"only")).unwrap();
        let msgs = ext.read(100, 10).unwrap();
        assert!(msgs.is_empty());
    }

    #[test]
    fn seal_rejects_append() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append(Bytes::from_static(b"before")).unwrap();
        assert_eq!(ext.state(), ExtentState::Active);

        let sealed_offset = ext.seal(None);
        assert_eq!(sealed_offset, 1);
        assert_eq!(ext.state(), ExtentState::Sealed);

        let err = ext.append(Bytes::from_static(b"after")).unwrap_err();
        assert!(matches!(err, StorageError::ExtentSealed { .. }));
    }

    #[test]
    fn start_offset_nonzero() {
        let ext = Extent::with_capacity(ExtentId(2), Offset(100), 4096, Epoch(0));
        let r0 = ext.append(Bytes::from_static(b"first")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"second")).unwrap();

        assert_eq!(r0.offset, Offset(100));
        assert_eq!(r1.offset, Offset(101));
        assert_eq!(ext.next_offset(), Offset(102));
        assert_eq!(ext.seal(None), 102);
    }

    #[test]
    fn extent_full_returns_error() {
        // 32 bytes fits 1 entry of 16 + 10 = 26 bytes, not 2.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 32, Epoch(0));
        ext.append(Bytes::from_static(b"0123456789")).unwrap();
        let err = ext.append(Bytes::from_static(b"0123456789")).unwrap_err();
        assert!(matches!(err, StorageError::ExtentFull { .. }));
    }

    #[test]
    fn committed_data_returns_arena_slice() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        assert!(ext.committed_data().is_empty());

        let r0 = ext.append(Bytes::from_static(b"hi")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"bye")).unwrap();
        let data = ext.committed_data();
        assert_eq!(
            data.len(),
            (ENTRY_HEADER_SIZE + 2) + (ENTRY_HEADER_SIZE + 3)
        );

        let (len0, ts0, span0) = decode_entry_header(&data[0..]);
        assert_eq!(len0, 2);
        assert_eq!(ts0, r0.timestamp_ms);
        assert_eq!(span0, 1);
        assert_eq!(&data[ENTRY_HEADER_SIZE..ENTRY_HEADER_SIZE + 2], b"hi");

        let off1 = ENTRY_HEADER_SIZE + 2;
        let (len1, ts1, span1) = decode_entry_header(&data[off1..]);
        assert_eq!(len1, 3);
        assert_eq!(ts1, r1.timestamp_ms);
        assert_eq!(span1, 1);
        assert_eq!(
            &data[off1 + ENTRY_HEADER_SIZE..off1 + ENTRY_HEADER_SIZE + 3],
            b"bye"
        );
    }

    #[test]
    fn variable_stride_floor_lookup_and_reads() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(100), 64 * 1024, Epoch(1));
        // Mixed strides: 1, 500, 10, 100_000 (> u16::MAX!).
        let r0 = ext
            .append_entry(Bytes::from_static(b"single"), 1, 1000)
            .unwrap();
        let r1 = ext
            .append_entry(Bytes::from_static(b"kafka-batch-500"), 500, 2000)
            .unwrap();
        let r2 = ext
            .append_entry(Bytes::from_static(b"kafka-batch-10"), 10, 3000)
            .unwrap();
        let r3 = ext
            .append_entry(Bytes::from_static(b"kafka-huge-100k"), 100_000, 4000)
            .unwrap();

        assert_eq!(r0.offset, Offset(100));
        assert_eq!(r1.offset, Offset(101));
        assert_eq!(r2.offset, Offset(601));
        assert_eq!(r3.offset, Offset(611));
        assert_eq!(ext.entry_count(), 4);
        assert_eq!(ext.readable_offset_span(), 100_511);
        assert_eq!(ext.readable_end_offset(), Offset(100_611));

        // Exact & mid-batch floor lookups.
        assert_eq!(ext.lookup_entry_floor(Offset(99)), None);
        assert_eq!(
            ext.lookup_entry_floor(Offset(100)),
            Some((Offset(100), r0.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(101)),
            Some((Offset(101), r1.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(350)),
            Some((Offset(101), r1.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(600)),
            Some((Offset(101), r1.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(601)),
            Some((Offset(601), r2.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(610)),
            Some((Offset(601), r2.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(50_000)),
            Some((Offset(611), r3.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(100_610)),
            Some((Offset(611), r3.byte_pos))
        );
        assert_eq!(ext.lookup_entry_floor(Offset(100_611)), None);

        // Floor-aligned read bounded by max_offset (ISSUE5-001).
        let (base, bp) = ext.lookup_entry_floor(Offset(350)).unwrap();
        assert_eq!(base, Offset(101));
        let recs = ext.read_records(bp, base, 611, 10).unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].offset, Offset(101));
        assert_eq!(recs[0].offset_span, 500);
        assert_eq!(recs[0].next_offset(), Offset(601));
        assert_eq!(recs[1].offset, Offset(601));
        assert_eq!(recs[1].offset_span, 10);
        assert_eq!(recs[1].next_offset(), Offset(611));
    }

    #[test]
    fn sparse_index_spans_across_multiple_4k_blocks_and_recycles() {
        let mut ext = Extent::with_capacity(ExtentId(0), Offset(50), 32 * 1024, Epoch(0));
        assert_eq!(ext.index.capacity(), 32 * 1024 / 4096 + 1);
        assert_eq!(ext.index.len(), 0);

        let mut expected = Vec::new();
        let payload = Bytes::from(vec![b'x'; 240]); // 256B per entry => 16 entries per 4 KiB
        for i in 0..80u64 {
            let span = if i % 5 == 0 { 7 } else { 1 };
            let r = ext
                .append_entry(payload.clone(), span, 1000 + i * 10)
                .unwrap();
            expected.push(r);
        }
        // 80 * 256 B = 20 KiB => ~5 sparse anchors, far fewer than 80 entries.
        assert!(ext.index.len() >= 5 && ext.index.len() <= 7);

        for r in &expected {
            // Check base offset and last offset inside each entry.
            assert_eq!(
                ext.lookup_entry_floor(r.offset),
                Some((r.offset, r.byte_pos))
            );
            assert_eq!(
                ext.lookup_entry_floor(Offset(r.offset.0 + r.offset_span as u64 - 1)),
                Some((r.offset, r.byte_pos))
            );
        }

        // Exact byte_end_for_offset on a mid-extent entry boundary.
        let cut = expected[42];
        assert_eq!(ext.byte_end_for_offset(cut.offset.0), Some(cut.byte_pos));

        // Recycling via reset drops sparse index length to 0 in O(1).
        ext.reset(ExtentId(1), Offset(500), Epoch(1));
        assert_eq!(ext.index.len(), 0);
        assert_eq!(ext.lookup_entry_floor(Offset(50)), None);
        let fresh = ext
            .append_entry(Bytes::from_static(b"recycled"), 3, 9999)
            .unwrap();
        assert_eq!(fresh.offset, Offset(500));
        assert_eq!(ext.lookup_entry_floor(Offset(502)), Some((Offset(500), 0)));
    }

    #[test]
    fn out_of_order_create_time_lookup_across_sparse_spans() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(100), 32 * 1024, Epoch(1));
        // Emit 3 spans (> 8 KiB) with out-of-order CreateTimes:
        // Span 0: entry 0 has ts=5000 (offset 100..110), entries 1..15 have ts=1000
        // Span 1: entries 16..31 have ts=2000..3500
        // Span 2: entry 32 has ts=4500, entry 33 has ts=6000
        let pad = Bytes::from(vec![b'p'; 240]); // 256B/entry -> 16 entries per 4 KiB
        let r0 = ext.append_entry(pad.clone(), 10, 5000).unwrap();
        assert_eq!(r0.offset, Offset(100));
        for _ in 1..16 {
            ext.append_entry(pad.clone(), 10, 1000).unwrap();
        }
        let mut span1_offsets = Vec::new();
        for j in 0..16u64 {
            let r = ext.append_entry(pad.clone(), 10, 2000 + j * 100).unwrap();
            span1_offsets.push(r.offset);
        }
        let r_4500 = ext.append_entry(pad.clone(), 10, 4500).unwrap();
        let r_6000 = ext.append_entry(pad.clone(), 10, 6000).unwrap();

        assert_eq!(ext.timestamp_bounds(), Some((5000, 6000)));
        // Earliest entry >= 3000 from start is offset 100 (ts=5000 >= 3000)!
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 3000),
            Some((Offset(100), 5000))
        );
        // Earliest entry >= 5001 is r_6000.
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 5001),
            Some((r_6000.offset, 6000))
        );
        // Skipping offset 100 via min_offset=110 must NOT be fooled by offset 100's ts=5000:
        // earliest entry in [110, end) with ts >= 4000 is r_4500!
        assert_eq!(
            ext.lookup_timestamp_in_range(110, u64::MAX, 4000),
            Some((r_4500.offset, 4500))
        );
        // And earliest entry in [110, end) with ts >= 2500 is span1_offsets[5] (ts=2500).
        assert_eq!(
            ext.lookup_timestamp_in_range(110, u64::MAX, 2500),
            Some((span1_offsets[5], 2500))
        );
        // Quorum bound excluding r_6000 must return None for 5500.
        assert_eq!(
            ext.lookup_timestamp_in_range(0, r_6000.offset.0, 5500),
            None
        );
        // Downward trim timestamp_bounds_up_to on out-of-order CreateTime.
        assert_eq!(
            ext.timestamp_bounds_up_to(r_4500.offset.0),
            Some((5000, 5000))
        );
    }

    #[test]
    fn replicate_basic() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let r0 = ext
            .replicate_entry(Offset(0), 0, 5, 1000, Bytes::from_static(b"hello"))
            .unwrap();
        let bp1 = (ENTRY_HEADER_SIZE + 5) as u64;
        let r1 = ext
            .replicate_entry(Offset(5), bp1, 3, 2000, Bytes::from_static(b"world"))
            .unwrap();

        assert_eq!(r0.offset, Offset(0));
        assert_eq!(r0.offset_span, 5);
        assert_eq!(r1.offset, Offset(5));
        assert_eq!(r1.offset_span, 3);
        assert_eq!(ext.entry_count(), 2);
        assert_eq!(ext.offset_span(), 8);
        assert_eq!(ext.next_offset(), Offset(8));
        assert_eq!(ext.lookup_entry_floor(Offset(4)), Some((Offset(0), 0)));
        assert_eq!(ext.lookup_entry_floor(Offset(7)), Some((Offset(5), bp1)));
    }

    #[test]
    fn replicate_rejects_offset_gap_without_advancing_frontier() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let bp1 = (ENTRY_HEADER_SIZE + 5) as u64;
        let err = ext
            .replicate_entry(Offset(1), bp1, 1, 1000, Bytes::from_static(b"second"))
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::ReplicationGap {
                expected_offset: Offset(0),
                received_offset: Offset(1),
                ..
            }
        ));
        assert_eq!(ext.committed_offset(), 0);
        assert_eq!(ext.lookup_entry_floor(Offset(0)), None);

        ext.replicate_entry(Offset(0), 0, 1, 1000, Bytes::from_static(b"first"))
            .unwrap();
        assert_eq!(ext.committed_offset(), 1);
    }

    #[test]
    fn concurrent_duplicate_forwards_have_one_writer() {
        let ext = Arc::new(Extent::with_capacity(
            ExtentId(1),
            Offset(0),
            4096,
            Epoch(0),
        ));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let ext = Arc::clone(&ext);
            handles.push(std::thread::spawn(move || {
                ext.replicate_entry(Offset(0), 0, 1, 1000, Bytes::from_static(b"hello"))
            }));
        }

        let mut successes = 0;
        let mut gaps = 0;
        for handle in handles {
            match handle.join().unwrap() {
                Ok(_) => successes += 1,
                Err(StorageError::ReplicationGap { .. }) => gaps += 1,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        assert_eq!(successes, 1);
        assert_eq!(gaps, 7);
        assert_eq!(ext.committed_offset(), 1);
    }

    #[test]
    fn replicate_rejects_byte_position_gap_without_advancing_frontier() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.replicate_entry(Offset(0), 0, 1, 1000, Bytes::from_static(b"first"))
            .unwrap();
        let expected_bp = (ENTRY_HEADER_SIZE + 5) as u64;
        let err = ext
            .replicate_entry(
                Offset(1),
                expected_bp + 10,
                1,
                1001,
                Bytes::from_static(b"second"),
            )
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::ReplicationPositionMismatch {
                expected_byte_pos,
                received_byte_pos,
                ..
            } if expected_byte_pos == expected_bp && received_byte_pos == expected_bp + 10
        ));
        assert_eq!(ext.committed_offset(), 1);
    }

    #[test]
    fn replicate_matches_append_layout() {
        let primary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let secondary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        let r0 = primary
            .append_entry(Bytes::from_static(b"alpha"), 3, 1000)
            .unwrap();
        let r1 = primary
            .append_entry(Bytes::from_static(b"beta-longer"), 7, 2000)
            .unwrap();

        secondary
            .replicate_entry(
                r0.offset,
                r0.byte_pos,
                r0.offset_span,
                r0.timestamp_ms,
                Bytes::from_static(b"alpha"),
            )
            .unwrap();
        secondary
            .replicate_entry(
                r1.offset,
                r1.byte_pos,
                r1.offset_span,
                r1.timestamp_ms,
                Bytes::from_static(b"beta-longer"),
            )
            .unwrap();

        assert_eq!(primary.committed_data(), secondary.committed_data());
        primary.seal(None);
        secondary.seal(Some(primary.committed_offset()));
        secondary.store_primary_checksum_with_bytes(
            primary.finalized_crc32().unwrap(),
            primary.committed_data().len() as u64,
        );
        assert_eq!(secondary.try_verify_checksum(), Some(true));
    }

    #[test]
    fn correct_seal_offset_clamps_committed_data_on_variable_stride() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        let r0 = ext.append_entry(Bytes::from_static(b"a"), 4, 1000).unwrap();
        let r1 = ext
            .append_entry(Bytes::from_static(b"bb"), 6, 2000)
            .unwrap();
        let _r2 = ext
            .append_entry(Bytes::from_static(b"ccc"), 5, 3000)
            .unwrap();

        assert_eq!(ext.seal(None), 25);
        // Correct seal down to offset 20 (keeping r0 [10..14) and r1 [14..20), dropping r2 [20..25)).
        ext.correct_seal_offset(20);
        assert_eq!(ext.readable_end_offset(), Offset(20));
        assert_eq!(ext.readable_offset_span(), 10);
        let expected_bytes = r1.byte_pos as usize + ENTRY_HEADER_SIZE + 2;
        assert_eq!(ext.committed_data().len(), expected_bytes);
        assert_eq!(ext.timestamp_bounds(), Some((1000, 2000)));
        assert_eq!(
            ext.lookup_entry_floor(Offset(19)),
            Some((r1.offset, r1.byte_pos))
        );
        assert_eq!(ext.lookup_entry_floor(Offset(20)), None);
        let _ = r0;
    }

    #[test]
    fn empty_payloads_fit_without_tail_loss() {
        // Capacity = 400 bytes => 25 empty entries (16 bytes each).
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 400, Epoch(0));
        for i in 0..25u64 {
            let res = extent
                .append(Bytes::new())
                .expect("empty append should fit");
            assert_eq!(res.offset, Offset(i));
            assert_eq!(res.byte_pos, i * ENTRY_HEADER_SIZE as u64);
        }
        assert!(extent.append(Bytes::new()).is_err());

        for i in 0..25u64 {
            assert_eq!(
                extent.lookup_entry_floor(Offset(i)),
                Some((Offset(i), i * ENTRY_HEADER_SIZE as u64))
            );
            let recs = extent.read(i * ENTRY_HEADER_SIZE as u64, 1).unwrap();
            assert_eq!(recs, vec![Bytes::new()]);
        }
    }

    #[test]
    fn autonomous_secondary_seals_and_verifies_via_forward_checksum_bytes() {
        let primary = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        let r0 = primary
            .append_entry(Bytes::from_static(b"alpha"), 5, 1000)
            .unwrap();
        let r1 = primary
            .append_entry(Bytes::from_static(b"beta"), 3, 2000)
            .unwrap();
        primary.seal(None);
        let crc = primary.finalized_crc32().unwrap();
        let bytes = primary.committed_data().len() as u64;

        let secondary = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        secondary
            .replicate_entry(
                r0.offset,
                r0.byte_pos,
                r0.offset_span,
                r0.timestamp_ms,
                Bytes::from_static(b"alpha"),
            )
            .unwrap();
        secondary.store_primary_checksum_with_bytes(crc, bytes);
        assert_eq!(secondary.try_verify_checksum(), None);
        assert!(!secondary.is_sealed());

        secondary
            .replicate_entry(
                r1.offset,
                r1.byte_pos,
                r1.offset_span,
                r1.timestamp_ms,
                Bytes::from_static(b"beta"),
            )
            .unwrap();
        assert_eq!(secondary.try_verify_checksum(), Some(true));
        assert!(secondary.is_sealed());
        assert_eq!(secondary.readable_end_offset(), Offset(18));
    }

    #[test]
    fn timestamp_lookup_duplicate_bounds_and_seal_truncation() {
        let mut ext = Extent::with_capacity(ExtentId(1), Offset(100), 4096, Epoch(1));
        assert_eq!(ext.timestamp_bounds(), None);
        assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 1000), None);

        let ts_list = [1000u64, 2000, 2000, 2000, 3000, 5000, 5000];
        for (i, &ts) in ts_list.iter().enumerate() {
            ext.append_entry(Bytes::from(format!("r{i}")), 1, ts)
                .unwrap();
        }
        assert_eq!(ext.timestamp_bounds(), Some((1000, 5000)));
        assert_eq!(ext.timestamp_bounds_up_to(104), Some((1000, 2000)));

        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 500),
            Some((Offset(100), 1000))
        );
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 1000),
            Some((Offset(100), 1000))
        );
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 1500),
            Some((Offset(101), 2000))
        );
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 2000),
            Some((Offset(101), 2000))
        );
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 2001),
            Some((Offset(104), 3000))
        );
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 5000),
            Some((Offset(105), 5000))
        );
        assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 5001), None);

        assert_eq!(
            ext.lookup_timestamp_in_range(103, 106, 1000),
            Some((Offset(103), 2000))
        );
        assert_eq!(ext.lookup_timestamp_in_range(103, 105, 5000), None);

        ext.seal(None);
        ext.correct_seal_offset(104);
        assert_eq!(ext.timestamp_bounds(), Some((1000, 2000)));
        assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 3000), None);

        ext.reset(ExtentId(2), Offset(200), Epoch(2));
        assert_eq!(ext.timestamp_bounds(), None);
        ext.append_entry(Bytes::from_static(b"fresh"), 1, 9000)
            .unwrap();
        assert_eq!(ext.timestamp_bounds(), Some((9000, 9000)));
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 8000),
            Some((Offset(200), 9000))
        );
    }

    #[test]
    fn append_entries_batch_mixed_spans_and_timestamps() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(50), 4096, Epoch(1));
        let mut raw = Vec::new();
        // Entry 0: LogAppendTime (ts=0), span=1
        raw.extend_from_slice(&encode_entry_header(2, 0, 1));
        raw.extend_from_slice(b"aa");
        // Entry 1: CreateTime (ts=500), span=10
        raw.extend_from_slice(&encode_entry_header(3, 500, 10));
        raw.extend_from_slice(b"bbb");
        // Entry 2: LogAppendTime (ts=0), span=4
        raw.extend_from_slice(&encode_entry_header(1, 0, 4));
        raw.extend_from_slice(b"c");

        let res = ext
            .append_entries_batch(&raw, 3, TimestampType::CreateTime, 2000)
            .unwrap();
        assert_eq!(res.base_offset, Offset(50));
        assert_eq!(res.entry_count, 3);
        assert_eq!(res.offset_span, 15);
        assert_eq!(res.max_timestamp_ms, 500);
        assert_eq!(ext.readable_end_offset(), Offset(65));

        let recs = ext.read_records(0, Offset(50), 0, 10).unwrap();
        assert_eq!(recs.len(), 3);
        assert_eq!(
            (recs[0].offset, recs[0].offset_span, recs[0].timestamp_ms),
            (Offset(50), 1, 0)
        );
        assert_eq!(
            (recs[1].offset, recs[1].offset_span, recs[1].timestamp_ms),
            (Offset(51), 10, 500)
        );
        assert_eq!(
            (recs[2].offset, recs[2].offset_span, recs[2].timestamp_ms),
            (Offset(61), 4, 0)
        );

        // Verify Secondary replicate_raw_batch produces bit-identical arena & CRC32.
        let sec = Extent::with_capacity(ExtentId(1), Offset(50), 4096, Epoch(1));
        let slice = ext.committed_slice(res.byte_pos, res.end_byte_pos);
        let (cnt, span, pbytes, max_ts) = sec
            .replicate_raw_batch(Offset(50), 0, 3, 15, &slice)
            .unwrap();
        assert_eq!((cnt, span, pbytes, max_ts), (3, 15, 6, 500));
        assert_eq!(ext.committed_data(), sec.committed_data());

        // Verify LogAppendTime mode overwrites all entries (including non-zero client ts) with batch_ts.
        let ext_lat = Extent::with_capacity(ExtentId(2), Offset(0), 4096, Epoch(1));
        let res_lat = ext_lat
            .append_entries_batch(&raw, 3, TimestampType::LogAppendTime, 9999)
            .unwrap();
        assert_eq!(res_lat.max_timestamp_ms, 9999);
        let recs_lat = ext_lat.read_records(0, Offset(0), 0, 10).unwrap();
        assert!(recs_lat.iter().all(|r| r.timestamp_ms == 9999));
    }

    #[test]
    fn rb_001_out_of_order_create_time_anchor_aligned_min_offset_across_spans() {
        // RB-001 regression: 256-byte entries (~16 per 4 KiB span), offset_span=1.
        // Span 0 starts with high CreateTime ts=5000 (which used to inflate a prefix-max
        // time_index across all subsequent spans), span 1 has only ts=1000, and span 2
        // has a match ts=3000.
        let ext = Extent::with_capacity(ExtentId(9), Offset(0), 32 * 1024, Epoch(1));
        let payload = Bytes::from(vec![b'x'; 240]); // 16 + 240 = 256 bytes/entry

        // Span 0: offset 0..16 -> [5000, 1000 x15]
        ext.append_entry(payload.clone(), 1, 5000).unwrap();
        for _ in 1..16 {
            ext.append_entry(payload.clone(), 1, 1000).unwrap();
        }
        // Span 1: offset 16..32 -> [1000 x16]
        for _ in 0..16 {
            ext.append_entry(payload.clone(), 1, 1000).unwrap();
        }
        // Span 2: offset 32 -> [3000]
        ext.append_entry(payload.clone(), 1, 3000).unwrap();

        // Confirm offset 16 is an exact span-1 anchor and span 2 starts at offset 32.
        assert!(ext.index.len() >= 3);
        assert_eq!(ext.index.offset_entry(1).0, 16);
        assert_eq!(ext.index.offset_entry(2).0, 32);

        // Anchor-aligned min_offset = 16 must skip span 1 (max=1000) and find offset 32 (ts=3000).
        assert_eq!(
            ext.lookup_timestamp_in_range(16, u64::MAX, 2500),
            Some((Offset(32), 3000))
        );
        // Mid-span min_offset = 1 inside span 0 (skipping entry 0's 5000) must also find offset 32.
        assert_eq!(
            ext.lookup_timestamp_in_range(1, u64::MAX, 2500),
            Some((Offset(32), 3000))
        );
        // Trimmed prefix timestamp_bounds_up_to on non-monotonic extent remains exact.
        assert_eq!(ext.timestamp_bounds_up_to(16), Some((5000, 5000)));
        assert_eq!(ext.timestamp_bounds_up_to(32), Some((5000, 5000)));
        assert_eq!(ext.timestamp_bounds_up_to(33), Some((5000, 5000)));

        // Mid-batch min_offset inside a multi-offset batch must clamp the returned offset
        // to min_offset rather than returning the batch base (< min_offset).
        let ext_batch = Extent::with_capacity(ExtentId(10), Offset(0), 4096, Epoch(1));
        ext_batch
            .append_entry(Bytes::from_static(b"batch-0"), 100, 5000)
            .unwrap();
        assert_eq!(
            ext_batch.lookup_timestamp_in_range(50, u64::MAX, 4000),
            Some((Offset(50), 5000))
        );
    }

    #[test]
    fn crb_004_timestamp_bounds_up_to_straddling_multi_offset_entry() {
        // Non-monotonic extent: Entry 0 [0..10) ts=5000, Entry 1 [10..20) ts=1000.
        let ext_ooo = Extent::with_capacity(ExtentId(11), Offset(0), 4096, Epoch(1));
        ext_ooo
            .append_entry(Bytes::from_static(b"e0"), 10, 5000)
            .unwrap();
        ext_ooo
            .append_entry(Bytes::from_static(b"e1"), 10, 1000)
            .unwrap();
        // Straddling entry 0 -> zero complete entries -> must return None (never inverted Some((5000, 0))).
        assert_eq!(ext_ooo.timestamp_bounds_up_to(5), None);
        assert_eq!(ext_ooo.complete_prefix_end_for_offset(5), Some((0, 0)));
        // Straddling entry 1 -> only entry 0 is complete -> Some((5000, 5000)).
        assert_eq!(ext_ooo.timestamp_bounds_up_to(15), Some((5000, 5000)));
        assert_eq!(ext_ooo.complete_prefix_end_for_offset(15).unwrap().0, 10);

        // Monotonic extent: Entry 0 [0..10) ts=1000, Entry 1 [10..20) ts=5000.
        let ext_mono = Extent::with_capacity(ExtentId(12), Offset(0), 4096, Epoch(1));
        ext_mono
            .append_entry(Bytes::from_static(b"e0"), 10, 1000)
            .unwrap();
        ext_mono
            .append_entry(Bytes::from_static(b"e1"), 10, 5000)
            .unwrap();
        // Must agree identically with non-monotonic branch: exclude straddling entries.
        assert_eq!(ext_mono.timestamp_bounds_up_to(5), None);
        assert_eq!(ext_mono.timestamp_bounds_up_to(15), Some((1000, 1000)));
        assert_eq!(ext_mono.timestamp_bounds_up_to(20), Some((1000, 5000)));
    }
}
