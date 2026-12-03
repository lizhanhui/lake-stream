use std::alloc::{Layout, alloc, dealloc};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

use bytes::Bytes;
use common::errors::StorageError;
use common::errors::{
    ExtentFullSnafu, ExtentSealedSnafu, InternalSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu,
};
use common::types::{Epoch, ExtentId, ExtentState, Offset, StreamRecord};

/// Byte size of the inline record header in the arena and S3 chunks:
/// `[payload_len: u32 BE (4B)][timestamp_ms: u64 BE (8B)]`.
pub const RECORD_HEADER_SIZE: usize = 12;

/// Sentinel for unwritten index entries.
/// We use 0 so the index can be allocated with `alloc_zeroed` (OS provides
/// pre-zeroed pages via MAP_ANONYMOUS at near-zero cost), avoiding a 13M+
/// iteration init loop that caused ~80ms stalls on the hot append path.
/// Actual byte positions are stored as `byte_pos + 1` to distinguish from
/// the sentinel (since byte_pos=0 is valid for the first record).
const INDEX_UNSET: u32 = 0;

/// Sentinel value for `limit`: extent is not sealed.
const LIMIT_OPEN: u64 = u64::MAX;
/// Minimum record size in bytes: 12-byte header (4B length + 8B timestamp) + 0-byte payload.
const MIN_RECORD_SIZE: u32 = RECORD_HEADER_SIZE as u32;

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
        // SAFETY: ptr and layout were produced by alloc() in ArenaBuffer::new().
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

/// Result of a successful append: the logical offset, byte position within the
/// arena, and server-assigned `LogAppendTime` (`timestamp_ms`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Logical offset assigned to this record (start_offset + sequence number).
    pub offset: Offset,
    /// Byte position from the beginning of the arena where this record starts.
    /// The record is stored as `[payload_len: u32 BE][timestamp_ms: u64 BE][payload]` at this position.
    pub byte_pos: u64,
    /// Server-assigned monotonic `LogAppendTime` (Unix epoch milliseconds).
    pub timestamp_ms: u64,
}

/// A lock-free extent backed by a pre-allocated contiguous memory arena.
///
/// # Concurrency Model: Pipelined Group Commit
///
/// Writers use a **leader election + delegation** pattern at the store level:
///
/// 1. **Leader election**: `in_flight.fetch_add(1, Acquire)`. If `prev == 0`, the
///    thread becomes the **active writer** (fast path). If `prev > 0`, an active
///    writer already exists — the thread pushes an `AppendJob` into the channel
///    and returns immediately (slow path).
///
/// 2. **Single-writer append**: The active writer calls `append_inner()` which
///    uses plain loads/stores on cursors (no `fetch_add`, no spin-wait) since
///    single-writer access is guaranteed by the leader election.
///
/// 3. **Batch drain**: After its own append, the leader checks if followers
///    arrived (`in_flight > 1`). If so, it drains the `job_rx` channel and
///    processes all pending jobs as a batch, amortizing synchronization cost.
///
/// This eliminates cache-line bouncing from the old multi-writer spin-wait
/// protocol while maintaining the same lock-free read path.
///
/// # Memory Layout
///
/// ```text
///   ┌───────────────────────────────────────────────────────────┐
///   │  buf: pre-allocated contiguous arena (configurable size)   │
///   │                                                           │
///   │  [len0|payload0][len1|payload1][...][   free space   ]    │
///   │  ^                             ^                          │
///   │  0                       write_cursor                     │
///   └───────────────────────────────────────────────────────────┘
///
///   committed_offset = next offset after last contiguously committed record
///   committed_bytes = byte position up to which all records are fully written
/// ```
///
/// Each record is stored as `[payload_len: u32 BE][payload: [u8; payload_len]]`.
/// Records are self-contained: a reader can walk the arena sequentially by reading
/// the length prefix, advancing by `4 + len` bytes to the next record.
/// This is the same format as the S3 flush layout, enabling zero-copy upload of
/// sealed extents.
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

    /// Number of records appended. Updated by the single active writer.
    record_count: AtomicU64,

    /// Committed offset: the next logical offset after the last contiguously
    /// committed record (exclusive). All offsets in [start_offset, committed_offset)
    /// have been fully written and are safe to read.
    /// Advanced inline in both `append_inner()` (primary) and `replicate()`
    /// (secondary). Replication validates the next expected offset and byte
    /// position before advancing. Watermark ACKs report this contiguous value.
    committed_offset: AtomicU64,

    /// Committed byte position: contiguous byte frontier.
    /// Byte offset up to which all records are fully written. Readers use
    /// this as the upper bound. Advanced inline in both `append_inner()`
    /// (primary) and `replicate()` (secondary).
    committed_bytes: AtomicU64,

    /// Message limit for this extent.
    ///
    /// - `LIMIT_OPEN` (`u64::MAX`): extent is **not sealed**, appends proceed normally.
    /// - Any other value `N`: extent is **sealed** at message count `N`.
    ///   Appends with `record_count < N` are still accepted (late forwarded writes
    ///   within the primary's committed range); appends at or beyond `N` are rejected
    ///   with `ExtentSealed`.
    limit: AtomicU64,

    /// Internal index mapping sequence number → byte position (compressed u32).
    /// Entry i holds the byte_pos for the i-th record appended to this extent.
    /// Capacity = extent_capacity / MIN_RECORD_SIZE.
    index: ExtentIndex,

    /// Bitmap of extent lifecycle flags (AtomicU16):
    /// - `FLAG_INIT_FORWARD` (0x01): prepend ForwardInitExtent before first Forward
    ///   (checked inline during `send_forward()`)
    /// - `FLAG_CHECKSUM_RECEIVED` (0x02): ForwardChecksum received from primary
    ///   (secondary side, checked by `try_verify_checksum()`)
    /// - `FLAG_FLUSHED` (0x04): extent flushed to S3, eligible for eviction
    ///   (set by Primary after upload, by Secondaries on ForwardFlushed)
    /// - `FLAG_STANDALONE_PRIMARY` (0x0100): sealed under standalone RF=1 Primary
    flags: AtomicU16,

    /// Serializes validation and mutation for Forward frames. Normal traffic
    /// arrives on one FIFO connection, but multiple connections can call the
    /// server concurrently. The lock preserves a single Secondary writer.
    replication_lock: Mutex<()>,

    /// Incremental CRC32 hasher.
    ///
    /// Updated inline in both `append_inner()` (primary) and `replicate()`
    /// (secondary). Primary writes are serialized by stream-level leader
    /// election; Secondary writes are serialized by `replication_lock`.
    hasher: UnsafeCell<crc32fast::Hasher>,

    /// Finalized CRC32 checksum.
    /// - **Primary**: set at seal time after all writers drain.
    /// - **Secondary**: stores the primary's CRC32 from ForwardChecksum, used as
    ///   the expected value for verification.
    finalized_crc32: AtomicU32,

    /// Primary's committed byte count received in `ForwardChecksum` (`u64::MAX` if unset).
    /// Allows a Secondary to seal the extent once it has replicated all committed
    /// bytes during autonomous Primary transitions, even if no successor extent
    /// has arrived yet.
    expected_committed_bytes: AtomicU64,

    /// Monotonic timestamp when this extent was marked flushed to S3 (set once).
    /// Used by periodic memory TTL eviction on idle streams.
    flushed_at: OnceLock<Instant>,

    /// Optional RAII reservation against the node-level [`ArenaBudget`].
    /// Dropping this `Extent` automatically releases `capacity` back to the budget.
    _budget_reservation: Option<ArenaReservation>,
}

/// Lock-free atomic node-level arena capacity budget (`0` = unlimited).
///
/// Every `Extent` allocation (active Primary, lazy Secondary, autonomous
/// rollover, or background standby pool) reserves capacity atomically via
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

/// Demand-paged zero-initialized `[AtomicU32]` index backing an [`Extent`].
///
/// On Unix, allocates directly via `mmap(MAP_PRIVATE | MAP_ANONYMOUS)` so the
/// kernel supplies lazy zero-filled pages (~20 µs, no synchronous `memset`, and
/// physical RSS proportional only to written records rather than `capacity`
/// bytes — avoiding ~85 ms stalls and 256 MiB wasted RSS under jemalloc's
/// `alloc_zeroed`).
struct ExtentIndex {
    ptr: NonNull<AtomicU32>,
    len: usize,
    #[cfg(unix)]
    mapped_bytes: usize,
    #[cfg(not(unix))]
    layout: Layout,
}

// SAFETY: `ExtentIndex` uniquely owns a memory region of `len` `AtomicU32`s.
// Concurrent element access is mediated by `AtomicU32` operations.
unsafe impl Send for ExtentIndex {}
unsafe impl Sync for ExtentIndex {}

impl ExtentIndex {
    fn new(len: usize) -> Self {
        let len = len.max(1);
        let byte_len = len
            .checked_mul(std::mem::size_of::<AtomicU32>())
            .expect("index byte size overflow");

        #[cfg(unix)]
        {
            // SAFETY: Anonymous private mapping of `byte_len` zero-filled bytes.
            // `mmap` returns page-aligned memory, which satisfies `AtomicU32`'s
            // 4-byte alignment requirement. `0u32 == INDEX_UNSET`.
            let raw = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    byte_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if raw == libc::MAP_FAILED || raw.is_null() {
                let layout = Layout::from_size_align(byte_len, std::mem::align_of::<AtomicU32>())
                    .expect("invalid index layout");
                std::alloc::handle_alloc_error(layout);
            }
            Self {
                ptr: NonNull::new(raw as *mut AtomicU32).unwrap(),
                len,
                mapped_bytes: byte_len,
            }
        }

        #[cfg(not(unix))]
        {
            let layout = Layout::from_size_align(byte_len, std::mem::align_of::<AtomicU32>())
                .expect("invalid index layout");
            // SAFETY: layout is valid, nonzero size. alloc_zeroed returns zeroed memory.
            let raw = unsafe { std::alloc::alloc_zeroed(layout) };
            if raw.is_null() {
                std::alloc::handle_alloc_error(layout);
            }
            Self {
                ptr: NonNull::new(raw as *mut AtomicU32).unwrap(),
                len,
                layout,
            }
        }
    }
}

impl std::ops::Deref for ExtentIndex {
    type Target = [AtomicU32];

    #[inline]
    fn deref(&self) -> &[AtomicU32] {
        // SAFETY: `ptr` points to `len` initialized `AtomicU32` elements for the
        // lifetime of `self`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for ExtentIndex {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            libc::munmap(self.ptr.as_ptr() as *mut libc::c_void, self.mapped_bytes);
        }
        #[cfg(not(unix))]
        unsafe {
            dealloc(self.ptr.as_ptr() as *mut u8, self.layout);
        }
    }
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
            capacity >= MIN_RECORD_SIZE,
            "extent capacity ({capacity}) must be >= MIN_RECORD_SIZE ({MIN_RECORD_SIZE})"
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

        // Allocate the index directly via mmap(MAP_PRIVATE | MAP_ANONYMOUS) on
        // Unix so the OS provides lazy zero-filled pages (~20 µs, no synchronous
        // memset under jemalloc). INDEX_UNSET == 0, so zeroed memory is correct.
        let index_capacity = (capacity / MIN_RECORD_SIZE).max(1) as usize;
        let index = ExtentIndex::new(index_capacity);

        Self {
            id,
            start_offset,
            epoch,
            arena,
            buf,
            capacity,
            write_cursor: AtomicU64::new(0),
            record_count: AtomicU64::new(0),
            committed_offset: AtomicU64::new(start_offset.0),
            committed_bytes: AtomicU64::new(0),
            limit: AtomicU64::new(LIMIT_OPEN),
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
    /// and can be safely recycled. Returns `false` if any `Bytes` slices from
    /// `read()` or `committed_data()` are still alive.
    pub fn can_recycle(&self) -> bool {
        Arc::strong_count(&self.arena) == 1
    }

    /// Reset this extent for reuse with a new identity. O(1) cost — only
    /// resets atomics and the CRC32 hasher; arena and index memory are reused
    /// as-is (stale data is overwritten in order before it could be read).
    ///
    /// Requires `&mut self` — the extent must not be in the active extent list.
    pub fn reset(&mut self, id: ExtentId, start_offset: Offset, epoch: Epoch) {
        self.id = id;
        self.start_offset = start_offset;
        self.epoch = epoch;
        self.write_cursor.store(0, Ordering::Relaxed);
        self.record_count.store(0, Ordering::Relaxed);
        self.committed_offset
            .store(start_offset.0, Ordering::Relaxed);
        self.committed_bytes.store(0, Ordering::Relaxed);
        self.limit.store(LIMIT_OPEN, Ordering::Relaxed);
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

    /// Append a message using the current wall-clock timestamp.
    ///
    /// In production, the store layer performs stream-level leader election,
    /// obtains a monotonic timestamp from `Stream::next_timestamp_ms()`, and
    /// calls `append_inner()` directly. This method is a convenience wrapper
    /// for unit tests where single-threaded access is guaranteed.
    pub fn append(&self, payload: Bytes) -> Result<AppendResult, StorageError> {
        self.append_inner(payload, Self::wall_clock_ms())
    }

    /// Append a message with an explicit `timestamp_ms` (for deterministic tests
    /// and single-writer callers).
    pub fn append_with_timestamp(
        &self,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        self.append_inner(payload, timestamp_ms)
    }

    /// Single-writer append: plain loads/stores on cursors.
    ///
    /// # Safety contract
    ///
    /// Must be called by at most one thread at a time. In production, this is
    /// guaranteed by the store-level leader election (`in_flight` counter).
    /// In tests/benchmarks, single-threaded or `append()` wrapper provides
    /// the guarantee.
    pub(crate) fn append_inner(
        &self,
        payload: Bytes,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        // Check seal limit.
        let limit = self.limit.load(Ordering::Acquire);
        if limit != LIMIT_OPEN {
            let current = self.record_count.load(Ordering::Relaxed);
            if current >= limit {
                return Err(ExtentSealedSnafu { extent_id: self.id }.build());
            }
        }

        let payload_len = payload.len();
        // Record layout: [len: u32 BE (4B)][timestamp_ms: u64 BE (8B)][payload: payload_len bytes]
        let record_len = RECORD_HEADER_SIZE + payload_len;

        // 1. Reserve byte slot (plain load + store, single writer).
        let byte_pos = self.write_cursor.load(Ordering::Relaxed);
        if byte_pos + record_len as u64 > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }
        self.write_cursor
            .store(byte_pos + record_len as u64, Ordering::Relaxed);

        // 2. Reserve logical sequence number (plain load + store, single writer).
        let seq = self.record_count.load(Ordering::Relaxed);
        self.record_count.store(seq + 1, Ordering::Relaxed);

        let mut header = [0u8; RECORD_HEADER_SIZE];
        header[0..4].copy_from_slice(&(payload_len as u32).to_be_bytes());
        header[4..12].copy_from_slice(&timestamp_ms.to_be_bytes());

        // 3. Write record into reserved region.
        unsafe {
            let dst = self.buf.add(byte_pos as usize);
            std::ptr::copy_nonoverlapping(header.as_ptr(), dst, RECORD_HEADER_SIZE);
            if payload_len > 0 {
                std::ptr::copy_nonoverlapping(
                    payload.as_ref().as_ptr(),
                    dst.add(RECORD_HEADER_SIZE),
                    payload_len,
                );
            }
        }

        // 3b. Update incremental CRC32 with the same [len][timestamp_ms][payload] bytes.
        // Single-writer guarantee means no contention on the hasher.
        unsafe {
            let h = &mut *self.hasher.get();
            h.update(&header);
            if payload_len > 0 {
                h.update(&payload);
            }
        }

        // 4. Update committed state directly (single writer, no spin-wait needed).
        let new_committed_bytes = byte_pos + record_len as u64;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);
        self.index_record(seq, byte_pos);
        self.committed_offset
            .store(self.start_offset.0 + seq + 1, Ordering::Release);

        Ok(AppendResult {
            offset: Offset(self.start_offset.0 + seq),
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

    /// Validate that `raw_records` (client `AppendBatch` wire payload) contains
    /// exactly `record_count` contiguous `[len: u32 BE][payload]` records whose
    /// total byte length equals `raw_records.len()`.
    fn validate_raw_client_batch(
        raw_records: &[u8],
        record_count: u32,
    ) -> Result<(), StorageError> {
        let mut pos = 0usize;
        for idx in 0..record_count {
            if pos + 4 > raw_records.len() {
                return Err(common::errors::InvalidFrameSnafu {
                    message: format!(
                        "truncated batch payload: expected {record_count} records, truncated at record {idx} length prefix"
                    ),
                }
                .build());
            }
            let len = u32::from_be_bytes([
                raw_records[pos],
                raw_records[pos + 1],
                raw_records[pos + 2],
                raw_records[pos + 3],
            ]) as usize;
            pos += 4;
            if pos + len > raw_records.len() {
                return Err(common::errors::InvalidFrameSnafu {
                    message: format!(
                        "truncated batch payload: record {idx} declares {len} bytes, only {} remaining",
                        raw_records.len() - pos
                    ),
                }
                .build());
            }
            pos += len;
        }
        if pos != raw_records.len() {
            return Err(common::errors::InvalidFrameSnafu {
                message: format!(
                    "malformed batch payload: {} trailing byte(s) after {record_count} records",
                    raw_records.len() - pos
                ),
            }
            .build());
        }
        Ok(())
    }

    /// Validate that `raw_arena_records` (`ForwardBatch` wire payload) contains
    /// exactly `record_count` contiguous `[len: u32 BE][timestamp_ms: u64 BE][payload]`
    /// records whose total byte length equals `raw_arena_records.len()`.
    /// Returns the maximum `timestamp_ms` observed in the batch.
    fn validate_raw_arena_batch(
        raw_arena_records: &[u8],
        record_count: u32,
    ) -> Result<u64, StorageError> {
        let mut pos = 0usize;
        let mut max_ts = 0u64;
        for idx in 0..record_count {
            if pos + RECORD_HEADER_SIZE > raw_arena_records.len() {
                return Err(common::errors::InvalidFrameSnafu {
                    message: format!(
                        "truncated arena batch payload: expected {record_count} records, truncated at record {idx} header"
                    ),
                }
                .build());
            }
            let len = u32::from_be_bytes([
                raw_arena_records[pos],
                raw_arena_records[pos + 1],
                raw_arena_records[pos + 2],
                raw_arena_records[pos + 3],
            ]) as usize;
            let ts = u64::from_be_bytes(
                raw_arena_records[pos + 4..pos + RECORD_HEADER_SIZE]
                    .try_into()
                    .unwrap(),
            );
            max_ts = max_ts.max(ts);
            pos += RECORD_HEADER_SIZE;
            if pos + len > raw_arena_records.len() {
                return Err(common::errors::InvalidFrameSnafu {
                    message: format!(
                        "truncated arena batch payload: record {idx} declares {len} bytes, only {} remaining",
                        raw_arena_records.len() - pos
                    ),
                }
                .build());
            }
            pos += len;
        }
        if pos != raw_arena_records.len() {
            return Err(common::errors::InvalidFrameSnafu {
                message: format!(
                    "malformed arena batch payload: {} trailing byte(s) after {record_count} records",
                    raw_arena_records.len() - pos
                ),
            }
            .build());
        }
        Ok(max_ts)
    }

    /// Single-writer contiguous batch append of `record_count` client-formatted records
    /// (`[len: u32 BE][payload]...`), stamping each record inline with `timestamp_ms`.
    ///
    /// Writes `[len: u32 BE][timestamp_ms: u64 BE][payload]` into the arena, performs
    /// a single SIMD `crc32fast::Hasher::update` over the written arena slice, populates
    /// index entries for all `record_count` records, and advances committed state once.
    ///
    /// Returns `(AppendResult, end_byte_pos)` so the caller can zero-copy slice
    /// `extent.committed_slice(res.byte_pos, end_byte_pos)` for `ForwardBatch`.
    pub(crate) fn append_raw_batch(
        &self,
        raw_client_records: &[u8],
        record_count: u32,
        timestamp_ms: u64,
    ) -> Result<(AppendResult, u64), StorageError> {
        if record_count == 0 {
            return Err(common::errors::InvalidFrameSnafu {
                message: "append_raw_batch requires record_count > 0",
            }
            .build());
        }

        let limit = self.limit.load(Ordering::Acquire);
        let seq = self.record_count.load(Ordering::Relaxed);
        if limit != LIMIT_OPEN && seq.saturating_add(record_count as u64) > limit {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let byte_pos = self.write_cursor.load(Ordering::Relaxed);
        // Each client record adds an 8-byte timestamp_ms in the arena layout.
        let batch_arena_bytes = raw_client_records
            .len()
            .checked_add(8usize.saturating_mul(record_count as usize))
            .ok_or_else(|| {
                common::errors::InvalidFrameSnafu {
                    message: "batch byte length overflow",
                }
                .build()
            })? as u64;
        if byte_pos + batch_arena_bytes > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        Self::validate_raw_client_batch(raw_client_records, record_count)?;

        let ts_bytes = timestamp_ms.to_be_bytes();
        let mut src_pos = 0usize;
        let mut dst_pos = byte_pos as usize;

        // 1. Copy client records into arena with inline 8-byte timestamps.
        unsafe {
            for _ in 0..record_count {
                let len_bytes = &raw_client_records[src_pos..src_pos + 4];
                let len =
                    u32::from_be_bytes([len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]])
                        as usize;
                let dst = self.buf.add(dst_pos);
                std::ptr::copy_nonoverlapping(len_bytes.as_ptr(), dst, 4);
                std::ptr::copy_nonoverlapping(ts_bytes.as_ptr(), dst.add(4), 8);
                if len > 0 {
                    std::ptr::copy_nonoverlapping(
                        raw_client_records.as_ptr().add(src_pos + 4),
                        dst.add(RECORD_HEADER_SIZE),
                        len,
                    );
                }
                src_pos += 4 + len;
                dst_pos += RECORD_HEADER_SIZE + len;
            }
            // Single SIMD CRC32 update over the newly written arena slice.
            let written = std::slice::from_raw_parts(
                self.buf.add(byte_pos as usize),
                batch_arena_bytes as usize,
            );
            (&mut *self.hasher.get()).update(written);
        }

        // 2. Advance cursors and populate internal compressed index.
        let new_byte_pos = byte_pos + batch_arena_bytes;
        let new_seq = seq + record_count as u64;
        self.write_cursor.store(new_byte_pos, Ordering::Relaxed);
        self.record_count.store(new_seq, Ordering::Relaxed);
        self.committed_bytes.store(new_byte_pos, Ordering::Release);

        let mut src_rel = 0usize;
        let mut arena_rel = 0u64;
        for i in 0..record_count as u64 {
            self.index_record(seq + i, byte_pos + arena_rel);
            let len = u32::from_be_bytes([
                raw_client_records[src_rel],
                raw_client_records[src_rel + 1],
                raw_client_records[src_rel + 2],
                raw_client_records[src_rel + 3],
            ]) as usize;
            src_rel += 4 + len;
            arena_rel += (RECORD_HEADER_SIZE + len) as u64;
        }
        self.committed_offset
            .store(self.start_offset.0 + new_seq, Ordering::Release);

        Ok((
            AppendResult {
                offset: Offset(self.start_offset.0 + seq),
                byte_pos,
                timestamp_ms,
            },
            new_byte_pos,
        ))
    }

    /// Replicate a record at the exact position and timestamp assigned by the primary.
    ///
    /// This method is used by secondaries to write records at the same
    /// `byte_pos`, `timestamp_ms`, and logical offset as the primary, ensuring
    /// bit-for-bit identical arena layouts across replicas.
    pub fn replicate(
        &self,
        offset: Offset,
        byte_pos: u64,
        timestamp_ms: u64,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        // Reject stale Forward frames from a previous extent (offset < start_offset).
        if offset.0 < self.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward: offset {} < extent start_offset {}",
                    offset.0, self.start_offset.0
                ),
            }
            .build());
        }
        let seq = offset.0 - self.start_offset.0;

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

        // Check seal limit (limit is count-based).
        let limit = self.limit.load(Ordering::Acquire);
        if limit != LIMIT_OPEN && seq >= limit {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let payload_len = payload.len();
        let record_len = RECORD_HEADER_SIZE + payload_len;

        // Check capacity.
        if byte_pos + record_len as u64 > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let mut header = [0u8; RECORD_HEADER_SIZE];
        header[0..4].copy_from_slice(&(payload_len as u32).to_be_bytes());
        header[4..12].copy_from_slice(&timestamp_ms.to_be_bytes());

        // Write record at exact byte_pos (same layout as append).
        unsafe {
            let dst = self.buf.add(byte_pos as usize);
            std::ptr::copy_nonoverlapping(header.as_ptr(), dst, RECORD_HEADER_SIZE);
            if payload_len > 0 {
                std::ptr::copy_nonoverlapping(
                    payload.as_ref().as_ptr(),
                    dst.add(RECORD_HEADER_SIZE),
                    payload_len,
                );
            }
        }

        let count = self.record_count.load(Ordering::Relaxed);
        self.record_count.store(count + 1, Ordering::Relaxed);

        unsafe {
            let h = &mut *self.hasher.get();
            h.update(&header);
            if payload_len > 0 {
                h.update(&payload);
            }
        }

        let new_committed_bytes = byte_pos + record_len as u64;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);
        self.index_record(seq, byte_pos);
        self.committed_offset
            .store(self.start_offset.0 + seq + 1, Ordering::Release);

        Ok(AppendResult {
            offset,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Replicate a batch of contiguous records `(offset, byte_pos, timestamp_ms, payload)`
    /// under a single `replication_lock` acquisition, returning
    /// `(count, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_batch(
        &self,
        records: &[(Offset, u64, u64, &[u8])],
    ) -> Result<(usize, u64, u64), StorageError> {
        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut expected_offset = self.committed_offset.load(Ordering::Acquire);
        let mut expected_byte_pos = self.committed_bytes.load(Ordering::Acquire);
        let mut count = self.record_count.load(Ordering::Relaxed);
        let limit = self.limit.load(Ordering::Acquire);
        let mut total_payload_bytes = 0u64;
        let mut max_ts = 0u64;

        for &(offset, byte_pos, timestamp_ms, payload) in records {
            if offset.0 < self.start_offset.0 {
                return Err(InternalSnafu {
                    message: format!(
                        "stale forward: offset {} < extent start_offset {}",
                        offset.0, self.start_offset.0
                    ),
                }
                .build());
            }
            let seq = offset.0 - self.start_offset.0;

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
            if limit != LIMIT_OPEN && seq >= limit {
                return Err(ExtentSealedSnafu { extent_id: self.id }.build());
            }

            let payload_len = payload.len();
            let record_len = RECORD_HEADER_SIZE + payload_len;
            if byte_pos + record_len as u64 > self.capacity as u64 {
                return Err(ExtentFullSnafu { extent_id: self.id }.build());
            }

            let mut header = [0u8; RECORD_HEADER_SIZE];
            header[0..4].copy_from_slice(&(payload_len as u32).to_be_bytes());
            header[4..12].copy_from_slice(&timestamp_ms.to_be_bytes());

            unsafe {
                let dst = self.buf.add(byte_pos as usize);
                std::ptr::copy_nonoverlapping(header.as_ptr(), dst, RECORD_HEADER_SIZE);
                if payload_len > 0 {
                    std::ptr::copy_nonoverlapping(
                        payload.as_ptr(),
                        dst.add(RECORD_HEADER_SIZE),
                        payload_len,
                    );
                }
            }

            count += 1;
            self.record_count.store(count, Ordering::Relaxed);

            unsafe {
                let h = &mut *self.hasher.get();
                h.update(&header);
                if payload_len > 0 {
                    h.update(payload);
                }
            }

            let new_committed_bytes = byte_pos + record_len as u64;
            self.committed_bytes
                .store(new_committed_bytes, Ordering::Release);
            self.index_record(seq, byte_pos);
            let new_committed_offset = self.start_offset.0 + seq + 1;
            self.committed_offset
                .store(new_committed_offset, Ordering::Release);

            expected_offset = new_committed_offset;
            expected_byte_pos = new_committed_bytes;
            total_payload_bytes += payload_len as u64;
            max_ts = max_ts.max(timestamp_ms);
        }

        Ok((records.len(), total_payload_bytes, max_ts))
    }

    /// Replicate a contiguous `ForwardBatch` payload
    /// (`[len: u32 BE][timestamp_ms: u64 BE][payload]...`) at `(start_offset, start_byte_pos)`
    /// under a single `replication_lock`: single contiguous `memcpy` + single SIMD
    /// `crc32.update` + index populate.
    ///
    /// Returns `(count, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_raw_batch(
        &self,
        start_offset: Offset,
        start_byte_pos: u64,
        record_count: u32,
        raw_arena_records: &[u8],
    ) -> Result<(usize, u64, u64), StorageError> {
        if record_count == 0 {
            return Err(common::errors::InvalidFrameSnafu {
                message: "replicate_raw_batch requires record_count > 0",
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
        let seq = start_offset.0 - self.start_offset.0;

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

        let limit = self.limit.load(Ordering::Acquire);
        if limit != LIMIT_OPEN && seq.saturating_add(record_count as u64) > limit {
            return Err(ExtentSealedSnafu { extent_id: self.id }.build());
        }

        let batch_bytes = raw_arena_records.len() as u64;
        if start_byte_pos + batch_bytes > self.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: self.id }.build());
        }

        let max_ts = Self::validate_raw_arena_batch(raw_arena_records, record_count)?;

        unsafe {
            let dst = self.buf.add(start_byte_pos as usize);
            std::ptr::copy_nonoverlapping(raw_arena_records.as_ptr(), dst, raw_arena_records.len());
            (&mut *self.hasher.get()).update(raw_arena_records);
        }

        let new_count = self.record_count.load(Ordering::Relaxed) + record_count as u64;
        self.record_count.store(new_count, Ordering::Relaxed);
        let new_committed_bytes = start_byte_pos + batch_bytes;
        self.committed_bytes
            .store(new_committed_bytes, Ordering::Release);

        let mut rel = 0usize;
        let mut total_payload_bytes = 0u64;
        for i in 0..record_count as u64 {
            self.index_record(seq + i, start_byte_pos + rel as u64);
            let len = u32::from_be_bytes([
                raw_arena_records[rel],
                raw_arena_records[rel + 1],
                raw_arena_records[rel + 2],
                raw_arena_records[rel + 3],
            ]) as usize;
            total_payload_bytes += len as u64;
            rel += RECORD_HEADER_SIZE + len;
        }
        self.committed_offset
            .store(start_offset.0 + record_count as u64, Ordering::Release);

        Ok((record_count as usize, total_payload_bytes, max_ts))
    }

    /// Read `count` records starting from the given byte position and base offset in the arena.
    ///
    /// Returns zero-copy `StreamRecord`s referencing the arena buffer.
    /// Only data within the committed byte range is visible.
    pub fn read_records(
        &self,
        byte_pos: u64,
        base_offset: Offset,
        count: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let committed_byte_pos = self.committed_bytes.load(Ordering::Acquire) as usize;
        let mut pos = byte_pos as usize;

        if pos >= committed_byte_pos {
            return Ok(Vec::new());
        }

        let mut result = Vec::with_capacity(count as usize);
        let arena = self.arena_as_bytes();

        for i in 0..count {
            if pos + RECORD_HEADER_SIZE > committed_byte_pos {
                break;
            }

            let len =
                u32::from_be_bytes([arena[pos], arena[pos + 1], arena[pos + 2], arena[pos + 3]])
                    as usize;
            let timestamp_ms =
                u64::from_be_bytes(arena[pos + 4..pos + RECORD_HEADER_SIZE].try_into().unwrap());

            let payload_start = pos + RECORD_HEADER_SIZE;
            let payload_end = payload_start + len;

            if payload_end > committed_byte_pos {
                break;
            }

            result.push(StreamRecord {
                offset: Offset(base_offset.0 + i as u64),
                timestamp_ms,
                payload: arena.slice(payload_start..payload_end),
            });
            pos = payload_end;
        }

        Ok(result)
    }

    /// Zero-copy wire slice for `ReadResp` bulk payload: walks up to `count`
    /// records starting at `byte_pos` without exceeding `max_bytes` (while always
    /// emitting at least 1 record if available) and returns
    /// `(emitted_count, total_payload_bytes, arena_wire_slice)`.
    ///
    /// Because the arena format `[len: u32 BE][timestamp_ms: u64 BE][payload]`
    /// matches `ReadResp`'s bulk payload wire format identically, `handle_read`
    /// transmits the slice directly via `writev` with zero copies.
    pub fn read_wire_slice(
        &self,
        byte_pos: u64,
        count: u32,
        max_bytes: usize,
    ) -> (u32, u64, Bytes) {
        let committed_byte_pos = self.committed_bytes.load(Ordering::Acquire) as usize;
        let start_pos = byte_pos as usize;
        if count == 0 || start_pos >= committed_byte_pos {
            return (0, 0, Bytes::new());
        }

        let arena = self.arena_as_bytes();
        let mut pos = start_pos;
        let mut emitted = 0u32;
        let mut payload_bytes = 0u64;

        for _ in 0..count {
            if pos + RECORD_HEADER_SIZE > committed_byte_pos {
                break;
            }
            let len =
                u32::from_be_bytes([arena[pos], arena[pos + 1], arena[pos + 2], arena[pos + 3]])
                    as usize;
            let rec_end = pos + RECORD_HEADER_SIZE + len;
            if rec_end > committed_byte_pos {
                break;
            }
            let next_total = rec_end - start_pos;
            if emitted > 0 && next_total > max_bytes {
                break;
            }
            emitted += 1;
            payload_bytes += len as u64;
            pos = rec_end;
        }

        if emitted == 0 {
            (0, 0, Bytes::new())
        } else {
            (emitted, payload_bytes, arena.slice(start_pos..pos))
        }
    }

    /// Read `count` payloads starting from the given byte position in the arena.
    pub fn read(&self, byte_pos: u64, count: u32) -> Result<Vec<Bytes>, StorageError> {
        Ok(self
            .read_records(byte_pos, Offset(0), count)?
            .into_iter()
            .map(|r| r.payload)
            .collect())
    }

    /// Read the inline `timestamp_ms` of the `seq`-th committed record (0-based
    /// within this extent) in O(1) via `ExtentIndex`.
    #[inline]
    pub fn record_timestamp_at_seq(&self, seq: u64) -> Option<u64> {
        let byte_pos = self.index_lookup(seq)? as usize;
        let committed_byte_pos = self.committed_bytes.load(Ordering::Acquire) as usize;
        if byte_pos + RECORD_HEADER_SIZE > committed_byte_pos {
            return None;
        }
        // SAFETY: `byte_pos + RECORD_HEADER_SIZE <= committed_byte_pos <= capacity`,
        // and the Acquire load of `index_lookup` synchronizes with the writer's
        // Release store after writing the record header into `self.buf`.
        let ts_bytes = unsafe {
            let ptr = self.buf.add(byte_pos + 4);
            std::slice::from_raw_parts(ptr, 8)
        };
        Some(u64::from_be_bytes(ts_bytes.try_into().unwrap()))
    }

    /// Return `(min_timestamp_ms, max_timestamp_ms)` for the committed prefix
    /// `[start_offset, min(end_offset, readable_end_offset))` in O(1), or `None`
    /// if the prefix contains 0 records.
    pub fn timestamp_bounds_up_to(&self, end_offset: u64) -> Option<(u64, u64)> {
        let count = end_offset
            .saturating_sub(self.start_offset.0)
            .min(self.readable_count());
        if count == 0 {
            return None;
        }
        let min_ts = self.record_timestamp_at_seq(0)?;
        let max_ts = self.record_timestamp_at_seq(count - 1)?;
        Some((min_ts, max_ts))
    }

    /// Return `(min_timestamp_ms, max_timestamp_ms)` across all externally
    /// readable records in this extent in O(1), or `None` if empty.
    pub fn timestamp_bounds(&self) -> Option<(u64, u64)> {
        self.timestamp_bounds_up_to(self.readable_end_offset().0)
    }

    /// Binary-search records in `[max(start_offset, min_offset), min(readable_end_offset, max_offset_exclusive))`
    /// for the smallest offset whose `timestamp_ms >= target_ts`.
    ///
    /// Returns `Some((offset, matched_timestamp_ms))` on hit, or `None` if no
    /// record in the bounded range has `timestamp_ms >= target_ts`.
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

        let lo_seq = lo_offset - self.start_offset.0;
        let hi_seq = readable_end - self.start_offset.0;

        // O(1) upper bound rejection.
        if self.record_timestamp_at_seq(hi_seq - 1)? < target_ts {
            return None;
        }
        // O(1) lower bound shortcut (exact match on first visible record).
        let first_ts = self.record_timestamp_at_seq(lo_seq)?;
        if first_ts >= target_ts {
            return Some((Offset(lo_offset), first_ts));
        }

        // Standard lower-bound binary search over [lo_seq, hi_seq).
        let mut left = lo_seq;
        let mut right = hi_seq;
        while left < right {
            let mid = left + (right - left) / 2;
            let ts = self.record_timestamp_at_seq(mid)?;
            if ts < target_ts {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        if left < hi_seq {
            let ts = self.record_timestamp_at_seq(left)?;
            Some((Offset(self.start_offset.0 + left), ts))
        } else {
            None
        }
    }

    /// Record byte_pos in the internal index. Called after successful commit.
    /// Stores `byte_pos + 1` to distinguish from the zero sentinel (INDEX_UNSET).
    fn index_record(&self, seq: u64, byte_pos: u64) {
        let idx = seq as usize;
        if idx < self.index.len() {
            self.index[idx].store(byte_pos as u32 + 1, Ordering::Release);
        }
    }

    /// Lookup byte_pos from the internal index.
    ///
    /// Returns `None` if `seq` is out of bounds or the entry has not been
    /// committed yet (still holds the sentinel value 0).
    /// Decodes the stored `byte_pos + 1` encoding back to the real byte_pos.
    pub fn index_lookup(&self, seq: u64) -> Option<u64> {
        // Bound lookups by records actually committed in the current extent
        // generation so recycled pool arenas (whose ExtentIndex is not zeroed
        // on reset()) can never return stale prior-generation byte offsets.
        let committed_count = self
            .committed_offset
            .load(Ordering::Acquire)
            .saturating_sub(self.start_offset.0);
        if seq >= committed_count {
            return None;
        }
        let idx = seq as usize;
        if idx >= self.index.len() {
            return None;
        }
        let val = self.index[idx].load(Ordering::Acquire);
        if val == INDEX_UNSET {
            None
        } else {
            Some((val - 1) as u64)
        }
    }

    /// Create a `Bytes` view of the entire arena buffer.
    ///
    /// The returned `Bytes` holds an `Arc` clone of the arena buffer,
    /// so the memory stays alive as long as any derived slice is held by a reader.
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

    /// Seal this extent by setting `limit` to the maximum number of messages
    /// it will accept.
    ///
    /// If `committed_offset` is provided (from SM/primary), the limit is
    /// `committed_offset - start_offset`. This allows secondaries to accept late
    /// forwarded appends up to the primary's committed offset.
    ///
    /// If `None` (primary sealing itself), we set `limit` to the current
    /// `record_count`. The caller (stream-level leader) must ensure all in-flight
    /// work is drained before calling seal.
    pub fn seal(&self, committed_offset: Option<u64>) -> u64 {
        if let Some(offset) = committed_offset {
            // Secondary path: SM provides the authoritative committed offset.
            let count = offset.saturating_sub(self.start_offset.0);
            match self.limit.compare_exchange(
                LIMIT_OPEN,
                count,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => self.start_offset.0 + count,
                Err(limit) => self.start_offset.0 + limit,
            }
        } else {
            // Primary path: seal atomically.
            //
            // Step 1: Set limit to current record_count. This prevents any NEW
            // appender from passing the sealed check.
            let preliminary = self.record_count.load(Ordering::Acquire);
            match self.limit.compare_exchange(
                LIMIT_OPEN,
                preliminary,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => {}
                Err(limit) => {
                    // Already sealed (e.g., concurrent seal call).
                    return self.start_offset.0 + limit;
                }
            }

            // Step 2: Read the true final record_count and update limit.
            // The caller ensures no writer is active (stream-level in_flight == 0).
            let final_count = self.record_count.load(Ordering::Acquire);
            if final_count > preliminary {
                self.limit.store(final_count, Ordering::Release);
            }

            // Finalize incremental CRC32 (primary path — all writers drained).
            self.finalize_crc32();

            self.start_offset.0 + final_count
        }
    }

    /// Whether this extent is sealed.
    pub fn is_sealed(&self) -> bool {
        self.limit.load(Ordering::Acquire) != LIMIT_OPEN
    }

    /// Correct the seal point to an authoritative committed offset (DR path).
    ///
    /// During fallback seal, a secondary may have sealed at its own local offset
    /// which can be higher than the quorum-committed offset determined by SM.
    /// This method forces the limit down to match SM's authoritative end_offset.
    /// Only takes effect if the extent is already sealed and the current limit
    /// exceeds the requested count (i.e., a downward correction). No-op if
    /// the extent is not sealed or the limit is already at or below the target.
    pub fn correct_seal_offset(&self, end_offset: u64) {
        let count = end_offset.saturating_sub(self.start_offset.0);
        loop {
            let current = self.limit.load(Ordering::Acquire);
            if current == LIMIT_OPEN || current <= count {
                return; // not sealed or already at/below target
            }
            match self
                .limit
                .compare_exchange(current, count, Ordering::Release, Ordering::Acquire)
            {
                Ok(_) => return,
                Err(_) => continue, // concurrent modification, retry
            }
        }
    }

    /// Returns the finalized CRC32 checksum computed incrementally during primary
    /// appends, or `None` if this extent has not been sealed on the primary path.
    pub fn finalized_crc32(&self) -> Option<u32> {
        let crc = self.finalized_crc32.load(Ordering::Acquire);
        if crc == 0 && self.limit.load(Ordering::Acquire) == LIMIT_OPEN {
            // Not sealed yet — no finalized checksum.
            return None;
        }
        Some(crc)
    }

    /// Finalize the incremental CRC32 hasher and store the result.
    ///
    /// Called at seal time on the primary (all writers drained). On secondaries,
    /// called by `try_verify_checksum()` after `try_advance_committed()` has caught up.
    ///
    /// # Safety contract
    ///
    /// Must not be called while a writer is concurrently appending/replicating.
    /// On the primary, seal ensures `in_flight == 0`. On the secondary, this is
    /// called from the same sequential connection read loop as `replicate()`.
    fn finalize_crc32(&self) {
        let crc = unsafe { (*self.hasher.get()).clone().finalize() };
        self.finalized_crc32.store(crc, Ordering::Release);
    }

    /// Store the primary's CRC32 checksum and committed byte count from a
    /// `ForwardChecksum` frame.
    ///
    /// When the Secondary reaches `committed_bytes`, `try_verify_checksum()`
    /// can automatically seal the extent (autonomous transition) and verify
    /// the checksum without waiting for an SM seal RPC.
    pub fn store_primary_checksum_with_bytes(&self, crc32: u32, committed_bytes: u64) {
        self.finalized_crc32.store(crc32, Ordering::Release);
        self.expected_committed_bytes
            .store(committed_bytes, Ordering::Release);
        self.flags
            .fetch_or(FLAG_CHECKSUM_RECEIVED, Ordering::Release);
    }

    /// Attempt to verify the CRC32 checksum against the primary's value.
    ///
    /// Returns:
    /// - `None` if not ready (ForwardChecksum not received or not all records hashed)
    /// - `Some(true)` if CRC32 matches the primary's value
    /// - `Some(false)` if mismatch detected
    ///
    /// During autonomous Primary extent transitions, a Secondary receives
    /// `ForwardChecksum(crc32, committed_bytes)` without an SM seal RPC. If the
    /// extent is still unsealed and its local `committed_bytes` has reached
    /// `expected_committed_bytes`, this method seals it locally at its committed
    /// record count before verifying the checksum.
    pub fn try_verify_checksum(&self) -> Option<bool> {
        let _replication_guard = self
            .replication_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        // Check if ForwardChecksum has been received.
        let flags = self.flags.load(Ordering::Acquire);
        if flags & FLAG_CHECKSUM_RECEIVED == 0 {
            return None;
        }

        // Check if sealed; if not, check whether we have received all bytes
        // advertised by ForwardChecksum (autonomous Primary seal).
        let mut limit = self.limit.load(Ordering::Acquire);
        let committed = self.committed_offset.load(Ordering::Acquire) - self.start_offset.0;
        if limit == LIMIT_OPEN {
            let expected_bytes = self.expected_committed_bytes.load(Ordering::Acquire);
            if expected_bytes == u64::MAX {
                return None; // not sealed and no byte boundary provided
            }
            let local_bytes = self.committed_bytes.load(Ordering::Acquire);
            if local_bytes < expected_bytes {
                return None; // still waiting for remaining forwarded records
            }
            // All bytes up to the Primary's seal frontier have arrived — seal locally.
            match self.limit.compare_exchange(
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
            return None; // still have gaps
        }

        // All records hashed — finalize and compare.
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

    /// Number of locally written (committed to arena) messages in this extent.
    ///
    /// Note: if `correct_seal_offset` lowered `limit` below the locally written
    /// count during DR seal commit, use [`Extent::readable_count`] for the
    /// externally visible committed prefix (WAS §4.3.2).
    pub fn message_count(&self) -> u64 {
        self.committed_offset.load(Ordering::Acquire) - self.start_offset.0
    }

    /// Number of externally readable messages in this extent, bounded by the
    /// sealed `limit` when sealed (WAS §4.3.2).
    pub fn readable_count(&self) -> u64 {
        let committed = self.committed_offset.load(Ordering::Acquire) - self.start_offset.0;
        let limit = self.limit.load(Ordering::Acquire);
        if limit == LIMIT_OPEN {
            committed
        } else {
            committed.min(limit)
        }
    }

    /// Exclusive upper bound of readable logical offsets in this extent (bounded
    /// by the sealed `limit` per WAS §4.3.2).
    pub fn readable_end_offset(&self) -> Offset {
        Offset(self.start_offset.0 + self.readable_count())
    }

    /// If this extent is sealed (`limit != LIMIT_OPEN`), returns its authoritative
    /// sealed exclusive upper offset (`start_offset + limit`); otherwise `None`.
    pub fn sealed_limit_end_offset(&self) -> Option<u64> {
        let limit = self.limit.load(Ordering::Acquire);
        (limit != LIMIT_OPEN).then_some(self.start_offset.0.saturating_add(limit))
    }

    /// The next logical offset (exclusive upper bound of readable records).
    pub fn next_offset(&self) -> Offset {
        self.readable_end_offset()
    }

    /// The last valid offset in this extent (inclusive), or None if empty.
    pub fn last_offset(&self) -> Option<Offset> {
        let count = self.readable_count();
        if count == 0 {
            None
        } else {
            Some(Offset(self.start_offset.0 + count - 1))
        }
    }

    /// The current committed offset (for diagnostics).
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset.load(Ordering::Acquire)
    }

    /// Total bytes written (write_cursor position). Useful for metrics and
    /// size-based seal triggers.
    pub fn bytes_written(&self) -> u64 {
        self.write_cursor.load(Ordering::Relaxed)
    }

    /// Arena capacity in bytes.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Return a contiguous `Bytes` view of all committed record data in the arena.
    /// Respects any downward seal-offset correction (WAS §4.3.2) so S3 flush
    /// never includes records truncated by `SealExtentNodeCommit`.
    pub fn committed_data(&self) -> Bytes {
        let committed_count = self.committed_offset.load(Ordering::Acquire) - self.start_offset.0;
        let limit = self.limit.load(Ordering::Acquire);
        let cb = if limit != LIMIT_OPEN && limit < committed_count {
            if limit == 0 {
                0
            } else {
                self.index_lookup(limit)
                    .map(|bp| bp as usize)
                    .unwrap_or_else(|| self.committed_bytes.load(Ordering::Acquire) as usize)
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

// Debug impl that doesn't try to print the entire buffer.
impl std::fmt::Debug for Extent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Extent")
            .field("id", &self.id)
            .field("start_offset", &self.start_offset)
            .field("epoch", &self.epoch)
            .field("capacity", &self.capacity)
            .field("write_cursor", &self.write_cursor.load(Ordering::Relaxed))
            .field("record_count", &self.record_count.load(Ordering::Relaxed))
            .field(
                "committed_offset",
                &self.committed_offset.load(Ordering::Relaxed),
            )
            .field(
                "committed_bytes",
                &self.committed_bytes.load(Ordering::Relaxed),
            )
            .field("limit", &self.limit.load(Ordering::Relaxed))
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
        assert_eq!(r0.byte_pos, 0);
        // "msg0" = 4 bytes payload, record = 12 + 4 = 16 bytes
        assert_eq!(r1.byte_pos, 16);
        assert_eq!(r2.byte_pos, 32);
        assert_eq!(ext.message_count(), 3);
        assert_eq!(ext.next_offset(), Offset(3));

        // Read all 3 starting from byte_pos 0.
        let msgs = ext.read(r0.byte_pos, 3).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
        assert_eq!(msgs[1], Bytes::from_static(b"msg1"));
        assert_eq!(msgs[2], Bytes::from_static(b"msg2"));

        // Read 1 record starting from r1's byte_pos (random access).
        let msgs = ext.read(r1.byte_pos, 1).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0], Bytes::from_static(b"msg1"));
    }

    #[test]
    fn read_from_middle() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        let _r0 = ext.append(Bytes::from_static(b"a")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"b")).unwrap();

        // Read starting from r1's byte_pos — direct seek, no walk from 0.
        let msgs = ext.read(r1.byte_pos, 5).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0], Bytes::from_static(b"b"));
    }

    #[test]
    fn read_out_of_range_returns_empty() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        // No records appended, read at byte_pos 0 returns empty.
        let msgs = ext.read(0, 10).unwrap();
        assert!(msgs.is_empty());

        // Read at a position beyond committed bytes.
        ext.append(Bytes::from_static(b"x")).unwrap();
        let msgs = ext.read(9999, 1).unwrap();
        assert!(msgs.is_empty());
    }

    #[test]
    fn seal_rejects_append() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append(Bytes::from_static(b"ok")).unwrap();
        ext.seal(None);

        let result = ext.append(Bytes::from_static(b"fail"));
        assert!(matches!(result, Err(StorageError::ExtentSealed { .. })));
        assert_eq!(ext.message_count(), 1);
    }

    #[test]
    fn start_offset_nonzero() {
        let ext = Extent::with_capacity(ExtentId(2), Offset(100), 4096, Epoch(0));
        let r = ext.append(Bytes::from_static(b"hello")).unwrap();
        assert_eq!(r.offset, Offset(100));
        assert_eq!(r.byte_pos, 0);
        assert_eq!(ext.next_offset(), Offset(101));

        let msgs = ext.read(r.byte_pos, 1).unwrap();
        assert_eq!(msgs[0], Bytes::from_static(b"hello"));
    }

    #[test]
    fn extent_full_returns_error() {
        // Tiny capacity: 32 bytes. Each record is 12 (header) + payload.
        // "hello" = 5 bytes -> record = 17 bytes. Two records = 34 bytes > 32.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 32, Epoch(0));
        ext.append(Bytes::from_static(b"hello")).unwrap(); // 17 bytes, fits
        let result = ext.append(Bytes::from_static(b"world")); // 17 bytes, doesn't fit
        assert!(matches!(result, Err(StorageError::ExtentFull { .. })));
    }

    #[test]
    fn committed_data_returns_arena_slice() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append_with_timestamp(Bytes::from_static(b"abc"), 1000)
            .unwrap();
        ext.append_with_timestamp(Bytes::from_static(b"de"), 2000)
            .unwrap();

        let data = ext.committed_data();
        // Record 0: [len=3: 4B][ts=1000: 8B][a b c] = 15 bytes
        // Record 1: [len=2: 4B][ts=2000: 8B][d e]   = 14 bytes
        // Total = 29 bytes
        assert_eq!(data.len(), 29);
        assert_eq!(&data[0..4], &[0, 0, 0, 3]);
        assert_eq!(&data[4..12], &1000u64.to_be_bytes());
        assert_eq!(&data[12..15], b"abc");
        assert_eq!(&data[15..19], &[0, 0, 0, 2]);
        assert_eq!(&data[19..27], &2000u64.to_be_bytes());
        assert_eq!(&data[27..29], b"de");
    }

    #[test]
    fn index_lookup_basic() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        // Before any append, all index entries are None.
        assert_eq!(ext.index_lookup(0), None);
        assert_eq!(ext.index_lookup(1), None);

        let r0 = ext.append(Bytes::from_static(b"msg0")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"msg1")).unwrap();
        let r2 = ext.append(Bytes::from_static(b"msg2")).unwrap();

        // After append, index entries should match byte_pos.
        assert_eq!(ext.index_lookup(0), Some(r0.byte_pos));
        assert_eq!(ext.index_lookup(1), Some(r1.byte_pos));
        assert_eq!(ext.index_lookup(2), Some(r2.byte_pos));

        // Uncommitted entries are still None.
        assert_eq!(ext.index_lookup(3), None);

        // Out-of-bounds returns None.
        assert_eq!(ext.index_lookup(999_999), None);
    }

    #[test]
    fn index_lookup_with_nonzero_start_offset() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(100), 4096, Epoch(0));
        let r0 = ext.append(Bytes::from_static(b"hello")).unwrap();
        assert_eq!(r0.offset, Offset(100));

        // Internal index uses seq (0-based within extent), not global offset.
        assert_eq!(ext.index_lookup(0), Some(r0.byte_pos));
    }

    #[test]
    fn replicate_basic() {
        // Simulate a secondary receiving 3 records from the primary.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        let r0 = ext
            .replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();
        assert_eq!(r0.offset, Offset(0));
        assert_eq!(r0.byte_pos, 0);

        // "msg0" = 4 bytes payload, record = 12 + 4 = 16 bytes
        let r1 = ext
            .replicate(Offset(1), 16, 1001, Bytes::from_static(b"msg1"))
            .unwrap();
        assert_eq!(r1.offset, Offset(1));
        assert_eq!(r1.byte_pos, 16);

        let r2 = ext
            .replicate(Offset(2), 32, 1002, Bytes::from_static(b"msg2"))
            .unwrap();
        assert_eq!(r2.offset, Offset(2));
        assert_eq!(r2.byte_pos, 32);

        assert_eq!(ext.message_count(), 3);
        assert_eq!(ext.next_offset(), Offset(3));

        // Read all 3 starting from byte_pos 0.
        let msgs = ext.read(0, 3).unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
        assert_eq!(msgs[1], Bytes::from_static(b"msg1"));
        assert_eq!(msgs[2], Bytes::from_static(b"msg2"));
    }

    #[test]
    fn replicate_rejects_offset_gap_without_advancing_frontier() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();

        let result = ext.replicate(Offset(2), 16, 1002, Bytes::from_static(b"msg2"));

        assert!(matches!(
            result,
            Err(StorageError::ReplicationGap {
                expected_offset: Offset(1),
                received_offset: Offset(2),
                ..
            })
        ));
        assert_eq!(ext.next_offset(), Offset(1));
        assert_eq!(ext.message_count(), 1);
        assert_eq!(ext.record_count.load(Ordering::Acquire), 1);
        assert_eq!(ext.index_lookup(1), None);
        assert_eq!(ext.index_lookup(2), None);
        assert_eq!(ext.committed_data().len(), 16);

        let control = Extent::with_capacity(ExtentId(2), Offset(0), 4096, Epoch(0));
        control
            .replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();
        ext.seal(None);
        control.seal(None);
        assert_eq!(ext.finalized_crc32(), control.finalized_crc32());
    }

    #[test]
    fn concurrent_duplicate_forwards_have_one_writer() {
        use std::sync::{Arc, Barrier};

        const WRITERS: usize = 16;
        let ext = Arc::new(Extent::with_capacity(
            ExtentId(1),
            Offset(0),
            4096,
            Epoch(0),
        ));
        let barrier = Arc::new(Barrier::new(WRITERS));
        let mut handles = Vec::with_capacity(WRITERS);

        for _ in 0..WRITERS {
            let ext = Arc::clone(&ext);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                ext.replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            }));
        }

        let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert!(
            results
                .iter()
                .filter(|result| result.is_err())
                .all(|result| {
                    matches!(
                        result,
                        Err(StorageError::ReplicationGap {
                            expected_offset: Offset(1),
                            received_offset: Offset(0),
                            ..
                        })
                    )
                })
        );
        assert_eq!(ext.next_offset(), Offset(1));
        assert_eq!(ext.message_count(), 1);
        assert_eq!(ext.committed_data().len(), 16);
    }

    #[test]
    fn replicate_rejects_byte_position_gap_without_advancing_frontier() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();

        let result = ext.replicate(Offset(1), 17, 1001, Bytes::from_static(b"msg1"));

        assert!(matches!(
            result,
            Err(StorageError::ReplicationPositionMismatch {
                expected_byte_pos: 16,
                received_byte_pos: 17,
                ..
            })
        ));
        assert_eq!(ext.next_offset(), Offset(1));
        assert_eq!(ext.message_count(), 1);
        assert_eq!(ext.record_count.load(Ordering::Acquire), 1);
        assert_eq!(ext.index_lookup(1), None);
        assert_eq!(ext.committed_data().len(), 16);

        let control = Extent::with_capacity(ExtentId(2), Offset(0), 4096, Epoch(0));
        control
            .replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();
        ext.seal(None);
        control.seal(None);
        assert_eq!(ext.finalized_crc32(), control.finalized_crc32());
    }

    #[test]
    fn replicate_matches_append_layout() {
        // Prove that replicate() produces a bit-for-bit identical arena as append().
        let primary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let secondary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        let payloads: Vec<Bytes> = vec![
            Bytes::from_static(b"hello"),
            Bytes::from_static(b"world"),
            Bytes::from_static(b"foo"),
        ];

        // Append on primary, replicate on secondary with same positions and timestamps.
        for payload in &payloads {
            let result = primary.append(payload.clone()).unwrap();
            secondary
                .replicate(
                    result.offset,
                    result.byte_pos,
                    result.timestamp_ms,
                    payload.clone(),
                )
                .unwrap();
        }

        // Arenas must be identical.
        assert_eq!(primary.committed_data(), secondary.committed_data());
        assert_eq!(primary.message_count(), secondary.message_count());
    }

    #[test]
    fn replicate_sealed_extent_rejects() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();
        ext.seal(Some(1)); // seal at 1 record

        // Replicate at offset=1 (at limit) should fail.
        let result = ext.replicate(Offset(1), 16, 1001, Bytes::from_static(b"msg1"));
        assert!(matches!(result, Err(StorageError::ExtentSealed { .. })));
    }

    #[test]
    fn post_seal_append_within_committed_offset() {
        // Simulate a secondary: primary committed 3 records, but secondary only
        // received 1 before seal. SM seals secondary with committed_offset=3.
        // Late forwarded appends for offsets 1,2 should be accepted.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        // Secondary receives 1 of 3 expected messages before seal.
        ext.replicate(Offset(0), 0, 1000, Bytes::from_static(b"msg0"))
            .unwrap();
        assert_eq!(ext.message_count(), 1);

        // SM seals with committed_offset=3 (primary committed 3 records).
        ext.seal(Some(3));
        assert!(ext.is_sealed());

        // Late contiguous forwards within the sealed range should succeed.
        let r1 = ext
            .replicate(Offset(1), 16, 1001, Bytes::from_static(b"msg1"))
            .unwrap();
        assert_eq!(r1.offset, Offset(1));
        let r2 = ext
            .replicate(Offset(2), 32, 1002, Bytes::from_static(b"msg2"))
            .unwrap();
        assert_eq!(r2.offset, Offset(2));

        // Now at the limit — further forwards should be rejected.
        let result = ext.replicate(Offset(3), 48, 1003, Bytes::from_static(b"should-fail"));
        assert!(matches!(result, Err(StorageError::ExtentSealed { .. })));
    }

    #[test]
    fn seal_without_committed_offset_uses_local_count() {
        // Primary sealing itself (extent-full path): no committed_offset provided.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append(Bytes::from_static(b"msg0")).unwrap();
        ext.append(Bytes::from_static(b"msg1")).unwrap();

        ext.seal(None);
        assert!(ext.is_sealed());
        // limit = record_count = 2, committed count = 2 → no room.
        let result = ext.append(Bytes::from_static(b"should-fail"));
        assert!(matches!(result, Err(StorageError::ExtentSealed { .. })));
    }

    #[test]
    fn incremental_crc32_matches_full_hash() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        // Before any append, no finalized CRC32.
        assert_eq!(ext.finalized_crc32(), None);

        ext.append(Bytes::from_static(b"hello")).unwrap();
        ext.append(Bytes::from_static(b"world")).unwrap();
        ext.append(Bytes::from_static(b"!")).unwrap();

        // Still active — no finalized CRC32.
        assert_eq!(ext.finalized_crc32(), None);

        // Seal triggers finalization.
        ext.seal(None);

        let incremental = ext
            .finalized_crc32()
            .expect("should be finalized after seal");
        let full_hash = crc32fast::hash(&ext.committed_data());
        assert_eq!(
            incremental, full_hash,
            "incremental CRC32 ({:#010x}) != full hash ({:#010x})",
            incremental, full_hash,
        );
    }

    #[test]
    fn incremental_crc32_single_record() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append(Bytes::from_static(b"only-one")).unwrap();
        ext.seal(None);

        let incremental = ext.finalized_crc32().unwrap();
        let full_hash = crc32fast::hash(&ext.committed_data());
        assert_eq!(incremental, full_hash);
    }

    #[test]
    fn incremental_crc32_empty_payloads() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        ext.append(Bytes::new()).unwrap(); // empty payload
        ext.append(Bytes::from_static(b"data")).unwrap();
        ext.append(Bytes::new()).unwrap(); // another empty
        ext.seal(None);

        let incremental = ext.finalized_crc32().unwrap();
        let full_hash = crc32fast::hash(&ext.committed_data());
        assert_eq!(incremental, full_hash);
    }

    #[test]
    fn incremental_crc32_via_replicate() {
        // Simulate primary appends to get reference data.
        let primary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let r0 = primary.append(Bytes::from_static(b"hello")).unwrap();
        let r1 = primary.append(Bytes::from_static(b"world")).unwrap();
        let r2 = primary.append(Bytes::from_static(b"!")).unwrap();
        primary.seal(None);

        // Simulate secondary receiving the same records via replicate() IN ORDER.
        let secondary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        secondary
            .replicate(
                Offset(0),
                r0.byte_pos,
                r0.timestamp_ms,
                Bytes::from_static(b"hello"),
            )
            .unwrap();
        secondary
            .replicate(
                Offset(1),
                r1.byte_pos,
                r1.timestamp_ms,
                Bytes::from_static(b"world"),
            )
            .unwrap();
        secondary
            .replicate(
                Offset(2),
                r2.byte_pos,
                r2.timestamp_ms,
                Bytes::from_static(b"!"),
            )
            .unwrap();

        // Seal the secondary to set the limit, then store primary checksum.
        secondary.seal(Some(3));
        let primary_crc = primary.finalized_crc32().unwrap();
        let primary_bytes = primary.committed_data().len() as u64;
        secondary.store_primary_checksum_with_bytes(primary_crc, primary_bytes);

        // Verification should succeed.
        assert_eq!(secondary.try_verify_checksum(), Some(true));

        // Also verify both match the full-extent hash.
        let full_hash = crc32fast::hash(&primary.committed_data());
        assert_eq!(primary_crc, full_hash);
    }

    #[test]
    fn crc32_in_order_replicate() {
        // Simulate primary appends to get reference data.
        let primary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let r0 = primary.append(Bytes::from_static(b"hello")).unwrap();
        let r1 = primary.append(Bytes::from_static(b"world")).unwrap();
        let r2 = primary.append(Bytes::from_static(b"!")).unwrap();
        primary.seal(None);

        // Simulate secondary receiving records IN ORDER (guaranteed by FIFO mpsc).
        let secondary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        secondary
            .replicate(
                Offset(0),
                r0.byte_pos,
                r0.timestamp_ms,
                Bytes::from_static(b"hello"),
            )
            .unwrap();
        secondary
            .replicate(
                Offset(1),
                r1.byte_pos,
                r1.timestamp_ms,
                Bytes::from_static(b"world"),
            )
            .unwrap();
        secondary
            .replicate(
                Offset(2),
                r2.byte_pos,
                r2.timestamp_ms,
                Bytes::from_static(b"!"),
            )
            .unwrap();

        // Seal and store primary checksum.
        secondary.seal(Some(3));
        let primary_crc = primary.finalized_crc32().unwrap();
        let primary_bytes = primary.committed_data().len() as u64;
        secondary.store_primary_checksum_with_bytes(primary_crc, primary_bytes);

        // CRC32 was computed inline — verification should succeed immediately.
        assert_eq!(secondary.try_verify_checksum(), Some(true));
    }

    #[test]
    fn crc32_forward_checksum_arrives_after_records() {
        // ForwardChecksum arrives after all records (normal case with FIFO channel).
        let primary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
        let r0 = primary.append(Bytes::from_static(b"hello")).unwrap();
        let r1 = primary.append(Bytes::from_static(b"world")).unwrap();
        primary.seal(None);

        let secondary = Extent::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

        // Records arrive in order.
        secondary
            .replicate(
                Offset(0),
                r0.byte_pos,
                r0.timestamp_ms,
                Bytes::from_static(b"hello"),
            )
            .unwrap();
        secondary
            .replicate(
                Offset(1),
                r1.byte_pos,
                r1.timestamp_ms,
                Bytes::from_static(b"world"),
            )
            .unwrap();

        // Seal and store primary checksum.
        secondary.seal(Some(2));
        let primary_crc = primary.finalized_crc32().unwrap();
        let primary_bytes = primary.committed_data().len() as u64;
        secondary.store_primary_checksum_with_bytes(primary_crc, primary_bytes);

        // All records present, CRC32 hashed inline — verification succeeds.
        assert_eq!(secondary.try_verify_checksum(), Some(true));
    }

    #[test]
    fn correct_seal_offset_lowers_limit() {
        // Sealed at 100 records, correct down to 80
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 1024 * 1024, Epoch(0));
        for i in 0..100u32 {
            extent.append(Bytes::from(vec![i as u8; 10])).unwrap();
        }
        extent.seal(None); // seals at 100
        assert_eq!(extent.message_count(), 100);

        extent.correct_seal_offset(80);
        // limit should now be 80; message_count still reads committed_offset which is 100
        // but is_sealed() still true
        assert!(extent.is_sealed());
    }

    #[test]
    fn correct_seal_offset_noop_if_already_lower() {
        // Sealed at 50 records, try to "correct" to 80 → no-op
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 1024 * 1024, Epoch(0));
        for i in 0..50u32 {
            extent.append(Bytes::from(vec![i as u8; 10])).unwrap();
        }
        extent.seal(None); // seals at 50

        extent.correct_seal_offset(80); // 80 > 50, no change
        assert!(extent.is_sealed());
        // limit stays at 50
    }

    #[test]
    fn correct_seal_offset_noop_if_unsealed() {
        // Not sealed → correct_seal_offset is a no-op
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 1024 * 1024, Epoch(0));
        extent.append(Bytes::from_static(b"hello")).unwrap();

        extent.correct_seal_offset(0); // should not seal or crash
        assert!(!extent.is_sealed());
    }

    #[test]
    fn correct_seal_offset_concurrent() {
        // Multiple threads calling correct_seal_offset → CAS loop handles it
        let extent = Arc::new(Extent::with_capacity(
            ExtentId(1),
            Offset(0),
            1024 * 1024,
            Epoch(0),
        ));
        for i in 0..100u32 {
            extent.append(Bytes::from(vec![i as u8; 10])).unwrap();
        }
        extent.seal(None); // seals at 100

        let mut handles = vec![];
        for target in [90, 80, 70, 60, 50] {
            let ext = Arc::clone(&extent);
            handles.push(std::thread::spawn(move || {
                ext.correct_seal_offset(target);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // After all corrections, limit should be 50 (the lowest)
        assert!(extent.is_sealed());
    }

    #[test]
    fn empty_payloads_fit_in_internal_index_without_tail_loss() {
        // Capacity = 300 bytes => 25 empty records (12 bytes each).
        let extent = Extent::with_capacity(ExtentId(1), Offset(0), 300, Epoch(0));
        for i in 0..25u64 {
            let res = extent
                .append(Bytes::new())
                .expect("empty append should fit");
            assert_eq!(res.offset, Offset(i));
            assert_eq!(res.byte_pos, i * RECORD_HEADER_SIZE as u64);
        }
        assert!(extent.append(Bytes::new()).is_err());

        // Every single record including the tail (20..24) must resolve via index_lookup.
        for i in 0..25u64 {
            assert_eq!(extent.index_lookup(i), Some(i * RECORD_HEADER_SIZE as u64));
            let recs = extent.read(i * RECORD_HEADER_SIZE as u64, 1).unwrap();
            assert_eq!(recs, vec![Bytes::new()]);
        }
    }

    #[test]
    fn autonomous_secondary_seals_and_verifies_via_forward_checksum_bytes() {
        let primary = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        let r0 = primary.append(Bytes::from_static(b"alpha")).unwrap();
        let r1 = primary.append(Bytes::from_static(b"beta")).unwrap();
        primary.seal(None);
        let crc = primary.finalized_crc32().unwrap();
        let bytes = primary.committed_data().len() as u64;

        let secondary = Extent::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
        secondary
            .replicate(
                r0.offset,
                r0.byte_pos,
                r0.timestamp_ms,
                Bytes::from_static(b"alpha"),
            )
            .unwrap();
        // ForwardChecksum arrives before the last record.
        secondary.store_primary_checksum_with_bytes(crc, bytes);
        assert_eq!(secondary.try_verify_checksum(), None);
        assert!(!secondary.is_sealed());

        // Final record arrives — secondary automatically seals and verifies CRC32.
        secondary
            .replicate(
                r1.offset,
                r1.byte_pos,
                r1.timestamp_ms,
                Bytes::from_static(b"beta"),
            )
            .unwrap();
        assert_eq!(secondary.try_verify_checksum(), Some(true));
        assert!(secondary.is_sealed());
    }

    #[test]
    fn timestamp_lookup_duplicate_bounds_and_seal_truncation() {
        let mut ext = Extent::with_capacity(ExtentId(1), Offset(100), 4096, Epoch(1));
        assert_eq!(ext.timestamp_bounds(), None);
        assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 1000), None);

        // Offsets 100..107 with duplicate timestamps (1000, 2000, 2000, 2000, 3000, 5000, 5000).
        let ts_list = [1000u64, 2000, 2000, 2000, 3000, 5000, 5000];
        for (i, &ts) in ts_list.iter().enumerate() {
            ext.append_with_timestamp(Bytes::from(format!("r{i}")), ts)
                .unwrap();
        }
        assert_eq!(ext.timestamp_bounds(), Some((1000, 5000)));
        assert_eq!(ext.timestamp_bounds_up_to(104), Some((1000, 2000)));

        // Exact and between-value lookups return the FIRST matching offset.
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

        // Respect min_offset (trim_offset) and max_offset_exclusive (quorum bound).
        assert_eq!(
            ext.lookup_timestamp_in_range(103, 106, 1000),
            Some((Offset(103), 2000))
        );
        assert_eq!(ext.lookup_timestamp_in_range(103, 105, 5000), None);

        // Downward seal correction clamps readable bounds automatically.
        ext.seal(None);
        ext.correct_seal_offset(104);
        assert_eq!(ext.timestamp_bounds(), Some((1000, 2000)));
        assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 3000), None);

        // Pool reset clears visibility of prior-generation timestamps cleanly.
        ext.reset(ExtentId(2), Offset(200), Epoch(2));
        assert_eq!(ext.timestamp_bounds(), None);
        ext.append_with_timestamp(Bytes::from_static(b"fresh"), 9000)
            .unwrap();
        assert_eq!(ext.timestamp_bounds(), Some((9000, 9000)));
        assert_eq!(
            ext.lookup_timestamp_in_range(0, u64::MAX, 8000),
            Some((Offset(200), 9000))
        );
    }

    #[test]
    fn extent_index_mmap_zero_init_reset_and_resize() {
        let mut ext = Extent::with_capacity(ExtentId(0), Offset(0), 64 * 1024, Epoch(0));
        assert_eq!(ext.index.len(), (64 * 1024 / MIN_RECORD_SIZE) as usize);
        // Demand-paged anonymous mapping starts zeroed (INDEX_UNSET == 0).
        assert_eq!(ext.index[0].load(Ordering::Acquire), INDEX_UNSET);
        assert_eq!(
            ext.index[ext.index.len() - 1].load(Ordering::Acquire),
            INDEX_UNSET
        );

        let r0 = ext.append(Bytes::from_static(b"first")).unwrap();
        let r1 = ext.append(Bytes::from_static(b"second")).unwrap();
        assert_eq!(ext.index_lookup(0), Some(r0.byte_pos));
        assert_eq!(ext.index_lookup(1), Some(r1.byte_pos));
        assert_eq!(ext.read(r0.byte_pos, 2).unwrap().len(), 2);
        assert_eq!(
            ext.read(r1.byte_pos, 1).unwrap()[0],
            Bytes::from_static(b"second")
        );

        // Recycling via reset keeps the mmap index in place and overwrites slots as written.
        ext.reset(ExtentId(1), Offset(100), Epoch(1));
        let r2 = ext.append(Bytes::from_static(b"recycled")).unwrap();
        assert_eq!(r2.offset, Offset(100));
        assert_eq!(ext.index_lookup(0), Some(r2.byte_pos));
        let msgs = ext.read(r2.byte_pos, 10).unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0], Bytes::from_static(b"recycled"));
    }
}
