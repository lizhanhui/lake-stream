//! Encapsulated, demand-paged, lock-free single-writer / multi-reader byte arena.
//!
//! This module is the **sole** location in the entire repository containing `unsafe`
//! code. It wraps raw demand-paged heap allocation (`std::alloc::alloc` / `dealloc`)
//! and bounded zero-copy `bytes::Bytes` views inside a 100% safe API ([`ExtentArena`]
//! and [`ArenaWriterGuard`]).
//!
//! # Memory Model & Soundness Invariants
//!
//! 1. **Append-only disjoint regions:** The arena `[0..capacity)` is partitioned by
//!    `ExtentArena::committed_bytes` (`AtomicU64`):
//!    - `[0..committed_bytes)` is **initialized and permanently immutable** for the
//!      lifetime of the current extent incarnation. Any number of reader threads may
//!      concurrently borrow `&[u8]` or construct zero-copy [`Bytes`] views strictly
//!      within this prefix after an `Ordering::Acquire` load of `committed_bytes`.
//!    - `[committed_bytes..capacity)` is **exclusively owned by the active writer**
//!      holding [`ArenaWriterGuard`] (`parking_lot::MutexGuard`). Readers never form
//!      `&[u8]` over any byte at or past `committed_bytes`.
//! 2. **Contiguous initialization & publish ordering:** [`ArenaWriterGuard`] tracks
//!    `written_end` (initialized to `committed_bytes`). `write_at(offset, src)`
//!    asserts `committed <= offset <= written_end`, so uninitialized gaps are
//!    impossible, and `commit_bytes(new_committed)` asserts `new_committed <=
//!    written_end` before storing with `Ordering::Release`.
//! 3. **Safe recycling:** [`ExtentArena::can_recycle`] and [`ExtentArena::reset`]
//!    require `&mut self` and `Arc::get_mut(&mut self.buf).is_some()`, establishing
//!    an `Acquire` happens-before edge with the last dropping reader's `Release`
//!    decrement before the arena is overwritten.

use std::alloc::{Layout, alloc, dealloc};
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use parking_lot::{Mutex, MutexGuard};

use super::{ENTRY_HEADER_SIZE, MIN_ENTRY_SIZE};

/// Owns the raw demand-paged heap allocation for an extent's arena buffer.
/// Wrapped in `Arc` so that zero-copy [`Bytes`] slices ([`OwnedArenaSlice`]) keep
/// the allocation alive even after the owning [`super::Extent`] is dropped.
struct ArenaBuffer {
    ptr: NonNull<u8>,
    capacity: u32,
    layout: Layout,
}

// SAFETY: `ArenaBuffer` owns a unique heap allocation created via `std::alloc::alloc`
// and freed exactly once in `Drop`. All concurrent accesses go through `ExtentArena`,
// which strictly partitions `[0..committed_bytes)` (immutable, initialized) from
// `[committed_bytes..capacity)` (single writer under `writer_lock`), synchronized
// via `Release`/`Acquire` on `committed_bytes` and `Arc::get_mut` on `reset`.
unsafe impl Send for ArenaBuffer {}
unsafe impl Sync for ArenaBuffer {}

impl Drop for ArenaBuffer {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` and `self.layout` were returned by `std::alloc::alloc`
        // in `ArenaBuffer::allocate`, and `Drop` runs exactly once when the final
        // `Arc<ArenaBuffer>` (including all `OwnedArenaSlice` clones) is dropped.
        unsafe {
            dealloc(self.ptr.as_ptr(), self.layout);
        }
    }
}

impl ArenaBuffer {
    /// Allocate an uninitialized, 8-byte-aligned contiguous arena of `capacity` bytes.
    ///
    /// Using `alloc` instead of `alloc_zeroed` preserves OS demand paging so unused
    /// tail pages are never faulted into RSS until written.
    fn allocate(capacity: u32) -> Arc<Self> {
        assert!(
            capacity >= MIN_ENTRY_SIZE,
            "extent capacity ({capacity}) must be >= MIN_ENTRY_SIZE ({MIN_ENTRY_SIZE})"
        );
        let layout = Layout::from_size_align(capacity as usize, 8).expect("invalid arena layout");
        // SAFETY: `layout.size() == capacity as usize >= MIN_ENTRY_SIZE > 0` and
        // `align == 8` is a valid power of two; null is checked immediately below.
        let ptr = unsafe { alloc(layout) };
        let Some(non_null) = NonNull::new(ptr) else {
            std::alloc::handle_alloc_error(layout);
        };
        Arc::new(Self {
            ptr: non_null,
            capacity,
            layout,
        })
    }

    #[inline]
    fn capacity(&self) -> usize {
        self.capacity as usize
    }
}

/// Safe, sound encapsulation of an extent's demand-paged arena, its atomic
/// committed-byte frontier, and its serialized writer lock + incremental CRC32.
pub(super) struct ExtentArena {
    buf: Arc<ArenaBuffer>,
    /// Cached raw pointer from `buf.ptr` to eliminate `Arc` pointer chasing on
    /// hot-path reads and writes. Valid for the lifetime of `self.buf`.
    ptr: NonNull<u8>,
    /// Cached capacity from `buf.capacity` (in bytes).
    capacity: usize,
    /// Contiguous byte frontier: `[0..committed_bytes)` is completely initialized
    /// and permanently immutable for lock-free readers until `&mut self` `reset`.
    committed_bytes: AtomicU64,
    /// Serializes all arena tail writes, `committed_bytes` updates, and incremental
    /// CRC32 hashing/finalization (`~5–8 ns` uncontended; never taken on reads).
    writer_lock: Mutex<crc32fast::Hasher>,
}

// SAFETY: `ExtentArena::ptr` is an immutable cached copy of `self.buf.ptr` (backed
// by `Arc<ArenaBuffer>`). All reads and writes through `ptr` are synchronized via
// `committed_bytes` (`Release`/`Acquire`) and `writer_lock`.
unsafe impl Send for ExtentArena {}
unsafe impl Sync for ExtentArena {}

impl ExtentArena {
    /// Allocate a fresh demand-paged arena of `capacity` bytes with `committed_bytes = 0`.
    pub(super) fn allocate(capacity: u32) -> Self {
        let buf = ArenaBuffer::allocate(capacity);
        let ptr = buf.ptr;
        let cap = buf.capacity();
        Self {
            buf,
            ptr,
            capacity: cap,
            committed_bytes: AtomicU64::new(0),
            writer_lock: Mutex::new(crc32fast::Hasher::new()),
        }
    }

    /// Observe the current committed byte frontier with the given atomic ordering.
    #[inline(always)]
    pub(super) fn committed_bytes(&self, ordering: Ordering) -> u64 {
        self.committed_bytes.load(ordering)
    }

    /// Borrow the committed, initialized, immutable prefix `[0..committed_bytes)`.
    ///
    /// 100% lock-free on the read path.
    #[inline(always)]
    pub(super) fn committed_slice(&self) -> &[u8] {
        let len = self.committed_bytes.load(Ordering::Acquire) as usize;
        debug_assert!(len <= self.capacity);
        // SAFETY: `len` was loaded with `Ordering::Acquire`, synchronizing with the
        // writer's `Ordering::Release` store in `ArenaWriterGuard::commit_bytes`
        // (which verified `[0..len)` was contiguously initialized and `<= capacity`).
        // The prefix `[0..len)` is never mutated while `&self` is borrowed because
        // `reset` requires `&mut self` and `write_at` requires `offset >= committed_bytes`.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), len) }
    }

    /// Construct a zero-copy [`Bytes`] view strictly over `[start..start + len)`
    /// inside the committed prefix `[0..committed_bytes)`.
    ///
    /// Never materializes `&[u8]` over uninitialized or concurrently-written bytes.
    #[inline]
    pub(super) fn committed_owned_slice(&self, start: usize, len: usize) -> Bytes {
        let committed = self.committed_bytes.load(Ordering::Acquire) as usize;
        let end = start.checked_add(len).expect("arena slice end overflow");
        assert!(
            end <= committed && committed <= self.capacity,
            "requested arena slice [{start}..{end}) exceeds committed_bytes ({committed})"
        );
        if len == 0 {
            return Bytes::new();
        }
        let arena = Arc::clone(&self.buf);
        // SAFETY: `start + len <= committed <= capacity`, so `ptr.add(start)` is
        // in-bounds and `[start..end)` is initialized and permanently immutable for
        // the lifetime of `arena` (since `reset` asserts `Arc::get_mut` exclusivity).
        let ptr = unsafe { self.ptr.as_ptr().add(start) as *const u8 };
        Bytes::from_owner(OwnedArenaSlice {
            _arena: arena,
            ptr,
            len: len as u32,
        })
    }

    /// Acquire exclusive writer access to the unwritten tail `[committed_bytes..capacity)`
    /// and the incremental CRC32 hasher.
    #[inline(always)]
    pub(super) fn lock_writer(&self) -> ArenaWriterGuard<'_> {
        let hasher = self.writer_lock.lock();
        let committed = self.committed_bytes.load(Ordering::Relaxed) as usize;
        ArenaWriterGuard {
            arena: self,
            hasher,
            committed,
            written_end: committed,
        }
    }

    /// Returns `true` iff no reader [`OwnedArenaSlice`] holds a clone of the arena,
    /// establishing an `Acquire` happens-before edge with the last reader's `Arc::drop`.
    #[inline]
    pub(super) fn can_recycle(&mut self) -> bool {
        Arc::get_mut(&mut self.buf).is_some()
    }

    /// Reset the committed frontier and CRC32 hasher for O(1) arena reuse.
    ///
    /// # Panics
    ///
    /// Panics if any reader [`Bytes`] slice still references the arena buffer.
    pub(super) fn reset(&mut self) {
        assert!(
            Arc::get_mut(&mut self.buf).is_some(),
            "cannot reset Extent while outstanding Bytes slices reference its arena"
        );
        self.committed_bytes.store(0, Ordering::Relaxed);
        *self.writer_lock.get_mut() = crc32fast::Hasher::new();
    }
}

/// Exclusive writer guard for an [`ExtentArena`].
///
/// Guarantees that writes are strictly confined to `[committed_bytes..capacity)`,
/// initialize bytes contiguously without gaps, and publish `committed_bytes` with
/// `Ordering::Release` only after all preceding bytes are initialized.
pub(super) struct ArenaWriterGuard<'a> {
    arena: &'a ExtentArena,
    hasher: MutexGuard<'a, crc32fast::Hasher>,
    /// Cached committed frontier (kept in sync by `commit_bytes`).
    committed: usize,
    /// High-water mark of contiguously initialized bytes in `arena.buf`.
    written_end: usize,
}

impl ArenaWriterGuard<'_> {
    /// Current committed byte frontier (cached while holding writer lock).
    #[inline(always)]
    pub(super) fn committed_bytes(&self) -> u64 {
        self.committed as u64
    }

    /// Borrow the incremental CRC32 hasher for finalization / cloning.
    #[inline(always)]
    pub(super) fn hasher(&self) -> &crc32fast::Hasher {
        &self.hasher
    }

    /// Mutably borrow the incremental CRC32 hasher for appending bytes.
    #[inline(always)]
    pub(super) fn hasher_mut(&mut self) -> &mut crc32fast::Hasher {
        &mut self.hasher
    }

    /// Write a 16-byte entry header + optional payload contiguously at `offset`,
    /// update the incremental CRC32 hasher, and advance `written_end` with a single
    /// bounds check.
    #[inline(always)]
    pub(super) fn write_entry_and_hash(
        &mut self,
        offset: usize,
        header: &[u8; ENTRY_HEADER_SIZE],
        payload: &[u8],
    ) {
        let end = offset
            .checked_add(ENTRY_HEADER_SIZE + payload.len())
            .expect("arena write offset overflow");
        assert!(
            offset >= self.committed && offset <= self.written_end && end <= self.arena.capacity,
            "invalid arena entry write [{offset}..{end}) (committed={}, written_end={}, capacity={})",
            self.committed,
            self.written_end,
            self.arena.capacity
        );
        // SAFETY: `[offset..end)` lies within `[committed..capacity)`, `&mut self` holds
        // exclusive writer access, and `header`/`payload` do not alias the unwritten tail.
        unsafe {
            let dst = self.arena.ptr.as_ptr().add(offset);
            std::ptr::copy_nonoverlapping(header.as_ptr(), dst, ENTRY_HEADER_SIZE);
            if !payload.is_empty() {
                std::ptr::copy_nonoverlapping(
                    payload.as_ptr(),
                    dst.add(ENTRY_HEADER_SIZE),
                    payload.len(),
                );
            }
        }
        if end > self.written_end {
            self.written_end = end;
        }
        self.hasher.update(header);
        if !payload.is_empty() {
            self.hasher.update(payload);
        }
    }

    /// Copy `src` into `[offset..offset + src.len())` in the unwritten tail.
    ///
    /// Enforces `committed_bytes <= offset <= written_end` and `offset + src.len() <= capacity`,
    /// guaranteeing both reader-writer disjointness and contiguous initialization.
    #[inline(always)]
    pub(super) fn write_at(&mut self, offset: usize, src: &[u8]) {
        let end = offset
            .checked_add(src.len())
            .expect("arena write offset overflow");
        assert!(
            offset >= self.committed && offset <= self.written_end && end <= self.arena.capacity,
            "invalid arena write [{offset}..{end}) (committed={}, written_end={}, capacity={})",
            self.committed,
            self.written_end,
            self.arena.capacity
        );
        if !src.is_empty() {
            // SAFETY: Bounds `[offset..end) <= capacity` and `offset >= committed` were
            // asserted above; `&mut self` proves exclusive ownership of the writer lock
            // and `src` is a separate non-overlapping slice (never aliasing the unwritten tail).
            unsafe {
                let dst = self.arena.ptr.as_ptr().add(offset);
                std::ptr::copy_nonoverlapping(src.as_ptr(), dst, src.len());
            }
            if end > self.written_end {
                self.written_end = end;
            }
        }
    }

    /// Feed an already-initialized slice `[start..start + len)` into the incremental
    /// CRC32 hasher prior to advancing `committed_bytes`.
    #[inline(always)]
    pub(super) fn update_hasher_from_written(&mut self, start: usize, len: usize) {
        let end = start.checked_add(len).expect("arena writer slice overflow");
        assert!(
            end <= self.written_end,
            "arena writer slice [{start}..{end}) exceeds initialized written_end ({})",
            self.written_end
        );
        // SAFETY: `[start..end)` is within `[0..written_end) <= capacity`, fully
        // initialized, and immutable for the duration of `self.hasher.update(...)`.
        let slice = unsafe { std::slice::from_raw_parts(self.arena.ptr.as_ptr().add(start), len) };
        self.hasher.update(slice);
    }

    /// Publish `[0..new_committed)` to lock-free readers with `Ordering::Release`.
    #[inline(always)]
    pub(super) fn commit_bytes(&mut self, new_committed: u64) {
        let new_usize = new_committed as usize;
        assert!(
            new_usize >= self.committed && new_usize <= self.written_end,
            "invalid commit_bytes {new_usize} (committed={}, written_end={})",
            self.committed,
            self.written_end
        );
        self.committed = new_usize;
        self.arena
            .committed_bytes
            .store(new_committed, Ordering::Release);
    }
}

/// Reference-counted immutable view of a committed sub-range `[start..start + len)`
/// inside an [`ArenaBuffer`]. Passed to `Bytes::from_owner()` for zero-copy reads.
struct OwnedArenaSlice {
    _arena: Arc<ArenaBuffer>,
    ptr: *const u8,
    len: u32,
}

// SAFETY: `OwnedArenaSlice` holds an `Arc<ArenaBuffer>` (`Send + Sync`) keeping the
// backing allocation alive, and `ptr..ptr + len` lies strictly inside `[0..committed_bytes)`,
// which is initialized and immutable until `Arc::get_mut` succeeds on `reset`.
unsafe impl Send for OwnedArenaSlice {}
unsafe impl Sync for OwnedArenaSlice {}

impl Deref for OwnedArenaSlice {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        // SAFETY: Constructed exclusively by `ExtentArena::committed_owned_slice` with
        // `start + len <= committed_bytes <= capacity`. Memory is valid, initialized,
        // and immutable for the lifetime of `self._arena`.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len as usize) }
    }
}

impl AsRef<[u8]> for OwnedArenaSlice {
    fn as_ref(&self) -> &[u8] {
        self.deref()
    }
}
