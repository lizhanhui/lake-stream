//! Encapsulated, demand-paged, lock-free single-writer / multi-reader byte arena.
//!
//! This module is the **sole** location in the entire repository containing `unsafe`
//! code. It splits the raw demand-paged heap allocation (`std::alloc::alloc` / `dealloc`)
//! into two type-enforced halves with **zero `Mutex` overhead**:
//!
//! - [`ArenaShared`] (`Send + Sync`, shared via `Arc<ExtentShared>`): 100% lock-free
//!   read-only views strictly bounded by `committed_bytes` (`Ordering::Acquire`).
//! - [`ArenaWriter`] (`Send`, **`!Sync`**, **`!Clone`**): unique exclusive writer
//!   owning the incremental `crc_fast::Digest` and tail write cursor (`&mut self`).
//!
//! # Memory Model & Soundness Invariants
//!
//! 1. **Type-enforced single writer:** [`ArenaShared::allocate`] returns exactly one
//!    `(ArenaShared, ArenaWriter)` pair. Because [`ArenaWriter`] is neither `Clone`
//!    nor `Sync` and all mutation methods require `&mut self`, Rust's borrow checker
//!    statically guarantees that at most one thread can mutate the unwritten tail
//!    `[committed_bytes..capacity)` or the incremental CRC32 hasher at any instant.
//! 2. **Append-only disjoint regions:** `[0..committed_bytes)` is completely
//!    initialized and permanently immutable for all lock-free readers until exclusive
//!    `Arc::get_mut` recycling. Readers never form `&[u8]` over any byte at or past
//!    `committed_bytes`.
//! 3. **Contiguous initialization & publish ordering:** [`ArenaWriter`] tracks
//!    `written_end`, asserting `committed <= offset <= written_end` on every write
//!    and `new_committed <= written_end` before publishing `committed_bytes` with
//!    `Ordering::Release`.
//! 4. **Safe recycling:** [`ArenaShared::can_recycle`] and [`ArenaShared::reset`]
//!    require `&mut self` (reachable only after `Arc::get_mut` proves zero external
//!    `Extent` reader clones exist) and assert `Arc::get_mut(&mut self.buf).is_some()`,
//!    establishing an `Acquire` happens-before edge with the last dropping `Bytes`
//!    slice before reusing the arena.

use std::alloc::{Layout, alloc, dealloc};
use std::cell::Cell;
use std::marker::PhantomData;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;

use super::{ENTRY_HEADER_SIZE, MIN_ENTRY_SIZE};

/// Owns the raw demand-paged heap allocation for an extent's arena buffer.
/// Wrapped in `Arc` so that zero-copy [`Bytes`] slices ([`OwnedArenaSlice`]) keep
/// the allocation alive even after the owning extent is dropped.
struct ArenaBuffer {
    ptr: NonNull<u8>,
    capacity: u32,
    layout: Layout,
}

// SAFETY: `ArenaBuffer` owns a unique heap allocation created via `std::alloc::alloc`
// and freed exactly once in `Drop`. All concurrent accesses go through `ArenaShared`
// (reads strictly within `[0..committed_bytes)`) and the unique `!Sync` `ArenaWriter`
// (writes strictly within `[committed_bytes..capacity)`), synchronized via
// `Release`/`Acquire` on `committed_bytes` and `Arc::get_mut` on `reset`.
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

/// Shared lock-free read-only arena half (`Send + Sync`, zero `Mutex`).
///
/// Created paired with exactly one unique [`ArenaWriter`] via [`ArenaShared::allocate`].
pub(super) struct ArenaShared {
    buf: Arc<ArenaBuffer>,
    /// Cached raw pointer from `buf.ptr` to eliminate `Arc` pointer chasing on
    /// hot-path reads and writes. Valid for the lifetime of `self.buf`.
    ptr: NonNull<u8>,
    /// Cached capacity from `buf.capacity` (in bytes).
    capacity: usize,
    /// Contiguous byte frontier: `[0..committed_bytes)` is completely initialized
    /// and permanently immutable for lock-free readers until `&mut self` `reset`.
    committed_bytes: AtomicU64,
}

// SAFETY: `ArenaShared::ptr` is an immutable cached copy of `self.buf.ptr` (backed
// by `Arc<ArenaBuffer>`). Readers only access `[0..committed_bytes)` after an
// `Acquire` load; only the unique `!Sync` `ArenaWriter` paired with this instance
// may write `[committed_bytes..capacity)` before advancing `committed_bytes` with `Release`.
unsafe impl Send for ArenaShared {}
unsafe impl Sync for ArenaShared {}

impl ArenaShared {
    /// Allocate a fresh demand-paged arena of `capacity` bytes and return its
    /// `(ArenaShared, ArenaWriter)` halves.
    pub(super) fn allocate(capacity: u32) -> (Self, ArenaWriter) {
        let buf = ArenaBuffer::allocate(capacity);
        let ptr = buf.ptr;
        let cap = buf.capacity();
        let shared = Self {
            buf,
            ptr,
            capacity: cap,
            committed_bytes: AtomicU64::new(0),
        };
        let writer = ArenaWriter {
            hasher: crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc),
            committed: 0,
            written_end: 0,
            _not_sync: PhantomData,
        };
        (shared, writer)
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
        // unique `ArenaWriter::commit_bytes` `Ordering::Release` store (which verified
        // `[0..len)` was contiguously initialized and `<= capacity`). The prefix
        // `[0..len)` is never mutated while `&self` is borrowed because `reset`
        // requires `&mut self` and `ArenaWriter` only writes at `offset >= committed`.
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

    /// Returns `true` iff no reader [`OwnedArenaSlice`] holds a clone of the arena
    /// buffer, establishing an `Acquire` happens-before edge with the last reader's `Arc::drop`.
    #[inline]
    pub(super) fn can_recycle(&mut self) -> bool {
        Arc::get_mut(&mut self.buf).is_some()
    }

    /// Reset the committed frontier to `0` for O(1) arena reuse.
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
    }
}

/// Unique exclusive writer half paired 1-to-1 with an [`ArenaShared`].
///
/// `Send`, **`!Sync`**, and **`!Clone`**. Owns the incremental CRC32 hasher and
/// tail write frontier directly with **zero `Mutex` overhead**; Rust's borrow
/// checker statically enforces exclusive mutable access (`&mut self`).
pub(super) struct ArenaWriter {
    hasher: crc_fast::Digest,
    /// Cached committed frontier (kept in sync by `commit_bytes`).
    committed: usize,
    /// High-water mark of contiguously initialized bytes in the paired `ArenaShared`.
    written_end: usize,
    /// Explicitly opt out of `Sync` while keeping `Send`.
    _not_sync: PhantomData<Cell<()>>,
}

impl ArenaWriter {
    /// Current committed byte frontier (cached by the sole writer).
    #[inline(always)]
    pub(super) fn committed_bytes(&self) -> u64 {
        self.committed as u64
    }

    /// Borrow the incremental CRC32 hasher for finalization.
    #[inline(always)]
    pub(super) fn hasher(&self) -> &crc_fast::Digest {
        &self.hasher
    }

    /// Mutably borrow the incremental CRC32 hasher for appending bytes.
    #[inline(always)]
    pub(super) fn hasher_mut(&mut self) -> &mut crc_fast::Digest {
        &mut self.hasher
    }

    /// Write a 16-byte entry header + optional payload contiguously at `offset`
    /// and advance `written_end` with a single bounds check (without updating the
    /// incremental CRC32 hasher — used by batched writes that hash the contiguous
    /// written slice in a single SIMD pass).
    #[inline(always)]
    pub(super) fn write_entry(
        &mut self,
        shared: &ArenaShared,
        offset: usize,
        header: &[u8; ENTRY_HEADER_SIZE],
        payload: &[u8],
    ) {
        let end = offset
            .checked_add(ENTRY_HEADER_SIZE + payload.len())
            .expect("arena write offset overflow");
        assert!(
            offset >= self.committed && offset <= self.written_end && end <= shared.capacity,
            "invalid arena entry write [{offset}..{end}) (committed={}, written_end={}, capacity={})",
            self.committed,
            self.written_end,
            shared.capacity
        );
        // SAFETY: `[offset..end)` lies within `[committed..capacity)`. Because `ArenaWriter`
        // is unique (`!Clone`, `!Sync`) and paired 1-to-1 with `shared` inside `ExtentWriter`,
        // `&mut self` statically proves exclusive writer access to `[committed..capacity)`,
        // and `header`/`payload` do not alias the unwritten tail.
        unsafe {
            let dst = shared.ptr.as_ptr().add(offset);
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
    }

    /// Copy a universally framed raw entry (`[payload_len: 4B][ts: 8B][span: 4B][payload]`)
    /// directly into `[offset..offset + raw_entry.len())` and stamp `ts_bytes` into
    /// `[offset + 4..offset + 12)` in-place inside the arena with zero intermediate
    /// stack header buffer copy.
    #[inline(always)]
    pub(super) fn write_stamped_entry(
        &mut self,
        shared: &ArenaShared,
        offset: usize,
        raw_entry: &[u8],
        ts_bytes: &[u8; 8],
    ) {
        let len = raw_entry.len();
        debug_assert!(len >= ENTRY_HEADER_SIZE);
        let end = offset
            .checked_add(len)
            .expect("arena write offset overflow");
        assert!(
            offset >= self.committed && offset <= self.written_end && end <= shared.capacity,
            "invalid arena stamped entry write [{offset}..{end}) (committed={}, written_end={}, capacity={})",
            self.committed,
            self.written_end,
            shared.capacity
        );
        // SAFETY: `[offset..end)` lies within `[committed..capacity)` and `len >= 16`.
        // `&mut self` proves exclusive writer access to `[committed..capacity)`.
        unsafe {
            let dst = shared.ptr.as_ptr().add(offset);
            std::ptr::copy_nonoverlapping(raw_entry.as_ptr(), dst, len);
            std::ptr::copy_nonoverlapping(ts_bytes.as_ptr(), dst.add(4), 8);
        }
        if end > self.written_end {
            self.written_end = end;
        }
    }

    /// Write a 16-byte entry header + optional payload contiguously at `offset`,
    /// update the incremental CRC32 hasher, and advance `written_end` with a single
    /// bounds check.
    #[inline(always)]
    pub(super) fn write_entry_and_hash(
        &mut self,
        shared: &ArenaShared,
        offset: usize,
        header: &[u8; ENTRY_HEADER_SIZE],
        payload: &[u8],
    ) {
        self.write_entry(shared, offset, header, payload);
        self.hasher.update(header);
        if !payload.is_empty() {
            self.hasher.update(payload);
        }
    }

    /// Copy `src` into `[offset..offset + src.len())` in the unwritten tail.
    ///
    /// Enforces `committed <= offset <= written_end` and `offset + src.len() <= capacity`,
    /// guaranteeing both reader-writer disjointness and contiguous initialization.
    #[inline(always)]
    pub(super) fn write_at(&mut self, shared: &ArenaShared, offset: usize, src: &[u8]) {
        let end = offset
            .checked_add(src.len())
            .expect("arena write offset overflow");
        assert!(
            offset >= self.committed && offset <= self.written_end && end <= shared.capacity,
            "invalid arena write [{offset}..{end}) (committed={}, written_end={}, capacity={})",
            self.committed,
            self.written_end,
            shared.capacity
        );
        if !src.is_empty() {
            // SAFETY: Bounds `[offset..end) <= capacity` and `offset >= committed` were
            // asserted above; `&mut self` on the unique `ArenaWriter` statically proves
            // exclusive writer access and `src` does not alias the unwritten tail.
            unsafe {
                let dst = shared.ptr.as_ptr().add(offset);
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
    pub(super) fn update_hasher_from_written(
        &mut self,
        shared: &ArenaShared,
        start: usize,
        len: usize,
    ) {
        let end = start.checked_add(len).expect("arena writer slice overflow");
        assert!(
            end <= self.written_end,
            "arena writer slice [{start}..{end}) exceeds initialized written_end ({})",
            self.written_end
        );
        // SAFETY: `[start..end)` is within `[0..written_end) <= capacity`, fully
        // initialized, and immutable for the duration of `self.hasher.update(...)`.
        let slice = unsafe { std::slice::from_raw_parts(shared.ptr.as_ptr().add(start), len) };
        self.hasher.update(slice);
    }

    /// Publish `[0..new_committed)` to lock-free readers with `Ordering::Release`.
    #[inline(always)]
    pub(super) fn commit_bytes(&mut self, shared: &ArenaShared, new_committed: u64) {
        let new_usize = new_committed as usize;
        assert!(
            new_usize >= self.committed && new_usize <= self.written_end,
            "invalid commit_bytes {new_usize} (committed={}, written_end={})",
            self.committed,
            self.written_end
        );
        self.committed = new_usize;
        shared
            .committed_bytes
            .store(new_committed, Ordering::Release);
    }

    /// Reset the writer's CRC32 hasher and frontier cursors during O(1) extent recycling.
    pub(super) fn reset(&mut self) {
        self.hasher.reset();
        self.committed = 0;
        self.written_end = 0;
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
        // SAFETY: Constructed exclusively by `ArenaShared::committed_owned_slice` with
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_read_and_owned_slice_recycle() {
        let (mut shared, mut writer) = ArenaShared::allocate(128);
        assert_eq!(shared.committed_bytes(Ordering::Acquire), 0);
        assert!(shared.committed_slice().is_empty());

        let header = [0x5Au8; ENTRY_HEADER_SIZE];
        writer.write_entry(&shared, 0, &header, b"hello");
        writer.write_at(&shared, ENTRY_HEADER_SIZE + 5, b"world");
        // Uncommitted bytes must remain invisible to lock-free readers.
        assert!(shared.committed_slice().is_empty());
        writer.commit_bytes(&shared, (ENTRY_HEADER_SIZE + 5) as u64);
        assert_eq!(shared.committed_slice().len(), ENTRY_HEADER_SIZE + 5);
        writer.update_hasher_from_written(&shared, 0, ENTRY_HEADER_SIZE + 5);
        writer.commit_bytes(&shared, (ENTRY_HEADER_SIZE + 10) as u64);

        let owned = shared.committed_owned_slice(ENTRY_HEADER_SIZE, 5);
        assert_eq!(&owned[..], b"hello");
        let owned2 = shared.committed_owned_slice(ENTRY_HEADER_SIZE + 5, 5);
        assert_eq!(&owned2[..], b"world");
        assert!(!shared.can_recycle());
        drop(owned2);
        assert!(!shared.can_recycle());
        drop(owned);
        assert!(shared.can_recycle());

        shared.reset();
        writer.reset();
        assert_eq!(writer.committed_bytes(), 0);
        assert!(shared.committed_slice().is_empty());
    }

    /// Cross-thread Release/Acquire publication: readers must only ever see
    /// fully initialized bytes and never alias the writer's uncommitted tail.
    #[test]
    fn concurrent_writer_and_readers_publish_only_initialized_bytes() {
        let (shared, mut writer) = ArenaShared::allocate(16 * 1024);
        let shared = Arc::new(shared);
        let payload = [0xABu8; 64];

        let mut handles = Vec::new();
        for _ in 0..3 {
            let shared = Arc::clone(&shared);
            handles.push(std::thread::spawn(move || {
                let mut last = 0usize;
                for _ in 0..100 {
                    let committed = shared.committed_bytes(Ordering::Acquire) as usize;
                    assert!(committed >= last);
                    assert!(committed <= shared.capacity);
                    last = committed;
                    let slice = shared.committed_slice();
                    assert!(slice.len() >= committed);
                    if committed >= ENTRY_HEADER_SIZE + payload.len() {
                        let owned = shared.committed_owned_slice(0, committed);
                        assert_eq!(&owned[..], &slice[..committed]);
                    }
                    std::hint::spin_loop();
                }
            }));
        }
        let writer_shared = Arc::clone(&shared);
        handles.push(std::thread::spawn(move || {
            let mut offset = 0usize;
            for i in 0..100u32 {
                let mut header = [0u8; ENTRY_HEADER_SIZE];
                header[..4].copy_from_slice(&i.to_be_bytes());
                writer.write_entry_and_hash(&writer_shared, offset, &header, &payload);
                offset += ENTRY_HEADER_SIZE + payload.len();
                writer.commit_bytes(&writer_shared, offset as u64);
            }
        }));
        for handle in handles {
            handle.join().expect("arena concurrency test panicked");
        }
    }

    #[test]
    fn write_stamped_entry_stamps_timestamp_in_place() {
        let (shared, mut writer) = ArenaShared::allocate(64);
        let mut raw = [0u8; ENTRY_HEADER_SIZE + 4];
        raw[4..12].copy_from_slice(&0u64.to_be_bytes());
        raw[ENTRY_HEADER_SIZE..].copy_from_slice(b"data");
        writer.write_stamped_entry(&shared, 0, &raw, &0x1122_3344_5566_7788u64.to_be_bytes());
        writer.commit_bytes(&shared, raw.len() as u64);
        assert_eq!(
            &shared.committed_slice()[4..12],
            &0x1122_3344_5566_7788u64.to_be_bytes()
        );
        assert_eq!(&shared.committed_slice()[ENTRY_HEADER_SIZE..], b"data");
    }

    #[test]
    #[should_panic(expected = "exceeds committed_bytes")]
    fn owned_slice_rejects_uncommitted_bytes() {
        let (shared, mut writer) = ArenaShared::allocate(64);
        writer.write_at(&shared, 0, b"abc");
        writer.commit_bytes(&shared, 1);
        let _ = shared.committed_owned_slice(0, 2);
    }

    #[test]
    #[should_panic(expected = "invalid commit_bytes")]
    fn commit_rejects_unwritten_bytes() {
        let (shared, mut writer) = ArenaShared::allocate(64);
        writer.commit_bytes(&shared, 1);
    }
}
