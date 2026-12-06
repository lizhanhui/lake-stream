use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use super::INDEX_INTERVAL_BYTES;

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
pub(super) struct SparseExtentIndex {
    /// Interleaved `(packed_offset_entry, span_max_ts)` pairs so every 4 KiB anchor
    /// update touches a single cache line and a single TLB entry instead of two
    /// 512 KiB-apart arrays.
    entries: Box<[(AtomicU64, AtomicU64)]>,
    len: AtomicU32,
    last_byte_pos: AtomicU32,
}

impl SparseExtentIndex {
    pub(super) fn new(extent_capacity: u32) -> Self {
        let slots = (extent_capacity as usize).div_ceil(INDEX_INTERVAL_BYTES as usize) + 1;
        Self {
            entries: zeroed_atomic_u64_pair_slice(slots),
            len: AtomicU32::new(0),
            last_byte_pos: AtomicU32::new(0),
        }
    }

    /// O(1) reset for extent pool recycling (1 ns, zero `memset`).
    #[inline]
    pub(super) fn reset(&self) {
        self.len.store(0, Ordering::Relaxed);
        self.last_byte_pos.store(0, Ordering::Relaxed);
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        self.len.load(Ordering::Acquire) as usize
    }

    #[cfg(test)]
    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.entries.len()
    }

    /// Record a committed entry into the sparse index (single-writer only).
    ///
    /// Inserts a new anchor when `len == 0` or `byte_pos - last_byte_pos >= 4096`,
    /// otherwise updates the current tail span's per-span maximum `entries[len - 1].1`.
    #[inline]
    pub(super) fn record_entry(&self, rel_offset: u32, byte_pos: u32, timestamp_ms: u64) {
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
    pub(super) fn begin_batch(&self) -> (usize, u32, u64) {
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
    pub(super) fn record_entry_batched(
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
    pub(super) fn commit_batch(&self, orig_len: usize, new_len: usize, last_bp: u32) {
        if new_len != orig_len {
            self.last_byte_pos.store(last_bp, Ordering::Relaxed);
            self.len.store(new_len as u32, Ordering::Release);
        }
    }

    #[inline]
    pub(super) fn offset_entry(&self, idx: usize) -> (u32, u32) {
        unpack_offset_entry(self.entries[idx].0.load(Ordering::Acquire))
    }

    #[inline]
    pub(super) fn time_entry(&self, idx: usize) -> u64 {
        self.entries[idx].1.load(Ordering::Acquire)
    }

    /// Binary-search `0..idx_len` for the last anchor `k` whose `rel_offset <= target_rel`.
    #[inline]
    pub(super) fn floor_span(&self, target_rel: u32, idx_len: usize) -> Option<usize> {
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
    pub(super) fn first_span_ge_timestamp(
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
