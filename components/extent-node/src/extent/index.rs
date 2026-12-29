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
    (0..len)
        .map(|_| (AtomicU64::new(0), AtomicU64::new(0)))
        .collect::<Vec<_>>()
        .into_boxed_slice()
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
}

/// Single entry metadata fed into [`SparseExtentIndex::record_entry_batched`].
#[derive(Clone, Copy)]
pub(super) struct SparseIndexEntry {
    pub(super) rel_offset: u32,
    pub(super) byte_pos: u32,
    pub(super) timestamp_ms: u64,
}

impl SparseExtentIndex {
    pub(super) fn new(extent_capacity: u32) -> Self {
        let slots = (extent_capacity as usize).div_ceil(INDEX_INTERVAL_BYTES as usize) + 1;
        Self {
            entries: zeroed_atomic_u64_pair_slice(slots),
            len: AtomicU32::new(0),
        }
    }

    /// O(1) reset for extent pool recycling (1 ns, zero `memset`).
    #[inline]
    pub(super) fn reset(&self) {
        self.len.store(0, Ordering::Relaxed);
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

    /// Record one entry into a writer-cached batch update (single-writer only).
    /// Defers both tail-span max timestamp flush and `len` `Release` publish until
    /// [`Self::commit_batch`] (or anchor advancement).
    #[inline(always)]
    pub(super) fn record_entry_batched(
        &self,
        len: &mut usize,
        last_bp: &mut u32,
        tail_max: &mut u64,
        tail_dirty: &mut bool,
        entry: SparseIndexEntry,
    ) {
        let SparseIndexEntry {
            rel_offset,
            byte_pos,
            timestamp_ms,
        } = entry;
        if *len == 0 || byte_pos.saturating_sub(*last_bp) >= INDEX_INTERVAL_BYTES {
            if *tail_dirty && *len > 0 {
                self.entries[*len - 1].1.store(*tail_max, Ordering::Relaxed);
                *tail_dirty = false;
            }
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
            *tail_dirty = true;
        }
    }

    /// Publish all entries recorded via [`Self::record_entry_batched`] with at most
    /// one tail-span store and a single `Release` store on `len` (plus
    /// `committed_offset` `Release` in caller).
    #[inline(always)]
    pub(super) fn commit_batch(
        &self,
        orig_len: usize,
        new_len: usize,
        tail_max: u64,
        tail_dirty: bool,
    ) {
        if tail_dirty && new_len > 0 {
            self.entries[new_len - 1]
                .1
                .store(tail_max, Ordering::Relaxed);
        }
        if new_len != orig_len {
            self.len.store(new_len as u32, Ordering::Release);
        }
    }

    /// Apply pre-validated anchor updates staged during a single-pass batch
    /// validation (e.g. `replicate_raw_batch`), publishing `len` with `Release`.
    #[inline]
    pub(super) fn apply_staged_anchors(
        &self,
        orig_len: usize,
        orig_tail_max: u64,
        orig_tail_dirty: bool,
        new_anchors: &[(u32, u32, u64)],
    ) {
        if orig_tail_dirty && orig_len > 0 {
            self.entries[orig_len - 1]
                .1
                .store(orig_tail_max, Ordering::Relaxed);
        }
        if !new_anchors.is_empty() {
            debug_assert!(orig_len + new_anchors.len() <= self.entries.len());
            for (i, &(rel_offset, byte_pos, span_max_ts)) in new_anchors.iter().enumerate() {
                let slot = &self.entries[orig_len + i];
                slot.0
                    .store(pack_offset_entry(rel_offset, byte_pos), Ordering::Relaxed);
                slot.1.store(span_max_ts, Ordering::Relaxed);
            }
            self.len
                .store((orig_len + new_anchors.len()) as u32, Ordering::Release);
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
