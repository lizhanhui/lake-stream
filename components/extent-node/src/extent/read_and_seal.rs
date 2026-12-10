use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentState, Offset, StreamId, StreamRecord};

use super::{
    ENTRY_HEADER_SIZE, Extent, ExtentWriter, FLAG_CHECKSUM_RECEIVED, LIMIT_OPEN,
    decode_entry_header,
};

impl Extent {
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
        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len();
        let idx_len = self.index.len();
        let target_rel = u32::try_from(offset.0 - self.start_offset.0).ok()?;
        let span_idx = self.index.floor_span(target_rel, idx_len)?;
        let (anchor_rel, anchor_byte_pos) = self.index.offset_entry(span_idx);

        let mut pos = anchor_byte_pos as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;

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
        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len() as u64;
        if end_offset >= committed_offset {
            return Some((committed_offset, committed_bytes));
        }

        let idx_len = self.index.len();
        let target_rel = u32::try_from(end_offset - self.start_offset.0).ok()?;
        let span_idx = self.index.floor_span(target_rel, idx_len)?;
        let (anchor_rel, anchor_byte_pos) = self.index.offset_entry(span_idx);

        let mut pos = anchor_byte_pos as usize;
        let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
        let cb = arena.len();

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
    /// Returns zero-copy `StreamRecord`s referencing only the committed `[start..committed_byte_pos)`
    /// arena prefix (never materializing `&[u8]` over uninitialized or concurrently-written bytes).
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
        let committed_byte_pos = self.arena.committed_bytes(Ordering::Acquire) as usize;
        let start_pos = start_byte_pos as usize;
        let mut pos = start_pos;
        let mut cur_offset = base_offset.0;

        if max_entries == 0 || start_pos >= committed_byte_pos || cur_offset >= effective_end {
            return Ok(Vec::new());
        }

        let mut result = Vec::with_capacity((max_entries as usize).min(1024));
        let committed_window = self
            .arena
            .committed_owned_slice(start_pos, committed_byte_pos - start_pos);

        for _ in 0..max_entries {
            if pos + ENTRY_HEADER_SIZE > committed_byte_pos || cur_offset >= effective_end {
                break;
            }
            let rel = pos - start_pos;
            let (len, timestamp_ms, offset_span) = decode_entry_header(&committed_window[rel..]);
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
                payload: committed_window
                    .slice((payload_start - start_pos)..(payload_end - start_pos)),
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
        let arena = self.arena.committed_slice();
        let committed_byte_pos = arena.len();
        let start_pos = start_byte_pos as usize;
        let mut cur_offset = base_offset.0;
        if max_entries == 0 || start_pos >= committed_byte_pos || cur_offset >= effective_end {
            return (0, 0, Bytes::new());
        }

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
            let slice = self.arena.committed_owned_slice(start_pos, pos - start_pos);
            (emitted, payload_bytes, slice)
        }
    }

    /// Fused floor-lookup + zero-copy wire slice read from a single atomic snapshot
    /// of `(committed_offset, limit_offset, committed_slice)`.
    ///
    /// Eliminates redundant `Acquire` loads between `next_offset`,
    /// `sealed_limit_end_offset`, `lookup_entry_floor`, and `read_wire_slice`.
    pub fn read_wire_slice_from_offset(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: usize,
    ) -> Result<(Offset, u32, u64, Bytes), StorageError> {
        if max_entries == 0 {
            return Ok((offset, 0, 0, Bytes::new()));
        }
        if self.is_corrupt() {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} failed CRC32 verification (corrupt)",
                    stream_id, self.id
                ),
            }
            .build());
        }

        let committed = self.committed_offset.load(Ordering::Acquire);
        let limit = self.limit_offset.load(Ordering::Acquire);
        let end_offset = committed.min(limit);
        if limit != LIMIT_OPEN
            && offset.0 >= self.start_offset.0
            && offset.0 < limit
            && offset.0 >= end_offset
        {
            return Err(InternalSnafu {
                message: format!(
                    "stream {}: extent {} replica incomplete at offset {} (local_end={}, sealed_end={})",
                    stream_id, self.id, offset.0, end_offset, limit
                ),
            }
            .build());
        }
        let effective_end = if max_offset > 0 {
            end_offset.min(max_offset)
        } else {
            end_offset
        };
        if offset.0 < self.start_offset.0 || offset.0 >= effective_end {
            return Ok((offset, 0, 0, Bytes::new()));
        }

        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len();
        let idx_len = self.index.len();
        let floor = u32::try_from(offset.0 - self.start_offset.0)
            .ok()
            .and_then(|rel| self.index.floor_span(rel, idx_len))
            .and_then(|span_idx| {
                let (anchor_rel, anchor_byte_pos) = self.index.offset_entry(span_idx);
                let mut pos = anchor_byte_pos as usize;
                let mut cur_offset = self.start_offset.0 + anchor_rel as u64;
                while pos + ENTRY_HEADER_SIZE <= committed_bytes && cur_offset < end_offset {
                    let (payload_len, _ts, span) = decode_entry_header(&arena[pos..]);
                    let next_pos = pos + ENTRY_HEADER_SIZE + payload_len;
                    if next_pos > committed_bytes {
                        break;
                    }
                    let next_offset = cur_offset + span as u64;
                    if offset.0 < next_offset {
                        return Some((cur_offset, pos));
                    }
                    pos = next_pos;
                    cur_offset = next_offset;
                }
                None
            });

        let Some((base_offset, start_pos)) = floor else {
            return Err(InternalSnafu {
                message: format!("index lookup failed for offset {}", offset.0),
            }
            .build());
        };

        let mut pos = start_pos;
        let mut cur_offset = base_offset;
        let mut emitted = 0u32;
        let mut payload_bytes = 0u64;

        for _ in 0..max_entries {
            if pos + ENTRY_HEADER_SIZE > committed_bytes || cur_offset >= effective_end {
                break;
            }
            let (len, _ts, offset_span) = decode_entry_header(&arena[pos..]);
            let next_offset = cur_offset.saturating_add(offset_span as u64);
            if next_offset > effective_end {
                break;
            }
            let entry_end = pos + ENTRY_HEADER_SIZE + len;
            if entry_end > committed_bytes {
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
            Ok((Offset(base_offset), 0, 0, Bytes::new()))
        } else {
            let slice = self.arena.committed_owned_slice(start_pos, pos - start_pos);
            Ok((Offset(base_offset), emitted, payload_bytes, slice))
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
    pub(super) fn offset_at_byte_pos(&self, target_byte_pos: u64) -> Option<Offset> {
        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len();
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
        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len();
        if committed_bytes < ENTRY_HEADER_SIZE {
            return None;
        }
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

        let arena = self.arena.committed_slice();
        let committed_bytes = arena.len();
        let idx_len = self.index.len();
        if idx_len == 0 || committed_bytes < ENTRY_HEADER_SIZE {
            return None;
        }

        let lo_rel = u32::try_from(lo_offset - self.start_offset.0).ok()?;
        let last_rel = u32::try_from(readable_end - 1 - self.start_offset.0).ok()?;
        let first_span = self.index.floor_span(lo_rel, idx_len)?;
        let last_span = self.index.floor_span(last_rel, idx_len)?;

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

    /// Seal this extent by setting `limit_offset` to the maximum exclusive logical
    /// offset it will accept.
    ///
    /// Seal this extent at an explicit exclusive logical `committed_offset`
    /// (SM/secondary path — pure atomic CAS, never touches the CRC32 hasher).
    pub fn seal_at(&self, committed_offset: u64) -> u64 {
        let target = committed_offset.max(self.start_offset.0);
        match self.limit_offset.compare_exchange(
            LIMIT_OPEN,
            target,
            Ordering::Release,
            Ordering::Acquire,
        ) {
            Ok(_) => target,
            Err(existing) => existing,
        }
    }

    /// Whether this extent is sealed.
    pub fn is_immutable(&self) -> bool {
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

    /// Store the primary's CRC32 checksum and committed byte count from a
    /// `ForwardChecksum` frame.
    pub fn store_primary_checksum_with_bytes(&self, crc32: u32, committed_bytes: u64) {
        self.finalized_crc32.store(crc32, Ordering::Release);
        self.expected_committed_bytes
            .store(committed_bytes, Ordering::Release);
        self.flags
            .fetch_or(FLAG_CHECKSUM_RECEIVED, Ordering::Release);
    }

    /// The extent state (Mutable or Immutable).
    pub fn state(&self) -> ExtentState {
        if self.is_immutable() {
            ExtentState::Immutable
        } else {
            ExtentState::Mutable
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

    /// Total bytes written (committed byte frontier).
    #[inline]
    pub fn bytes_written(&self) -> u64 {
        self.arena.committed_bytes(Ordering::Relaxed)
    }

    /// Arena capacity in bytes.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Return a contiguous `Bytes` view of all externally readable entry data in the arena.
    /// Respects any downward seal-offset correction (WAS §4.3.2) and never aliases
    /// uninitialized or concurrently-written tail bytes.
    pub fn committed_data(&self) -> Bytes {
        let committed = self.committed_offset.load(Ordering::Acquire);
        let committed_bytes = self.arena.committed_bytes(Ordering::Acquire) as usize;
        let limit = self.limit_offset.load(Ordering::Acquire);
        let cb = if limit != LIMIT_OPEN && limit < committed {
            match self.byte_end_for_offset(limit) {
                Some(bp) => (bp as usize).min(committed_bytes),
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
            committed_bytes
        };
        if cb == 0 {
            return Bytes::new();
        }
        self.arena.committed_owned_slice(0, cb)
    }
}

impl ExtentWriter {
    /// Seal this extent by setting `limit_offset` to the maximum exclusive logical
    /// offset it will accept.
    ///
    /// - If `committed_offset` is `Some(offset)` (SM/secondary path): seals at
    ///   `offset.max(self.start_offset.0)`.
    /// - If `None` (primary path): seals at the current `committed_offset` and
    ///   finalizes the incremental CRC32 directly from `self.arena_writer.hasher()`
    ///   with zero locking (exclusive `&mut self` proves no concurrent write).
    pub fn seal(&mut self, committed_offset: Option<u64>) -> u64 {
        if let Some(offset) = committed_offset {
            self.reader.seal_at(offset)
        } else {
            let final_offset = self.committed_offset;
            match self.reader.limit_offset.compare_exchange(
                LIMIT_OPEN,
                final_offset,
                Ordering::Release,
                Ordering::Acquire,
            ) {
                Ok(_) => {}
                Err(existing) => return existing,
            }

            let crc = self.arena_writer.hasher().clone().finalize();
            self.reader.finalized_crc32.store(crc, Ordering::Release);
            final_offset
        }
    }

    /// Attempt to verify the CRC32 checksum against the primary's value.
    ///
    /// Zero-`Mutex`: exclusive `&mut self` statically guarantees no concurrent
    /// replication write is mutating `self.arena_writer.hasher()`.
    pub fn try_verify_checksum(&mut self) -> Option<bool> {
        let ext = &self.reader;
        let flags = ext.flags.load(Ordering::Acquire);
        if flags & FLAG_CHECKSUM_RECEIVED == 0 {
            return None;
        }

        let mut limit = ext.limit_offset.load(Ordering::Acquire);
        let committed = self.committed_offset;
        if limit == LIMIT_OPEN {
            let expected_bytes = ext.expected_committed_bytes.load(Ordering::Acquire);
            if expected_bytes == u64::MAX {
                return None;
            }
            let local_bytes = self.arena_writer.committed_bytes();
            if local_bytes < expected_bytes {
                return None;
            }
            match ext.limit_offset.compare_exchange(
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

        let local_crc = self.arena_writer.hasher().clone().finalize();
        let primary_crc = ext.finalized_crc32.load(Ordering::Acquire);
        Some(local_crc == primary_crc)
    }
}
