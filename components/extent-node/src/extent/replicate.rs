use std::sync::atomic::Ordering;

use common::errors::{
    ExtentFullSnafu, ExtentImmutableSnafu, InternalSnafu, InvalidFrameSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu, StorageError,
};
use common::types::Offset;
use smallvec::SmallVec;

use super::index::SparseIndexEntry;
use super::{
    AppendResult, ENTRY_HEADER_SIZE, ExtentWriter, INDEX_INTERVAL_BYTES, LIMIT_OPEN,
    decode_entry_header, encode_entry_header,
};

impl ExtentWriter {
    /// Replicate one entry at the exact logical offset, byte position, offset span,
    /// and timestamp assigned by the primary.
    pub fn replicate_entry(
        &mut self,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        payload: &[u8],
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "replicate_entry requires offset_span >= 1",
            }
            .build());
        }

        if offset.0 < self.reader.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward: offset {} < extent start_offset {}",
                    offset.0, self.reader.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(self.committed_offset);
        if offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: self.reader.id,
                expected_offset,
                received_offset: offset,
            }
            .build());
        }

        let expected_byte_pos = self.arena_writer.committed_bytes();
        if byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: self.reader.id,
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
        let limit_offset = self.reader.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let rel_offset_u64 = offset.0 - self.reader.start_offset.0;
        if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;
        let new_committed_bytes = byte_pos + entry_len as u64;
        if new_committed_bytes > self.reader.capacity as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
        self.arena_writer.write_entry_and_hash(
            &self.reader.arena,
            byte_pos as usize,
            &header,
            payload,
        );

        self.entry_count += 1;
        self.reader
            .entry_count
            .store(self.entry_count, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&self.reader.arena, new_committed_bytes);
        self.track_and_publish_timestamp(timestamp_ms);

        let orig_idx_len = self.idx_len;
        let mut tail_dirty = false;
        self.reader.index.record_entry_batched(
            &mut self.idx_len,
            &mut self.idx_last_bp,
            &mut self.idx_tail_max,
            &mut tail_dirty,
            SparseIndexEntry {
                rel_offset: rel_offset_u64 as u32,
                byte_pos: byte_pos as u32,
                timestamp_ms,
            },
        );
        self.reader
            .index
            .commit_batch(orig_idx_len, self.idx_len, self.idx_tail_max, tail_dirty);

        self.committed_offset = new_offset;
        self.reader
            .committed_offset
            .store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset,
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Replicate a batch of contiguous single `Forward` entries
    /// `(offset, byte_pos, offset_span, timestamp_ms, payload)` atomically
    /// (all-or-nothing) with a single contiguous SIMD CRC32 pass and frontier publish.
    ///
    /// Returns `(entry_count, total_offset_span, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_batch(
        &mut self,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<(usize, u32, u64, u64), StorageError> {
        if entries.is_empty() {
            return Ok((0, 0, 0, 0));
        }

        let start_offset = self.reader.start_offset.0;
        let capacity = self.reader.capacity as u64;
        let extent_id = self.reader.id;
        let limit_offset = self.reader.limit_offset.load(Ordering::Acquire);

        // Pass 1: validate the entire batch before mutating arena, hasher, or index.
        let mut expected_offset = self.committed_offset;
        let start_byte_pos = self.arena_writer.committed_bytes();
        let mut expected_byte_pos = start_byte_pos;
        for &(offset, byte_pos, offset_span, _timestamp_ms, payload) in entries {
            if offset_span == 0 {
                return Err(InvalidFrameSnafu {
                    message: "replicate_batch requires offset_span >= 1",
                }
                .build());
            }
            if offset.0 < start_offset {
                return Err(InternalSnafu {
                    message: format!(
                        "stale forward: offset {} < extent start_offset {}",
                        offset.0, start_offset
                    ),
                }
                .build());
            }
            if offset.0 != expected_offset {
                return Err(ReplicationGapSnafu {
                    extent_id,
                    expected_offset: Offset(expected_offset),
                    received_offset: offset,
                }
                .build());
            }
            if byte_pos != expected_byte_pos {
                return Err(ReplicationPositionMismatchSnafu {
                    extent_id,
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
                return Err(ExtentImmutableSnafu { extent_id }.build());
            }
            let rel_offset_u64 = offset.0 - start_offset;
            if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
                return Err(ExtentFullSnafu { extent_id }.build());
            }
            let entry_len = ENTRY_HEADER_SIZE + payload.len();
            let new_byte_pos = byte_pos + entry_len as u64;
            if new_byte_pos > capacity {
                return Err(ExtentFullSnafu { extent_id }.build());
            }
            expected_offset = new_offset;
            expected_byte_pos = new_byte_pos;
        }

        // Pass 2: write entries into arena, hash contiguously in one SIMD pass,
        // update register-cached index & timestamps, then publish once.
        let orig_idx_len = self.idx_len;
        let mut idx_len = orig_idx_len;
        let mut idx_last_bp = self.idx_last_bp;
        let mut idx_tail_max = self.idx_tail_max;
        let mut tail_dirty = false;
        let mut prev_max = self.max_timestamp_ms;
        let mut max_changed = false;
        let mut broke_monotonic = false;
        let mut total_span = 0u32;
        let mut total_payload_bytes = 0u64;
        let mut max_ts = 0u64;

        for &(offset, byte_pos, offset_span, timestamp_ms, payload) in entries {
            let payload_len = payload.len();
            let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
            self.arena_writer
                .write_entry(&self.reader.arena, byte_pos as usize, &header, payload);
            if timestamp_ms < prev_max {
                broke_monotonic = true;
            } else if timestamp_ms > prev_max {
                prev_max = timestamp_ms;
                max_changed = true;
            }
            self.reader.index.record_entry_batched(
                &mut idx_len,
                &mut idx_last_bp,
                &mut idx_tail_max,
                &mut tail_dirty,
                SparseIndexEntry {
                    rel_offset: (offset.0 - start_offset) as u32,
                    byte_pos: byte_pos as u32,
                    timestamp_ms,
                },
            );
            total_span = total_span.saturating_add(offset_span);
            total_payload_bytes += payload_len as u64;
            max_ts = max_ts.max(timestamp_ms);
        }

        let written_len = (expected_byte_pos - start_byte_pos) as usize;
        if written_len > 0 {
            self.arena_writer.update_hasher_from_written(
                &self.reader.arena,
                start_byte_pos as usize,
                written_len,
            );
        }

        self.idx_len = idx_len;
        self.idx_last_bp = idx_last_bp;
        self.idx_tail_max = idx_tail_max;
        self.entry_count += entries.len() as u64;
        self.reader
            .entry_count
            .store(self.entry_count, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&self.reader.arena, expected_byte_pos);
        if broke_monotonic && self.ts_monotonic {
            self.ts_monotonic = false;
            self.reader.ts_monotonic.store(false, Ordering::Release);
        }
        if max_changed {
            self.max_timestamp_ms = prev_max;
            self.reader
                .max_timestamp_ms
                .store(prev_max, Ordering::Release);
        }
        self.reader
            .index
            .commit_batch(orig_idx_len, idx_len, idx_tail_max, tail_dirty);
        self.committed_offset = expected_offset;
        self.reader
            .committed_offset
            .store(expected_offset, Ordering::Release);

        Ok((entries.len(), total_span, total_payload_bytes, max_ts))
    }

    /// Replicate a contiguous `ForwardBatch` payload
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`)
    /// at `(start_offset, start_byte_pos)`:
    /// single contiguous `memcpy` + single SIMD `crc32.update` + sparse index update.
    ///
    /// Returns `(entry_count, total_offset_span, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_raw_batch(
        &mut self,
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

        if start_offset.0 < self.reader.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward batch: offset {} < extent start_offset {}",
                    start_offset.0, self.reader.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(self.committed_offset);
        if start_offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: self.reader.id,
                expected_offset,
                received_offset: start_offset,
            }
            .build());
        }

        let expected_byte_pos = self.arena_writer.committed_bytes();
        if start_byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: self.reader.id,
                expected_byte_pos,
                received_byte_pos: start_byte_pos,
            }
            .build());
        }

        let batch_bytes = raw_arena_entries.len() as u64;
        let new_committed_bytes = start_byte_pos + batch_bytes;
        if new_committed_bytes > self.reader.capacity as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        // Single pass over headers: validate framing while staging sparse 4 KiB
        // index anchors and timestamp metadata in stack registers/SmallVec so a
        // rejected batch never mutates arena, hasher, index, or frontiers.
        let rel_base_u64 = start_offset.0 - self.reader.start_offset.0;
        let orig_idx_len = self.idx_len;
        let mut idx_len = orig_idx_len;
        let mut idx_last_bp = self.idx_last_bp;
        let mut idx_tail_max = self.idx_tail_max;
        let mut orig_tail_max = idx_tail_max;
        let mut orig_tail_dirty = false;
        let mut staged_anchors: SmallVec<[(u32, u32, u64); 16]> = SmallVec::new();

        let mut total_span = 0u32;
        let mut max_ts = 0u64;
        let mut prev_max = self.max_timestamp_ms;
        let mut max_changed = false;
        let mut broke_monotonic = false;
        let mut total_payload_bytes = 0u64;
        let mut rel = 0usize;

        for idx in 0..entry_count {
            if rel + ENTRY_HEADER_SIZE > raw_arena_entries.len() {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "batch entry {idx}/{entry_count} truncated header at byte {rel} (len={})",
                        raw_arena_entries.len()
                    ),
                }
                .build());
            }
            let (payload_len, ts, span) = decode_entry_header(&raw_arena_entries[rel..]);
            if span == 0 {
                return Err(InvalidFrameSnafu {
                    message: format!("batch entry {idx} has invalid offset_span == 0"),
                }
                .build());
            }
            let entry_end = rel
                .checked_add(ENTRY_HEADER_SIZE)
                .and_then(|v| v.checked_add(payload_len))
                .ok_or_else(|| {
                    InvalidFrameSnafu {
                        message: "batch entry length overflow",
                    }
                    .build()
                })?;
            if entry_end > raw_arena_entries.len() {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "batch entry {idx}/{entry_count} truncated payload: need {entry_end} bytes, got {}",
                        raw_arena_entries.len()
                    ),
                }
                .build());
            }

            let entry_rel_offset = rel_base_u64.wrapping_add(total_span as u64) as u32;
            total_span = total_span.checked_add(span).ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "batch total offset_span overflow u32",
                }
                .build()
            })?;
            if ts > max_ts {
                max_ts = ts;
            }
            if ts < prev_max {
                broke_monotonic = true;
            } else if ts > prev_max {
                prev_max = ts;
                max_changed = true;
            }

            let bp = (start_byte_pos as usize + rel) as u32;
            if idx_len == 0 || bp.saturating_sub(idx_last_bp) >= INDEX_INTERVAL_BYTES {
                staged_anchors.push((entry_rel_offset, bp, ts));
                idx_last_bp = bp;
                idx_tail_max = ts;
                idx_len += 1;
            } else if ts > idx_tail_max {
                idx_tail_max = ts;
                if let Some(last_anchor) = staged_anchors.last_mut() {
                    last_anchor.2 = ts;
                } else {
                    orig_tail_max = ts;
                    orig_tail_dirty = true;
                }
            }

            total_payload_bytes += payload_len as u64;
            rel = entry_end;
        }
        if rel != raw_arena_entries.len() {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "batch has {} trailing bytes after {entry_count} entries",
                    raw_arena_entries.len() - rel
                ),
            }
            .build());
        }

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
        let limit_offset = self.reader.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        // All validation passed: commit arena, CRC32, timestamps, sparse index, and offset.
        self.arena_writer.write_at(
            &self.reader.arena,
            start_byte_pos as usize,
            raw_arena_entries,
        );
        self.arena_writer.hasher_mut().update(raw_arena_entries);

        self.entry_count += entry_count as u64;
        self.reader
            .entry_count
            .store(self.entry_count, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&self.reader.arena, new_committed_bytes);

        if broke_monotonic && self.ts_monotonic {
            self.ts_monotonic = false;
            self.reader.ts_monotonic.store(false, Ordering::Release);
        }
        if max_changed {
            self.max_timestamp_ms = prev_max;
            self.reader
                .max_timestamp_ms
                .store(prev_max, Ordering::Release);
        }

        self.idx_len = idx_len;
        self.idx_last_bp = idx_last_bp;
        self.idx_tail_max = idx_tail_max;
        self.reader.index.apply_staged_anchors(
            orig_idx_len,
            orig_tail_max,
            orig_tail_dirty,
            &staged_anchors,
        );

        self.committed_offset = new_offset;
        self.reader
            .committed_offset
            .store(new_offset, Ordering::Release);

        Ok((
            entry_count as usize,
            total_span,
            total_payload_bytes,
            max_ts,
        ))
    }
}
