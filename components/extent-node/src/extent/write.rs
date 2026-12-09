use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{
    ExtentFullSnafu, ExtentImmutableSnafu, InternalSnafu, InvalidFrameSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu, StorageError,
};
use common::types::{Offset, TimestampType};

use super::{
    AppendBatchExtentResult, AppendResult, ENTRY_HEADER_SIZE, Extent, ExtentWriter, LIMIT_OPEN,
    decode_entry_header, encode_entry_header,
};

impl Extent {
    /// Current wall-clock time in Unix epoch milliseconds (used by test convenience wrappers).
    pub(super) fn wall_clock_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }

    /// Record timestamp max/monotonicity for a newly written entry (exclusive writer only).
    #[inline]
    pub(super) fn track_timestamp_exclusive(&self, timestamp_ms: u64) {
        let prev_max = self.max_timestamp_ms.load(Ordering::Relaxed);
        if timestamp_ms < prev_max {
            self.ts_monotonic.store(false, Ordering::Release);
        } else if timestamp_ms > prev_max {
            self.max_timestamp_ms.store(timestamp_ms, Ordering::Release);
        }
    }

    /// Return a zero-copy `Bytes` slice of `[start_byte_pos..end_byte_pos)` directly
    /// backed by this extent's arena (strictly within `0..committed_bytes`).
    #[inline]
    pub fn committed_slice(&self, start_byte_pos: u64, end_byte_pos: u64) -> Bytes {
        let start = start_byte_pos as usize;
        let end = end_byte_pos as usize;
        self.arena
            .committed_owned_slice(start, end.saturating_sub(start))
    }

    /// Validate that `raw_entries` contains exactly `entry_count` contiguous
    /// universally framed 16-byte-header entries
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`)
    /// whose total byte length equals `raw_entries.len()`, every `offset_span >= 1`,
    /// total offset span fits in `u32`, and (when `max_entry_bytes` is `Some(cap)`)
    /// every entry's header+payload fits in `cap`.
    ///
    /// Returns `(total_offset_span, max_timestamp_ms_seen)`.
    pub(super) fn validate_universal_batch_inner(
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
                return Err(common::errors::PayloadTooLargeSnafu {
                    message: format!(
                        "batch entry {idx} size ({payload_len} + {ENTRY_HEADER_SIZE}B header) exceeds max_extent_capacity ({max_cap})"
                    ),
                }
                .build());
            }
            let next_pos = pos
                .checked_add(ENTRY_HEADER_SIZE)
                .and_then(|p| p.checked_add(payload_len))
                .ok_or_else(|| {
                    InvalidFrameSnafu {
                        message: "entry batch byte length overflow",
                    }
                    .build()
                })?;
            if next_pos > raw_entries.len() {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated entry batch payload at entry {idx}: header declares {payload_len}B payload, only {}B remain",
                        raw_entries.len().saturating_sub(pos + ENTRY_HEADER_SIZE)
                    ),
                }
                .build());
            }
            total_span = total_span.checked_add(span).ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "entry batch total offset_span exceeds u32::MAX",
                }
                .build()
            })?;
            max_ts = max_ts.max(ts);
            pos = next_pos;
        }
        if pos != raw_entries.len() {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "entry batch trailing bytes: parsed {entry_count} entries ({pos}B) but payload has {}B",
                    raw_entries.len()
                ),
            }
            .build());
        }
        Ok((total_span, max_ts))
    }

    pub(super) fn validate_universal_batch(
        raw_entries: &[u8],
        entry_count: u32,
    ) -> Result<(u32, u64), StorageError> {
        Self::validate_universal_batch_inner(raw_entries, entry_count, None)
    }

    /// Validate framing and ensure every individual entry fits within `max_entry_bytes`
    /// (`max_extent_capacity`). Used by `AppendBatch` ingress to reject oversized entries
    /// before touching the active extent (CRB-003).
    pub(crate) fn validate_batch_entry_sizes(
        raw_entries: &[u8],
        entry_count: u32,
        max_entry_bytes: usize,
    ) -> Result<(u32, u64), StorageError> {
        Self::validate_universal_batch_inner(raw_entries, entry_count, Some(max_entry_bytes))
    }
}

impl ExtentWriter {
    /// Convenience wrapper for tests: append a single-offset record using wall-clock time.
    pub fn append(&mut self, payload: Bytes) -> Result<AppendResult, StorageError> {
        self.append_entry(payload, 1, Extent::wall_clock_ms())
    }

    /// Append one entry spanning `offset_span` (`>= 1`) logical offsets.
    ///
    /// Zero-`Mutex` hot path: exclusive write access is enforced at compile time by
    /// `&mut self` on the unique `!Sync` `ExtentWriter`, while concurrent readers
    /// proceed lock-free over `[0..committed_bytes)`.
    #[inline]
    pub fn append_entry(
        &mut self,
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

        let ext = &self.reader;
        let current_offset = ext.committed_offset.load(Ordering::Relaxed);
        let new_offset = current_offset
            .checked_add(offset_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        // Check seal limit.
        let limit_offset = ext.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu { extent_id: ext.id }.build());
        }

        // Guard per-extent u32 relative offset invariant (triggers ~10us autonomous rollover).
        let rel_offset_u64 = current_offset - ext.start_offset.0;
        let new_rel_offset_u64 = rel_offset_u64 + offset_span as u64;
        if new_rel_offset_u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }
        let rel_offset = rel_offset_u64 as u32;

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;

        // 1. Check arena byte capacity and reserve slot.
        let byte_pos = ext.write_cursor.load(Ordering::Relaxed);
        if byte_pos + entry_len as u64 > ext.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }
        ext.write_cursor
            .store(byte_pos + entry_len as u64, Ordering::Relaxed);

        let entries = ext.entry_count.load(Ordering::Relaxed);
        ext.entry_count.store(entries + 1, Ordering::Relaxed);

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);

        // 2 & 3. Write entry into the unwritten arena tail and update incremental CRC32.
        self.arena_writer.write_entry_and_hash(
            &ext.arena,
            byte_pos as usize,
            &header,
            payload.as_ref(),
        );

        // 4. Publish committed state in strict order:
        //    bytes -> timestamp bounds -> sparse index -> committed_offset.
        let new_committed_bytes = byte_pos + entry_len as u64;
        self.arena_writer
            .commit_bytes(&ext.arena, new_committed_bytes);
        ext.track_timestamp_exclusive(timestamp_ms);
        ext.index
            .record_entry(rel_offset, byte_pos as u32, timestamp_ms);
        ext.committed_offset.store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset: Offset(current_offset),
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Contiguous batch append of `entry_count` universally framed
    /// 16-byte-header entries (`[len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`).
    ///
    /// - Under [`TimestampType::LogAppendTime`]: stamps `log_append_ts_ms` on every entry
    ///   in the batch (overwriting any client-supplied timestamp).
    /// - Under [`TimestampType::CreateTime`]: preserves every entry's client timestamp
    ///   verbatim (including `0`) with zero header rewrites — pure single `memcpy` + SIMD CRC32.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn append_entries_batch(
        &mut self,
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
        let (total_span, client_max_ts) =
            Extent::validate_universal_batch(raw_entries, entry_count)?;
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
    /// by [`Extent::validate_batch_entry_sizes`] (avoiding duplicate header decoding).
    pub(crate) fn append_entries_batch_prevalidated(
        &mut self,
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

        let ext = &self.reader;
        let current_offset = ext.committed_offset.load(Ordering::Relaxed);
        let new_offset = current_offset
            .checked_add(total_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        let limit_offset = ext.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu { extent_id: ext.id }.build());
        }

        let rel_base_u64 = current_offset - ext.start_offset.0;
        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        let byte_pos = ext.write_cursor.load(Ordering::Relaxed);
        let batch_bytes = raw_entries.len() as u64;
        if byte_pos + batch_bytes > ext.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        // 1. Copy into arena, enforce stream TimestampType, populate SparseExtentIndex
        //    in CPU registers, and compute single SIMD CRC32 over the finalized slice.
        let (orig_idx_len, mut idx_last_bp, mut idx_tail_max) = ext.index.begin_batch();
        let mut idx_len = orig_idx_len;
        let mut rel_offset = rel_base_u64 as u32;
        let base_off = byte_pos as usize;

        let max_ts = match timestamp_type {
            TimestampType::LogAppendTime => {
                // Single-pass copy + inline timestamp stamp: writes each entry's
                // header and payload into the arena exactly once (avoiding re-dirtying
                // header cache lines after a large memcpy that exceeds L1d).
                let ts_bytes = log_append_ts_ms.to_be_bytes();
                let mut rel = 0usize;
                for _ in 0..entry_count {
                    let hdr = &raw_entries[rel..rel + ENTRY_HEADER_SIZE];
                    let payload_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                    let span = u32::from_be_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
                    let payload = &raw_entries
                        [rel + ENTRY_HEADER_SIZE..rel + ENTRY_HEADER_SIZE + payload_len];
                    self.arena_writer
                        .write_at(&ext.arena, base_off + rel, &hdr[0..4]);
                    self.arena_writer
                        .write_at(&ext.arena, base_off + rel + 4, &ts_bytes);
                    self.arena_writer
                        .write_at(&ext.arena, base_off + rel + 12, &hdr[12..16]);
                    if payload_len > 0 {
                        self.arena_writer.write_at(
                            &ext.arena,
                            base_off + rel + ENTRY_HEADER_SIZE,
                            payload,
                        );
                    }
                    ext.index.record_entry_batched(
                        &mut idx_len,
                        &mut idx_last_bp,
                        &mut idx_tail_max,
                        rel_offset,
                        (base_off + rel) as u32,
                        log_append_ts_ms,
                    );
                    rel += ENTRY_HEADER_SIZE + payload_len;
                    rel_offset += span;
                }
                debug_assert_eq!(rel, raw_entries.len());
                ext.track_timestamp_exclusive(log_append_ts_ms);
                log_append_ts_ms
            }
            TimestampType::CreateTime => {
                // Pure single contiguous memcpy (zero header rewrites!).
                self.arena_writer
                    .write_at(&ext.arena, base_off, raw_entries);
                let mut prev_max = ext.max_timestamp_ms.load(Ordering::Relaxed);
                let mut broke_monotonic = false;
                let mut rel = 0usize;
                for _ in 0..entry_count {
                    let (payload_len, ts, span) = decode_entry_header(&raw_entries[rel..]);
                    if ts < prev_max {
                        broke_monotonic = true;
                    } else if ts > prev_max {
                        prev_max = ts;
                    }
                    ext.index.record_entry_batched(
                        &mut idx_len,
                        &mut idx_last_bp,
                        &mut idx_tail_max,
                        rel_offset,
                        (base_off + rel) as u32,
                        ts,
                    );
                    rel += ENTRY_HEADER_SIZE + payload_len;
                    rel_offset += span;
                }
                if broke_monotonic {
                    ext.ts_monotonic.store(false, Ordering::Release);
                }
                ext.max_timestamp_ms.store(prev_max, Ordering::Release);
                client_max_ts
            }
        };

        self.arena_writer
            .update_hasher_from_written(&ext.arena, base_off, raw_entries.len());

        // 3. Publish cursors and sparse index (single Release per frontier).
        let new_byte_pos = byte_pos + batch_bytes;
        let new_entries = ext.entry_count.load(Ordering::Relaxed) + entry_count as u64;
        ext.write_cursor.store(new_byte_pos, Ordering::Relaxed);
        ext.entry_count.store(new_entries, Ordering::Relaxed);
        self.arena_writer.commit_bytes(&ext.arena, new_byte_pos);
        ext.index.commit_batch(orig_idx_len, idx_len, idx_last_bp);
        ext.committed_offset.store(new_offset, Ordering::Release);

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
        &mut self,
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

        let ext = &self.reader;
        if offset.0 < ext.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward: offset {} < extent start_offset {}",
                    offset.0, ext.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(ext.committed_offset.load(Ordering::Acquire));
        if offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: ext.id,
                expected_offset,
                received_offset: offset,
            }
            .build());
        }

        let expected_byte_pos = self.arena_writer.committed_bytes();
        if byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: ext.id,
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
        let limit_offset = ext.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu { extent_id: ext.id }.build());
        }

        let rel_offset_u64 = offset.0 - ext.start_offset.0;
        if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;
        if byte_pos + entry_len as u64 > ext.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
        self.arena_writer.write_entry_and_hash(
            &ext.arena,
            byte_pos as usize,
            &header,
            payload.as_ref(),
        );

        let entries = ext.entry_count.load(Ordering::Relaxed);
        ext.entry_count.store(entries + 1, Ordering::Relaxed);
        let new_committed_bytes = byte_pos + entry_len as u64;
        ext.write_cursor
            .store(new_committed_bytes, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&ext.arena, new_committed_bytes);
        ext.track_timestamp_exclusive(timestamp_ms);
        ext.index
            .record_entry(rel_offset_u64 as u32, byte_pos as u32, timestamp_ms);
        ext.committed_offset.store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset,
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Replicate a batch of contiguous single `Forward` entries
    /// `(offset, byte_pos, offset_span, timestamp_ms, payload)`.
    ///
    /// Returns `(entry_count, total_offset_span, total_payload_bytes, max_timestamp_ms)`.
    pub fn replicate_batch(
        &mut self,
        entries: &[(Offset, u64, u32, u64, &[u8])],
    ) -> Result<(usize, u32, u64, u64), StorageError> {
        let ext = &self.reader;
        let mut expected_offset = ext.committed_offset.load(Ordering::Acquire);
        let mut expected_byte_pos = self.arena_writer.committed_bytes();
        let mut count = ext.entry_count.load(Ordering::Relaxed);
        let limit_offset = ext.limit_offset.load(Ordering::Acquire);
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
            if offset.0 < ext.start_offset.0 {
                return Err(InternalSnafu {
                    message: format!(
                        "stale forward: offset {} < extent start_offset {}",
                        offset.0, ext.start_offset.0
                    ),
                }
                .build());
            }
            if offset.0 != expected_offset {
                return Err(ReplicationGapSnafu {
                    extent_id: ext.id,
                    expected_offset: Offset(expected_offset),
                    received_offset: offset,
                }
                .build());
            }
            if byte_pos != expected_byte_pos {
                return Err(ReplicationPositionMismatchSnafu {
                    extent_id: ext.id,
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
                return Err(ExtentImmutableSnafu { extent_id: ext.id }.build());
            }

            let rel_offset_u64 = offset.0 - ext.start_offset.0;
            if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
                return Err(ExtentFullSnafu { extent_id: ext.id }.build());
            }

            let payload_len = payload.len();
            let entry_len = ENTRY_HEADER_SIZE + payload_len;
            if byte_pos + entry_len as u64 > ext.capacity as u64 {
                return Err(ExtentFullSnafu { extent_id: ext.id }.build());
            }

            let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);
            self.arena_writer
                .write_entry_and_hash(&ext.arena, byte_pos as usize, &header, payload);

            count += 1;
            ext.entry_count.store(count, Ordering::Relaxed);
            let new_committed_bytes = byte_pos + entry_len as u64;
            ext.write_cursor
                .store(new_committed_bytes, Ordering::Relaxed);
            self.arena_writer
                .commit_bytes(&ext.arena, new_committed_bytes);
            ext.track_timestamp_exclusive(timestamp_ms);
            ext.index
                .record_entry(rel_offset_u64 as u32, byte_pos as u32, timestamp_ms);
            ext.committed_offset.store(new_offset, Ordering::Release);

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

        let ext = &self.reader;
        if start_offset.0 < ext.start_offset.0 {
            return Err(InternalSnafu {
                message: format!(
                    "stale forward batch: offset {} < extent start_offset {}",
                    start_offset.0, ext.start_offset.0
                ),
            }
            .build());
        }

        let expected_offset = Offset(ext.committed_offset.load(Ordering::Acquire));
        if start_offset != expected_offset {
            return Err(ReplicationGapSnafu {
                extent_id: ext.id,
                expected_offset,
                received_offset: start_offset,
            }
            .build());
        }

        let expected_byte_pos = self.arena_writer.committed_bytes();
        if start_byte_pos != expected_byte_pos {
            return Err(ReplicationPositionMismatchSnafu {
                extent_id: ext.id,
                expected_byte_pos,
                received_byte_pos: start_byte_pos,
            }
            .build());
        }

        let (total_span, max_ts) =
            Extent::validate_universal_batch(raw_arena_entries, entry_count)?;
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
        let limit_offset = ext.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu { extent_id: ext.id }.build());
        }

        let rel_base_u64 = start_offset.0 - ext.start_offset.0;
        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        let batch_bytes = raw_arena_entries.len() as u64;
        if start_byte_pos + batch_bytes > ext.capacity as u64 {
            return Err(ExtentFullSnafu { extent_id: ext.id }.build());
        }

        self.arena_writer
            .write_at(&ext.arena, start_byte_pos as usize, raw_arena_entries);
        self.arena_writer.hasher_mut().update(raw_arena_entries);

        let new_entries = ext.entry_count.load(Ordering::Relaxed) + entry_count as u64;
        ext.entry_count.store(new_entries, Ordering::Relaxed);
        let new_committed_bytes = start_byte_pos + batch_bytes;
        ext.write_cursor
            .store(new_committed_bytes, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&ext.arena, new_committed_bytes);

        let (orig_idx_len, mut idx_last_bp, mut idx_tail_max) = ext.index.begin_batch();
        let mut idx_len = orig_idx_len;
        let mut prev_max = ext.max_timestamp_ms.load(Ordering::Relaxed);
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
            ext.index.record_entry_batched(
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
            ext.ts_monotonic.store(false, Ordering::Release);
        }
        ext.max_timestamp_ms.store(prev_max, Ordering::Release);
        ext.index.commit_batch(orig_idx_len, idx_len, idx_last_bp);
        ext.committed_offset.store(new_offset, Ordering::Release);

        Ok((
            entry_count as usize,
            total_span,
            total_payload_bytes,
            max_ts,
        ))
    }
}
