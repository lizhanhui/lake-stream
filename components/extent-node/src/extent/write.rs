use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{
    ExtentFullSnafu, ExtentImmutableSnafu, InternalSnafu, InvalidFrameSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu, StorageError,
};
use common::types::{Offset, TimestampType};

use super::{
    AppendBatchExtentResult, AppendResult, ENTRY_HEADER_SIZE, Extent, LIMIT_OPEN,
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

    /// Record timestamp max/monotonicity for a newly written entry (single-writer only).
    #[inline]
    pub(super) fn track_timestamp_single_writer(&self, timestamp_ms: u64) {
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
            return Err(ExtentImmutableSnafu { extent_id: self.id }.build());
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

    pub(super) fn validate_universal_batch(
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
            return Err(ExtentImmutableSnafu { extent_id: self.id }.build());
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
            return Err(ExtentImmutableSnafu { extent_id: self.id }.build());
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
                return Err(ExtentImmutableSnafu { extent_id: self.id }.build());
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
            return Err(ExtentImmutableSnafu { extent_id: self.id }.build());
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
}
