use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{
    ExtentFullSnafu, ExtentImmutableSnafu, InternalSnafu, InvalidFrameSnafu, ReplicationGapSnafu,
    ReplicationPositionMismatchSnafu, StorageError,
};
use common::types::{Offset, TimestampType};
use smallvec::SmallVec;

use super::{
    AppendBatchExtentResult, AppendResult, ENTRY_HEADER_SIZE, Extent, ExtentWriter,
    INDEX_INTERVAL_BYTES, LIMIT_OPEN, decode_entry_header, encode_entry_header,
};

/// State accumulated across a contiguous run of single-entry appends on an
/// [`ExtentWriter`] before publishing all frontiers once via
/// [`ExtentWriter::publish_deferred`].
pub(crate) struct DeferredAppendBatch {
    start_entries: u64,
    orig_idx_len: usize,
    tail_dirty: bool,
    ts_max_changed: bool,
    ts_mono_broke: bool,
    pending_bytes: u64,
    pending_offset: u64,
    limit_offset: u64,
}

impl Extent {
    /// Current wall-clock time in Unix epoch milliseconds (used by test convenience wrappers).
    pub(super) fn wall_clock_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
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
    /// Update writer-cached timestamp bounds and publish shared atomics only when changed.
    #[inline(always)]
    fn track_and_publish_timestamp(&mut self, timestamp_ms: u64) {
        if timestamp_ms < self.max_timestamp_ms {
            if self.ts_monotonic {
                self.ts_monotonic = false;
                self.reader.ts_monotonic.store(false, Ordering::Release);
            }
        } else if timestamp_ms > self.max_timestamp_ms {
            self.max_timestamp_ms = timestamp_ms;
            self.reader
                .max_timestamp_ms
                .store(timestamp_ms, Ordering::Release);
        }
    }

    /// Convenience wrapper for tests: append a single-offset record using wall-clock time.
    pub fn append(&mut self, payload: Bytes) -> Result<AppendResult, StorageError> {
        self.append_entry(payload.as_ref(), 1, Extent::wall_clock_ms())
    }

    /// Append one entry spanning `offset_span` (`>= 1`) logical offsets.
    ///
    /// Zero-`Mutex` hot path: exclusive write access is enforced at compile time by
    /// `&mut self` on the unique `!Sync` `ExtentWriter`, while concurrent readers
    /// proceed lock-free over `[0..committed_bytes)`.
    #[inline]
    pub fn append_entry(
        &mut self,
        payload: &[u8],
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }

        let current_offset = self.committed_offset;
        let new_offset = current_offset
            .checked_add(offset_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        // Check seal limit (may be updated concurrently by explicit SM `Extent::seal_at`).
        let limit_offset = self.reader.limit_offset.load(Ordering::Acquire);
        if limit_offset != LIMIT_OPEN && new_offset > limit_offset {
            return Err(ExtentImmutableSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        // Guard per-extent u32 relative offset invariant (triggers ~10us autonomous rollover).
        let rel_offset_u64 = current_offset - self.reader.start_offset.0;
        let new_rel_offset_u64 = rel_offset_u64 + offset_span as u64;
        if new_rel_offset_u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }
        let rel_offset = rel_offset_u64 as u32;

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;

        // 1. Check arena byte capacity using cached frontier (0 atomic loads).
        let byte_pos = self.arena_writer.committed_bytes();
        let new_committed_bytes = byte_pos + entry_len as u64;
        if new_committed_bytes > self.reader.capacity as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let header = encode_entry_header(payload_len as u32, timestamp_ms, offset_span);

        // 2 & 3. Write entry into the unwritten arena tail and update incremental CRC32.
        self.arena_writer.write_entry_and_hash(
            &self.reader.arena,
            byte_pos as usize,
            &header,
            payload,
        );

        // 4. Publish committed state in strict order:
        //    bytes -> timestamp bounds -> sparse index -> committed_offset.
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
            rel_offset,
            byte_pos as u32,
            timestamp_ms,
        );
        self.reader
            .index
            .commit_batch(orig_idx_len, self.idx_len, self.idx_tail_max, tail_dirty);

        self.committed_offset = new_offset;
        self.reader
            .committed_offset
            .store(new_offset, Ordering::Release);

        Ok(AppendResult {
            offset: Offset(current_offset),
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Begin a deferred-publish sequence of single-entry appends on this writer.
    #[inline(always)]
    pub(crate) fn begin_deferred_batch(&self) -> DeferredAppendBatch {
        DeferredAppendBatch {
            start_entries: self.entry_count,
            orig_idx_len: self.idx_len,
            tail_dirty: false,
            ts_max_changed: false,
            ts_mono_broke: false,
            pending_bytes: self.arena_writer.committed_bytes(),
            pending_offset: self.committed_offset,
            limit_offset: self.reader.limit_offset.load(Ordering::Acquire),
        }
    }

    /// Append one entry into the unwritten tail and register-cached index without
    /// publishing shared atomics yet. Caller MUST invoke [`Self::publish_deferred`]
    /// before exposing slices or releasing the writer lock.
    #[inline(always)]
    pub(crate) fn append_entry_deferred(
        &mut self,
        batch: &mut DeferredAppendBatch,
        payload: &[u8],
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }

        let current_offset = batch.pending_offset;
        let new_offset = current_offset
            .checked_add(offset_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
                }
                .build()
            })?;

        if batch.limit_offset != LIMIT_OPEN && new_offset > batch.limit_offset {
            return Err(ExtentImmutableSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let rel_offset_u64 = current_offset - self.reader.start_offset.0;
        if rel_offset_u64 + offset_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }
        let rel_offset = rel_offset_u64 as u32;

        let payload_len = payload.len();
        let entry_len = ENTRY_HEADER_SIZE + payload_len;
        let byte_pos = batch.pending_bytes;
        let new_bytes = byte_pos + entry_len as u64;
        if new_bytes > self.reader.capacity as u64 {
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
        if timestamp_ms < self.max_timestamp_ms {
            if self.ts_monotonic {
                self.ts_monotonic = false;
                batch.ts_mono_broke = true;
            }
        } else if timestamp_ms > self.max_timestamp_ms {
            self.max_timestamp_ms = timestamp_ms;
            batch.ts_max_changed = true;
        }

        self.reader.index.record_entry_batched(
            &mut self.idx_len,
            &mut self.idx_last_bp,
            &mut self.idx_tail_max,
            &mut batch.tail_dirty,
            rel_offset,
            byte_pos as u32,
            timestamp_ms,
        );

        batch.pending_bytes = new_bytes;
        batch.pending_offset = new_offset;

        Ok(AppendResult {
            offset: Offset(current_offset),
            offset_span,
            byte_pos,
            timestamp_ms,
        })
    }

    /// Publish all entries appended via [`Self::append_entry_deferred`] in strict
    /// reader-visible order with a single `Release` per frontier.
    #[inline(always)]
    pub(crate) fn publish_deferred(&mut self, batch: DeferredAppendBatch) {
        if self.entry_count == batch.start_entries {
            return;
        }
        self.reader
            .entry_count
            .store(self.entry_count, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&self.reader.arena, batch.pending_bytes);
        if batch.ts_mono_broke {
            self.reader.ts_monotonic.store(false, Ordering::Release);
        }
        if batch.ts_max_changed {
            self.reader
                .max_timestamp_ms
                .store(self.max_timestamp_ms, Ordering::Release);
        }
        self.reader.index.commit_batch(
            batch.orig_idx_len,
            self.idx_len,
            self.idx_tail_max,
            batch.tail_dirty,
        );
        self.committed_offset = batch.pending_offset;
        self.reader
            .committed_offset
            .store(batch.pending_offset, Ordering::Release);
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

        let current_offset = self.committed_offset;
        let new_offset = current_offset
            .checked_add(total_span as u64)
            .ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "logical offset overflow",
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

        let rel_base_u64 = current_offset - self.reader.start_offset.0;
        if rel_base_u64 + total_span as u64 > u32::MAX as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        let byte_pos = self.arena_writer.committed_bytes();
        let batch_bytes = raw_entries.len() as u64;
        let new_byte_pos = byte_pos + batch_bytes;
        if new_byte_pos > self.reader.capacity as u64 {
            return Err(ExtentFullSnafu {
                extent_id: self.reader.id,
            }
            .build());
        }

        // 1. Copy into arena, enforce stream TimestampType, populate SparseExtentIndex
        //    in CPU registers, and compute single SIMD CRC32 over the finalized slice.
        let orig_idx_len = self.idx_len;
        let mut idx_len = orig_idx_len;
        let mut idx_last_bp = self.idx_last_bp;
        let mut idx_tail_max = self.idx_tail_max;
        let mut tail_dirty = false;
        let mut rel_offset = rel_base_u64 as u32;
        let base_off = byte_pos as usize;

        let mut ts_mono_broke = false;
        let mut ts_max_changed = false;
        let max_ts = match timestamp_type {
            TimestampType::LogAppendTime => {
                // Single-pass copy + inline timestamp stamp: writes each entry's
                // stamped 16-byte header + payload with a single bounds check per entry,
                // then computes one contiguous SIMD CRC32 over the stamped slice.
                let ts_bytes = log_append_ts_ms.to_be_bytes();
                let mut rel = 0usize;
                for _ in 0..entry_count {
                    let hdr = &raw_entries[rel..rel + ENTRY_HEADER_SIZE];
                    let payload_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                    let span = u32::from_be_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
                    let payload = &raw_entries
                        [rel + ENTRY_HEADER_SIZE..rel + ENTRY_HEADER_SIZE + payload_len];
                    let mut stamped_hdr = [0u8; ENTRY_HEADER_SIZE];
                    stamped_hdr[0..4].copy_from_slice(&hdr[0..4]);
                    stamped_hdr[4..12].copy_from_slice(&ts_bytes);
                    stamped_hdr[12..16].copy_from_slice(&hdr[12..16]);
                    self.arena_writer.write_entry(
                        &self.reader.arena,
                        base_off + rel,
                        &stamped_hdr,
                        payload,
                    );
                    self.reader.index.record_entry_batched(
                        &mut idx_len,
                        &mut idx_last_bp,
                        &mut idx_tail_max,
                        &mut tail_dirty,
                        rel_offset,
                        (base_off + rel) as u32,
                        log_append_ts_ms,
                    );
                    rel += ENTRY_HEADER_SIZE + payload_len;
                    rel_offset += span;
                }
                debug_assert_eq!(rel, raw_entries.len());
                self.arena_writer.update_hasher_from_written(
                    &self.reader.arena,
                    base_off,
                    raw_entries.len(),
                );
                if log_append_ts_ms < self.max_timestamp_ms {
                    if self.ts_monotonic {
                        self.ts_monotonic = false;
                        ts_mono_broke = true;
                    }
                } else if log_append_ts_ms > self.max_timestamp_ms {
                    self.max_timestamp_ms = log_append_ts_ms;
                    ts_max_changed = true;
                }
                log_append_ts_ms
            }
            TimestampType::CreateTime => {
                // Pure single contiguous memcpy + direct SIMD CRC32 over L1-hot source
                // buffer (zero header rewrites and zero arena read-back).
                self.arena_writer
                    .write_at(&self.reader.arena, base_off, raw_entries);
                self.arena_writer.hasher_mut().update(raw_entries);
                let mut prev_max = self.max_timestamp_ms;
                let mut broke_monotonic = false;
                let mut rel = 0usize;
                for _ in 0..entry_count {
                    let (payload_len, ts, span) = decode_entry_header(&raw_entries[rel..]);
                    if ts < prev_max {
                        broke_monotonic = true;
                    } else if ts > prev_max {
                        prev_max = ts;
                        ts_max_changed = true;
                    }
                    self.reader.index.record_entry_batched(
                        &mut idx_len,
                        &mut idx_last_bp,
                        &mut idx_tail_max,
                        &mut tail_dirty,
                        rel_offset,
                        (base_off + rel) as u32,
                        ts,
                    );
                    rel += ENTRY_HEADER_SIZE + payload_len;
                    rel_offset += span;
                }
                if broke_monotonic && self.ts_monotonic {
                    self.ts_monotonic = false;
                    ts_mono_broke = true;
                }
                if ts_max_changed {
                    self.max_timestamp_ms = prev_max;
                }
                client_max_ts
            }
        };

        // 3. Publish frontiers in strict reader-visible order:
        //    bytes -> timestamp bounds -> sparse index -> committed_offset.
        self.idx_len = idx_len;
        self.idx_last_bp = idx_last_bp;
        self.idx_tail_max = idx_tail_max;
        self.entry_count += entry_count as u64;
        self.reader
            .entry_count
            .store(self.entry_count, Ordering::Relaxed);
        self.arena_writer
            .commit_bytes(&self.reader.arena, new_byte_pos);
        if ts_mono_broke {
            self.reader.ts_monotonic.store(false, Ordering::Release);
        }
        if ts_max_changed {
            self.reader
                .max_timestamp_ms
                .store(self.max_timestamp_ms, Ordering::Release);
        }
        self.reader
            .index
            .commit_batch(orig_idx_len, idx_len, idx_tail_max, tail_dirty);
        self.committed_offset = new_offset;
        self.reader
            .committed_offset
            .store(new_offset, Ordering::Release);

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
            rel_offset_u64 as u32,
            byte_pos as u32,
            timestamp_ms,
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
    /// (all-or-nothing) with a single frontier publish.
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
        let mut expected_byte_pos = self.arena_writer.committed_bytes();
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

        // Pass 2: write + hash + update register-cached index & timestamps, then publish once.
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
            self.arena_writer.write_entry_and_hash(
                &self.reader.arena,
                byte_pos as usize,
                &header,
                payload,
            );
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
                (offset.0 - start_offset) as u32,
                byte_pos as u32,
                timestamp_ms,
            );
            total_span = total_span.saturating_add(offset_span);
            total_payload_bytes += payload_len as u64;
            max_ts = max_ts.max(timestamp_ms);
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
