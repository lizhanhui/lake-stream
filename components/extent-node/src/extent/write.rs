use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::{ExtentFullSnafu, ExtentImmutableSnafu, InvalidFrameSnafu, StorageError};
use common::types::{Offset, TimestampType};

use super::{
    AppendBatchExtentResult, AppendResult, ENTRY_HEADER_SIZE, Extent, ExtentWriter, LIMIT_OPEN,
    decode_entry_header, encode_entry_header,
};

/// State accumulated across a contiguous run of single-entry appends on an
/// [`ExtentWriter`] before hashing contiguously and publishing all frontiers
/// once via [`ExtentWriter::publish_deferred`].
pub(crate) struct DeferredAppendBatch {
    start_entries: u64,
    start_bytes: u64,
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
    pub(super) fn track_and_publish_timestamp(&mut self, timestamp_ms: u64) {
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
        let start_bytes = self.arena_writer.committed_bytes();
        DeferredAppendBatch {
            start_entries: self.entry_count,
            start_bytes,
            orig_idx_len: self.idx_len,
            tail_dirty: false,
            ts_max_changed: false,
            ts_mono_broke: false,
            pending_bytes: start_bytes,
            pending_offset: self.committed_offset,
            limit_offset: self.reader.limit_offset.load(Ordering::Acquire),
        }
    }

    /// Append one entry into the unwritten tail and register-cached index without
    /// hashing or publishing shared atomics yet. Caller MUST invoke
    /// [`Self::publish_deferred`] before exposing slices or releasing the writer.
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
        // Write contiguously without scalar per-header CRC32; `publish_deferred`
        // hashes `[batch.start_bytes..batch.pending_bytes)` in a single SIMD pass.
        self.arena_writer
            .write_entry(&self.reader.arena, byte_pos as usize, &header, payload);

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

    /// Hash the entire deferred run contiguously via PCLMULQDQ SIMD CRC32 and
    /// publish all frontiers in strict reader-visible order with one `Release` each.
    #[inline(always)]
    pub(crate) fn publish_deferred(&mut self, batch: DeferredAppendBatch) {
        if self.entry_count == batch.start_entries {
            return;
        }
        let written_len = (batch.pending_bytes - batch.start_bytes) as usize;
        if written_len > 0 {
            self.arena_writer.update_hasher_from_written(
                &self.reader.arena,
                batch.start_bytes as usize,
                written_len,
            );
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
                // Single-pass copy + in-place timestamp stamp directly inside the
                // arena (zero intermediate stack buffer), then one SIMD CRC32 pass.
                let ts_bytes = log_append_ts_ms.to_be_bytes();
                let mut rel = 0usize;
                for _ in 0..entry_count {
                    let hdr = &raw_entries[rel..rel + ENTRY_HEADER_SIZE];
                    let payload_len = u32::from_be_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]) as usize;
                    let span = u32::from_be_bytes([hdr[12], hdr[13], hdr[14], hdr[15]]);
                    let entry_len = ENTRY_HEADER_SIZE + payload_len;
                    self.arena_writer.write_stamped_entry(
                        &self.reader.arena,
                        base_off + rel,
                        &raw_entries[rel..rel + entry_len],
                        &ts_bytes,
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
                    rel += entry_len;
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
}
