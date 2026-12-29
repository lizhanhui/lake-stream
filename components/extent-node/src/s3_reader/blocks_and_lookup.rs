use std::ops::RangeInclusive;
use std::sync::Arc;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, Offset, StreamId, StreamRecord};
use tokio::sync::watch;

use super::{
    BLOCKING_DECODE_THRESHOLD_BYTES, CachedFooterIndex, MultiSingleFlightGuard, RangeFetcher,
    S3ExtentRef, S3ReadCache, S3ReadRange, S3TimestampLookup, S3TimestampQuery,
};
use crate::extent::ENTRY_HEADER_SIZE;
use crate::s3_codec::{CachedRecord, data_block_byte_range, s3_key};
use crate::stream::EvictedExtentMeta;

impl S3ReadCache {
    /// Check if `block_idx` is fully contained inside the fresh suffix buffer `tail`.
    pub(super) fn block_covered_by_tail(
        cached_footer: &CachedFooterIndex,
        block_idx: u32,
        tail: Option<&(u64, Bytes)>,
    ) -> Option<(usize, usize)> {
        let (tail_start, tail_bytes) = tail?;
        let (byte_start, byte_end) = data_block_byte_range(
            &cached_footer.footer,
            &cached_footer.offset_index,
            block_idx,
        )
        .ok()?;
        let tail_end = *tail_start + tail_bytes.len() as u64;
        if byte_start >= *tail_start && byte_end <= tail_end {
            Some((
                (byte_start - *tail_start) as usize,
                (byte_end - *tail_start) as usize,
            ))
        } else {
            None
        }
    }

    /// Decode and cache a single Data Block directly from the already-fetched suffix
    /// buffer (0 extra S3 IOPS). Returns `Ok(None)` if the block lies before `tail`.
    pub(super) fn hydrate_block_from_tail(
        &self,
        key: &Arc<str>,
        stream_id: StreamId,
        extent_id: ExtentId,
        cached_footer: &CachedFooterIndex,
        block_idx: u32,
        tail: Option<&(u64, Bytes)>,
    ) -> Result<Option<Arc<Vec<CachedRecord>>>, StorageError> {
        let Some((local_start, local_end)) =
            Self::block_covered_by_tail(cached_footer, block_idx, tail)
        else {
            return Ok(None);
        };
        let (_, tail_bytes) = tail.unwrap();
        let (arc, entry_bytes) = Self::decode_block_checked(
            key,
            cached_footer,
            block_idx,
            &tail_bytes[local_start..local_end],
        )?;
        let cache_key = (stream_id, extent_id, Arc::clone(key), block_idx);
        self.chunks
            .lock()
            .insert(cache_key, Arc::clone(&arc), entry_bytes);
        Ok(Some(arc))
    }

    /// Load one or more contiguous Data Blocks starting at `first_block` (up to `max_block`)
    /// with full single-flight deduplication across BOTH single-block and coalesced
    /// multi-block range GETs.
    ///
    /// Returns `loaded_blocks` where `loaded_blocks[i]` corresponds to Data Block
    /// `first_block + i`.
    pub(super) async fn load_blocks_coalesced<F: RangeFetcher>(
        &self,
        fetcher: &F,
        target: S3ExtentRef<'_>,
        cached_footer: &Arc<CachedFooterIndex>,
        block_range: RangeInclusive<u32>,
        tail: Option<&(u64, Bytes)>,
    ) -> Result<Vec<Arc<Vec<CachedRecord>>>, StorageError> {
        let S3ExtentRef {
            key,
            stream_id,
            extent_id,
        } = target;
        let first_block = *block_range.start();
        let max_block = *block_range.end();
        let first_key = (stream_id, extent_id, Arc::clone(key), first_block);

        loop {
            // Fast path: chunk cache hit.
            if let Some(recs) = self.chunks.lock().get(&first_key) {
                return Ok(vec![recs]);
            }
            // Tail hydration fallback (if `load_footer_index` skipped pre-hydration on tiny cache).
            if let Some(recs) = self.hydrate_block_from_tail(
                key,
                stream_id,
                extent_id,
                cached_footer,
                first_block,
                tail,
            )? {
                return Ok(vec![recs]);
            }

            // Atomically decide whether to join an active leader for `first_block`
            // or claim a contiguous run `[first_block..=run_end]` in `in_flight_chunks`.
            // Lock order is strictly `in_flight_chunks` -> `chunks` everywhere.
            let claimed = {
                let mut inflight = self.in_flight_chunks.lock();
                let mut chunks_guard = self.chunks.lock();

                if let Some(recs) = chunks_guard.get(&first_key) {
                    return Ok(vec![recs]);
                }
                if let Some(existing_rx) = inflight.get(&first_key) {
                    Err(existing_rx.clone())
                } else {
                    let (run_start_byte, mut run_end_byte) = data_block_byte_range(
                        &cached_footer.footer,
                        &cached_footer.offset_index,
                        first_block,
                    )
                    .map_err(|e| {
                        InternalSnafu {
                            message: format!("S3 data block range failed for {key}: {e}"),
                        }
                        .build()
                    })?;

                    let mut run_end = first_block;
                    while run_end < max_block {
                        let next_b = run_end + 1;
                        let next_key = (stream_id, extent_id, Arc::clone(key), next_b);
                        if chunks_guard.get(&next_key).is_some() || inflight.contains_key(&next_key)
                        {
                            break;
                        }
                        if Self::block_covered_by_tail(cached_footer, next_b, tail).is_some() {
                            break;
                        }
                        let Ok((ns, ne)) = data_block_byte_range(
                            &cached_footer.footer,
                            &cached_footer.offset_index,
                            next_b,
                        ) else {
                            break;
                        };
                        if ns != run_end_byte || ne - run_start_byte > self.max_coalesced_read_bytes
                        {
                            break;
                        }
                        run_end = next_b;
                        run_end_byte = ne;
                    }

                    let (tx, rx) = watch::channel(false);
                    let mut claimed_keys = Vec::with_capacity((run_end - first_block + 1) as usize);
                    for b in first_block..=run_end {
                        let k = (stream_id, extent_id, Arc::clone(key), b);
                        inflight.insert(k.clone(), rx.clone());
                        claimed_keys.push(k);
                    }
                    Ok((run_end, run_start_byte, run_end_byte, claimed_keys, tx))
                }
            };

            let (run_end, run_start_byte, run_end_byte, claimed_keys, tx) = match claimed {
                Ok(c) => c,
                Err(mut rx) => {
                    let _ = rx.wait_for(|done| *done).await;
                    continue;
                }
            };

            let _sf_guard = MultiSingleFlightGuard {
                map: &self.in_flight_chunks,
                keys: claimed_keys,
                tx,
            };

            let _permit = self.fetch_sem.acquire().await.map_err(|_| {
                InternalSnafu {
                    message: "S3 read concurrency semaphore closed",
                }
                .build()
            })?;

            let expected_len = run_end_byte - run_start_byte;
            let fetched = fetcher
                .fetch_range(key, run_start_byte, run_end_byte - 1)
                .await?;
            if fetched.len() as u64 != expected_len {
                return Err(InternalSnafu {
                    message: format!(
                        "S3 range truncated for {key}: got {} bytes, expected {}",
                        fetched.len(),
                        expected_len
                    ),
                }
                .build());
            }

            // Offload decompression & record parsing to `spawn_blocking` for multi-block
            // runs or large blocks so Tokio async workers are never stalled.
            let should_offload =
                run_end > first_block || fetched.len() >= BLOCKING_DECODE_THRESHOLD_BYTES;
            let decoded_blocks: Vec<(u32, Arc<Vec<CachedRecord>>, usize)> = if should_offload {
                let key_owned = Arc::clone(key);
                let footer_owned = Arc::clone(cached_footer);
                tokio::task::spawn_blocking(move || {
                    let mut out = Vec::with_capacity((run_end - first_block + 1) as usize);
                    for b in first_block..=run_end {
                        let (bs, be) = data_block_byte_range(
                            &footer_owned.footer,
                            &footer_owned.offset_index,
                            b,
                        )
                        .map_err(|e| {
                            InternalSnafu {
                                message: format!("S3 data block range failed for {key_owned}: {e}"),
                            }
                            .build()
                        })?;
                        let rel_s = (bs - run_start_byte) as usize;
                        let rel_e = (be - run_start_byte) as usize;
                        let (arc, entry_bytes) = Self::decode_block_checked(
                            &key_owned,
                            &footer_owned,
                            b,
                            &fetched[rel_s..rel_e],
                        )?;
                        out.push((b, arc, entry_bytes));
                    }
                    Ok::<_, StorageError>(out)
                })
                .await
                .map_err(|e| {
                    InternalSnafu {
                        message: format!("S3 block decode task failed for {key}: {e}"),
                    }
                    .build()
                })??
            } else {
                let (arc, entry_bytes) =
                    Self::decode_block_checked(key, cached_footer, first_block, &fetched)?;
                vec![(first_block, arc, entry_bytes)]
            };

            let mut result_blocks = Vec::with_capacity(decoded_blocks.len());
            {
                let mut chunks_guard = self.chunks.lock();
                for (b, arc, entry_bytes) in decoded_blocks {
                    let cache_key = (stream_id, extent_id, Arc::clone(key), b);
                    chunks_guard.insert(cache_key, Arc::clone(&arc), entry_bytes);
                    result_blocks.push(arc);
                }
            }
            return Ok(result_blocks);
        }
    }

    /// Statelessly read up to `max_entries` entries starting at logical `offset`
    /// (floor-aligned to the containing entry) from an S3 object identified by `s3_key`.
    pub async fn read_extent_by_key<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: u64,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_extent_by_key_bounded(
            fetcher,
            key,
            stream_id,
            extent_id,
            S3ReadRange {
                offset,
                max_entries,
                max_offset: 0,
                max_bytes: self.max_read_wire_bytes,
            },
        )
        .await
    }

    /// Bounded variant of [`Self::read_extent_by_key`] enforcing explicit `max_offset`
    /// (exclusive logical offset ceiling; `0` = unbounded) and `max_bytes`.
    pub async fn read_extent_by_key_bounded<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        range: S3ReadRange,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let S3ReadRange {
            offset,
            max_entries,
            max_offset,
            max_bytes,
        } = range;
        if max_entries == 0 {
            return Ok(Vec::new());
        }

        let key_arc: Arc<str> = Arc::from(key);
        let (cached_footer, maybe_tail) = self
            .load_footer_index(fetcher, &key_arc, stream_id, extent_id)
            .await?;

        let footer = &cached_footer.footer;
        let effective_end = if max_offset > 0 {
            footer.end_offset.min(max_offset)
        } else {
            footer.end_offset
        };
        if footer.offset_span == 0
            || cached_footer.offset_index.is_empty()
            || offset < footer.start_offset
            || offset >= effective_end
        {
            return Ok(Vec::new());
        }

        let start_rel = (offset - footer.start_offset) as u32;
        let end_rel_exclusive =
            ((effective_end - footer.start_offset) as u32).min(footer.offset_span);
        if start_rel >= end_rel_exclusive {
            return Ok(Vec::new());
        }

        let first_block = cached_footer
            .offset_index
            .partition_point(|e| e.rel_offset <= start_rel)
            .saturating_sub(1) as u32;
        // Bound `last_block` tightly so coalesced range GETs never over-fetch blocks
        // beyond `max_entries`: for stride-1 extents (`entry_count == offset_span`),
        // `max_entries` entries span at most `max_entries` offsets; for variable-stride
        // extents, `max_entries` entries can span at most `max_entries` blocks.
        let count_bounded_rel = if footer.entry_count == footer.offset_span {
            start_rel.saturating_add(max_entries).min(end_rel_exclusive)
        } else {
            end_rel_exclusive
        };
        let last_block_by_offset = cached_footer
            .offset_index
            .partition_point(|e| e.rel_offset < count_bounded_rel)
            .saturating_sub(1) as u32;
        let last_block =
            last_block_by_offset.min(first_block.saturating_add(max_entries.saturating_sub(1)));

        let target_entries = max_entries as usize;
        let mut results = Vec::with_capacity(target_entries.min(1024));
        let mut emitted_wire_bytes = 0usize;
        let mut block_idx = first_block;
        let max_wire_bytes = max_bytes.min(self.max_read_wire_bytes).max(1);

        let emit_block = |b_idx: u32,
                          recs: &[CachedRecord],
                          results: &mut Vec<StreamRecord>,
                          emitted_wire_bytes: &mut usize|
         -> bool {
            let start_idx = if b_idx == first_block {
                // Floor-align to the containing entry: largest entry with rel_offset <= start_rel.
                recs.partition_point(|r| r.rel_offset <= start_rel)
                    .saturating_sub(1)
            } else {
                0
            };
            for rec in &recs[start_idx..] {
                if results.len() >= target_entries {
                    return true;
                }
                let entry_end_rel = rec.rel_offset.saturating_add(rec.offset_span);
                if entry_end_rel > end_rel_exclusive {
                    return true;
                }
                let rec_wire = ENTRY_HEADER_SIZE + rec.payload.len();
                if !results.is_empty() && *emitted_wire_bytes + rec_wire > max_wire_bytes {
                    return true;
                }
                *emitted_wire_bytes += rec_wire;
                results.push(StreamRecord {
                    offset: Offset(footer.start_offset + rec.rel_offset as u64),
                    offset_span: rec.offset_span,
                    timestamp_ms: rec.timestamp_ms,
                    payload: rec.payload.clone(),
                });
            }
            results.len() >= target_entries
        };

        while block_idx <= last_block {
            if results.len() >= target_entries
                || (!results.is_empty() && emitted_wire_bytes >= max_wire_bytes)
            {
                break;
            }

            let loaded_blocks = self
                .load_blocks_coalesced(
                    fetcher,
                    S3ExtentRef {
                        key: &key_arc,
                        stream_id,
                        extent_id,
                    },
                    &cached_footer,
                    block_idx..=last_block,
                    maybe_tail.as_ref(),
                )
                .await?;

            let mut capped = false;
            for (offset_i, block_records) in loaded_blocks.iter().enumerate() {
                if emit_block(
                    block_idx + offset_i as u32,
                    block_records,
                    &mut results,
                    &mut emitted_wire_bytes,
                ) {
                    capped = true;
                    break;
                }
            }
            if capped {
                break;
            }
            block_idx += loaded_blocks.len() as u32;
        }

        Ok(results)
    }

    /// Cold-storage timestamp lookup on an evicted S3 extent via `EvictedExtentMeta`.
    pub async fn lookup_timestamp_extent<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        query: S3TimestampQuery,
    ) -> Result<S3TimestampLookup, StorageError> {
        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        let eff_max = if query.max_offset > 0 {
            query.max_offset.min(meta.end_offset)
        } else {
            meta.end_offset
        };
        self.lookup_timestamp_by_key(
            fetcher,
            &key,
            stream_id,
            meta.extent_id,
            S3TimestampQuery {
                max_offset: eff_max,
                ..query
            },
        )
        .await
    }

    /// Statelessly resolve the smallest offset in `[max(start_offset, min_offset), min(end_offset, max_offset))`
    /// with `record.timestamp_ms >= target_ts` in a flushed S3 extent.
    ///
    /// Performs 0 Data Block fetches when `target_ts <= footer.first_timestamp_ms`
    /// (with `min_offset <= start_offset`), `target_ts > footer.max_timestamp_ms`, or
    /// the target Data Block was already delivered in the 64 KiB suffix prefetch; at most
    /// 1 Data Block fetch when `min_offset` is block-aligned or timestamps are monotonic;
    /// and at most 2 Data Block fetches even when `min_offset` lands mid-block under
    /// out-of-order `CreateTime` (warming `S3ReadCache` for the follow-up `Read`).
    pub async fn lookup_timestamp_by_key<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        query: S3TimestampQuery,
    ) -> Result<S3TimestampLookup, StorageError> {
        let S3TimestampQuery {
            min_offset,
            max_offset,
            target_ts,
        } = query;
        let key_arc: Arc<str> = Arc::from(key);
        let (cached_footer, maybe_tail) = self
            .load_footer_index(fetcher, &key_arc, stream_id, extent_id)
            .await?;
        let footer = &cached_footer.footer;

        let effective_end = if max_offset > 0 {
            footer.end_offset.min(max_offset)
        } else {
            footer.end_offset
        };
        let not_found = S3TimestampLookup::NotFound {
            end_offset: Offset(effective_end),
        };
        let lo_offset = footer.start_offset.max(min_offset);
        if footer.offset_span == 0
            || cached_footer.offset_index.is_empty()
            || lo_offset >= effective_end
        {
            return Ok(not_found);
        }

        // O(1) upper-bound rejection without touching any Data Block.
        if target_ts > footer.max_timestamp_ms {
            return Ok(not_found);
        }

        // O(1) zero-Data-Block shortcut: entry 0 at `start_offset` is guaranteed to be
        // the exact first-match answer whenever `target_ts <= footer.first_timestamp_ms`
        // (valid for BOTH LogAppendTime and out-of-order CreateTime!).
        if lo_offset == footer.start_offset && target_ts <= footer.first_timestamp_ms {
            return Ok(S3TimestampLookup::Found {
                offset: Offset(footer.start_offset),
                timestamp_ms: footer.first_timestamp_ms,
            });
        }

        let lo_rel = (lo_offset - footer.start_offset) as u32;
        let hi_rel = ((effective_end - footer.start_offset) as u32).min(footer.offset_span);
        if lo_rel >= hi_rel {
            return Ok(not_found);
        }

        let first_block = cached_footer
            .offset_index
            .partition_point(|e| e.rel_offset <= lo_rel)
            .saturating_sub(1);
        let last_block = cached_footer
            .offset_index
            .partition_point(|e| e.rel_offset < hi_rel)
            .saturating_sub(1);
        if last_block >= cached_footer.time_index.len() {
            return Ok(not_found);
        }

        // Scan per-block max TimeIndexBlock over `[first_block..=last_block]`.
        // Skipping blocks whose `block_max < target_ts` without fetching S3 data
        // guarantees at most 1 Data Block GET when `lo_rel` is block-aligned (or
        // monotonic), and at most 2 Data Block GETs even when `lo_rel` lands mid-block
        // under out-of-order CreateTime and skips all matching entries in `first_block`.
        let mut block_idx = first_block;
        while block_idx <= last_block {
            let Some(rel_block) = cached_footer.time_index[block_idx..=last_block]
                .iter()
                .position(|&block_max| block_max >= target_ts)
            else {
                break;
            };
            let candidate_block = block_idx + rel_block;
            let loaded = self
                .load_blocks_coalesced(
                    fetcher,
                    S3ExtentRef {
                        key: &key_arc,
                        stream_id,
                        extent_id,
                    },
                    &cached_footer,
                    (candidate_block as u32)..=(candidate_block as u32),
                    maybe_tail.as_ref(),
                )
                .await?;
            let block_records = &loaded[0];
            // Linear scan over this single ~128 KiB Data Block handles both monotonic
            // LogAppendTime and out-of-order CreateTime with 100% precision.
            // Clamp to `lo_offset` so a mid-batch `min_offset` never returns an offset
            // below the requested lower bound (floor-aligned cold reads resolve the batch).
            if let Some(rec) = block_records.iter().find(|r| {
                let entry_end = r.rel_offset.saturating_add(r.offset_span);
                entry_end > lo_rel && entry_end <= hi_rel && r.timestamp_ms >= target_ts
            }) {
                let matched_offset = (footer.start_offset + rec.rel_offset as u64).max(lo_offset);
                return Ok(S3TimestampLookup::Found {
                    offset: Offset(matched_offset),
                    timestamp_ms: rec.timestamp_ms,
                });
            }
            block_idx = candidate_block + 1;
        }

        Ok(not_found)
    }
}
