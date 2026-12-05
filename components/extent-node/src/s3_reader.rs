//! S3 cold reader with SST suffix prefetch, byte-bounded LRU caches, single-flight
//! miss deduplication across footers and single/multi-block reads, tail block hydration,
//! and coalesced multi-block range reads.
//!
//! Caches:
//! - Parsed v4 SST footers + dual sparse indices (`OffsetIndexBlock` + `TimeIndexBlock`)
//!   per `(StreamId, ExtentId, s3_key)`, bounded by both entry count and byte budget.
//! - Decompressed Data Block record slices (`Arc<Vec<CachedRecord>>`) per
//!   `(StreamId, ExtentId, s3_key, block_idx)`, bounded by both entry count and
//!   total cached payload bytes (`max_cached_bytes`).
//!
//! Concurrent misses on the same footer, single Data Block, or coalesced multi-block
//! run coalesce via single-flight `watch` notifications, and concurrent S3 fetches /
//! decompressions are bounded by a global semaphore.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, Offset, StreamId, StreamRecord};
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, watch};

use crate::extent::ENTRY_HEADER_SIZE;
use crate::s3::S3Client;
use crate::s3_codec::{
    CachedRecord, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, OFFSET_INDEX_ENTRY_SIZE, OffsetIndexEntry,
    S3_EXTENT_FOOTER_SIZE, S3ExtentFooter, TIME_INDEX_ENTRY_SIZE, data_block_byte_range,
    data_block_offset_span, decode_data_block_records_exact, decode_offset_index,
    decode_time_index, s3_key,
};
use crate::stream::EvictedExtentMeta;

/// Default suffix range fetch size (`Range: bytes=-65536`) for loading the v4 SST
/// footer + both sparse indices in a single S3 GET.
///
/// For a 256 MiB extent with 128 KiB Data Blocks (`<= 2,048` blocks), the worst-case
/// uncompressed `OffsetIndex (24 KiB) + TimeIndex (16 KiB) + Footer (128 B) = 40.1 KiB`,
/// guaranteeing a 1-IOPS footer/index fetch. On small extents (`<= 64 KiB`), this single
/// suffix GET also retrieves all Data Blocks so cold reads/lookups finish in 1 S3 GET total.
const TAIL_FOOTER_PREFETCH_BYTES: usize = 64 * 1024;

/// Default maximum number of cached extent footers/sparse indices.
const DEFAULT_MAX_CACHED_FOOTERS: usize = 4096;

/// Default byte ceiling for cached extent footers and sparse indices (32 MiB).
const DEFAULT_MAX_CACHED_FOOTER_BYTES: usize = 32 * 1024 * 1024;

/// Default maximum number of cached decompressed Data Blocks.
const DEFAULT_MAX_CACHED_CHUNKS: usize = 4096;

/// Default byte ceiling for cached decompressed Data Blocks (256 MiB, ISSUE-006).
const DEFAULT_MAX_CACHED_CHUNK_BYTES: usize = 256 * 1024 * 1024;

/// Maximum concurrent in-flight S3 range fetches / decompressions per ExtentNode.
const DEFAULT_MAX_CONCURRENT_S3_FETCHES: usize = 16;

/// Maximum compressed byte span fetched in a single coalesced multi-block S3 GET (4 MiB).
const MAX_COALESCED_S3_READ_BYTES: u64 = 4 * 1024 * 1024;

/// Maximum serialized wire bytes accumulated by `read_extent_by_key` (32 MiB,
/// matching `MAX_READ_RESP_PAYLOAD_BYTES` in `store::read` so cold reads never
/// fetch extra S3 Data Blocks that would be truncated before transmission).
const MAX_READ_WIRE_BYTES: usize = 32 * 1024 * 1024;

/// Offload single-block decompression to `tokio::task::spawn_blocking` above this
/// stored byte size so large blocks and multi-block runs never stall async workers.
const BLOCKING_DECODE_THRESHOLD_BYTES: usize = 64 * 1024;

/// Abstract byte-range and suffix fetcher so cold reads can be unit-tested without live S3.
pub trait RangeFetcher: Send + Sync {
    fn fetch_range(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> impl Future<Output = Result<Vec<u8>, StorageError>> + Send;

    fn fetch_suffix(
        &self,
        key: &str,
        suffix_bytes: usize,
    ) -> impl Future<Output = Result<Vec<u8>, StorageError>> + Send;
}

impl RangeFetcher for S3Client {
    async fn fetch_range(
        &self,
        key: &str,
        start: u64,
        end_inclusive: u64,
    ) -> Result<Vec<u8>, StorageError> {
        self.get_object_range(key, start, end_inclusive)
            .await
            .map_err(|e| {
                InternalSnafu {
                    message: format!("S3 range read failed for {key}: {e}"),
                }
                .build()
            })
    }

    async fn fetch_suffix(&self, key: &str, suffix_bytes: usize) -> Result<Vec<u8>, StorageError> {
        self.get_object_suffix(key, suffix_bytes)
            .await
            .map_err(|e| {
                InternalSnafu {
                    message: format!("S3 suffix read failed for {key}: {e}"),
                }
                .build()
            })
    }
}

/// Cached v4 SST footer + decoded Kafka sparse offset index and max-timestamp index.
#[derive(Clone)]
struct CachedFooterIndex {
    footer: S3ExtentFooter,
    offset_index: Vec<OffsetIndexEntry>,
    time_index: Vec<u64>,
}

impl CachedFooterIndex {
    fn approx_bytes(&self) -> usize {
        S3_EXTENT_FOOTER_SIZE
            + self.offset_index.len() * OFFSET_INDEX_ENTRY_SIZE
            + self.time_index.len() * TIME_INDEX_ENTRY_SIZE
    }
}

type FooterCacheKey = (StreamId, ExtentId, Arc<str>);
type ChunkCacheKey = (StreamId, ExtentId, Arc<str>, u32);

/// Aggregated resource snapshot for [`S3ReadCache`].
#[derive(Debug, Clone, Copy, Default)]
pub struct S3ReadCacheStats {
    pub cached_footers: usize,
    pub cached_footer_bytes: u64,
    pub cached_chunks: usize,
    pub cached_bytes: u64,
}

struct ByteBoundedLru<K: Hash + Eq, V> {
    lru: LruCache<K, (V, usize)>,
    cached_bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl<K: Hash + Eq, V: Clone> ByteBoundedLru<K, V> {
    fn new(max_entries: usize, max_bytes: usize) -> Self {
        let max_entries = max_entries.max(1);
        let cap = NonZeroUsize::new(max_entries).expect("non-zero cache capacity");
        Self {
            lru: LruCache::new(cap),
            cached_bytes: 0,
            max_entries,
            max_bytes,
        }
    }

    fn get(&mut self, key: &K) -> Option<V> {
        self.lru.get(key).map(|(val, _)| val.clone())
    }

    fn insert(&mut self, key: K, val: V, entry_bytes: usize) {
        // Never exceed the byte budget even if a single giant entry is larger than `max_bytes`.
        if self.max_bytes == 0 || entry_bytes > self.max_bytes {
            return;
        }
        if let Some((_, old_bytes)) = self.lru.pop(&key) {
            self.cached_bytes = self.cached_bytes.saturating_sub(old_bytes);
        }
        while self.cached_bytes.saturating_add(entry_bytes) > self.max_bytes {
            let Some((_, (_, evicted_bytes))) = self.lru.pop_lru() else {
                break;
            };
            self.cached_bytes = self.cached_bytes.saturating_sub(evicted_bytes);
        }
        if let Some((_, (_, evicted_bytes))) = self.lru.push(key, (val, entry_bytes)) {
            self.cached_bytes = self.cached_bytes.saturating_sub(evicted_bytes);
        }
        self.cached_bytes = self.cached_bytes.saturating_add(entry_bytes);
    }
}

/// RAII single-flight guard removing one or more keys and waking all followers on drop.
struct MultiSingleFlightGuard<'a, K: Hash + Eq> {
    map: &'a Mutex<HashMap<K, watch::Receiver<bool>>>,
    keys: Vec<K>,
    tx: watch::Sender<bool>,
}

impl<K: Hash + Eq> Drop for MultiSingleFlightGuard<'_, K> {
    fn drop(&mut self) {
        {
            let mut guard = self.map.lock();
            for k in &self.keys {
                guard.remove(k);
            }
        }
        let _ = self.tx.send(true);
    }
}

/// Result of a cold S3 extent timestamp lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3TimestampLookup {
    /// Found the earliest visible record in the extent with `timestamp_ms >= target_ts`.
    Found { offset: Offset, timestamp_ms: u64 },
    /// No visible record satisfied `target_ts`; carries the resolved exclusive upper
    /// bound (`min(footer.end_offset, max_offset)` when `max_offset > 0`, else
    /// `footer.end_offset`).
    NotFound { end_offset: Offset },
}

/// Concurrent O(1) byte-bounded LRU read cache for S3 cold reads with single-flight dedup.
pub struct S3ReadCache {
    footers: Mutex<ByteBoundedLru<FooterCacheKey, Arc<CachedFooterIndex>>>,
    chunks: Mutex<ByteBoundedLru<ChunkCacheKey, Arc<Vec<CachedRecord>>>>,
    in_flight_footers: Mutex<HashMap<FooterCacheKey, watch::Receiver<bool>>>,
    in_flight_chunks: Mutex<HashMap<ChunkCacheKey, watch::Receiver<bool>>>,
    fetch_sem: Arc<Semaphore>,
    tail_prefetch_bytes: usize,
    max_coalesced_read_bytes: u64,
    max_read_wire_bytes: usize,
}

impl S3ReadCache {
    /// Snapshot cached footer/chunk counts and exact cached byte usage.
    pub fn stats(&self) -> S3ReadCacheStats {
        let footers = self.footers.lock();
        let chunks = self.chunks.lock();
        S3ReadCacheStats {
            cached_footers: footers.lru.len(),
            cached_footer_bytes: footers.cached_bytes as u64,
            cached_chunks: chunks.lru.len(),
            cached_bytes: chunks.cached_bytes as u64,
        }
    }
}

impl Default for S3ReadCache {
    fn default() -> Self {
        Self::with_limits(
            DEFAULT_MAX_CACHED_FOOTERS,
            DEFAULT_MAX_CACHED_CHUNKS,
            DEFAULT_MAX_CACHED_CHUNK_BYTES,
            DEFAULT_MAX_CONCURRENT_S3_FETCHES,
        )
    }
}

impl S3ReadCache {
    pub fn new(max_footers: usize, max_chunks: usize) -> Self {
        Self::with_limits(
            max_footers,
            max_chunks,
            DEFAULT_MAX_CACHED_CHUNK_BYTES,
            DEFAULT_MAX_CONCURRENT_S3_FETCHES,
        )
    }

    pub fn with_limits(
        max_footers: usize,
        max_chunks: usize,
        max_cached_bytes: usize,
        max_concurrent_fetches: usize,
    ) -> Self {
        Self {
            footers: Mutex::new(ByteBoundedLru::new(
                max_footers,
                DEFAULT_MAX_CACHED_FOOTER_BYTES,
            )),
            chunks: Mutex::new(ByteBoundedLru::new(max_chunks, max_cached_bytes)),
            in_flight_footers: Mutex::new(HashMap::new()),
            in_flight_chunks: Mutex::new(HashMap::new()),
            fetch_sem: Arc::new(Semaphore::new(max_concurrent_fetches.max(1))),
            tail_prefetch_bytes: TAIL_FOOTER_PREFETCH_BYTES,
            max_coalesced_read_bytes: MAX_COALESCED_S3_READ_BYTES,
            max_read_wire_bytes: MAX_READ_WIRE_BYTES,
        }
    }

    /// Override the footer/sparse-index cache byte budget (defaults to 32 MiB).
    pub fn with_footer_byte_limit(self, max_footer_bytes: usize) -> Self {
        let max_entries = self.footers.lock().max_entries;
        *self.footers.lock() = ByteBoundedLru::new(max_entries, max_footer_bytes);
        self
    }

    #[cfg(test)]
    fn with_tail_prefetch_bytes(mut self, tail_prefetch_bytes: usize) -> Self {
        self.tail_prefetch_bytes = tail_prefetch_bytes.max(S3_EXTENT_FOOTER_SIZE);
        self
    }

    #[cfg(test)]
    fn with_max_coalesced_read_bytes(mut self, max_coalesced_read_bytes: u64) -> Self {
        self.max_coalesced_read_bytes = max_coalesced_read_bytes.max(1);
        self
    }

    #[cfg(test)]
    fn with_max_read_wire_bytes(mut self, max_read_wire_bytes: usize) -> Self {
        self.max_read_wire_bytes = max_read_wire_bytes.max(1);
        self
    }

    /// Read up to `max_entries` entries starting at logical `offset` (floor-aligned)
    /// from an evicted S3 extent using suffix/range requests and the local LRU cache.
    pub async fn read_extent<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        offset: u64,
        max_entries: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_extent_bounded(
            fetcher,
            namespace,
            stream_id,
            meta,
            offset,
            max_entries,
            meta.end_offset,
            self.max_read_wire_bytes,
        )
        .await
    }

    /// Bounded variant of [`Self::read_extent`] respecting explicit `max_offset` and `max_bytes`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_extent_bounded<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        offset: u64,
        max_entries: u32,
        max_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let eff_max = if max_offset > 0 {
            max_offset.min(meta.end_offset)
        } else {
            meta.end_offset
        };
        if max_entries == 0 || offset < meta.start_offset || offset >= eff_max {
            return Ok(Vec::new());
        }

        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        self.read_extent_by_key_bounded(
            fetcher,
            &key,
            stream_id,
            meta.extent_id,
            offset,
            max_entries,
            eff_max,
            max_bytes,
        )
        .await
    }

    /// Decode a single stored Data Block and verify its offset span against `OffsetIndexBlock`.
    fn decode_block_checked(
        key: &str,
        cached_footer: &CachedFooterIndex,
        block_idx: u32,
        stored: &[u8],
    ) -> Result<(Arc<Vec<CachedRecord>>, usize), StorageError> {
        let (block_start_rel, expected_span) = data_block_offset_span(
            &cached_footer.footer,
            &cached_footer.offset_index,
            block_idx,
        )
        .map_err(|e| {
            InternalSnafu {
                message: format!("S3 data block {block_idx} index error for {key}: {e}"),
            }
            .build()
        })?;
        let decoded = decode_data_block_records_exact(
            stored,
            DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
            block_start_rel,
            expected_span,
        )
        .map_err(|e| {
            InternalSnafu {
                message: format!("S3 data block {block_idx} decode failed for {key}: {e}"),
            }
            .build()
        })?;
        let entry_bytes: usize = decoded
            .iter()
            .map(|r| ENTRY_HEADER_SIZE + r.payload.len())
            .sum();
        Ok((Arc::new(decoded), entry_bytes))
    }

    /// Load and cache the v4 SST footer + dual sparse indices via a single-flight
    /// suffix range read (`Range: bytes=-{tail_prefetch_bytes}`).
    ///
    /// Before releasing the single-flight guard and waking followers, any Data Blocks
    /// completely contained in the fetched suffix buffer are decoded and populated into
    /// `self.chunks` so concurrent cold readers on small extents (`<= 64 KiB`) all hit
    /// the chunk cache with **0 extra S3 range GETs**.
    async fn load_footer_index<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &Arc<str>,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<(Arc<CachedFooterIndex>, Option<(u64, Bytes)>), StorageError> {
        let footer_key = (stream_id, extent_id, Arc::clone(key));

        loop {
            if let Some(idx) = self.footers.lock().get(&footer_key) {
                return Ok((idx, None));
            }

            // Lock order: `in_flight_footers` before `footers`.
            let leader_tx = {
                let mut inflight = self.in_flight_footers.lock();
                if let Some(idx) = self.footers.lock().get(&footer_key) {
                    return Ok((idx, None));
                }
                if let Some(existing_rx) = inflight.get(&footer_key) {
                    Err(existing_rx.clone())
                } else {
                    let (tx, rx) = watch::channel(false);
                    inflight.insert(footer_key.clone(), rx);
                    Ok(tx)
                }
            };

            let tx = match leader_tx {
                Ok(tx) => tx,
                Err(mut rx) => {
                    let _ = rx.wait_for(|done| *done).await;
                    continue;
                }
            };

            let _sf_guard = MultiSingleFlightGuard {
                map: &self.in_flight_footers,
                keys: vec![footer_key.clone()],
                tx,
            };

            let _permit = self.fetch_sem.acquire().await.map_err(|_| {
                InternalSnafu {
                    message: "S3 read concurrency semaphore closed",
                }
                .build()
            })?;

            let tail_vec = fetcher.fetch_suffix(key, self.tail_prefetch_bytes).await?;
            let footer = S3ExtentFooter::decode(&tail_vec).map_err(|e| {
                InternalSnafu {
                    message: format!("S3 footer decode failed for {key}: {e}"),
                }
                .build()
            })?;
            if footer.stream_id != stream_id.0 as u64 {
                return Err(InternalSnafu {
                    message: format!(
                        "S3 footer stream_id mismatch for {key}: expected {}, found {}",
                        stream_id.0, footer.stream_id
                    ),
                }
                .build());
            }

            let expected_tail_len = footer.file_size.min(self.tail_prefetch_bytes as u64) as usize;
            if tail_vec.len() != expected_tail_len {
                return Err(InternalSnafu {
                    message: format!(
                        "S3 suffix length mismatch for {key}: got {} bytes, expected {} (file_size={})",
                        tail_vec.len(),
                        expected_tail_len,
                        footer.file_size
                    ),
                }
                .build());
            }
            let tail_start_offset = footer.file_size - tail_vec.len() as u64;

            let (offset_index, time_index) = if footer.block_count == 0 {
                (Vec::new(), Vec::new())
            } else {
                let idx_start = footer.indices_start_offset();
                let idx_end = footer.indices_end_offset();
                let off_size = footer.offset_index_handle.size as usize;

                // Stitch only if the sparse index section extends before `tail_start_offset`
                // (e.g. >256 MiB compacted object). For all <=256 MiB extents, both sparse
                // indices live directly inside `tail_vec` (0 extra S3 GETs).
                let owned_idx_buf;
                let idx_slice: &[u8] = if idx_start >= tail_start_offset {
                    let s = (idx_start - tail_start_offset) as usize;
                    let e = (idx_end - tail_start_offset) as usize;
                    &tail_vec[s..e]
                } else if idx_end <= tail_start_offset {
                    let fetched = fetcher.fetch_range(key, idx_start, idx_end - 1).await?;
                    if fetched.len() as u64 != idx_end - idx_start {
                        return Err(InternalSnafu {
                            message: format!(
                                "S3 sparse index range truncated for {key}: got {}, expected {}",
                                fetched.len(),
                                idx_end - idx_start
                            ),
                        }
                        .build());
                    }
                    owned_idx_buf = fetched;
                    &owned_idx_buf
                } else {
                    let missing_len = tail_start_offset - idx_start;
                    let mut prefix = fetcher
                        .fetch_range(key, idx_start, tail_start_offset - 1)
                        .await?;
                    if prefix.len() as u64 != missing_len {
                        return Err(InternalSnafu {
                            message: format!(
                                "S3 sparse index prefix truncated for {key}: got {}, expected {}",
                                prefix.len(),
                                missing_len
                            ),
                        }
                        .build());
                    }
                    let overlap_end = (idx_end - tail_start_offset) as usize;
                    prefix.extend_from_slice(&tail_vec[..overlap_end]);
                    owned_idx_buf = prefix;
                    &owned_idx_buf
                };

                let offset_index =
                    decode_offset_index(&footer, &idx_slice[..off_size]).map_err(|e| {
                        InternalSnafu {
                            message: format!("S3 offset index decode failed for {key}: {e}"),
                        }
                        .build()
                    })?;
                let time_index =
                    decode_time_index(&footer, &idx_slice[off_size..]).map_err(|e| {
                        InternalSnafu {
                            message: format!("S3 time index decode failed for {key}: {e}"),
                        }
                        .build()
                    })?;
                (offset_index, time_index)
            };

            let idx = Arc::new(CachedFooterIndex {
                footer,
                offset_index,
                time_index,
            });
            let tail_bytes = Bytes::from(tail_vec);

            // Eagerly hydrate every Data Block fully contained in `tail_bytes` BEFORE
            // caching the footer and dropping `_sf_guard`. Guarantees concurrent cold
            // readers on small extents (<= 64 KiB) all hit `self.chunks` with 0 range GETs.
            let covered_blocks: Vec<(u32, usize, usize)> = (0..idx.footer.block_count)
                .filter_map(|b| {
                    let (bs, be) = data_block_byte_range(&idx.footer, &idx.offset_index, b).ok()?;
                    let tail_end = tail_start_offset + tail_bytes.len() as u64;
                    if bs >= tail_start_offset && be <= tail_end {
                        Some((
                            b,
                            (bs - tail_start_offset) as usize,
                            (be - tail_start_offset) as usize,
                        ))
                    } else {
                        None
                    }
                })
                .collect();

            if !covered_blocks.is_empty() {
                let max_chunk_entries = self.chunks.lock().max_entries;
                if covered_blocks.len() <= max_chunk_entries {
                    let mut hydrated = Vec::with_capacity(covered_blocks.len());
                    for &(b, ls, le) in &covered_blocks {
                        let (arc, entry_bytes) =
                            Self::decode_block_checked(key, &idx, b, &tail_bytes[ls..le])?;
                        hydrated.push((b, arc, entry_bytes));
                    }
                    let mut chunks_guard = self.chunks.lock();
                    for (b, arc, entry_bytes) in hydrated {
                        let ck = (stream_id, extent_id, Arc::clone(key), b);
                        chunks_guard.insert(ck, arc, entry_bytes);
                    }
                }
            }

            let approx_bytes = idx.approx_bytes();
            self.footers
                .lock()
                .insert(footer_key, Arc::clone(&idx), approx_bytes);
            return Ok((idx, Some((tail_start_offset, tail_bytes))));
        }
    }

    /// Check if `block_idx` is fully contained inside the fresh suffix buffer `tail`.
    fn block_covered_by_tail(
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
    fn hydrate_block_from_tail(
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
    #[allow(clippy::too_many_arguments)]
    async fn load_blocks_coalesced<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &Arc<str>,
        stream_id: StreamId,
        extent_id: ExtentId,
        cached_footer: &Arc<CachedFooterIndex>,
        first_block: u32,
        max_block: u32,
        tail: Option<&(u64, Bytes)>,
    ) -> Result<Vec<Arc<Vec<CachedRecord>>>, StorageError> {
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
            offset,
            max_entries,
            0,
            self.max_read_wire_bytes,
        )
        .await
    }

    /// Bounded variant of [`Self::read_extent_by_key`] enforcing explicit `max_offset`
    /// (exclusive logical offset ceiling; `0` = unbounded) and `max_bytes`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_extent_by_key_bounded<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: u64,
        max_entries: u32,
        max_offset: u64,
        max_bytes: usize,
    ) -> Result<Vec<StreamRecord>, StorageError> {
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
                    &key_arc,
                    stream_id,
                    extent_id,
                    &cached_footer,
                    block_idx,
                    last_block,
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
    #[allow(clippy::too_many_arguments)]
    pub async fn lookup_timestamp_extent<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        min_offset: u64,
        max_offset: u64,
        target_ts: u64,
    ) -> Result<S3TimestampLookup, StorageError> {
        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        let eff_max = if max_offset > 0 {
            max_offset.min(meta.end_offset)
        } else {
            meta.end_offset
        };
        self.lookup_timestamp_by_key(
            fetcher,
            &key,
            stream_id,
            meta.extent_id,
            min_offset,
            eff_max,
            target_ts,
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
    #[allow(clippy::too_many_arguments)]
    pub async fn lookup_timestamp_by_key<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        min_offset: u64,
        max_offset: u64,
        target_ts: u64,
    ) -> Result<S3TimestampLookup, StorageError> {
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
                    &key_arc,
                    stream_id,
                    extent_id,
                    &cached_footer,
                    candidate_block as u32,
                    candidate_block as u32,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extent::Extent;
    use crate::s3_codec::{
        BlockHandle, Compression, ExtentFlushSnapshot, S3_CHECKSUM_CRC32, S3_EXTENT_FOOTER_MAGIC,
        S3_EXTENT_VERSION, encode_block_into, encode_extent,
    };
    use bytes::Bytes;
    use common::types::{Epoch, Offset};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    struct MockFetcher {
        objects: HashMap<String, Vec<u8>>,
        calls: AtomicUsize,
        suffix_calls: AtomicUsize,
        range_calls: AtomicUsize,
        recorded_ranges: Mutex<Vec<(u64, u64)>>,
        delay_ms: u64,
    }

    impl MockFetcher {
        fn new(objects: HashMap<String, Vec<u8>>) -> Self {
            Self {
                objects,
                calls: AtomicUsize::new(0),
                suffix_calls: AtomicUsize::new(0),
                range_calls: AtomicUsize::new(0),
                recorded_ranges: Mutex::new(Vec::new()),
                delay_ms: 0,
            }
        }

        fn with_delay(mut self, delay_ms: u64) -> Self {
            self.delay_ms = delay_ms;
            self
        }
    }

    impl RangeFetcher for MockFetcher {
        async fn fetch_range(
            &self,
            key: &str,
            start: u64,
            end_inclusive: u64,
        ) -> Result<Vec<u8>, StorageError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.range_calls.fetch_add(1, Ordering::Relaxed);
            self.recorded_ranges.lock().push((start, end_inclusive));
            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            let data = self.objects.get(key).ok_or_else(|| {
                InternalSnafu {
                    message: format!("missing object {key}"),
                }
                .build()
            })?;
            let start = start as usize;
            if start >= data.len() {
                return Ok(Vec::new());
            }
            let end = (end_inclusive as usize).min(data.len() - 1);
            Ok(data[start..=end].to_vec())
        }

        async fn fetch_suffix(
            &self,
            key: &str,
            suffix_bytes: usize,
        ) -> Result<Vec<u8>, StorageError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.suffix_calls.fetch_add(1, Ordering::Relaxed);
            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            let data = self.objects.get(key).ok_or_else(|| {
                InternalSnafu {
                    message: format!("missing object {key}"),
                }
                .build()
            })?;
            let start = data.len().saturating_sub(suffix_bytes);
            Ok(data[start..].to_vec())
        }
    }

    #[tokio::test]
    async fn small_extent_cold_read_hydrates_from_single_suffix_get_all_compressions() {
        for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let ext = Extent::with_capacity(ExtentId(7), Offset(100), 64 * 1024, Epoch(1));
            for i in 0..150u32 {
                ext.append(Bytes::from(format!("cold-msg-{i:04}"))).unwrap();
            }
            ext.seal(None);
            let encoded = ExtentFlushSnapshot::from_extent(StreamId(3), &ext, 250)
                .encode_with_block_size(comp, 1024);
            assert!(encoded.len() < TAIL_FOOTER_PREFETCH_BYTES);
            let key = s3_key("ns", StreamId(3), 100, 250);

            let mut objects = HashMap::new();
            objects.insert(key, encoded);
            let fetcher = MockFetcher::new(objects);
            let cache = S3ReadCache::default();
            let meta = EvictedExtentMeta {
                extent_id: ExtentId(7),
                start_offset: 100,
                end_offset: 250,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
            };

            // Cross-block read on <= 64 KiB object completes in 1 S3 suffix GET total!
            let msgs = cache
                .read_extent(&fetcher, "ns", StreamId(3), meta, 160, 10)
                .await
                .unwrap();
            assert_eq!(msgs.len(), 10);
            for (i, msg) in msgs.iter().enumerate() {
                let expected = format!("cold-msg-{:04}", 60 + i);
                assert_eq!(msg.offset, Offset(160 + i as u64));
                assert_eq!(msg.payload.as_ref(), expected.as_bytes());
            }
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
            assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
            assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 0);

            // Second read over the same range hits LRU cache (0 new S3 calls).
            let msgs_cached = cache
                .read_extent(&fetcher, "ns", StreamId(3), meta, 162, 5)
                .await
                .unwrap();
            assert_eq!(msgs_cached.len(), 5);
            assert_eq!(msgs_cached[0].payload.as_ref(), b"cold-msg-0062");
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
        }
    }

    // ── T-4: Cold lookup_timestamp on small extent = 1 S3 call total ────────

    #[tokio::test]
    async fn small_extent_cold_lookup_timestamp_completes_in_one_s3_call() {
        let ext = Extent::with_capacity(ExtentId(4), Offset(10), 64 * 1024, Epoch(1));
        for i in 0..80u64 {
            ext.append_entry(Bytes::from(format!("small-ts-{i:03}")), 1, 50_000 + i * 10)
                .unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(14), &ext, 90)
            .encode_with_block_size(Compression::Zstd, 512);
        assert!(encoded.len() < TAIL_FOOTER_PREFETCH_BYTES);
        let key = s3_key("ns", StreamId(14), 10, 90);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default();

        // Lookup in the middle of the extent: 1 suffix GET, 0 range GETs!
        let res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(14), ExtentId(4), 0, 0, 50_420)
            .await
            .unwrap();
        assert_eq!(
            res,
            S3TimestampLookup::Found {
                offset: Offset(52),
                timestamp_ms: 50_420,
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 0);

        // Follow-up read from offset 52: 0 new S3 calls!
        let recs = cache
            .read_extent_by_key(&fetcher, &key, StreamId(14), ExtentId(4), 52, 5)
            .await
            .unwrap();
        assert_eq!(recs.len(), 5);
        assert_eq!(recs[0].payload.as_ref(), b"small-ts-042");
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);
    }

    // ── T-5: Warm footer read on uncached block = 1 S3 call ─────────────────

    #[tokio::test]
    async fn warm_footer_read_on_uncached_block_takes_one_s3_call() {
        let ext = Extent::with_capacity(ExtentId(3), Offset(0), 512 * 1024, Epoch(1));
        for i in 0..300u32 {
            let mut payload = vec![b'a' + (i % 26) as u8; 512];
            payload[0..4].copy_from_slice(&i.to_be_bytes());
            ext.append(Bytes::from(payload)).unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(11), &ext, 300)
            .encode_with_block_size(Compression::None, 16 * 1024);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert!(footer.file_size > TAIL_FOOTER_PREFETCH_BYTES as u64);
        assert!(footer.block_count >= 8);

        let key = s3_key("ns", StreamId(11), 0, 300);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default();

        // 1. Cold read spanning blocks 0..=3: 1 suffix GET + 1 coalesced range GET = 2 calls.
        let recs = cache
            .read_extent_by_key(&fetcher, &key, StreamId(11), ExtentId(3), 0, 100)
            .await
            .unwrap();
        assert_eq!(recs.len(), 100);
        for (i, rec) in recs.iter().enumerate() {
            assert_eq!(rec.offset, Offset(i as u64));
            assert_eq!(&rec.payload[0..4], &(i as u32).to_be_bytes());
        }
        assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 1);

        // 2. Warm footer read on an uncached single block (offset 150, 1 record): exactly 1 range GET!
        let single = cache
            .read_extent_by_key(&fetcher, &key, StreamId(11), ExtentId(3), 150, 1)
            .await
            .unwrap();
        assert_eq!(single.len(), 1);
        assert_eq!(&single[0].payload[0..4], &150u32.to_be_bytes());
        assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 2);
    }

    // ── T-6: Exact index overflow fallback range verification ───────────────

    #[tokio::test]
    async fn oversized_index_fallback_fetches_exact_missing_index_prefix() {
        let ext = Extent::with_capacity(ExtentId(5), Offset(50), 256 * 1024, Epoch(1));
        for i in 0..200u64 {
            ext.append_entry(
                Bytes::from(format!("idx-overflow-{i:04}")),
                1,
                5_000 + i * 5,
            )
            .unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(12), &ext, 250)
            .encode_with_block_size(Compression::None, 64);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert!(footer.block_count >= 50);

        let prefetch = 256usize;
        let expected_tail_start = footer.file_size - prefetch as u64;
        assert!(
            footer.offset_index_handle.offset < expected_tail_start,
            "sparse indices must start before tail_start_offset to trigger fallback"
        );

        let key = s3_key("ns", StreamId(12), 50, 250);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default().with_tail_prefetch_bytes(prefetch);

        // Trigger footer load via zero-data-block timestamp shortcut so ONLY footer+index calls occur.
        let hit0 = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(12), ExtentId(5), 0, 0, 1)
            .await
            .unwrap();
        assert_eq!(
            hit0,
            S3TimestampLookup::Found {
                offset: Offset(50),
                timestamp_ms: 5_000,
            }
        );
        assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
        assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 1);
        let ranges = fetcher.recorded_ranges.lock().clone();
        assert_eq!(
            ranges,
            vec![(footer.offset_index_handle.offset, expected_tail_start - 1)],
            "fallback GET must fetch exact missing prefix [offset_index_offset .. tail_start - 1]"
        );

        // Subsequent cold read & timestamp lookup succeed from cached indices.
        let recs = cache
            .read_extent_by_key(&fetcher, &key, StreamId(12), ExtentId(5), 60, 5)
            .await
            .unwrap();
        assert_eq!(recs.len(), 5);
        assert_eq!(recs[0].payload.as_ref(), b"idx-overflow-0010");
        assert_eq!(recs[4].payload.as_ref(), b"idx-overflow-0014");

        let ts_hit = cache
            .lookup_timestamp_by_key(
                &fetcher,
                &key,
                StreamId(12),
                ExtentId(5),
                0,
                0,
                5_000 + 123 * 5,
            )
            .await
            .unwrap();
        assert_eq!(
            ts_hit,
            S3TimestampLookup::Found {
                offset: Offset(50 + 123),
                timestamp_ms: 5_000 + 123 * 5,
            }
        );
    }

    // ── T-7 (ISSUE-1): Multi-block single-flight coalescing ─────────────────

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_multi_block_reads_coalesce_into_single_range_get() {
        // Reproduces ISSUE-1: 8 concurrent readers requesting 100 records spanning many
        // 4 KiB zstd blocks (> 64 KiB file so blocks 0..k are not in the tail buffer).
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 1024 * 1024, Epoch(1));
        for i in 0..300u32 {
            // Semi-incompressible per-record bytes so file stays > 64 KiB even under zstd.
            let mut buf = vec![0u8; 400];
            let mut s = 0x9E37_79B9_7F4A_7C15u64 ^ (i as u64);
            for b in &mut buf {
                s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
                *b = (s >> 56) as u8;
            }
            buf[0..4].copy_from_slice(&i.to_be_bytes());
            ext.append(Bytes::from(buf)).unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(20), &ext, 300)
            .encode_with_block_size(Compression::Zstd, 4096);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert!(footer.file_size > TAIL_FOOTER_PREFETCH_BYTES as u64);
        assert!(footer.block_count >= 25);

        let key = s3_key("ns", StreamId(20), 0, 300);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = Arc::new(MockFetcher::new(objects).with_delay(20));
        let cache = Arc::new(S3ReadCache::default());

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let c = Arc::clone(&cache);
            let f = Arc::clone(&fetcher);
            let k = key.clone();
            tasks.push(tokio::spawn(async move {
                c.read_extent_by_key(f.as_ref(), &k, StreamId(20), ExtentId(1), 0, 100)
                    .await
                    .unwrap()
            }));
        }
        for t in tasks {
            let recs = t.await.unwrap();
            assert_eq!(recs.len(), 100);
            assert_eq!(&recs[99].payload[0..4], &99u32.to_be_bytes());
        }
        assert_eq!(
            fetcher.suffix_calls.load(Ordering::Relaxed),
            1,
            "8 concurrent cold multi-block reads must issue exactly 1 suffix GET"
        );
        assert_eq!(
            fetcher.range_calls.load(Ordering::Relaxed),
            1,
            "ISSUE-1: 8 concurrent multi-block reads must coalesce into exactly 1 range GET"
        );
    }

    // ── T-8 (ISSUE-2): Concurrent cold readers on small extent = 0 range GETs ─

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_cold_readers_on_small_extent_issue_zero_range_gets() {
        // Reproduces ISSUE-2: 8 concurrent cold readers over 30 rounds on a ~4 KiB zstd
        // extent across multiple 1 KiB blocks must issue 1 suffix GET and 0 range GETs
        // for BOTH `read_extent_by_key` AND `lookup_timestamp_by_key`.
        let ext = Extent::with_capacity(ExtentId(2), Offset(100), 64 * 1024, Epoch(1));
        for i in 0..150u64 {
            ext.append_entry(
                Bytes::from(format!("small-concurrent-msg-{i:04}")),
                1,
                100_000 + i * 10,
            )
            .unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(22), &ext, 250)
            .encode_with_block_size(Compression::Zstd, 1024);
        assert!(encoded.len() < TAIL_FOOTER_PREFETCH_BYTES);
        let key = s3_key("ns", StreamId(22), 100, 250);

        for round in 0..30u32 {
            let mut objects = HashMap::new();
            objects.insert(key.clone(), encoded.clone());
            let fetcher = Arc::new(MockFetcher::new(objects).with_delay(3));
            let cache = Arc::new(S3ReadCache::default());

            let mut tasks = Vec::new();
            for worker in 0..8usize {
                let c = Arc::clone(&cache);
                let f = Arc::clone(&fetcher);
                let k = key.clone();
                tasks.push(tokio::spawn(async move {
                    if worker % 2 == 0 {
                        let recs = c
                            .read_extent_by_key(f.as_ref(), &k, StreamId(22), ExtentId(2), 100, 150)
                            .await
                            .unwrap();
                        assert_eq!(recs.len(), 150);
                    } else {
                        let res = c
                            .lookup_timestamp_by_key(
                                f.as_ref(),
                                &k,
                                StreamId(22),
                                ExtentId(2),
                                0,
                                0,
                                100_000 + 75 * 10,
                            )
                            .await
                            .unwrap();
                        assert_eq!(
                            res,
                            S3TimestampLookup::Found {
                                offset: Offset(175),
                                timestamp_ms: 100_750,
                            }
                        );
                    }
                }));
            }
            for t in tasks {
                t.await.unwrap();
            }
            assert_eq!(
                fetcher.suffix_calls.load(Ordering::Relaxed),
                1,
                "round {round}: expected exactly 1 suffix GET"
            );
            assert_eq!(
                fetcher.range_calls.load(Ordering::Relaxed),
                0,
                "ISSUE-2 round {round}: concurrent cold readers on small extent must issue 0 range GETs"
            );
        }
    }

    // ── T-9 & T-10: Wire-byte cap and coalesced range split ─────────────────

    #[tokio::test]
    async fn read_extent_respects_wire_byte_cap_and_coalesced_split() {
        // 10 blocks of ~10 KiB each (~100 KiB > 64 KiB suffix prefetch).
        let ext = Extent::with_capacity(ExtentId(8), Offset(0), 256 * 1024, Epoch(1));
        for i in 0..100u32 {
            let mut payload = vec![b'Z'; 1000];
            payload[0..4].copy_from_slice(&i.to_be_bytes());
            ext.append(Bytes::from(payload)).unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(25), &ext, 100)
            .encode_with_block_size(Compression::None, 10_200);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.block_count, 10);
        assert!(footer.file_size > TAIL_FOOTER_PREFETCH_BYTES as u64);
        let key = s3_key("ns", StreamId(25), 0, 100);

        // T-10: Cap coalesced range at 22 KiB (~2 blocks) and use a 4 KiB tail prefetch
        // so blocks 0..=4 all lie before tail_start_offset -> splits cleanly into 3 range GETs:
        // [0..=1], [2..=3], [4].
        {
            let mut objects = HashMap::new();
            objects.insert(key.clone(), encoded.clone());
            let fetcher = MockFetcher::new(objects);
            let cache = S3ReadCache::default()
                .with_tail_prefetch_bytes(4096)
                .with_max_coalesced_read_bytes(22 * 1024);

            let recs = cache
                .read_extent_by_key(&fetcher, &key, StreamId(25), ExtentId(8), 0, 50)
                .await
                .unwrap();
            assert_eq!(recs.len(), 50);
            assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
            assert_eq!(fetcher.range_calls.load(Ordering::Relaxed), 3);
        }

        // T-9: Cap max_read_wire_bytes at 15 KiB (~14 records across blocks 0..=1) while
        // requesting all 100 records -> stops after blocks 0..=1 without fetching blocks 2..9!
        {
            let mut objects = HashMap::new();
            objects.insert(key.clone(), encoded);
            let fetcher = MockFetcher::new(objects);
            let cache = S3ReadCache::default()
                .with_tail_prefetch_bytes(4096)
                .with_max_coalesced_read_bytes(11 * 1024)
                .with_max_read_wire_bytes(15 * 1024);

            let recs = cache
                .read_extent_by_key(&fetcher, &key, StreamId(25), ExtentId(8), 0, 100)
                .await
                .unwrap();
            assert_eq!(
                recs.len(),
                15,
                "15 * 1012 B = 15,180 B <= 15 KiB (15,360 B)"
            );
            assert_eq!(fetcher.suffix_calls.load(Ordering::Relaxed), 1);
            assert_eq!(
                fetcher.range_calls.load(Ordering::Relaxed),
                2,
                "must stop after block 1 instead of fetching blocks 2..9"
            );
        }
    }

    // ── T-11: Footer cache evicts by byte budget ────────────────────────────

    #[tokio::test]
    async fn footer_cache_evicts_by_byte_budget() {
        let mut objects = HashMap::new();
        let mut keys = Vec::new();
        for ext_num in 1..=4u32 {
            let ext = Extent::with_capacity(ExtentId(ext_num), Offset(0), 64 * 1024, Epoch(1));
            for i in 0..20u32 {
                ext.append(Bytes::from(format!("f-{ext_num}-{i}"))).unwrap();
            }
            ext.seal(None);
            let enc = ExtentFlushSnapshot::from_extent(StreamId(30), &ext, 20)
                .encode_with_block_size(Compression::None, 200);
            let k = s3_key(
                "ns",
                StreamId(30),
                ext_num as u64 * 100,
                ext_num as u64 * 100 + 20,
            );
            objects.insert(k.clone(), enc);
            keys.push((ExtentId(ext_num), k));
        }
        let fetcher = MockFetcher::new(objects);
        // Each footer entry is ~128 + 2*20 = 168 B; budget 250 B fits at most 1 footer!
        let cache = S3ReadCache::default().with_footer_byte_limit(250);

        for (eid, k) in &keys {
            let recs = cache
                .read_extent_by_key(&fetcher, k, StreamId(30), *eid, 0, 1)
                .await
                .unwrap();
            assert_eq!(recs.len(), 1);
            assert!(
                cache.stats().cached_footer_bytes <= 250,
                "cached_footer_bytes {} exceeded 250 B budget",
                cache.stats().cached_footer_bytes
            );
        }
        assert!(cache.stats().cached_footers <= 1);
        // Re-reading extent 1 after eviction re-fetches cleanly.
        let calls_before = fetcher.suffix_calls.load(Ordering::Relaxed);
        let recs = cache
            .read_extent_by_key(&fetcher, &keys[0].1, StreamId(30), keys[0].0, 0, 1)
            .await
            .unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(
            fetcher.suffix_calls.load(Ordering::Relaxed),
            calls_before + 1
        );
    }

    // ── ISSUE-4: Corrupted block record count mismatch rejected on read ─────

    #[tokio::test]
    async fn corrupted_block_record_count_mismatch_is_rejected_by_reader() {
        // Craft a valid-CRC SST where block 0 actually contains 2 records,
        // while OffsetIndexBlock claims block 0 has 3 records (next rel_offset = 3).
        let mut raw_b0 = Vec::new();
        for i in 0..2u64 {
            let p = format!("b0-{i}");
            raw_b0.extend_from_slice(&(p.len() as u32).to_be_bytes());
            raw_b0.extend_from_slice(&(1000 + i).to_be_bytes());
            raw_b0.extend_from_slice(&1u32.to_be_bytes());
            raw_b0.extend_from_slice(p.as_bytes());
        }
        let mut raw_b1 = Vec::new();
        let p = b"b1-0";
        raw_b1.extend_from_slice(&(p.len() as u32).to_be_bytes());
        raw_b1.extend_from_slice(&2000u64.to_be_bytes());
        raw_b1.extend_from_slice(&1u32.to_be_bytes());
        raw_b1.extend_from_slice(p);

        let mut obj = Vec::new();
        let b0_off = 0u64;
        let _b0_sz = encode_block_into(&mut obj, &raw_b0, Compression::None);
        let b1_off = obj.len() as u64;
        let _b1_sz = encode_block_into(&mut obj, &raw_b1, Compression::None);
        let data_size = obj.len() as u64;

        let mut raw_off_idx = Vec::new();
        raw_off_idx.extend_from_slice(&0u32.to_be_bytes());
        raw_off_idx.extend_from_slice(&b0_off.to_be_bytes());
        raw_off_idx.extend_from_slice(&3u32.to_be_bytes()); // lies: claims offset_span=3 in block 0!
        raw_off_idx.extend_from_slice(&b1_off.to_be_bytes());
        let off_idx_off = obj.len() as u64;
        let off_idx_sz = encode_block_into(&mut obj, &raw_off_idx, Compression::None);

        let mut raw_ts_idx = Vec::new();
        raw_ts_idx.extend_from_slice(&1001u64.to_be_bytes());
        raw_ts_idx.extend_from_slice(&2000u64.to_be_bytes());
        let ts_idx_off = obj.len() as u64;
        let ts_idx_sz = encode_block_into(&mut obj, &raw_ts_idx, Compression::None);

        let mut footer = S3ExtentFooter {
            stream_id: 44,
            start_offset: 0,
            end_offset: 4,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 2000,
            file_size: (obj.len() + S3_EXTENT_FOOTER_SIZE) as u64,
            data_size,
            offset_span: 4,
            entry_count: 3,
            block_count: 2,
            target_block_size: 1024,
            offset_index_handle: BlockHandle::new(off_idx_off, off_idx_sz),
            time_index_handle: BlockHandle::new(ts_idx_off, ts_idx_sz),
            meta_block_handle: BlockHandle::default(),
            default_compression: Compression::None,
            checksum_type: S3_CHECKSUM_CRC32,
            flags: 0,
            version: S3_EXTENT_VERSION,
            footer_crc32: 0,
            magic: S3_EXTENT_FOOTER_MAGIC,
        };
        footer.footer_crc32 = footer.compute_crc32();
        obj.extend_from_slice(&footer.encode());

        let key = s3_key("ns", StreamId(44), 0, 4);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), obj);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default();

        let err = cache
            .read_extent_by_key(&fetcher, &key, StreamId(44), ExtentId(1), 0, 4)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("offset_span mismatch"),
            "expected offset_span mismatch error, got: {err}"
        );
    }

    #[tokio::test]
    async fn large_1mib_records_round_trip_zstd_and_lz4() {
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 10 * 1024 * 1024, Epoch(0));
        let one_mib = Bytes::from(vec![0xABu8; 1024 * 1024]);
        for _ in 0..8 {
            ext.append(one_mib.clone()).unwrap();
        }
        ext.seal(None);

        for comp in [Compression::Zstd, Compression::Lz4] {
            let encoded = encode_extent(StreamId(9), &ext, comp);
            let footer = S3ExtentFooter::decode(&encoded).unwrap();
            assert_eq!(
                footer.block_count, 8,
                "each 1 MiB record forms its own Data Block"
            );
            let key = s3_key("ns", StreamId(9), 0, 8);
            let mut objects = HashMap::new();
            objects.insert(key.clone(), encoded);
            let fetcher = MockFetcher::new(objects);
            let cache = S3ReadCache::default();
            let msgs = cache
                .read_extent_by_key(&fetcher, &key, StreamId(9), ExtentId(1), 0, 8)
                .await
                .expect("8 x 1 MiB records must decode cleanly on cold read");
            assert_eq!(msgs.len(), 8);
            assert_eq!(msgs[0].payload.len(), 1024 * 1024);
            assert_eq!(msgs[7].payload.len(), 1024 * 1024);
        }
    }

    #[tokio::test]
    async fn corrupted_block_or_footer_or_truncated_object_is_rejected() {
        let ext = Extent::with_capacity(ExtentId(2), Offset(0), 64 * 1024, Epoch(0));
        for i in 0..10u32 {
            ext.append(Bytes::from(format!("integrity-rec-{i}")))
                .unwrap();
        }
        ext.seal(None);
        let encoded = encode_extent(StreamId(4), &ext, Compression::None);
        let key = s3_key("ns", StreamId(4), 0, 10);

        // 1. Flip 1 bit in Data Block 0 payload -> 5-byte trailer CRC32 mismatch.
        let mut bad_block = encoded.clone();
        bad_block[0] ^= 0x01;
        let mut objects = HashMap::new();
        objects.insert(key.clone(), bad_block);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default();
        let err = cache
            .read_extent_by_key(&fetcher, &key, StreamId(4), ExtentId(2), 0, 10)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("CRC32 mismatch"),
            "expected block CRC32 mismatch, got: {err}"
        );

        // 2. Flip 1 bit in Footer body -> footer CRC32 mismatch.
        let mut bad_footer = encoded.clone();
        let f_pos = bad_footer.len() - S3_EXTENT_FOOTER_SIZE;
        bad_footer[f_pos + 8] ^= 0x01;
        let mut objects2 = HashMap::new();
        objects2.insert(key.clone(), bad_footer);
        let fetcher2 = MockFetcher::new(objects2);
        let cache2 = S3ReadCache::default();
        let err2 = cache2
            .read_extent_by_key(&fetcher2, &key, StreamId(4), ExtentId(2), 0, 10)
            .await
            .unwrap_err();
        assert!(
            err2.to_string().contains("footer CRC32 mismatch"),
            "expected footer CRC32 mismatch, got: {err2}"
        );

        // 3. Truncated S3 object (missing leading bytes so tail len < footer.file_size).
        let truncated = encoded[10..].to_vec();
        let mut objects3 = HashMap::new();
        objects3.insert(key.clone(), truncated);
        let fetcher3 = MockFetcher::new(objects3);
        let cache3 = S3ReadCache::default();
        let err3 = cache3
            .read_extent_by_key(&fetcher3, &key, StreamId(4), ExtentId(2), 0, 10)
            .await
            .unwrap_err();
        assert!(
            err3.to_string().contains("suffix length mismatch"),
            "expected suffix length mismatch, got: {err3}"
        );
    }

    #[tokio::test]
    async fn byte_bounded_cache_and_single_flight_dedup_for_footers_and_blocks() {
        let ext = Extent::with_capacity(ExtentId(5), Offset(0), 256 * 1024, Epoch(0));
        let payload = Bytes::from(vec![b'X'; 512]);
        for _ in 0..192 {
            ext.append(payload.clone()).unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(6), &ext, 192)
            .encode_with_block_size(Compression::None, 34 * 1024);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert!(footer.block_count >= 3);
        assert!(footer.file_size > TAIL_FOOTER_PREFETCH_BYTES as u64);

        let key = s3_key("ns", StreamId(6), 0, 192);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = Arc::new(MockFetcher::new(objects).with_delay(20));

        // Cap chunk cache at 48 KiB -> fits at most 1 x ~33 KiB block at a time.
        let cache = Arc::new(S3ReadCache::with_limits(16, 4096, 48 * 1024, 4));

        let mut tasks = Vec::new();
        for _ in 0..8 {
            let c = Arc::clone(&cache);
            let f = Arc::clone(&fetcher);
            let k = key.clone();
            tasks.push(tokio::spawn(async move {
                c.read_extent_by_key(f.as_ref(), &k, StreamId(6), ExtentId(5), 0, 10)
                    .await
                    .unwrap()
            }));
        }
        for t in tasks {
            assert_eq!(t.await.unwrap().len(), 10);
        }
        assert_eq!(
            fetcher.suffix_calls.load(Ordering::Relaxed),
            1,
            "8 concurrent cold footer misses must coalesce into 1 S3 suffix GET"
        );
        assert_eq!(
            fetcher.range_calls.load(Ordering::Relaxed),
            1,
            "8 concurrent misses on block 0 must coalesce into 1 S3 range GET"
        );
        assert!(
            cache.stats().cached_bytes <= 48 * 1024,
            "cached_bytes {} must stay within 48 KiB budget",
            cache.stats().cached_bytes
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_flight_no_lost_wakeup_on_success_failure_and_cancellation() {
        let ext = Extent::with_capacity(ExtentId(7), Offset(0), 256 * 1024, Epoch(0));
        let pad = vec![b'P'; 1024];
        for _ in 0..100u32 {
            ext.append(Bytes::from(pad.clone())).unwrap();
        }
        ext.seal(None);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(8), &ext, 100)
            .encode_with_block_size(Compression::None, 24 * 1024);
        assert!(encoded.len() > TAIL_FOOTER_PREFETCH_BYTES);
        let key = s3_key("ns", StreamId(8), 0, 100);

        struct ControllableFetcher {
            data: Vec<u8>,
            fail_block: AtomicBool,
            block_first_range: AtomicBool,
            first_range_started: tokio::sync::Notify,
            calls: AtomicUsize,
        }
        impl RangeFetcher for ControllableFetcher {
            async fn fetch_range(
                &self,
                _key: &str,
                start: u64,
                end: u64,
            ) -> Result<Vec<u8>, StorageError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                if self.fail_block.load(Ordering::Acquire) {
                    return Err(InternalSnafu {
                        message: "injected S3 block fetch failure",
                    }
                    .build());
                }
                if self.block_first_range.swap(false, Ordering::AcqRel) {
                    self.first_range_started.notify_one();
                    tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                }
                let s = start as usize;
                let e = (end as usize + 1).min(self.data.len());
                Ok(self.data[s..e].to_vec())
            }

            async fn fetch_suffix(
                &self,
                _key: &str,
                suffix_bytes: usize,
            ) -> Result<Vec<u8>, StorageError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                let s = self.data.len().saturating_sub(suffix_bytes);
                Ok(self.data[s..].to_vec())
            }
        }

        // 1. Rapid multi-threaded completion across 50 fresh caches.
        for round in 0..50u32 {
            let cache = Arc::new(S3ReadCache::default());
            let fetcher = Arc::new(ControllableFetcher {
                data: encoded.clone(),
                fail_block: AtomicBool::new(false),
                block_first_range: AtomicBool::new(false),
                first_range_started: tokio::sync::Notify::new(),
                calls: AtomicUsize::new(0),
            });
            let mut tasks = Vec::new();
            for _ in 0..8 {
                let c = Arc::clone(&cache);
                let f = Arc::clone(&fetcher);
                let k = key.clone();
                tasks.push(tokio::spawn(async move {
                    c.read_extent_by_key(f.as_ref(), &k, StreamId(8), ExtentId(7), 0, 10)
                        .await
                        .unwrap()
                }));
            }
            for t in tasks {
                let recs = tokio::time::timeout(std::time::Duration::from_secs(3), t)
                    .await
                    .unwrap_or_else(|_| panic!("round {round}: follower hung on lost wakeup"))
                    .unwrap();
                assert_eq!(recs.len(), 10);
            }
        }

        // 2. Leader failure wakes followers promptly without hanging.
        {
            let cache = Arc::new(S3ReadCache::default());
            let fetcher = Arc::new(ControllableFetcher {
                data: encoded.clone(),
                fail_block: AtomicBool::new(true),
                block_first_range: AtomicBool::new(false),
                first_range_started: tokio::sync::Notify::new(),
                calls: AtomicUsize::new(0),
            });
            let mut tasks = Vec::new();
            for _ in 0..6 {
                let c = Arc::clone(&cache);
                let f = Arc::clone(&fetcher);
                let k = key.clone();
                tasks.push(tokio::spawn(async move {
                    c.read_extent_by_key(f.as_ref(), &k, StreamId(8), ExtentId(7), 0, 10)
                        .await
                }));
            }
            for t in tasks {
                let res = tokio::time::timeout(std::time::Duration::from_secs(3), t)
                    .await
                    .expect("follower must wake when leader fails")
                    .unwrap();
                assert!(res.is_err());
            }
        }

        // 3. Leader cancellation mid-fetch wakes follower, which succeeds as new leader.
        {
            let cache = Arc::new(S3ReadCache::default());
            let fetcher = Arc::new(ControllableFetcher {
                data: encoded.clone(),
                fail_block: AtomicBool::new(false),
                block_first_range: AtomicBool::new(true),
                first_range_started: tokio::sync::Notify::new(),
                calls: AtomicUsize::new(0),
            });

            let c1 = Arc::clone(&cache);
            let f1 = Arc::clone(&fetcher);
            let k1 = key.clone();
            let leader = tokio::spawn(async move {
                c1.read_extent_by_key(f1.as_ref(), &k1, StreamId(8), ExtentId(7), 0, 10)
                    .await
            });
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                fetcher.first_range_started.notified(),
            )
            .await
            .expect("leader should start blocked range fetch");

            let c2 = Arc::clone(&cache);
            let f2 = Arc::clone(&fetcher);
            let k2 = key.clone();
            let follower = tokio::spawn(async move {
                c2.read_extent_by_key(f2.as_ref(), &k2, StreamId(8), ExtentId(7), 0, 10)
                    .await
            });
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;

            leader.abort();
            let _ = leader.await;

            let recs = tokio::time::timeout(std::time::Duration::from_secs(3), follower)
                .await
                .expect("follower must wake when leader is cancelled")
                .unwrap()
                .expect("follower should succeed as new leader after cancellation");
            assert_eq!(recs.len(), 10);
        }
    }

    #[tokio::test]
    async fn cache_keys_isolate_distinct_s3_keys_and_reject_stream_id_mismatch() {
        let ext_a = Extent::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
        ext_a
            .append(Bytes::from_static(b"payload-from-key-A"))
            .unwrap();
        ext_a.seal(None);
        let enc_a = encode_extent(StreamId(10), &ext_a, Compression::None);

        let ext_b = Extent::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
        ext_b
            .append(Bytes::from_static(b"payload-from-key-B"))
            .unwrap();
        ext_b.seal(None);
        let enc_b = encode_extent(StreamId(10), &ext_b, Compression::None);

        let ext_other = Extent::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
        ext_other
            .append(Bytes::from_static(b"secret-other-stream"))
            .unwrap();
        ext_other.seal(None);
        let enc_other = encode_extent(StreamId(99), &ext_other, Compression::None);

        let key_a = s3_key("ns", StreamId(10), 0, 1);
        let key_b = s3_key("ns", StreamId(10), 0, 2);
        let key_other = s3_key("ns", StreamId(10), 0, 99);

        let mut objects = HashMap::new();
        objects.insert(key_a.clone(), enc_a);
        objects.insert(key_b.clone(), enc_b);
        objects.insert(key_other.clone(), enc_other);
        let fetcher = MockFetcher::new(objects);

        let cache = S3ReadCache::default();
        let ra = cache
            .read_extent_by_key(&fetcher, &key_a, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap();
        assert_eq!(ra[0].payload.as_ref(), b"payload-from-key-A");

        let rb = cache
            .read_extent_by_key(&fetcher, &key_b, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap();
        assert_eq!(rb[0].payload.as_ref(), b"payload-from-key-B");

        let err = cache
            .read_extent_by_key(&fetcher, &key_other, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("stream_id mismatch"),
            "expected stream_id mismatch error, got: {err}"
        );
    }

    // ── T-12 included: shortcuts, gap skip, duplicates, trim & max_offset ───

    #[tokio::test]
    async fn cold_lookup_timestamp_shortcuts_gap_skip_duplicates_and_bounds() {
        // Build an extent > 64 KiB with 4 Data Blocks:
        // Block 0: seq 0..30   -> ts = 10_000 ..= 10_140 (duplicate pairs)
        // Block 1: seq 30..60  -> ts = 20_000 ..= 20_140 (gap 10_140 < 15_000 < 20_000!)
        // Block 2: seq 60..90  -> ts = 20_140 (straddles block 1/2 boundary!), 30_000..
        // Block 3: seq 90..120 -> ts = 40_000..
        let ext = Extent::with_capacity(ExtentId(9), Offset(100), 512 * 1024, Epoch(1));
        for i in 0..120u64 {
            let ts = match i {
                0..30 => 10_000 + (i / 2) * 10,
                30..60 => 20_000 + ((i - 30) / 2) * 10,
                60 => 20_140,
                61..90 => 30_000 + (i - 61) * 10,
                _ => 40_000 + (i - 90) * 10,
            };
            let mut payload = vec![b'M'; 1000];
            payload[..8].copy_from_slice(&i.to_be_bytes());
            ext.append_entry(Bytes::from(payload), 1, ts).unwrap();
        }
        ext.seal(None);

        // Each record is 1,016 B -> 30,480 B per 30 records -> 4 exact blocks of 30 records!
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(21), &ext, 220)
            .encode_with_block_size(Compression::None, 30_500);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.block_count, 4);
        assert!(footer.file_size > TAIL_FOOTER_PREFETCH_BYTES as u64);

        let key = s3_key("ns", StreamId(21), 100, 220);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default();

        // 1. target_ts <= first_timestamp_ms: 1 suffix GET, 0 Data Block GETs!
        let res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 9_000)
            .await
            .unwrap();
        assert_eq!(
            res,
            S3TimestampLookup::Found {
                offset: Offset(100),
                timestamp_ms: 10_000,
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);

        // 2. target_ts > max_timestamp_ms with max_offset=0: 0 additional S3 fetches,
        //    returns footer.end_offset (220).
        let res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 99_999)
            .await
            .unwrap();
        assert_eq!(
            res,
            S3TimestampLookup::NotFound {
                end_offset: Offset(220),
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);

        // 3. Gap query target_ts = 15_000: skips block 0 in RAM, fetches ONLY block 1 (+1 range GET)!
        let gap_res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 15_000)
            .await
            .unwrap();
        assert_eq!(
            gap_res,
            S3TimestampLookup::Found {
                offset: Offset(130),
                timestamp_ms: 20_000,
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);

        // 4. Duplicate timestamp straddling block 1 (seq 58, 59) and block 2 (seq 60):
        //    resolves to FIRST offset in block 1 (offset 158) with 0 new S3 calls (block 1 warm)!
        let dup_res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 20_140)
            .await
            .unwrap();
        assert_eq!(
            dup_res,
            S3TimestampLookup::Found {
                offset: Offset(158),
                timestamp_ms: 20_140,
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);

        // 5. Immediate follow-up Read at offset 158 hits warm block cache (0 new S3 calls!).
        let recs = cache
            .read_extent_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 158, 2)
            .await
            .unwrap();
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].offset, Offset(158));
        assert_eq!(recs[0].timestamp_ms, 20_140);
        assert_eq!(recs[1].offset, Offset(159));
        assert_eq!(recs[1].timestamp_ms, 20_140);

        // 6. Respect min_offset (trim_offset) clamping inside block 1.
        let trimmed = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 159, 220, 20_140)
            .await
            .unwrap();
        assert_eq!(
            trimmed,
            S3TimestampLookup::Found {
                offset: Offset(159),
                timestamp_ms: 20_140,
            }
        );

        // 7. T-12: Positive max_offset < footer.end_offset clamps last_block and NotFound end_offset:
        //    max_offset = 158 excludes seq 58.. (ts 20_140+) -> NotFound { end_offset: 158 }!
        let clamped_miss = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 158, 20_140)
            .await
            .unwrap();
        assert_eq!(
            clamped_miss,
            S3TimestampLookup::NotFound {
                end_offset: Offset(158),
            }
        );
        //    max_offset = 130 clamps last_block to block 0 (max_ts = 10_140) so target_ts = 15_000
        //    returns NotFound { end_offset: 130 } without fetching block 0 or block 1!
        let calls_before = fetcher.calls.load(Ordering::Relaxed);
        let clamped_block = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 130, 15_000)
            .await
            .unwrap();
        assert_eq!(
            clamped_block,
            S3TimestampLookup::NotFound {
                end_offset: Offset(130),
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), calls_before);
    }

    #[tokio::test]
    async fn variable_stride_and_out_of_order_create_time_s3_reads_and_lookups() {
        // Multi-block S3 extent with variable-stride Kafka-like RecordBatches and
        // out-of-order CreateTime timestamps across blocks.
        let ext = Extent::with_capacity(ExtentId(11), Offset(1000), 128 * 1024, Epoch(1));
        let pad = |tag: &str| Bytes::from(format!("{tag}-{}", "x".repeat(400)));
        // Block 0: [1000..1100) ts=5000 (out-of-order high!), [1100..1150) ts=1000
        ext.append_entry(pad("b0-e0"), 100, 5000).unwrap();
        ext.append_entry(pad("b0-e1"), 50, 1000).unwrap();
        // Block 1: [1150..1650) ts=2500, [1650..1660) ts=3000
        ext.append_entry(pad("b1-e0"), 500, 2500).unwrap();
        ext.append_entry(pad("b1-e1"), 10, 3000).unwrap();
        // Block 2: [1660..101660) ts=4500 (> u16::MAX span!), [101660..101670) ts=6000
        ext.append_entry(pad("b2-e0"), 100_000, 4500).unwrap();
        ext.append_entry(pad("b2-e1"), 10, 6000).unwrap();
        ext.seal(None);

        let end_off = ext.readable_end_offset().0;
        assert_eq!(end_off, 101_670);
        let encoded = ExtentFlushSnapshot::from_extent(StreamId(88), &ext, end_off)
            .encode_with_block_size(Compression::Zstd, 900);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.offset_span, 100_670);
        assert_eq!(footer.entry_count, 6);
        assert_eq!(footer.first_timestamp_ms, 5000);
        assert_eq!(footer.max_timestamp_ms, 6000);
        assert!(footer.block_count >= 3);

        let key = s3_key("ns", StreamId(88), 1000, end_off);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        let cache = S3ReadCache::default().with_tail_prefetch_bytes(256);

        // 1. Mid-batch floor-aligned cold read at offset 1400 -> returns [1150..1650) + [1650..1660),
        //    clamped by max_offset=1660 (ISSUE5-001 must not emit [1660..101660)).
        let recs = cache
            .read_extent_by_key_bounded(
                &fetcher,
                &key,
                StreamId(88),
                ExtentId(11),
                1400,
                10,
                1660,
                1024 * 1024,
            )
            .await
            .unwrap();
        assert_eq!(recs.len(), 2);
        assert_eq!(
            (recs[0].offset, recs[0].offset_span, recs[0].timestamp_ms),
            (Offset(1150), 500, 2500)
        );
        assert_eq!(
            (recs[1].offset, recs[1].offset_span, recs[1].timestamp_ms),
            (Offset(1650), 10, 3000)
        );

        // 2. Out-of-order CreateTime lookup from start: both target_ts=500 AND target_ts=2500
        //    resolve in 0 Data Block GETs via `first_timestamp_ms=5000`!
        let calls_before_shortcut = fetcher.calls.load(Ordering::Relaxed);
        for target in [500u64, 2500] {
            let r_start = cache
                .lookup_timestamp_by_key(&fetcher, &key, StreamId(88), ExtentId(11), 0, 0, target)
                .await
                .unwrap();
            assert_eq!(
                r_start,
                S3TimestampLookup::Found {
                    offset: Offset(1000),
                    timestamp_ms: 5000,
                }
            );
        }
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), calls_before_shortcut);

        // 3. Skipping entry 0 via min_offset=1100: target_ts=4000 must scan past block 0 & 1 and hit
        //    entry [1660..101660) with ts=4500!
        let r_skip = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(88), ExtentId(11), 1100, 0, 4000)
            .await
            .unwrap();
        assert_eq!(
            r_skip,
            S3TimestampLookup::Found {
                offset: Offset(1660),
                timestamp_ms: 4500,
            }
        );

        // 4. Mid-batch min_offset=1050 inside entry [1000..1100) (ts=5000) must clamp the
        //    returned offset to 1050 rather than returning batch base 1000 (< min_offset).
        let r_mid_batch = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(88), ExtentId(11), 1050, 0, 4000)
            .await
            .unwrap();
        assert_eq!(
            r_mid_batch,
            S3TimestampLookup::Found {
                offset: Offset(1050),
                timestamp_ms: 5000,
            }
        );
    }

    #[tokio::test]
    async fn rb_001_s3_out_of_order_create_time_block_aligned_min_offset_bounded_fetches() {
        // RB-001 S3 regression: 10 x 256-byte entries, timestamps [5000, 1000 x7, 3000, 1000],
        // encoded with block_size = 512 -> 5 blocks with anchors [0, 2, 4, 6, 8] and per-block
        // max time_index = [5000, 1000, 1000, 1000, 3000].
        let ext = Extent::with_capacity(ExtentId(12), Offset(0), 16 * 1024, Epoch(1));
        let payload = Bytes::from(vec![b'y'; 240]); // 16 + 240 = 256 bytes/entry
        let timestamps = [
            5000u64, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 3000, 1000,
        ];
        for &ts in &timestamps {
            ext.append_entry(payload.clone(), 1, ts).unwrap();
        }
        ext.seal(None);

        let encoded = ExtentFlushSnapshot::from_extent(StreamId(89), &ext, 10)
            .encode_with_block_size(Compression::None, 512);
        let footer = S3ExtentFooter::decode(&encoded).unwrap();
        assert_eq!(footer.block_count, 5);
        assert_eq!(footer.first_timestamp_ms, 5000);
        assert_eq!(footer.max_timestamp_ms, 5000);

        let key = s3_key("ns", StreamId(89), 0, 10);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher::new(objects);
        // Disable tail prefetch covering data blocks so every Data Block fetch shows up in range_calls.
        let cache = S3ReadCache::default().with_tail_prefetch_bytes(256);

        // Warm footer + sparse indices via a 0-Data-Block shortcut query first.
        let r0 = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(89), ExtentId(12), 0, 0, 2500)
            .await
            .unwrap();
        assert_eq!(
            r0,
            S3TimestampLookup::Found {
                offset: Offset(0),
                timestamp_ms: 5000,
            }
        );

        // 1. Block-aligned min_offset = 2 (block 1 anchor): must skip blocks 1, 2, 3 with
        //    ZERO S3 GETs and fetch ONLY block 4 (exactly 1 range GET)!
        let range_before = fetcher.range_calls.load(Ordering::Relaxed);
        let r_aligned = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(89), ExtentId(12), 2, 0, 2500)
            .await
            .unwrap();
        assert_eq!(
            r_aligned,
            S3TimestampLookup::Found {
                offset: Offset(8),
                timestamp_ms: 3000,
            }
        );
        let range_after_aligned = fetcher.range_calls.load(Ordering::Relaxed);
        assert_eq!(
            range_after_aligned - range_before,
            1,
            "block-aligned lookup must fetch only the single matching Data Block (block 4)"
        );

        // 2. Mid-block min_offset = 1 (inside block 0, skipping entry 0's ts=5000):
        //    fetches block 0 (1 GET), skips blocks 1..=3 via per-block max (0 GETs),
        //    and hits cached block 4 (or at most 2 GETs on a cold cache).
        let fresh_cache = S3ReadCache::default().with_tail_prefetch_bytes(256);
        let _ = fresh_cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(89), ExtentId(12), 0, 0, 2500)
            .await
            .unwrap();
        let range_before_mid = fetcher.range_calls.load(Ordering::Relaxed);
        let r_mid = fresh_cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(89), ExtentId(12), 1, 0, 2500)
            .await
            .unwrap();
        assert_eq!(
            r_mid,
            S3TimestampLookup::Found {
                offset: Offset(8),
                timestamp_ms: 3000,
            }
        );
        let range_after_mid = fetcher.range_calls.load(Ordering::Relaxed);
        assert_eq!(
            range_after_mid - range_before_mid,
            2,
            "mid-block out-of-order lookup must fetch at most 2 Data Blocks (block 0 and block 4), never blocks 1..=3"
        );
    }
}
