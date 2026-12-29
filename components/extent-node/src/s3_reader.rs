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

mod blocks_and_lookup;
#[cfg(test)]
mod tests;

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

/// Bounded offset and size parameters for cold S3 extent reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3ReadRange {
    pub offset: u64,
    pub max_entries: u32,
    pub max_offset: u64,
    pub max_bytes: usize,
}

/// Bounded offset window and target timestamp for cold S3 timestamp lookups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct S3TimestampQuery {
    pub min_offset: u64,
    pub max_offset: u64,
    pub target_ts: u64,
}

#[derive(Clone, Copy)]
pub(super) struct S3ExtentRef<'a> {
    pub(super) key: &'a Arc<str>,
    pub(super) stream_id: StreamId,
    pub(super) extent_id: ExtentId,
}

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
            S3ReadRange {
                offset,
                max_entries,
                max_offset: meta.end_offset,
                max_bytes: self.max_read_wire_bytes,
            },
        )
        .await
    }

    /// Bounded variant of [`Self::read_extent`] respecting explicit `max_offset` and `max_bytes`.
    pub async fn read_extent_bounded<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        range: S3ReadRange,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let eff_max = if range.max_offset > 0 {
            range.max_offset.min(meta.end_offset)
        } else {
            meta.end_offset
        };
        if range.max_entries == 0 || range.offset < meta.start_offset || range.offset >= eff_max {
            return Ok(Vec::new());
        }

        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        self.read_extent_by_key_bounded(
            fetcher,
            &key,
            stream_id,
            meta.extent_id,
            S3ReadRange {
                max_offset: eff_max,
                ..range
            },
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
}
