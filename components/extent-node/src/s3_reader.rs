//! S3 cold reader with byte-bounded local LRU cache and single-flight miss deduplication.
//!
//! Caches:
//! - Parsed S3 extent headers + chunk indices per `(StreamId, ExtentId)`
//! - Decompressed chunk record slices (`Arc<Vec<Bytes>>`) per `(StreamId, ExtentId, chunk_idx)`
//!   bounded by **both** entry count and total cached payload bytes (`max_cached_bytes`)
//!
//! Concurrent misses on the same chunk coalesce via single-flight notifications,
//! and concurrent S3 fetches/decompressions are bounded by a global semaphore.

use std::collections::HashMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;

use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, Offset, StreamId, StreamRecord};
use lru::LruCache;
use parking_lot::Mutex;
use tokio::sync::{Semaphore, watch};

use crate::s3::S3Client;
use crate::s3_codec::{
    CachedRecord, DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, S3_EXTENT_HEADER_SIZE, S3ExtentHeader,
    chunk_byte_range, decode_chunk_index, decode_chunk_max_timestamps, decode_chunk_records,
    s3_key,
};
use crate::stream::EvictedExtentMeta;

/// Initial range fetch size for header + chunk index (64 KiB).
/// Covers the 64-byte header plus up to 16,368 chunk index entries (~1M records)
/// in a single S3 range request.
const INITIAL_INDEX_RANGE_BYTES: usize = 64 * 1024;

/// Default maximum number of cached extent headers/indices.
const DEFAULT_MAX_CACHED_HEADERS: usize = 1024;

/// Default maximum number of cached decompressed chunks.
const DEFAULT_MAX_CACHED_CHUNKS: usize = 4096;

/// Default byte ceiling for cached decompressed chunks (256 MiB, ISSUE-006).
const DEFAULT_MAX_CACHED_CHUNK_BYTES: usize = 256 * 1024 * 1024;

/// Maximum concurrent in-flight S3 range fetches / decompressions per ExtentNode.
const DEFAULT_MAX_CONCURRENT_S3_FETCHES: usize = 16;

/// Abstract byte-range fetcher so cold reads can be unit-tested without live S3.
pub trait RangeFetcher: Send + Sync {
    fn fetch_range(
        &self,
        key: &str,
        start: usize,
        end_inclusive: usize,
    ) -> impl Future<Output = Result<Vec<u8>, StorageError>> + Send;
}

impl RangeFetcher for S3Client {
    async fn fetch_range(
        &self,
        key: &str,
        start: usize,
        end_inclusive: usize,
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
}

/// Cached S3 extent header + chunk offset & max-timestamp indices.
#[derive(Clone)]
struct CachedIndex {
    header: S3ExtentHeader,
    chunk_offsets: Vec<u32>,
    chunk_max_timestamps: Vec<u64>,
}

type HeaderCacheKey = (StreamId, ExtentId, Arc<str>);
type ChunkCacheKey = (StreamId, ExtentId, Arc<str>, u32);

/// Aggregated resource snapshot for [`S3ReadCache`].
#[derive(Debug, Clone, Copy, Default)]
pub struct S3ReadCacheStats {
    pub cached_headers: usize,
    pub cached_chunks: usize,
    pub cached_bytes: u64,
}

struct ByteBoundedChunkCache {
    lru: LruCache<ChunkCacheKey, (Arc<Vec<CachedRecord>>, usize)>,
    cached_bytes: usize,
    max_bytes: usize,
}

impl ByteBoundedChunkCache {
    fn new(max_chunks: usize, max_bytes: usize) -> Self {
        let cap = NonZeroUsize::new(max_chunks.max(1)).expect("non-zero chunk capacity");
        Self {
            lru: LruCache::new(cap),
            cached_bytes: 0,
            max_bytes,
        }
    }

    fn get(&mut self, key: &ChunkCacheKey) -> Option<Arc<Vec<CachedRecord>>> {
        self.lru.get(key).map(|(recs, _)| Arc::clone(recs))
    }

    fn insert(&mut self, key: ChunkCacheKey, recs: Arc<Vec<CachedRecord>>, entry_bytes: usize) {
        // Never exceed the byte budget even if a single giant chunk is larger than `max_bytes`.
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
        if let Some((_, (_, evicted_bytes))) = self.lru.push(key, (recs, entry_bytes)) {
            self.cached_bytes = self.cached_bytes.saturating_sub(evicted_bytes);
        }
        self.cached_bytes = self.cached_bytes.saturating_add(entry_bytes);
    }
}

/// Result of a cold S3 extent timestamp lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3TimestampLookup {
    /// Found the earliest visible record in the extent with `timestamp_ms >= target_ts`.
    Found { offset: Offset, timestamp_ms: u64 },
    /// No visible record satisfied `target_ts`; carries the resolved exclusive upper
    /// bound (`min(header.end_offset, max_offset)` when `max_offset > 0`, else
    /// `header.end_offset`).
    NotFound { end_offset: Offset },
}

/// Concurrent O(1) byte-bounded LRU read cache for S3 cold reads with single-flight dedup.
pub struct S3ReadCache {
    headers: Mutex<LruCache<HeaderCacheKey, Arc<CachedIndex>>>,
    chunks: Mutex<ByteBoundedChunkCache>,
    in_flight_chunks: Mutex<HashMap<ChunkCacheKey, watch::Receiver<bool>>>,
    fetch_sem: Arc<Semaphore>,
}

impl S3ReadCache {
    /// Snapshot cached header/chunk counts and exact cached payload bytes.
    pub fn stats(&self) -> S3ReadCacheStats {
        let cached_headers = self.headers.lock().len();
        let chunks = self.chunks.lock();
        S3ReadCacheStats {
            cached_headers,
            cached_chunks: chunks.lru.len(),
            cached_bytes: chunks.cached_bytes as u64,
        }
    }
}

impl Default for S3ReadCache {
    fn default() -> Self {
        Self::with_limits(
            DEFAULT_MAX_CACHED_HEADERS,
            DEFAULT_MAX_CACHED_CHUNKS,
            DEFAULT_MAX_CACHED_CHUNK_BYTES,
            DEFAULT_MAX_CONCURRENT_S3_FETCHES,
        )
    }
}

impl S3ReadCache {
    pub fn new(max_headers: usize, max_chunks: usize) -> Self {
        Self::with_limits(
            max_headers,
            max_chunks,
            DEFAULT_MAX_CACHED_CHUNK_BYTES,
            DEFAULT_MAX_CONCURRENT_S3_FETCHES,
        )
    }

    pub fn with_limits(
        max_headers: usize,
        max_chunks: usize,
        max_cached_bytes: usize,
        max_concurrent_fetches: usize,
    ) -> Self {
        let header_cap = NonZeroUsize::new(max_headers.max(1)).expect("non-zero header capacity");
        Self {
            headers: Mutex::new(LruCache::new(header_cap)),
            chunks: Mutex::new(ByteBoundedChunkCache::new(max_chunks, max_cached_bytes)),
            in_flight_chunks: Mutex::new(HashMap::new()),
            fetch_sem: Arc::new(Semaphore::new(max_concurrent_fetches.max(1))),
        }
    }

    /// Read up to `count` records starting at logical `offset` from an evicted
    /// S3 extent using range requests and the local LRU cache.
    pub async fn read_extent<F: RangeFetcher>(
        &self,
        fetcher: &F,
        namespace: &str,
        stream_id: StreamId,
        meta: EvictedExtentMeta,
        offset: u64,
        count: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if count == 0 || offset < meta.start_offset || offset >= meta.end_offset {
            return Ok(Vec::new());
        }

        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        self.read_extent_by_key(fetcher, &key, stream_id, meta.extent_id, offset, count)
            .await
    }

    /// Load and cache the header + chunk offset index + chunk max-timestamp index.
    async fn load_index<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &Arc<str>,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Arc<CachedIndex>, StorageError> {
        let header_key = (stream_id, extent_id, Arc::clone(key));
        if let Some(idx) = self.headers.lock().get(&header_key).cloned() {
            return Ok(idx);
        }

        let _permit = self.fetch_sem.acquire().await.map_err(|_| {
            InternalSnafu {
                message: "S3 read concurrency semaphore closed",
            }
            .build()
        })?;
        let initial = fetcher
            .fetch_range(key, 0, INITIAL_INDEX_RANGE_BYTES - 1)
            .await?;
        let header = S3ExtentHeader::decode(&initial).map_err(|e| {
            InternalSnafu {
                message: format!("S3 header decode failed for {key}: {e}"),
            }
            .build()
        })?;
        if header.stream_id != stream_id.0 as u64 {
            return Err(InternalSnafu {
                message: format!(
                    "S3 header stream_id mismatch for {key}: expected {}, found {}",
                    stream_id.0, header.stream_id
                ),
            }
            .build());
        }

        let indices_end = header.data_offset();
        let indices_buf = if initial.len() >= indices_end {
            initial[S3_EXTENT_HEADER_SIZE..indices_end].to_vec()
        } else {
            fetcher
                .fetch_range(key, S3_EXTENT_HEADER_SIZE, indices_end - 1)
                .await?
        };
        let offset_index_len = header.chunk_count as usize * 4;
        let chunk_offsets = decode_chunk_index(&header, &indices_buf).map_err(|e| {
            InternalSnafu {
                message: format!("S3 chunk index decode failed for {key}: {e}"),
            }
            .build()
        })?;
        let chunk_max_timestamps =
            decode_chunk_max_timestamps(&header, &indices_buf[offset_index_len..]).map_err(
                |e| {
                    InternalSnafu {
                        message: format!("S3 chunk timestamp index decode failed for {key}: {e}"),
                    }
                    .build()
                },
            )?;

        let idx = Arc::new(CachedIndex {
            header,
            chunk_offsets,
            chunk_max_timestamps,
        });
        self.headers.lock().put(header_key, Arc::clone(&idx));
        Ok(idx)
    }

    /// Load a single chunk via cache, single-flight coalescing, and bounded concurrency.
    async fn load_chunk<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &Arc<str>,
        stream_id: StreamId,
        extent_id: ExtentId,
        cached_index: &CachedIndex,
        chunk_idx: u32,
    ) -> Result<Arc<Vec<CachedRecord>>, StorageError> {
        let cache_key = (stream_id, extent_id, Arc::clone(key), chunk_idx);

        loop {
            if let Some(recs) = self.chunks.lock().get(&cache_key) {
                return Ok(recs);
            }

            // Single-flight: either join an existing leader fetching this chunk,
            // or become the leader for `cache_key`.
            //
            // Uses `tokio::sync::watch<bool>` instead of `Notify::notify_waiters`
            // so a follower can never miss completion/cancellation that happens
            // between releasing `in_flight_chunks` and polling the wait future
            // (OPEN-002).
            let leader_tx = {
                let mut inflight = self.in_flight_chunks.lock();
                if let Some(recs) = self.chunks.lock().get(&cache_key) {
                    return Ok(recs);
                }
                if let Some(existing_rx) = inflight.get(&cache_key) {
                    Err(existing_rx.clone())
                } else {
                    let (tx, rx) = watch::channel(false);
                    inflight.insert(cache_key.clone(), rx);
                    Ok(tx)
                }
            };

            let tx = match leader_tx {
                Ok(tx) => tx,
                Err(mut rx) => {
                    // Resolves immediately if leader already signaled `true` or
                    // dropped `tx` before this await was polled.
                    let _ = rx.wait_for(|done| *done).await;
                    continue;
                }
            };

            // Leader path: ensure in-flight entry is always removed and waiters
            // signaled on success, error, or task cancellation.
            struct SingleFlightGuard<'a> {
                map: &'a Mutex<HashMap<ChunkCacheKey, watch::Receiver<bool>>>,
                key: ChunkCacheKey,
                tx: watch::Sender<bool>,
            }
            impl Drop for SingleFlightGuard<'_> {
                fn drop(&mut self) {
                    self.map.lock().remove(&self.key);
                    let _ = self.tx.send(true);
                }
            }
            let _sf_guard = SingleFlightGuard {
                map: &self.in_flight_chunks,
                key: cache_key.clone(),
                tx,
            };

            let _permit = self.fetch_sem.acquire().await.map_err(|_| {
                InternalSnafu {
                    message: "S3 read concurrency semaphore closed",
                }
                .build()
            })?;

            let header = &cached_index.header;
            if !header.has_chunk_crc32() {
                return Err(InternalSnafu {
                    message: format!(
                        "S3 extent {key} is missing required per-chunk CRC32 header flag (flags=0x{:04x})",
                        header.flags
                    ),
                }
                .build());
            }
            let (byte_start, byte_end) =
                chunk_byte_range(header, &cached_index.chunk_offsets, chunk_idx).map_err(|e| {
                    InternalSnafu {
                        message: format!("S3 chunk range failed for {key}: {e}"),
                    }
                    .build()
                })?;
            let compressed = if byte_end > byte_start {
                fetcher.fetch_range(key, byte_start, byte_end - 1).await?
            } else {
                Vec::new()
            };
            let decoded = decode_chunk_records(
                header.compression,
                &compressed,
                DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
                true,
            )
            .map_err(|e| {
                InternalSnafu {
                    message: format!("S3 chunk {chunk_idx} decode failed for {key}: {e}"),
                }
                .build()
            })?;

            let entry_bytes: usize = decoded.iter().map(|r| 8 + r.payload.len()).sum();
            let arc = Arc::new(decoded);
            self.chunks
                .lock()
                .insert(cache_key, Arc::clone(&arc), entry_bytes);
            return Ok(arc);
        }
    }

    /// Statelessly read up to `count` records starting at logical `offset` from an
    /// S3 object identified by its explicit `s3_key`, using range requests and the
    /// local LRU cache. Does not require the stream or extent to exist in memory.
    pub async fn read_extent_by_key<F: RangeFetcher>(
        &self,
        fetcher: &F,
        key: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: u64,
        count: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }

        let key_arc: Arc<str> = Arc::from(key);
        let cached_index = self
            .load_index(fetcher, &key_arc, stream_id, extent_id)
            .await?;

        let header = &cached_index.header;
        if header.record_count == 0
            || header.index_interval == 0
            || offset < header.start_offset
            || offset >= header.end_offset
        {
            return Ok(Vec::new());
        }

        let start_seq = (offset - header.start_offset) as usize;
        if start_seq >= header.record_count as usize {
            return Ok(Vec::new());
        }
        let end_seq_exclusive =
            (start_seq.saturating_add(count as usize)).min(header.record_count as usize);

        let interval = header.index_interval as usize;
        let first_chunk = (start_seq / interval) as u32;
        let last_chunk = ((end_seq_exclusive - 1) / interval) as u32;

        let mut results = Vec::with_capacity(end_seq_exclusive - start_seq);

        for chunk_idx in first_chunk..=last_chunk {
            let chunk_records = self
                .load_chunk(
                    fetcher,
                    &key_arc,
                    stream_id,
                    extent_id,
                    &cached_index,
                    chunk_idx,
                )
                .await?;

            let chunk_base_seq = chunk_idx as usize * interval;
            let slice_start = start_seq.saturating_sub(chunk_base_seq);
            let slice_end = (end_seq_exclusive - chunk_base_seq).min(chunk_records.len());
            if slice_start < slice_end {
                for (i, rec) in chunk_records[slice_start..slice_end].iter().enumerate() {
                    results.push(StreamRecord {
                        offset: Offset(
                            header.start_offset + (chunk_base_seq + slice_start + i) as u64,
                        ),
                        timestamp_ms: rec.timestamp_ms,
                        payload: rec.payload.clone(),
                    });
                }
            }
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
    /// Performs 0 data-chunk fetches when `target_ts <= header.min_timestamp_ms`
    /// (with `min_offset <= start_offset`) or `target_ts > header.max_timestamp_ms`,
    /// and at most 1 chunk fetch otherwise (warming `S3ReadCache` for the follow-up `Read`).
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
        let cached_index = self
            .load_index(fetcher, &key_arc, stream_id, extent_id)
            .await?;
        let header = &cached_index.header;

        let effective_end = if max_offset > 0 {
            header.end_offset.min(max_offset)
        } else {
            header.end_offset
        };
        let not_found = S3TimestampLookup::NotFound {
            end_offset: Offset(effective_end),
        };
        let lo_offset = header.start_offset.max(min_offset);
        if header.record_count == 0 || header.index_interval == 0 || lo_offset >= effective_end {
            return Ok(not_found);
        }

        // O(1) upper-bound rejection without touching any data chunk.
        if target_ts > header.max_timestamp_ms {
            return Ok(not_found);
        }

        // O(1) zero-chunk-fetch shortcut when the very first record satisfies `target_ts`.
        if lo_offset == header.start_offset && target_ts <= header.min_timestamp_ms {
            return Ok(S3TimestampLookup::Found {
                offset: Offset(header.start_offset),
                timestamp_ms: header.min_timestamp_ms,
            });
        }

        let lo_seq = (lo_offset - header.start_offset) as usize;
        let hi_seq =
            ((effective_end - header.start_offset) as usize).min(header.record_count as usize);
        if lo_seq >= hi_seq {
            return Ok(not_found);
        }

        let interval = header.index_interval as usize;
        let first_chunk = lo_seq / interval;
        let last_chunk = (hi_seq - 1) / interval;
        if last_chunk >= cached_index.chunk_max_timestamps.len() {
            return Ok(not_found);
        }

        // Binary-search chunk max timestamps over [first_chunk..=last_chunk].
        let ts_slice = &cached_index.chunk_max_timestamps[first_chunk..=last_chunk];
        let rel_chunk = ts_slice.partition_point(|&chunk_max| chunk_max < target_ts);
        if rel_chunk >= ts_slice.len() {
            return Ok(not_found);
        }
        let target_chunk = (first_chunk + rel_chunk) as u32;

        // Fetch only the single target chunk (warms S3ReadCache for immediate Read).
        let chunk_records = self
            .load_chunk(
                fetcher,
                &key_arc,
                stream_id,
                extent_id,
                &cached_index,
                target_chunk,
            )
            .await?;

        let chunk_base_seq = target_chunk as usize * interval;
        let slice_start = lo_seq.saturating_sub(chunk_base_seq);
        let slice_end = hi_seq
            .saturating_sub(chunk_base_seq)
            .min(chunk_records.len());
        if slice_start >= slice_end {
            return Ok(not_found);
        }
        let visible = &chunk_records[slice_start..slice_end];
        let pos = visible.partition_point(|r| r.timestamp_ms < target_ts);
        if pos >= visible.len() {
            return Ok(not_found);
        }
        let matched_seq = chunk_base_seq + slice_start + pos;
        Ok(S3TimestampLookup::Found {
            offset: Offset(header.start_offset + matched_seq as u64),
            timestamp_ms: visible[pos].timestamp_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extent::Extent;
    use crate::s3_codec::{Compression, encode_extent};
    use bytes::Bytes;
    use common::types::{Epoch, Offset};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MockFetcher {
        objects: HashMap<String, Vec<u8>>,
        calls: AtomicUsize,
        delay_ms: u64,
    }

    impl RangeFetcher for MockFetcher {
        async fn fetch_range(
            &self,
            key: &str,
            start: usize,
            end_inclusive: usize,
        ) -> Result<Vec<u8>, StorageError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(self.delay_ms)).await;
            }
            let data = self.objects.get(key).ok_or_else(|| {
                InternalSnafu {
                    message: format!("missing object {key}"),
                }
                .build()
            })?;
            if start >= data.len() {
                return Ok(Vec::new());
            }
            let end = end_inclusive.min(data.len() - 1);
            Ok(data[start..=end].to_vec())
        }
    }

    #[tokio::test]
    async fn cold_read_range_and_lru_cache_all_compressions() {
        for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let ext = Extent::with_capacity(ExtentId(7), Offset(100), 64 * 1024, Epoch(1));
            for i in 0..150u32 {
                ext.append(Bytes::from(format!("cold-msg-{i:04}"))).unwrap();
            }
            ext.seal(None);
            let encoded = encode_extent(StreamId(3), &ext, comp);
            let key = s3_key("ns", StreamId(3), 100, 250);

            let mut objects = HashMap::new();
            objects.insert(key, encoded);
            let fetcher = MockFetcher {
                objects,
                calls: AtomicUsize::new(0),
                delay_ms: 0,
            };
            let cache = S3ReadCache::default();
            let meta = EvictedExtentMeta {
                extent_id: ExtentId(7),
                start_offset: 100,
                end_offset: 250,
                min_timestamp_ms: 0,
                max_timestamp_ms: 0,
            };

            // Read across chunk boundary (chunk 0 ends at seq 63 -> offset 163; chunk 1 starts at 164).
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
            // 1 initial header+index fetch + 2 chunk range fetches = 3 calls.
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 3);

            // Second read over the same range should hit both header and chunk LRU caches (0 new S3 calls).
            let msgs_cached = cache
                .read_extent(&fetcher, "ns", StreamId(3), meta, 162, 5)
                .await
                .unwrap();
            assert_eq!(msgs_cached.len(), 5);
            assert_eq!(msgs_cached[0].payload.as_ref(), b"cold-msg-0062");
            assert_eq!(fetcher.calls.load(Ordering::Relaxed), 3);
        }
    }

    #[tokio::test]
    async fn large_1mib_records_round_trip_zstd_and_lz4() {
        // Regression test for ISSUE-005: 64 x 1 MiB payloads (+ 256 B length prefixes
        // > 64 MiB) must dynamically shrink index_interval so chunks stay readable
        // under both Zstd and Lz4 after eviction.
        let ext = Extent::with_capacity(ExtentId(1), Offset(0), 70 * 1024 * 1024, Epoch(0));
        let one_mib = Bytes::from(vec![0xABu8; 1024 * 1024]);
        for _ in 0..64 {
            ext.append(one_mib.clone()).unwrap();
        }
        ext.seal(None);

        for comp in [Compression::Zstd, Compression::Lz4] {
            let encoded = encode_extent(StreamId(9), &ext, comp);
            let header = S3ExtentHeader::decode(&encoded).unwrap();
            assert!(
                header.index_interval < 64,
                "index_interval must shrink below 64 for 1 MiB records (got {})",
                header.index_interval
            );
            let key = s3_key("ns", StreamId(9), 0, 64);
            let mut objects = HashMap::new();
            objects.insert(key.clone(), encoded);
            let fetcher = MockFetcher {
                objects,
                calls: AtomicUsize::new(0),
                delay_ms: 0,
            };
            let cache = S3ReadCache::default();
            let msgs = cache
                .read_extent_by_key(&fetcher, &key, StreamId(9), ExtentId(1), 0, 64)
                .await
                .expect("64 x 1 MiB records must decode cleanly on cold read");
            assert_eq!(msgs.len(), 64);
            assert_eq!(msgs[0].payload.len(), 1024 * 1024);
            assert_eq!(msgs[63].payload.len(), 1024 * 1024);
        }
    }

    #[tokio::test]
    async fn corrupted_stored_chunk_is_rejected_by_per_chunk_crc32() {
        // Regression test for ISSUE-011: flipping 1 bit inside a stored chunk must
        // fail per-chunk CRC32 verification on range read rather than returning corrupt data.
        let ext = Extent::with_capacity(ExtentId(2), Offset(0), 64 * 1024, Epoch(0));
        for i in 0..10u32 {
            ext.append(Bytes::from(format!("integrity-rec-{i}")))
                .unwrap();
        }
        ext.seal(None);
        let mut encoded = encode_extent(StreamId(4), &ext, Compression::None);
        // Flip a bit in the payload of chunk 0 (last byte of the object).
        let last = encoded.len() - 1;
        encoded[last] ^= 0x01;

        let key = s3_key("ns", StreamId(4), 0, 10);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher {
            objects,
            calls: AtomicUsize::new(0),
            delay_ms: 0,
        };
        let cache = S3ReadCache::default();
        let err = cache
            .read_extent_by_key(&fetcher, &key, StreamId(4), ExtentId(2), 0, 10)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("CRC32 mismatch"),
            "expected CRC32 mismatch error, got: {err}"
        );

        // Also verify an object missing S3_FLAG_CHUNK_CRC32 (e.g. corrupted flags)
        // is rejected rather than bypassing per-chunk CRC32 validation.
        let mut unflagged = encode_extent(StreamId(4), &ext, Compression::None);
        // Header flags live at bytes 6..8 (u16 BE) — clear them to 0.
        unflagged[6] = 0;
        unflagged[7] = 0;
        let key2 = s3_key("ns", StreamId(4), 0, 10);
        let mut objects2 = HashMap::new();
        objects2.insert(key2.clone(), unflagged);
        let fetcher2 = MockFetcher {
            objects: objects2,
            calls: AtomicUsize::new(0),
            delay_ms: 0,
        };
        let err2 = cache
            .read_extent_by_key(&fetcher2, &key2, StreamId(4), ExtentId(3), 0, 10)
            .await
            .unwrap_err();
        assert!(
            err2.to_string()
                .contains("missing required per-chunk CRC32"),
            "expected missing CRC32 flag error, got: {err2}"
        );
    }

    #[tokio::test]
    async fn byte_bounded_cache_and_single_flight_dedup() {
        // Regression test for ISSUE-006:
        // 1. Byte budget evicts old chunks so cached_bytes never exceeds max_cached_bytes.
        // 2. Concurrent misses for the same chunk issue only 1 S3 range fetch.
        let ext = Extent::with_capacity(ExtentId(5), Offset(0), 256 * 1024, Epoch(0));
        let payload = Bytes::from(vec![b'X'; 512]);
        for _ in 0..192 {
            // 3 chunks of 64 x 512B = 32 KiB each.
            ext.append(payload.clone()).unwrap();
        }
        ext.seal(None);
        let encoded = encode_extent(StreamId(6), &ext, Compression::None);
        let key = s3_key("ns", StreamId(6), 0, 192);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = Arc::new(MockFetcher {
            objects,
            calls: AtomicUsize::new(0),
            delay_ms: 20,
        });

        // Cap cache at 48 KiB -> fits at most 1 x 32 KiB chunk at a time.
        let cache = Arc::new(S3ReadCache::with_limits(16, 4096, 48 * 1024, 4));
        // Warm header + chunk 0 concurrently from 8 tasks -> single-flight coalesces chunk 0 fetch!
        // First warm header so all 8 tasks race cleanly on chunk 0.
        let _ = cache
            .read_extent_by_key(fetcher.as_ref(), &key, StreamId(6), ExtentId(5), 64, 1)
            .await
            .unwrap();
        let calls_before = fetcher.calls.load(Ordering::Relaxed);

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
            fetcher.calls.load(Ordering::Relaxed) - calls_before,
            1,
            "8 concurrent misses on chunk 0 must coalesce into 1 S3 range fetch"
        );
        assert!(
            cache.stats().cached_bytes <= 48 * 1024,
            "cached_bytes {} must stay within 48 KiB budget",
            cache.stats().cached_bytes
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn single_flight_no_lost_wakeup_on_success_failure_and_cancellation() {
        // Regression test for OPEN-002:
        // Multi-threaded timeout-bounded test verifying followers never hang on
        // a lost wakeup across (1) rapid leader completion, (2) leader error,
        // and (3) leader task cancellation mid-fetch.
        use std::sync::atomic::AtomicBool;

        let ext = Extent::with_capacity(ExtentId(7), Offset(0), 64 * 1024, Epoch(0));
        for i in 0..10u32 {
            ext.append(Bytes::from(format!("sf-rec-{i}"))).unwrap();
        }
        ext.seal(None);
        let encoded = encode_extent(StreamId(8), &ext, Compression::None);
        let key = s3_key("ns", StreamId(8), 0, 10);

        struct ControllableFetcher {
            data: Vec<u8>,
            fail_chunk: AtomicBool,
            block_first_chunk: AtomicBool,
            first_chunk_started: tokio::sync::Notify,
            calls: AtomicUsize,
        }
        impl RangeFetcher for ControllableFetcher {
            async fn fetch_range(
                &self,
                _key: &str,
                start: usize,
                end: usize,
            ) -> Result<Vec<u8>, StorageError> {
                self.calls.fetch_add(1, Ordering::Relaxed);
                // Chunk fetches start after the 64-byte header (start > 0).
                if start > 0 {
                    if self.fail_chunk.load(Ordering::Acquire) {
                        return Err(InternalSnafu {
                            message: "injected S3 chunk fetch failure",
                        }
                        .build());
                    }
                    if self.block_first_chunk.swap(false, Ordering::AcqRel) {
                        self.first_chunk_started.notify_one();
                        tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                    }
                }
                let e = (end + 1).min(self.data.len());
                Ok(self.data[start..e].to_vec())
            }
        }

        // 1. Rapid multi-threaded completion across 50 fresh caches (0 delay -> hammers
        //    the lock-release / await-registration window).
        for round in 0..50u32 {
            let cache = Arc::new(S3ReadCache::default());
            let fetcher = Arc::new(ControllableFetcher {
                data: encoded.clone(),
                fail_chunk: AtomicBool::new(false),
                block_first_chunk: AtomicBool::new(false),
                first_chunk_started: tokio::sync::Notify::new(),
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
                fail_chunk: AtomicBool::new(true),
                block_first_chunk: AtomicBool::new(false),
                first_chunk_started: tokio::sync::Notify::new(),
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

        // 3. Leader task cancellation mid-fetch wakes follower, which succeeds as new leader.
        {
            let cache = Arc::new(S3ReadCache::default());
            let fetcher = Arc::new(ControllableFetcher {
                data: encoded.clone(),
                fail_chunk: AtomicBool::new(false),
                block_first_chunk: AtomicBool::new(true),
                first_chunk_started: tokio::sync::Notify::new(),
                calls: AtomicUsize::new(0),
            });

            let c1 = Arc::clone(&cache);
            let f1 = Arc::clone(&fetcher);
            let k1 = key.clone();
            let leader = tokio::spawn(async move {
                c1.read_extent_by_key(f1.as_ref(), &k1, StreamId(8), ExtentId(7), 0, 10)
                    .await
            });
            // Wait until leader has entered the blocked chunk fetch.
            tokio::time::timeout(
                std::time::Duration::from_secs(3),
                fetcher.first_chunk_started.notified(),
            )
            .await
            .expect("leader should start blocked chunk fetch");

            // Spawn follower that joins the leader's in-flight watch receiver.
            let c2 = Arc::clone(&cache);
            let f2 = Arc::clone(&fetcher);
            let k2 = key.clone();
            let follower = tokio::spawn(async move {
                c2.read_extent_by_key(f2.as_ref(), &k2, StreamId(8), ExtentId(7), 0, 10)
                    .await
            });
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;

            // Cancel leader mid-fetch! SingleFlightGuard::drop must signal the watch channel.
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
        // Regression test for blocking.md #8:
        // 1. S3ReadCache keys include s3_key so reading two distinct objects under
        //    the same (stream_id, extent_id) never collides/poisons cache.
        // 2. An object whose header.stream_id does not match requested stream_id is
        //    rejected and not cached.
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
        let fetcher = MockFetcher {
            objects,
            calls: AtomicUsize::new(0),
            delay_ms: 0,
        };

        let cache = S3ReadCache::default();
        let ra = cache
            .read_extent_by_key(&fetcher, &key_a, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap();
        assert_eq!(ra[0].payload.as_ref(), b"payload-from-key-A");

        // Same (StreamId(10), ExtentId(1)), different s3_key -> must NOT return cached key_a!
        let rb = cache
            .read_extent_by_key(&fetcher, &key_b, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap();
        assert_eq!(rb[0].payload.as_ref(), b"payload-from-key-B");

        // Object whose header.stream_id == 99 read as StreamId(10) -> must fail!
        let err = cache
            .read_extent_by_key(&fetcher, &key_other, StreamId(10), ExtentId(1), 0, 1)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("stream_id mismatch"),
            "expected stream_id mismatch error, got: {err}"
        );
    }

    #[tokio::test]
    async fn cold_lookup_timestamp_zero_chunk_shortcut_and_single_chunk_warm_cache() {
        let ext = Extent::with_capacity(ExtentId(9), Offset(100), 256 * 1024, Epoch(1));
        for i in 0..150u64 {
            // Chunk 0: seq 0..64, ts = 10_000 + (i / 2) * 10 (includes duplicate timestamps)
            // Chunk 1: seq 64..128
            // Chunk 2: seq 128..150
            let ts = 10_000 + (i / 2) * 10;
            ext.append_with_timestamp(Bytes::from(format!("rec-{i:03}")), ts)
                .unwrap();
        }
        ext.seal(None);

        let encoded = encode_extent(StreamId(21), &ext, Compression::Zstd);
        let key = s3_key("ns", StreamId(21), 100, 250);
        let mut objects = HashMap::new();
        objects.insert(key.clone(), encoded);
        let fetcher = MockFetcher {
            objects,
            calls: AtomicUsize::new(0),
            delay_ms: 0,
        };
        let cache = S3ReadCache::default();

        // 1. target_ts <= min_timestamp_ms: 1 header+index fetch, 0 data-chunk fetches!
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

        // 2. target_ts > max_timestamp_ms with max_offset=0: 0 additional S3 fetches
        //    and returns header.end_offset (250) rather than 0 (`MINOR-3`).
        let res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 99_999)
            .await
            .unwrap();
        assert_eq!(
            res,
            S3TimestampLookup::NotFound {
                end_offset: Offset(250),
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 1);

        // 3. target_ts inside chunk 1 (seq 70 & 71 both have ts = 10_000 + 35*10 = 10_350):
        //    fetches ONLY chunk 1 (+1 S3 call) and returns the FIRST offset (170).
        let res = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 0, 0, 10_350)
            .await
            .unwrap();
        assert_eq!(
            res,
            S3TimestampLookup::Found {
                offset: Offset(170),
                timestamp_ms: 10_350,
            }
        );
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);

        // 4. Immediate follow-up Read at offset 170 hits the warm chunk cache (0 new S3 calls!).
        let recs = cache
            .read_extent_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 170, 2)
            .await
            .unwrap();
        assert_eq!(fetcher.calls.load(Ordering::Relaxed), 2);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].offset, Offset(170));
        assert_eq!(recs[0].timestamp_ms, 10_350);
        assert_eq!(recs[0].payload.as_ref(), b"rec-070");
        assert_eq!(recs[1].offset, Offset(171));
        assert_eq!(recs[1].timestamp_ms, 10_350);

        // 5. Respect min_offset (trim_offset) clamping inside chunk 1.
        let trimmed = cache
            .lookup_timestamp_by_key(&fetcher, &key, StreamId(21), ExtentId(9), 171, 250, 10_350)
            .await
            .unwrap();
        assert_eq!(
            trimmed,
            S3TimestampLookup::Found {
                offset: Offset(171),
                timestamp_ms: 10_350,
            }
        );
    }
}
