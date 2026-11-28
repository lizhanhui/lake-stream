//! S3 cold reader with bounded local LRU cache for evicted extents.
//!
//! Caches:
//! - Parsed S3 extent headers + chunk indices per `(StreamId, ExtentId)`
//! - Decompressed chunk record slices (`Arc<Vec<Bytes>>`) per `(StreamId, ExtentId, chunk_idx)`
//!
//! On cache miss, fetches only the required byte ranges from S3 using HTTP
//! `Range` requests (`S3Client::get_object_range`).

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::Arc;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, StreamId};
use parking_lot::Mutex;

use crate::s3::S3Client;
use crate::s3_codec::{
    DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES, S3_EXTENT_HEADER_SIZE, S3ExtentHeader, chunk_byte_range,
    decode_chunk_index, decode_chunk_records, s3_key,
};
use crate::stream::EvictedExtentMeta;

/// Initial range fetch size for header + chunk index (64 KiB).
/// Covers the 64-byte header plus up to 16,368 chunk index entries (~1M records)
/// in a single S3 range request.
const INITIAL_INDEX_RANGE_BYTES: usize = 64 * 1024;

/// Default maximum number of cached extent headers/indices.
const DEFAULT_MAX_CACHED_HEADERS: usize = 1024;

/// Default maximum number of cached decompressed chunks (~64 records per chunk).
const DEFAULT_MAX_CACHED_CHUNKS: usize = 4096;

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

/// Simple bounded LRU cache backed by `HashMap` + `VecDeque` access order.
struct BoundedLru<K, V> {
    capacity: usize,
    map: HashMap<K, V>,
    order: VecDeque<K>,
}

impl<K: Eq + std::hash::Hash + Clone, V: Clone> BoundedLru<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            map: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn get(&mut self, key: &K) -> Option<V> {
        let val = self.map.get(key)?.clone();
        if let Some(pos) = self.order.iter().position(|k| k == key) {
            self.order.remove(pos);
        }
        self.order.push_back(key.clone());
        Some(val)
    }

    fn insert(&mut self, key: K, value: V) {
        if self.map.contains_key(&key) {
            if let Some(pos) = self.order.iter().position(|k| k == &key) {
                self.order.remove(pos);
            }
            self.order.push_back(key.clone());
            self.map.insert(key, value);
            return;
        }
        while self.map.len() >= self.capacity {
            if let Some(oldest) = self.order.pop_front() {
                self.map.remove(&oldest);
            } else {
                break;
            }
        }
        self.order.push_back(key.clone());
        self.map.insert(key, value);
    }
}

/// Cached S3 extent header + chunk index.
#[derive(Clone)]
struct CachedIndex {
    header: S3ExtentHeader,
    chunk_offsets: Vec<u32>,
}

type HeaderCacheKey = (StreamId, ExtentId);
type ChunkCacheKey = (StreamId, ExtentId, u32);

/// Concurrent bounded LRU read cache for S3 cold reads.
pub struct S3ReadCache {
    headers: Mutex<BoundedLru<HeaderCacheKey, Arc<CachedIndex>>>,
    chunks: Mutex<BoundedLru<ChunkCacheKey, Arc<Vec<Bytes>>>>,
}

impl Default for S3ReadCache {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_CACHED_HEADERS, DEFAULT_MAX_CACHED_CHUNKS)
    }
}

impl S3ReadCache {
    pub fn new(max_headers: usize, max_chunks: usize) -> Self {
        Self {
            headers: Mutex::new(BoundedLru::new(max_headers)),
            chunks: Mutex::new(BoundedLru::new(max_chunks)),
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
    ) -> Result<Vec<Bytes>, StorageError> {
        if count == 0 || offset < meta.start_offset || offset >= meta.end_offset {
            return Ok(Vec::new());
        }

        let key = s3_key(namespace, stream_id, meta.start_offset, meta.end_offset);
        self.read_extent_by_key(fetcher, &key, stream_id, meta.extent_id, offset, count)
            .await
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
    ) -> Result<Vec<Bytes>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }

        // 1. Load header + chunk index (cache-first).
        let maybe_cached = self.headers.lock().get(&(stream_id, extent_id));
        let cached_index = match maybe_cached {
            Some(idx) => idx,
            None => {
                let initial = fetcher
                    .fetch_range(key, 0, INITIAL_INDEX_RANGE_BYTES - 1)
                    .await?;
                let header = S3ExtentHeader::decode(&initial).map_err(|e| {
                    InternalSnafu {
                        message: format!("S3 header decode failed for {key}: {e}"),
                    }
                    .build()
                })?;

                let index_end = header.data_offset();
                let index_buf = if initial.len() >= index_end {
                    initial[S3_EXTENT_HEADER_SIZE..index_end].to_vec()
                } else {
                    fetcher
                        .fetch_range(key, S3_EXTENT_HEADER_SIZE, index_end - 1)
                        .await?
                };
                let chunk_offsets = decode_chunk_index(&header, &index_buf).map_err(|e| {
                    InternalSnafu {
                        message: format!("S3 chunk index decode failed for {key}: {e}"),
                    }
                    .build()
                })?;

                let idx = Arc::new(CachedIndex {
                    header,
                    chunk_offsets,
                });
                self.headers
                    .lock()
                    .insert((stream_id, extent_id), Arc::clone(&idx));
                idx
            }
        };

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

        // 2. Load only the chunks intersecting [start_seq, end_seq_exclusive).
        for chunk_idx in first_chunk..=last_chunk {
            let maybe_chunk = self.chunks.lock().get(&(stream_id, extent_id, chunk_idx));
            let chunk_records = match maybe_chunk {
                Some(recs) => recs,
                None => {
                    let (byte_start, byte_end) =
                        chunk_byte_range(header, &cached_index.chunk_offsets, chunk_idx).map_err(
                            |e| {
                                InternalSnafu {
                                    message: format!("S3 chunk range failed for {key}: {e}"),
                                }
                                .build()
                            },
                        )?;
                    let compressed = if byte_end > byte_start {
                        fetcher.fetch_range(key, byte_start, byte_end - 1).await?
                    } else {
                        Vec::new()
                    };
                    let decoded = decode_chunk_records(
                        header.compression,
                        &compressed,
                        DEFAULT_MAX_CHUNK_DECOMPRESSED_BYTES,
                    )
                    .map_err(|e| {
                        InternalSnafu {
                            message: format!("S3 chunk {chunk_idx} decode failed for {key}: {e}"),
                        }
                        .build()
                    })?;
                    let arc = Arc::new(decoded);
                    self.chunks
                        .lock()
                        .insert((stream_id, extent_id, chunk_idx), Arc::clone(&arc));
                    arc
                }
            };

            let chunk_base_seq = chunk_idx as usize * interval;
            let slice_start = start_seq.saturating_sub(chunk_base_seq);
            let slice_end = (end_seq_exclusive - chunk_base_seq).min(chunk_records.len());
            if slice_start < slice_end {
                results.extend(chunk_records[slice_start..slice_end].iter().cloned());
            }
        }

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::extent::Extent;
    use crate::s3_codec::{Compression, encode_extent};
    use common::types::{Epoch, Offset};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct InMemoryFetcher {
        objects: HashMap<String, Vec<u8>>,
        fetch_count: AtomicUsize,
    }

    impl RangeFetcher for InMemoryFetcher {
        async fn fetch_range(
            &self,
            key: &str,
            start: usize,
            end_inclusive: usize,
        ) -> Result<Vec<u8>, StorageError> {
            self.fetch_count.fetch_add(1, Ordering::Relaxed);
            let data = self.objects.get(key).ok_or_else(|| {
                InternalSnafu {
                    message: format!("key not found: {key}"),
                }
                .build()
            })?;
            if start >= data.len() {
                return Ok(Vec::new());
            }
            let end = (end_inclusive + 1).min(data.len());
            Ok(data[start..end].to_vec())
        }
    }

    #[tokio::test]
    async fn cold_read_range_and_lru_cache_all_compressions() {
        for compression in [Compression::None, Compression::Zstd, Compression::Lz4] {
            let stream_id = StreamId(42);
            let extent_id = ExtentId(7);
            let start_offset = 100u64;
            let ext = Extent::with_capacity(extent_id, Offset(start_offset), 1024 * 1024, Epoch(0));
            for i in 0..150u64 {
                ext.append(Bytes::from(format!("rec-{i}"))).expect("append");
            }
            ext.seal(None);
            let encoded = encode_extent(stream_id, &ext, compression);
            let key = s3_key("ns", stream_id, start_offset, start_offset + 150);

            let mut objects = HashMap::new();
            objects.insert(key, encoded);
            let fetcher = InMemoryFetcher {
                objects,
                fetch_count: AtomicUsize::new(0),
            };
            let cache = S3ReadCache::default();
            let meta = EvictedExtentMeta {
                extent_id,
                start_offset,
                end_offset: start_offset + 150,
            };

            // Read across chunk boundary (chunk 0: seq 0..64, chunk 1: seq 64..128).
            let records = cache
                .read_extent(&fetcher, "ns", stream_id, meta, start_offset + 60, 10)
                .await
                .expect("cold read should succeed");
            assert_eq!(records.len(), 10);
            for (i, rec) in records.iter().enumerate() {
                assert_eq!(rec.as_ref(), format!("rec-{}", 60 + i).as_bytes());
            }
            // 1 range read for header+index + 2 range reads for chunk 0 & chunk 1 = 3 fetches.
            assert_eq!(fetcher.fetch_count.load(Ordering::Relaxed), 3);

            // Second read in the same chunks should hit the LRU cache (0 new fetches).
            let cached_records = cache
                .read_extent(&fetcher, "ns", stream_id, meta, start_offset + 62, 5)
                .await
                .expect("cached cold read should succeed");
            assert_eq!(cached_records.len(), 5);
            assert_eq!(cached_records[0].as_ref(), b"rec-62");
            assert_eq!(fetcher.fetch_count.load(Ordering::Relaxed), 3);

            // Out-of-range read returns empty without errors.
            let empty = cache
                .read_extent(&fetcher, "ns", stream_id, meta, start_offset + 150, 5)
                .await
                .expect("out of range read should return empty");
            assert!(empty.is_empty());
        }
    }
}
