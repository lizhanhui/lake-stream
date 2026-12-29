use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::types::{Epoch, ExtentId, Offset, StreamId};

use super::MockFetcher;
use crate::extent::ExtentWriter;
use crate::s3_codec::{
    BlockHandle, Compression, ExtentFlushSnapshot, S3_CHECKSUM_CRC32, S3_EXTENT_FOOTER_MAGIC,
    S3_EXTENT_FOOTER_SIZE, S3_EXTENT_VERSION, S3ExtentFooter, encode_block_into, encode_extent,
    s3_key,
};
use crate::s3_reader::{
    S3ReadCache, S3TimestampLookup, S3TimestampQuery, TAIL_FOOTER_PREFETCH_BYTES,
};
use crate::stream::EvictedExtentMeta;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_extent_cold_read_hydrates_from_single_suffix_get_all_compressions() {
    for comp in [Compression::None, Compression::Zstd, Compression::Lz4] {
        let mut ext = ExtentWriter::with_capacity(ExtentId(7), Offset(100), 64 * 1024, Epoch(1));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_extent_cold_lookup_timestamp_completes_in_one_s3_call() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(4), Offset(10), 64 * 1024, Epoch(1));
    for i in 0..80u64 {
        ext.append_entry(format!("small-ts-{i:03}").as_bytes(), 1, 50_000 + i * 10)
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(14),
            ExtentId(4),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 50_420,
            },
        )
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn warm_footer_read_on_uncached_block_takes_one_s3_call() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(3), Offset(0), 512 * 1024, Epoch(1));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_index_fallback_fetches_exact_missing_index_prefix() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(5), Offset(50), 256 * 1024, Epoch(1));
    for i in 0..200u64 {
        ext.append_entry(format!("idx-overflow-{i:04}").as_bytes(), 1, 5_000 + i * 5)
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(12),
            ExtentId(5),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 1,
            },
        )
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
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 5_000 + 123 * 5,
            },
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
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 1024 * 1024, Epoch(1));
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
    let mut ext = ExtentWriter::with_capacity(ExtentId(2), Offset(100), 64 * 1024, Epoch(1));
    for i in 0..150u64 {
        ext.append_entry(
            format!("small-concurrent-msg-{i:04}").as_bytes(),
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
                            S3TimestampQuery {
                                min_offset: 0,
                                max_offset: 0,
                                target_ts: 100_000 + 75 * 10,
                            },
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_extent_respects_wire_byte_cap_and_coalesced_split() {
    // 10 blocks of ~10 KiB each (~100 KiB > 64 KiB suffix prefetch).
    let mut ext = ExtentWriter::with_capacity(ExtentId(8), Offset(0), 256 * 1024, Epoch(1));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn footer_cache_evicts_by_byte_budget() {
    let mut objects = HashMap::new();
    let mut keys = Vec::new();
    for ext_num in 1..=4u32 {
        let mut ext =
            ExtentWriter::with_capacity(ExtentId(ext_num), Offset(0), 64 * 1024, Epoch(1));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_1mib_records_round_trip_zstd_and_lz4() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 10 * 1024 * 1024, Epoch(0));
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
