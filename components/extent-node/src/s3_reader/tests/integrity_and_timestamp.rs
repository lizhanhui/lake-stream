use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ExtentId, Offset, StreamId};

use super::MockFetcher;
use crate::extent::ExtentWriter;
use crate::s3_codec::{
    Compression, ExtentFlushSnapshot, S3_EXTENT_FOOTER_SIZE, S3ExtentFooter, encode_extent, s3_key,
};
use crate::s3_reader::{
    RangeFetcher, S3ReadCache, S3ReadRange, S3TimestampLookup, S3TimestampQuery,
    TAIL_FOOTER_PREFETCH_BYTES,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupted_block_or_footer_or_truncated_object_is_rejected() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(2), Offset(0), 64 * 1024, Epoch(0));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn byte_bounded_cache_and_single_flight_dedup_for_footers_and_blocks() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(5), Offset(0), 256 * 1024, Epoch(0));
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
    let mut ext = ExtentWriter::with_capacity(ExtentId(7), Offset(0), 256 * 1024, Epoch(0));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cache_keys_isolate_distinct_s3_keys_and_reject_stream_id_mismatch() {
    let mut ext_a = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
    ext_a
        .append(Bytes::from_static(b"payload-from-key-A"))
        .unwrap();
    ext_a.seal(None);
    let enc_a = encode_extent(StreamId(10), &ext_a, Compression::None);

    let mut ext_b = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
    ext_b
        .append(Bytes::from_static(b"payload-from-key-B"))
        .unwrap();
    ext_b.seal(None);
    let enc_b = encode_extent(StreamId(10), &ext_b, Compression::None);

    let mut ext_other = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 64 * 1024, Epoch(0));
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_lookup_timestamp_shortcuts_gap_skip_duplicates_and_bounds() {
    // Build an extent > 64 KiB with 4 Data Blocks:
    // Block 0: seq 0..30   -> ts = 10_000 ..= 10_140 (duplicate pairs)
    // Block 1: seq 30..60  -> ts = 20_000 ..= 20_140 (gap 10_140 < 15_000 < 20_000!)
    // Block 2: seq 60..90  -> ts = 20_140 (straddles block 1/2 boundary!), 30_000..
    // Block 3: seq 90..120 -> ts = 40_000..
    let mut ext = ExtentWriter::with_capacity(ExtentId(9), Offset(100), 512 * 1024, Epoch(1));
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
        ext.append_entry(&payload, 1, ts).unwrap();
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 9_000,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 99_999,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 15_000,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 20_140,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 159,
                max_offset: 220,
                target_ts: 20_140,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 158,
                target_ts: 20_140,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(21),
            ExtentId(9),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 130,
                target_ts: 15_000,
            },
        )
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variable_stride_and_out_of_order_create_time_s3_reads_and_lookups() {
    // Multi-block S3 extent with variable-stride Kafka-like RecordBatches and
    // out-of-order CreateTime timestamps across blocks.
    let mut ext = ExtentWriter::with_capacity(ExtentId(11), Offset(1000), 128 * 1024, Epoch(1));
    let pad = |tag: &str| format!("{tag}-{}", "x".repeat(400)).into_bytes();
    // Block 0: [1000..1100) ts=5000 (out-of-order high!), [1100..1150) ts=1000
    ext.append_entry(&pad("b0-e0"), 100, 5000).unwrap();
    ext.append_entry(&pad("b0-e1"), 50, 1000).unwrap();
    // Block 1: [1150..1650) ts=2500, [1650..1660) ts=3000
    ext.append_entry(&pad("b1-e0"), 500, 2500).unwrap();
    ext.append_entry(&pad("b1-e1"), 10, 3000).unwrap();
    // Block 2: [1660..101660) ts=4500 (> u16::MAX span!), [101660..101670) ts=6000
    ext.append_entry(&pad("b2-e0"), 100_000, 4500).unwrap();
    ext.append_entry(&pad("b2-e1"), 10, 6000).unwrap();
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
            S3ReadRange {
                offset: 1400,
                max_entries: 10,
                max_offset: 1660,
                max_bytes: 1024 * 1024,
            },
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
            .lookup_timestamp_by_key(
                &fetcher,
                &key,
                StreamId(88),
                ExtentId(11),
                S3TimestampQuery {
                    min_offset: 0,
                    max_offset: 0,
                    target_ts: target,
                },
            )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(88),
            ExtentId(11),
            S3TimestampQuery {
                min_offset: 1100,
                max_offset: 0,
                target_ts: 4000,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(88),
            ExtentId(11),
            S3TimestampQuery {
                min_offset: 1050,
                max_offset: 0,
                target_ts: 4000,
            },
        )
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

/// RB-001 S3 regression: out-of-order `CreateTime` timestamp lookup with block-aligned `min_offset` bounds S3 fetches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s3_out_of_order_create_time_block_aligned_min_offset_bounded_fetches() {
    // RB-001 S3 regression: 10 x 256-byte entries, timestamps [5000, 1000 x7, 3000, 1000],
    // encoded with block_size = 512 -> 5 blocks with anchors [0, 2, 4, 6, 8] and per-block
    // max time_index = [5000, 1000, 1000, 1000, 3000].
    let mut ext = ExtentWriter::with_capacity(ExtentId(12), Offset(0), 16 * 1024, Epoch(1));
    let payload = Bytes::from(vec![b'y'; 240]); // 16 + 240 = 256 bytes/entry
    let timestamps = [
        5000u64, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 3000, 1000,
    ];
    for &ts in &timestamps {
        ext.append_entry(payload.as_ref(), 1, ts).unwrap();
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(89),
            ExtentId(12),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 2500,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(89),
            ExtentId(12),
            S3TimestampQuery {
                min_offset: 2,
                max_offset: 0,
                target_ts: 2500,
            },
        )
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
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(89),
            ExtentId(12),
            S3TimestampQuery {
                min_offset: 0,
                max_offset: 0,
                target_ts: 2500,
            },
        )
        .await
        .unwrap();
    let range_before_mid = fetcher.range_calls.load(Ordering::Relaxed);
    let r_mid = fresh_cache
        .lookup_timestamp_by_key(
            &fetcher,
            &key,
            StreamId(89),
            ExtentId(12),
            S3TimestampQuery {
                min_offset: 1,
                max_offset: 0,
                target_ts: 2500,
            },
        )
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
