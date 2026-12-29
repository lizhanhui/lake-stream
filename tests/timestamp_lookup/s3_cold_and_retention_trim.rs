//! Integration tests for S3 cold timestamp lookup after eviction/replica
//! replacement and retention GC trimming all sealed history (`ISSUE-1`).

use std::time::Duration;

use bytes::Bytes;
use client::{
    ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, LookupTimestampOutcome,
    LookupTimestampRequest, StreamClient,
};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{
    Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, TimestampLookupResult,
};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::{s3_test_config, s3_test_endpoint_and_region, wait_for_flushed_count};
use crate::support;

/// Cold S3 timestamp lookup test (Kafka `ListOffsets` + MQTT idle-stream 1-RTT fast path):
/// - Appends >150 records across multiple 64-record S3 chunks and multiple extents.
/// - Flushes sealed extents to S3 and evicts them from RAM (even stops original EN and
///   starts a fresh replacement EN!).
/// - Verifies:
///   1. Historical timestamp lookup resolves exact offset via stateless S3 v4 SST
///      (`min_timestamp_ms` / `max_timestamp_ms` footer + `TimeIndexBlock` sparse index),
///      followed by `ClusterClient::read` verifying exact `(offset, timestamp_ms, payload)`.
///   2. Exact SM shortcut (`target_ts <= extent.min_timestamp_ms`) returns immediately.
///   3. MQTT idle-stream lookup (`target_ts > evicted_max_ts`) resolves on Primary without S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn s3_cold_timestamp_lookup_after_eviction_and_replica_replacement() {
    support::init_logging("warn");

    let (bucket, namespace, path_style) = s3_test_config();
    let (s3_endpoint, s3_region) = s3_test_endpoint_and_region();
    let probe_cfg = common::config::ObjectStorageConfig {
        s3_bucket: bucket.clone(),
        s3_endpoint: s3_endpoint.clone(),
        s3_region: s3_region.clone(),
        s3_namespace: namespace.clone(),
        s3_compression: "zstd".into(),
        s3_path_style: path_style,
        ..Default::default()
    };
    let s3 = S3Client::new(&probe_cfg).await.expect("S3Client init");

    // Probe S3 connectivity; skip gracefully if local S3 (Silo/MinIO) is not running.
    if s3
        .upload(&format!("{namespace}/_probe"), Bytes::from_static(b"ok"))
        .await
        .is_err()
    {
        eprintln!("skipping S3 cold timestamp lookup test: S3 endpoint unreachable");
        return;
    }
    let _ = s3.delete_object(&format!("{namespace}/_probe")).await;

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let make_s3_en = |node_id: &str| {
        ExtentNode::start(ExtentNodeConfig {
            node_id: node_id.to_string(),
            bind_ip: "127.0.0.1".into(),
            port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 500,
            object_storage: common::config::ObjectStorageConfig {
                s3_bucket: bucket.clone(),
                s3_endpoint: s3_endpoint.clone(),
                s3_region: s3_region.clone(),
                s3_namespace: namespace.clone(),
                s3_compression: "zstd".into(),
                s3_path_style: path_style,
                ..Default::default()
            },
            flushed_cache_ttl_secs: 1,
            ..Default::default()
        })
    };

    let en1 = make_s3_en("ts-s3-en1").await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // Small capacity (64 KiB) with cache=1 so autonomous rollover + S3 flush + eviction happen fast.
    let stream_id = cluster
        .create_stream(
            "kafka-cold-s3-timestamps",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                cache: 1,
                min_capacity: 64 * 1024,
                max_capacity: 64 * 1024,
                scale_factor: 1,
                enable_extent_pool: false,
            },
        )
        .await
        .unwrap();

    // Write 140 records (3 S3 chunks: [0..64), [64..128), [128..140)) with spaced timestamps.
    let mut ts_by_offset: Vec<u64> = Vec::with_capacity(140);
    for i in 0..140u64 {
        let r = cluster
            .append(stream_id, Bytes::from(format!("cold-ts-rec-{i:04}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
        ts_by_offset.push(r.timestamp_ms);
        if i % 20 == 19 {
            sleep(Duration::from_millis(12)).await;
        }
    }

    // Seal epoch 1 so the 140-record extent flushes to S3.
    let (ep2, _) = sm_client.seal(stream_id, Epoch(1)).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    assert!(
        wait_for_flushed_count(&sm_client, stream_id, 1, Duration::from_secs(15)).await,
        "sealed extent must flush to S3"
    );

    // Wait >1s for `flushed_cache_ttl_secs = 1` to evict the flushed extent from EN1 RAM.
    sleep(Duration::from_millis(1_500)).await;

    // 1. MQTT idle-stream lookup (`target_ts > max_ts`) on Primary after flush + TTL eviction:
    //    must resolve tail Offset(140), matched_timestamp_ms = None!
    let idle_tail = cluster
        .lookup_timestamp(stream_id, *ts_by_offset.last().unwrap() + 10_000)
        .await
        .unwrap();
    assert_eq!(
        idle_tail,
        TimestampLookupResult {
            offset: Offset(140),
            matched_timestamp_ms: None,
        }
    );

    // 2. Replace original EN1 completely with a brand-new stateless EN2 (zero local state!).
    let en2 = make_s3_en("ts-s3-en2-replacement").await;
    sleep(Duration::from_millis(500)).await;
    en1.stop().await;
    sleep(Duration::from_millis(1_200)).await;

    // Fresh ClusterClient has no cached Primary and EN1 is gone -> must resolve purely
    // from SM metadata + stateless S3 v3 cold range reads on EN2!
    let cold_client = ClusterClient::connect(&sm_addr).await.unwrap();

    // 2a. Target <= min_timestamp -> exact SM shortcut (Offset(0)).
    assert_eq!(
        cold_client.lookup_timestamp(stream_id, 1).await.unwrap(),
        TimestampLookupResult {
            offset: Offset(0),
            matched_timestamp_ms: Some(ts_by_offset[0]),
        }
    );

    // 2b. Target in chunk 1 (around offset 80): find the exact first offset with ts >= target.
    let target_ts = ts_by_offset[80];
    let expected_first = ts_by_offset.iter().position(|&t| t >= target_ts).unwrap() as u64;
    let cold_hit = cold_client
        .lookup_timestamp(stream_id, target_ts)
        .await
        .unwrap();
    assert_eq!(
        cold_hit,
        TimestampLookupResult {
            offset: Offset(expected_first),
            matched_timestamp_ms: Some(ts_by_offset[expected_first as usize]),
        }
    );

    // 2c. Immediate cold Read from the resolved offset returns exact StreamRecord metadata.
    let recs = cold_client
        .read(stream_id, cold_hit.offset, 5)
        .await
        .unwrap();
    assert_eq!(recs.len(), 5);
    for (k, rec) in recs.iter().enumerate() {
        let off = expected_first + k as u64;
        assert_eq!(rec.offset, Offset(off));
        assert_eq!(rec.timestamp_ms, ts_by_offset[off as usize]);
        assert_eq!(
            rec.payload.as_ref(),
            format!("cold-ts-rec-{off:04}").as_bytes()
        );
    }

    // 2d. Direct stateless StreamClient::lookup_timestamp with max_offset = 0 on a miss
    //     must return header.end_offset (140), NOT Offset(0) (`MINOR-3`).
    let s3_ext = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.state == ExtentState::Flushed && e.s3_key.is_some())
        .expect("flushed extent with s3_key");
    let direct_en2 = StreamClient::connect(
        &en2.addr().to_string(),
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let direct_miss = direct_en2
        .lookup_timestamp(
            stream_id,
            LookupTimestampRequest {
                timestamp_ms: *ts_by_offset.last().unwrap() + 100_000,
                extent_id: Some(common::types::ExtentId(s3_ext.extent_id)),
                min_offset: 0,
                max_offset: 0,
                s3_key: s3_ext.s3_key.as_deref(),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        direct_miss,
        LookupTimestampOutcome::Resolved(TimestampLookupResult {
            offset: Offset(140),
            matched_timestamp_ms: None,
        })
    );

    // Cleanup uploaded S3 objects.
    for ext in sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap()
    {
        if let Some(ref key) = ext.s3_key {
            let _ = s3.delete_object(key).await;
        }
    }

    en2.stop().await;
    sm.stop().await;
}

/// Regression test for `ISSUE-1`: once retention GC trims ALL sealed/flushed history
/// of an S3 stream (both within the same epoch while the Primary still has stale
/// `evicted_max_timestamp_ms` and after an epoch bump), `ClusterClient::lookup_timestamp`
/// with an old timestamp must return the earliest retained offset rather than livelocking
/// between StreamManager and Primary `NeedSmFallback`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn trimmed_sealed_history_old_timestamp_returns_earliest_retained_offset() {
    support::init_logging("warn");

    let (bucket, namespace, path_style) = s3_test_config();
    let (s3_endpoint, s3_region) = s3_test_endpoint_and_region();
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let probe_cfg = common::config::ObjectStorageConfig {
        s3_bucket: bucket.clone(),
        s3_endpoint: s3_endpoint.clone(),
        s3_region: s3_region.clone(),
        s3_namespace: namespace.clone(),
        s3_path_style: path_style,
        ..Default::default()
    };
    let s3 = S3Client::new(&probe_cfg)
        .await
        .expect("S3Client must initialize for trim-history lookup test");
    let _ = s3.delete_object(&format!("{namespace}/__probe")).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "ts-trim-en1".to_string(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        object_storage: common::config::ObjectStorageConfig {
            s3_bucket: bucket,
            s3_endpoint,
            s3_region,
            s3_namespace: namespace,
            s3_path_style: path_style,
            s3_compression: "lz4".to_string(),
            ..Default::default()
        },
        flushed_cache_ttl_secs: 1,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    let stream_id = cluster
        .create_stream(
            "ts-issue1-all-trimmed",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                cache: 1,
                min_capacity: 64 * 1024,
                max_capacity: 64 * 1024,
                scale_factor: 1,
                enable_extent_pool: false,
            },
        )
        .await
        .unwrap();

    // Write 20 records in epoch 1, seal, wait for S3 flush + TTL RAM eviction.
    let mut first_old_ts = 0u64;
    for i in 0..20u64 {
        let r = cluster
            .append(stream_id, Bytes::from(format!("old-rec-{i:02}")))
            .await
            .unwrap();
        if i == 0 {
            first_old_ts = r.timestamp_ms;
        }
    }
    let (ep2, _) = sm_client.seal(stream_id, Epoch(1)).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    assert!(
        wait_for_flushed_count(&sm_client, stream_id, 1, Duration::from_secs(15)).await,
        "epoch 1 extent must flush to S3"
    );

    // Write 10 retained records in epoch 2 (offsets 20..30).
    sleep(Duration::from_millis(15)).await;
    let mut first_retained_ts = 0u64;
    for i in 20..30u64 {
        let r = cluster
            .append(stream_id, Bytes::from(format!("retained-rec-{i:02}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
        if i == 20 {
            first_retained_ts = r.timestamp_ms;
        }
    }

    // Wait for TTL eviction of E1 on Primary so `has_evicted_history == true` and
    // `evicted_max_timestamp_ms >= first_old_ts`.
    sleep(Duration::from_millis(1_500)).await;

    // Collect S3 key before trimming so we can clean up after the test.
    let s3_keys: Vec<String> = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap()
        .into_iter()
        .filter_map(|e| e.s3_key)
        .collect();

    // Backdate E1's `flushed_at` and run retention GC so ALL sealed/flushed history
    // is deleted and `stream.trim_offset` advances to 20 (same epoch — Primary's
    // in-memory `trim_offset` is still 0!).
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND state = 3",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    let gc = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc.extents_pruned, 1);
    assert_eq!(
        meta.get_stream(stream_id)
            .await
            .unwrap()
            .unwrap()
            .trim_offset,
        20
    );

    // 1. Same-epoch lookup with an old timestamp (1 and first_old_ts): MUST NOT livelock;
    //    must return earliest retained offset (20) with its timestamp!
    for old_ts in [1u64, first_old_ts] {
        let res = cluster
            .lookup_timestamp(stream_id, old_ts)
            .await
            .expect("lookup of old timestamp after trimming all sealed history must succeed");
        assert_eq!(
            res,
            TimestampLookupResult {
                offset: Offset(20),
                matched_timestamp_ms: Some(first_retained_ts),
            }
        );
    }

    // 2. Also verify empty active extent after trimming everything (seal E2, flush, trim E2 -> trim=30).
    let (ep3, _) = sm_client.seal(stream_id, ep2).await.unwrap();
    assert_eq!(ep3, Epoch(3));
    assert!(
        wait_for_flushed_count(&sm_client, stream_id, 1, Duration::from_secs(15)).await,
        "epoch 2 extent must flush to S3"
    );
    let s3_keys2: Vec<String> = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap()
        .into_iter()
        .filter_map(|e| e.s3_key)
        .collect();
    sleep(Duration::from_millis(1_500)).await;
    sqlx::query(
        "UPDATE extent SET flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND state = 3",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    let gc2 = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc2.extents_pruned, 1);
    assert_eq!(
        meta.get_stream(stream_id)
            .await
            .unwrap()
            .unwrap()
            .trim_offset,
        30
    );

    // Empty active extent at offset 30 -> old timestamp resolves cleanly to Offset(30), None.
    let empty_res = cluster
        .lookup_timestamp(stream_id, first_old_ts)
        .await
        .expect("lookup on empty active extent after full trim must succeed");
    assert_eq!(
        empty_res,
        TimestampLookupResult {
            offset: Offset(30),
            matched_timestamp_ms: None,
        }
    );

    for key in s3_keys.into_iter().chain(s3_keys2) {
        let _ = s3.delete_object(&key).await;
    }
    pool.close().await;
    en.stop().await;
    sm.stop().await;
}
