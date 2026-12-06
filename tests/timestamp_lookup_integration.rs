//! Integration tests for stream record timestamps (`LogAppendTime`),
//! `StreamRecord` reads, and timestamp-to-offset lookups across:
//!
//! 1. **MQTT `SUBSCRIBE` hot, empty, and idle stream lookups** (1-RTT cached Primary fast path).
//! 2. **Kafka `ListOffsets` across multi-extent rollovers, duplicate timestamps,
//!    epoch failover monotonic timestamp floor, and `trim_offset` retention GC**.
//! 3. **Cold S3 timestamp lookup after flush + memory eviction and replica replacement**
//!    (v4 SST footer + `TimeIndexBlock` binary search + warm `S3ReadCache` follow-up read).

mod support;

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{
    Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId, TimestampLookupResult,
};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn s3_test_config() -> (String, String, String, bool) {
    static USING_LOCAL_DEFAULTS: OnceLock<bool> = OnceLock::new();
    let using_local_defaults = *USING_LOCAL_DEFAULTS.get_or_init(|| {
        let explicit_s3 = std::env::var_os("AWS_ENDPOINT_URL").is_some()
            || std::env::var_os("AWS_PROFILE").is_some();
        if !explicit_s3 {
            unsafe {
                std::env::set_var("AWS_ENDPOINT_URL", "http://127.0.0.1:9000");
                if std::env::var_os("AWS_ACCESS_KEY_ID").is_none() {
                    std::env::set_var("AWS_ACCESS_KEY_ID", "minioadmin");
                }
                if std::env::var_os("AWS_SECRET_ACCESS_KEY").is_none() {
                    std::env::set_var("AWS_SECRET_ACCESS_KEY", "minioadmin");
                }
                if std::env::var_os("AWS_REGION").is_none() {
                    std::env::set_var("AWS_REGION", "us-east-1");
                }
                if std::env::var_os("AWS_DEFAULT_REGION").is_none() {
                    std::env::set_var("AWS_DEFAULT_REGION", "us-east-1");
                }
                if std::env::var_os("AWS_S3_ADDRESSING_STYLE").is_none() {
                    std::env::set_var("AWS_S3_ADDRESSING_STYLE", "path");
                }
            }
            true
        } else {
            false
        }
    });

    let profile = std::env::var("AWS_PROFILE").unwrap_or_default();
    let bucket = if using_local_defaults {
        std::env::var("S3_BUCKET").unwrap_or_else(|_| "lake-stream-test".to_string())
    } else {
        std::env::var("S3_BUCKET")
            .or_else(|_| std::env::var("COS_BUCKET"))
            .unwrap_or_else(|_| "lake-stream-test".to_string())
    };
    let path_style = std::env::var("S3_PATH_STYLE")
        .map(|v| matches!(v.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or_else(|_| {
            std::env::var("AWS_S3_ADDRESSING_STYLE")
                .map(|v| v.eq_ignore_ascii_case("path"))
                .unwrap_or(using_local_defaults)
        });
    let namespace = format!("ts-test-{}", std::process::id());
    (profile, bucket, namespace, path_style)
}

async fn wait_for_flushed_count(
    sm_client: &StreamClient,
    stream_id: StreamId,
    min_flushed: usize,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if let Ok(extents) = sm_client.describe_stream(stream_id, 0).await {
            let count = extents
                .iter()
                .filter(|e| e.state == ExtentState::Flushed && e.s3_key.is_some())
                .count();
            if count >= min_flushed {
                return true;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    false
}

/// End-to-end test covering MQTT `SUBSCRIBE` semantics, `append_batch` duplicate-ms
/// resolution, `StreamRecord` reads, epoch-bump monotonic timestamp floor under
/// simulated clock skew, and `trim_offset` retention clamping.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn mqtt_subscribe_hot_tail_failover_monotonicity_and_trim_floor() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let make_en = || {
        ExtentNode::start(ExtentNodeConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 500,
            ..Default::default()
        })
    };
    let en1 = make_en().await;
    let en2 = make_en().await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // 1. Create RF=2 Memory stream (exercises quorum-bounded Primary fast path).
    let (stream_id, e1, epoch1, _primary) = cluster
        .create_stream(
            "mqtt-topic-telemetry",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(epoch1, Epoch(1));

    // 2. MQTT SUBSCRIBE on an empty stream -> tail offset 0, matched = None.
    let empty_res = cluster.lookup_timestamp(stream_id, now_ms()).await.unwrap();
    assert_eq!(
        empty_res,
        TimestampLookupResult {
            offset: Offset(0),
            matched_timestamp_ms: None,
        }
    );

    // 3. Append 3 timestamp-separated records + 1 batch of 4 duplicate-ms records.
    let mut rec_timestamps = Vec::new();
    for i in 0..3u64 {
        let r = cluster
            .append(stream_id, Bytes::from(format!("pub-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
        assert!(r.timestamp_ms > 0);
        if let Some(&prev) = rec_timestamps.last() {
            assert!(r.timestamp_ms >= prev);
        }
        rec_timestamps.push(r.timestamp_ms);
        sleep(Duration::from_millis(15)).await;
    }

    // Record T_sub just before batch append (simulates MQTT SUBSCRIBE arriving before batch).
    sleep(Duration::from_millis(10)).await;
    let t_before_batch = now_ms();
    sleep(Duration::from_millis(10)).await;

    let batch_payloads: Vec<Bytes> = (3..7u64).map(|i| Bytes::from(format!("pub-{i}"))).collect();
    let batch_res = cluster
        .append_batch(stream_id, &batch_payloads)
        .await
        .unwrap();
    assert_eq!(batch_res.base_offset, Offset(3));
    assert_eq!(batch_res.entry_count, 4);
    assert!(batch_res.timestamp_ms >= t_before_batch);
    for _ in 0..4 {
        rec_timestamps.push(batch_res.timestamp_ms);
    }

    // 4. Verify Read returns StreamRecord with exact offset + timestamp_ms + payload.
    let all_recs = cluster.read(stream_id, Offset(0), 16).await.unwrap();
    assert_eq!(all_recs.len(), 7);
    for (i, rec) in all_recs.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.timestamp_ms, rec_timestamps[i]);
        assert_eq!(rec.payload.as_ref(), format!("pub-{i}").as_bytes());
    }

    // 5. Verify lookup_timestamp semantics:
    //    - target_ts <= first_ts -> Offset(0)
    assert_eq!(
        cluster.lookup_timestamp(stream_id, 0).await.unwrap(),
        TimestampLookupResult {
            offset: Offset(0),
            matched_timestamp_ms: Some(rec_timestamps[0]),
        }
    );
    //    - target_ts == rec_timestamps[1] -> Offset(1)
    assert_eq!(
        cluster
            .lookup_timestamp(stream_id, rec_timestamps[1])
            .await
            .unwrap(),
        TimestampLookupResult {
            offset: Offset(1),
            matched_timestamp_ms: Some(rec_timestamps[1]),
        }
    );
    //    - T_sub right before batch -> resolves to Offset(3), the FIRST record of the duplicate-ms batch!
    assert_eq!(
        cluster
            .lookup_timestamp(stream_id, t_before_batch)
            .await
            .unwrap(),
        TimestampLookupResult {
            offset: Offset(3),
            matched_timestamp_ms: Some(batch_res.timestamp_ms),
        }
    );
    //    - Exact batch timestamp -> still resolves to Offset(3), never 4/5/6!
    assert_eq!(
        cluster
            .lookup_timestamp(stream_id, batch_res.timestamp_ms)
            .await
            .unwrap(),
        TimestampLookupResult {
            offset: Offset(3),
            matched_timestamp_ms: Some(batch_res.timestamp_ms),
        }
    );
    //    - target_ts > max_ts (MQTT SUBSCRIBE on idle/caught-up topic) -> tail Offset(7), None!
    assert_eq!(
        cluster
            .lookup_timestamp(stream_id, batch_res.timestamp_ms + 5_000)
            .await
            .unwrap(),
        TimestampLookupResult {
            offset: Offset(7),
            matched_timestamp_ms: None,
        }
    );

    // 6. Epoch failover + simulated future clock skew on prior epoch:
    //    Seal Epoch 1, then bump e1.max_timestamp +60s in MySQL before sealing Epoch 2 so
    //    Epoch 3's Primary receives `timestamp_floor_ms = future_ts` via `RegisterExtent`.
    let (ep2, _) = sm_client.seal(stream_id, Epoch(1)).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    let exts_after_seal = sm_client.describe_stream(stream_id, 0).await.unwrap();
    let sealed_e1 = exts_after_seal
        .iter()
        .find(|e| e.extent_id == e1.0)
        .expect("sealed e1 must exist");
    assert_eq!(sealed_e1.first_timestamp_ms, rec_timestamps[0]);
    assert_eq!(sealed_e1.max_timestamp_ms, batch_res.timestamp_ms);

    let skewed_future_ts = now_ms() + 60_000;
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query("UPDATE extent SET max_timestamp = ? WHERE stream_id = ? AND extent_id = ?")
        .bind(skewed_future_ts)
        .bind(stream_id.0)
        .bind(e1.0 as i64)
        .execute(&pool)
        .await
        .unwrap();

    // Seal Epoch 2 -> Epoch 3 Primary inherits `timestamp_floor_ms = skewed_future_ts`!
    let (ep3, _) = sm_client.seal(stream_id, Epoch(2)).await.unwrap();
    assert_eq!(ep3, Epoch(3));

    let post_skew_append = cluster
        .append(stream_id, Bytes::from_static(b"post-failover-monotonic"))
        .await
        .unwrap();
    assert_eq!(post_skew_append.offset, Offset(7));
    assert!(
        post_skew_append.timestamp_ms >= skewed_future_ts,
        "new epoch Primary must clamp LogAppendTime >= prior max_timestamp ({skewed_future_ts}), got {}",
        post_skew_append.timestamp_ms
    );

    // 7. Verify `trim_offset` retention clamping via a fresh uncached ClusterClient
    //    (queries SM::SeekTimestamp first) and via Primary fast path.
    sqlx::query("UPDATE stream SET trim_offset = 4 WHERE stream_id = ?")
        .bind(stream_id.0)
        .execute(&pool)
        .await
        .unwrap();
    // Also restore e1.max_timestamp to the real batch timestamp so SM lookup hits e1.
    sqlx::query("UPDATE extent SET max_timestamp = ? WHERE stream_id = ? AND extent_id = ?")
        .bind(batch_res.timestamp_ms)
        .bind(stream_id.0)
        .bind(e1.0 as i64)
        .execute(&pool)
        .await
        .unwrap();

    let fresh_cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let trimmed_lookup = fresh_cluster.lookup_timestamp(stream_id, 0).await.unwrap();
    assert_eq!(
        trimmed_lookup,
        TimestampLookupResult {
            offset: Offset(4),
            matched_timestamp_ms: Some(batch_res.timestamp_ms),
        },
        "lookup_timestamp(0) must never return an offset below trim_offset=4"
    );

    pool.close().await;
    let _ = meta;
    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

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
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn s3_cold_timestamp_lookup_after_eviction_and_replica_replacement() {
    support::init_logging("warn");

    let (profile, bucket, namespace, path_style) = s3_test_config();
    let probe_cfg = ExtentNodeConfig {
        s3_bucket: bucket.clone(),
        s3_namespace: namespace.clone(),
        s3_profile: profile.clone(),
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
        heartbeat_check_interval_ms: 500,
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
            s3_bucket: bucket.clone(),
            s3_namespace: namespace.clone(),
            s3_profile: profile.clone(),
            s3_compression: "zstd".into(),
            s3_path_style: path_style,
            flushed_cache_ttl_secs: 1,
            ..Default::default()
        })
    };

    let en1 = make_s3_en("ts-s3-en1").await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // Small capacity (64 KiB) with cache=1 so autonomous rollover + S3 flush + eviction happen fast.
    let (stream_id, _e1, _ep1, _) = cluster
        .create_stream(
            "kafka-cold-s3-timestamps",
            1,
            StorageClass::S3,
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
        .describe_stream(stream_id, 0)
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.state == ExtentState::Flushed && e.s3_key.is_some())
        .expect("flushed extent with s3_key");
    let direct_en2 = StreamClient::connect(&en2.addr().to_string())
        .await
        .unwrap();
    let direct_miss = direct_en2
        .lookup_timestamp(
            stream_id,
            *ts_by_offset.last().unwrap() + 100_000,
            Some(common::types::ExtentId(s3_ext.extent_id)),
            0,
            0,
            s3_ext.s3_key.as_deref(),
        )
        .await
        .unwrap();
    assert_eq!(
        direct_miss,
        client::LookupTimestampOutcome::Resolved(TimestampLookupResult {
            offset: Offset(140),
            matched_timestamp_ms: None,
        })
    );

    // Cleanup uploaded S3 objects.
    for ext in sm_client.describe_stream(stream_id, 0).await.unwrap() {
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
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn trimmed_sealed_history_old_timestamp_returns_earliest_retained_offset() {
    support::init_logging("warn");

    let (profile, bucket, namespace, path_style) = s3_test_config();
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let probe_cfg = ExtentNodeConfig {
        s3_profile: profile.clone(),
        s3_bucket: bucket.clone(),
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
        s3_profile: profile,
        s3_bucket: bucket,
        s3_namespace: namespace,
        s3_path_style: path_style,
        s3_compression: "lz4".to_string(),
        flushed_cache_ttl_secs: 1,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    let (stream_id, _e1, _ep1, _) = cluster
        .create_stream(
            "ts-issue1-all-trimmed",
            1,
            StorageClass::S3,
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
        .describe_stream(stream_id, 0)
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
        .describe_stream(stream_id, 0)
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

/// Live MySQL + StreamManager + ExtentNode + ClusterClient verification for
/// Kafka `message.timestamp.type=CreateTime`:
/// 1. `stream.timestamp_type` persists in MySQL and survives epoch seals/failovers.
/// 2. Out-of-order `CreateTime` extent `[5000, 1000]` returns exact first-match
///    `(start_offset, first_timestamp_ms = 5000)` via SM `seek_timestamp` 0-IOPS shortcut
///    for both `target_ts = 500` and `target_ts = 2500` (not `min_timestamp = 1000`).
/// 3. Retention GC trimming a high-`CreateTime` Extent 1 while lower-`CreateTime`
///    Extent 2 remains evicted and Active Extent 3 holds the match resolves cleanly
///    without hitting a `NeedSmFallback` livelock.
#[tokio::test]
#[serial]
async fn create_time_first_match_and_retention_gc_no_livelock() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let cluster = ClusterClient::new(vec![sm_addr.clone()]);

    // Create a CreateTime S3 stream (cache=1 so Flushed extents evict from Primary RAM
    // immediately on ForwardFlushed, exercising the exact S3 NeedSmFallback path).
    let policy = ExtentPolicy {
        cache: 1,
        min_capacity: 64 * 1024,
        max_capacity: 64 * 1024,
        scale_factor: 1,
        enable_extent_pool: false,
    };
    let (stream_id, _, ep1, en_addr) = cluster
        .create_stream_with_timestamp_type(
            "kafka-create-time-stream",
            1,
            StorageClass::S3,
            common::types::TimestampType::CreateTime,
            policy,
        )
        .await
        .unwrap();
    let en_client = StreamClient::connect(&en_addr).await.unwrap();
    assert_eq!(
        meta.get_stream(stream_id)
            .await
            .unwrap()
            .unwrap()
            .timestamp_type,
        common::types::TimestampType::CreateTime
    );

    // Epoch 1 (Extent 1): [0..10) ts=5000, [10..20) ts=1000 (out-of-order CreateTime!).
    let a0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e1-0"), 10, 5000)
        .await
        .unwrap();
    let a1 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e1-1"), 10, 1000)
        .await
        .unwrap();
    assert_eq!((a0.offset, a0.timestamp_ms), (Offset(0), 5000));
    assert_eq!((a1.offset, a1.timestamp_ms), (Offset(10), 1000));

    // Seal Epoch 1 -> Epoch 2 (Extent 2), mark Extent 1 Flushed + notify EN to evict.
    let (ep2, _) = sm_client.seal(stream_id, ep1).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    meta.record_extent_flushed(
        stream_id,
        ep1,
        common::types::ExtentId(1),
        0,
        20,
        Some("test/data/1/0_20.dat"),
        5000,
        5000,
    )
    .await
    .unwrap();
    let _ = en_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::ForwardFlushed {
                request_id: 901,
                stream_id,
                extent_id: common::types::ExtentId(1),
                epoch: ep1,
            },
            None,
        ))
        .await
        .unwrap();

    // Verify MySQL recorded first_timestamp = 5000, max_timestamp = 5000 on Extent 1,
    // and SM seek_timestamp returns exact_match (Offset(0), Some(5000)) for BOTH 500 and 2500!
    for target in [500u64, 2500] {
        let seek = sm_client.seek_timestamp(stream_id, target).await.unwrap();
        assert_eq!(
            seek.exact_match,
            Some((Offset(0), Some(5000))),
            "seek_timestamp({target}) must return first_timestamp=5000 (not min=1000)"
        );
    }

    // Epoch 2 (Extent 2): [20..30) ts=2500, [30..40) ts=0 (CreateTime == 0 preserved verbatim!).
    let b0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e2-0"), 10, 2500)
        .await
        .unwrap();
    let b1 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e2-1-zero"), 10, 0)
        .await
        .unwrap();
    assert_eq!((b0.offset, b0.timestamp_ms), (Offset(20), 2500));
    assert_eq!((b1.offset, b1.timestamp_ms), (Offset(30), 0));

    // Seal Epoch 2 -> Epoch 3 (Extent 3), mark Extent 2 Flushed + notify EN to evict.
    let (ep3, _) = sm_client.seal(stream_id, ep2).await.unwrap();
    assert_eq!(ep3, Epoch(3));
    meta.record_extent_flushed(
        stream_id,
        ep2,
        common::types::ExtentId(2),
        20,
        40,
        Some("test/data/1/20_40.dat"),
        2500,
        2500,
    )
    .await
    .unwrap();
    let _ = en_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::ForwardFlushed {
                request_id: 902,
                stream_id,
                extent_id: common::types::ExtentId(2),
                epoch: ep2,
            },
            None,
        ))
        .await
        .unwrap();

    // Epoch 3 (Extent 3, Active): [40..50) ts=4000.
    let c0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e3-0"), 10, 4000)
        .await
        .unwrap();
    assert_eq!((c0.offset, c0.timestamp_ms), (Offset(40), 4000));

    // Simulate retention GC trimming ONLY Extent 1 (trim_offset = 20):
    // Extent 1 (max_ts = 5000) is pruned, Extent 2 ([20..40), max_ts = 2500) is retained & evicted,
    // Extent 3 ([40..50), ts = 4000) is Active on Primary (whose evicted_max_timestamp_ms is STILL 5000
    // and latest_evicted_end_offset == 40!).
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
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

    // Regression test: target_ts = 3500 (< stale evicted_max_timestamp_ms 5000, > Extent 2 max_ts 2500)
    // MUST resolve cleanly to Extent 3 (Offset(40), Some(4000)) without NeedSmFallback livelock!
    let res_3500 = cluster
        .lookup_timestamp(stream_id, 3500)
        .await
        .expect("lookup_timestamp(3500) must not livelock after trimming high-CreateTime Extent 1");
    assert_eq!(
        res_3500,
        TimestampLookupResult {
            offset: Offset(40),
            matched_timestamp_ms: Some(4000),
        }
    );

    // And target_ts = 2000 still hits retained Extent 2 at Offset(20), Some(2500)!
    let res_2000 = cluster.lookup_timestamp(stream_id, 2000).await.unwrap();
    assert_eq!(
        res_2000,
        TimestampLookupResult {
            offset: Offset(20),
            matched_timestamp_ms: Some(2500),
        }
    );

    pool.close().await;
    en.stop().await;
    sm.stop().await;
}

/// RB-002 regression: interleaving a rollover commit between `seek_timestamp`'s
/// `Sealed/Flushed` query and its `Active` fallback query must still observe one
/// consistent REPEATABLE READ snapshot so `seek_timestamp` returns the pre-rollover
/// Active extent (start_offset=0), never the post-rollover successor (start_offset=100)
/// which would cause `active_min_offset` clamping to skip matching records in Extent 1.
#[tokio::test]
#[serial]
async fn rb_002_seek_timestamp_consistent_snapshot_across_concurrent_rollover() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let (stream_id, _, epoch, _) = cluster
        .create_stream_with_timestamp_type(
            "rb-002-snapshot-stream",
            1,
            StorageClass::S3,
            common::types::TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    // Run `seek_timestamp_with_hook` for target_ts = 3500:
    //  - Query 1 (trim_offset) & Query 2 (Sealed/Flushed) execute while Extent 1 is Active
    //    (so Query 2 finds no sealed match).
    //  - Inside the hook (between Query 2 and Query 3), commit an autonomous rollover on
    //    a separate connection: Extent 1 becomes Sealed [0..100) with [3500, 3500], and
    //    Extent 2 becomes Active [100..?).
    //  - Under REPEATABLE READ consistent snapshot, Query 3 MUST still return Extent 1
    //    (start_offset = 0), NOT Extent 2 (start_offset = 100)!
    let meta_for_hook = meta.clone();
    let res = meta
        .seek_timestamp_with_hook(stream_id, 3500, move || async move {
            let applied = meta_for_hook
                .record_extent_sealed(
                    stream_id,
                    epoch,
                    common::types::ExtentId(1),
                    0,
                    100,
                    3500,
                    3500,
                    common::types::ExtentId(2),
                    None,
                )
                .await
                .unwrap();
            assert!(applied, "rollover inside hook must commit");
        })
        .await
        .unwrap()
        .expect("stream must exist");

    assert_eq!(res.exact_match, None);
    assert_eq!(res.extents.len(), 1);
    assert_eq!(
        (
            res.extents[0].extent_id,
            res.extents[0].start_offset,
            res.extents[0].state,
        ),
        (1, 0, ExtentState::Active),
        "consistent snapshot must return pre-rollover Active Extent 1 (start_offset=0), never post-rollover Extent 2 (start_offset=100)"
    );

    // A subsequent seek_timestamp (new snapshot) immediately sees Sealed Extent 1
    // with 0-IOPS exact_match (Offset(0), Some(3500)).
    let res_after = meta
        .seek_timestamp(stream_id, 3500)
        .await
        .unwrap()
        .expect("stream must exist");
    assert_eq!(res_after.exact_match, Some((Offset(0), Some(3500))));
    assert_eq!(res_after.extents[0].extent_id, 1);
    assert_eq!(res_after.extents[0].state, ExtentState::Sealed);

    en.stop().await;
    sm.stop().await;
}

/// CRB-001 regression: `ClusterClient::read_bytes` must strictly enforce `max_bytes`
/// when crossing extent boundaries once at least 1 entry has been collected, while
/// still guaranteeing progress (`emitted == 0`) when the first entry alone exceeds `max_bytes`.
#[tokio::test]
#[serial]
async fn crb_001_read_bytes_respects_max_bytes_across_extents() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let policy = ExtentPolicy {
        cache: 4,
        min_capacity: 128 * 1024,
        max_capacity: 128 * 1024,
        scale_factor: 1,
        enable_extent_pool: false,
    };
    let (stream_id, _, ep1, _) = cluster
        .create_stream_with_timestamp_type(
            "crb-001-read-bytes",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            policy,
        )
        .await
        .unwrap();

    // Extent 1: 4 entries of 1,000 wire bytes each (16B header + 984B payload = 4,000B total).
    let small_payload = Bytes::from(vec![b'a'; 984]);
    for _ in 0..4 {
        cluster
            .append_entry(stream_id, small_payload.clone(), 1, 0)
            .await
            .unwrap();
    }

    // Seal Epoch 1 -> Epoch 2 so Extent 1 is Sealed [0..4) and Extent 2 is Active [4..?).
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let _ = sm_client.seal(stream_id, ep1).await.unwrap();

    // Extent 2: 1 large 64 KiB RecordBatch entry (65,536B payload + 16B header = 65,552B).
    let big_payload = Bytes::from(vec![b'B'; 64 * 1024]);
    let big_ack = cluster
        .append_entry(stream_id, big_payload.clone(), 10, 0)
        .await
        .unwrap();
    assert_eq!(big_ack.offset, Offset(4));

    // Reading from Offset(0) with max_bytes = 4,500 must return ONLY the 4 entries from
    // Extent 1 (4,000 wire bytes <= 4,500), never overshooting into Extent 2's 64 KiB batch!
    let page1 = cluster
        .read_bytes(stream_id, Offset(0), 100, 4500)
        .await
        .unwrap();
    assert_eq!(page1.len(), 4);
    let page1_wire: usize = page1.iter().map(|r| 16 + r.payload.len()).sum();
    assert_eq!(page1_wire, 4000);
    assert_eq!(page1.last().unwrap().next_offset(), Offset(4));

    // Reading from Offset(4) with the same max_bytes = 4,500 must still make progress
    // (`emitted == 0` guarantee) and return the single 64 KiB entry.
    let page2 = cluster
        .read_bytes(stream_id, Offset(4), 100, 4500)
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].offset, Offset(4));
    assert_eq!(page2[0].offset_span, 10);
    assert_eq!(page2[0].payload.len(), 64 * 1024);

    en.stop().await;
    sm.stop().await;
}

/// CRB-002 regression: reopening a `StorageClass::Memory` + `TimestampType::CreateTime`
/// stream via `can_reopen_from_metadata` when the `SealedOnly` tail extent has legitimate
/// `CreateTime == 0` (`first_timestamp = 0, max_timestamp = 0`) must preserve `max_timestamp = 0`
/// rather than overwriting it with an earlier extent's timestamp (`5000`).
#[tokio::test]
#[serial]
async fn crb_002_memory_create_time_zero_reopen_preserves_zero_max_timestamp() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let (stream_id, _, ep1, _) = cluster
        .create_stream_with_timestamp_type(
            "crb-002-mem-ct0",
            1,
            StorageClass::Memory,
            common::types::TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    // Record Extent 1 [0..10) Sealed with CreateTime=5000 -> Extent 2 [10..?) Active,
    // then seal Extent 2 [10..20) as SealedOnly (new_extent_id=0) with CreateTime=0!
    assert!(
        meta.record_extent_sealed(
            stream_id,
            ep1,
            common::types::ExtentId(1),
            0,
            10,
            5000,
            5000,
            common::types::ExtentId(2),
            None,
        )
        .await
        .unwrap()
    );
    assert!(
        meta.record_extent_sealed(
            stream_id,
            ep1,
            common::types::ExtentId(2),
            10,
            20,
            0,
            0,
            common::types::ExtentId(0),
            None,
        )
        .await
        .unwrap()
    );

    // Seal Epoch 1 -> Epoch 2: hits `can_reopen_from_metadata` because Memory stream has
    // no Active extent (Extent 2 is SealedOnly). Extent 2's max_timestamp MUST stay 0!
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let _ = sm_client.seal(stream_id, ep1).await.unwrap();

    let ext2 = meta
        .get_extents(stream_id)
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.extent_id == common::types::ExtentId(2))
        .expect("extent 2 must exist");
    assert_eq!(ext2.state, ExtentState::Sealed);
    assert_eq!((ext2.start_offset, ext2.end_offset), (10, 20));
    assert_eq!(
        (ext2.first_timestamp_ms, ext2.max_timestamp_ms),
        (0, 0),
        "can_reopen_from_metadata must not overwrite CreateTime==0 max_timestamp with Extent 1's 5000"
    );

    // Write Extent 3 [20..30) ts=4000, trim Extent 1 (trim_offset=10), and confirm
    // lookup_timestamp(3000) skips Extent 2 (max_ts=0) and resolves Extent 3 at Offset(20)!
    let c3 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e3"), 10, 4000)
        .await
        .unwrap();
    assert_eq!((c3.offset, c3.timestamp_ms), (Offset(20), 4000));

    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET sealed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    let gc = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc.extents_pruned, 1);

    let lookup = cluster.lookup_timestamp(stream_id, 3000).await.unwrap();
    assert_eq!(
        lookup,
        TimestampLookupResult {
            offset: Offset(20),
            matched_timestamp_ms: Some(4000),
        }
    );

    pool.close().await;
    en.stop().await;
    sm.stop().await;
}
