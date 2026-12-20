//! Integration tests for MQTT `SUBSCRIBE` hot-tail timestamp lookup, failover
//! timestamp monotonicity, `trim_offset` clamping, and `read_bytes` byte-budget
//! enforcement across extents (CRB-001).

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, Offset, StorageClass, TimestampLookupResult};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::now_ms;
use crate::support;

/// End-to-end test covering MQTT `SUBSCRIBE` semantics, `append_batch` duplicate-ms
/// resolution, `StreamRecord` reads, epoch-bump monotonic timestamp floor under
/// simulated clock skew, and `trim_offset` retention clamping.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_subscribe_hot_tail_failover_monotonicity_and_trim_floor() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // 1. Create RF=2 Memory stream (exercises quorum-bounded Primary fast path).
    let stream_id = cluster
        .create_stream(
            "mqtt-topic-telemetry",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, epoch1, _primary) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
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
    let exts_after_seal = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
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

/// CRB-001 regression: `ClusterClient::read_bytes` must strictly enforce `max_bytes`
/// when crossing extent boundaries once at least 1 entry has been collected, while
/// still guaranteeing progress (`emitted == 0`) when the first entry alone exceeds `max_bytes`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn read_bytes_respects_max_bytes_across_extents() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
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
    let stream_id = cluster
        .create_stream(
            "crb-001-read-bytes",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            policy,
        )
        .await
        .unwrap();
    let (_, ep1, _) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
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
