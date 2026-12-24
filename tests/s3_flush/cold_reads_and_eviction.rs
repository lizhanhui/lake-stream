//! Integration tests for stateless S3 cold reads (after replica replacement and
//! same-address EN restart) and idle S3 stream recovery after `TimeBasedFlush` +
//! TTL memory eviction (CARBON-003).

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use log::info;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::{
    en_config_with_s3, s3_client_for_test, s3_test_config, setup_cluster_with_s3,
    verify_s3_connectivity, wait_for_flushed,
};
use crate::support;

// ─── Test 4: Stateless cold S3 read after all original replicas are replaced ─

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cold_read_succeeds_after_all_original_replicas_replaced() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, store) =
        setup_cluster_with_s3(2, &bucket, &namespace, path_style).await;

    // 1. Create RF=2 S3 stream, append 50 messages, seal, and wait until Flushed.
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let stream_id = cluster
        .create_stream(
            "test-stateless-cold-read",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");

    for i in 0..50usize {
        cluster
            .append(stream_id, Bytes::from(format!("cold-msg-{i}")))
            .await
            .expect("append");
    }

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    sm_client.seal(stream_id, Epoch(1)).await.expect("seal");

    let flushed = wait_for_flushed(&sm_client, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed within 30s");

    let extents = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let flushed_ext = extents
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .expect("flushed extent must exist");
    let persisted_key = flushed_ext
        .s3_key
        .clone()
        .expect("flushed ExtentInfo must carry s3_key");
    assert!(s3.exists(&persisted_key).await, "S3 object must exist");

    // 2. Stop BOTH original ExtentNodes so zero historical replicas remain alive
    //    and all local in-memory state + evicted_extents are completely gone.
    for (_, en) in en_map {
        en.stop().await;
    }

    let dead_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if store.get_alive_nodes().await.unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < dead_deadline,
            "timed out waiting for original ENs to disconnect"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 3. Start a brand-new replacement ExtentNode that has never owned this stream.
    let sm_addrs = vec![sm_addr.clone()];
    let replacement_en = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &bucket, &namespace, path_style,
    ))
    .await;

    let alive_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if !store.get_alive_nodes().await.unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < alive_deadline,
            "timed out waiting for replacement EN to register"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 4. Read the flushed extent via ClusterClient: seek routes to replacement_en
    //    with s3_key, and replacement_en serves all 50 records statelessly from S3.
    let records = cluster
        .read(stream_id, Offset(0), 50)
        .await
        .expect("stateless cold read via replacement EN should succeed");
    assert_eq!(records.len(), 50);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("cold-msg-{i}")));
    }

    // 5. Verify range read from the middle also succeeds (exercising S3ReadCache).
    let mid_records = cluster
        .read(stream_id, Offset(20), 10)
        .await
        .expect("cached cold range read should succeed");
    assert_eq!(mid_records.len(), 10);
    for (idx, rec) in mid_records.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("cold-msg-{}", 20 + idx)));
    }

    let _ = s3.delete_object(&persisted_key).await;
    replacement_en.stop().await;
    sm.stop().await;
    info!("[test] cold_read_succeeds_after_all_original_replicas_replaced: PASSED");
}

// ─── Test 5: Stateless cold S3 read after same-address EN restart ───────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cold_read_succeeds_after_same_address_en_restart() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, store) =
        setup_cluster_with_s3(2, &bucket, &namespace, path_style).await;

    // 1. Create RF=2 S3 stream via ClusterClient and append 30 messages.
    //    This populates ClusterClient's en_pool with a TCP connection to `primary_addr`.
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let stream_id = cluster
        .create_stream(
            "test-same-addr-restart-cold-read",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    let (_eid, _epoch, primary_addr) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .expect("wait_stream_ready");

    for i in 0..30usize {
        cluster
            .append(stream_id, Bytes::from(format!("restart-msg-{i}")))
            .await
            .expect("append");
    }

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    sm_client.seal(stream_id, Epoch(1)).await.expect("seal");

    let flushed = wait_for_flushed(&sm_client, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed within 30s");

    let extents = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let persisted_key = extents
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .and_then(|e| e.s3_key.clone())
        .expect("flushed ExtentInfo must carry s3_key");

    // Record the exact port of the original primary so we can restart on the exact same address.
    let primary_port: u16 = primary_addr
        .rsplit_once(':')
        .expect("host:port")
        .1
        .parse()
        .expect("valid port");

    // 2. Stop both ENs: wipes all in-memory state and closes ClusterClient's pooled socket.
    for (_, en) in en_map {
        en.stop().await;
    }

    let dead_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if store.get_alive_nodes().await.unwrap().is_empty() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < dead_deadline,
            "timed out waiting for ENs to disconnect"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 3. Restart a fresh EN bound to the exact same ip:port as the original primary.
    //    SM will report it as an `is_alive = true` historical replica, while its local
    //    memory is empty and ClusterClient's pooled TCP connection to that address is stale.
    let sm_addrs = vec![sm_addr.clone()];
    let mut restart_cfg = en_config_with_s3(&sm_addrs, &bucket, &namespace, path_style);
    restart_cfg.port = primary_port;
    let restarted_en = ExtentNode::start(restart_cfg).await;
    assert_eq!(restarted_en.addr().to_string(), primary_addr);

    let alive_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if store
            .get_alive_nodes()
            .await
            .unwrap()
            .iter()
            .any(|n| n.addr == primary_addr)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < alive_deadline,
            "timed out waiting for restarted EN to register"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 4. First ClusterClient::read must transparently reconnect past the stale pooled socket
    //    and serve all 30 records statelessly from S3.
    let records = cluster
        .read(stream_id, Offset(0), 30)
        .await
        .expect("cold read should succeed on first call after same-address EN restart");
    assert_eq!(records.len(), 30);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("restart-msg-{i}")));
    }

    let _ = s3.delete_object(&persisted_key).await;
    restarted_en.stop().await;
    sm.stop().await;
    info!("[test] cold_read_succeeds_after_same_address_en_restart: PASSED");
}

// ─── Test 7: Idle S3 stream recovers after TimeBasedFlush + TTL eviction (CARBON-003) ─

/// CARBON-003 regression: idle RF=2 and RF=3 S3 streams recover cleanly after `TimeBasedFlush` and TTL memory eviction.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn idle_s3_stream_recovers_after_time_based_flush_and_ttl_eviction_rf2_and_rf3() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 400,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 5000,
        ..StreamManagerConfig::default()
    };
    let store = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&store, Duration::from_secs(5)).await;

    let make_fast_ttl_en = || {
        let cfg = ExtentNodeConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 400, // drives system tick every 400ms
            flush_interval_secs: 1,     // TimeBasedFlush after ~1.0-1.25s idle
            flushed_cache_ttl_secs: 1,  // TTL memory eviction 1s after ForwardFlushed
            object_storage: common::config::ObjectStorageConfig {
                s3_bucket: bucket.clone(),
                s3_namespace: namespace.clone(),
                s3_path_style: path_style,
                ..Default::default()
            },
            ..Default::default()
        };
        ExtentNode::start(cfg)
    };

    let mut en_map = HashMap::new();
    for _ in 0..4 {
        let en = make_fast_ttl_en().await;
        en_map.insert(en.addr().to_string(), en);
    }
    sleep(Duration::from_millis(800)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    let mut created_keys: Vec<String> = Vec::new();

    // Create 2 initial RF=2 S3 streams:
    // - s_resume (RF=2): verifies resumed appends after TimeBasedFlush + TTL eviction on live Primary
    // - s_rf2 (RF=2): verifies Primary kill + seal + recovery after TimeBasedFlush + TTL eviction
    let s_resume = cluster
        .create_stream(
            "carbon003-rf2-resume",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let s_rf2 = cluster
        .create_stream(
            "carbon003-rf2-failover",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_rf2) = cluster
        .wait_stream_ready(s_rf2, cluster.request_timeout())
        .await
        .unwrap();

    for sid in [s_resume, s_rf2] {
        for i in 0..20u64 {
            let r = cluster
                .append(sid, Bytes::from(format!("idle-{}-msg-{i}", sid.0)))
                .await
                .unwrap();
            assert_eq!(r.offset, Offset(i));
        }
    }

    // Wait until TimeBasedFlush seals E1 [0, 20), opens E2 [20, 20) Active in MySQL,
    // uploads E1 to S3 (`Flushed`), AND wait >1.5s more so `flushed_cache_ttl_secs = 1`
    // evicts E1 from all Secondaries' RAM while E2 only exists on Primaries!
    for sid in [s_resume, s_rf2] {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let exts = sm_client
                .describe_stream(sid, 0, sm_client.request_timeout())
                .await
                .unwrap();
            let has_flushed_e1 = exts
                .iter()
                .any(|e| e.state == ExtentState::Flushed && e.end_offset == 20);
            let has_active_e2 = exts
                .iter()
                .any(|e| e.state == ExtentState::Mutable && e.start_offset == 20);
            if has_flushed_e1 && has_active_e2 {
                for e in &exts {
                    if let Some(ref k) = e.s3_key {
                        created_keys.push(k.clone());
                    }
                }
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for TimeBasedFlush + S3 upload on stream {sid}: {exts:?}"
            );
            sleep(Duration::from_millis(200)).await;
        }
    }
    // Let at least 2 tick intervals (>1s TTL) elapse so `evict_expired_flushed_extents`
    // evicts E1 from every Secondary's in-memory extent list!
    sleep(Duration::from_millis(1800)).await;

    // 1. Verify resumed writes on `s_resume` succeed without Secondary quarantine!
    for i in 20..25u64 {
        let r = cluster
            .append(
                s_resume,
                Bytes::from(format!("idle-{}-msg-{i}", s_resume.0)),
            )
            .await
            .expect("resumed append after idle TTL eviction must succeed without quarantine");
        assert_eq!(r.offset, Offset(i));
    }

    // 2. Kill `pri_rf2` and verify `s_rf2` seals at end_offset=20, accepts writes 20..25,
    //    and reads all 0..25 seamlessly across S3 cold storage + new Primary RAM!
    en_map.remove(&pri_rf2).unwrap().kill();
    let (new_ep_rf2, _) = sm_client
        .seal(s_rf2, Epoch(1))
        .await
        .expect("CARBON-003: RF=2 idle S3 stream must seal cleanly after TTL eviction");
    assert!(new_ep_rf2.0 >= 2);
    for i in 20..25u64 {
        let r = cluster
            .append(s_rf2, Bytes::from(format!("idle-{}-msg-{i}", s_rf2.0)))
            .await
            .expect("post-failover append on s_rf2 must succeed");
        assert_eq!(r.offset, Offset(i));
    }
    let recs_rf2 = cluster.read(s_rf2, Offset(0), 25).await.unwrap();
    assert_eq!(recs_rf2.len(), 25);
    for (i, rec) in recs_rf2.iter().enumerate() {
        assert_eq!(
            rec.payload.as_ref(),
            format!("idle-{}-msg-{i}", s_rf2.0).as_bytes()
        );
    }

    // 3. RF=3 failover after TimeBasedFlush + TTL eviction: wait until dead `pri_rf2`
    //    is marked Dead, add a replacement EN, create `s_rf3` on 3 guaranteed-alive ENs,
    //    wait for flush + TTL eviction, kill `pri_rf3`, and verify 2-Secondary quorum seal!
    let extra = make_fast_ttl_en().await;
    en_map.insert(extra.addr().to_string(), extra);
    let dead_wait = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < dead_wait {
        if !store.is_node_alive_by_addr(&pri_rf2).await.unwrap_or(true) {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    sleep(Duration::from_millis(400)).await;

    let s_rf3 = cluster
        .create_stream(
            "carbon003-rf3-failover",
            3,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_rf3) = cluster
        .wait_stream_ready(s_rf3, cluster.request_timeout())
        .await
        .unwrap();
    for i in 0..20u64 {
        let r = cluster
            .append(s_rf3, Bytes::from(format!("idle-{}-msg-{i}", s_rf3.0)))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let rf3_flush_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let exts = sm_client
            .describe_stream(s_rf3, 0, sm_client.request_timeout())
            .await
            .unwrap();
        let has_flushed_e1 = exts
            .iter()
            .any(|e| e.state == ExtentState::Flushed && e.end_offset == 20);
        let has_active_e2 = exts
            .iter()
            .any(|e| e.state == ExtentState::Mutable && e.start_offset == 20);
        if has_flushed_e1 && has_active_e2 {
            for e in &exts {
                if let Some(ref k) = e.s3_key {
                    created_keys.push(k.clone());
                }
            }
            break;
        }
        assert!(
            tokio::time::Instant::now() < rf3_flush_deadline,
            "timed out waiting for TimeBasedFlush + S3 upload on stream {s_rf3}: {exts:?}"
        );
        sleep(Duration::from_millis(200)).await;
    }
    sleep(Duration::from_millis(1800)).await;

    en_map.remove(&pri_rf3).unwrap().kill();
    let (new_ep_rf3, _) = sm_client.seal(s_rf3, Epoch(1)).await.expect(
        "CARBON-003: RF=3 idle S3 stream must seal cleanly across 2 TTL-evicted Secondaries",
    );
    assert!(new_ep_rf3.0 >= 2);
    for i in 20..25u64 {
        let r = cluster
            .append(s_rf3, Bytes::from(format!("idle-{}-msg-{i}", s_rf3.0)))
            .await
            .expect("post-failover append on s_rf3 must succeed");
        assert_eq!(r.offset, Offset(i));
    }
    let recs_rf3 = cluster.read(s_rf3, Offset(0), 25).await.unwrap();
    assert_eq!(recs_rf3.len(), 25);
    for (i, rec) in recs_rf3.iter().enumerate() {
        assert_eq!(
            rec.payload.as_ref(),
            format!("idle-{}-msg-{i}", s_rf3.0).as_bytes()
        );
    }

    for key in created_keys {
        let _ = s3.delete_object(&key).await;
    }
    for (_, en) in en_map {
        en.stop().await;
    }
    sm.stop().await;
    info!(
        "[test] idle_s3_stream_recovers_after_time_based_flush_and_ttl_eviction_rf2_and_rf3: PASSED"
    );
}
