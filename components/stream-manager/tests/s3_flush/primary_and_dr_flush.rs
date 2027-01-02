//! Integration tests for Primary S3 flush, DR flush after Primary kill,
//! staleness-scan rescue (RF=2 and RF=1), and unrecoverable partial DR escalation.

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use extent_node::s3_codec::{S3ExtentFooter, s3_key};
use log::info;
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::ExtentBounds;
use tokio::time::sleep;

use crate::helpers::{
    append_messages, en_config_with_s3, s3_client_for_test, s3_test_config, setup_cluster_with_s3,
    sm_config_fast, verify_s3_connectivity, wait_for_flushed,
};
use crate::support;

// ─── Test 1: Primary flushes sealed extent to S3 ────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn primary_flushes_sealed_extent_to_s3() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();

    // Verify S3 is reachable before setting up cluster (fails fast on misconfiguration).
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, _store) =
        setup_cluster_with_s3(2, &bucket, &namespace, path_style).await;

    // Create stream RF=2, StorageClass::S3.
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "test-s3-flush",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    let (_eid, epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready");
    info!("[test] Stream {stream_id} created, primary={primary_addr}");

    // Append messages.
    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let appended = append_messages(&client, stream_id, epoch, 0, 100).await;
    assert_eq!(appended, 100, "should append all 100 messages");
    info!("[test] Appended 100 messages");

    // Seal via SM.
    let seal_result = sm_client.seal(stream_id, epoch).await;
    info!("[test] Seal result: {:?}", seal_result);

    // Wait for flush.
    let flushed = wait_for_flushed(&sm_client, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed within 30s");

    // Verify S3 object.
    let extents = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let flushed_extent = extents
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .unwrap();
    let key = s3_key(
        &namespace,
        stream_id,
        flushed_extent.start_offset,
        flushed_extent.end_offset,
    );
    info!("[test] Checking S3 key: {key}");

    assert!(s3.exists(&key).await, "S3 object should exist");

    // Download and verify header.
    let data = s3.get_object(&key).await.expect("get_object");
    let header = S3ExtentFooter::decode(&data).expect("decode header");
    assert_eq!(header.entry_count, 100);
    assert_eq!(header.start_offset, flushed_extent.start_offset);
    assert_eq!(header.end_offset, flushed_extent.end_offset);
    info!("[test] S3 object verified: {} records", header.entry_count);

    // Cleanup S3 object.
    let _ = s3.delete_object(&key).await;

    for (_, en) in en_map {
        en.stop().await;
    }
    sm.stop().await;
    info!("[test] primary_flushes_sealed_extent_to_s3: PASSED");
}

// ─── Test 2: DR flush after primary killed ──────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn dr_flush_after_primary_killed() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(3, &bucket, &namespace, path_style).await;

    // Create stream RF=3.
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "test-dr-flush",
            3,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    let (_eid, epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready");
    info!("[test] Stream {stream_id}, RF=3, primary={primary_addr}");

    // Append messages.
    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let appended = append_messages(&client, stream_id, epoch, 0, 50).await;
    assert_eq!(appended, 50, "should append all 50 messages");
    info!("[test] Appended 50 messages");

    // Kill primary (abrupt).
    let primary_en = en_map.remove(&primary_addr).unwrap();
    primary_en.kill();
    info!("[test] Killed primary at {primary_addr}");

    // Wait for SM to detect dead node.
    info!("[test] Waiting for SM to detect dead primary...");
    sleep(Duration::from_secs(5)).await;

    // Client-driven seal triggers fallback seal + immediate DR flush.
    let sm_client2 =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let seal_result = sm_client2.seal(stream_id, epoch).await;
    info!("[test] Seal result: {:?}", seal_result);

    // Wait for DR flush to complete.
    let flushed = wait_for_flushed(&sm_client2, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed via DR within 30s");

    // Verify S3 object.
    let extents = sm_client2
        .describe_stream(stream_id, 0, sm_client2.request_timeout())
        .await
        .unwrap();
    let flushed_extent = extents
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .unwrap();
    let key = s3_key(
        &namespace,
        stream_id,
        flushed_extent.start_offset,
        flushed_extent.end_offset,
    );
    assert!(s3.exists(&key).await, "S3 object should exist (DR flush)");

    let data = s3.get_object(&key).await.expect("get_object");
    let header = S3ExtentFooter::decode(&data).expect("decode header");
    assert!(
        header.entry_count >= 50,
        "should have at least 50 records, got {}",
        header.entry_count,
    );
    info!("[test] DR flush verified: {} records", header.entry_count);

    let _ = s3.delete_object(&key).await;
    for (_, en) in en_map {
        en.stop().await;
    }
    sm.stop().await;
    info!("[test] dr_flush_after_primary_killed: PASSED");
}

// ─── Test 3: Staleness scan triggers DR flush ───────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn staleness_scan_triggers_dr_flush() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(2, &bucket, &namespace, path_style).await;

    // Create stream RF=2 with tiny extent capacity to trigger extent-full quickly.
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "test-staleness-flush",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 1024,
                max_capacity: 1024,
                ..ExtentPolicy::default()
            },
        )
        .await
        .expect("create_stream");
    let (_eid, _epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready");
    info!("[test] Stream {stream_id}, RF=2, primary={primary_addr}, capacity=1024");

    // Append enough to fill the 1KiB extent and trigger EN-initiated seal.
    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let mut total = 0;
    for i in 0..200u32 {
        match client
            .append(stream_id, Epoch(0), Bytes::from(format!("payload-{i:04}")))
            .await
        {
            Ok(_) => total += 1,
            Err(e) => {
                info!("[test] Append stopped at {i}: {e}");
                break;
            }
        }
    }
    info!("[test] Appended {total} messages (extent should have auto-sealed)");

    // Give a moment for the Primary to seal and notify SM.
    sleep(Duration::from_secs(1)).await;

    // Kill primary immediately — before normal flush completes.
    let primary_en = en_map.remove(&primary_addr).unwrap();
    primary_en.kill();
    info!("[test] Killed primary at {primary_addr}");

    // Wait for SM controller to detect dead node + GcController staleness scan (5s threshold).
    info!("[test] Waiting for staleness scan...");
    sleep(Duration::from_secs(10)).await;

    // Check if any extent transitioned to Flushed.
    let sm_client2 =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let flushed = wait_for_flushed(&sm_client2, stream_id, Duration::from_secs(30)).await;
    assert!(
        flushed,
        "staleness scan should trigger DR flush within timeout"
    );

    // Verify S3 object.
    let extents = sm_client2
        .describe_stream(stream_id, 0, sm_client2.request_timeout())
        .await
        .unwrap();
    let flushed_ext = extents.iter().find(|e| e.state == ExtentState::Flushed);
    if let Some(ext) = flushed_ext {
        let key = s3_key(&namespace, stream_id, ext.start_offset, ext.end_offset);
        assert!(
            s3.exists(&key).await,
            "S3 object should exist (staleness DR)"
        );
        let _ = s3.delete_object(&key).await;
        info!(
            "[test] Staleness DR flush verified for extent {}",
            ext.extent_id
        );
    }

    for (_, en) in en_map {
        en.stop().await;
    }
    sm.stop().await;
    info!("[test] staleness_scan_triggers_dr_flush: PASSED");
}

// ─── Test 9: RF=1 staleness scan rescues stranded sealed extent (CARBON-005) ─

/// CARBON-005 regression: StreamManager staleness scan rescues stranded RF=1 sealed S3 extents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn rf1_staleness_scan_rescues_stranded_sealed_extent() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 400,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 1000, // 1s staleness threshold
        ..StreamManagerConfig::default()
    };
    let meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let sm_addrs = vec![sm_addr.clone()];
    let en = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &bucket, &namespace, path_style,
    ))
    .await;
    sleep(Duration::from_millis(700)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // Create RF=1 S3 stream and append 12 records into E1 (Active in EN RAM).
    let stream_id = cluster
        .create_stream(
            "carbon005-rf1-staleness-rescue",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .unwrap();
    for i in 0..12u64 {
        let r = cluster
            .append(stream_id, Bytes::from(format!("rf1-stale-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Simulate a stranded Sealed state in MySQL (e.g. SM recorded Sealed before
    // crashing or flush_tx saturation dropped initial upload) without triggering
    // EN's autonomous flush.
    assert!(
        meta.record_extent_sealed(
            stream_id,
            Epoch(1),
            e1,
            ExtentBounds {
                start_offset: 0,
                end_offset: 12,
                ..Default::default()
            },
            common::types::ExtentId(0),
            None,
        )
        .await
        .unwrap()
    );

    // Within ~2-5s (`flush_staleness_threshold_ms = 1000`), SM's staleness scan
    // (`replication_factor >= 1`) must dispatch FlushExtent to EN, sealing/uploading
    // E1 to S3 and transitioning E1 to Flushed!
    assert!(
        wait_for_flushed(&sm_client, stream_id, Duration::from_secs(15)).await,
        "CARBON-005: RF=1 stale sealed extent must be rescued by flush_stale_extents"
    );

    let exts = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let flushed = exts
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .unwrap();
    assert_eq!((flushed.start_offset, flushed.end_offset), (0, 12));
    let key = flushed.s3_key.as_deref().unwrap();
    assert!(s3.exists(key).await);
    let _ = s3.delete_object(key).await;

    en.stop().await;
    sm.stop().await;
    info!("[test] rf1_staleness_scan_rescues_stranded_sealed_extent: PASSED");
}

/// CARBON-016: When a Sealed S3 extent cannot reach canonical `Flushed` because
/// only a lagging replica survives (and eventually 0 replicas survive):
/// 1. The lagging replica uploads its partial DR object (`0_3.dat`) ONCE and
///    skips redundant S3 PUTs on subsequent `FlushExtent` RPCs.
/// 2. Stream Manager's `flush_stale_extents` filters out Dead replicas, applies
///    per-extent backoff, and escalates `unrecoverable_sealed_extents_count()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn unrecoverable_sealed_extent_partial_dedup_and_escalation() {
    support::init_logging("info");

    let (bucket, namespace, path_style) = s3_test_config();
    let mut cfg = sm_config_fast();
    // Prevent background GcController from racing with our manual `flush_stale_extents` calls.
    cfg.flush_staleness_threshold_ms = 600_000;
    let meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en_cfg = en_config_with_s3(
        std::slice::from_ref(&sm_addr),
        &bucket,
        &namespace,
        path_style,
    );
    let s3 = S3Client::new(&en_cfg.object_storage)
        .await
        .expect("S3Client");
    verify_s3_connectivity(&s3, &namespace).await;

    let en = ExtentNode::start(en_cfg).await;
    let en_addr = en.addr().to_string();
    sleep(Duration::from_millis(600)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "carbon016-unrecoverable-partial",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (extent_id, epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(primary_addr, en_addr);

    // Write 3 records ([0, 3)) to the EN.
    let en_client =
        StreamClient::connect(&en_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    for i in 0..3u32 {
        en_client
            .append(stream_id, epoch, Bytes::from(format!("partial-rec-{i}")))
            .await
            .unwrap();
    }

    // Simulate an unrecoverable Sealed extent in MySQL whose authoritative end_offset
    // is 10 while the sole surviving replica only holds [0, 3).
    let sealed = meta
        .record_extent_sealed(
            stream_id,
            epoch,
            extent_id,
            ExtentBounds {
                start_offset: 0,
                end_offset: 10,
                ..Default::default()
            },
            common::types::ExtentId(0),
            None,
        )
        .await
        .unwrap();
    assert!(sealed);

    // Wait > 1s so `sealed_at` exceeds our 1_000ms threshold in `flush_stale_extents(1_000)`.
    sleep(Duration::from_millis(1_150)).await;

    let sm_store = stream_manager::store::StreamManagerStore::new(meta.clone());

    // First stale scan: dispatches FlushExtent(end=10) to the alive lagging EN.
    sm_store.flush_stale_extents(1_000).await;

    // Wait for the partial DR object `0_3.dat` to appear in S3.
    let partial_key = s3_key(&namespace, stream_id, 0, 3);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !s3.exists(&partial_key).await {
        assert!(
            tokio::time::Instant::now() < deadline,
            "expected partial DR key {partial_key} to be uploaded to S3"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Immediate second stale scan must be skipped by SM's per-extent backoff
    // (no escalation yet after 1 attempt with 1 alive replica).
    sm_store.flush_stale_extents(1_000).await;
    assert_eq!(sm_store.unrecoverable_sealed_extents_count(), 0);

    // Now simulate the last replica dying (0 alive replicas remain for the extent).
    en.stop().await;
    let alive_nodes = meta.get_alive_nodes().await.unwrap();
    for n in alive_nodes {
        meta.mark_node_dead(&n.node_id).await.unwrap();
    }

    // Wait past the 1s first-attempt backoff and run `flush_stale_extents` again:
    // SM must see 0 alive replicas, skip RPC dispatch, and escalate unrecoverable count!
    sleep(Duration::from_millis(1_150)).await;
    sm_store.flush_stale_extents(1_000).await;
    assert_eq!(
        sm_store.unrecoverable_sealed_extents_count(),
        1,
        "CARBON-016: Sealed extent with 0 alive replicas must escalate as unrecoverable"
    );

    // Subsequent scans must not double-count the same extent.
    sleep(Duration::from_millis(2_100)).await;
    sm_store.flush_stale_extents(1_000).await;
    assert_eq!(sm_store.unrecoverable_sealed_extents_count(), 1);

    let _ = s3.delete_object(&partial_key).await;
    sm.stop().await;
}
