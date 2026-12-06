//! S3 flush integration tests.
//!
//! Verifies that sealed extents are flushed to S3-compatible object storage (e.g. local Silo
//! in CI, AWS S3, or Tencent COS) correctly:
//!
//! 1. **Primary flushes sealed extent**: Normal seal → primary uploads to S3 → SM marks Flushed.
//! 2. **DR flush after primary killed**: Primary dies after append, client-driven seal triggers
//!    DR flush from surviving secondary.
//! 3. **Staleness scan triggers DR flush**: SM heartbeat checker detects stale sealed extent
//!    and sends FlushExtent to secondaries.
//!
//! Configure via standard AWS env vars (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
//! `AWS_ENDPOINT_URL`, `AWS_REGION`, `AWS_S3_ADDRESSING_STYLE=path`, `S3_BUCKET`) or via
//! `AWS_PROFILE` backed by `~/.aws/config` and `~/.aws/credentials`.
//!
//! MySQL connection: mysql://root:password@localhost:3306/lake_stream

mod support;

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use serial_test::serial;

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use extent_node::s3_codec::{S3ExtentFooter, s3_key};
use log::info;
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tokio::time::sleep;

/// Default to a local Silo/MinIO endpoint (`http://127.0.0.1:9000`, path-style,
/// `minioadmin`/`minioadmin`, bucket `lake-stream-test`) when neither `AWS_ENDPOINT_URL`
/// nor `AWS_PROFILE` is explicitly configured in the environment.
///
/// Returns `(profile, bucket, namespace, path_style)`.
fn s3_test_config() -> (String, String, String, bool) {
    static USING_LOCAL_DEFAULTS: OnceLock<bool> = OnceLock::new();
    let using_local_defaults = *USING_LOCAL_DEFAULTS.get_or_init(|| {
        let explicit_s3 = std::env::var_os("AWS_ENDPOINT_URL").is_some()
            || std::env::var_os("AWS_PROFILE").is_some();
        if !explicit_s3 {
            // SAFETY: All tests in this integration binary are `#[serial]`, and this runs once
            // before any ExtentNode or S3Client is constructed.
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
    let namespace = format!("s3-test-{}", std::process::id());
    (profile, bucket, namespace, path_style)
}

/// Fail fast with the underlying S3 error if the endpoint, credentials, or bucket are unreachable.
async fn verify_s3_connectivity(s3: &S3Client, namespace: &str) {
    let check_key = format!("{namespace}/__connectivity_check__");
    s3.put_object(&check_key, b"ok".to_vec())
        .await
        .unwrap_or_else(|e| {
            panic!(
                "S3 connectivity check failed (bucket='{}', endpoint='{}'): {e:?}",
                s3.bucket(),
                std::env::var("AWS_ENDPOINT_URL").unwrap_or_else(|_| "<default>".into()),
            )
        });
    let _ = s3.delete_object(&check_key).await;
}

/// SM config with fast heartbeat checking and flush staleness threshold for tests.
fn sm_config_fast() -> StreamManagerConfig {
    StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 5000, // 5s for fast test
        ..StreamManagerConfig::default()
    }
}

/// EN config with S3 flush enabled.
fn en_config_with_s3(
    sm_addrs: &[String],
    profile: &str,
    bucket: &str,
    namespace: &str,
    path_style: bool,
) -> ExtentNodeConfig {
    ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: sm_addrs.to_vec(),
        heartbeat_interval_ms: 1000,
        s3_profile: profile.to_string(),
        s3_bucket: bucket.to_string(),
        s3_namespace: namespace.to_string(),
        s3_path_style: path_style,
        ..Default::default()
    }
}

/// Create a direct S3 client for verification (outside the EN process).
async fn s3_client_for_test(
    profile: &str,
    bucket: &str,
    namespace: &str,
    path_style: bool,
) -> S3Client {
    let config = ExtentNodeConfig {
        s3_profile: profile.to_string(),
        s3_bucket: bucket.to_string(),
        s3_namespace: namespace.to_string(),
        s3_path_style: path_style,
        ..Default::default()
    };
    S3Client::new(&config)
        .await
        .expect("S3Client should initialize (s3_bucket is not empty)")
}

/// Poll `describe_stream` until any sealed extent transitions to Flushed.
async fn wait_for_flushed(
    sm_client: &StreamClient,
    stream_id: StreamId,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(extents) = sm_client.describe_stream(stream_id, 0).await
            && extents.iter().any(|e| e.state == ExtentState::Flushed)
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(500)).await;
    }
}

/// Start SM + N ENs (all with S3 enabled), wait for heartbeat registration.
async fn setup_cluster_with_s3(
    en_count: usize,
    profile: &str,
    bucket: &str,
    namespace: &str,
    path_style: bool,
) -> (
    StreamManager,
    String,
    HashMap<String, ExtentNode>,
    MetadataStore,
) {
    let sm_cfg = sm_config_fast();
    let store = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    info!("[setup] SM started on {sm_addr}");

    support::poll_leader(&store, Duration::from_secs(5)).await;

    let sm_addrs = vec![sm_addr.clone()];
    let mut en_map = HashMap::new();
    for i in 0..en_count {
        let en = ExtentNode::start(en_config_with_s3(
            &sm_addrs, profile, bucket, namespace, path_style,
        ))
        .await;
        let addr = en.addr().to_string();
        info!("[setup] EN {i} started on {addr}");
        en_map.insert(addr, en);
    }

    // Wait for heartbeat registration.
    sleep(Duration::from_secs(3)).await;
    info!("[setup] All nodes registered");

    (sm, sm_addr, en_map, store)
}

/// Append N messages, returning the number successfully appended.
async fn append_messages(
    client: &StreamClient,
    stream_id: StreamId,
    epoch: Epoch,
    start: usize,
    count: usize,
) -> usize {
    let mut success = 0;
    for i in start..start + count {
        match client
            .append(stream_id, epoch, Bytes::from(format!("msg-{i}")))
            .await
        {
            Ok(_) => success += 1,
            Err(e) => {
                info!("append msg-{i} failed: {e}");
                break;
            }
        }
    }
    success
}

// ─── Test 1: Primary flushes sealed extent to S3 ────────────────────────────

#[tokio::test]
#[serial]
async fn primary_flushes_sealed_extent_to_s3() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();

    // Verify S3 is reachable before setting up cluster (fails fast on misconfiguration).
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, _store) =
        setup_cluster_with_s3(2, &profile, &bucket, &namespace, path_style).await;

    // Create stream RF=2, StorageClass::S3.
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, epoch, primary_addr) = sm_client
        .create_stream(
            "test-s3-flush",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    info!("[test] Stream {stream_id} created, primary={primary_addr}");

    // Append messages.
    let client = StreamClient::connect(&primary_addr).await.unwrap();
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
    let extents = sm_client.describe_stream(stream_id, 0).await.unwrap();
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

#[tokio::test]
#[serial]
async fn dr_flush_after_primary_killed() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(3, &profile, &bucket, &namespace, path_style).await;

    // Create stream RF=3.
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, epoch, primary_addr) = sm_client
        .create_stream(
            "test-dr-flush",
            3,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    info!("[test] Stream {stream_id}, RF=3, primary={primary_addr}");

    // Append messages.
    let client = StreamClient::connect(&primary_addr).await.unwrap();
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
    let sm_client2 = StreamClient::connect(&sm_addr).await.unwrap();
    let seal_result = sm_client2.seal(stream_id, epoch).await;
    info!("[test] Seal result: {:?}", seal_result);

    // Wait for DR flush to complete.
    let flushed = wait_for_flushed(&sm_client2, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed via DR within 30s");

    // Verify S3 object.
    let extents = sm_client2.describe_stream(stream_id, 0).await.unwrap();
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

#[tokio::test]
#[serial]
async fn staleness_scan_triggers_dr_flush() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(2, &profile, &bucket, &namespace, path_style).await;

    // Create stream RF=2 with tiny extent capacity to trigger extent-full quickly.
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, _epoch, primary_addr) = sm_client
        .create_stream(
            "test-staleness-flush",
            2,
            StorageClass::S3,
            ExtentPolicy {
                min_capacity: 1024,
                max_capacity: 1024,
                ..ExtentPolicy::default()
            },
        )
        .await
        .expect("create_stream");
    info!("[test] Stream {stream_id}, RF=2, primary={primary_addr}, capacity=1024");

    // Append enough to fill the 1KiB extent and trigger EN-initiated seal.
    let client = StreamClient::connect(&primary_addr).await.unwrap();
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

    // Wait for SM heartbeat checker to detect dead node + staleness scan (5s threshold).
    info!("[test] Waiting for staleness scan...");
    sleep(Duration::from_secs(10)).await;

    // Check if any extent transitioned to Flushed.
    let sm_client2 = StreamClient::connect(&sm_addr).await.unwrap();
    let flushed = wait_for_flushed(&sm_client2, stream_id, Duration::from_secs(30)).await;
    assert!(
        flushed,
        "staleness scan should trigger DR flush within timeout"
    );

    // Verify S3 object.
    let extents = sm_client2.describe_stream(stream_id, 0).await.unwrap();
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

// ─── Test 4: Stateless cold S3 read after all original replicas are replaced ─

#[tokio::test]
#[serial]
async fn cold_read_succeeds_after_all_original_replicas_replaced() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, store) =
        setup_cluster_with_s3(2, &profile, &bucket, &namespace, path_style).await;

    // 1. Create RF=2 S3 stream, append 50 messages, seal, and wait until Flushed.
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, _epoch, _primary_addr) = cluster
        .create_stream(
            "test-stateless-cold-read",
            2,
            StorageClass::S3,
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

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    sm_client.seal(stream_id, Epoch(1)).await.expect("seal");

    let flushed = wait_for_flushed(&sm_client, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed within 30s");

    let extents = sm_client.describe_stream(stream_id, 0).await.unwrap();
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
        &sm_addrs, &profile, &bucket, &namespace, path_style,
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

#[tokio::test]
#[serial]
async fn cold_read_succeeds_after_same_address_en_restart() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, store) =
        setup_cluster_with_s3(2, &profile, &bucket, &namespace, path_style).await;

    // 1. Create RF=2 S3 stream via ClusterClient and append 30 messages.
    //    This populates ClusterClient's en_pool with a TCP connection to `primary_addr`.
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, _epoch, primary_addr) = cluster
        .create_stream(
            "test-same-addr-restart-cold-read",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");

    for i in 0..30usize {
        cluster
            .append(stream_id, Bytes::from(format!("restart-msg-{i}")))
            .await
            .expect("append");
    }

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    sm_client.seal(stream_id, Epoch(1)).await.expect("seal");

    let flushed = wait_for_flushed(&sm_client, stream_id, Duration::from_secs(30)).await;
    assert!(flushed, "extent should be flushed within 30s");

    let extents = sm_client.describe_stream(stream_id, 0).await.unwrap();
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
    let mut restart_cfg = en_config_with_s3(&sm_addrs, &profile, &bucket, &namespace, path_style);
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

// ─── Test 6: Graceful SIGTERM shutdown drains sealed S3 flushes before exit ─

#[tokio::test]
#[serial]
async fn graceful_shutdown_drains_sealed_s3_flushes_before_exit() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    // Single RF=1 S3 node so there is NO secondary DR fallback: the ONLY way
    // the sealed extents reach S3 and SM marks them Flushed is if Primary's
    // graceful `stop()` drains its S3 flusher + UpdateExtentFlushed before Disconnect.
    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(1, &profile, &bucket, &namespace, path_style).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, epoch, primary_addr) = sm_client
        .create_stream(
            "test-graceful-shutdown-s3-drain",
            1,
            StorageClass::S3,
            ExtentPolicy {
                min_capacity: 2048,
                max_capacity: 2048,
                cache: 4,
                scale_factor: 2,
                enable_extent_pool: false,
            },
        )
        .await
        .expect("create_stream");

    // Append enough records to trigger multiple autonomous extent seals back-to-back,
    // then seal via SM and IMMEDIATELY call `primary_en.stop().await` without waiting.
    let en_client = StreamClient::connect(&primary_addr).await.unwrap();
    let payload = Bytes::from(vec![b'x'; 256]);
    for _ in 0..20 {
        en_client
            .append(stream_id, epoch, payload.clone())
            .await
            .expect("append");
    }
    sm_client.seal(stream_id, epoch).await.expect("seal");

    let primary_en = en_map.remove(&primary_addr).expect("primary EN in map");
    primary_en.stop().await;

    // Immediately after `stop()` returns, every sealed extent must ALREADY be
    // Flushed in SM metadata and readable from S3 (no secondary exists to DR-flush).
    let extents = sm_client.describe_stream(stream_id, 0).await.unwrap();
    let flushed_extents: Vec<_> = extents
        .iter()
        .filter(|e| e.state == ExtentState::Flushed)
        .collect();
    let sealed_remaining: Vec<_> = extents
        .iter()
        .filter(|e| e.state == ExtentState::Sealed)
        .collect();
    assert!(
        !flushed_extents.is_empty(),
        "expected at least one flushed extent after graceful shutdown; extents={extents:?}"
    );
    assert!(
        sealed_remaining.is_empty(),
        "graceful shutdown must drain all sealed extents before exit; remaining sealed={sealed_remaining:?}"
    );

    let mut total_records = 0u32;
    for ext in &flushed_extents {
        let key = ext
            .s3_key
            .as_deref()
            .expect("flushed extent must carry s3_key");
        assert!(s3.exists(key).await, "S3 object {key} must exist");
        let data = s3.get_object(key).await.expect("get_object");
        let header = S3ExtentFooter::decode(&data).expect("decode header");
        total_records += header.entry_count;
        let _ = s3.delete_object(key).await;
    }
    assert_eq!(
        total_records, 20,
        "all 20 appended records must be durably flushed to S3 before stop() returns"
    );

    sm.stop().await;
    info!("[test] graceful_shutdown_drains_sealed_s3_flushes_before_exit: PASSED");
}

// ─── Test 7: Idle S3 stream recovers after TimeBasedFlush + TTL eviction (CARBON-003) ─

#[tokio::test]
#[serial]
async fn carbon_003_idle_s3_stream_recovers_after_time_based_flush_and_ttl_eviction_rf2_and_rf3() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 400,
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
            s3_profile: profile.clone(),
            s3_bucket: bucket.clone(),
            s3_namespace: namespace.clone(),
            s3_path_style: path_style,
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
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    let mut created_keys: Vec<String> = Vec::new();

    // Create 2 initial RF=2 S3 streams:
    // - s_resume (RF=2): verifies resumed appends after TimeBasedFlush + TTL eviction on live Primary
    // - s_rf2 (RF=2): verifies Primary kill + seal + recovery after TimeBasedFlush + TTL eviction
    let (s_resume, _, _, _) = cluster
        .create_stream(
            "carbon003-rf2-resume",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (s_rf2, _, _, pri_rf2) = cluster
        .create_stream(
            "carbon003-rf2-failover",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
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
            let exts = sm_client.describe_stream(sid, 0).await.unwrap();
            let has_flushed_e1 = exts
                .iter()
                .any(|e| e.state == ExtentState::Flushed && e.end_offset == 20);
            let has_active_e2 = exts
                .iter()
                .any(|e| e.state == ExtentState::Active && e.start_offset == 20);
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

    let (s_rf3, _, _, pri_rf3) = cluster
        .create_stream(
            "carbon003-rf3-failover",
            3,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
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
        let exts = sm_client.describe_stream(s_rf3, 0).await.unwrap();
        let has_flushed_e1 = exts
            .iter()
            .any(|e| e.state == ExtentState::Flushed && e.end_offset == 20);
        let has_active_e2 = exts
            .iter()
            .any(|e| e.state == ExtentState::Active && e.start_offset == 20);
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
        "[test] carbon_003_idle_s3_stream_recovers_after_time_based_flush_and_ttl_eviction_rf2_and_rf3: PASSED"
    );
}

// ─── Test 8: Graceful stop disconnects immediately (<1s) while slow S3 upload drains RF=1 active extent (CARBON-004) ─

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_004_graceful_stop_disconnects_immediately_and_flushes_rf1_active_s3_extent() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::io::AsyncReadExt;

    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    // Resolve upstream S3 host:port (e.g. "http://127.0.0.1:9000" -> "127.0.0.1:9000").
    let orig_endpoint =
        std::env::var("AWS_ENDPOINT_URL").unwrap_or_else(|_| "http://127.0.0.1:9000".to_string());
    let upstream_host_port = orig_endpoint
        .strip_prefix("http://")
        .unwrap_or(&orig_endpoint)
        .trim_end_matches('/')
        .to_string();

    // Spawn a transparent TCP proxy to Silo that injects a 3-second delay on S3 PUT uploads
    // once `delay_puts` is armed.
    let delay_puts = Arc::new(AtomicBool::new(false));
    let delay_puts_srv = Arc::clone(&delay_puts);
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let upstream_for_proxy = upstream_host_port.clone();
    let proxy_task = tokio::spawn(async move {
        while let Ok((mut client_sock, _)) = proxy_listener.accept().await {
            let upstream = upstream_for_proxy.clone();
            let flag = Arc::clone(&delay_puts_srv);
            tokio::spawn(async move {
                let mut peek_buf = [0u8; 8];
                if let Ok(n) = client_sock.peek(&mut peek_buf).await
                    && n >= 4
                    && &peek_buf[..4] == b"PUT "
                    && flag.load(Ordering::Acquire)
                {
                    sleep(Duration::from_secs(3)).await;
                }
                if let Ok(mut upstream_sock) = tokio::net::TcpStream::connect(&upstream).await {
                    let _ =
                        tokio::io::copy_bidirectional(&mut client_sock, &mut upstream_sock).await;
                } else {
                    let mut drain = [0u8; 64];
                    let _ = client_sock.read(&mut drain).await;
                }
            });
        }
    });

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 250,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 5000,
        ..StreamManagerConfig::default()
    };
    let store = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&store, Duration::from_secs(5)).await;

    let sm_addrs = vec![sm_addr.clone()];
    // Start en1 pointing at the 3s-PUT-delay proxy (restore AWS_ENDPOINT_URL right after!).
    let en1 = {
        let proxy_url = format!("http://{proxy_addr}");
        // SAFETY: #[serial] test; restored immediately after S3Client::new finishes in start().
        unsafe {
            std::env::set_var("AWS_ENDPOINT_URL", &proxy_url);
        }
        let en = ExtentNode::start(en_config_with_s3(
            &sm_addrs, &profile, &bucket, &namespace, path_style,
        ))
        .await;
        unsafe {
            std::env::set_var("AWS_ENDPOINT_URL", &orig_endpoint);
        }
        en
    };
    let en1_addr = en1.addr().to_string();
    sleep(Duration::from_millis(600)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // 1. Create RF=1 S3 stream while ONLY en1 is alive -> guaranteed on en1!
    let (s_rf1, _, _, pri_rf1) = cluster
        .create_stream(
            "carbon004-rf1-active-s3",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(pri_rf1, en1_addr);

    // Append 15 records into s_rf1's Active extent WITHOUT calling sm.seal()!
    for i in 0..15u64 {
        let r = cluster
            .append(s_rf1, Bytes::from(format!("rf1-active-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Start en2 and en3, then bias primaries onto them so en1 becomes the
    // least-loaded primary candidate for s_rf2. A fixed dummy count is flaky:
    // brand-new nodes score a neutral 0.5 until metrics arrive, so dummies can
    // pile onto en1 and leave it as an RF=2 secondary — stopping en1 then
    // triggers under-replication seal while the primary is still writable,
    // and ClusterClient's Broken-pipe retry returns Offset(11) instead of 10.
    let en2 = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &profile, &bucket, &namespace, path_style,
    ))
    .await;
    let en3 = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &profile, &bucket, &namespace, path_style,
    ))
    .await;
    sleep(Duration::from_millis(700)).await;

    let mut off_en1 = 0u32;
    let mut dummy = 0u32;
    while off_en1 < 2 && dummy < 16 {
        let (_, _, _, pri) = cluster
            .create_stream(
                &format!("carbon004-dummy-{dummy}"),
                1,
                StorageClass::Memory,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        if pri != en1_addr {
            off_en1 += 1;
        }
        dummy += 1;
    }
    assert!(
        off_en1 >= 2,
        "CARBON-004 setup: need >=2 dummy primaries off en1 to bias s_rf2 onto en1 (got {off_en1})"
    );
    let (s_rf2, _, _, pri_rf2) = cluster
        .create_stream(
            "carbon004-rf2-failover",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    info!("[test] s_rf2 primary={pri_rf2} (en1={en1_addr}, dummies_off_en1={off_en1}/{dummy})");
    assert_eq!(
        pri_rf2, en1_addr,
        "CARBON-004 requires s_rf2 primary on en1 so Disconnect triggers primary failover"
    );
    for i in 0..10u64 {
        let r = cluster
            .append(s_rf2, Bytes::from(format!("rf2-before-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // 2. Arm the 3s S3 PUT delay on en1 and initiate graceful `en1.stop()`.
    delay_puts.store(true, Ordering::Release);
    let stop_started = tokio::time::Instant::now();
    let stop_handle = tokio::spawn(async move {
        en1.stop().await;
    });

    // Criterion (a): SM MUST mark en1 Dead in < 1s WITHOUT waiting for the 3s S3 PUT!
    let dead_deadline = stop_started + Duration::from_millis(950);
    let mut marked_dead_at = None;
    while tokio::time::Instant::now() < dead_deadline {
        if !store.is_node_alive_by_addr(&en1_addr).await.unwrap() {
            marked_dead_at = Some(stop_started.elapsed());
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let dead_elapsed = marked_dead_at.expect(
        "CARBON-004(a): en1 must be marked Dead within <1s during graceful stop despite 3s S3 upload",
    );
    assert!(
        !stop_handle.is_finished(),
        "en1.stop() should still be draining the 3s S3 PUT when Disconnect completed at {dead_elapsed:?}"
    );
    info!("[test] en1 marked Dead in {dead_elapsed:?} while 3s S3 PUT still in flight");

    // Verify s_rf2 remains writable (fails over onto en2/en3 without waiting 3s!).
    let r_during = cluster
        .append(s_rf2, Bytes::from_static(b"rf2-during-en1-s3-drain"))
        .await
        .expect("s_rf2 append must succeed while en1 is draining S3");
    assert_eq!(r_during.offset, Offset(10));

    // Criterion (b): Wait for en1.stop() to finish (~3s) and verify s_rf1's Active
    // extent was sealed, uploaded to S3, and marked Flushed in MySQL!
    stop_handle.await.unwrap();

    let rf1_exts = sm_client.describe_stream(s_rf1, 0).await.unwrap();
    let flushed_ext = rf1_exts
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .unwrap_or_else(|| {
            panic!(
                "CARBON-004(b): RF=1 S3 active extent must be Flushed in MySQL when stop() returns: {rf1_exts:?}"
            )
        });
    assert_eq!(flushed_ext.start_offset, 0);
    assert_eq!(flushed_ext.end_offset, 15);
    let s3_key_rf1 = flushed_ext
        .s3_key
        .as_deref()
        .expect("Flushed RF=1 extent must carry s3_key");
    assert!(
        s3.exists(s3_key_rf1).await,
        "S3 object {s3_key_rf1} must exist"
    );
    let raw_obj = s3.get_object(s3_key_rf1).await.unwrap();
    let hdr = S3ExtentFooter::decode(&raw_obj).unwrap();
    assert_eq!(hdr.entry_count, 15);

    // Cold read all 15 RF=1 records via surviving en2/en3!
    let cold_recs = cluster
        .read(s_rf1, Offset(0), 15)
        .await
        .expect("stateless S3 cold read on surviving ENs must return all 15 RF=1 records");
    assert_eq!(cold_recs.len(), 15);
    for (i, rec) in cold_recs.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("rf1-active-{i}").as_bytes());
    }

    let _ = s3.delete_object(s3_key_rf1).await;
    for e in sm_client.describe_stream(s_rf2, 0).await.unwrap() {
        if let Some(ref k) = e.s3_key {
            let _ = s3.delete_object(k).await;
        }
    }
    proxy_task.abort();
    en2.stop().await;
    en3.stop().await;
    sm.stop().await;
    info!(
        "[test] carbon_004_graceful_stop_disconnects_immediately_and_flushes_rf1_active_s3_extent: PASSED"
    );
}

// ─── Test 9: RF=1 staleness scan rescues stranded sealed extent (CARBON-005) ─

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_005_rf1_staleness_scan_rescues_stranded_sealed_extent() {
    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 400,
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
        &sm_addrs, &profile, &bucket, &namespace, path_style,
    ))
    .await;
    sleep(Duration::from_millis(700)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // Create RF=1 S3 stream and append 12 records into E1 (Active in EN RAM).
    let (stream_id, e1, _, _) = cluster
        .create_stream(
            "carbon005-rf1-staleness-rescue",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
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
            0,
            12,
            0,
            0,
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

    let exts = sm_client.describe_stream(stream_id, 0).await.unwrap();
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
    info!("[test] carbon_005_rf1_staleness_scan_rescues_stranded_sealed_extent: PASSED");
}

// ─── Test 10: Rolling restart across 3 ExtentNodes gated by /readyz (CARBON-009) ─

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_009_rolling_restart_readyz_gate_preserves_all_rf2_s3_writes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn http_get_status(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
        let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        conn.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        conn.read_to_string(&mut raw).await.unwrap();
        let code = raw
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        (code, raw)
    }

    fn alloc_ephemeral_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port()
    }

    support::init_logging("info");
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_health_port = alloc_ephemeral_port();
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: sm_health_port,
        heartbeat_check_interval_ms: 300,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 2000,
        ..StreamManagerConfig::default()
    };
    let meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let sm_health_addr = sm
        .health_addr()
        .expect("StreamManager health server must be bound");
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    // Verify SM /healthz and /readyz return 200 OK.
    assert_eq!(http_get_status(sm_health_addr, "/healthz").await.0, 200);
    assert_eq!(http_get_status(sm_health_addr, "/readyz").await.0, 200);

    let sm_addrs = vec![sm_addr.clone()];
    let sm_health_addrs = vec![sm_health_addr.to_string()];
    let start_en = |node_id: &str, metrics_port: u16| {
        let mut cfg = en_config_with_s3(&sm_addrs, &profile, &bucket, &namespace, path_style);
        cfg.node_id = node_id.to_string();
        cfg.metrics_port = metrics_port;
        cfg.stream_manager_health_addrs = sm_health_addrs.clone();
        ExtentNode::start(cfg)
    };

    let mut pods: Vec<(String, u16, Option<ExtentNode>)> = vec![
        ("roll-en-0".into(), alloc_ephemeral_port(), None),
        ("roll-en-1".into(), alloc_ephemeral_port(), None),
        ("roll-en-2".into(), alloc_ephemeral_port(), None),
    ];
    for (nid, mport, slot) in &mut pods {
        *slot = Some(start_en(nid, *mport).await);
    }
    sleep(Duration::from_millis(700)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    let (stream_id, _, _, _) = cluster
        .create_stream(
            "carbon009-rolling-restart-rf2",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    let mut next_expected: u64 = 0;
    let mut append_wave = |count: u64| {
        let start = next_expected;
        next_expected += count;
        start..next_expected
    };

    // Initial wave before rolling restart.
    for i in append_wave(10) {
        let r = cluster
            .append(stream_id, Bytes::from(format!("roll-msg-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Verify `/readyz` blocks (503) if an S3 Sealed extent has only 1 surviving copy:
    // check directly via `?exclude_node=` against a replica hosting the active RF=2 extent!
    let initial_exts = sm_client.describe_stream(stream_id, 0).await.unwrap();
    let active_primary_addr = initial_exts[0]
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    let active_primary_nid = pods
        .iter()
        .find(|(_, _, en)| en.as_ref().unwrap().addr().to_string() == active_primary_addr)
        .unwrap()
        .0
        .clone();
    let (exclude_code, exclude_body) = http_get_status(
        sm_health_addr,
        &format!("/cluster/drain-safe?exclude_node={active_primary_nid}"),
    )
    .await;
    assert_eq!(
        exclude_code, 503,
        "excluding RF=2 active replica must report unsafe (503): {exclude_body}"
    );

    // Perform a full 3-pod StatefulSet rolling restart (roll-en-2 -> roll-en-1 -> roll-en-0),
    // waiting strictly on each restarted pod's `/readyz` == 200 OK before rolling the next pod!
    for idx in (0..3).rev() {
        let (nid, mport) = (pods[idx].0.clone(), pods[idx].1);
        info!("[test] rolling restart step: stopping {nid}");
        pods[idx].2.take().unwrap().stop().await;

        // Restart fresh empty pod with same node_id and metrics_port.
        pods[idx].2 = Some(start_en(&nid, mport).await);
        let ready_addr = pods[idx].2.as_ref().unwrap().metrics_addr().unwrap();

        // Wait until `/readyz` returns 200 OK (proving failover completed AND all
        // single-copy Sealed S3 extents reached Flushed!).
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let (code, body) = http_get_status(ready_addr, "/readyz").await;
            if code == 200 {
                info!("[test] {nid} /readyz returned 200 OK");
                break;
            }
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "timed out waiting for {nid} /readyz == 200 OK; last response: {code} {body}"
            );
            sleep(Duration::from_millis(150)).await;
        }

        // Write a new wave of records after each pod rolls!
        for i in append_wave(10) {
            let r = cluster
                .append(stream_id, Bytes::from(format!("roll-msg-{i}")))
                .await
                .unwrap_or_else(|e| panic!("append {i} after rolling {nid} failed: {e}"));
            assert_eq!(r.offset, Offset(i));
        }
    }

    // Verify 100% of sealed extents reached Flushed and 0 acknowledged records were lost!
    let final_exts = sm_client.describe_stream(stream_id, 0).await.unwrap();
    let sealed_unflushed: Vec<_> = final_exts
        .iter()
        .filter(|e| e.state == ExtentState::Sealed && e.end_offset > e.start_offset)
        .collect();
    assert!(
        sealed_unflushed.is_empty(),
        "CARBON-009: every sealed extent must reach Flushed during rolling restart: {final_exts:?}"
    );

    let all_recs = cluster
        .read(stream_id, Offset(0), next_expected as u16)
        .await
        .expect("all records written across 3-pod rolling restart must be readable");
    assert_eq!(all_recs.len(), next_expected as usize);
    for (i, rec) in all_recs.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("roll-msg-{i}").as_bytes());
    }

    for ext in &final_exts {
        if let Some(ref k) = ext.s3_key {
            let _ = s3.delete_object(k).await;
        }
    }
    for (_, _, en) in pods {
        if let Some(en) = en {
            en.stop().await;
        }
    }
    sm.stop().await;
    info!(
        "[test] carbon_009_rolling_restart_readyz_gate_preserves_all_rf2_s3_writes: PASSED ({next_expected} records verified)"
    );
}

/// CARBON-016: When a Sealed S3 extent cannot reach canonical `Flushed` because
/// only a lagging replica survives (and eventually 0 replicas survive):
/// 1. The lagging replica uploads its partial DR object (`0_3.dat`) ONCE and
///    skips redundant S3 PUTs on subsequent `FlushExtent` RPCs.
/// 2. Stream Manager's `flush_stale_extents` filters out Dead replicas, applies
///    per-extent backoff, and escalates `unrecoverable_sealed_extents_count()`.
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_016_unrecoverable_sealed_extent_partial_dedup_and_escalation() {
    support::init_logging("info");

    let (profile, bucket, namespace, path_style) = s3_test_config();
    let mut cfg = sm_config_fast();
    // Prevent background heartbeat checker from racing with our manual `flush_stale_extents` calls.
    cfg.flush_staleness_threshold_ms = 600_000;
    let meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en_cfg = en_config_with_s3(
        std::slice::from_ref(&sm_addr),
        &profile,
        &bucket,
        &namespace,
        path_style,
    );
    let s3 = S3Client::new(&en_cfg).await.expect("S3Client");
    verify_s3_connectivity(&s3, &namespace).await;

    let en = ExtentNode::start(en_cfg).await;
    let en_addr = en.addr().to_string();
    sleep(Duration::from_millis(600)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, extent_id, epoch, primary_addr) = sm_client
        .create_stream(
            "carbon016-unrecoverable-partial",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(primary_addr, en_addr);

    // Write 3 records ([0, 3)) to the EN.
    let en_client = StreamClient::connect(&en_addr).await.unwrap();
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
            0,
            10,
            0,
            0,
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
