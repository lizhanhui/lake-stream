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

use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Duration;

use serial_test::serial;

use bytes::Bytes;
use client::StreamClient;
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, StorageClass, StreamId};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use extent_node::s3_codec::{S3ExtentHeader, s3_key};
use log::info;
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tokio::time::sleep;

fn init_tracing() {
    lake_stream::telemetry::init_logging("info");
}

async fn clean_database(mysql_url: &str) {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(mysql_url)
        .await
        .expect("failed to connect for cleanup");
    for table in &[
        "stream_replica",
        "extent",
        "stream_sequence",
        "stream",
        "node_metrics",
        "stream_manager_leadership",
        "node",
        "refinery_schema_history",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("drop {table}: {e}"));
    }
    pool.close().await;

    let store = MetadataStore::connect(mysql_url)
        .await
        .expect("connect for migration");
    store.migrate().await.expect("migration failed");
}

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

async fn poll_leader(store: &MetadataStore, timeout: Duration) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(Some(leader)) = store.get_leader().await {
            return leader;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("timed out waiting for leadership acquisition");
        }
        sleep(Duration::from_millis(100)).await;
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
    let mysql_url = sm_cfg.mysql_url();
    clean_database(&mysql_url).await;

    let store = MetadataStore::connect(&mysql_url)
        .await
        .expect("metadata connect");
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    info!("[setup] SM started on {sm_addr}");

    poll_leader(&store, Duration::from_secs(5)).await;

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
    init_tracing();
    let (profile, bucket, namespace, path_style) = s3_test_config();

    // Verify S3 is reachable before setting up cluster (fails fast on misconfiguration).
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, en_map, _store) =
        setup_cluster_with_s3(2, &profile, &bucket, &namespace, path_style).await;

    // Create stream RF=2, StorageClass::S3.
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, _epoch, primary_addr) = sm_client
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
    let appended = append_messages(&client, stream_id, Epoch(0), 0, 100).await;
    assert_eq!(appended, 100, "should append all 100 messages");
    info!("[test] Appended 100 messages");

    // Seal via SM.
    let seal_result = sm_client.seal(stream_id, Epoch(0)).await;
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
    let header = S3ExtentHeader::decode(&data).expect("decode header");
    assert_eq!(header.record_count, 100);
    assert_eq!(header.start_offset, flushed_extent.start_offset);
    assert_eq!(header.end_offset, flushed_extent.end_offset);
    info!("[test] S3 object verified: {} records", header.record_count);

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
    init_tracing();
    let (profile, bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&profile, &bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(3, &profile, &bucket, &namespace, path_style).await;

    // Create stream RF=3.
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _eid, _epoch, primary_addr) = sm_client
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
    let appended = append_messages(&client, stream_id, Epoch(0), 0, 50).await;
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
    let seal_result = sm_client2.seal(stream_id, Epoch(0)).await;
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
    let header = S3ExtentHeader::decode(&data).expect("decode header");
    assert!(
        header.record_count >= 50,
        "should have at least 50 records, got {}",
        header.record_count,
    );
    info!("[test] DR flush verified: {} records", header.record_count);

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
    init_tracing();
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
