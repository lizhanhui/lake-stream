#![allow(dead_code)]

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use client::StreamClient;
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentState, StreamId};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use log::info;
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tokio::time::sleep;

use crate::support;

/// Resolve local S3 endpoint and region overrides when `AWS_ENDPOINT_URL` is not
/// explicitly configured in the environment. Never mutates process env vars.
pub(crate) fn s3_test_endpoint_and_region() -> (String, String) {
    let explicit_s3 = std::env::var_os("AWS_ENDPOINT_URL").is_some();
    if !explicit_s3 {
        let region = std::env::var("AWS_REGION")
            .ok()
            .filter(|v| !v.is_empty())
            .or_else(|| {
                std::env::var("AWS_DEFAULT_REGION")
                    .ok()
                    .filter(|v| !v.is_empty())
            })
            .unwrap_or_else(|| "us-east-1".to_string());
        ("http://127.0.0.1:9000".to_string(), region)
    } else {
        (String::new(), String::new())
    }
}

/// Default to a local S3 endpoint (`http://127.0.0.1:9000`, path-style, bucket
/// `lake-stream-test`) when `AWS_ENDPOINT_URL` is not explicitly configured in the
/// environment. Credentials are supplied via environment variables
/// (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`) or standard cloud credential providers.
///
/// Returns `(bucket, namespace, path_style)`.
pub(crate) fn s3_test_config() -> (String, String, bool) {
    let using_local_defaults = std::env::var_os("AWS_ENDPOINT_URL").is_none();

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
    (bucket, namespace, path_style)
}

/// Fail fast with the underlying S3 error if the endpoint, credentials, or bucket are unreachable.
pub(crate) async fn verify_s3_connectivity(s3: &S3Client, namespace: &str) {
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
pub(crate) fn sm_config_fast() -> StreamManagerConfig {
    StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 5000, // 5s for fast test
        ..StreamManagerConfig::default()
    }
}

/// EN config with S3 flush enabled.
pub(crate) fn en_config_with_s3(
    sm_addrs: &[String],
    bucket: &str,
    namespace: &str,
    path_style: bool,
) -> ExtentNodeConfig {
    let (s3_endpoint, s3_region) = s3_test_endpoint_and_region();
    ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: sm_addrs.to_vec(),
        heartbeat_interval_ms: 1000,
        object_storage: common::config::ObjectStorageConfig {
            s3_bucket: bucket.to_string(),
            s3_endpoint,
            s3_region,
            s3_namespace: namespace.to_string(),
            s3_path_style: path_style,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Create a direct S3 client for verification (outside the EN process).
pub(crate) async fn s3_client_for_test(
    bucket: &str,
    namespace: &str,
    path_style: bool,
) -> S3Client {
    let (s3_endpoint, s3_region) = s3_test_endpoint_and_region();
    let config = common::config::ObjectStorageConfig {
        s3_bucket: bucket.to_string(),
        s3_endpoint,
        s3_region,
        s3_namespace: namespace.to_string(),
        s3_path_style: path_style,
        ..Default::default()
    };
    S3Client::new(&config)
        .await
        .expect("S3Client should initialize (s3_bucket is not empty)")
}

/// Poll `describe_stream` until any sealed extent transitions to Flushed.
pub(crate) async fn wait_for_flushed(
    sm_client: &StreamClient,
    stream_id: StreamId,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(extents) = sm_client
            .describe_stream(stream_id, 0, sm_client.request_timeout())
            .await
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
pub(crate) async fn setup_cluster_with_s3(
    en_count: usize,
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
        let en =
            ExtentNode::start(en_config_with_s3(&sm_addrs, bucket, namespace, path_style)).await;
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
pub(crate) async fn append_messages(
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
