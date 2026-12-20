#![allow(dead_code)]

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use client::StreamClient;
use common::types::{ExtentState, StreamId};
use tokio::time::sleep;

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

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
    let namespace = format!("ts-test-{}", std::process::id());
    (bucket, namespace, path_style)
}

pub(crate) async fn wait_for_flushed_count(
    sm_client: &StreamClient,
    stream_id: StreamId,
    min_flushed: usize,
    timeout: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if let Ok(extents) = sm_client
            .describe_stream(stream_id, 0, sm_client.request_timeout())
            .await
        {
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
