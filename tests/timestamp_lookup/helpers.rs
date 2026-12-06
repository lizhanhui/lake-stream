#![allow(dead_code)]

use std::sync::OnceLock;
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

/// Default to a local S3 endpoint (`http://127.0.0.1:9000`, path-style, bucket
/// `lake-stream-test`) when neither `AWS_ENDPOINT_URL` nor `AWS_PROFILE` is
/// explicitly configured in the environment. Credentials are supplied via
/// environment variables (`AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`) or
/// standard AWS credential providers.
pub(crate) fn s3_test_config() -> (String, String, String, bool) {
    static USING_LOCAL_DEFAULTS: OnceLock<bool> = OnceLock::new();
    let using_local_defaults = *USING_LOCAL_DEFAULTS.get_or_init(|| {
        let explicit_s3 = std::env::var_os("AWS_ENDPOINT_URL").is_some()
            || std::env::var_os("AWS_PROFILE").is_some();
        if !explicit_s3 {
            // SAFETY: All tests in this integration binary are `#[serial]`, and this runs once
            // before any ExtentNode or S3Client is constructed.
            unsafe {
                std::env::set_var("AWS_ENDPOINT_URL", "http://127.0.0.1:9000");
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

pub(crate) async fn wait_for_flushed_count(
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
