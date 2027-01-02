#![allow(dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::StreamClient;
use common::config::ExtentNodeConfig;
use common::types::{Epoch, ExtentId, ExtentState, NodeState, Offset, StreamId};
use extent_node::s3::S3Client;
use futures_util::{SinkExt, StreamExt};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_util::codec::Framed;

pub(crate) async fn send_raw_frame(addr: &str, frame: Frame) -> Frame {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut framed = Framed::new(stream, FrameCodec);
    framed.send(frame).await.unwrap();
    framed.next().await.unwrap().unwrap()
}

/// Resolve local S3 endpoint and region overrides when `AWS_ENDPOINT_URL` is not
/// explicitly configured in the environment. Never mutates process env vars.
fn s3_test_endpoint_and_region() -> (String, String) {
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

/// Configure local S3 test endpoint defaults when `AWS_ENDPOINT_URL` is not set.
/// Credentials are supplied via environment variables (`AWS_ACCESS_KEY_ID` /
/// `AWS_SECRET_ACCESS_KEY`) or standard cloud credential providers.
pub(crate) fn s3_test_config() -> (String, String, bool) {
    let using_local_defaults = std::env::var_os("AWS_ENDPOINT_URL").is_none();

    let bucket = std::env::var("S3_BUCKET").unwrap_or_else(|_| {
        if using_local_defaults {
            "lake-stream-test".to_string()
        } else {
            "lake-stream-1251570987".to_string()
        }
    });
    let path_style = std::env::var("AWS_S3_ADDRESSING_STYLE")
        .map(|v| v.eq_ignore_ascii_case("path"))
        .unwrap_or(using_local_defaults);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let namespace = format!("isolate-test-{nanos}");
    (bucket, namespace, path_style)
}

pub(crate) async fn ensure_s3_bucket(cfg: &ExtentNodeConfig) {
    let s3 = S3Client::new(&cfg.object_storage)
        .await
        .expect("S3 client init failed — ensure local Silo/MinIO or AWS env is configured");
    let check_key = format!("{}/__connectivity_check__", cfg.object_storage.s3_namespace);
    s3.put_object(&check_key, b"ok".to_vec())
        .await
        .expect("S3 connectivity check failed");
    let _ = s3.delete_object(&check_key).await;
}

pub(crate) fn make_en_cfg(
    sm_addr: &str,
    node_id: &str,
    heartbeat_interval_ms: u32,
    s3: Option<&(String, String, bool)>,
) -> ExtentNodeConfig {
    let mut cfg = ExtentNodeConfig {
        node_id: node_id.to_string(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms,
        ..Default::default()
    };
    if let Some((bucket, ns, path_style)) = s3 {
        let (s3_endpoint, s3_region) = s3_test_endpoint_and_region();
        cfg.object_storage.s3_bucket = bucket.clone();
        cfg.object_storage.s3_endpoint = s3_endpoint;
        cfg.object_storage.s3_region = s3_region;
        cfg.object_storage.s3_namespace = ns.clone();
        cfg.object_storage.s3_path_style = *path_style;
    }
    cfg
}

pub(crate) async fn wait_nodes_registered(
    sm_client: &StreamClient,
    expected: usize,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(nodes) = sm_client.describe_node(None).await
            && nodes.iter().filter(|n| n.state == NodeState::Alive).count() >= expected
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} Alive nodes"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub(crate) async fn wait_node_drained(sm_client: &StreamClient, node_id: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(nodes) = sm_client.describe_node(Some(node_id)).await
            && let Some(n) = nodes.first()
            && n.state == NodeState::Draining
            && n.active_primary_count == 0
            && n.active_secondary_count == 0
            && n.unflushed_immutable_s3_count == 0
            && n.drain_safe
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for node {node_id} to drain"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

pub(crate) async fn wait_counter_at_least(counter: &AtomicU64, target: u64, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    while counter.load(Ordering::Acquire) < target {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for counter {} to reach {target}",
            counter.load(Ordering::Acquire)
        );
        sleep(Duration::from_millis(10)).await;
    }
}

pub(crate) async fn wait_extent_flushed(
    sm_client: &StreamClient,
    stream_id: StreamId,
    extent_id: u32,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(extents) = sm_client
            .describe_stream(stream_id, 0, sm_client.request_timeout())
            .await
            && extents
                .iter()
                .any(|e| e.extent_id == extent_id && e.state == ExtentState::Flushed)
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for stream {stream_id} extent {extent_id} to reach Flushed"
        );
        sleep(Duration::from_millis(100)).await;
    }
}

/// Send a gapped `Forward` frame directly to a Secondary to trigger
/// `quarantine_forwarding(stream_id, epoch)` (no Watermark returned).
pub(crate) async fn quarantine_secondary_via_gap(
    secondary_addr: &str,
    stream_id: StreamId,
    extent_id: ExtentId,
    epoch: Epoch,
) {
    let stream = TcpStream::connect(secondary_addr).await.unwrap();
    let mut framed = Framed::new(stream, FrameCodec);
    let gap = Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id,
            epoch,
            offset: Offset(999),
            byte_pos: 99_999,
            offset_span: 1,
            timestamp_ms: 1_000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"quarantine-gap")),
    );
    framed.send(gap).await.unwrap();
    // Give the Secondary a moment to process the gapped Forward and set quarantine.
    sleep(Duration::from_millis(50)).await;
}
