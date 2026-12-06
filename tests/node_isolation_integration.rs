//! Integration tests for graceful ExtentNode decommissioning, isolation API,
//! `SIGTERM` self-isolation, C1/C2/I2/I3 regressions, and the `lsctl` admin CLI.

mod support;

use std::process::Command;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass, StreamId,
};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use futures_util::{SinkExt, StreamExt};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::net::TcpStream;
use tokio::time::sleep;
use tokio_util::codec::Framed;

async fn send_raw_frame(addr: &str, frame: Frame) -> Frame {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut framed = Framed::new(stream, FrameCodec);
    framed.send(frame).await.unwrap();
    framed.next().await.unwrap().unwrap()
}

/// Configure local Silo/MinIO S3 test defaults when no AWS env vars are set.
fn s3_test_config() -> (String, String, String, bool) {
    static INIT: OnceLock<bool> = OnceLock::new();
    let using_local_defaults = *INIT.get_or_init(|| {
        let explicit_s3 = std::env::var_os("AWS_ENDPOINT_URL").is_some()
            || std::env::var_os("AWS_PROFILE").is_some();
        if !explicit_s3 {
            // SAFETY: All tests in this integration binary are `#[serial]` and this runs
            // once before any ExtentNode or S3Client is constructed.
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
    (profile, bucket, namespace, path_style)
}

async fn ensure_s3_bucket(cfg: &ExtentNodeConfig) {
    let s3 = S3Client::new(cfg)
        .await
        .expect("S3 client init failed — ensure local Silo/MinIO or AWS env is configured");
    let check_key = format!("{}/__connectivity_check__", cfg.s3_namespace);
    s3.put_object(&check_key, b"ok".to_vec())
        .await
        .expect("S3 connectivity check failed");
    let _ = s3.delete_object(&check_key).await;
}

fn make_en_cfg(
    sm_addr: &str,
    node_id: &str,
    heartbeat_interval_ms: u32,
    s3: Option<&(String, String, String, bool)>,
) -> ExtentNodeConfig {
    let mut cfg = ExtentNodeConfig {
        node_id: node_id.to_string(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms,
        ..Default::default()
    };
    if let Some((profile, bucket, ns, path_style)) = s3 {
        cfg.s3_profile = profile.clone();
        cfg.s3_bucket = bucket.clone();
        cfg.s3_namespace = ns.clone();
        cfg.s3_path_style = *path_style;
    }
    cfg
}

async fn wait_nodes_registered(sm_client: &StreamClient, expected: usize, timeout: Duration) {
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

async fn wait_node_drained(sm_client: &StreamClient, node_id: &str, timeout: Duration) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(nodes) = sm_client.describe_node(Some(node_id)).await
            && let Some(n) = nodes.first()
            && n.state == NodeState::Draining
            && n.active_primary_count == 0
            && n.active_secondary_count == 0
            && n.unflushed_sealed_s3_count == 0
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

async fn wait_counter_at_least(counter: &AtomicU64, target: u64, timeout: Duration) {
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

async fn wait_extent_flushed(
    sm_client: &StreamClient,
    stream_id: StreamId,
    extent_id: u32,
    timeout: Duration,
) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(extents) = sm_client.describe_stream(stream_id, 0).await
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

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn isolate_primary_and_secondary_under_live_writes_with_s3_flush_and_reexpand() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 250,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 1000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "en-2", 1000, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "en-3", 1000, Some(&s3))).await;
    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "en-4", 1000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 4, Duration::from_secs(5)).await;

    let cluster = Arc::new(ClusterClient::connect(&sm_addr).await.unwrap());
    let (s_rf3, _, ep_rf3, primary_rf3_addr) = cluster
        .create_stream("iso-rf3", 3, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    let (s_rf1, _, ep_rf1, _) = cluster
        .create_stream("iso-rf1", 1, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    assert_eq!(ep_rf3, Epoch(1));
    assert_eq!(ep_rf1, Epoch(1));

    for i in 0..20u64 {
        let r3 = cluster
            .append(s_rf3, Bytes::from(format!("rf3-msg-{i}")))
            .await
            .unwrap();
        assert_eq!(r3.offset, Offset(i));
        let r1 = cluster
            .append(s_rf1, Bytes::from(format!("rf1-msg-{i}")))
            .await
            .unwrap();
        assert_eq!(r1.offset, Offset(i));
    }

    // Spawn live concurrent writers for both streams during scheduled isolation.
    let stop_writers = Arc::new(AtomicBool::new(false));
    let rf3_written = Arc::new(AtomicU64::new(20));
    let rf1_written = Arc::new(AtomicU64::new(20));
    let write_errors = Arc::new(AtomicU64::new(0));

    let w_cluster3 = Arc::clone(&cluster);
    let w_stop3 = Arc::clone(&stop_writers);
    let w_cnt3 = Arc::clone(&rf3_written);
    let w_err3 = Arc::clone(&write_errors);
    let writer3 = tokio::spawn(async move {
        let mut seq = 20u64;
        while !w_stop3.load(Ordering::Relaxed) {
            match w_cluster3
                .append(s_rf3, Bytes::from(format!("rf3-msg-{seq}")))
                .await
            {
                Ok(res) => {
                    assert_eq!(res.offset, Offset(seq));
                    seq += 1;
                    w_cnt3.store(seq, Ordering::Release);
                }
                Err(e) => {
                    w_err3.fetch_add(1, Ordering::Relaxed);
                    panic!("rf3 live append failed at seq {seq}: {e}");
                }
            }
            sleep(Duration::from_millis(2)).await;
        }
    });

    let w_cluster1 = Arc::clone(&cluster);
    let w_stop1 = Arc::clone(&stop_writers);
    let w_cnt1 = Arc::clone(&rf1_written);
    let w_err1 = Arc::clone(&write_errors);
    let writer1 = tokio::spawn(async move {
        let mut seq = 20u64;
        while !w_stop1.load(Ordering::Relaxed) {
            match w_cluster1
                .append(s_rf1, Bytes::from(format!("rf1-msg-{seq}")))
                .await
            {
                Ok(res) => {
                    assert_eq!(res.offset, Offset(seq));
                    seq += 1;
                    w_cnt1.store(seq, Ordering::Release);
                }
                Err(e) => {
                    w_err1.fetch_add(1, Ordering::Relaxed);
                    panic!("rf1 live append failed at seq {seq}: {e}");
                }
            }
            sleep(Duration::from_millis(2)).await;
        }
    });

    wait_counter_at_least(&rf3_written, 25, Duration::from_secs(5)).await;
    wait_counter_at_least(&rf1_written, 25, Duration::from_secs(5)).await;

    // 1. Isolate the Primary of the RF=3 stream by address (3 Alive peers remain -> full RF=3).
    let iso_res = sm_client.isolate_node(&primary_rf3_addr).await.unwrap();
    assert_eq!(iso_res.state, NodeState::Draining);
    assert!(iso_res.streams_sealed >= 1);
    assert_eq!(iso_res.streams_failed, 0);
    assert_eq!(iso_res.streams_skipped, 0);
    assert_eq!(iso_res.streams_degraded, 0);
    assert_eq!(iso_res.remaining_active_extents, 0);
    wait_node_drained(&sm_client, &iso_res.node_id, Duration::from_secs(15)).await;

    let rf3_extents = sm_client.describe_stream(s_rf3, 0).await.unwrap();
    let active_rf3 = rf3_extents
        .iter()
        .find(|e| e.state == ExtentState::Active)
        .expect("s_rf3 should have an active extent");
    assert!(active_rf3.epoch.0 > 1);
    assert!(
        active_rf3
            .replicas
            .iter()
            .all(|r| r.node_addr != primary_rf3_addr),
        "isolated primary must not appear in new active epoch replicas: {:?}",
        active_rf3.replicas
    );
    assert_eq!(active_rf3.replicas.len(), 3);

    // 2a. Model 1: Isolate a Secondary of s_rf3 when 2 Alive nodes remain (N=3, RF=3):
    //     Planned mode shares the unified 0-bump Secondary rule — skips s_rf3 with
    //     zero epoch bumps and reports `drain_safe = true` (and unisolating restores
    //     3/3 replicas seamlessly without sealing).
    let epoch_before_sec_iso = active_rf3.epoch;
    let secondary_addr = active_rf3
        .replicas
        .iter()
        .find(|r| r.role > 0)
        .expect("secondary replica")
        .node_addr
        .clone();
    let iso_sec = sm_client.isolate_node(&secondary_addr).await.unwrap();
    assert_eq!(iso_sec.state, NodeState::Draining);
    assert_eq!(iso_sec.streams_failed, 0);
    assert_eq!(iso_sec.streams_skipped, 1);
    assert_eq!(iso_sec.streams_degraded, 0);
    assert_eq!(iso_sec.remaining_active_extents, 1);
    // Wait briefly in case `secondary_addr` also hosted `s_rf1` and is finishing
    // its Primary S3 flush; `s_rf3` stays at `active_secondary_count == 1` yet
    // `drain_safe` becomes `true`!
    let sec_safe_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let cur = sm_client
            .describe_node(Some(&iso_sec.node_id))
            .await
            .unwrap();
        if cur[0].active_primary_count == 0 && cur[0].drain_safe {
            assert_eq!(cur[0].active_secondary_count, 1);
            break;
        }
        assert!(
            tokio::time::Instant::now() < sec_safe_deadline,
            "quorum-safe RF=3 Secondary skip did not reach drain_safe=true: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }
    let rf3_after_sec = sm_client.describe_stream(s_rf3, 1).await.unwrap();
    assert_eq!(
        rf3_after_sec[0].epoch, epoch_before_sec_iso,
        "Model 1: Planned Secondary isolation on N=3 RF=3 must not bump epoch"
    );
    sm_client.unisolate_node(&iso_sec.node_id).await.unwrap();

    // 2b. Isolate the PRIMARY of s_rf3 when 2 Alive nodes remain -> degrades RF=3 to 2 replicas.
    let current_primary_addr = active_rf3
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .expect("primary replica")
        .node_addr
        .clone();
    let iso_pri2 = sm_client.isolate_node(&current_primary_addr).await.unwrap();
    assert_eq!(iso_pri2.state, NodeState::Draining);
    assert_eq!(iso_pri2.streams_failed, 0);
    assert_eq!(iso_pri2.streams_skipped, 0);
    assert!(
        iso_pri2.streams_degraded >= 1,
        "expected streams_degraded >= 1 when evacuating RF=3 Primary to 2 replicas: {iso_pri2:?}"
    );
    assert_eq!(iso_pri2.remaining_active_extents, 0);
    wait_node_drained(&sm_client, &iso_pri2.node_id, Duration::from_secs(15)).await;

    let before_reexpand = rf3_written.load(Ordering::Acquire);
    wait_counter_at_least(&rf3_written, before_reexpand + 5, Duration::from_secs(5)).await;

    // 3. Unisolate `iso_pri2` so 3 Alive nodes are available again (even while the
    //    first isolated node stays Draining — ISO-6), and verify `heartbeat_checker`
    //    automatically re-expands s_rf3 back to full RF=3!
    sm_client.unisolate_node(&iso_pri2.node_id).await.unwrap();

    let mut nodes = vec![en1, en2, en3, en4];
    let idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_rf3_addr)
        .unwrap();
    let stopped_node = nodes.remove(idx);
    stopped_node.stop().await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let exts = sm_client.describe_stream(s_rf3, 1).await.unwrap();
        if let Some(active) = exts.first()
            && active.state == ExtentState::Active
            && active.replicas.len() == 3
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "s_rf3 did not auto-re-expand back to RF=3 once 3 Alive nodes returned: {exts:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    let post_reexpand = rf3_written.load(Ordering::Acquire);
    wait_counter_at_least(&rf3_written, post_reexpand + 5, Duration::from_secs(5)).await;

    stop_writers.store(true, Ordering::Release);
    writer3.await.unwrap();
    writer1.await.unwrap();
    assert_eq!(write_errors.load(Ordering::Relaxed), 0);

    // Verify all historical + new records remain readable with exact contents & monotonic timestamps.
    let total_rf3 = rf3_written.load(Ordering::Acquire);
    let recs3 = cluster
        .read(s_rf3, Offset(0), total_rf3 as u16)
        .await
        .unwrap();
    assert_eq!(recs3.len() as u64, total_rf3);
    let mut prev_ts = 0u64;
    for (i, rec) in recs3.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("rf3-msg-{i}")));
        assert!(rec.timestamp_ms >= prev_ts);
        prev_ts = rec.timestamp_ms;
    }

    let total_rf1 = rf1_written.load(Ordering::Acquire);
    let recs1 = cluster
        .read(s_rf1, Offset(0), total_rf1 as u16)
        .await
        .unwrap();
    assert_eq!(recs1.len() as u64, total_rf1);
    for (i, rec) in recs1.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("rf1-msg-{i}")));
    }

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn draining_state_durability_unisolate_auto_rejoin_and_crash_mid_drain_s3_dr_flush() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 1000,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 400, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "node-alpha", 400, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "node-beta", 400, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "node-gamma", 400, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    // 1. Isolate node-alpha -> Draining.
    let iso = sm_client.isolate_node("node-alpha").await.unwrap();
    assert_eq!(iso.state, NodeState::Draining);

    // 2. Heartbeats MUST NOT revive Draining -> Alive.
    sleep(Duration::from_millis(1000)).await;
    let desc = sm_client.describe_node(Some("node-alpha")).await.unwrap();
    assert_eq!(desc.len(), 1);
    assert_eq!(desc[0].state, NodeState::Draining);
    let orig_incarnation = desc[0].incarnation_id;
    assert_ne!(orig_incarnation, 0);

    // 3. Same-incarnation Connect reconnect MUST preserve Draining.
    meta.register_node_with_incarnation("node-alpha", &desc[0].addr, 400, "", "", orig_incarnation)
        .await
        .unwrap();
    let desc_after_reconnect = sm_client.describe_node(Some("node-alpha")).await.unwrap();
    assert_eq!(desc_after_reconnect[0].state, NodeState::Draining);

    // 4. Explicit UnisolateNode restores Draining -> Alive.
    let uniso = sm_client.unisolate_node("node-alpha").await.unwrap();
    assert_eq!(uniso.state, NodeState::Alive);

    // 5. Re-isolate node-alpha, stop it, and restart with same node_id (new incarnation_id):
    //    it MUST automatically rejoin as Alive (rolling upgrade behavior).
    let iso2 = sm_client.isolate_node("node-alpha").await.unwrap();
    assert_eq!(iso2.state, NodeState::Draining);
    en1.stop().await;

    let en1_restarted =
        ExtentNode::start(make_en_cfg(&sm_addr, "node-alpha", 400, Some(&s3))).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let d = sm_client.describe_node(Some("node-alpha")).await.unwrap();
        if d[0].state == NodeState::Alive && d[0].incarnation_id != orig_incarnation {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "restarted node-alpha failed to auto-rejoin as Alive: {:?}",
            d[0]
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 6. Create an RF=2 S3 stream, identify its Primary, mark it Draining in MySQL
    //    (simulating crash / Spot force-reclaim mid-drain BEFORE evacuation completes),
    //    and kill it abruptly: heartbeat expiry MUST transition Draining -> Dead, fail
    //    over the stream, and trigger DR FlushExtent from the surviving Secondary!
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid, _, primary_addr) = cluster
        .create_stream(
            "crash-mid-drain",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    for i in 0..12u64 {
        cluster
            .append(sid, Bytes::from(format!("crash-rec-{i}")))
            .await
            .unwrap();
    }

    let mut nodes = vec![en1_restarted, en2, en3];
    let p_idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let victim_node = nodes.remove(p_idx);
    let victim_id = sm_client.describe_node(Some(&primary_addr)).await.unwrap()[0]
        .node_id
        .clone();

    meta.mark_node_draining(&victim_id).await.unwrap();
    victim_node.kill();

    // Poll until Draining -> Dead AND the initial extent reaches Flushed via DR FlushExtent.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let d = sm_client.describe_node(Some(&victim_id)).await.unwrap();
        if d[0].state == NodeState::Dead {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "crashed draining node {victim_id} did not expire to Dead: {:?}",
            d[0]
        );
        sleep(Duration::from_millis(100)).await;
    }

    wait_extent_flushed(&sm_client, sid, eid.0, Duration::from_secs(10)).await;

    // Verify all 12 pre-crash records are readable from S3 and new writes succeed.
    let r = cluster
        .append(sid, Bytes::from("post-crash-12"))
        .await
        .unwrap();
    assert_eq!(r.offset, Offset(12));
    let recs = cluster.read(sid, Offset(0), 20).await.unwrap();
    assert_eq!(recs.len(), 13);
    for (i, rec) in recs.iter().take(12).enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("crash-rec-{i}")));
    }
    assert_eq!(recs[12].payload, Bytes::from("post-crash-12"));

    // Isolating or unisolating a Dead node must be rejected cleanly.
    assert!(sm_client.isolate_node(&victim_id).await.is_err());
    assert!(sm_client.unisolate_node(&victim_id).await.is_err());

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn extent_node_sigterm_self_isolation_rf2_rf1_and_timeout_zero_fallback() {
    support::init_logging("warn");

    // Disable background heartbeat_checker ticks (60s) to prove `ExtentNode::stop()`
    // itself drives immediate 1-RTT self-isolation before stopping TCP ingress.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-1", 5000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-2", 5000, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-3", 5000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = Arc::new(ClusterClient::connect(&sm_addr).await.unwrap());
    let (s_rf2, _, _, primary_addr) = cluster
        .create_stream("sigterm-rf2", 2, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    let mut s_rf1_on_primary = None;
    for i in 0..8 {
        let (sid, _, _, p_addr) = cluster
            .create_stream(
                &format!("sigterm-rf1-{i}"),
                1,
                StorageClass::S3,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        if p_addr == primary_addr {
            s_rf1_on_primary = Some(sid);
            break;
        }
    }
    let s_rf1 = s_rf1_on_primary.expect("expected at least one RF=1 stream on primary_addr");

    for i in 0..15u64 {
        cluster
            .append(s_rf2, Bytes::from(format!("rf2-pre-{i}")))
            .await
            .unwrap();
        cluster
            .append(s_rf1, Bytes::from(format!("rf1-pre-{i}")))
            .await
            .unwrap();
    }

    let mut nodes = vec![en1, en2, en3];
    let idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let primary_en = nodes.remove(idx);

    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_written = Arc::new(AtomicU64::new(15));
    let wc = Arc::clone(&cluster);
    let ws = Arc::clone(&stop_flag);
    let wt = Arc::clone(&total_written);
    let writer = tokio::spawn(async move {
        let mut seq = 15u64;
        while !ws.load(Ordering::Relaxed) {
            let res = wc
                .append(s_rf2, Bytes::from(format!("live-{seq}")))
                .await
                .unwrap_or_else(|e| panic!("append failed during SIGTERM stop at {seq}: {e}"));
            assert_eq!(res.offset, Offset(seq));
            seq += 1;
            wt.store(seq, Ordering::Release);
            sleep(Duration::from_millis(3)).await;
        }
    });

    wait_counter_at_least(&total_written, 18, Duration::from_secs(5)).await;
    primary_en.stop().await;
    let after_stop = total_written.load(Ordering::Acquire);
    wait_counter_at_least(&total_written, after_stop + 5, Duration::from_secs(5)).await;

    stop_flag.store(true, Ordering::Release);
    writer.await.unwrap();

    // Verify RF=2 and RF=1 both moved off primary_addr and flushed extent 1 to S3.
    for sid in [s_rf2, s_rf1] {
        let extents = sm_client.describe_stream(sid, 0).await.unwrap();
        let active = extents
            .iter()
            .find(|e| e.state == ExtentState::Active)
            .expect("active extent after SIGTERM stop");
        assert!(active.epoch.0 >= 2);
        assert!(active.replicas.iter().all(|r| r.node_addr != primary_addr));
        let ext1 = extents
            .iter()
            .find(|e| e.extent_id == 1)
            .expect("initial extent 1");
        assert_eq!(
            ext1.state,
            ExtentState::Flushed,
            "SIGTERM self-isolated primary must flush sealed extent for stream {sid} to S3"
        );
    }

    let rf2_count = total_written.load(Ordering::Acquire);
    let rf2_recs = cluster
        .read(s_rf2, Offset(0), rf2_count as u16)
        .await
        .unwrap();
    assert_eq!(rf2_recs.len() as u64, rf2_count);

    let rf1_recs = cluster.read(s_rf1, Offset(0), 20).await.unwrap();
    assert_eq!(rf1_recs.len(), 15);
    for (i, rec) in rf1_recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("rf1-pre-{i}")));
    }

    // Verify `shutdown_isolate_timeout_secs = 0` still flushes standalone RF=1 via CARBON-004.
    let mut cfg0 = make_en_cfg(&sm_addr, "sig-en-zero", 5000, Some(&s3));
    cfg0.shutdown_isolate_timeout_secs = 0;
    let en_zero = ExtentNode::start(cfg0).await;
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let mut s_zero = None;
    for i in 0..10 {
        let (sid, _, _, p_addr) = cluster
            .create_stream(
                &format!("sigterm-zero-{i}"),
                1,
                StorageClass::S3,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        if p_addr == en_zero.addr().to_string() {
            s_zero = Some(sid);
            break;
        }
    }
    if let Some(sid) = s_zero {
        for i in 0..8u64 {
            cluster
                .append(sid, Bytes::from(format!("zero-rec-{i}")))
                .await
                .unwrap();
        }
        en_zero.stop().await;
        wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;
        let recs = cluster.read(sid, Offset(0), 8).await.unwrap();
        assert_eq!(recs.len(), 8);
    } else {
        en_zero.stop().await;
    }

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn c1_rf1_sigterm_when_phase2_never_arrives_preserves_all_s3_data() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    // Disable `isolate_self` on en1 so our manually injected Phase 1 Prepare (with NO
    // Phase 2 Commit!) exercises the exact C1 post-ingress RF=1 promotion safety net.
    let mut cfg1 = make_en_cfg(&sm_addr, "c1-en-1", 5000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 0;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "c1-en-2", 5000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let mut target_sid = None;
    for i in 0..8 {
        let (sid, _, _, p_addr) = cluster
            .create_stream(
                &format!("c1-rf1-{i}"),
                1,
                StorageClass::S3,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        if p_addr == en1.addr().to_string() {
            target_sid = Some(sid);
            break;
        }
    }
    let sid = target_sid.expect("expected an RF=1 stream placed on c1-en-1");
    for i in 0..10u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("c1-record-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Directly send Phase 1 `SealExtentNodePrepare` to en1 WITHOUT sending Phase 2
    // `SealExtentNodeCommit`. This leaves `epoch = 1` fenced (`is_epoch_sealed == true`)
    // and extent 1 marked `FLAG_SEAL_FLUSH_PENDING` (NOT `FLAG_FLUSH_AUTHORIZED`).
    let prep = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 99,
            stream_id: sid,
            epoch: Epoch(1),
            extent_id_from: ExtentId(1),
            start_offset: 0,
        },
        None,
    );
    let resp = send_raw_frame(&en1.addr().to_string(), prep).await;
    assert!(!resp.is_error_response());

    // Stop en1 now — Phase 2 never arrived! C1 fix MUST promote FLAG_SEAL_FLUSH_PENDING
    // to FLAG_FLUSH_AUTHORIZED, deliver UpdateExtentSealed + S3 upload + UpdateExtentFlushed,
    // and preserve all 10 ACKed records in S3.
    en1.stop().await;

    wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;

    // All 10 records MUST be readable via stateless S3 cold read on surviving en2.
    let recs = cluster.read(sid, Offset(0), 10).await.unwrap();
    assert_eq!(recs.len(), 10);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("c1-record-{i}")));
    }

    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn c2_degraded_rf5_stream_never_fenced_by_drain_sweep_or_isolate() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-1", 1000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-2", 1000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-3", 1000, None)).await;
    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-4", 1000, None)).await;
    let en5 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-5", 1000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    // Create an RF=5 stream across all 5 nodes, then decommission 2 nodes so the
    // stream degrades to 3 replicas (`replicas.len() = 3`, `configured_rf = 5`,
    // `epoch_quorum = 2`, `rf_quorum = 3`).
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, _, ep, _) = cluster
        .create_stream("c2-rf5", 5, StorageClass::Memory, ExtentPolicy::default())
        .await
        .unwrap();
    assert_eq!(ep, Epoch(1));
    cluster
        .append(sid, Bytes::from("before-degrade"))
        .await
        .unwrap();

    en4.stop().await;
    en5.stop().await;
    // Stopping two Secondaries leaves 3/5 quorum intact with zero epoch bumps.
    // Explicitly seal so the surviving 3 Alive nodes form a degraded 3-replica
    // epoch (`epoch_quorum = 2`, `rf_quorum = 3`) for the C2 guard test below.
    let cur = sm_client.describe_stream(sid, 1).await.unwrap();
    if cur[0].replicas.len() > 3 {
        sm_client.seal(sid, cur[0].epoch).await.unwrap();
    }

    // Wait until the stream is active on a degraded 3-replica epoch across en1..en3.
    let degraded_epoch;
    let degraded_primary_addr;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.state == ExtentState::Active
            && ext.replicas.len() == 3
        {
            degraded_epoch = ext.epoch;
            degraded_primary_addr = ext
                .replicas
                .iter()
                .find(|r| r.role == 0)
                .unwrap()
                .node_addr
                .clone();
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "RF=5 stream did not degrade to 3 replicas: {exts:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    cluster
        .append(sid, Bytes::from("before-iso"))
        .await
        .unwrap();

    // Now isolate 1 of the 3 surviving nodes -> only 2 Alive nodes remain
    // (`2 >= epoch_quorum (2)` BUT `2 < rf_quorum (3)`!).
    // Both `isolate_node` AND `heartbeat_checker` MUST skip before Phase 1 so the
    // degraded RF=5 stream is NEVER fenced!
    let iso = sm_client
        .isolate_node(&degraded_primary_addr)
        .await
        .unwrap();
    assert_eq!(iso.state, NodeState::Draining);
    assert_eq!(iso.streams_sealed, 0);
    assert_eq!(iso.streams_skipped, 1);
    assert_eq!(iso.streams_failed, 0);

    // Wait across multiple heartbeat_checker ticks (200ms interval -> ~4 ticks).
    sleep(Duration::from_millis(900)).await;

    let exts = sm_client.describe_stream(sid, 1).await.unwrap();
    assert_eq!(exts[0].epoch, degraded_epoch);

    // Stream MUST remain writable at `degraded_epoch`!
    let r = cluster
        .append(sid, Bytes::from("after-sweeps"))
        .await
        .unwrap();
    assert_eq!(r.offset, Offset(2));
    let recs = cluster.read(sid, Offset(0), 10).await.unwrap();
    assert_eq!(recs.len(), 3);

    sm_client.unisolate_node(&iso.node_id).await.unwrap();
    en1.stop().await;
    en2.stop().await;
    en3.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn heartbeat_sweep_and_repair_unready_extents_evacuate_draining_node() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "sw-en-1", 1000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "sw-en-2", 1000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "sw-en-3", 1000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, _eid, _, primary_addr) = cluster
        .create_stream(
            "sweep-test",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster.append(sid, Bytes::from("rec-0")).await.unwrap();

    // 1. Mark primary Draining directly in MySQL (simulating SM crash before isolate_node
    //    could run batches) and verify heartbeat_checker evacuates it automatically.
    let primary_id = sm_client.describe_node(Some(&primary_addr)).await.unwrap()[0]
        .node_id
        .clone();
    meta.mark_node_draining(&primary_id).await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if exts[0].epoch.0 >= 2 && exts[0].replicas.iter().all(|r| r.node_addr != primary_addr) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "heartbeat_checker did not evacuate draining node {primary_id}: {exts:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 2. Inject an unready (`primary_ready = 0`) successor extent targeting the Draining node
    //    and verify `repair_unready_extents` reallocates it onto Alive peers automatically.
    let cur_ext = sm_client.describe_stream(sid, 1).await.unwrap()[0].clone();
    let alive_peer_addr = cur_ext.replicas[0].node_addr.clone();
    let _ = meta
        .bump_epoch_and_seal_allocate(
            sid,
            cur_ext.epoch,
            ExtentId(cur_ext.extent_id),
            1,
            0,
            0,
            &[(primary_addr.clone(), 0), (alive_peer_addr, 1)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if exts[0].epoch.0 > cur_ext.epoch.0
            && exts[0].state == ExtentState::Active
            && exts[0].replicas.iter().all(|r| r.node_addr != primary_addr)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "repair_unready_extents did not reallocate off draining node {primary_id}: {exts:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    let r = cluster.append(sid, Bytes::from("rec-1")).await.unwrap();
    assert_eq!(r.offset, Offset(1));

    sm_client.unisolate_node(&primary_id).await.unwrap();
    en1.stop().await;
    en2.stop().await;
    en3.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn cluster_client_same_route_sm_seal_and_read_reseek() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "cc-en-1", 5000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "cc-en-2", 5000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid, ep1, primary_addr) = cluster
        .create_stream("cc-retry", 1, StorageClass::Memory, ExtentPolicy::default())
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("m0")).await.unwrap();

    // Commit an unready (`primary_ready = 0`) epoch 2 in MySQL while fencing epoch 1 on
    // the old Primary (so old Primary rejects appends while `DescribeStream` still returns
    // epoch 1). `ClusterClient::append` MUST drive `sm.seal` -> `ensure_epoch_primary_ready`
    // and succeed cleanly on `new_primary_addr`.
    let new_primary_addr = if en1.addr().to_string() == primary_addr {
        en2.addr().to_string()
    } else {
        en1.addr().to_string()
    };
    let prep = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 1,
            stream_id: sid,
            epoch: Epoch(1),
            extent_id_from: eid,
            start_offset: 0,
        },
        None,
    );
    let _ = send_raw_frame(&primary_addr, prep).await;
    let commit = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 2,
            stream_id: sid,
            extent_id: eid,
            epoch: Epoch(1),
            start_offset: 0,
            end_offset: 1,
        },
        None,
    );
    let _ = send_raw_frame(&primary_addr, commit).await;

    meta.bump_epoch_and_seal_allocate(
        sid,
        Epoch(1),
        eid,
        1,
        0,
        0,
        &[(new_primary_addr.clone(), 0)],
        &[],
        &common::producer_state::ProducerStateUpdate::Preserve,
    )
    .await
    .unwrap();

    let r = cluster.append(sid, Bytes::from("m1")).await.unwrap();
    assert_eq!(r.offset, Offset(1));

    let exts = sm_client.describe_stream(sid, 1).await.unwrap();
    assert_eq!(exts[0].epoch, Epoch(2));
    assert_eq!(exts[0].replicas[0].node_addr, new_primary_addr);

    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn lsctl_cli_end_to_end_describe_isolate_unisolate_and_dead_node_wait_failure() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 500, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-1", 500, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-2", 500, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-3", 500, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (stream_id, extent_id, _, primary_addr) = cluster
        .create_stream(
            "lsctl-test-stream",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    for i in 0..10u64 {
        cluster
            .append(stream_id, Bytes::from(format!("cli-msg-{i}")))
            .await
            .unwrap();
    }

    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let run_lsctl = |args: &[&str]| -> std::process::Output {
        Command::new(lsctl_bin)
            .arg("--sm-addr")
            .arg(&sm_addr)
            .args(args)
            .output()
            .expect("failed to execute lsctl")
    };

    // 1. `lsctl describe extent-node` (table + json)
    let out_table = run_lsctl(&["describe", "extent-node"]);
    assert!(
        out_table.status.success(),
        "describe extent-node failed: {}",
        String::from_utf8_lossy(&out_table.stderr)
    );
    let table_stdout = String::from_utf8(out_table.stdout).unwrap();
    assert!(table_stdout.contains("cli-en-1"));
    assert!(table_stdout.contains("cli-en-2"));
    assert!(table_stdout.contains("cli-en-3"));

    let out_nodes_json = run_lsctl(&["describe", "extent-node", "--output", "json"]);
    assert!(out_nodes_json.status.success());
    let nodes_val: serde_json::Value = serde_json::from_slice(&out_nodes_json.stdout).unwrap();
    let nodes_arr = nodes_val.as_array().expect("expected JSON array of nodes");
    assert_eq!(nodes_arr.len(), 3);
    let primary_node_id = nodes_arr
        .iter()
        .find(|n| n["addr"].as_str() == Some(primary_addr.as_str()))
        .expect("primary node in describe output")["node_id"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. `lsctl describe extent-node <node_id>` (single node JSON)
    let out_single = run_lsctl(&["describe", "node", &primary_node_id, "-o", "json"]);
    assert!(out_single.status.success());
    let single_val: serde_json::Value = serde_json::from_slice(&out_single.stdout).unwrap();
    assert_eq!(
        single_val["node_id"].as_str(),
        Some(primary_node_id.as_str())
    );
    assert_eq!(single_val["active_primary_count"].as_u64(), Some(1));

    // 3. `lsctl describe stream <name>`
    let out_stream = run_lsctl(&["describe", "stream", "lsctl-test-stream", "-o", "json"]);
    assert!(out_stream.status.success());
    let stream_val: serde_json::Value = serde_json::from_slice(&out_stream.stdout).unwrap();
    assert_eq!(stream_val["stream_id"].as_u64(), Some(stream_id.0 as u64));
    assert_eq!(stream_val["extents"].as_array().unwrap().len(), 1);

    // 4. `lsctl describe extent <stream_name> <extent_id>`
    let eid_str = extent_id.0.to_string();
    let out_ext = run_lsctl(&[
        "describe",
        "extent",
        "lsctl-test-stream",
        &eid_str,
        "-o",
        "json",
    ]);
    assert!(out_ext.status.success());
    let ext_val: serde_json::Value = serde_json::from_slice(&out_ext.stdout).unwrap();
    assert_eq!(ext_val["extent_id"].as_u64(), Some(extent_id.0 as u64));
    assert_eq!(ext_val["state"].as_str(), Some("Active"));

    // 5. `lsctl isolate extent-node <primary_node_id> --wait`
    let out_iso = run_lsctl(&[
        "isolate",
        "extent-node",
        &primary_node_id,
        "--wait",
        "--timeout",
        "30",
        "--poll-interval-ms",
        "100",
        "-o",
        "json",
    ]);
    assert!(
        out_iso.status.success(),
        "lsctl isolate --wait failed: {}",
        String::from_utf8_lossy(&out_iso.stderr)
    );
    let iso_val: serde_json::Value = serde_json::from_slice(&out_iso.stdout).unwrap();
    assert_eq!(iso_val["drained"].as_bool(), Some(true));
    assert_eq!(iso_val["isolate"]["streams_sealed"].as_u64(), Some(1));
    assert_eq!(iso_val["isolate"]["streams_skipped"].as_u64(), Some(0));
    assert_eq!(iso_val["isolate"]["streams_degraded"].as_u64(), Some(0));
    assert_eq!(
        iso_val["isolate"]["remaining_active_extents"].as_u64(),
        Some(0)
    );
    assert_eq!(iso_val["final_node"]["state"].as_str(), Some("Draining"));
    assert_eq!(
        iso_val["final_node"]["unflushed_sealed_s3_count"].as_u64(),
        Some(0)
    );
    assert_eq!(iso_val["final_node"]["drain_safe"].as_bool(), Some(true));

    // 6. `lsctl unisolate <primary_node_id>`
    let out_uniso = run_lsctl(&["unisolate", &primary_node_id, "-o", "json"]);
    assert!(
        out_uniso.status.success(),
        "lsctl unisolate failed: {}",
        String::from_utf8_lossy(&out_uniso.stderr)
    );
    let uniso_val: serde_json::Value = serde_json::from_slice(&out_uniso.stdout).unwrap();
    assert_eq!(uniso_val["state"].as_str(), Some("Alive"));

    // 7. I2 regression: if a node transitions to Dead mid-drain (killed while RF=2
    //    cannot evacuate on 2 nodes), `lsctl isolate --wait` MUST exit non-zero with
    //    `drained == false` (never report success on a Dead node!).
    let mut nodes = vec![en1, en2, en3];
    let extra = nodes.pop().unwrap();
    extra.stop().await;

    let victim = nodes.pop().unwrap();
    let victim_addr = victim.addr().to_string();
    let victim_id = sm_client.describe_node(Some(&victim_addr)).await.unwrap()[0]
        .node_id
        .clone();

    let sm_addr_clone = sm_addr.clone();
    let victim_id_clone = victim_id.clone();
    let wait_task = tokio::task::spawn_blocking(move || {
        Command::new(lsctl_bin)
            .arg("--sm-addr")
            .arg(&sm_addr_clone)
            .args([
                "isolate",
                &victim_id_clone,
                "--wait",
                "--timeout",
                "10",
                "--poll-interval-ms",
                "100",
                "-o",
                "json",
            ])
            .output()
            .expect("failed to execute lsctl")
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(d) = sm_client.describe_node(Some(&victim_id)).await
            && d.first().is_some_and(|n| n.state == NodeState::Draining)
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        sleep(Duration::from_millis(50)).await;
    }
    victim.kill();

    let dead_out = wait_task.await.unwrap();
    assert!(
        !dead_out.status.success(),
        "lsctl isolate --wait MUST exit non-zero when node dies before drain completes! stdout={}",
        String::from_utf8_lossy(&dead_out.stdout)
    );
    let dead_val: serde_json::Value = serde_json::from_slice(&dead_out.stdout).unwrap();
    assert_eq!(dead_val["drained"].as_bool(), Some(false));
    assert_eq!(dead_val["final_node"]["state"].as_str(), Some("Dead"));

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn g1_g2_cold_read_steers_away_from_draining_dead_node_counts_and_unisolate_conflict() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "g1-en-1", 5000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "g1-en-2", 5000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    // 1. G1: Create an RF=1 S3 stream, write records, isolate its Primary (so it stays
    //    running in `Draining` state while extent 1 flushes to S3). Verify `Seek` and
    //    `SeekTimestamp` steer cold reads exclusively to the strictly-`Alive` peer
    //    (demoting the `Draining` historical Primary to `is_alive = false`).
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid, _, primary_addr) = cluster
        .create_stream("g1-cold", 1, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    for i in 0..5u64 {
        cluster
            .append(sid, Bytes::from(format!("cold-{i}")))
            .await
            .unwrap();
    }

    let iso = sm_client.isolate_node(&primary_addr).await.unwrap();
    assert_eq!(iso.state, NodeState::Draining);
    wait_extent_flushed(&sm_client, sid, eid.0, Duration::from_secs(10)).await;

    let peer_addr = if en1.addr().to_string() == primary_addr {
        en2.addr().to_string()
    } else {
        en1.addr().to_string()
    };

    // Seek MUST put strictly-Alive `peer_addr` first and demote Draining `primary_addr`.
    let seek_info = sm_client.seek(sid, Offset(0)).await.unwrap();
    assert_eq!(seek_info.state, ExtentState::Flushed);
    let live_seek_addrs: Vec<&str> = seek_info
        .replicas
        .iter()
        .filter(|r| r.is_alive)
        .map(|r| r.node_addr.as_str())
        .collect();
    assert_eq!(
        live_seek_addrs,
        vec![peer_addr.as_str()],
        "Flushed cold read must route to strictly-Alive peer, not Draining primary: {:?}",
        seek_info.replicas
    );

    // SeekTimestamp MUST also steer away from the Draining historical primary.
    let seek_ts = sm_client.seek_timestamp(sid, 0).await.unwrap();
    assert_eq!(seek_ts.extents.len(), 1);
    let live_ts_addrs: Vec<&str> = seek_ts.extents[0]
        .replicas
        .iter()
        .filter(|r| r.is_alive)
        .map(|r| r.node_addr.as_str())
        .collect();
    assert_eq!(live_ts_addrs, vec![peer_addr.as_str()]);

    // Reading via ClusterClient succeeds cleanly even while primary is Draining or stopped.
    let recs = cluster.read(sid, Offset(0), 5).await.unwrap();
    assert_eq!(recs.len(), 5);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("cold-{i}")));
    }

    // 2. G2: Stop the draining node (`Dead`); verify `get_active_streams_on_node` and
    //    `get_unflushed_sealed_s3_extents_on_node` return empty (no `n.incarnation_id IS NULL`
    //    false positives on Dead nodes).
    let mut nodes = vec![en1, en2];
    let p_idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let stopped_primary = nodes.remove(p_idx);
    stopped_primary.stop().await;

    let active_on_dead = meta
        .get_active_streams_on_node(&primary_addr)
        .await
        .unwrap();
    assert!(active_on_dead.is_empty());
    let sealed_on_dead = meta
        .get_unflushed_sealed_s3_extents_on_node(&primary_addr)
        .await
        .unwrap();
    assert!(sealed_on_dead.is_empty());

    // 3. Unisolate address conflict: register a Draining node and a separate Alive node
    //    sharing the same `addr`, and verify `unisolate_node` rejects the conflict cleanly.
    meta.register_node_with_incarnation("conflict-old", "10.99.0.1:9801", 5000, "", "", 101)
        .await
        .unwrap();
    meta.mark_node_draining("conflict-old").await.unwrap();
    meta.register_node_with_incarnation("conflict-new", "10.99.0.1:9801", 5000, "", "", 202)
        .await
        .unwrap();
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query("UPDATE node SET state = ? WHERE node_id = 'conflict-old'")
        .bind(NodeState::Draining.as_u8())
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    let conflict_err = sm_client.unisolate_node("conflict-old").await;
    assert!(
        conflict_err.is_err(),
        "unisolate_node must fail when another Alive node owns the same addr"
    );

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn r2_2_older_rf1_epoch_flushes_on_stop_after_e2_registered_and_r2_5_concurrent_isolation() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    // ── Part A (R2-2): RF=1 S3 stream at Epoch(1) sealed by Phase 1 only (no Phase 2),
    //    then Epoch(2) registered on the SAME node A; stopping node A MUST still flush E1!
    let mut cfg1 = make_en_cfg(&sm_addr, "r2-en-1", 5000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 0;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-2", 5000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let mut target_sid = None;
    for i in 0..8 {
        let (sid, _, _, p_addr) = cluster
            .create_stream(
                &format!("r2-2-rf1-{i}"),
                1,
                StorageClass::S3,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        if p_addr == en1.addr().to_string() {
            target_sid = Some(sid);
            break;
        }
    }
    let sid = target_sid.expect("expected an RF=1 stream placed on r2-en-1");
    for i in 0..6u64 {
        cluster
            .append(sid, Bytes::from(format!("r2-2-e1-{i}")))
            .await
            .unwrap();
    }

    let en1_addr = en1.addr().to_string();
    // Phase 1 Prepare on E1 (no Phase 2 Commit!).
    let prep = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 501,
            stream_id: sid,
            epoch: Epoch(1),
            extent_id_from: ExtentId(1),
            start_offset: 0,
        },
        None,
    );
    let resp = send_raw_frame(&en1_addr, prep).await;
    assert!(!resp.is_error_response());

    // Advance metadata to Epoch(2) on the SAME node `en1_addr`, and register E2 on en1
    // (replacing stream.epoch() and ReplicaInfo on en1 while E1 remains FLAG_SEAL_FLUSH_PENDING).
    let seal_res = meta
        .bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            ExtentId(1),
            6,
            0,
            0,
            &[(en1_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    let new_eid = match seal_res {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    let reg_e2 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 502,
            extent_id: new_eid,
            role: 0,
            start_offset: Offset(6),
            config: common::types::StreamConfig {
                stream_id: sid,
                replication_factor: 1,
                epoch: Epoch(2),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let reg_resp = send_raw_frame(&en1_addr, reg_e2).await;
    assert!(!reg_resp.is_error_response());
    meta.mark_extent_primary_ready_if_current(sid, new_eid, Epoch(2))
        .await
        .unwrap();

    // Stop en1 now — E1's Phase 2 Commit NEVER arrived and E2 is now current on en1!
    en1.stop().await;

    // E1 MUST still be promoted, uploaded to S3, marked Flushed, and readable via en2!
    wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;
    let recs = cluster.read(sid, Offset(0), 6).await.unwrap();
    assert_eq!(recs.len(), 6);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("r2-2-e1-{i}")));
    }

    // ── Part B (R2-5): Concurrent isolations on a 4-node cluster with degraded RF=5
    //    (3 replicas, quorum = 3) MUST NOT wedge the stream unwritable!
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-3", 5000, None)).await;
    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-4", 5000, None)).await;
    let en5 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-5", 5000, None)).await;
    let en6 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-6", 5000, None)).await;
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    let (sid5, _, _, _) = cluster
        .create_stream("r2-5-rf5", 5, StorageClass::Memory, ExtentPolicy::default())
        .await
        .unwrap();
    cluster.append(sid5, Bytes::from("rf5-0")).await.unwrap();

    // Stop 1 node -> 4 Alive nodes remain; isolate 2 nodes concurrently!
    en6.stop().await;
    let c_a = StreamClient::connect(&sm_addr).await.unwrap();
    let c_b = StreamClient::connect(&sm_addr).await.unwrap();
    let (res_a, res_b) = tokio::join!(c_a.isolate_node("r2-en-2"), c_b.isolate_node("r2-en-3"));
    assert!(res_a.is_ok(), "first concurrent isolate failed: {res_a:?}");
    assert!(res_b.is_ok(), "second concurrent isolate failed: {res_b:?}");

    // Even after concurrent isolations reduced Alive nodes from 4 -> 2 (< quorum 3),
    // the RF=5 stream MUST remain writable (not wedged by a fenced Phase 1)!
    let r = cluster
        .append(sid5, Bytes::from("rf5-after-race"))
        .await
        .unwrap();
    assert_eq!(r.offset, Offset(1));

    let _ = sm_client.unisolate_node("r2-en-2").await;
    let _ = sm_client.unisolate_node("r2-en-3").await;
    en2.stop().await;
    en3.stop().await;
    en4.stop().await;
    en5.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn n2_rf2_sigterm_seals_and_flushes_to_s3_and_reopens_cleanly_on_restart() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 1000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-2", 1000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid, ep, primary_addr) = cluster
        .create_stream(
            "n2-rf2-stream",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep, Epoch(1));
    assert_eq!(eid, ExtentId(1));

    for i in 0..15u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("n2-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Stop the Primary on an N=2, RF=2 cluster (only 1 Alive peer remains < quorum 2).
    // SIGTERM MUST seal extent 1 at quorum-committed offset 15 (`SealedOnly`), upload
    // to S3, and record `Flushed` BEFORE exiting — avoiding Secondary-only fallback!
    let mut nodes = vec![en1, en2];
    let p_idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let primary_en = nodes.remove(p_idx);
    let secondary_en = nodes.remove(0);

    primary_en.stop().await;

    // Immediately verify extent 1 is Flushed in MySQL at exact [0, 15) and readable from S3.
    let exts = sm_client.describe_stream(sid, 0).await.unwrap();
    assert_eq!(exts.len(), 1);
    assert_eq!(exts[0].extent_id, 1);
    assert_eq!(exts[0].state, ExtentState::Flushed);
    assert_eq!(exts[0].start_offset, 0);
    assert_eq!(exts[0].end_offset, 15);
    assert!(exts[0].s3_key.is_some());

    let pre_recs = cluster.read(sid, Offset(0), 15).await.unwrap();
    assert_eq!(pre_recs.len(), 15);
    for (i, rec) in pre_recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("n2-rec-{i}")));
    }

    // Also stop the Secondary (simulating full 2-node restart with zero RAM copies left)
    // and start 2 fresh nodes: SM MUST reopen Epoch(2) directly from Flushed metadata!
    secondary_en.stop().await;
    let en1_new = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-1", 1000, Some(&s3))).await;
    let en2_new = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-2", 1000, Some(&s3))).await;
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    // Poll until heartbeat_checker proactively reopens Epoch(2) as Active at start_offset=15.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(top) = cur.first()
            && top.state == ExtentState::Active
            && top.epoch.0 >= 2
            && top.start_offset == 15
            && top.replicas.len() == 2
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "heartbeat_checker did not proactively reopen SealedOnly stream: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // Resume writes and verify all 20 records (15 from S3 + 5 new in RAM) read back intact.
    for i in 15..20u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("n2-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let all_recs = cluster.read(sid, Offset(0), 20).await.unwrap();
    assert_eq!(all_recs.len(), 20);
    for (i, rec) in all_recs.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("n2-rec-{i}")));
    }

    en1_new.stop().await;
    en2_new.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn isolate_mode_panic_seals_secondary_on_n2_rf2_and_lsctl_panic_flag() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 1000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "p-en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "p-en-2", 1000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid, _, primary_addr) = cluster
        .create_stream("panic-n2-rf2", 2, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    for i in 0..10u64 {
        cluster
            .append(sid, Bytes::from(format!("panic-rec-{i}")))
            .await
            .unwrap();
    }

    let secondary_addr = if en1.addr().to_string() == primary_addr {
        en2.addr().to_string()
    } else {
        en1.addr().to_string()
    };
    let secondary_id = sm_client
        .describe_node(Some(&secondary_addr))
        .await
        .unwrap()[0]
        .node_id
        .clone();

    // 1. `IsolateMode::Planned` on Secondary (N=2, RF=2) MUST skip without fencing.
    let planned = sm_client
        .isolate_node_with_mode(&secondary_id, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(planned.streams_sealed, 0);
    assert_eq!(planned.streams_sealed_only, 0);
    assert_eq!(planned.streams_skipped, 1);
    // Stream remains writable at Epoch(1)!
    let r = cluster
        .append(sid, Bytes::from("panic-rec-10"))
        .await
        .unwrap();
    assert_eq!(r.offset, Offset(10));

    // 2. `lsctl isolate --mode panic --wait` targeting the SECONDARY on N=2, RF=2:
    //    SM MUST seal Primary `SealedOnly` (`streams_sealed_only == 1`), Primary uploads
    //    extent 1 to S3 immediately, and `--wait` exits 0 once Flushed and drain_safe!
    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let out = Command::new(lsctl_bin)
        .arg("--sm-addr")
        .arg(&sm_addr)
        .args([
            "isolate",
            &secondary_id,
            "--mode",
            "panic",
            "--wait",
            "--timeout",
            "15",
            "--poll-interval-ms",
            "100",
            "-o",
            "json",
        ])
        .output()
        .expect("failed to execute lsctl isolate --mode panic");
    assert!(
        out.status.success(),
        "lsctl isolate --mode panic --wait failed: stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let val: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(val["drained"].as_bool(), Some(true));
    assert_eq!(val["isolate"]["streams_sealed_only"].as_u64(), Some(1));
    assert_eq!(val["isolate"]["streams_skipped"].as_u64(), Some(0));

    // Extent 1 MUST already be Flushed in S3 at exact [0, 11)!
    let exts = sm_client.describe_stream(sid, 0).await.unwrap();
    assert_eq!(exts.len(), 1);
    assert_eq!(exts[0].extent_id, eid.0);
    assert_eq!(exts[0].state, ExtentState::Flushed);
    assert_eq!(exts[0].end_offset, 11);

    // 3. Unisolate Secondary -> 2 Alive nodes return -> heartbeat_checker proactively
    //    reopens Epoch(2) directly from Flushed metadata and writes resume at Offset(11)!
    sm_client.unisolate_node(&secondary_id).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(top) = cur.first()
            && top.state == ExtentState::Active
            && top.epoch.0 >= 2
            && top.start_offset == 11
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "stream did not proactively reopen after Panic SealedOnly + unisolate: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    let r2 = cluster
        .append(sid, Bytes::from("panic-rec-11"))
        .await
        .unwrap();
    assert_eq!(r2.offset, Offset(11));
    let all = cluster.read(sid, Offset(0), 12).await.unwrap();
    assert_eq!(all.len(), 12);
    for (i, rec) in all.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("panic-rec-{i}")));
    }

    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

/// Regression test for two live 3-node SLA findings (`A2`/`B2` and `A6`):
/// 1. When an `RF=3` Secondary stops gracefully (`ExtentNode::stop()`, `Panic`
///    self-isolation) on an `N=3` cluster with no spare node, SM MUST leave the
///    epoch intact (zero epoch bumps, 0 ms write failover pause).
/// 2. When an `RF=3` Primary crashes abruptly while still `Alive` in MySQL
///    (before heartbeat expiry) and failover moves the stream to a degraded
///    2-replica epoch, `heartbeat_checker`'s `ReexpandDegraded` sweep MUST NOT
///    seal the healthy degraded epoch back onto the dead node — and MUST
///    re-expand back to full `RF=3` once that node genuinely restarts.
#[tokio::test]
#[serial]
async fn sla_rf3_reexpand_skips_dead_unexpired_node_and_secondary_stop_zero_bumps() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 150,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Long heartbeat interval (30s) so a stopped node whose DB row is flipped
    // back to `Alive` mimics the exact post-SIGKILL pre-HB-expiry window.
    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "sla-en-1", 30_000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "sla-en-2", 30_000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "sla-en-3", 30_000, None)).await;
    let mut nodes: Vec<(String, String, ExtentNode)> = vec![
        ("sla-en-1".to_string(), en1.addr().to_string(), en1),
        ("sla-en-2".to_string(), en2.addr().to_string(), en2),
        ("sla-en-3".to_string(), en3.addr().to_string(), en3),
    ];

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid_sec_test, _, _, pri_sec_addr) = cluster
        .create_stream(
            "sla-rf3-sec-stop",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (sid_pri_test, _, _, _) = cluster
        .create_stream(
            "sla-rf3-pri-reexpand",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    cluster
        .append(sid_sec_test, Bytes::from("sec-0"))
        .await
        .unwrap();
    cluster
        .append(sid_pri_test, Bytes::from("pri-0"))
        .await
        .unwrap();

    // Part 1 (`A6` + `P1-6`): Stop a Secondary of `sid_sec_test` gracefully
    // (`SIGTERM` -> `IsolateMode::Panic`). With `N=3` and 2/3 quorum intact, SM
    // MUST skip evacuating `sid_sec_test` (zero epoch bumps during outage), AND
    // once that Secondary restarts IN-PLACE on the exact same `addr` with a new
    // incarnation, `heartbeat_checker` MUST re-expand `sid_sec_test` back to
    // 3/3 live replicas (`alive_count == 3`).
    let sec_idx = nodes
        .iter()
        .position(|(_, a, _)| a != &pri_sec_addr)
        .expect("secondary node for sid_sec_test");
    let (stopped_id, stopped_addr, stopped_en) = nodes.remove(sec_idx);
    let stopped_port: u16 = stopped_addr.rsplit_once(':').unwrap().1.parse().unwrap();
    stopped_en.stop().await;

    let exts_sec = sm_client.describe_stream(sid_sec_test, 1).await.unwrap();
    assert_eq!(
        exts_sec[0].epoch,
        Epoch(1),
        "RF=3 Secondary SIGTERM on N=3 must not cause an unnecessary epoch bump: {exts_sec:?}"
    );
    cluster
        .append(sid_sec_test, Bytes::from("sec-1"))
        .await
        .unwrap();

    // Bring the 3rd node back online IN-PLACE on the exact same port/address
    // with a new incarnation_id.
    let mut rejoin_cfg = make_en_cfg(&sm_addr, &stopped_id, 30_000, None);
    rejoin_cfg.port = stopped_port;
    let rejoined_en = ExtentNode::start(rejoin_cfg).await;
    assert_eq!(rejoined_en.addr().to_string(), stopped_addr);
    nodes.push((stopped_id, rejoined_en.addr().to_string(), rejoined_en));
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    // P1-6: `sid_sec_test` MUST re-expand from 2/3 live replicas back to 3/3 live!
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client.describe_stream(sid_sec_test, 1).await.unwrap();
        let live_cnt = cur[0].replicas.iter().filter(|r| r.is_alive).count();
        if live_cnt == 3 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "P1-6: sid_sec_test did not heal back to 3/3 live replicas after in-place Secondary restart: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // Wait briefly if `sid_pri_test` re-expanded back to RF=3.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let cur_pri_addr = loop {
        let cur = sm_client.describe_stream(sid_pri_test, 1).await.unwrap();
        if cur[0].replicas.len() == 3 {
            break cur[0]
                .replicas
                .iter()
                .find(|r| r.role == 0)
                .unwrap()
                .node_addr
                .clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sid_pri_test did not reach RF=3 before Part 2: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    };

    // Part 2 (`A2`/`B2`): Stop `sid_pri_test`'s Primary (TCP listener closed ->
    // `Connection refused`), then flip its DB row back to `state = 1` (Alive)
    // with a fresh heartbeat to reproduce the post-SIGKILL pre-HB-expiry window.
    let pri_idx = nodes
        .iter()
        .position(|(_, a, _)| a == &cur_pri_addr)
        .expect("primary node for sid_pri_test");
    let (crashed_id, crashed_addr, crashed_en) = nodes.remove(pri_idx);
    crashed_en.stop().await;

    let pool = sqlx::MySqlPool::connect(&mysql_url).await.unwrap();
    sqlx::query("UPDATE node SET state = 1, last_heartbeat = NOW(3) WHERE node_id = ?")
        .bind(&crashed_id)
        .execute(&pool)
        .await
        .unwrap();

    let before = sm_client.describe_stream(sid_pri_test, 1).await.unwrap();
    let degraded_ep = before[0].epoch;
    assert_eq!(before[0].replicas.len(), 2);
    assert!(
        !before[0]
            .replicas
            .iter()
            .any(|r| r.node_addr == crashed_addr),
        "degraded epoch must not include crashed node: {before:?}"
    );

    // Wait across ~6 heartbeat_checker ticks (150ms each). `ReexpandDegraded`
    // MUST filter/probe out `crashed_addr` and leave `degraded_ep` untouched!
    sleep(Duration::from_millis(950)).await;
    let after_ticks = sm_client.describe_stream(sid_pri_test, 1).await.unwrap();
    assert_eq!(
        after_ticks[0].epoch, degraded_ep,
        "ReexpandDegraded must NOT bump epoch onto dead unexpired node {crashed_addr}: {after_ticks:?}"
    );
    cluster
        .append(sid_pri_test, Bytes::from("pri-during-outage"))
        .await
        .unwrap();

    // Restart the 3rd node -> `Connect` clears suspect status & `ReexpandDegraded`
    // restores full RF=3!
    let restarted_en = ExtentNode::start(make_en_cfg(&sm_addr, &crashed_id, 30_000, None)).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client.describe_stream(sid_pri_test, 1).await.unwrap();
        if cur[0].replicas.len() == 3 && cur[0].epoch.0 > degraded_ep.0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sid_pri_test did not re-expand to RF=3 once crashed node restarted: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    restarted_en.stop().await;
    for (_, _, n) in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

/// Local `SIGTERM` durability fallbacks must upload canonical `.dat` objects to S3
/// for both standalone `RF = 1` and quorum-bounded `N = 2, RF = 2` S3 Primaries
/// even when Stream Manager is completely unreachable during `ExtentNode::stop()`.
#[tokio::test]
#[serial]
async fn shutdown_uploads_s3_extents_when_sm_unreachable() {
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
    let s3 = s3_test_config();
    let probe_cfg = make_en_cfg(&sm_addr, "sm-down-probe", 1000, Some(&s3));
    ensure_s3_bucket(&probe_cfg).await;
    let s3_client = S3Client::new(&probe_cfg).await.unwrap();

    let mut cfg1 = make_en_cfg(&sm_addr, "sm-down-en-1", 1000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 1;
    let mut cfg2 = make_en_cfg(&sm_addr, "sm-down-en-2", 1000, Some(&s3));
    cfg2.shutdown_isolate_timeout_secs = 1;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en1_addr = en1.addr().to_string();

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid_rf1, _, _, pri_rf1) = cluster
        .create_stream("sm-down-rf1", 1, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    let (sid_rf2, _, _, pri_rf2) = cluster
        .create_stream("sm-down-rf2", 2, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();

    for i in 0..8u64 {
        cluster
            .append(sid_rf1, Bytes::from(format!("rf1-msg-{i}")))
            .await
            .unwrap();
        cluster
            .append(sid_rf2, Bytes::from(format!("rf2-msg-{i}")))
            .await
            .unwrap();
    }

    // Stop Stream Manager BEFORE stopping the ExtentNodes so `isolate_self` and
    // `UpdateExtentSealed` ACKs are completely unreachable during shutdown.
    sm.stop().await;

    // Stop whichever node(s) own Primary for rf1 / rf2.
    let (first_en, second_en) = if pri_rf2 == en1_addr {
        (en1, en2)
    } else {
        (en2, en1)
    };
    let _ = pri_rf1;
    first_en.stop().await;
    second_en.stop().await;

    // Both canonical S3 objects MUST exist in Silo despite SM being down!
    let key_rf1 = format!("{}/data/{}/0_8.dat", s3.2, sid_rf1.0);
    let key_rf2 = format!("{}/data/{}/0_8.dat", s3.2, sid_rf2.0);
    assert!(
        s3_client.exists(&key_rf1).await,
        "RF=1 S3 extent {key_rf1} was not uploaded when SM was unreachable during SIGTERM"
    );
    assert!(
        s3_client.exists(&key_rf2).await,
        "N=2/RF=2 S3 extent {key_rf2} was not uploaded when SM was unreachable during SIGTERM"
    );
}

/// Panic isolation on `N = 2, RF = 2` with empty S3, non-empty S3, and `Memory` streams:
/// - `lsctl isolate --mode panic --wait` exits `0` with `active == 0` and `drain_safe == true`.
/// - While `SealedOnly`, `ClusterClient::read(sid, Offset(0), 100)` returns all 10 records
///   (not `InvalidOffset`), and tail EOF reads return `Ok(vec![])`.
/// - Stopping both ENs and starting two fresh ENs proactively reopens all 3 streams.
#[tokio::test]
#[serial]
async fn panic_isolate_seals_empty_and_memory_streams_with_sealed_only_reads() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "panic-so-probe", 1000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "panic-so-en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "panic-so-en-2", 1000, Some(&s3))).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid_empty, _, _, _) = cluster
        .create_stream(
            "panic-so-empty",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (sid_data, _, _, _) = cluster
        .create_stream(
            "panic-so-data",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (sid_mem, _, _, _) = cluster
        .create_stream(
            "panic-so-mem",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    for i in 0..10u64 {
        cluster
            .append(sid_data, Bytes::from(format!("data-{i}")))
            .await
            .unwrap();
    }
    for i in 0..5u64 {
        cluster
            .append(sid_mem, Bytes::from(format!("mem-{i}")))
            .await
            .unwrap();
    }

    // Run `lsctl isolate panic-so-en-2 --mode panic --wait` -> MUST succeed (exit 0).
    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let out = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "isolate",
            "panic-so-en-2",
            "--mode",
            "panic",
            "--wait",
            "--timeout",
            "15",
            "--poll-interval-ms",
            "100",
        ])
        .output()
        .await
        .expect("spawn lsctl");
    assert!(
        out.status.success(),
        "lsctl isolate --mode panic --wait failed with empty/Memory streams: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    // Verify ClusterClient::read on SealedOnly streams (count > end_offset and tail EOF).
    let read_over = cluster.read(sid_data, Offset(0), 100).await.unwrap();
    assert_eq!(
        read_over.len(),
        10,
        "read(0, 100) on SealedOnly [0, 10) must return all 10 records"
    );
    let read_tail_eof = cluster.read(sid_data, Offset(10), 10).await.unwrap();
    assert!(
        read_tail_eof.is_empty(),
        "read(10, 10) at SealedOnly tail EOF must return empty Ok(vec![])"
    );
    let read_empty_eof = cluster.read(sid_empty, Offset(0), 10).await.unwrap();
    assert!(
        read_empty_eof.is_empty(),
        "read(0, 10) on empty SealedOnly stream must return empty Ok(vec![])"
    );

    // Stop both ENs and boot two fresh ENs -> all 3 streams must reopen cleanly!
    en2.stop().await;
    en1.stop().await;

    let en1_new = ExtentNode::start(make_en_cfg(&sm_addr, "panic-so-en-1", 1000, Some(&s3))).await;
    let en2_new = ExtentNode::start(make_en_cfg(&sm_addr, "panic-so-en-2", 1000, Some(&s3))).await;
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let e_empty = sm_client.describe_stream(sid_empty, 1).await.unwrap();
        let e_data = sm_client.describe_stream(sid_data, 1).await.unwrap();
        let e_mem = sm_client.describe_stream(sid_mem, 1).await.unwrap();
        if e_empty[0].state == ExtentState::Active
            && e_data[0].state == ExtentState::Active
            && e_mem[0].state == ExtentState::Active
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "streams did not reopen after full N=2/RF=2 restart: empty={e_empty:?} data={e_data:?} mem={e_mem:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    let r_empty = cluster
        .append(sid_empty, Bytes::from("after-empty"))
        .await
        .unwrap();
    assert_eq!(r_empty.offset, Offset(0));
    let r_data = cluster
        .append(sid_data, Bytes::from("after-data"))
        .await
        .unwrap();
    assert_eq!(r_data.offset, Offset(10));
    let r_mem = cluster
        .append(sid_mem, Bytes::from("after-mem"))
        .await
        .unwrap();
    assert_eq!(r_mem.offset, Offset(5));

    en1_new.stop().await;
    en2_new.stop().await;
    sm.stop().await;
}

/// Verifies `seal_epoch_only` pruning / `flushed_floor` invariants and drain-safety
/// accounting on `Draining` nodes:
/// - `seal_epoch_only` prunes superseded non-Flushed extents, preserves unflushed
///   `Sealed` predecessors, and advances `effective_sealed_eid` when `flushed_floor > end_offset`.
/// - `at_risk_sealed_s3_extents` (in both `describe_nodes` and `get_cluster_drain_safety`)
///   counts strictly `NodeState::Alive` copies, so isolating `n-1` makes `n-2` and
///   `/cluster/drain-safe` report unsafe until the sealed extent flushes to S3.
#[tokio::test]
#[serial]
async fn seal_epoch_only_pruning_and_at_risk_excludes_draining() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    // Register two Alive nodes directly in MetadataStore.
    meta.register_node_with_incarnation("n-1", "127.0.0.1:49001", 5000, "az-1", "pg-1", 11)
        .await
        .unwrap();
    meta.register_node_with_incarnation("n-2", "127.0.0.1:49002", 5000, "az-2", "pg-1", 22)
        .await
        .unwrap();

    // Create RF=2 S3 stream at Epoch(1), Extent(1).
    let ep1 = Epoch(1);
    let (sid, eid1) = meta
        .create_stream_with_initial_extent(
            "seal-prune-stream",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[
                ("127.0.0.1:49001".to_string(), 0),
                ("127.0.0.1:49002".to_string(), 1),
            ],
            ep1,
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(sid, eid1).await.unwrap();

    // Simulate autonomous rollover: Extent(1) [0, 100) Sealed (unflushed),
    // Extent(2) [100, 120) Active (progress-updated).
    meta.record_extent_sealed(sid, ep1, eid1, 0, 100, 1000, 2000, ExtentId(2), None)
        .await
        .unwrap();
    meta.record_extent_progress(sid, ep1, ExtentId(2), 120)
        .await
        .unwrap();

    // Extent(1) is unflushed Sealed S3 on (n-1, n-2): marking n-1 Draining must
    // cause n-2 to report at_risk=1 / drain_safe=false and cluster drain safety
    // (exclude=None) to report unsafe.
    meta.mark_node_draining("n-1").await.unwrap();
    let cluster_safety = meta.get_cluster_drain_safety(None).await.unwrap();
    assert_eq!(
        cluster_safety.at_risk_sealed_s3_extents, 1,
        "Draining node must not count as a surviving backup copy"
    );
    assert!(!cluster_safety.is_safe());

    let n2_detail = meta
        .describe_nodes(Some("n-2"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(n2_detail.at_risk_sealed_s3_count, 1);
    assert!(!n2_detail.drain_safe);

    // Secondary fallback resolves Extent(1) at 80: superseded Extent(2) must be pruned.
    let res = meta
        .seal_epoch_only(
            sid,
            ep1,
            eid1,
            80,
            1000,
            1800,
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res, (eid1, 80));
    let exts = meta.get_extents(sid).await.unwrap();
    assert_eq!(
        exts.len(),
        1,
        "phantom superseded Extent(2) must be pruned by seal_epoch_only: {exts:?}"
    );
    assert_eq!(exts[0].extent_id, eid1);
    assert_eq!(exts[0].state, ExtentState::Sealed);
    assert_eq!(exts[0].end_offset, 80);
    assert!(
        meta.has_unflushed_sealed_extents_at_epoch(sid, ep1)
            .await
            .unwrap()
    );

    // Flushed floor advances effective_sealed_eid without corrupting Extent(1).
    meta.record_extent_flushed(sid, ep1, eid1, 0, 80, Some("ns/1/0_80.dat"), 1000, 1800)
        .await
        .unwrap();
    meta.record_extent_sealed(
        sid,
        ep1,
        ExtentId(2),
        80,
        200,
        1801,
        3000,
        ExtentId(0),
        None,
    )
    .await
    .unwrap();
    meta.record_extent_flushed(
        sid,
        ep1,
        ExtentId(2),
        80,
        200,
        Some("ns/1/80_200.dat"),
        1801,
        3000,
    )
    .await
    .unwrap();

    let (eff_eid, eff_end) = meta
        .seal_epoch_only(
            sid,
            ep1,
            eid1,
            80,
            0,
            0,
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (eff_eid, eff_end),
        (ExtentId(2), 200),
        "flushed_floor must advance effective_sealed_eid to Extent(2)"
    );
    let exts_after = meta.get_extents(sid).await.unwrap();
    let e1_row = exts_after
        .iter()
        .find(|e| e.extent_id == ExtentId(1))
        .unwrap();
    assert_eq!(
        e1_row.end_offset, 80,
        "Extent(1).end_offset must NOT be overwritten to 200"
    );
    assert_eq!(
        meta.get_max_timestamp_at_or_before_epoch(sid, ep1)
            .await
            .unwrap(),
        3000
    );

    // Once Extent(1) and Extent(2) are Flushed, cluster safety clears!
    let cluster_safety_after = meta.get_cluster_drain_safety(None).await.unwrap();
    assert_eq!(cluster_safety_after.at_risk_sealed_s3_extents, 0);
}

/// ISO-4 regression test:
/// When an extent in `expected_epoch` is already `Flushed` at `[start, X)` (e.g.,
/// from a Primary's shutdown `SealedOnly` upload at quorum-committed `X`), a
/// subsequent `bump_epoch_and_seal_allocate` resolving unacked `Y > X` from a
/// Secondary MUST clamp `effective_end_offset` down to immutable `X` so `Epoch(E+1)`
/// starts at `X` with zero `[X, Y)` offset hole (both for non-empty and 0-record
/// `Flushed` tails).
#[tokio::test]
#[serial]
async fn iso4_seal_epoch_never_creates_offset_hole_above_flushed_tail() {
    let sm_cfg = StreamManagerConfig::default();
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    meta.register_node_with_incarnation("iso4-n1", "127.0.0.1:41001", 30_000, "", "", 101)
        .await
        .unwrap();
    meta.register_node_with_incarnation("iso4-n2", "127.0.0.1:41002", 30_000, "", "", 102)
        .await
        .unwrap();

    // Case 1: Non-empty Flushed tail `[0, 80)` raced against Secondary reporting `Y = 120`.
    let ep1 = Epoch(1);
    let (sid1, eid1) = meta
        .create_stream_with_initial_extent(
            "iso4-nonempty-flushed",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[
                ("127.0.0.1:41001".to_string(), 0),
                ("127.0.0.1:41002".to_string(), 1),
            ],
            ep1,
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(sid1, eid1).await.unwrap();
    meta.record_extent_sealed(sid1, ep1, eid1, 0, 80, 1000, 1800, ExtentId(0), None)
        .await
        .unwrap();
    assert!(
        meta.record_extent_flushed(sid1, ep1, eid1, 0, 80, Some("ns/1/0_80.dat"), 1000, 1800)
            .await
            .unwrap()
    );

    let seal_res = meta
        .bump_epoch_and_seal_allocate(
            sid1,
            ep1,
            eid1,
            120,
            1000,
            2400,
            &[
                ("127.0.0.1:41002".to_string(), 0),
                ("127.0.0.1:41001".to_string(), 1),
            ],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    match seal_res {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            effective_sealed_extent_id,
            effective_end_offset,
        } => {
            assert_eq!(new_epoch, Epoch(2));
            assert_eq!(effective_sealed_extent_id, eid1);
            assert_eq!(
                effective_end_offset, 80,
                "effective_end_offset must clamp to immutable Flushed end_offset 80, not 120"
            );
            let exts = meta.get_extents(sid1).await.unwrap();
            let e1 = exts.iter().find(|e| e.extent_id == eid1).unwrap();
            let e2 = exts.iter().find(|e| e.extent_id == new_extent_id).unwrap();
            assert_eq!(e1.state, ExtentState::Flushed);
            assert_eq!((e1.start_offset, e1.end_offset), (0, 80));
            assert_eq!(
                e2.start_offset, 80,
                "Epoch(2) must start contiguously at 80 with zero [80, 120) gap"
            );
        }
        other => panic!("expected Sealed, got {other:?}"),
    }

    // Case 2: 0-record Flushed tail `[80, 80)` after Flushed `[0, 80)`, raced
    // against Secondary reporting unacked `Y = 95`.
    let (sid2, e2_1) = meta
        .create_stream_with_initial_extent(
            "iso4-empty-flushed-tail",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[
                ("127.0.0.1:41001".to_string(), 0),
                ("127.0.0.1:41002".to_string(), 1),
            ],
            ep1,
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(sid2, e2_1).await.unwrap();
    meta.record_extent_sealed(sid2, ep1, e2_1, 0, 80, 1000, 1800, ExtentId(2), None)
        .await
        .unwrap();
    assert!(
        meta.record_extent_flushed(sid2, ep1, e2_1, 0, 80, Some("ns/2/0_80.dat"), 1000, 1800)
            .await
            .unwrap()
    );
    meta.seal_epoch_only(
        sid2,
        ep1,
        ExtentId(2),
        80,
        0,
        0,
        &[],
        &common::producer_state::ProducerStateUpdate::Preserve,
    )
    .await
    .unwrap()
    .unwrap();
    let seal_res2 = meta
        .bump_epoch_and_seal_allocate(
            sid2,
            ep1,
            ExtentId(2),
            95,
            0,
            0,
            &[
                ("127.0.0.1:41002".to_string(), 0),
                ("127.0.0.1:41001".to_string(), 1),
            ],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    match seal_res2 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => {
            assert_eq!(effective_end_offset, 80);
            let exts = meta.get_extents(sid2).await.unwrap();
            let next = exts.iter().find(|e| e.extent_id == new_extent_id).unwrap();
            assert_eq!(next.start_offset, 80);
        }
        other => panic!("expected Sealed, got {other:?}"),
    }
}

/// ISO-2 & ISO-6 regression test:
/// - ISO-2: On an `N = 3, RF = 3` cluster, two concurrently `Panic`-isolated
///   Secondaries MUST NOT count each other (`Draining`) as surviving quorum peers;
///   the second `Panic` isolation MUST seal the stream `SealedOnly` instead of skipping.
/// - ISO-6: When an unrelated 4th node stays `Draining` while 3 strictly-`Alive`
///   nodes are available, `heartbeat_checker`'s `ReexpandDegraded` sweep MUST still
///   re-expand a degraded 2-replica `RF = 3` epoch back to full 3/3 strictly-`Alive`
///   replicas without placing any replica on the `Draining` node.
#[tokio::test]
#[serial]
async fn iso2_concurrent_rf3_panic_secondary_and_iso6_reexpand_while_draining() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        // Long heartbeat check interval during Part A so `heartbeat_checker` does
        // not race our explicit `isolate_node_with_mode` assertions; Part B drives
        // `check_expired_and_recover` or waits on a short-interval SM? Use 150ms
        // after Part A by testing ISO-2 first with a short-interval SM? No — we
        // can run Part A and Part B cleanly on a single 250ms SM (Part A takes
        // <30ms, or better: stop Part A's SM? No, 5000ms interval + explicit
        // `sm` check — let's use 500ms and run Part A immediately!).
        heartbeat_check_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "iso26-en-1", 30_000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "iso26-en-2", 30_000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "iso26-en-3", 30_000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, _, _, primary_addr) = cluster
        .create_stream(
            "iso2-rf3-stream",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster.append(sid, Bytes::from("msg-0")).await.unwrap();

    let all_nodes = [
        ("iso26-en-1", en1.addr().to_string()),
        ("iso26-en-2", en2.addr().to_string()),
        ("iso26-en-3", en3.addr().to_string()),
    ];
    let secondaries: Vec<(&str, String)> = all_nodes
        .iter()
        .filter(|(_, addr)| addr != &primary_addr)
        .cloned()
        .collect();
    assert_eq!(secondaries.len(), 2);

    // Part A (ISO-2):
    // 1. Panic-isolate Secondary #1: Primary + Secondary #2 are strictly Alive (2 >= quorum 2),
    //    no spare node (2 < RF 3) -> Secondary #1 skips (0 epoch bumps).
    let iso1 = sm_client
        .isolate_node_with_mode(secondaries[0].0, common::types::IsolateMode::Panic)
        .await
        .unwrap();
    assert_eq!(iso1.state, NodeState::Draining);
    assert_eq!(
        iso1.streams_skipped, 1,
        "first Secondary should skip: {iso1:?}"
    );

    // 2. Immediately Panic-isolate Secondary #2 while Secondary #1 is STILL Draining:
    //    Only Primary is strictly Alive (1 < quorum 2). Secondary #2 MUST NOT count
    //    Draining Secondary #1 as a surviving peer -> MUST seal SealedOnly!
    let iso2 = sm_client
        .isolate_node_with_mode(secondaries[1].0, common::types::IsolateMode::Panic)
        .await
        .unwrap();
    assert_eq!(iso2.state, NodeState::Draining);
    assert_eq!(
        iso2.streams_skipped, 0,
        "second concurrently Draining Secondary must NOT skip: {iso2:?}"
    );
    assert_eq!(
        iso2.streams_sealed_only, 1,
        "second concurrently Draining Secondary must seal SealedOnly: {iso2:?}"
    );

    // Part B (ISO-6):
    // Unisolate both secondaries so stream reopens at RF=3, then start a 4th node,
    // keep Secondary #1 Draining while degrading an RF=3 stream onto 2 Alive nodes,
    // then unisolate Secondary #2 so 3 strictly-Alive nodes exist while Secondary #1
    // REMAINS Draining. Verify `heartbeat_checker` re-expands back to 3/3 strictly-Alive
    // replicas despite Secondary #1 staying Draining!
    sm_client.unisolate_node(secondaries[0].0).await.unwrap();
    sm_client.unisolate_node(secondaries[1].0).await.unwrap();

    // Wait for `sid` to reopen as Active on 3 Alive nodes.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if exts.first().is_some_and(|e| e.state == ExtentState::Active) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "sid did not reopen after unisolating secondaries: {exts:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "iso26-en-4", 30_000, None)).await;
    wait_nodes_registered(&sm_client, 4, Duration::from_secs(5)).await;

    // Isolate `iso26-en-4` (stays Draining for the rest of the test!) AND Planned-isolate
    // one replica of `sid` so only 2 Alive nodes remain -> `sid` degrades to 2 replicas.
    sm_client.isolate_node("iso26-en-4").await.unwrap();
    let active_before = sm_client.describe_stream(sid, 1).await.unwrap();
    let victim_addr = active_before[0].replicas[0].node_addr.clone();
    let victim_iso = sm_client.isolate_node(&victim_addr).await.unwrap();
    assert_eq!(victim_iso.streams_degraded, 1);

    let degraded = sm_client.describe_stream(sid, 1).await.unwrap();
    assert_eq!(degraded[0].replicas.len(), 2);

    // Unisolate `victim` while `iso26-en-4` REMAINS `Draining`!
    // Now 3 strictly-`Alive` nodes exist + 1 unrelated `Draining` node (`iso26-en-4`).
    sm_client.unisolate_node(&victim_iso.node_id).await.unwrap();

    let reexpand_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.state == ExtentState::Active
            && ext.replicas.len() == 3
            && ext.replicas.iter().all(|r| r.is_alive)
        {
            assert!(
                ext.replicas
                    .iter()
                    .all(|r| r.node_addr != en4.addr().to_string()),
                "re-expanded epoch must NOT place any replica on Draining node en4: {:?}",
                ext.replicas
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < reexpand_deadline,
            "ISO-6: degraded RF=3 stream did not re-expand while unrelated en4 remained Draining: {exts:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Confirm `iso26-en-4` is STILL Draining.
    let en4_detail = sm_client.describe_node(Some("iso26-en-4")).await.unwrap();
    assert_eq!(en4_detail[0].state, NodeState::Draining);

    en4.stop().await;
    en3.stop().await;
    en2.stop().await;
    en1.stop().await;
    sm.stop().await;
}

/// ISO-5 regression test:
/// On an `N = 3, RF = 3` cluster with fast heartbeat checker ticks (150ms):
/// 1. `lsctl isolate <secondary> --mode panic --wait` skips the quorum-safe
///    `RF = 3` Secondary stream (0 epoch bumps) AND exits `0` cleanly without
///    hanging for `active_secondary_count == 0`.
/// 2. Multiple `heartbeat_checker` ticks while that Secondary remains `Draining`
///    MUST NOT undo the skip (`DrainEvacuation` leaves `Epoch(1)` intact).
#[tokio::test]
#[serial]
async fn iso5_heartbeat_drain_sweep_preserves_rf3_secondary_skip_and_lsctl_panic_wait_succeeds() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 150,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "iso5-en-1", 30_000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "iso5-en-2", 30_000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "iso5-en-3", 30_000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, _, _, primary_addr) = cluster
        .create_stream(
            "iso5-rf3-stream",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster.append(sid, Bytes::from("iso5-0")).await.unwrap();

    let secondary_id = [
        ("iso5-en-1", en1.addr().to_string()),
        ("iso5-en-2", en2.addr().to_string()),
        ("iso5-en-3", en3.addr().to_string()),
    ]
    .into_iter()
    .find(|(_, addr)| addr != &primary_addr)
    .map(|(id, _)| id.to_string())
    .unwrap();

    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let out = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "isolate",
            &secondary_id,
            "--mode",
            "panic",
            "--wait",
            "--timeout",
            "5",
            "--poll-interval-ms",
            "100",
        ])
        .output()
        .await
        .expect("failed to execute lsctl isolate --mode panic --wait");
    assert!(
        out.status.success(),
        "lsctl isolate --mode panic --wait on N=3 RF=3 Secondary must succeed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );

    // Let several 150ms `heartbeat_checker` ticks run while `secondary_id` stays Draining.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let exts = sm_client.describe_stream(sid, 1).await.unwrap();
    assert_eq!(
        exts[0].epoch,
        Epoch(1),
        "ISO-5: heartbeat DrainEvacuation must NOT bump RF=3 Secondary skipped epoch: {exts:?}"
    );
    cluster.append(sid, Bytes::from("iso5-1")).await.unwrap();

    en3.stop().await;
    en2.stop().await;
    en1.stop().await;
    sm.stop().await;
}

/// Model 1 unified 0-bump Secondary drain regression test:
/// 1. `lsctl isolate <secondary> --mode planned --wait` on `N = 3, RF = 3` S3
///    with an unflushed `Sealed` extent (Trap #1: hot S3 rollover while Secondary
///    is skipped) MUST succeed (`exit 0`, `drain_safe = true`, `0` epoch bumps)
///    without livelocking on `unflushed_sealed_s3_count > 0`.
/// 2. On `N = 2, RF = 2`, a `StorageClass::Memory` Secondary skipped by
///    `IsolateMode::Planned` MUST report `drain_safe = false` (Trap #2: blocking
///    active secondary covers Memory streams as well as S3).
#[tokio::test]
#[serial]
async fn model1_planned_secondary_zero_bump_under_sealed_s3_and_memory_rf2_blocks_drain_safe() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // No S3 configured on ENs so we can inject an unflushed Sealed S3 extent
    // directly in metadata (simulating a hot S3 stream with in-flight uploads on Primary).
    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-1", 30_000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-2", 30_000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-3", 30_000, None)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid_s3, _, _, primary_addr) = cluster
        .create_stream("m1-rf3-s3", 3, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    cluster.append(sid_s3, Bytes::from("m1-0")).await.unwrap();

    // Simulate an autonomous rollover leaving Extent(1) [0, 1) Sealed (unflushed)
    // and Extent(2) [1, 1) Active at Epoch(1) — just like a hot S3 stream whose
    // Primary is still uploading Extent(1) while a Secondary drains.
    meta.record_extent_sealed(
        sid_s3,
        Epoch(1),
        ExtentId(1),
        0,
        1,
        1000,
        1000,
        ExtentId(2),
        None,
    )
    .await
    .unwrap();

    let secondary_id = [
        ("m1-en-1", en1.addr().to_string()),
        ("m1-en-2", en2.addr().to_string()),
        ("m1-en-3", en3.addr().to_string()),
    ]
    .into_iter()
    .find(|(_, addr)| addr != &primary_addr)
    .map(|(id, _)| id.to_string())
    .unwrap();

    // Part 1 (Trap #1): `lsctl isolate --mode planned --wait` on `secondary_id`
    // MUST succeed (exit 0, 0 epoch bumps, drain_safe = true) EVEN THOUGH
    // `unflushed_sealed_s3_count == 1` (since Primary + other Secondary are both
    // strictly Alive -> 2 surviving copies, zero livelock!).
    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let out = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "isolate",
            &secondary_id,
            "--mode",
            "planned",
            "--wait",
            "--timeout",
            "5",
            "--poll-interval-ms",
            "100",
        ])
        .output()
        .await
        .expect("failed to execute lsctl isolate --mode planned --wait");
    assert!(
        out.status.success(),
        "Model 1: lsctl isolate --mode planned --wait on N=3 RF=3 Secondary with hot S3 rollover must not livelock: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let sec_detail = sm_client.describe_node(Some(&secondary_id)).await.unwrap();
    assert_eq!(sec_detail[0].state, NodeState::Draining);
    assert_eq!(sec_detail[0].active_secondary_count, 1);
    assert_eq!(sec_detail[0].unflushed_sealed_s3_count, 1);
    assert!(
        sec_detail[0].drain_safe,
        "quorum-safe RF=3 Secondary with 2 strictly-Alive copies of Sealed S3 extent must report drain_safe=true: {sec_detail:?}"
    );
    let s3_exts = sm_client.describe_stream(sid_s3, 1).await.unwrap();
    assert_eq!(
        s3_exts[0].epoch,
        Epoch(1),
        "Model 1: Planned Secondary isolation on N=3 RF=3 must not bump epoch"
    );

    // Part 2 (Trap #2): On an N = 2, RF = 2 cluster with a `StorageClass::Memory`
    // stream, isolating its Secondary in `Planned` mode skips without fencing AND
    // MUST report `drain_safe = false` (Memory secondaries below quorum still block).
    // Remove `en3` and keep only 2 Alive nodes (`en1`, `en2`).
    sm_client.unisolate_node(&secondary_id).await.unwrap();
    // Mark Extent(1) Flushed so it doesn't interfere with Part 2's drain_safe check.
    meta.record_extent_flushed(
        sid_s3,
        Epoch(1),
        ExtentId(1),
        0,
        1,
        Some("ns/1/0_1.dat"),
        1000,
        1000,
    )
    .await
    .unwrap();
    en3.stop().await;

    let (sid_mem, _, _, mem_primary_addr) = cluster
        .create_stream(
            "m1-rf2-mem",
            2,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster.append(sid_mem, Bytes::from("mem-0")).await.unwrap();
    let mem_secondary_id = if en1.addr().to_string() == mem_primary_addr {
        "m1-en-2"
    } else {
        "m1-en-1"
    };
    let mem_iso = sm_client.isolate_node(mem_secondary_id).await.unwrap();
    assert_eq!(mem_iso.state, NodeState::Draining);
    assert!(
        !mem_iso.drain_safe,
        "Model 1 Trap #2: N=2 RF=2 Memory Secondary skipped by Planned must report drain_safe=false: {mem_iso:?}"
    );

    en2.stop().await;
    en1.stop().await;
    sm.stop().await;
}

/// Send a gapped `Forward` frame directly to a Secondary to trigger
/// `quarantine_forwarding(stream_id, epoch)` (no Watermark returned).
async fn quarantine_secondary_via_gap(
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

/// Proactive Primary self-healing (`HealReplica`, `0x1D`) on `N = 3, RF = 3`:
/// 1. Quarantining Secondary `s2` on `Epoch(1)` leaves `s2` frozen behind write
///    quorum while `Primary + s1` continue ACKing writes.
/// 2. Primary's off-hot-path heal sweeper detects the frozen watermark after
///    `secondary_heal_grace_secs`, calls `HealReplica`, and SM bumps
///    `Epoch(1) -> Epoch(2)` in 1 RTT — clearing `s2`'s quarantine via `RegisterExtent`.
/// 3. New writes replicate cleanly to `s2`, and stopping `s1` afterward incurs
///    zero `500ms` replication-timeout stalls.
#[tokio::test]
#[serial]
async fn proactive_heal_clears_quarantined_secondary_on_n3_rf3_and_prevents_drain_stall() {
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

    let mut cfg1 = make_en_cfg(&sm_addr, "heal3-en-1", 30_000, None);
    let mut cfg2 = make_en_cfg(&sm_addr, "heal3-en-2", 30_000, None);
    let mut cfg3 = make_en_cfg(&sm_addr, "heal3-en-3", 30_000, None);
    cfg1.secondary_heal_grace_secs = 1;
    cfg2.secondary_heal_grace_secs = 1;
    cfg3.secondary_heal_grace_secs = 1;

    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en3 = ExtentNode::start(cfg3).await;
    let mut nodes = vec![
        ("heal3-en-1".to_string(), en1.addr().to_string(), en1),
        ("heal3-en-2".to_string(), en2.addr().to_string(), en2),
        ("heal3-en-3".to_string(), en3.addr().to_string(), en3),
    ];

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid1, ep1, primary_addr) = cluster
        .create_stream(
            "heal-rf3-n3",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));

    // Seed initial writes replicated to all 3 replicas.
    for i in 0..3u64 {
        cluster
            .append(sid, Bytes::from(format!("pre-{i}")))
            .await
            .unwrap();
    }

    let sec_addrs: Vec<String> = nodes
        .iter()
        .filter(|(_, a, _)| a != &primary_addr)
        .map(|(_, a, _)| a.clone())
        .collect();
    assert_eq!(sec_addrs.len(), 2);
    let s2_addr = sec_addrs[1].clone();

    // Quarantine `s2` on Epoch(1); writes continue succeeding on Primary + s1.
    quarantine_secondary_via_gap(&s2_addr, sid, eid1, ep1).await;
    for i in 3..6u64 {
        cluster
            .append(sid, Bytes::from(format!("during-quarantine-{i}")))
            .await
            .unwrap();
    }

    // Primary's heal sweeper must automatically detect `s2` is frozen behind quorum
    // and bump the stream to Epoch(2) with all 3 replicas live.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let healed_ext = loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Active
            && ext.replicas.len() == 3
            && ext.replicas.iter().all(|r| r.is_alive)
        {
            break ext.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Primary did not proactively heal quarantined Secondary on N=3 RF=3: {exts:?}"
        );
        sleep(Duration::from_millis(100)).await;
    };

    // Append new records on the healed epoch and verify `s2` now receives them cleanly.
    let mut last_offset = Offset(0);
    for i in 0..3u64 {
        let res = cluster
            .append(sid, Bytes::from(format!("post-heal-{i}")))
            .await
            .unwrap();
        last_offset = res.offset;
    }
    let s2_client = StreamClient::connect(&s2_addr).await.unwrap();
    let s2_read_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        if let Ok(recs) = s2_client
            .read(
                sid,
                ExtentId(healed_ext.extent_id),
                Offset(healed_ext.start_offset),
                10,
            )
            .await
            && recs.len() >= 3
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < s2_read_deadline,
            "quarantined Secondary s2 did not receive replicated records on healed epoch {}",
            healed_ext.epoch
        );
        sleep(Duration::from_millis(50)).await;
    }

    // M3 + M4: Case 2 in-place bump MUST preserve Primary (`healed_primary == primary_addr`)
    // and never promote quarantined `s2` to Primary. Stop the *other* Secondary
    // explicitly (no fallback that could accidentally pick `s2`) and confirm
    // writes continue immediately with zero 500ms timeout stall!
    let healed_primary = healed_ext
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    assert_eq!(
        healed_primary, primary_addr,
        "M3: Case 2 in-place quarantine bump must preserve Primary without churn: {:?}",
        healed_ext.replicas
    );
    let other_sec_idx = nodes
        .iter()
        .position(|(_, a, _)| a != &healed_primary && a != &s2_addr)
        .expect("other secondary besides primary and healed s2");
    let (_, _, stopped_sec) = nodes.remove(other_sec_idx);
    stopped_sec.stop().await;

    let t0 = tokio::time::Instant::now();
    let res = cluster
        .append(sid, Bytes::from("after-other-sec-stop"))
        .await
        .unwrap();
    assert_eq!(res.offset, Offset(last_offset.0 + 1));
    assert!(
        t0.elapsed() < Duration::from_millis(350),
        "append after stopping other Secondary stalled for {:?} (expected <350ms, no 500ms replication timeout)",
        t0.elapsed()
    );

    for (_, _, en) in nodes {
        en.stop().await;
    }
    sm.stop().await;
}

/// Proactive Primary self-healing MUST preserve Model 1 0-bump rolling restarts
/// on `N = 3, RF = 3`: when Secondary `s2` is stopped (`Dead`) with no spare node,
/// SM returns `SkippedNoSpare` so `Epoch(1)` remains intact even past
/// `secondary_heal_grace_secs`.
#[tokio::test]
#[serial]
async fn proactive_heal_preserves_model1_zero_bump_when_secondary_stopped_on_n3_rf3() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 300,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let mut cfg1 = make_en_cfg(&sm_addr, "heal0-en-1", 30_000, None);
    let mut cfg2 = make_en_cfg(&sm_addr, "heal0-en-2", 30_000, None);
    let mut cfg3 = make_en_cfg(&sm_addr, "heal0-en-3", 30_000, None);
    cfg1.secondary_heal_grace_secs = 1;
    cfg2.secondary_heal_grace_secs = 1;
    cfg3.secondary_heal_grace_secs = 1;

    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en3 = ExtentNode::start(cfg3).await;
    let mut nodes = vec![
        ("heal0-en-1".to_string(), en1.addr().to_string(), en1),
        ("heal0-en-2".to_string(), en2.addr().to_string(), en2),
        ("heal0-en-3".to_string(), en3.addr().to_string(), en3),
    ];

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, _, ep1, primary_addr) = cluster
        .create_stream(
            "heal-rf3-zero-bump",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("init-0")).await.unwrap();

    // Stop one Secondary via SIGTERM (Model 1 leaves Epoch(1) intact).
    let sec_idx = nodes
        .iter()
        .position(|(_, a, _)| a != &primary_addr)
        .unwrap();
    let (_, dead_sec_addr, dead_sec) = nodes.remove(sec_idx);
    dead_sec.stop().await;

    // Keep appending for >2s (well past `secondary_heal_grace_secs = 1`).
    for i in 1..=6u64 {
        cluster
            .append(sid, Bytes::from(format!("while-down-{i}")))
            .await
            .unwrap();
        sleep(Duration::from_millis(400)).await;
    }

    // Explicit HealReplica RPC also confirms SkippedNoSpare without bumping epoch.
    let (resp_epoch, action) = sm_client
        .heal_replica(sid, Epoch(1), vec![dead_sec_addr])
        .await
        .unwrap();
    assert_eq!(resp_epoch, Epoch(1));
    assert_eq!(action, common::types::HealReplicaAction::SkippedNoSpare);

    let exts = sm_client.describe_stream(sid, 1).await.unwrap();
    assert_eq!(
        exts[0].epoch,
        Epoch(1),
        "Model 1 0-bump Secondary stop must NOT be bumped by HealReplica when no spare node exists: {exts:?}"
    );

    for (_, _, en) in nodes {
        en.stop().await;
    }
    sm.stop().await;
}

/// Proactive Primary self-healing on `N = 4, RF = 3`:
/// When a spare healthy 4th node exists and Secondary `s2` is quarantined,
/// `HealReplica` excludes `s2` and moves `Epoch(2)` onto the 3 healthy nodes
/// (including the spare 4th node).
#[tokio::test]
#[serial]
async fn proactive_heal_replaces_stalled_secondary_on_n4_rf3() {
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

    let mut ens = Vec::new();
    for i in 1..=4 {
        let mut cfg = make_en_cfg(&sm_addr, &format!("heal4-en-{i}"), 30_000, None);
        cfg.secondary_heal_grace_secs = 1;
        let en = ExtentNode::start(cfg).await;
        ens.push((format!("heal4-en-{i}"), en.addr().to_string(), en));
    }

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 4, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid1, ep1, _) = cluster
        .create_stream(
            "heal-rf3-n4",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("n4-0")).await.unwrap();

    let exts_before = sm_client.describe_stream(sid, 1).await.unwrap();
    let replica_addrs: Vec<String> = exts_before[0]
        .replicas
        .iter()
        .map(|r| r.node_addr.clone())
        .collect();
    let quarantined_sec_addr = exts_before[0]
        .replicas
        .iter()
        .find(|r| r.role >= 1)
        .unwrap()
        .node_addr
        .clone();
    let spare_addr = ens
        .iter()
        .find(|(_, a, _)| !replica_addrs.contains(a))
        .unwrap()
        .1
        .clone();

    // Quarantine `quarantined_sec_addr` and keep writing so Primary detects the stall.
    quarantine_secondary_via_gap(&quarantined_sec_addr, sid, eid1, ep1).await;
    for i in 1..=4u64 {
        cluster
            .append(sid, Bytes::from(format!("n4-quarantined-{i}")))
            .await
            .unwrap();
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Active
        {
            assert_eq!(ext.replicas.len(), 3);
            assert!(
                ext.replicas
                    .iter()
                    .all(|r| r.node_addr != quarantined_sec_addr),
                "N=4 HealReplica must exclude stalled Secondary {quarantined_sec_addr}: {:?}",
                ext.replicas
            );
            assert!(
                ext.replicas.iter().any(|r| r.node_addr == spare_addr),
                "N=4 HealReplica must promote spare node {spare_addr}: {:?}",
                ext.replicas
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Primary did not replace quarantined Secondary on N=4 RF=3: {exts:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    for (_, _, en) in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// H2 & partitioned-zombie fencing regression test:
/// - Stream 77 (`SkippedStaleEpoch`): when SM confirms `epoch` is superseded
///   (e.g., after a partitioned Primary missed Phase 1/2 seal RPCs while Dead),
///   the EN immediately fences `epoch` and deactivates its `ack_queue`, so only
///   1 `HealReplica` RPC is ever sent and subsequent zombie appends fail fast
///   with `ExtentSealed` (no 500ms timeout).
/// - Stream 78 (`SkippedNoSpare`): the EN sweeper applies exponential backoff
///   (`1s -> 2s -> 4s`) instead of firing on every 500ms tick.
#[tokio::test]
#[serial]
async fn h2_heal_sweeper_fences_stale_epoch_and_backs_off_on_skipped_no_spare() {
    use tokio::net::TcpListener;

    let stub_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stub_sm_addr = stub_listener.local_addr().unwrap().to_string();
    let stale_heal_count = Arc::new(AtomicU64::new(0));
    let nospare_heal_count = Arc::new(AtomicU64::new(0));
    let stub_stale_cnt = Arc::clone(&stale_heal_count);
    let stub_nospare_cnt = Arc::clone(&nospare_heal_count);
    let stub_stop = Arc::new(AtomicBool::new(false));
    let stub_stop_flag = Arc::clone(&stub_stop);

    let stub_task = tokio::spawn(async move {
        while !stub_stop_flag.load(Ordering::Relaxed) {
            let Ok(Ok((socket, _))) =
                tokio::time::timeout(Duration::from_millis(100), stub_listener.accept()).await
            else {
                continue;
            };
            let s_cnt = Arc::clone(&stub_stale_cnt);
            let n_cnt = Arc::clone(&stub_nospare_cnt);
            tokio::spawn(async move {
                let mut framed = Framed::new(socket, FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    let resp = match frame.variable_header {
                        VariableHeader::Connect { request_id, .. } => {
                            Frame::new(VariableHeader::ConnectAck { request_id }, None)
                        }
                        VariableHeader::Heartbeat { request_id, .. } => {
                            Frame::new(VariableHeader::HeartbeatAck { request_id }, None)
                        }
                        VariableHeader::Disconnect { request_id, .. } => {
                            Frame::new(VariableHeader::DisconnectAck { request_id }, None)
                        }
                        VariableHeader::HealReplica {
                            request_id,
                            stream_id,
                            epoch,
                            ..
                        } => {
                            let (new_epoch, action) = if stream_id == StreamId(77) {
                                s_cnt.fetch_add(1, Ordering::Relaxed);
                                (
                                    Epoch(epoch.0 + 1),
                                    common::types::HealReplicaAction::SkippedStaleEpoch,
                                )
                            } else {
                                n_cnt.fetch_add(1, Ordering::Relaxed);
                                (epoch, common::types::HealReplicaAction::SkippedNoSpare)
                            };
                            Frame::new(
                                VariableHeader::HealReplicaResp {
                                    request_id,
                                    stream_id,
                                    new_epoch,
                                    action,
                                },
                                None,
                            )
                        }
                        _ => continue,
                    };
                    if framed.send(resp).await.is_err() {
                        break;
                    }
                }
            });
        }
    });

    // Start a real Secondary (`s1`) so writes reach write quorum (Primary + s1),
    // while `s2` points at an unreachable local port so `s2` stays permanently stalled.
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_s2_addr = dead_listener.local_addr().unwrap().to_string();
    drop(dead_listener);

    let mut cfg_s1 = make_en_cfg(&stub_sm_addr, "h2-s1", 30_000, None);
    cfg_s1.secondary_heal_grace_secs = 0;
    let en_s1 = ExtentNode::start(cfg_s1).await;
    let s1_addr = en_s1.addr().to_string();

    let mut cfg_pri = make_en_cfg(&stub_sm_addr, "h2-pri", 30_000, None);
    cfg_pri.secondary_heal_grace_secs = 1; // poll every 500ms, initial backoff = 1s -> 2s -> 4s
    let en_pri = ExtentNode::start(cfg_pri).await;
    let pri_addr = en_pri.addr().to_string();

    for sid in [StreamId(77), StreamId(78)] {
        let cfg = common::types::StreamConfig {
            stream_id: sid,
            replication_factor: 3,
            epoch: Epoch(1),
            storage_class: StorageClass::Memory,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            policy: ExtentPolicy::default(),
        };
        let reg_s1 = send_raw_frame(
            &s1_addr,
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: sid.0,
                    extent_id: ExtentId(1),
                    role: 1,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: vec![],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
        )
        .await;
        assert!(
            !reg_s1.is_error_response(),
            "s1 RegisterExtent failed: {reg_s1:?}"
        );
        let reg_pri = send_raw_frame(
            &pri_addr,
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: sid.0 + 100,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: vec![s1_addr.clone(), dead_s2_addr.clone()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
        )
        .await;
        assert!(
            !reg_pri.is_error_response(),
            "pri RegisterExtent failed: {reg_pri:?}"
        );
    }

    let pri_client = StreamClient::connect(&pri_addr).await.unwrap();
    pri_client
        .append(StreamId(77), Epoch(1), Bytes::from_static(b"h2-stale"))
        .await
        .unwrap();
    pri_client
        .append(StreamId(78), Epoch(1), Bytes::from_static(b"h2-nospare"))
        .await
        .unwrap();

    // Wait for first `HealReplica` dispatches (~1.5s), then observe 3.2s (~6 sweep ticks).
    let wait_first = tokio::time::Instant::now() + Duration::from_secs(4);
    while stale_heal_count.load(Ordering::Relaxed) == 0
        || nospare_heal_count.load(Ordering::Relaxed) == 0
    {
        assert!(
            tokio::time::Instant::now() < wait_first,
            "expected HealReplica dispatches for both streams"
        );
        sleep(Duration::from_millis(50)).await;
    }
    let nospare_at_first = nospare_heal_count.load(Ordering::Relaxed);
    sleep(Duration::from_millis(3200)).await;

    // Stream 77 (`SkippedStaleEpoch`): fenced immediately on first response ->
    // MUST stay at exactly 1 RPC (zero further retries), and zombie appends fail
    // fast with `ExtentSealed`.
    assert_eq!(
        stale_heal_count.load(Ordering::Relaxed),
        1,
        "SkippedStaleEpoch must fence epoch locally so no further HealReplica RPCs fire"
    );
    let zombie_err = pri_client
        .append(StreamId(77), Epoch(1), Bytes::from_static(b"zombie"))
        .await
        .expect_err("zombie append on fenced stale epoch must fail immediately");
    assert!(
        matches!(
            zombie_err,
            common::errors::StorageError::ExtentSealed { .. }
        ),
        "expected ExtentSealed on fenced stale epoch, got {zombie_err:?}"
    );

    // Stream 78 (`SkippedNoSpare`): exponential backoff (1s -> 2s -> 4s) bounds
    // retries to <= 3 over 3.2s instead of ~6 at 1 per 500ms tick.
    let nospare_total = nospare_heal_count.load(Ordering::Relaxed);
    assert!(
        nospare_total - nospare_at_first <= 3,
        "H2: expected exponential backoff on SkippedNoSpare (<=3 retries in 3.2s), got {} additional (total={})",
        nospare_total - nospare_at_first,
        nospare_total
    );

    stub_stop.store(true, Ordering::Relaxed);
    en_pri.stop().await;
    en_s1.stop().await;
    let _ = stub_task.await;
}

/// Regression tests for `handle_heal_replica` edge cases:
/// 1. When a non-stalled Secondary is down/unreachable on `N = 3, RF = 3` and
///    another Secondary (`s2`) is stalled & reachable, `HealReplica` MUST keep
///    the healthy current Primary at `role = 0` and place `s2` as Secondary
///    (never promoting the stalled Secondary to Primary and never picking the
///    dead peer).
/// 2. Two concurrent `HealReplica` RPCs for the same `(stream, epoch)` MUST
///    return exactly one `Healed` and one `SkippedStaleEpoch` (with SM
///    `replica_heals_ok_total` incremented once and `replica_heals_skipped_total`
///    incremented once).
#[tokio::test]
#[serial]
async fn heal_replica_preserves_primary_when_other_secondary_down_and_concurrent_heal_counts_once()
{
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let mut ens = Vec::new();
    for i in 1..=3 {
        let mut cfg = make_en_cfg(&sm_addr, &format!("heal-edge-en-{i}"), 30_000, None);
        cfg.secondary_heal_grace_secs = 0; // manual RPC control
        cfg.shutdown_isolate_timeout_secs = 0;
        let en = ExtentNode::start(cfg).await;
        ens.push((format!("heal-edge-en-{i}"), en.addr().to_string(), en));
    }

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let sm_client2 = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // ── Part 1: Concurrent HealReplica on the same (stream, epoch) ──
    let (sid_conc, _, ep_conc, _) = cluster
        .create_stream(
            "heal-concurrent",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster
        .append(sid_conc, Bytes::from("conc-0"))
        .await
        .unwrap();
    let conc_exts = sm_client.describe_stream(sid_conc, 1).await.unwrap();
    let conc_sec = conc_exts[0]
        .replicas
        .iter()
        .find(|r| r.role >= 1)
        .unwrap()
        .node_addr
        .clone();

    let ok_before = sm.metrics().replica_heals_ok_total.load(Ordering::Relaxed);
    let skip_before = sm
        .metrics()
        .replica_heals_skipped_total
        .load(Ordering::Relaxed);

    let (r1, r2) = tokio::join!(
        sm_client.heal_replica(sid_conc, ep_conc, vec![conc_sec.clone()]),
        sm_client2.heal_replica(sid_conc, ep_conc, vec![conc_sec]),
    );
    let (_, act1) = r1.expect("first concurrent heal_replica succeeded");
    let (_, act2) = r2.expect("second concurrent heal_replica succeeded");
    let mut actions = [act1, act2];
    actions.sort_by_key(|a| a.as_u8());
    assert_eq!(
        actions,
        [
            common::types::HealReplicaAction::Healed,
            common::types::HealReplicaAction::SkippedStaleEpoch,
        ],
        "concurrent HealReplica calls must yield exactly one Healed and one SkippedStaleEpoch"
    );
    assert_eq!(
        sm.metrics().replica_heals_ok_total.load(Ordering::Relaxed) - ok_before,
        1,
        "replica_heals_ok_total must increment exactly once across concurrent calls"
    );
    assert_eq!(
        sm.metrics()
            .replica_heals_skipped_total
            .load(Ordering::Relaxed)
            - skip_before,
        1,
        "replica_heals_skipped_total must increment once for the concurrent loser"
    );

    // ── Part 2: Non-stalled Secondary down while stalled Secondary is reachable ──
    let (sid_keep_pri, _, ep1, primary_addr) = cluster
        .create_stream(
            "heal-keep-primary",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster
        .append(sid_keep_pri, Bytes::from("keep-0"))
        .await
        .unwrap();

    // Create extra streams to give `primary_addr` higher active-primary count so
    // an unconstrained Allocator would otherwise promote `stalled_sec` to role 0.
    let exts = sm_client.describe_stream(sid_keep_pri, 1).await.unwrap();
    let secondaries: Vec<String> = exts[0]
        .replicas
        .iter()
        .filter(|r| r.role >= 1)
        .map(|r| r.node_addr.clone())
        .collect();
    let down_sec_addr = secondaries[0].clone();
    let stalled_sec_addr = secondaries[1].clone();

    // Stop `down_sec_addr` directly (leaving `primary_addr` + `stalled_sec_addr` Alive).
    let down_idx = ens
        .iter()
        .position(|(_, a, _)| a == &down_sec_addr)
        .expect("down secondary node");
    let (_, _, down_en) = ens.remove(down_idx);
    down_en.stop().await;

    let (new_ep, action) = sm_client
        .heal_replica(sid_keep_pri, ep1, vec![stalled_sec_addr.clone()])
        .await
        .unwrap();
    assert_eq!(action, common::types::HealReplicaAction::Healed);
    assert!(new_ep.0 > ep1.0);

    let after = sm_client.describe_stream(sid_keep_pri, 1).await.unwrap();
    let new_primary = after[0]
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    assert_eq!(
        new_primary, primary_addr,
        "healthy Primary must stay at role=0 and never promote stalled Secondary {stalled_sec_addr}: {:?}",
        after[0].replicas
    );
    assert!(
        after[0]
            .replicas
            .iter()
            .any(|r| r.role == 1 && r.node_addr == stalled_sec_addr),
        "stalled Secondary must remain at role=1 on the healed epoch: {:?}",
        after[0].replicas
    );
    assert!(
        after[0]
            .replicas
            .iter()
            .all(|r| r.node_addr != down_sec_addr),
        "dead Secondary {down_sec_addr} must be excluded from the healed epoch: {:?}",
        after[0].replicas
    );

    cluster
        .append(sid_keep_pri, Bytes::from("keep-after-heal"))
        .await
        .unwrap();

    for (_, _, en) in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// Regression test for `RF = 5` with two stalled minority Secondaries:
/// while `[Primary, s1, s2]` still satisfy write quorum (`required_acks = 2`),
/// quarantining both `s3` and `s4` must be detected and healed in a single
/// epoch bump (`Epoch(1) -> Epoch(2)`), preserving the Primary and restoring
/// replication to all 5 replicas.
#[tokio::test]
#[serial]
async fn proactive_heal_rf5_heals_two_stalled_secondaries_in_one_round() {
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

    let mut ens = Vec::new();
    for i in 1..=5 {
        let mut cfg = make_en_cfg(&sm_addr, &format!("heal5-en-{i}"), 30_000, None);
        cfg.secondary_heal_grace_secs = 1;
        let en = ExtentNode::start(cfg).await;
        ens.push((format!("heal5-en-{i}"), en.addr().to_string(), en));
    }

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (sid, eid1, ep1, primary_addr) = cluster
        .create_stream(
            "heal-rf5-two-stalled",
            5,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("rf5-0")).await.unwrap();

    let exts_before = sm_client.describe_stream(sid, 1).await.unwrap();
    let secondaries: Vec<String> = exts_before[0]
        .replicas
        .iter()
        .filter(|r| r.role >= 1)
        .map(|r| r.node_addr.clone())
        .collect();
    assert_eq!(secondaries.len(), 4);

    // Quarantine TWO minority Secondaries (s3 and s4) while Primary + s1 + s2
    // still form 3/5 write quorum (`required_acks = 2`).
    let q1 = secondaries[2].clone();
    let q2 = secondaries[3].clone();
    quarantine_secondary_via_gap(&q1, sid, eid1, ep1).await;
    quarantine_secondary_via_gap(&q2, sid, eid1, ep1).await;

    for i in 1..=4u64 {
        cluster
            .append(sid, Bytes::from(format!("rf5-quarantined-{i}")))
            .await
            .unwrap();
    }

    // Wait for Primary's heal sweeper to bump Epoch(1) -> Epoch(2) in one round.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let (healed_epoch, healed_eid) = loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Active
        {
            assert_eq!(ext.replicas.len(), 5);
            let healed_pri = ext
                .replicas
                .iter()
                .find(|r| r.role == 0)
                .unwrap()
                .node_addr
                .clone();
            assert_eq!(
                healed_pri, primary_addr,
                "RF=5 in-place heal must preserve Primary {primary_addr}: {:?}",
                ext.replicas
            );
            break (ext.epoch, ExtentId(ext.extent_id));
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Primary did not heal two stalled RF=5 Secondaries: {exts:?}"
        );
        sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(
        healed_epoch,
        Epoch(2),
        "both stalled RF=5 Secondaries should be healed in a single epoch bump"
    );

    // Append post-heal records and confirm BOTH previously quarantined Secondaries
    // now receive and serve them.
    let post = cluster
        .append(sid, Bytes::from("rf5-post-heal"))
        .await
        .unwrap();
    assert_eq!(post.epoch, healed_epoch);
    for addr in [&q1, &q2] {
        let sec_client = StreamClient::connect(addr).await.unwrap();
        let read_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(recs) = sec_client.read(sid, healed_eid, post.offset, 1).await
                && recs.len() == 1
                && recs[0].payload == "rf5-post-heal"
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < read_deadline,
                "previously quarantined RF=5 Secondary {addr} did not receive post-heal record"
            );
            sleep(Duration::from_millis(50)).await;
        }
    }

    for (_, _, en) in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// Primary-driven `HealReplica` (`0x1D`) on `RF = 2` quorum loss:
/// 1. On `N = 3, RF = 2` with long heartbeat timers (`30s`), abruptly killing
///    the Secondary triggers immediate downstream connect-failure detection on
///    the Primary -> `HealReplica` -> `Epoch(2)` on the 2 surviving nodes in
///    well under 2s (instead of waiting 45s for heartbeat expiry), with zero
///    data loss.
/// 2. On `N = 2, RF = 2` (no spare node), `HealReplica` for a dead/unreachable
///    Secondary returns `SkippedNoSpare` without thrashing or bumping the epoch.
#[tokio::test]
#[serial]
async fn rf2_secondary_crash_heals_fast_via_primary_and_n2_skips_no_spare() {
    let _ = env_logger::try_init();
    let s3 = s3_test_config();

    // Deliberately long heartbeat check (30s) so heartbeat_checker CANNOT mask
    // Primary-driven RF=2 HealReplica.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 30_000,
        ..Default::default()
    };
    let _meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let mut cfg1 = make_en_cfg(&sm_addr, "rf2-heal-1", 30_000, Some(&s3));
    let mut cfg2 = make_en_cfg(&sm_addr, "rf2-heal-2", 30_000, Some(&s3));
    let mut cfg3 = make_en_cfg(&sm_addr, "rf2-heal-3", 30_000, Some(&s3));
    cfg1.secondary_heal_grace_secs = 5;
    cfg2.secondary_heal_grace_secs = 5;
    cfg3.secondary_heal_grace_secs = 5;
    ensure_s3_bucket(&cfg1).await;

    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en3 = ExtentNode::start(cfg3).await;
    let mut ens: Vec<(String, ExtentNode)> = vec![
        (en1.addr().to_string(), en1),
        (en2.addr().to_string(), en2),
        (en3.addr().to_string(), en3),
    ];

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let (sid, _eid1, ep1, _primary_addr) = cluster
        .create_stream(
            "rf2-fast-heal",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));

    for i in 0..10u64 {
        let res = cluster
            .append(sid, Bytes::from(format!("pre-{i}")))
            .await
            .unwrap();
        assert_eq!(res.offset, Offset(i));
    }

    let exts_before = sm_client.describe_stream(sid, 1).await.unwrap();
    let sec_addr = exts_before[0]
        .replicas
        .iter()
        .find(|r| r.role >= 1)
        .expect("RF=2 stream must have a Secondary")
        .node_addr
        .clone();

    // Part 1: Abruptly kill the Secondary (no SIGTERM/Disconnect; HB won't expire for 45s).
    let pos = ens.iter().position(|(a, _)| a == &sec_addr).unwrap();
    let (_, victim) = ens.remove(pos);
    let t0 = tokio::time::Instant::now();
    victim.kill();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let healed_epoch = loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Active
        {
            assert_eq!(ext.replicas.len(), 2);
            assert!(
                !ext.replicas.iter().any(|r| r.node_addr == sec_addr),
                "healed RF=2 epoch must exclude crashed Secondary {sec_addr}: {:?}",
                ext.replicas
            );
            break ext.epoch;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Primary did not fast-heal RF=2 stream within 3s after Secondary kill: {exts:?}"
        );
        sleep(Duration::from_millis(25)).await;
    };
    let heal_elapsed = t0.elapsed();
    assert!(
        heal_elapsed < Duration::from_secs(2),
        "RF=2 Primary-driven HealReplica took too long: {heal_elapsed:?}"
    );

    // Post-heal appends & full sequential readback must verify 100% of records.
    for i in 10..20u64 {
        let res = cluster
            .append(sid, Bytes::from(format!("post-{i}")))
            .await
            .unwrap();
        assert_eq!(res.epoch, healed_epoch);
        assert_eq!(res.offset, Offset(i));
    }
    let all = cluster.read(sid, Offset(0), 20).await.unwrap();
    assert_eq!(all.len(), 20);
    for (i, rec) in all.iter().enumerate() {
        let expected = if i < 10 {
            format!("pre-{i}")
        } else {
            format!("post-{i}")
        };
        assert_eq!(rec.payload.as_ref(), expected.as_bytes());
    }

    // Part 2: Kill the new Secondary when no 3rd spare node exists (N=2 alive -> 1 alive).
    // Explicit HealReplica must return SkippedNoSpare without bumping healed_epoch.
    let exts_after = sm_client.describe_stream(sid, 1).await.unwrap();
    let sec2_addr = exts_after[0]
        .replicas
        .iter()
        .find(|r| r.role >= 1)
        .unwrap()
        .node_addr
        .clone();
    let pos2 = ens.iter().position(|(a, _)| a == &sec2_addr).unwrap();
    let (_, victim2) = ens.remove(pos2);
    victim2.kill();

    let (resp_epoch, action) = sm_client
        .heal_replica(sid, healed_epoch, vec![sec2_addr])
        .await
        .unwrap();
    assert_eq!(resp_epoch, healed_epoch);
    assert_eq!(action, common::types::HealReplicaAction::SkippedNoSpare);

    for (_, en) in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// Waking `heartbeat_checker` immediately when `handle_connect` observes a new
/// `incarnation_id` recovers fast in-place Secondary restarts (`A3`) without
/// waiting for `heartbeat_check_interval_ms`.
#[tokio::test]
#[serial]
async fn connect_incarnation_change_wakes_heartbeat_checker_immediately() {
    let _ = env_logger::try_init();
    let s3 = s3_test_config();

    // 30s heartbeat check interval: without the Connect wake-up, failover would
    // take up to 30s.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 30_000,
        ..Default::default()
    };
    let _meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Disable Primary-driven HealReplica (`secondary_heal_grace_secs = 0`) so
    // this test strictly verifies the `handle_connect` -> `heartbeat_checker` wake-up.
    let mut cfg1 = make_en_cfg(&sm_addr, "wake-en-1", 30_000, Some(&s3));
    let mut cfg2 = make_en_cfg(&sm_addr, "wake-en-2", 30_000, Some(&s3));
    let mut cfg3 = make_en_cfg(&sm_addr, "wake-en-3", 30_000, Some(&s3));
    cfg1.secondary_heal_grace_secs = 0;
    cfg2.secondary_heal_grace_secs = 0;
    cfg3.secondary_heal_grace_secs = 0;
    ensure_s3_bucket(&cfg1).await;

    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en3 = ExtentNode::start(cfg3).await;
    let mut ens: Vec<(String, String, ExtentNode)> = vec![
        ("wake-en-1".into(), en1.addr().to_string(), en1),
        ("wake-en-2".into(), en2.addr().to_string(), en2),
        ("wake-en-3".into(), en3.addr().to_string(), en3),
    ];

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let (sid, _eid1, ep1, _primary_addr) = cluster
        .create_stream(
            "wake-incarnation-rf2",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));

    for i in 0..8u64 {
        let res = cluster
            .append(sid, Bytes::from(format!("wake-pre-{i}")))
            .await
            .unwrap();
        assert_eq!(res.offset, Offset(i));
    }

    let exts_before = sm_client.describe_stream(sid, 1).await.unwrap();
    let sec_addr = exts_before[0]
        .replicas
        .iter()
        .find(|r| r.role >= 1)
        .unwrap()
        .node_addr
        .clone();
    let pos = ens.iter().position(|(_, a, _)| a == &sec_addr).unwrap();
    let (sec_node_id, _, victim) = ens.remove(pos);
    let sec_port = victim.addr().port();

    // Abruptly kill Secondary and immediately restart in-place on the same port
    // (new incarnation_id). Wait briefly for the aborted listener task to drop.
    victim.kill();
    sleep(Duration::from_millis(50)).await;
    let mut restart_cfg = make_en_cfg(&sm_addr, &sec_node_id, 30_000, Some(&s3));
    restart_cfg.port = sec_port;
    restart_cfg.secondary_heal_grace_secs = 0;
    let t0 = tokio::time::Instant::now();
    let restarted = ExtentNode::start(restart_cfg).await;
    ens.push((sec_node_id, restarted.addr().to_string(), restarted));

    // Must fail over within 2s (vs 30s heartbeat_check_interval_ms).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let new_epoch = loop {
        let exts = sm_client.describe_stream(sid, 1).await.unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Active
        {
            break ext.epoch;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Connect incarnation change did not wake heartbeat_checker promptly: {exts:?}"
        );
        sleep(Duration::from_millis(25)).await;
    };
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "incarnation-triggered failover took too long: {:?}",
        t0.elapsed()
    );

    let post = cluster.append(sid, Bytes::from("wake-post")).await.unwrap();
    assert_eq!(post.epoch, new_epoch);
    assert_eq!(post.offset, Offset(8));
    let recs = cluster.read(sid, Offset(0), 9).await.unwrap();
    assert_eq!(recs.len(), 9);
    assert_eq!(recs[8].payload, "wake-post");

    for (_, _, en) in ens {
        en.stop().await;
    }
    sm.stop().await;
}
