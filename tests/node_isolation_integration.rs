//! Integration tests for graceful ExtentNode decommissioning, isolation API,
//! `SIGTERM` self-isolation, and the `lsctl` admin CLI.

mod support;

use std::process::Command;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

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

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn isolate_primary_and_secondary_under_live_writes_with_s3_flush() {
    support::init_logging("warn");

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

    // Seed initial records on both streams.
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

    sleep(Duration::from_millis(60)).await;

    // 1. Isolate the Primary of the RF=3 stream by address.
    let iso_res = sm_client.isolate_node(&primary_rf3_addr).await.unwrap();
    assert_eq!(iso_res.state, NodeState::Draining);
    assert!(iso_res.streams_sealed >= 1);
    assert_eq!(iso_res.streams_failed, 0);
    assert_eq!(iso_res.remaining_active_extents, 0);

    // Wait for all sealed S3 extents on the isolated Primary to flush to S3.
    wait_node_drained(&sm_client, &iso_res.node_id, Duration::from_secs(15)).await;

    // Verify new active epoch of s_rf3 excludes the isolated node.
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

    // 2. Also isolate a Secondary of s_rf3 (we have 3 Alive nodes left, so RF=3 degrades to 2).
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
    assert_eq!(iso_sec.remaining_active_extents, 0);
    wait_node_drained(&sm_client, &iso_sec.node_id, Duration::from_secs(15)).await;

    sleep(Duration::from_millis(80)).await;
    stop_writers.store(true, Ordering::Release);
    writer3.await.unwrap();
    writer1.await.unwrap();
    assert_eq!(write_errors.load(Ordering::Relaxed), 0);

    // Stop the first isolated node completely; verify all historical + new records
    // remain readable (cold S3 + live peers) with exact contents and monotonic timestamps.
    let mut nodes = vec![en1, en2, en3, en4];
    let idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_rf3_addr)
        .unwrap();
    let stopped_node = nodes.remove(idx);
    stopped_node.stop().await;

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
async fn draining_state_durability_unisolate_auto_rejoin_and_crash_mid_drain() {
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

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "node-alpha", 400, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "node-beta", 400, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "node-gamma", 400, None)).await;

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

    let en1_restarted = ExtentNode::start(make_en_cfg(&sm_addr, "node-alpha", 400, None)).await;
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

    // 6. Isolate node-beta and kill it abruptly (crash / Spot force-reclaim mid-drain):
    //    heartbeat expiry MUST transition Draining -> Dead automatically.
    let iso_beta = sm_client.isolate_node("node-beta").await.unwrap();
    assert_eq!(iso_beta.state, NodeState::Draining);
    en2.kill();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let d = sm_client.describe_node(Some("node-beta")).await.unwrap();
        if d[0].state == NodeState::Dead {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "crashed draining node-beta did not expire to Dead: {:?}",
            d[0]
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Isolating or unisolating a Dead node must be rejected cleanly.
    assert!(sm_client.isolate_node("node-beta").await.is_err());
    assert!(sm_client.unisolate_node("node-beta").await.is_err());

    en1_restarted.stop().await;
    en3.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn extent_node_sigterm_self_isolation_graceful_failover() {
    support::init_logging("warn");

    // Disable background heartbeat_checker ticks (60s) to prove `ExtentNode::stop()`
    // itself triggers immediate 1-RTT self-isolation before stopping TCP ingress.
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

    for i in 0..15u64 {
        let r = cluster
            .append(s_rf2, Bytes::from(format!("pre-stop-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Trigger graceful stop (the exact path executed on SIGTERM) on the Primary.
    let mut nodes = vec![en1, en2, en3];
    let idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let primary_en = nodes.remove(idx);

    // Keep writing concurrently while Primary stops.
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

    sleep(Duration::from_millis(30)).await;
    primary_en.stop().await;
    sleep(Duration::from_millis(80)).await;

    stop_flag.store(true, Ordering::Release);
    writer.await.unwrap();

    // Verify epoch advanced immediately, old extent flushed to S3, and all records read back.
    let extents = sm_client.describe_stream(s_rf2, 0).await.unwrap();
    let active = extents
        .iter()
        .find(|e| e.state == ExtentState::Active)
        .expect("active extent after stop");
    assert!(active.epoch.0 >= 2);
    assert!(active.replicas.iter().all(|r| r.node_addr != primary_addr));

    let pre_stop_ext = extents
        .iter()
        .find(|e| e.extent_id == 1)
        .expect("initial extent 1");
    assert_eq!(
        pre_stop_ext.state,
        ExtentState::Flushed,
        "SIGTERM self-isolated primary must flush sealed extent to S3 before exiting"
    );

    let count = total_written.load(Ordering::Acquire);
    let records = cluster.read(s_rf2, Offset(0), count as u16).await.unwrap();
    assert_eq!(records.len() as u64, count);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
    }

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn lsctl_cli_end_to_end_describe_isolate_and_unisolate() {
    support::init_logging("warn");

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
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 1000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-2", 1000, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "cli-en-3", 1000, Some(&s3))).await;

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

    // 3. `lsctl describe stream <name>` & `<id>`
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

    en1.stop().await;
    en2.stop().await;
    en3.stop().await;
    sm.stop().await;
}
