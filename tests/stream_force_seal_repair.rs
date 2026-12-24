//! Integration tests for automatic all-`UnknownStream` recovery (`Memory` / `S3`)
//! and operator `RepairStream` (`0x42` / `lsctl repair stream`) force-seal recovery.
//!
//! Uses embedded single-node OpenRaft + RocksDB StreamManager and `file://`
//! object store — zero external MySQL or S3 required.

use std::net::TcpListener as StdTcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, MetadataBackendKind, RaftPeerConfig, StreamManagerConfig};
use common::types::{
    ExtentPolicy, ExtentState, Offset, RepairOutcome, StorageClass, StreamId, TimestampType,
};
use extent_node::ExtentNode;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::time::sleep;

fn alloc_local_port() -> u16 {
    static NEXT_PORT: AtomicU16 = AtomicU16::new(28000);
    for _ in 0..2000 {
        let candidate = NEXT_PORT.fetch_add(1, Ordering::Relaxed);
        if candidate < 60000 && StdTcpListener::bind(("127.0.0.1", candidate)).is_ok() {
            return candidate;
        }
    }
    let l = StdTcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    l.local_addr().unwrap().port()
}

async fn start_raft_sm(dir: &Path, controller_interval_ms: u32) -> (StreamManager, String) {
    let rpc_port = alloc_local_port();
    let raft_port = alloc_local_port();
    let cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: rpc_port,
        advertise_ip: "127.0.0.1".into(),
        metadata_backend: MetadataBackendKind::Raft,
        raft: common::config::RaftConfig {
            raft_node_id: 1,
            raft_port,
            raft_data_dir: dir.join("sm-raft").to_string_lossy().to_string(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: format!("127.0.0.1:{raft_port}"),
                rpc_addr: format!("127.0.0.1:{rpc_port}"),
            }],
            raft_heartbeat_interval_ms: 100,
            raft_election_timeout_min_ms: 300,
            raft_election_timeout_max_ms: 600,
            ..Default::default()
        },
        controller_interval_ms,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let sm = StreamManager::start(cfg).await;
    let addr = sm.addr().to_string();
    sleep(Duration::from_millis(500)).await;
    (sm, addr)
}

fn make_en_config(
    node_id: &str,
    port: u16,
    az: &str,
    sm_addr: &str,
    s3_dir: &Path,
    journal_path: Option<&Path>,
    heartbeat_interval_ms: u32,
) -> ExtentNodeConfig {
    ExtentNodeConfig {
        node_id: node_id.to_string(),
        availability_zone: az.to_string(),
        placement_group: "pg-1".to_string(),
        bind_ip: "127.0.0.1".into(),
        port,
        advertise_ip: "127.0.0.1".into(),
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms,
        replication_timeout_ms: 2000,
        object_storage: common::config::ObjectStorageConfig {
            object_store_url: format!("file://{}", s3_dir.display()),
            s3_namespace: "repair-test".into(),
            s3_compression: "none".into(),
            ..Default::default()
        },
        flush_interval_secs: 300,
        journal_path: journal_path
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_default(),
        journal_size_bytes: 8 * 1024 * 1024,
        journal_io_depth: 32,
        journal_max_batch_bytes: 128 * 1024,
        journal_direct_io: true,
        ..ExtentNodeConfig::default()
    }
}

async fn wait_nodes_alive(sm_addr: &str, expected: usize) {
    let sm = StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for _ in 0..50 {
        if let Ok(nodes) = sm.describe_node(None).await {
            let alive = nodes
                .iter()
                .filter(|n| n.state == common::types::NodeState::Alive)
                .count();
            if alive >= expected {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {expected} Alive ExtentNodes");
}

async fn wait_nodes_dead(sm_addr: &str, expected_dead: usize) {
    let sm = StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for _ in 0..60 {
        if let Ok(nodes) = sm.describe_node(None).await {
            let dead = nodes
                .iter()
                .filter(|n| n.state == common::types::NodeState::Dead)
                .count();
            if dead >= expected_dead {
                return;
            }
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for {expected_dead} Dead ExtentNodes");
}

async fn wait_extent_flushed(sm: &StreamClient, sid: StreamId, extent_id: u32, min_end: u64) {
    for _ in 0..100 {
        if let Ok(exts) = sm.describe_stream(sid, 10, sm.request_timeout()).await
            && exts.iter().any(|e| {
                e.extent_id == extent_id
                    && e.state == ExtentState::Flushed
                    && e.end_offset >= min_end
            })
        {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let exts = sm
        .describe_stream(sid, 10, sm.request_timeout())
        .await
        .unwrap_or_default();
    panic!(
        "timed out waiting for stream {sid} extent {extent_id} Flushed >= {min_end}; extents={exts:?}"
    );
}

async fn wait_replicas_stale(sm: &StreamClient, sid: StreamId) {
    for _ in 0..60 {
        if let Ok(exts) = sm.describe_stream(sid, 1, sm.request_timeout()).await
            && let Some(ext) = exts.first()
            && ext.replicas.iter().all(|r| !r.is_alive)
        {
            return;
        }
        sleep(Duration::from_millis(100)).await;
    }
    let exts = sm
        .describe_stream(sid, 1, sm.request_timeout())
        .await
        .unwrap_or_default();
    panic!("timed out waiting for stream {sid} old replicas to become stale; extents={exts:?}");
}

#[tokio::test]
async fn auto_all_unknown_stream_recovers_memory_and_s3_preserving_flushed_floor() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    // Long controller interval so we control when seals happen deterministically.
    let (sm_inst, sm_addr) = start_raft_sm(tmp.path(), 30_000).await;

    let mut cfgs = Vec::new();
    let mut nodes = Vec::new();
    for i in 0..2usize {
        let port = alloc_local_port();
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            None,
            2000,
        );
        nodes.push(ExtentNode::start(cfg.clone()).await);
        cfgs.push(cfg);
    }
    wait_nodes_alive(&sm_addr, 2).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // 1) RF=2 S3 stream with an already-Flushed Epoch 1 extent [0, 10) and an
    //    unflushed Mutable Epoch 2 extent [10, 20) plus a Flushed extent inside
    //    the same epoch (after autonomous rollover -> seal).
    let sid_s3 = sm
        .create_stream(
            "auto-s3-rf2",
            2,
            StorageClass::S3,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_s3_1, _) = sm
        .wait_stream_ready(sid_s3, sm.request_timeout())
        .await
        .unwrap();
    for i in 0..10u64 {
        cluster
            .append(sid_s3, Bytes::from(format!("durable-{i}")))
            .await
            .unwrap();
    }
    // Seal Epoch 1 -> Epoch 2 and wait until Epoch 1 extent is Flushed in S3.
    let (ep_s3_2, _) = sm.seal(sid_s3, ep_s3_1).await.unwrap();
    wait_extent_flushed(&sm, sid_s3, 1, 10).await;

    // Append 8 unflushed records on Epoch 2 (in RAM only).
    for i in 10..18u64 {
        cluster
            .append(sid_s3, Bytes::from(format!("lost-{i}")))
            .await
            .unwrap();
    }

    // 2) RF=1 Memory stream with 5 unflushed records.
    let sid_mem1 = sm
        .create_stream(
            "auto-mem-rf1",
            1,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_mem1, _) = sm
        .wait_stream_ready(sid_mem1, sm.request_timeout())
        .await
        .unwrap();
    for i in 0..5u64 {
        cluster
            .append(sid_mem1, Bytes::from(format!("mem1-{i}")))
            .await
            .unwrap();
    }

    // Simulate full-cluster power loss: SIGKILL both nodes and restart with empty RAM.
    for en in nodes.drain(..) {
        en.kill();
    }
    sleep(Duration::from_millis(150)).await;
    for cfg in &cfgs {
        nodes.push(ExtentNode::start(cfg.clone()).await);
    }
    wait_nodes_alive(&sm_addr, 2).await;

    // Both replicas affirmatively return UnknownStream after restart. Either
    // StreamController's incarnation-change wake-up already auto-recovered the
    // streams, or `sm.seal` drives auto-recovery directly (both succeed!).
    let (ep_s3_3, _) = sm.seal(sid_s3, ep_s3_2).await.unwrap();
    assert!(ep_s3_3.0 > ep_s3_2.0);
    let (ep_mem1_2, _) = sm.seal(sid_mem1, ep_mem1).await.unwrap();
    assert!(ep_mem1_2.0 > ep_mem1.0);

    // S3 stream must resume at offset 10 (preserving Flushed [0, 10)) and accept new writes.
    let res = cluster
        .append(sid_s3, Bytes::from("after-reboot-10"))
        .await
        .unwrap();
    assert_eq!(res.offset.0, 10);
    let read_pre = cluster.read(sid_s3, Offset(0), 10).await.unwrap();
    assert_eq!(read_pre.len(), 10);
    assert_eq!(read_pre[0].payload.as_ref(), b"durable-0");
    let read_post = cluster.read(sid_s3, Offset(10), 10).await.unwrap();
    assert_eq!(read_post.len(), 1);
    assert_eq!(read_post[0].payload.as_ref(), b"after-reboot-10");

    // Memory RF=1 stream must resume at offset 0 and accept new writes.
    let mem_res = cluster
        .append(sid_mem1, Bytes::from("mem1-after"))
        .await
        .unwrap();
    assert_eq!(mem_res.offset.0, 0);

    // Verify transition metadata and auto data-loss seal counter.
    assert_eq!(
        sm_inst
            .metrics()
            .data_loss_seals_auto_total
            .load(Ordering::Relaxed),
        2
    );
    let transitions = sm.describe_transitions(sid_s3, 5).await.unwrap();
    assert!(
        transitions
            .iter()
            .any(|t| t.epoch == ep_s3_3.0 && t.prev_end_offset == Some(10)),
        "expected transition for epoch {} at floor offset 10 in {transitions:?}",
        ep_s3_3.0
    );

    for en in nodes {
        en.stop().await;
    }
}

#[tokio::test]
async fn journals3_and_unreachable_replicas_stay_fail_closed_until_manual_repair() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    let j_dir = tmp.path().join("journal");
    std::fs::create_dir_all(&s3_dir).unwrap();
    std::fs::create_dir_all(&j_dir).unwrap();
    let (sm_inst, sm_addr) = start_raft_sm(tmp.path(), 30_000).await;

    let j_path = j_dir.join("en-0.ring");
    let cfg0 = make_en_config(
        "en-0",
        alloc_local_port(),
        "az-0",
        &sm_addr,
        &s3_dir,
        Some(&j_path),
        500,
    );
    let cfg1 = make_en_config(
        "en-1",
        alloc_local_port(),
        "az-1",
        &sm_addr,
        &s3_dir,
        None,
        500,
    );
    let en0 = ExtentNode::start(cfg0.clone()).await;
    let en1 = ExtentNode::start(cfg1.clone()).await;
    wait_nodes_alive(&sm_addr, 2).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // JournalS3 RF=2 stream (Primary on journal-enabled en-0).
    let sid_js3 = sm
        .create_stream(
            "js3-wiped",
            2,
            StorageClass::JournalS3,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_js3, _) = sm
        .wait_stream_ready(sid_js3, sm.request_timeout())
        .await
        .unwrap();
    for i in 0..6u64 {
        cluster
            .append(sid_js3, Bytes::from(format!("js3-{i}")))
            .await
            .unwrap();
    }

    // Kill both nodes AND wipe the local journal file (simulating permanent local disk loss).
    en0.kill();
    en1.kill();
    sleep(Duration::from_millis(150)).await;
    let _ = std::fs::remove_file(&j_path);

    let en0_new = ExtentNode::start(cfg0).await;
    let en1_new = ExtentNode::start(cfg1).await;
    wait_replicas_stale(&sm, sid_js3).await;
    wait_nodes_alive(&sm_addr, 2).await;

    // Automatic seal MUST stay fail-closed for JournalS3 even though all replicas return UnknownStream.
    let auto_err = sm.seal(sid_js3, ep_js3).await;
    assert!(
        auto_err.is_err(),
        "JournalS3 must NOT auto-truncate on all-UnknownStream; got {auto_err:?}"
    );

    // Wire-level guard: repair_stream without accept_data_loss (and dry_run=false) MUST be rejected.
    let guard_err = sm
        .repair_stream(
            sid_js3,
            None,
            false,
            false,
            false,
            sm.default_repair_timeout(),
        )
        .await;
    assert!(
        guard_err.is_err(),
        "repair_stream must reject dry_run=false && accept_data_loss=false"
    );

    // Dry-run inspects without mutating epoch.
    let dry = sm
        .repair_stream(
            sid_js3,
            None,
            false,
            true,
            false,
            sm.default_repair_timeout(),
        )
        .await
        .unwrap();
    assert_eq!(dry.len(), 1);
    assert_eq!(dry[0].outcome, RepairOutcome::WouldRepairDataLoss);
    assert!(dry[0].data_loss);
    assert_eq!(dry[0].old_epoch, ep_js3.0);
    assert_eq!(dry[0].new_epoch, ep_js3.0);

    // Explicit manual repair with accept_data_loss recovers JournalS3 cleanly.
    let repaired = sm
        .repair_stream(
            sid_js3,
            None,
            false,
            false,
            true,
            sm.default_repair_timeout(),
        )
        .await
        .unwrap();
    assert_eq!(repaired.len(), 1);
    assert_eq!(
        repaired[0].outcome,
        RepairOutcome::RepairedFromMetadataFloor
    );
    assert!(repaired[0].data_loss);
    assert!(repaired[0].new_epoch > ep_js3.0);

    let post = cluster
        .append(sid_js3, Bytes::from("js3-recovered"))
        .await
        .unwrap();
    assert_eq!(post.offset.0, 0);
    assert_eq!(
        sm_inst
            .metrics()
            .data_loss_seals_manual_total
            .load(Ordering::Relaxed),
        1
    );

    en0_new.stop().await;
    en1_new.stop().await;
}

#[tokio::test]
async fn lsctl_repair_stream_moves_dead_replica_set_to_surviving_nodes_and_supports_all() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path(), 250).await;

    // Boot 4 ExtentNodes; create an RF=2 S3 stream (on 2 of them) and a healthy stream.
    let mut nodes: Vec<(String, String, Option<ExtentNode>)> = Vec::new();
    for i in 0..4usize {
        let port = alloc_local_port();
        let node_id = format!("en-{i}");
        let addr = format!("127.0.0.1:{port}");
        let cfg = make_en_config(
            &node_id,
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            None,
            400,
        );
        let en = ExtentNode::start(cfg).await;
        nodes.push((node_id, addr, Some(en)));
    }
    wait_nodes_alive(&sm_addr, 4).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    let sid_stuck = sm
        .create_stream(
            "stuck-s3",
            2,
            StorageClass::S3,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid_stuck, sm.request_timeout())
        .await
        .unwrap();
    for i in 0..8u64 {
        cluster
            .append(sid_stuck, Bytes::from(format!("s3-flushed-{i}")))
            .await
            .unwrap();
    }
    // Seal Epoch 1 so [0, 8) flushes to S3.
    let (ep2, _) = sm.seal(sid_stuck, ep1).await.unwrap();
    wait_extent_flushed(&sm, sid_stuck, 1, 8).await;

    // Append 5 unflushed records on Epoch 2.
    for i in 8..13u64 {
        cluster
            .append(sid_stuck, Bytes::from(format!("s3-unflushed-{i}")))
            .await
            .unwrap();
    }

    // Identify the exact 2 replicas hosting Epoch 2 of `stuck-s3` and SIGKILL BOTH
    // without restarting them (2 other ExtentNodes remain running!).
    let exts = sm
        .describe_stream(sid_stuck, 1, sm.request_timeout())
        .await
        .unwrap();
    let dead_addrs: Vec<String> = exts[0]
        .replicas
        .iter()
        .map(|r| r.node_addr.clone())
        .collect();
    assert_eq!(dead_addrs.len(), 2);

    for (_, addr, en_opt) in &mut nodes {
        if dead_addrs.contains(addr)
            && let Some(en) = en_opt.take()
        {
            en.kill();
        }
    }
    wait_nodes_dead(&sm_addr, 2).await;

    // Create a healthy stream on the 2 surviving nodes so we verify `--all` skips it.
    let sid_healthy = sm
        .create_stream(
            "healthy-mem",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_healthy, _) = sm
        .wait_stream_ready(sid_healthy, sm.request_timeout())
        .await
        .unwrap();
    cluster
        .append(sid_healthy, Bytes::from("ok-0"))
        .await
        .unwrap();

    // Normal client seal on `stuck-s3` MUST fail closed (replicas are dead, not UnknownStream).
    assert!(
        sm.seal(sid_stuck, ep2).await.is_err(),
        "normal sm.seal must remain fail-closed when replicas are unreachable"
    );

    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");

    // 1) CLI without --dry-run and without --accept-data-loss must fail fast.
    let out_guard = tokio::process::Command::new(lsctl_bin)
        .args(["--sm-addr", &sm_addr, "repair", "stream", "stuck-s3"])
        .output()
        .await
        .expect("spawn lsctl");
    assert!(
        !out_guard.status.success(),
        "lsctl repair without --accept-data-loss must fail"
    );

    // 2) `lsctl -o json repair stream --all --dry-run` detects ONLY `stuck-s3` (skips `healthy-mem`).
    let out_dry = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "-o",
            "json",
            "repair",
            "stream",
            "--all",
            "--dry-run",
        ])
        .output()
        .await
        .expect("spawn lsctl dry-run");
    assert!(
        out_dry.status.success(),
        "lsctl dry-run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_dry.stdout),
        String::from_utf8_lossy(&out_dry.stderr),
    );
    let dry_json: serde_json::Value = serde_json::from_slice(&out_dry.stdout).unwrap();
    let dry_arr = dry_json.as_array().unwrap();
    assert_eq!(
        dry_arr.len(),
        1,
        "expected only stuck-s3 in dry-run: {dry_json}"
    );
    assert_eq!(dry_arr[0]["stream_name"], "stuck-s3");
    assert_eq!(dry_arr[0]["outcome"], "WouldRepairDataLoss");
    assert_eq!(dry_arr[0]["sealed_end_offset"], 8);

    // 3) `lsctl -o json repair stream --all --accept-data-loss` repairs `stuck-s3` onto surviving nodes.
    let out_rep = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "-o",
            "json",
            "repair",
            "stream",
            "--all",
            "--accept-data-loss",
        ])
        .output()
        .await
        .expect("spawn lsctl repair");
    assert!(
        out_rep.status.success(),
        "lsctl repair failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out_rep.stdout),
        String::from_utf8_lossy(&out_rep.stderr),
    );
    let rep_json: serde_json::Value = serde_json::from_slice(&out_rep.stdout).unwrap();
    let rep_arr = rep_json.as_array().unwrap();
    assert_eq!(rep_arr.len(), 1);
    assert_eq!(rep_arr[0]["stream_name"], "stuck-s3");
    assert_eq!(rep_arr[0]["outcome"], "RepairedFromMetadataFloor");
    assert_eq!(rep_arr[0]["sealed_end_offset"], 8);
    let new_primary = rep_arr[0]["new_primary_addr"].as_str().unwrap();
    assert!(!dead_addrs.contains(&new_primary.to_string()));

    // Verify healthy stream was untouched (same epoch).
    let healthy_exts = sm
        .describe_stream(sid_healthy, 1, sm.request_timeout())
        .await
        .unwrap();
    assert_eq!(healthy_exts[0].epoch, ep_healthy);

    // Verify `stuck-s3` accepts new writes at offset 8 and cold-reads [0, 8) + hot-reads [8, 9)!
    let app = cluster
        .append(sid_stuck, Bytes::from("post-repair-8"))
        .await
        .unwrap();
    assert_eq!(app.offset.0, 8);
    let pre_recs = cluster.read(sid_stuck, Offset(0), 8).await.unwrap();
    assert_eq!(pre_recs.len(), 8);
    assert_eq!(pre_recs[7].payload.as_ref(), b"s3-flushed-7");
    let post_recs = cluster.read(sid_stuck, Offset(8), 4).await.unwrap();
    assert_eq!(post_recs.len(), 1);
    assert_eq!(post_recs[0].payload.as_ref(), b"post-repair-8");

    for (_, _, en_opt) in nodes {
        if let Some(en) = en_opt {
            en.stop().await;
        }
    }
}

#[tokio::test]
async fn repair_stream_rf3_one_surviving_secondary_recovers_and_flushes_to_s3() {
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (_sm, sm_addr) = start_raft_sm(tmp.path(), 250).await;

    // 5 ExtentNodes so after killing Primary + 1 Secondary of an RF=3 stream,
    // 3 healthy nodes remain for the successor RF=3 epoch.
    let mut nodes: Vec<(String, Option<ExtentNode>)> = Vec::new();
    for i in 0..5usize {
        let port = alloc_local_port();
        let addr = format!("127.0.0.1:{port}");
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            None,
            400,
        );
        nodes.push((addr, Some(ExtentNode::start(cfg).await)));
    }
    wait_nodes_alive(&sm_addr, 5).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    let sid = sm
        .create_stream(
            "rf3-one-survivor",
            3,
            StorageClass::S3,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();

    const N: u64 = 15;
    for i in 0..N {
        let res = cluster
            .append(sid, Bytes::from(format!("rec-{i:02}")))
            .await
            .unwrap();
        assert_eq!(res.offset.0, i);
    }

    // Kill Primary + 1 Secondary, leaving exactly 1 Secondary alive (< fallback_seal_quorum(3) = 2).
    let exts = sm
        .describe_stream(sid, 1, sm.request_timeout())
        .await
        .unwrap();
    let primary_addr = exts[0]
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    let first_sec_addr = exts[0]
        .replicas
        .iter()
        .find(|r| r.role != 0)
        .unwrap()
        .node_addr
        .clone();

    for (addr, en_opt) in &mut nodes {
        if (*addr == primary_addr || *addr == first_sec_addr)
            && let Some(en) = en_opt.take()
        {
            en.kill();
        }
    }
    wait_nodes_dead(&sm_addr, 2).await;

    // Normal seal MUST fail closed (only 1 of 2 required Secondaries alive).
    assert!(
        sm.seal(sid, ep1).await.is_err(),
        "RF=3 with only 1 surviving Secondary must fail closed on normal sm.seal"
    );

    // Manual repair recovers from the 1 surviving Secondary and DR-flushes to S3!
    let res = sm
        .repair_stream(sid, None, false, false, true, sm.default_repair_timeout())
        .await
        .unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].outcome, RepairOutcome::RepairedFromSurvivor);
    assert!(res[0].data_loss);
    assert!(res[0].new_epoch > ep1.0);
    let recovered_end = res[0].sealed_end_offset;
    assert!(
        recovered_end > 0,
        "surviving secondary should recover >0 records, got {recovered_end}"
    );

    // Wait for DR S3 flush from the surviving Secondary.
    wait_extent_flushed(&sm, sid, 1, recovered_end).await;

    // Append post-repair record and verify reading both recovered S3 records and new write.
    let after = cluster
        .append(sid, Bytes::from("after-rf3-repair"))
        .await
        .unwrap();
    assert_eq!(after.offset.0, recovered_end);

    let recs = cluster
        .read(sid, Offset(0), recovered_end as u16)
        .await
        .unwrap();
    assert_eq!(recs.len() as u64, recovered_end);
    assert_eq!(recs[0].payload.as_ref(), b"rec-00");

    for (_, en_opt) in nodes {
        if let Some(en) = en_opt {
            en.stop().await;
        }
    }
}

#[tokio::test]
async fn auto_all_unknown_stream_prunes_unflushed_immutable_and_truncates_producer_state() {
    use common::producer_state::{ProducerStateTable, unix_now_ms};
    use common::types::{EntrySequence, ExtentId};

    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    let (sm_inst, sm_addr) = start_raft_sm(tmp.path(), 30_000).await;

    let mut cfgs = Vec::new();
    let mut nodes = Vec::new();
    for i in 0..2usize {
        let port = alloc_local_port();
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            None,
            2000,
        );
        nodes.push(ExtentNode::start(cfg.clone()).await);
        cfgs.push(cfg);
    }
    wait_nodes_alive(&sm_addr, 2).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    let sid = sm
        .create_stream(
            "prune-imm-ps",
            2,
            StorageClass::S3,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();

    // Append 5 records in Epoch 1, then seal so Extent 1 [0, 5) flushes to S3.
    for i in 0..5u64 {
        cluster
            .append(sid, Bytes::from(format!("e1-{i}")))
            .await
            .unwrap();
    }
    let (ep2, _) = sm.seal(sid, ep1).await.unwrap();
    wait_extent_flushed(&sm, sid, 1, 5).await;

    // Simulate an autonomous within-epoch rollover in Epoch 2 where:
    // - Extent 2 [5, 10) became Immutable (unflushed in S3) and persisted
    //   a producer_state snapshot containing batches at offsets [0, 5) AND [5, 10),
    // - Extent 3 [10, 10) became the active Mutable extent.
    let now = unix_now_ms();
    let mut ps_table = ProducerStateTable::new();
    ps_table.record_committed(
        EntrySequence {
            producer_id: 77,
            producer_epoch: 0,
            base_sequence: 0,
        },
        0,
        5,
        now,
        now,
        0,
    );
    ps_table.record_committed(
        EntrySequence {
            producer_id: 77,
            producer_epoch: 0,
            base_sequence: 5,
        },
        5,
        5,
        now,
        now,
        0,
    );
    let ps_blob = ps_table.encode_snapshot(None, now, 0).unwrap();
    let recorded = sm_inst
        .metadata_store()
        .record_extent_sealed(
            sid,
            ep2,
            ExtentId(2),
            5,
            10,
            now,
            now,
            ExtentId(3),
            Some(ps_blob.as_ref()),
        )
        .await
        .unwrap();
    assert!(recorded);

    // Kill and restart both nodes (empty RAM -> all replicas return UnknownStream).
    for en in nodes.drain(..) {
        en.kill();
    }
    sleep(Duration::from_millis(150)).await;
    for cfg in &cfgs {
        nodes.push(ExtentNode::start(cfg.clone()).await);
    }
    wait_nodes_alive(&sm_addr, 2).await;

    let (ep3, _) = sm.seal(sid, ep2).await.unwrap();
    assert!(ep3.0 > ep2.0);

    // Verify dangling unflushed Immutable Extent 2 and Mutable Extent 3 were cleanly
    // pruned/collapsed to floor offset 5 (NO Immutable extents left!), and the new
    // Mutable Extent 4 starts cleanly at offset 5.
    let exts = sm
        .describe_stream(sid, 10, sm.request_timeout())
        .await
        .unwrap();
    assert!(
        !exts.iter().any(|e| e.state == ExtentState::Immutable),
        "no dangling unflushed Immutable extents should remain after floor recovery: {exts:?}"
    );
    let active = exts
        .iter()
        .find(|e| e.state == ExtentState::Mutable)
        .expect("new Mutable extent must exist");
    assert_eq!(active.epoch, ep3);
    assert_eq!(active.start_offset, 5);

    // Verify stream.producer_state was truncated at offset 5 (batch [5, 10) removed,
    // batch [0, 5) preserved so producer 77's next expected sequence is 5!).
    let post_ps_opt = sm_inst
        .metadata_store()
        .get_stream_epoch_bootstrap(sid)
        .await
        .unwrap()
        .producer_state;
    let post_ps_blob = post_ps_opt.expect("producer_state for [0, 5) must be preserved");
    let decoded = ProducerStateTable::decode_snapshot(&post_ps_blob).unwrap();
    // Sequence 5 (next after [0, 5)) must be accepted as next, NOT duplicate or out-of-order!
    assert_eq!(
        decoded.check_entry(
            EntrySequence {
                producer_id: 77,
                producer_epoch: 0,
                base_sequence: 5,
            },
            1,
            now,
            0,
        ),
        common::producer_state::SequenceCheck::AcceptNext
    );

    for en in nodes {
        en.stop().await;
    }
}

/// Regression (#3): `execute_stream_repair` returns `HealthySkipped` without
/// bumping epoch when a stream's Primary is live and serving the active epoch,
/// yet STILL force-repairs immediately if the replicas just died *before*
/// heartbeat expiry (when metadata still reports `is_alive = true`).
#[tokio::test]
async fn repair_stream_skips_healthy_stream_without_bumping_epoch_and_repairs_pre_heartbeat_outage()
{
    let tmp = TempDir::new().unwrap();
    let s3_dir = tmp.path().join("s3");
    std::fs::create_dir_all(&s3_dir).unwrap();
    // Long heartbeat and controller intervals so killed nodes stay `Alive` in metadata!
    let (sm_inst, sm_addr) = start_raft_sm(tmp.path(), 30_000).await;

    let mut nodes: Vec<(String, Option<ExtentNode>)> = Vec::new();
    for i in 0..4usize {
        let port = alloc_local_port();
        let addr = format!("127.0.0.1:{port}");
        let cfg = make_en_config(
            &format!("en-{i}"),
            port,
            &format!("az-{i}"),
            &sm_addr,
            &s3_dir,
            None,
            30_000,
        );
        nodes.push((addr, Some(ExtentNode::start(cfg).await)));
    }
    wait_nodes_alive(&sm_addr, 4).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    let sid = sm
        .create_stream(
            "healthy-then-pre-hb-crash",
            2,
            StorageClass::Memory,
            TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = sm
        .wait_stream_ready(sid, sm.request_timeout())
        .await
        .unwrap();
    for i in 0..4u64 {
        cluster
            .append(sid, Bytes::from(format!("live-{i}")))
            .await
            .unwrap();
    }

    // 1) Running non-dry-run repair on a genuinely healthy stream MUST return
    //    HealthySkipped without bumping epoch or incrementing manual data-loss metrics!
    let skipped = sm
        .repair_stream(sid, None, false, false, true, sm.default_repair_timeout())
        .await
        .unwrap();
    assert_eq!(skipped.len(), 1);
    assert_eq!(skipped[0].outcome, RepairOutcome::HealthySkipped);
    assert_eq!(skipped[0].old_epoch, ep1.0);
    assert_eq!(skipped[0].new_epoch, ep1.0);
    assert!(!skipped[0].data_loss);
    assert_eq!(skipped[0].sealed_end_offset, 4);
    assert_eq!(
        sm_inst
            .metrics()
            .data_loss_seals_manual_total
            .load(Ordering::Relaxed),
        0
    );

    // 2) SIGKILL BOTH replicas WITHOUT waiting for heartbeat expiry (DB still
    //    shows all 4 nodes `Alive`!). The non-fencing QueryOffset probe must
    //    detect the dead Primary and proceed with ForceRepair onto the 2 live nodes.
    let exts = sm
        .describe_stream(sid, 1, sm.request_timeout())
        .await
        .unwrap();
    let dead_addrs: Vec<String> = exts[0]
        .replicas
        .iter()
        .map(|r| r.node_addr.clone())
        .collect();
    for (addr, en_opt) in &mut nodes {
        if dead_addrs.contains(addr)
            && let Some(en) = en_opt.take()
        {
            en.kill();
        }
    }
    sleep(Duration::from_millis(100)).await;

    // Confirm metadata still thinks all 4 nodes are Alive (pre-heartbeat-expiry!).
    let node_rows = sm.describe_node(None).await.unwrap();
    assert_eq!(
        node_rows
            .iter()
            .filter(|n| n.state == common::types::NodeState::Alive)
            .count(),
        4,
        "expected all 4 nodes to still appear Alive before heartbeat expiry"
    );

    let repaired = sm
        .repair_stream(sid, None, false, false, true, sm.default_repair_timeout())
        .await
        .unwrap();
    assert_eq!(repaired.len(), 1);
    assert_eq!(
        repaired[0].outcome,
        RepairOutcome::RepairedFromMetadataFloor
    );
    assert!(repaired[0].data_loss);
    assert!(repaired[0].new_epoch > ep1.0);
    assert!(!dead_addrs.contains(&repaired[0].new_primary_addr));
    assert_eq!(
        sm_inst
            .metrics()
            .data_loss_seals_manual_total
            .load(Ordering::Relaxed),
        1
    );

    // New writes succeed on the surviving nodes!
    let post = cluster
        .append(sid, Bytes::from("after-pre-hb-repair"))
        .await
        .unwrap();
    assert_eq!(post.offset.0, 0);

    for (_, en_opt) in nodes {
        if let Some(en) = en_opt {
            en.stop().await;
        }
    }
}
