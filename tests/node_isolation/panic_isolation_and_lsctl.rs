//! Integration tests for the `lsctl` admin CLI and `IsolateMode::Panic` / `SealedOnly`
//! lifecycle across `N=2/RF=2` and `N=3/RF=3` clusters.

use std::process::Command;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::{ensure_s3_bucket, make_en_cfg, s3_test_config, wait_nodes_registered};
use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn lsctl_cli_end_to_end_describe_isolate_unisolate_and_dead_node_wait_failure() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let stream_id = cluster
        .create_stream(
            "lsctl-test-stream",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (extent_id, _, primary_addr) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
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
    assert_eq!(ext_val["state"].as_str(), Some("Mutable"));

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
    assert_eq!(iso_val["isolate"]["state"].as_str(), Some("Draining"));
    assert_eq!(iso_val["isolate"]["drain_mode"].as_str(), Some("Planned"));
    assert_eq!(iso_val["final_node"]["state"].as_str(), Some("Draining"));
    assert_eq!(
        iso_val["final_node"]["active_primary_count"].as_u64(),
        Some(0)
    );
    assert_eq!(
        iso_val["final_node"]["unflushed_immutable_s3_count"].as_u64(),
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn isolate_mode_panic_seals_secondary_on_n2_rf2_and_lsctl_panic_flag() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "panic-n2-rf2",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (eid, _, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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
        .isolate_node(&secondary_id, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(planned.state, NodeState::Draining);
    assert_eq!(
        planned.drain_mode,
        Some(common::types::IsolateMode::Planned)
    );
    sleep(Duration::from_millis(300)).await;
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
    assert_eq!(val["isolate"]["state"].as_str(), Some("Draining"));
    assert_eq!(val["isolate"]["drain_mode"].as_str(), Some("Panic"));
    assert_eq!(val["final_node"]["drain_safe"].as_bool(), Some(true));

    // Extent 1 MUST already be Flushed in S3 at exact [0, 11)!
    let exts = sm_client
        .describe_stream(sid, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(exts.len(), 1);
    assert_eq!(exts[0].extent_id, eid.0);
    assert_eq!(exts[0].state, ExtentState::Flushed);
    assert_eq!(exts[0].end_offset, 11);

    // 3. Unisolate Secondary -> 2 Alive nodes return -> StreamController proactively
    //    reopens Epoch(2) directly from Flushed metadata and writes resume at Offset(11)!
    sm_client.unisolate_node(&secondary_id).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(top) = cur.first()
            && top.state == ExtentState::Mutable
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

/// Panic isolation on `N = 2, RF = 2` with empty S3, non-empty S3, and `Memory` streams:
/// - `lsctl isolate --mode panic --wait` exits `0` with `active == 0` and `drain_safe == true`.
/// - While `SealedOnly`, `ClusterClient::read(sid, Offset(0), 100)` returns all 10 records
///   (not `InvalidOffset`), and tail EOF reads return `Ok(vec![])`.
/// - Stopping both ENs and starting two fresh ENs proactively reopens all 3 streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn panic_isolate_seals_empty_and_memory_streams_with_sealed_only_reads() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid_empty = cluster
        .create_stream(
            "panic-so-empty",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let _ = cluster
        .wait_stream_ready(sid_empty, cluster.request_timeout())
        .await
        .unwrap();
    let sid_data = cluster
        .create_stream(
            "panic-so-data",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let sid_mem = cluster
        .create_stream(
            "panic-so-mem",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let _ = cluster
        .wait_stream_ready(sid_mem, cluster.request_timeout())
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
        let e_empty = sm_client
            .describe_stream(sid_empty, 1, sm_client.request_timeout())
            .await
            .unwrap();
        let e_data = sm_client
            .describe_stream(sid_data, 1, sm_client.request_timeout())
            .await
            .unwrap();
        let e_mem = sm_client
            .describe_stream(sid_mem, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if e_empty[0].state == ExtentState::Mutable
            && e_data[0].state == ExtentState::Mutable
            && e_mem[0].state == ExtentState::Mutable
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

/// ISO-5 regression test:
/// On an `N = 3, RF = 3` cluster with fast controller ticks (150ms):
/// 1. `lsctl isolate <secondary> --mode panic --wait` skips the quorum-safe
///    `RF = 3` Secondary stream (0 epoch bumps) AND exits `0` cleanly without
///    hanging for `active_secondary_count == 0`.
/// 2. Multiple `NodeController` ticks while that Secondary remains `Draining`
///    MUST NOT undo the skip (`DrainEvacuation` leaves `Epoch(1)` intact).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn heartbeat_drain_sweep_preserves_rf3_secondary_skip_and_lsctl_panic_wait_succeeds() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 150,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "iso5-rf3-stream",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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

    // Let several 150ms `NodeController` ticks run while `secondary_id` stays Draining.
    tokio::time::sleep(Duration::from_millis(600)).await;

    let exts = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
