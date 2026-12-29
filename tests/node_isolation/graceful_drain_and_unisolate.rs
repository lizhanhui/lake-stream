//! Integration tests for graceful node isolation, `Draining` state durability,
//! unisolation/auto-rejoin, heartbeat evacuation sweeps, cold-read steering, and
//! client re-seek behavior.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::producer_state::ProducerStateUpdate;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass};
use extent_node::ExtentNode;
use rpc::frame::{Frame, VariableHeader};
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{InitialActivation, SealedEpochData};
use tokio::time::sleep;

use crate::helpers::{
    ensure_s3_bucket, make_en_cfg, s3_test_config, send_raw_frame, wait_counter_at_least,
    wait_extent_flushed, wait_node_drained, wait_nodes_registered,
};
use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn isolate_primary_and_secondary_under_live_writes_with_s3_flush_and_reexpand() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 250,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 4, Duration::from_secs(5)).await;

    let cluster = Arc::new(ClusterClient::connect(&sm_addr).await.unwrap());
    let s_rf3 = cluster
        .create_stream(
            "iso-rf3",
            3,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_rf3, primary_rf3_addr) = cluster
        .wait_stream_ready(s_rf3, cluster.request_timeout())
        .await
        .unwrap();
    let s_rf1 = cluster
        .create_stream(
            "iso-rf1",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_rf1, _) = cluster
        .wait_stream_ready(s_rf1, cluster.request_timeout())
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
    let iso_res = sm_client
        .isolate_node(&primary_rf3_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(iso_res.state, NodeState::Draining);
    assert_eq!(
        iso_res.drain_mode,
        Some(common::types::IsolateMode::Planned)
    );
    wait_node_drained(&sm_client, &iso_res.node_id, Duration::from_secs(15)).await;

    let rf3_extents = sm_client
        .describe_stream(s_rf3, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let active_rf3 = rf3_extents
        .iter()
        .find(|e| e.state == ExtentState::Mutable)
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
    let iso_sec = sm_client
        .isolate_node(&secondary_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(iso_sec.state, NodeState::Draining);
    assert_eq!(
        iso_sec.drain_mode,
        Some(common::types::IsolateMode::Planned)
    );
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
    let rf3_after_sec = sm_client
        .describe_stream(s_rf3, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
    let iso_pri2 = sm_client
        .isolate_node(&current_primary_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(iso_pri2.state, NodeState::Draining);
    assert_eq!(
        iso_pri2.drain_mode,
        Some(common::types::IsolateMode::Planned)
    );
    wait_node_drained(&sm_client, &iso_pri2.node_id, Duration::from_secs(15)).await;
    let degraded_rf3 = sm_client
        .describe_stream(s_rf3, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(
        degraded_rf3[0].replicas.len(),
        2,
        "expected RF=3 stream to degrade to 2 replicas when evacuating Primary with 2 Alive nodes: {degraded_rf3:?}"
    );

    let before_reexpand = rf3_written.load(Ordering::Acquire);
    wait_counter_at_least(&rf3_written, before_reexpand + 5, Duration::from_secs(5)).await;

    // 3. Unisolate `iso_pri2` so 3 Alive nodes are available again (even while the
    //    first isolated node stays Draining — ISO-6), and verify `StreamController`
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
        let exts = sm_client
            .describe_stream(s_rf3, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(active) = exts.first()
            && active.state == ExtentState::Mutable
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn draining_state_durability_unisolate_auto_rejoin_and_crash_mid_drain_s3_dr_flush() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    // 1. Isolate node-alpha -> Draining.
    let iso = sm_client
        .isolate_node("node-alpha", common::types::IsolateMode::Planned)
        .await
        .unwrap();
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
    let iso2 = sm_client
        .isolate_node("node-alpha", common::types::IsolateMode::Planned)
        .await
        .unwrap();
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
    let sid = cluster
        .create_stream(
            "crash-mid-drain",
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

    meta.mark_node_draining(&victim_id, common::types::IsolateMode::Planned)
        .await
        .unwrap();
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
    assert!(
        sm_client
            .isolate_node(&victim_id, common::types::IsolateMode::Planned)
            .await
            .is_err()
    );
    assert!(sm_client.unisolate_node(&victim_id).await.is_err());

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn heartbeat_sweep_and_repair_unready_extents_evacuate_draining_node() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "sweep-test",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_eid, _, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
        .await
        .unwrap();
    cluster.append(sid, Bytes::from("rec-0")).await.unwrap();

    // 1. Mark primary Draining directly in MySQL (simulating SM crash before controller
    //    could run batches) and verify `NodeController` evacuates it automatically.
    let primary_id = sm_client.describe_node(Some(&primary_addr)).await.unwrap()[0]
        .node_id
        .clone();
    meta.mark_node_draining(&primary_id, common::types::IsolateMode::Planned)
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if exts[0].epoch.0 >= 2 && exts[0].replicas.iter().all(|r| r.node_addr != primary_addr) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "NodeController did not evacuate draining node {primary_id}: {exts:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // 2. Inject an unready (`primary_ready = 0`) successor extent targeting the Draining node
    //    and verify `repair_unready_extents` reallocates it onto Alive peers automatically.
    let cur_ext = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap()[0]
        .clone();
    let alive_peer_addr = cur_ext.replicas[0].node_addr.clone();
    let _ = meta
        .bump_epoch_and_seal_allocate(
            sid,
            cur_ext.epoch,
            &SealedEpochData {
                extent_id: ExtentId(cur_ext.extent_id),
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Preserve,
            },
            &[(primary_addr.clone(), 0), (alive_peer_addr, 1)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if exts[0].epoch.0 > cur_ext.epoch.0
            && exts[0].state == ExtentState::Mutable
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cluster_client_same_route_sm_seal_and_read_reseek() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "cc-en-1", 5000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "cc-en-2", 5000, None)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "cc-retry",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (eid, ep1, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("m0")).await.unwrap();

    // Commit an unready (`primary_ready = 0`) epoch 2 in MySQL while fencing epoch 1 on
    // the old Primary (so old Primary rejects appends while `DescribeStream` still returns
    // epoch 1). `ClusterClient::append` MUST drive `sm.seal` -> `ensure_epoch_ready`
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
        &SealedEpochData {
            extent_id: eid,
            end_offset: 1,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            reconciled_extents: &[],
            producer_state: &ProducerStateUpdate::Preserve,
        },
        &[(new_primary_addr.clone(), 0)],
        InitialActivation::Pending,
    )
    .await
    .unwrap();

    let r = cluster.append(sid, Bytes::from("m1")).await.unwrap();
    assert_eq!(r.offset, Offset(1));

    let exts = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(exts[0].epoch, Epoch(2));
    assert_eq!(exts[0].replicas[0].node_addr, new_primary_addr);

    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

/// G1 & G2 regression: cold reads steer away from Draining nodes, Dead nodes report zero active/unflushed counts, and unisolate rejects addr conflicts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cold_read_steers_away_from_draining_dead_node_counts_and_unisolate_conflict() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    // 1. G1: Create an RF=1 S3 stream, write records, isolate its Primary (so it stays
    //    running in `Draining` state while extent 1 flushes to S3). Verify `Seek` and
    //    `SeekTimestamp` steer cold reads exclusively to the strictly-`Alive` peer
    //    (demoting the `Draining` historical Primary to `is_alive = false`).
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "g1-cold",
            1,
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
    for i in 0..5u64 {
        cluster
            .append(sid, Bytes::from(format!("cold-{i}")))
            .await
            .unwrap();
    }

    let iso = sm_client
        .isolate_node(&primary_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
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
    meta.mark_node_draining("conflict-old", common::types::IsolateMode::Planned)
        .await
        .unwrap();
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
