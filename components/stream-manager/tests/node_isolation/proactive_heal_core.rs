//! Integration tests for core proactive Primary self-healing (`HealReplica`, `0x1D`):
//! - Quarantine clearing on `N=3/RF=3` and spare promotion on `N=4/RF=3`
//! - Model 1 zero-bump preservation (`SkippedNoSpare`) when a Secondary stops cleanly
//! - H2 heal sweeper stale-epoch fencing and exponential backoff

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId};
use extent_node::ExtentNode;
use futures_util::{SinkExt, StreamExt};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::net::TcpListener;
use tokio::time::sleep;
use tokio_util::codec::Framed;

use crate::helpers::{
    make_en_cfg, quarantine_secondary_via_gap, send_raw_frame, wait_nodes_registered,
};
use crate::support;

/// Proactive Primary self-healing (`HealReplica`, `0x1D`) on `N = 3, RF = 3`:
/// 1. Quarantining Secondary `s2` on `Epoch(1)` leaves `s2` frozen behind write
///    quorum while `Primary + s1` continue ACKing writes.
/// 2. Primary's off-hot-path heal sweeper detects the frozen watermark after
///    `secondary_heal_grace_secs`, calls `HealReplica`, and SM bumps
///    `Epoch(1) -> Epoch(2)` in 1 RTT — clearing `s2`'s quarantine via `RegisterExtent`.
/// 3. New writes replicate cleanly to `s2`, and stopping `s1` afterward incurs
///    zero `500ms` replication-timeout stalls.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn proactive_heal_clears_quarantined_secondary_on_n3_rf3_and_prevents_drain_stall() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "heal-rf3-n3",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (eid1, ep1, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Mutable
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
    let s2_client =
        StreamClient::connect(&s2_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn proactive_heal_preserves_model1_zero_bump_when_secondary_stopped_on_n3_rf3() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 300,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "heal-rf3-zero-bump",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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

    let exts = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn proactive_heal_replaces_stalled_secondary_on_n4_rf3() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 4, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "heal-rf3-n4",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (eid1, ep1, _) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(1));
    cluster.append(sid, Bytes::from("n4-0")).await.unwrap();

    let exts_before = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Mutable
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn heal_sweeper_fences_stale_epoch_and_backs_off_on_skipped_no_spare() {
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
                        VariableHeader::Heartbeat { request_id, .. } => Frame::new(
                            VariableHeader::HeartbeatAck {
                                request_id,
                                arena_hints: Vec::new(),
                            },
                            None,
                        ),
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

    let pri_client =
        StreamClient::connect(&pri_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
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
        matches!(zombie_err, common::errors::StorageError::EpochSealed { .. }),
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
