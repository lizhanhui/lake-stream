//! Integration tests for quorum guards and degraded stream re-expansion
//! (C2, SLA A2/B2/A6, ISO-2, and ISO-6).

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::{make_en_cfg, wait_nodes_registered};
use crate::support;

/// C2 regression: degraded RF=5 stream is never fenced by `isolate_node` or heartbeat drain sweeps when Alive peers fall below RF quorum.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn degraded_rf5_stream_never_fenced_by_drain_sweep_or_isolate() {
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

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-1", 1000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-2", 1000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-3", 1000, None)).await;
    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-4", 1000, None)).await;
    let en5 = ExtentNode::start(make_en_cfg(&sm_addr, "c2-en-5", 1000, None)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    // Create an RF=5 stream across all 5 nodes, then decommission 2 nodes so the
    // stream degrades to 3 replicas (`replicas.len() = 3`, `configured_rf = 5`,
    // `epoch_quorum = 2`, `rf_quorum = 3`).
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "c2-rf5",
            5,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep, _) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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
    let cur = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
    if cur[0].replicas.len() > 3 {
        sm_client.seal(sid, cur[0].epoch).await.unwrap();
    }

    // Wait until the stream is active on a degraded 3-replica epoch across en1..en3.
    let degraded_epoch;
    let degraded_primary_addr;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.state == ExtentState::Mutable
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
    // `NodeController` MUST skip before Phase 1 so the
    // degraded RF=5 stream is NEVER fenced!
    let iso = sm_client
        .isolate_node(&degraded_primary_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(iso.state, NodeState::Draining);
    assert_eq!(iso.drain_mode, Some(common::types::IsolateMode::Planned));

    // Wait across multiple controller ticks (200ms interval -> ~4 ticks).
    sleep(Duration::from_millis(900)).await;

    let exts = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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

/// Regression test for two live 3-node SLA findings (`A2`/`B2` and `A6`):
/// 1. When an `RF=3` Secondary stops gracefully (`ExtentNode::stop()`, `Panic`
///    self-isolation) on an `N=3` cluster with no spare node, SM MUST leave the
///    epoch intact (zero epoch bumps, 0 ms write failover pause).
/// 2. When an `RF=3` Primary crashes abruptly while still `Alive` in MySQL
///    (before heartbeat expiry) and failover moves the stream to a degraded
///    2-replica epoch, `StreamController`'s `ReexpandDegraded` sweep MUST NOT
///    seal the healthy degraded epoch back onto the dead node — and MUST
///    re-expand back to full `RF=3` once that node genuinely restarts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn sla_rf3_reexpand_skips_dead_unexpired_node_and_secondary_stop_zero_bumps() {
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid_sec_test = cluster
        .create_stream(
            "sla-rf3-sec-stop",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_sec_addr) = cluster
        .wait_stream_ready(sid_sec_test, cluster.request_timeout())
        .await
        .unwrap();
    let sid_pri_test = cluster
        .create_stream(
            "sla-rf3-pri-reexpand",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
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
    // incarnation, `StreamController` MUST re-expand `sid_sec_test` back to
    // 3/3 live replicas (`alive_count == 3`).
    let sec_idx = nodes
        .iter()
        .position(|(_, a, _)| a != &pri_sec_addr)
        .expect("secondary node for sid_sec_test");
    let (stopped_id, stopped_addr, stopped_en) = nodes.remove(sec_idx);
    let stopped_port: u16 = stopped_addr.rsplit_once(':').unwrap().1.parse().unwrap();
    stopped_en.stop().await;

    let exts_sec = sm_client
        .describe_stream(sid_sec_test, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
        let cur = sm_client
            .describe_stream(sid_sec_test, 1, sm_client.request_timeout())
            .await
            .unwrap();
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
        let cur = sm_client
            .describe_stream(sid_pri_test, 1, sm_client.request_timeout())
            .await
            .unwrap();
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

    let before = sm_client
        .describe_stream(sid_pri_test, 1, sm_client.request_timeout())
        .await
        .unwrap();
    let degraded_ep = before[0].epoch;
    assert_eq!(before[0].replicas.len(), 2);
    assert!(
        !before[0]
            .replicas
            .iter()
            .any(|r| r.node_addr == crashed_addr),
        "degraded epoch must not include crashed node: {before:?}"
    );

    // Wait across ~6 controller ticks (150ms each). `ReexpandDegraded`
    // MUST filter/probe out `crashed_addr` and leave `degraded_ep` untouched!
    sleep(Duration::from_millis(950)).await;
    let after_ticks = sm_client
        .describe_stream(sid_pri_test, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
        let cur = sm_client
            .describe_stream(sid_pri_test, 1, sm_client.request_timeout())
            .await
            .unwrap();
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

/// ISO-2 & ISO-6 regression test:
/// - ISO-2: On an `N = 3, RF = 3` cluster, two concurrently `Panic`-isolated
///   Secondaries MUST NOT count each other (`Draining`) as surviving quorum peers;
///   the second `Panic` isolation MUST seal the stream `SealedOnly` instead of skipping.
/// - ISO-6: When an unrelated 4th node stays `Draining` while 3 strictly-`Alive`
///   nodes are available, `StreamController`'s `ReexpandDegraded` sweep MUST still
///   re-expand a degraded 2-replica `RF = 3` epoch back to full 3/3 strictly-`Alive`
///   replicas without placing any replica on the `Draining` node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn concurrent_rf3_panic_secondary_and_reexpand_while_draining() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        // Periodic controller interval (500ms); IsolateNode wakes NodeController immediately.
        // not race our explicit `isolate_node` assertions; Part B drives
        // `check_expired_and_recover` or waits on a short-interval SM? Use 150ms
        // after Part A by testing ISO-2 first with a short-interval SM? No — we
        // can run Part A and Part B cleanly on a single 250ms SM (Part A takes
        // <30ms, or better: stop Part A's SM? No, 5000ms interval + explicit
        // `sm` check — let's use 500ms and run Part A immediately!).
        controller_interval_ms: 500,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "iso2-rf3-stream",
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
        .isolate_node(secondaries[0].0, common::types::IsolateMode::Panic)
        .await
        .unwrap();
    assert_eq!(iso1.state, NodeState::Draining);
    assert_eq!(iso1.drain_mode, Some(common::types::IsolateMode::Panic));
    tokio::time::sleep(Duration::from_millis(350)).await;
    let exts_after_iso1 = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(
        exts_after_iso1[0].state,
        ExtentState::Mutable,
        "first Secondary should skip without fencing: {exts_after_iso1:?}"
    );
    assert_eq!(exts_after_iso1[0].epoch, Epoch(1));

    // 2. Immediately Panic-isolate Secondary #2 while Secondary #1 is STILL Draining:
    //    Only Primary is strictly Alive (1 < quorum 2). NodeController MUST NOT count
    //    Draining Secondary #1 as a surviving peer -> MUST seal SealedOnly!
    let iso2 = sm_client
        .isolate_node(secondaries[1].0, common::types::IsolateMode::Panic)
        .await
        .unwrap();
    assert_eq!(iso2.state, NodeState::Draining);
    assert_eq!(iso2.drain_mode, Some(common::types::IsolateMode::Panic));
    let seal_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if exts
            .first()
            .is_some_and(|e| e.state != ExtentState::Mutable)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < seal_deadline,
            "second concurrently Draining Secondary must seal SealedOnly: {exts:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Part B (ISO-6):
    // Unisolate both secondaries so stream reopens at RF=3, then start a 4th node,
    // keep Secondary #1 Draining while degrading an RF=3 stream onto 2 Alive nodes,
    // then unisolate Secondary #2 so 3 strictly-Alive nodes exist while Secondary #1
    // REMAINS Draining. Verify `StreamController` re-expands back to 3/3 strictly-Alive
    // replicas despite Secondary #1 staying Draining!
    sm_client.unisolate_node(secondaries[0].0).await.unwrap();
    sm_client.unisolate_node(secondaries[1].0).await.unwrap();

    // Wait for `sid` to reopen as Active on 3 Alive nodes.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if exts.first().is_some_and(|e| {
            e.state == ExtentState::Mutable
                && e.replicas.len() == 3
                && e.replicas.iter().all(|r| r.is_alive)
        }) {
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
    sm_client
        .isolate_node("iso26-en-4", common::types::IsolateMode::Planned)
        .await
        .unwrap();
    let active_before = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
    let victim_addr = active_before[0].replicas[0].node_addr.clone();
    let victim_iso = sm_client
        .isolate_node(&victim_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(victim_iso.state, NodeState::Draining);

    let degrade_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let degraded = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if degraded[0].replicas.len() == 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < degrade_deadline,
            "sid did not degrade to 2 replicas after isolating victim: {degraded:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Unisolate `victim` while `iso26-en-4` REMAINS `Draining`!
    // Now 3 strictly-`Alive` nodes exist + 1 unrelated `Draining` node (`iso26-en-4`).
    sm_client.unisolate_node(&victim_iso.node_id).await.unwrap();

    let reexpand_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.state == ExtentState::Mutable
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
