//! Integration tests for `HealReplica` concurrency/edge cases across RF=2/RF=3/RF=5
//! and immediate controller wake-up on `Connect` incarnation changes.

use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

use crate::helpers::{
    ensure_s3_bucket, make_en_cfg, quarantine_secondary_via_gap, s3_test_config,
    wait_nodes_registered,
};
use crate::support;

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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn heal_replica_preserves_primary_when_other_secondary_down_and_concurrent_heal_counts_once()
{
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let sm_client2 =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // ── Part 1: Concurrent HealReplica on the same (stream, epoch) ──
    let sid_conc = cluster
        .create_stream(
            "heal-concurrent",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_conc, _) = cluster
        .wait_stream_ready(sid_conc, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(sid_conc, Bytes::from("conc-0"))
        .await
        .unwrap();
    let conc_exts = sm_client
        .describe_stream(sid_conc, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
    let sid_keep_pri = cluster
        .create_stream(
            "heal-keep-primary",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, primary_addr) = cluster
        .wait_stream_ready(sid_keep_pri, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(sid_keep_pri, Bytes::from("keep-0"))
        .await
        .unwrap();

    // Create extra streams to give `primary_addr` higher active-primary count so
    // an unconstrained Allocator would otherwise promote `stalled_sec` to role 0.
    let exts = sm_client
        .describe_stream(sid_keep_pri, 1, sm_client.request_timeout())
        .await
        .unwrap();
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

    let after = sm_client
        .describe_stream(sid_keep_pri, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn proactive_heal_rf5_heals_two_stalled_secondaries_in_one_round() {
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
    for i in 1..=5 {
        let mut cfg = make_en_cfg(&sm_addr, &format!("heal5-en-{i}"), 30_000, None);
        cfg.secondary_heal_grace_secs = 1;
        let en = ExtentNode::start(cfg).await;
        ens.push((format!("heal5-en-{i}"), en.addr().to_string(), en));
    }

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "heal-rf5-two-stalled",
            5,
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
    cluster.append(sid, Bytes::from("rf5-0")).await.unwrap();

    let exts_before = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Mutable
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
        let sec_client =
            StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                .await
                .unwrap();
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
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn rf2_secondary_crash_heals_fast_via_primary_and_n2_skips_no_spare() {
    let _ = env_logger::try_init();
    let s3 = s3_test_config();

    // Deliberately long controller interval (30s) so periodic ticks CANNOT mask
    // Primary-driven RF=2 HealReplica.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 30_000,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let sid = cluster
        .create_stream(
            "rf2-fast-heal",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_eid1, ep1, _primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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

    let exts_before = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Mutable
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
    let exts_after = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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

/// Waking `ControllerManager` immediately when `handle_connect` observes a new
/// `incarnation_id` recovers fast in-place Secondary restarts (`A3`) without
/// waiting for `controller_interval_ms`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn connect_incarnation_change_wakes_controller_immediately() {
    let _ = env_logger::try_init();
    let s3 = s3_test_config();

    // 30s heartbeat check interval: without the Connect wake-up, failover would
    // take up to 30s.
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 30_000,
        ..Default::default()
    };
    let _meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Disable Primary-driven HealReplica (`secondary_heal_grace_secs = 0`) so
    // this test strictly verifies the `handle_connect` -> `controller_wake` wake-up.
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let sid = cluster
        .create_stream(
            "wake-incarnation-rf2",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_eid1, ep1, _primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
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

    let exts_before = sm_client
        .describe_stream(sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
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

    // Must fail over within 2s (vs 30s controller_interval_ms).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let new_epoch = loop {
        let exts = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 >= 2
            && ext.state == ExtentState::Mutable
        {
            break ext.epoch;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Connect incarnation change did not wake controller promptly: {exts:?}"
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
