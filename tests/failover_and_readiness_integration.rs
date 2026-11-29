//! Regression integration tests for ISSUE-003 and ISSUE-007:
//! - ISSUE-003: Unready successor extents (`primary_ready = 0`) are hidden from
//!   `DescribeStream` / `DescribeExtent` / `Seek`, stale-seal retries refuse to
//!   publish unregistered routes and idempotently drive registration when the
//!   Primary is reachable, and restarting SM repairs unready successors on boot.
//! - ISSUE-007: Proactive failover retries on subsequent heartbeat-checker ticks
//!   after a transient failure without requiring another node-state transition,
//!   and explicit `Disconnect` triggers proactive failover automatically.

mod support;

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn unready_successor_hidden_until_registered_and_recovered() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000, // disable background ticks during deterministic checks
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg.clone()).await;
    let sm_addr = sm.addr().to_string();

    let en_cfg = || ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 5000,
        ..Default::default()
    };
    let en1 = ExtentNode::start(en_cfg()).await;
    let en2 = ExtentNode::start(en_cfg()).await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // ── Case 1: Unreachable Primary leaves successor unready & hidden ──
    let (s1, e1, ep1, _) = cluster
        .create_stream(
            "issue003-unreachable",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep1, Epoch(0));
    for i in 0..3u64 {
        let r = cluster
            .append(s1, Bytes::from(format!("s1-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Simulate a manager committing bump_epoch_and_seal_allocate targeting an
    // unreachable Primary (127.0.0.1:1), leaving extent 2 with primary_ready=0.
    let res1 = meta
        .bump_epoch_and_seal_allocate(s1, Epoch(0), e1, 3, &[("127.0.0.1:1".to_string(), 0)])
        .await
        .unwrap();
    let new_e1 = match res1 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
        } => {
            assert_eq!(new_epoch, Epoch(1));
            new_extent_id
        }
        other => panic!("expected Sealed, got {other:?}"),
    };

    // Client discovery MUST NOT expose the unready successor extent.
    let visible = sm_client.describe_stream(s1, 0).await.unwrap();
    assert!(
        visible.iter().all(|e| e.extent_id != new_e1.0),
        "DescribeStream must hide unready successor extent {}: {visible:?}",
        new_e1
    );
    assert!(
        sm_client.describe_extent(s1, new_e1).await.is_err(),
        "DescribeExtent must hide unready successor extent"
    );
    assert!(
        sm_client.seek(s1, Offset(3)).await.is_err(),
        "Seek must not expose unready successor extent"
    );
    // Stale-seal retry MUST fail rather than returning the unregistered Primary.
    assert!(
        sm_client.seal(s1, Epoch(0)).await.is_err(),
        "stale-seal retry must not return an unregistered Primary"
    );

    // ── Case 2: Stale-seal retry repairs unready successor on reachable Primary ──
    let (s2, e2, _, _) = cluster
        .create_stream(
            "issue003-retry-repair",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    for i in 0..2u64 {
        cluster
            .append(s2, Bytes::from(format!("s2-rec-{i}")))
            .await
            .unwrap();
    }

    let en2_addr = en2.addr().to_string();
    let res2 = meta
        .bump_epoch_and_seal_allocate(s2, Epoch(0), e2, 2, &[(en2_addr.clone(), 0)])
        .await
        .unwrap();
    let new_e2 = match res2 {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };

    // Hidden before repair.
    let before = sm_client.describe_stream(s2, 0).await.unwrap();
    assert!(before.iter().all(|e| e.extent_id != new_e2.0));

    // Stale-seal retry drives idempotent RegisterExtent and flips primary_ready=1.
    let (repaired_ep, repaired_primary) = sm_client
        .seal(s2, Epoch(0))
        .await
        .expect("stale-seal retry must repair reachable Primary");
    assert_eq!(repaired_ep, Epoch(1));
    assert_eq!(repaired_primary, en2_addr);

    // Now visible and writable.
    let after = sm_client.describe_stream(s2, 0).await.unwrap();
    assert!(
        after
            .iter()
            .any(|e| e.extent_id == new_e2.0 && e.state == ExtentState::Active),
        "DescribeStream must expose successor after readiness confirmation: {after:?}"
    );
    let append_res = cluster
        .append(s2, Bytes::from_static(b"after-retry-repair"))
        .await
        .expect("append to repaired epoch must succeed");
    assert_eq!(append_res.epoch, Epoch(1));
    assert_eq!(append_res.offset, Offset(2));

    // ── Case 3: Restarted SM repairs unready successor during reconcile_on_startup ──
    let (s3, e3, _, _) = cluster
        .create_stream(
            "issue003-restart-repair",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster
        .append(s3, Bytes::from_static(b"s3-rec-0"))
        .await
        .unwrap();

    let res3 = meta
        .bump_epoch_and_seal_allocate(s3, Epoch(0), e3, 1, &[(en2_addr.clone(), 0)])
        .await
        .unwrap();
    let new_e3 = match res3 {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert!(
        sm_client
            .describe_stream(s3, 0)
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != new_e3.0)
    );

    // Start a restarted SM instance — its reconcile_on_startup repairs s3!
    let sm2 = StreamManager::start(sm_cfg).await;
    let sm2_client = StreamClient::connect(&sm2.addr().to_string())
        .await
        .unwrap();
    let after_restart = sm2_client.describe_stream(s3, 0).await.unwrap();
    assert!(
        after_restart
            .iter()
            .any(|e| e.extent_id == new_e3.0 && e.state == ExtentState::Active),
        "restarted SM must repair unready active extent on startup: {after_restart:?}"
    );

    let cluster2 = ClusterClient::connect(&sm2.addr().to_string())
        .await
        .unwrap();
    let r3 = cluster2
        .append(s3, Bytes::from_static(b"after-sm-restart"))
        .await
        .expect("append after SM restart repair must succeed");
    assert_eq!(r3.epoch, Epoch(1));
    assert_eq!(r3.offset, Offset(1));

    // ── Case 4 (OPEN-004): Concurrent seals & stale retries always pair epoch with its own Primary ──
    let mut seal_tasks = Vec::new();
    for i in 0..6u32 {
        let addr = sm_addr.clone();
        let req_epoch = if i % 2 == 0 { Epoch(1) } else { Epoch(0) };
        seal_tasks.push(tokio::spawn(async move {
            let c = StreamClient::connect(&addr).await.unwrap();
            c.seal(s3, req_epoch).await.unwrap()
        }));
    }
    let addr_bump = sm2.addr().to_string();
    let bump_task = tokio::spawn(async move {
        let c = StreamClient::connect(&addr_bump).await.unwrap();
        let _ = c.seal(s3, Epoch(1)).await;
        let _ = c.seal(s3, Epoch(2)).await;
    });
    for t in seal_tasks {
        let (ep, primary) = t.await.unwrap();
        let replicas = meta.get_replicas(s3, ep).await.unwrap();
        let expected_primary = replicas
            .iter()
            .find(|r| r.role == 0)
            .map(|r| r.node_addr.clone())
            .expect("returned epoch must have a primary in stream_replica");
        assert_eq!(
            primary, expected_primary,
            "returned primary {primary} must belong to returned epoch {ep} (expected {expected_primary})"
        );
    }
    bump_task.await.unwrap();

    sm2.stop().await;
    sm.stop().await;
    en1.stop().await;
    en2.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn proactive_failover_retries_and_handles_explicit_disconnect() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 300,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Use a long heartbeat interval (60s) so Part B proves proactive failover is
    // triggered by explicit Disconnect (not heartbeat timeout expiry), and Part A
    // tests retry after the node is already Dead.
    let make_en_cfg = || ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 60_000,
        ..Default::default()
    };

    let en1 = ExtentNode::start(make_en_cfg()).await;
    let en2 = ExtentNode::start(make_en_cfg()).await;
    sleep(Duration::from_millis(700)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // ── Part A: Transient failover failure retries on later ticks without new node transition ──
    let (stream_a, _, ep_a, primary_a) = cluster
        .create_stream(
            "issue007-retry",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(ep_a, Epoch(0));
    cluster
        .append(stream_a, Bytes::from_static(b"a-0"))
        .await
        .unwrap();
    cluster
        .append(stream_a, Bytes::from_static(b"a-1"))
        .await
        .unwrap();

    // Stop the Primary (sends Disconnect -> marked Dead immediately) while only
    // 1 alive EN remains (RF=2 quorum=2 cannot allocate yet).
    let primary_is_en1 = primary_a == en1.addr().to_string();
    let surviving_en = if primary_is_en1 {
        en1.stop().await;
        en2
    } else {
        en2.stop().await;
        en1
    };

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if !meta.is_node_alive_by_addr(&primary_a).await.unwrap_or(true) {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !meta.is_node_alive_by_addr(&primary_a).await.unwrap(),
        "stopped Primary must be marked Dead"
    );
    // Give heartbeat checker multiple ticks to attempt failover and fail due to only 1 alive node.
    sleep(Duration::from_millis(900)).await;
    assert_eq!(
        meta.get_stream_epoch(stream_a).await.unwrap(),
        Epoch(0),
        "stream_a cannot fail over while only 1 node is alive for RF=2"
    );

    // Start a replacement node EN3. No node transitions Alive -> Dead from here on!
    let en3 = ExtentNode::start(make_en_cfg()).await;

    // Wait for automatic retry on a subsequent heartbeat-checker tick.
    let retry_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut recovered = false;
    while tokio::time::Instant::now() < retry_deadline {
        if meta.get_stream_epoch(stream_a).await.unwrap().0 >= 1 {
            let exts = sm_client.describe_stream(stream_a, 0).await.unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 1 && e.state == ExtentState::Active)
            {
                recovered = true;
                break;
            }
        }
        sleep(Duration::from_millis(200)).await;
    }
    assert!(
        recovered,
        "stream_a must automatically recover on a later tick once replacement node EN3 is online"
    );

    let r_after = cluster
        .append(stream_a, Bytes::from_static(b"a-2-after-retry"))
        .await
        .expect("append to stream_a after retried failover must succeed");
    assert_eq!(r_after.epoch, Epoch(1));
    assert_eq!(r_after.offset, Offset(2));

    // ── Part B: Explicit Disconnect triggers proactive failover well before 60s heartbeat expiry ──
    let en4 = ExtentNode::start(make_en_cfg()).await;
    sleep(Duration::from_millis(700)).await;

    let (stream_b, _, _, primary_b) = cluster
        .create_stream(
            "issue007-disconnect",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster
        .append(stream_b, Bytes::from_static(b"b-0"))
        .await
        .unwrap();

    // Gracefully stop stream_b's Primary (sends explicit Disconnect -> marks Dead immediately).
    // With heartbeat_interval_ms=60_000, expiry could not fire for ~180s; recovery within
    // seconds proves explicit Disconnect triggers proactive failover.
    let en_to_keep_1;
    let en_to_keep_2;
    if primary_b == surviving_en.addr().to_string() {
        surviving_en.stop().await;
        en_to_keep_1 = en3;
        en_to_keep_2 = en4;
    } else if primary_b == en3.addr().to_string() {
        en3.stop().await;
        en_to_keep_1 = surviving_en;
        en_to_keep_2 = en4;
    } else {
        en4.stop().await;
        en_to_keep_1 = surviving_en;
        en_to_keep_2 = en3;
    }

    let disc_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut disc_recovered = false;
    while tokio::time::Instant::now() < disc_deadline {
        if meta.get_stream_epoch(stream_b).await.unwrap().0 >= 1 {
            let exts = sm_client.describe_stream(stream_b, 0).await.unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 1 && e.state == ExtentState::Active)
            {
                disc_recovered = true;
                break;
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
    assert!(
        disc_recovered,
        "stream_b must fail over proactively after explicit Disconnect"
    );

    let rb = cluster
        .append(stream_b, Bytes::from_static(b"b-1-after-disconnect"))
        .await
        .expect("append to stream_b after Disconnect failover must succeed");
    assert_eq!(rb.epoch, Epoch(1));
    assert_eq!(rb.offset, Offset(1));

    sm.stop().await;
    en_to_keep_1.stop().await;
    en_to_keep_2.stop().await;
}
