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
    assert_eq!(ep1, Epoch(1));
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
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            e1,
            3,
            0,
            0,
            &[("127.0.0.1:1".to_string(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    let new_e1 = match res1 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            ..
        } => {
            assert_eq!(new_epoch, Epoch(2));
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
        sm_client.seal(s1, Epoch(1)).await.is_err(),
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
        .bump_epoch_and_seal_allocate(
            s2,
            Epoch(1),
            e2,
            2,
            0,
            0,
            &[(en2_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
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
        .seal(s2, Epoch(1))
        .await
        .expect("stale-seal retry must repair reachable Primary");
    assert_eq!(repaired_ep, Epoch(2));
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
    assert_eq!(append_res.epoch, Epoch(2));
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
        .bump_epoch_and_seal_allocate(
            s3,
            Epoch(1),
            e3,
            1,
            0,
            0,
            &[(en2_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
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
    assert_eq!(r3.epoch, Epoch(2));
    assert_eq!(r3.offset, Offset(1));

    // ── Case 4 (OPEN-004): Concurrent seals & stale retries always pair epoch with its own Primary ──
    let mut seal_tasks = Vec::new();
    for i in 0..6u32 {
        let addr = sm_addr.clone();
        let req_epoch = if i % 2 == 0 { Epoch(2) } else { Epoch(1) };
        seal_tasks.push(tokio::spawn(async move {
            let c = StreamClient::connect(&addr).await.unwrap();
            c.seal(s3, req_epoch).await.unwrap()
        }));
    }
    let addr_bump = sm2.addr().to_string();
    let bump_task = tokio::spawn(async move {
        let c = StreamClient::connect(&addr_bump).await.unwrap();
        let _ = c.seal(s3, Epoch(2)).await;
        let _ = c.seal(s3, Epoch(3)).await;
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
    assert_eq!(ep_a, Epoch(1));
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
        Epoch(1),
        "stream_a cannot fail over while only 1 node is alive for RF=2"
    );

    // Start a replacement node EN3. No node transitions Alive -> Dead from here on!
    let en3 = ExtentNode::start(make_en_cfg()).await;

    // Wait for automatic retry on a subsequent heartbeat-checker tick.
    let retry_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut recovered = false;
    while tokio::time::Instant::now() < retry_deadline {
        if meta.get_stream_epoch(stream_a).await.unwrap().0 >= 2 {
            let exts = sm_client.describe_stream(stream_a, 0).await.unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Active)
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
    assert_eq!(r_after.epoch, Epoch(2));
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
        if meta.get_stream_epoch(stream_b).await.unwrap().0 >= 2 {
            let exts = sm_client.describe_stream(stream_b, 0).await.unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Active)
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
    assert_eq!(rb.epoch, Epoch(2));
    assert_eq!(rb.offset, Offset(1));

    sm.stop().await;
    en_to_keep_1.stop().await;
    en_to_keep_2.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn restarted_primary_same_addr_preserves_acknowledged_writes_and_fast_blackhole_seal() {
    // Regression tests for ISSUE3-001, ISSUE3-002, ISSUE3-004:
    // 1. RF=2 (Memory & S3 with autonomous rollover ahead of metadata): kill Primary
    //    and restart it in-place on the EXACT same (port, node_id) before heartbeat
    //    expiry. Drive recovery via BOTH client seal and heartbeat-checker incarnation
    //    mismatch. Verify ALL N acknowledged records stay readable, no offset is reused,
    //    and metadata has zero gaps.
    // 2. Blackholed/hung Primary (accepts TCP, never replies): verify RF=2 seal
    //    completes well under 600ms (single 100ms Phase 1 probe + Secondary-only fallback).
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 400,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Long heartbeat interval (60s) so in-place restart happens LONG before heartbeat expiry.
    let start_en = |port: u16, node_id: String| {
        let cfg = ExtentNodeConfig {
            node_id,
            bind_ip: "127.0.0.1".into(),
            port,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 60_000,
            ..Default::default()
        };
        ExtentNode::start(cfg)
    };

    let en1 = start_en(0, "en-stable-1".to_string()).await;
    let en2 = start_en(0, "en-stable-2".to_string()).await;
    let en3 = start_en(0, "en-stable-3".to_string()).await;
    let en1_port = en1.addr().port();
    let en2_port = en2.addr().port();
    let en3_port = en3.addr().port();
    sleep(Duration::from_millis(600)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // ── Part 1: RF=2 Memory stream + autonomous rollover + in-place Primary restart + client seal ──
    let small_policy = ExtentPolicy {
        cache: 8,
        min_capacity: 1024,
        max_capacity: 1024,
        scale_factor: 1,
        enable_extent_pool: false,
    };
    let (s_mem, _, _, primary_mem) = cluster
        .create_stream(
            "issue3-001-mem-client",
            2,
            StorageClass::Memory,
            small_policy,
        )
        .await
        .unwrap();

    // Append 12 x 256B records -> forces autonomous rollovers across 3+ extents ahead of metadata.
    let n_mem = 12u64;
    for i in 0..n_mem {
        let payload = format!("mem-record-{i:03}-{}", "x".repeat(240));
        let r = cluster.append(s_mem, Bytes::from(payload)).await.unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Identify which EN is Primary for s_mem, crash/stop it, and IMMEDIATELY restart a
    // brand-new ExtentNode process on the EXACT SAME port and node_id!
    let mut en_slots: Vec<(u16, String, Option<ExtentNode>)> = vec![
        (en1_port, "en-stable-1".to_string(), Some(en1)),
        (en2_port, "en-stable-2".to_string(), Some(en2)),
        (en3_port, "en-stable-3".to_string(), Some(en3)),
    ];
    let victim_idx = en_slots
        .iter()
        .position(|(_, _, en)| en.as_ref().unwrap().addr().to_string() == primary_mem)
        .expect("primary_mem must match one EN");
    let victim_port = en_slots[victim_idx].0;
    let victim_node_id = en_slots[victim_idx].1.clone();
    en_slots[victim_idx].2.take().unwrap().stop().await;
    // Restart fresh empty EN on the exact same port & node_id!
    en_slots[victim_idx].2 = Some(start_en(victim_port, victim_node_id).await);
    sleep(Duration::from_millis(500)).await;

    // Client-driven seal on s_mem MUST NOT truncate to 0!
    let (new_ep, _new_primary) = sm_client
        .seal(s_mem, Epoch(1))
        .await
        .expect("client seal after in-place Primary restart must succeed");
    assert!(new_ep.0 >= 2);

    // Next append MUST continue at offset >= n_mem (no offset reuse!).
    let next_r = cluster
        .append(s_mem, Bytes::from_static(b"after-restart-mem"))
        .await
        .expect("append after in-place Primary restart must succeed");
    assert_eq!(
        next_r.offset,
        Offset(n_mem),
        "sealed end_offset must preserve all {n_mem} acknowledged records without reusing offsets"
    );

    // Every single one of the original n_mem records + the new record must be readable!
    let all_mem = cluster
        .read(s_mem, Offset(0), (n_mem + 1) as u16)
        .await
        .expect("all acknowledged records must remain readable");
    assert_eq!(all_mem.len(), (n_mem + 1) as usize);
    for (i, rec) in all_mem.iter().take(n_mem as usize).enumerate() {
        assert!(
            rec.payload
                .starts_with(format!("mem-record-{i:03}-").as_bytes()),
            "record {i} mismatch"
        );
    }
    assert_eq!(
        all_mem[n_mem as usize].payload.as_ref(),
        b"after-restart-mem"
    );

    // Verify gap-free metadata across all sealed extents of initial epoch 1 (ISSUE3-002).
    let mem_extents = meta.get_extents(s_mem).await.unwrap();
    let mut expected_off = 0u64;
    for ext in mem_extents.iter().filter(|e| e.epoch == Epoch(1)) {
        assert_eq!(
            ext.start_offset, expected_off,
            "metadata gap in epoch 1 extents: {mem_extents:?}"
        );
        expected_off = ext.end_offset;
    }
    assert_eq!(
        expected_off, n_mem,
        "epoch 1 metadata must cover 0..{n_mem} without gaps: {mem_extents:?}"
    );

    // ── Part 2: Heartbeat-checker detects in-place Primary restart via incarnation_id (no client seal!) ──
    // Create the RF=3 S3 stream after Part 1's node restart so all 3 replicas hold live epoch-1
    // state, then restart ONLY its Primary (single-node fault within RF=3 quorum tolerance).
    let (s_hb, _, _, primary_hb) = cluster
        .create_stream(
            "issue3-001-s3-hb",
            3,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let n_hb = 5u64;
    for i in 0..n_hb {
        let r = cluster
            .append(s_hb, Bytes::from(format!("hb-record-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    let hb_victim_idx = en_slots
        .iter()
        .position(|(_, _, en)| en.as_ref().unwrap().addr().to_string() == primary_hb)
        .expect("primary_hb must match one EN");
    {
        let p = en_slots[hb_victim_idx].0;
        let nid = en_slots[hb_victim_idx].1.clone();
        en_slots[hb_victim_idx].2.take().unwrap().stop().await;
        en_slots[hb_victim_idx].2 = Some(start_en(p, nid).await);
    }

    // Without any client seal, heartbeat_checker must see incarnation mismatch and advance s_hb!
    let hb_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut hb_recovered = false;
    while tokio::time::Instant::now() < hb_deadline {
        if meta.get_stream_epoch(s_hb).await.unwrap().0 >= 2 {
            let exts = sm_client.describe_stream(s_hb, 0).await.unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Active)
            {
                hb_recovered = true;
                break;
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
    assert!(
        hb_recovered,
        "heartbeat_checker must proactively fail over s_hb after in-place Primary restart via incarnation_id"
    );

    let r_hb = cluster
        .append(s_hb, Bytes::from_static(b"hb-after-incarnation-failover"))
        .await
        .expect("append to s_hb after incarnation failover must succeed");
    assert_eq!(
        r_hb.offset,
        Offset(n_hb),
        "incarnation failover must preserve all {n_hb} acknowledged records"
    );
    let all_hb = cluster
        .read(s_hb, Offset(0), (n_hb + 1) as u16)
        .await
        .expect("all s_hb records must remain readable");
    assert_eq!(all_hb.len(), (n_hb + 1) as usize);
    for (i, rec) in all_hb.iter().enumerate().take(n_hb as usize) {
        assert_eq!(rec.payload.as_ref(), format!("hb-record-{i}").as_bytes());
    }
    assert_eq!(
        all_hb[n_hb as usize].payload.as_ref(),
        b"hb-after-incarnation-failover"
    );

    // ── Part 3 (ISSUE3-004): Blackholed Primary seals fast via 100ms probe + Secondary-only fallback ──
    let blackhole_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let blackhole_addr = blackhole_listener.local_addr().unwrap().to_string();
    let blackhole_task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((sock, _)) = blackhole_listener.accept().await {
            // Accept TCP connection and intentionally never reply (simulates packet drop / SIGSTOP).
            held.push(sock);
        }
    });

    // Create an RF=2 stream manually pointing Primary at blackhole_addr and Secondary at a live EN.
    let live_en_addr = en_slots[0].2.as_ref().unwrap().addr().to_string();
    let (s_bh, e_bh) = meta
        .create_stream_with_initial_extent(
            "issue3-004-blackhole",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(blackhole_addr.clone(), 0), (live_en_addr.clone(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_bh, e_bh).await.unwrap();
    // Under Pillar 2 (eager replica registration), Secondary holds live RAM state
    // established via RegisterExtent(role=1) when the epoch became active.
    let live_sec_client = StreamClient::connect(&live_en_addr).await.unwrap();
    let bh_reg = live_sec_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 99,
                extent_id: e_bh,
                role: 1,
                start_offset: Offset(0),
                config: common::types::StreamConfig {
                    stream_id: s_bh,
                    replication_factor: 2,
                    epoch: Epoch(0),
                    storage_class: StorageClass::Memory,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    assert!(!bh_reg.is_error_response());

    let t0 = tokio::time::Instant::now();
    let (bh_ep, _) = sm_client
        .seal(s_bh, Epoch(0))
        .await
        .expect("seal with blackholed Primary must fall back to live Secondary");
    let elapsed = t0.elapsed();
    assert_eq!(bh_ep, Epoch(1));
    assert!(
        elapsed < Duration::from_millis(800),
        "blackholed Primary seal took {elapsed:?}, expected < 800ms (single 100ms Phase 1 probe + Secondary-only fallback)"
    );

    blackhole_task.abort();
    sm.stop().await;
    for (_, _, en) in en_slots {
        if let Some(en) = en {
            en.stop().await;
        }
    }
}

/// Metadata invariant helper (ISSUE4-001): every stream's extents ordered by
/// `extent_id` must have strictly disjoint, non-overlapping, monotonic offset ranges.
async fn assert_disjoint_monotonic_extents(
    meta: &stream_manager::metadata::MetadataStore,
    stream_id: common::types::StreamId,
) {
    let extents = meta.get_extents(stream_id).await.unwrap();
    let mut prev_end: Option<u64> = None;
    for ext in &extents {
        if ext.state != ExtentState::Active {
            assert!(
                ext.start_offset <= ext.end_offset,
                "extent {} has inverted range [{}, {}) in {extents:?}",
                ext.extent_id,
                ext.start_offset,
                ext.end_offset
            );
        }
        if let Some(pe) = prev_end {
            assert!(
                pe <= ext.start_offset,
                "overlapping/non-monotonic extent ranges for stream {stream_id}: \
                 previous end_offset {pe} > extent {} start_offset {} ({extents:?})",
                ext.extent_id,
                ext.start_offset
            );
        }
        prev_end = Some(ext.end_offset.max(ext.start_offset));
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn slow_primary_retry_no_redundant_dr_flush_and_disjoint_ranges() {
    // Deterministic end-to-end regression test for ISSUE4-001, ISSUE4-002, ISSUE4-003:
    // 1. ISSUE4-002: RF=2 with dead Secondary and live Primary whose Prepare reply
    //    is delayed 200ms (> 100ms Phase 1 probe) -> full-timeout Primary retry succeeds.
    // 2. ISSUE4-001 + ISSUE4-003: RF=2 S3 stream with recorded autonomous rollover
    //    E1=[0,10), E2=[10,10) while Secondary holds [0,4) and live Primary delays
    //    Prepare > 100ms -> fallback lowers E1 to [0,4), prunes E2, starts E3 at 4
    //    (disjoint ranges, offset 4 readable via seek/read), and does NOT send
    //    redundant FlushExtent to the live slow Primary.
    use futures_util::{SinkExt, StreamExt};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio_util::codec::Framed;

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

    let make_en_cfg = || ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 60_000,
        ..Default::default()
    };
    let en_live_1 = ExtentNode::start(make_en_cfg()).await;
    let en_live_2 = ExtentNode::start(make_en_cfg()).await;
    sleep(Duration::from_millis(500)).await;

    // Mock slow Primary EN: delays SealExtentNodePrepare by 200ms (> 100ms probe)
    // and replies with has_primary_state=true, end_offset=7. Tracks FlushExtent hits.
    let flush_hits = Arc::new(AtomicUsize::new(0));
    let flush_hits_srv = Arc::clone(&flush_hits);
    let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap().to_string();
    let slow_task = tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = slow_listener.accept().await else {
                break;
            };
            let hits = Arc::clone(&flush_hits_srv);
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, rpc::codec::FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    match frame.variable_header {
                        rpc::frame::VariableHeader::SealExtentNodePrepare {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id_from,
                            start_offset,
                        } => {
                            sleep(Duration::from_millis(200)).await;
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeResp {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: extent_id_from,
                                    start_offset,
                                    end_offset: start_offset + 7,
                                    predecessors: Vec::new(),
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                    producer_state: None,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        rpc::frame::VariableHeader::SealExtentNodeCommit {
                            request_id,
                            stream_id,
                            extent_id,
                            ..
                        } => {
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeCommitResp {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        rpc::frame::VariableHeader::FlushExtent {
                            request_id,
                            stream_id,
                            extent_id,
                            ..
                        } => {
                            hits.fetch_add(1, Ordering::SeqCst);
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::FlushExtentResp {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });

    // Register slow Primary as Alive in MySQL.
    meta.register_node("slow-primary", &slow_addr, 60_000, "", "")
        .await
        .unwrap();

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // ── Part 1 (ISSUE4-002): RF=2 with dead Secondary + slow (>100ms) live Primary ──
    let (s_retry, e_retry) = meta
        .create_stream_with_initial_extent(
            "issue4-002-slow-primary-retry",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(slow_addr.clone(), 0), ("127.0.0.1:1".to_string(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_retry, e_retry)
        .await
        .unwrap();
    // Temporarily mark slow-primary Dead? No — keep Alive, and ensure allocator picks
    // real ENs for epoch 1 by marking slow-primary Dead AFTER seal? Even simpler:
    // mark slow-primary Dead right after we test? No, allocator might pick slow-primary
    // if it's Alive! So let's keep slow-primary NOT in `node` table during Part 1?
    // Wait: Part 1 tests full-timeout Primary retry regardless of node table state!
    meta.mark_node_dead("slow-primary").await.unwrap();

    let (ep_retry, _) = sm_client
        .seal(s_retry, Epoch(0))
        .await
        .expect("ISSUE4-002: full-timeout Primary retry must succeed when Secondary is dead");
    assert_eq!(ep_retry, Epoch(1));
    assert_disjoint_monotonic_extents(&meta, s_retry).await;

    let r_next = cluster
        .append(s_retry, Bytes::from_static(b"after-issue4-002"))
        .await
        .expect("writes must resume after full-timeout Primary retry");
    assert_eq!(
        r_next.offset,
        Offset(7),
        "sealed frontier must preserve slow Primary's end_offset=7"
    );

    // ── Part 2 (ISSUE4-001 + ISSUE4-003): Slow live Primary + unreplicated rollover + live Secondary ──
    // Register slow_addr as Alive again so ISSUE4-003 treats 100ms timeout as live slow Primary
    // (NOT lost state). Add a 3rd live EN so allocator prefers real ENs, or simply check
    // resolve_committed_offset + bump_epoch_and_seal_allocate cleanly via live Secondary!
    meta.register_node("slow-primary", &slow_addr, 60_000, "", "")
        .await
        .unwrap();
    let sec_addr = en_live_1.addr().to_string();
    let (s_disjoint, e1) = meta
        .create_stream_with_initial_extent(
            "issue4-001-003-disjoint-slow",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(slow_addr.clone(), 0), (sec_addr.clone(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_disjoint, e1)
        .await
        .unwrap();

    // Seed Secondary (en_live_1) via eager RegisterExtent(role=1) + 4 replicated records [0..4) on E1.
    let sec_client = StreamClient::connect(&sec_addr).await.unwrap();
    let reg_sec = sec_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 1001,
                extent_id: e1,
                role: 1,
                start_offset: Offset(0),
                config: common::types::StreamConfig {
                    stream_id: s_disjoint,
                    replication_factor: 2,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 65_536,
                        max_capacity: 65_536,
                        scale_factor: 2,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    assert!(!reg_sec.is_error_response());
    let mut byte_pos = 0u64;
    for i in 0..4u64 {
        let p = Bytes::from(format!("sec-rec-{i}"));
        let rec_len = common::types::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        sec_client
            .send_frame_no_response(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::Forward {
                    stream_id: s_disjoint,
                    extent_id: e1,
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(p),
            ))
            .await
            .unwrap();
        byte_pos += rec_len;
    }
    sleep(Duration::from_millis(100)).await;

    // Give mock slow-primary 0 available memory so allocator picks the 2 real ENs for epoch 1.
    meta.persist_node_metrics(
        "slow-primary",
        &common::types::NodeMetrics {
            available_memory_bytes: 0,
            total_memory_bytes: 1,
            appends_per_sec: 1_000_000,
            active_extent_count: 10_000,
            bytes_written_per_sec: 1_000_000_000,
        },
    )
    .await
    .unwrap();

    flush_hits.store(0, Ordering::SeqCst);
    let (ep_disjoint, _) = sm_client.seal(s_disjoint, Epoch(0)).await.expect(
        "seal with slow live Primary and live Secondary must succeed via Secondary fallback",
    );
    assert_eq!(ep_disjoint, Epoch(1));

    // Verify ranges are strictly disjoint & monotonic (E1=[0,4), epoch-1 successor=[4,..)).
    assert_disjoint_monotonic_extents(&meta, s_disjoint).await;
    let exts = meta.get_extents(s_disjoint).await.unwrap();
    let e1_row = exts.iter().find(|e| e.extent_id == e1).unwrap();
    assert_eq!(
        e1_row.end_offset, 4,
        "E1 must be sealed at authoritative Secondary offset 4"
    );

    // Verify ISSUE4-003: slow live Primary (same incarnation) received ZERO redundant FlushExtent RPCs!
    sleep(Duration::from_millis(100)).await;
    assert_eq!(
        flush_hits.load(Ordering::SeqCst),
        0,
        "ISSUE4-003: slow live Primary (100ms timeout while Alive at same incarnation) must not receive redundant DR FlushExtent"
    );

    // ── Part 3 (ISSUE5-003): Slow RESTARTED Primary (new incarnation_id, still Alive) triggers immediate DR FlushExtent ──
    meta.register_node_with_incarnation("slow-primary", &slow_addr, 60_000, "", "", 1001)
        .await
        .unwrap();
    let (s_restarted_slow, e_rs) = meta
        .create_stream_with_initial_extent(
            "issue5-003-restarted-slow-primary",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(slow_addr.clone(), 0), (sec_addr.clone(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_restarted_slow, e_rs)
        .await
        .unwrap();
    // Seed 2 records on live Secondary via eager RegisterExtent(role=1) + Forward.
    let reg_rs = sec_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 1002,
                extent_id: e_rs,
                role: 1,
                start_offset: Offset(0),
                config: common::types::StreamConfig {
                    stream_id: s_restarted_slow,
                    replication_factor: 2,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 65_536,
                        max_capacity: 65_536,
                        scale_factor: 2,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    assert!(!reg_rs.is_error_response());
    let mut bp = 0u64;
    for i in 0..2u64 {
        let p = Bytes::from(format!("rs-rec-{i}"));
        let len = common::types::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        sec_client
            .send_frame_no_response(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::Forward {
                    stream_id: s_restarted_slow,
                    extent_id: e_rs,
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos: bp,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(p),
            ))
            .await
            .unwrap();
        bp += len;
    }
    sleep(Duration::from_millis(100)).await;

    // Simulate in-place restart of slow-primary: STILL Alive, but with NEW incarnation_id=2002!
    meta.register_node_with_incarnation("slow-primary", &slow_addr, 60_000, "", "", 2002)
        .await
        .unwrap();

    flush_hits.store(0, Ordering::SeqCst);
    let (ep_rs, _) = sm_client
        .seal(s_restarted_slow, Epoch(0))
        .await
        .expect("seal with slow restarted Primary must succeed via Secondary fallback");
    assert_eq!(ep_rs, Epoch(1));
    // Wait briefly for spawned DR FlushExtent dispatch; slow-primary MUST receive it
    // because its incarnation changed (primary_lost_state=true even on 100ms timeout)!
    let flush_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < flush_deadline && flush_hits.load(Ordering::SeqCst) == 0 {
        sleep(Duration::from_millis(50)).await;
    }
    assert!(
        flush_hits.load(Ordering::SeqCst) >= 1,
        "ISSUE5-003: slow restarted Primary (new incarnation_id) must trigger immediate DR FlushExtent"
    );

    // Verify offset 4 on successor E3 is writable AND readable via seek/read (not shadowed by E1!).
    let r4 = cluster
        .append(s_disjoint, Bytes::from_static(b"successor-at-offset-4"))
        .await
        .expect("append on successor E3 must succeed");
    assert_eq!(r4.offset, Offset(4));
    let read4 = cluster
        .read(s_disjoint, Offset(4), 1)
        .await
        .expect("read at offset 4 must route to E3, not shadowed by E1");
    assert_eq!(read4.len(), 1);
    assert_eq!(read4[0].payload.as_ref(), b"successor-at-offset-4");

    slow_task.abort();
    sm.stop().await;
    en_live_1.stop().await;
    en_live_2.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn issue5_001_clamped_reads_and_retried_phase2_commit() {
    // End-to-end regression test for ISSUE5-001:
    // 1. Old Primary EN1 holds unacknowledged tail records 4..10 on E1 [0, 10)
    //    (Phase 2 Commit not yet delivered); DB lowered E1 to [0, 4) with
    //    commit_pending=1 and created E2 [4, ..) on EN2 at epoch 1 containing
    //    acknowledged records "new-4".."new-9".
    // 2. ClusterClient::read(0, 10) MUST clamp E1's read to metadata end_offset=4
    //    and return ["old-0".."old-3", "new-4".."new-9"] (never "old-4".."old-9").
    // 3. Heartbeat checker retries pending Phase 2 SealExtentNodeCommit(E1, 4)
    //    to EN1, clears commit_pending=0, and lowers EN1's local E1 seal limit to 4.
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 60_000, // paused during Part 1 read-clamp check
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    let make_en_cfg = || ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 60_000,
        ..Default::default()
    };
    let en1 = ExtentNode::start(make_en_cfg()).await;
    let en2 = ExtentNode::start(make_en_cfg()).await;
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let (stream_id, e1, _, primary_addr) = cluster
        .create_stream(
            "issue5-001-e2e",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    // Write 10 records "old-0".."old-9" onto old Primary (EN1 or EN2).
    for i in 0..10u64 {
        cluster
            .append(stream_id, Bytes::from(format!("old-{i}")))
            .await
            .unwrap();
    }

    let other_addr = if primary_addr == en1.addr().to_string() {
        en2.addr().to_string()
    } else {
        en1.addr().to_string()
    };

    // Simulate fallback seal lowering E1 to [0, 4) (commit_pending=1) and
    // allocating E2 on `other_addr` at epoch 2 WITHOUT yet delivering Phase 2 Commit
    // to `primary_addr` (so `primary_addr` still holds all 10 "old-*" records!).
    let res = meta
        .bump_epoch_and_seal_allocate(
            stream_id,
            Epoch(1),
            e1,
            4,
            0,
            0,
            &[(other_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    let e2 = match res {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    // Register E2 directly on `other_addr` and mark primary_ready=1 (simulating an
    // SM that succeeded in RegisterExtent but crashed BEFORE delivering Phase 2 Commit
    // to `primary_addr`).
    let other_client = StreamClient::connect(&other_addr).await.unwrap();
    let reg_resp = other_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 99,
                extent_id: e2,
                role: 0,
                start_offset: Offset(4),
                config: common::types::StreamConfig {
                    stream_id,
                    replication_factor: 1,
                    epoch: Epoch(2),
                    storage_class: StorageClass::Memory,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    assert!(!reg_resp.is_error_response());
    meta.mark_extent_primary_ready(stream_id, e2).await.unwrap();

    // Confirm old Primary STILL holds discarded records 4..10 in memory before Phase 2 Commit!
    // Also send a late SealExtentNodePrepare so old Primary seals E1 locally at 10
    // (the exact ISSUE5-001 state before Phase 2 Commit arrives and lowers it to 4).
    let old_primary_client = StreamClient::connect(&primary_addr).await.unwrap();
    let _ = old_primary_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::SealExtentNodePrepare {
                request_id: 98,
                stream_id,
                epoch: Epoch(1),
                extent_id_from: e1,
                start_offset: 0,
            },
            None,
        ))
        .await
        .unwrap();
    let pre_commit_tail = old_primary_client
        .read(stream_id, e1, Offset(4), 6)
        .await
        .unwrap();
    assert_eq!(
        pre_commit_tail.len(),
        6,
        "pre-condition: old Primary still holds discarded records 4..10 before Phase 2 Commit"
    );

    // Use a fresh ClusterClient (discovers epoch 1 on `other_addr`) to append "new-4".."new-9".
    let cluster_new = ClusterClient::connect(&sm_addr).await.unwrap();
    for i in 4..10u64 {
        let r = cluster_new
            .append(stream_id, Bytes::from(format!("new-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Even while old Primary STILL has "old-4".."old-9" in RAM, ClusterClient::read(0, 10)
    // MUST clamp E1 at metadata end_offset=4 and read 4..10 from E2!
    let records = cluster_new.read(stream_id, Offset(0), 10).await.unwrap();
    assert_eq!(records.len(), 10);
    for (i, rec) in records.iter().enumerate() {
        let expected = if i < 4 {
            format!("old-{i}")
        } else {
            format!("new-{i}")
        };
        assert_eq!(
            rec.payload.as_ref(),
            expected.as_bytes(),
            "offset {i} returned discarded old-epoch data instead of authoritative history"
        );
    }

    // Verify commit_pending=1 is still set in DB until Phase 2 Commit is delivered.
    assert!(
        meta.get_commit_pending_extents()
            .await
            .unwrap()
            .iter()
            .any(|r| r.stream_id == stream_id && r.extent_id == e1),
        "E1 must be marked commit_pending=1 before Phase 2 Commit completes"
    );

    // Start a second SM with fast tick (reconcile_on_startup + leader tick) to
    // retry pending Phase 2 Commit against old Primary!
    let sm2 = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    })
    .await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        if meta
            .get_commit_pending_extents()
            .await
            .unwrap()
            .iter()
            .all(|r| !(r.stream_id == stream_id && r.extent_id == e1))
        {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        meta.get_commit_pending_extents()
            .await
            .unwrap()
            .iter()
            .all(|r| !(r.stream_id == stream_id && r.extent_id == e1)),
        "retried Phase 2 Commit must clear commit_pending=0 once old Primary ACKs"
    );

    // Direct read on old Primary at offset 4 MUST now return empty (its local seal
    // limit on E1 was lowered from 10 down to 4 by Phase 2 Commit!).
    let tail = old_primary_client
        .read(stream_id, e1, Offset(4), 6)
        .await
        .unwrap();
    assert!(
        tail.is_empty(),
        "old Primary must truncate E1 at offset 4 after retried Phase 2 Commit; got {} records",
        tail.len()
    );
    let _ = e2;

    sm2.stop().await;
    sm.stop().await;
    en1.stop().await;
    en2.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_001_fallback_seal_prunes_phantom_successor_across_killed_restarted_and_slow_primary()
 {
    // Deterministic end-to-end regression test for CARBON-001 / OPUS-001 across
    // RF=2 and RF=3, StorageClass::S3 and StorageClass::Memory, covering:
    // (a) killed Primary, (b) in-place restarted Primary, and (c) slow (>100ms) live Primary
    // after autonomous rollover E1 -> E2 + UpdateExtentProgress advancing E2 ahead of Secondaries.
    use futures_util::{SinkExt, StreamExt};
    use tokio_util::codec::Framed;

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

    let start_en = |port: u16, node_id: &str| {
        let cfg = ExtentNodeConfig {
            node_id: node_id.to_string(),
            bind_ip: "127.0.0.1".into(),
            port,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 60_000,
            ..Default::default()
        };
        ExtentNode::start(cfg)
    };

    let en1 = start_en(0, "c001-en-1").await;
    let en2 = start_en(0, "c001-en-2").await;
    let en3 = start_en(0, "c001-en-3").await;
    let mut nodes: Vec<(u16, String, Option<ExtentNode>)> = vec![
        (en1.addr().port(), "c001-en-1".into(), Some(en1)),
        (en2.addr().port(), "c001-en-2".into(), Some(en2)),
        (en3.addr().port(), "c001-en-3".into(), Some(en3)),
    ];
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // ── Case A: RF=2 S3 stream, E1 [0, 4) -> E2 [4, 9) in DB, killed Primary ──
    let (s_killed, e1_k, _, pri_k) = cluster
        .create_stream(
            "carbon001-rf2-s3-killed",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    for i in 0..4u64 {
        let r = cluster
            .append(s_killed, Bytes::from(format!("k-ep0-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    // Simulate Primary having rolled E1 -> E2 and reported unacknowledged progress 9 on E2
    // before Secondaries ever received E2.
    let e2_k = common::types::ExtentId(e1_k.0 + 1);
    assert!(
        meta.record_extent_sealed(s_killed, Epoch(1), e1_k, 0, 4, 0, 0, e2_k, None)
            .await
            .unwrap()
    );
    meta.record_extent_progress(s_killed, Epoch(1), e2_k, 9)
        .await
        .unwrap();

    // Kill the Primary (SIGKILL simulation).
    let k_idx = nodes
        .iter()
        .position(|(_, _, en)| en.as_ref().unwrap().addr().to_string() == pri_k)
        .unwrap();
    let k_port = nodes[k_idx].0;
    let k_name = nodes[k_idx].1.clone();
    nodes[k_idx].2.take().unwrap().kill();
    meta.mark_node_dead(&k_name).await.unwrap();

    let (ep_k, _) = sm_client
        .seal(s_killed, Epoch(1))
        .await
        .expect("seal after killed Primary must succeed via Secondary fallback");
    assert_eq!(ep_k, Epoch(2));
    assert_disjoint_monotonic_extents(&meta, s_killed).await;

    // Append Epoch-1 records at offsets 4..10 and verify none are shadowed by phantom E2!
    for i in 4..10u64 {
        let r = cluster
            .append(s_killed, Bytes::from(format!("k-ep1-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let read_k = cluster.read(s_killed, Offset(0), 10).await.unwrap();
    assert_eq!(read_k.len(), 10);
    for (i, rec) in read_k.iter().enumerate() {
        let expected = if i < 4 {
            format!("k-ep0-{i}")
        } else {
            format!("k-ep1-{i}")
        };
        assert_eq!(rec.payload.as_ref(), expected.as_bytes());
    }
    // Bring replacement EN back on k_port for Case B (RF=3).
    nodes[k_idx].2 = Some(start_en(k_port, &k_name).await);
    sleep(Duration::from_millis(500)).await;

    // ── Case B: RF=3 Memory stream, E1 [0, 5) -> E2 [5, 12) in DB, restarted Primary ──
    let (s_restarted, e1_r, _, pri_r) = cluster
        .create_stream(
            "carbon001-rf3-mem-restarted",
            3,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    for i in 0..5u64 {
        let r = cluster
            .append(s_restarted, Bytes::from(format!("r-ep0-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let e2_r = common::types::ExtentId(e1_r.0 + 1);
    assert!(
        meta.record_extent_sealed(s_restarted, Epoch(1), e1_r, 0, 5, 0, 0, e2_r, None)
            .await
            .unwrap()
    );
    meta.record_extent_progress(s_restarted, Epoch(1), e2_r, 12)
        .await
        .unwrap();

    // Abruptly kill and restart Primary in-place on the exact same port & node_id
    // (avoiding graceful `stop()` self-isolation so SM actually exercises the
    // restarted-Primary `UnknownStream` -> 2-Secondary fallback path).
    let r_idx = nodes
        .iter()
        .position(|(_, _, en)| en.as_ref().unwrap().addr().to_string() == pri_r)
        .unwrap();
    let r_port = nodes[r_idx].0;
    let r_name = nodes[r_idx].1.clone();
    nodes[r_idx].2.take().unwrap().kill();
    sleep(Duration::from_millis(50)).await;
    nodes[r_idx].2 = Some(start_en(r_port, &r_name).await);
    sleep(Duration::from_millis(500)).await;

    let (ep_r, _) = sm_client
        .seal(s_restarted, Epoch(1))
        .await
        .expect("RF=3 seal after in-place restarted Primary must succeed via 2 Secondaries");
    assert_eq!(ep_r, Epoch(2));
    assert_disjoint_monotonic_extents(&meta, s_restarted).await;

    for i in 5..12u64 {
        let r = cluster
            .append(s_restarted, Bytes::from(format!("r-ep1-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let read_r = cluster.read(s_restarted, Offset(0), 12).await.unwrap();
    assert_eq!(read_r.len(), 12);
    for (i, rec) in read_r.iter().enumerate() {
        let expected = if i < 5 {
            format!("r-ep0-{i}")
        } else {
            format!("r-ep1-{i}")
        };
        assert_eq!(rec.payload.as_ref(), expected.as_bytes());
    }

    // ── Case C: RF=2 S3 stream, slow (>100ms) live Primary + phantom E2 [3, 8) ──
    let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_addr = slow_listener.local_addr().unwrap().to_string();
    let slow_task = tokio::spawn(async move {
        while let Ok((sock, _)) = slow_listener.accept().await {
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, rpc::codec::FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    match frame.variable_header {
                        rpc::frame::VariableHeader::SealExtentNodePrepare {
                            request_id,
                            stream_id,
                            epoch,
                            ..
                        } => {
                            sleep(Duration::from_millis(220)).await;
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeResp {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: common::types::ExtentId(2),
                                    start_offset: 3,
                                    end_offset: 8,
                                    predecessors: vec![common::types::ExtentSummary {
                                        extent_id: common::types::ExtentId(1),
                                        start_offset: 0,
                                        end_offset: 3,
                                        state: ExtentState::Sealed,
                                        first_timestamp_ms: 0,
                                        max_timestamp_ms: 0,
                                    }],
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                    producer_state: None,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        rpc::frame::VariableHeader::SealExtentNodeCommit {
                            request_id,
                            stream_id,
                            extent_id,
                            ..
                        } => {
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeCommitResp {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    meta.register_node("c001-slow-pri", &slow_addr, 60_000, "", "")
        .await
        .unwrap();
    meta.persist_node_metrics(
        "c001-slow-pri",
        &common::types::NodeMetrics {
            available_memory_bytes: 0,
            total_memory_bytes: 1,
            appends_per_sec: 1_000_000,
            active_extent_count: 10_000,
            bytes_written_per_sec: 1_000_000_000,
        },
    )
    .await
    .unwrap();

    let sec_live_addr = nodes[0].2.as_ref().unwrap().addr().to_string();
    let (s_slow, e1_s) = meta
        .create_stream_with_initial_extent(
            "carbon001-rf2-s3-slow-primary",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(slow_addr.clone(), 0), (sec_live_addr.clone(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_slow, e1_s).await.unwrap();

    let sec_c = StreamClient::connect(&sec_live_addr).await.unwrap();
    let _ = sec_c
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 2001,
                extent_id: e1_s,
                role: 1,
                start_offset: Offset(0),
                config: common::types::StreamConfig {
                    stream_id: s_slow,
                    replication_factor: 2,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    let mut bp = 0u64;
    for i in 0..3u64 {
        let p = Bytes::from(format!("s-ep0-{i}"));
        let len = common::types::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        sec_c
            .send_frame_no_response(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::Forward {
                    stream_id: s_slow,
                    extent_id: e1_s,
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos: bp,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(p),
            ))
            .await
            .unwrap();
        bp += len;
    }
    sleep(Duration::from_millis(80)).await;

    // Record E1 [0, 3) Sealed + E2 [3, 8) Active (progress) in MySQL before slow-Primary fallback seal.
    let e2_s = common::types::ExtentId(e1_s.0 + 1);
    assert!(
        meta.record_extent_sealed(s_slow, Epoch(0), e1_s, 0, 3, 0, 0, e2_s, None)
            .await
            .unwrap()
    );
    meta.record_extent_progress(s_slow, Epoch(0), e2_s, 8)
        .await
        .unwrap();

    let (ep_s, _) = sm_client
        .seal(s_slow, Epoch(0))
        .await
        .expect("seal with slow live Primary must fall back to Secondary at offset 3");
    assert_eq!(ep_s, Epoch(1));
    assert_disjoint_monotonic_extents(&meta, s_slow).await;

    for i in 3..8u64 {
        let r = cluster
            .append(s_slow, Bytes::from(format!("s-ep1-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let read_s = cluster.read(s_slow, Offset(0), 8).await.unwrap();
    assert_eq!(read_s.len(), 8);
    for (i, rec) in read_s.iter().enumerate() {
        let expected = if i < 3 {
            format!("s-ep0-{i}")
        } else {
            format!("s-ep1-{i}")
        };
        assert_eq!(rec.payload.as_ref(), expected.as_bytes());
    }

    // Verify zero unuploadable phantom extents exist in stale sealed scan across s_killed & s_slow.
    sleep(Duration::from_millis(20)).await;
    let stale_all = meta.get_stale_sealed_extents(0).await.unwrap();
    assert!(
        stale_all
            .iter()
            .filter(|r| r.stream_id == s_killed || r.stream_id == s_slow)
            .all(|r| r.extent_id != e2_k && r.extent_id != e2_s),
        "phantom successor extents must never remain in get_stale_sealed_extents: {stale_all:?}"
    );

    slow_task.abort();
    sm.stop().await;
    for (_, _, en) in nodes {
        if let Some(en) = en {
            en.stop().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_002_cluster_read_skips_quarantined_and_lagging_secondaries_rf2_and_rf3() {
    // End-to-end regression test for CARBON-002:
    // 1. RF=2 hedged read (`hedge_delay = 5ms`): slow Primary (`40ms` read delay) holds
    //    records 0..8 while Secondary S1 holds only 0..3 (both unquarantined-lagging and
    //    quarantined). ClusterClient::read(0, 8) on Active and Sealed extents must return
    //    all 8 records without early termination, and read(8, 4) returns empty cleanly.
    // 2. RF=3 killed Primary + quarantined S1 (role=1, holds 0..3) + complete S2 (role=2,
    //    holds 0..8): ClusterClient::read must seamlessly fall over from S1 to S2 on both
    //    Active E1 [0..8) and Sealed E1 [0..8) + Active E2 [8..12), returning all 12 records.
    use bytes::{BufMut, BytesMut};
    use futures_util::{SinkExt, StreamExt};
    use tokio_util::codec::Framed;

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

    let make_en = |node_id: &str| {
        let cfg = ExtentNodeConfig {
            node_id: node_id.to_string(),
            bind_ip: "127.0.0.1".into(),
            port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 60_000,
            ..Default::default()
        };
        ExtentNode::start(cfg)
    };
    let en_s1 = make_en("c002-s1").await;
    let en_s2 = make_en("c002-s2").await;
    let s1_addr = en_s1.addr().to_string();
    let s2_addr = en_s2.addr().to_string();
    sleep(Duration::from_millis(500)).await;

    // Mock slow Primary serving 8 committed records ("p-rec-0".."p-rec-7") after 40ms read delay.
    let slow_pri_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let slow_pri_addr = slow_pri_listener.local_addr().unwrap().to_string();
    let slow_pri_task = tokio::spawn(async move {
        while let Ok((sock, _)) = slow_pri_listener.accept().await {
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, rpc::codec::FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    match frame.variable_header {
                        rpc::frame::VariableHeader::Read {
                            request_id,
                            stream_id,
                            offset,
                            max_entries,
                            ..
                        } => {
                            sleep(Duration::from_millis(40)).await;
                            let total = 8u64;
                            let start = offset.0.min(total);
                            let end = (start + max_entries as u64).min(total);
                            let mut buf = BytesMut::new();
                            for i in start..end {
                                let rec = format!("p-rec-{i}");
                                buf.put_u32(rec.len() as u32);
                                buf.put_u64(1000 + i);
                                buf.put_u32(1);
                                buf.extend_from_slice(rec.as_bytes());
                            }
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::ReadResp {
                                    request_id,
                                    stream_id,
                                    base_offset: offset,
                                    entry_count: (end - start) as u32,
                                    high_watermark: Offset(total),
                                    extent_sealed: false,
                                    is_active_primary: true,
                                },
                                Some(buf.freeze()),
                            );
                            let _ = framed.send(resp).await;
                        }
                        rpc::frame::VariableHeader::SealExtentNodePrepare {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id_from,
                            start_offset,
                        } => {
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeResp {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: extent_id_from,
                                    start_offset,
                                    end_offset: 8,
                                    predecessors: Vec::new(),
                                    first_timestamp_ms: 1000,
                                    max_timestamp_ms: 1007,
                                    producer_state: None,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        rpc::frame::VariableHeader::SealExtentNodeCommit {
                            request_id,
                            stream_id,
                            extent_id,
                            ..
                        } => {
                            let resp = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::SealExtentNodeCommitResp {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    meta.register_node("c002-slow-pri", &slow_pri_addr, 60_000, "", "")
        .await
        .unwrap();
    meta.persist_node_metrics(
        "c002-slow-pri",
        &common::types::NodeMetrics {
            available_memory_bytes: 0,
            total_memory_bytes: 1,
            appends_per_sec: 1_000_000,
            active_extent_count: 10_000,
            bytes_written_per_sec: 1_000_000_000,
        },
    )
    .await
    .unwrap();

    // ── Part 1: RF=2 hedged read with slow Primary + lagging/quarantined Secondary S1 ──
    let (s_rf2, e_rf2) = meta
        .create_stream_with_initial_extent(
            "carbon002-rf2-hedged",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[(slow_pri_addr.clone(), 0), (s1_addr.clone(), 1)],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_rf2, e_rf2).await.unwrap();

    let s1_client = StreamClient::connect(&s1_addr).await.unwrap();
    let _ = s1_client
        .send_frame(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::RegisterExtent {
                request_id: 3001,
                extent_id: e_rf2,
                role: 1,
                start_offset: Offset(0),
                config: common::types::StreamConfig {
                    stream_id: s_rf2,
                    replication_factor: 2,
                    epoch: Epoch(0),
                    storage_class: StorageClass::Memory,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();
    // Replicate only 0..3 to S1 (first unquarantined lagging, then quarantined).
    let mut bp = 0u64;
    for i in 0..3u64 {
        let p = Bytes::from(format!("p-rec-{i}"));
        let len = common::types::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        s1_client
            .send_frame_no_response(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::Forward {
                    stream_id: s_rf2,
                    extent_id: e_rf2,
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos: bp,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(p),
            ))
            .await
            .unwrap();
        bp += len;
    }
    sleep(Duration::from_millis(50)).await;

    let hedged_cluster =
        ClusterClient::new(vec![sm_addr.clone()]).with_hedge_delay(Duration::from_millis(5));

    // Active unquarantined lag: S1 answers empty at offset 3 in <1ms while Primary takes 40ms -> must still get 3..8!
    let rf2_unquarantined = hedged_cluster.read(s_rf2, Offset(3), 5).await.unwrap();
    assert_eq!(rf2_unquarantined.len(), 5);
    for (idx, rec) in rf2_unquarantined.iter().enumerate() {
        assert_eq!(
            rec.payload.as_ref(),
            format!("p-rec-{}", 3 + idx).as_bytes()
        );
    }

    // Now quarantine S1 via gapped Forward(offset=5) and verify full read(0, 8) + tail EOF read(8, 4).
    s1_client
        .send_frame_no_response(rpc::frame::Frame::new(
            rpc::frame::VariableHeader::Forward {
                stream_id: s_rf2,
                extent_id: e_rf2,
                epoch: Epoch(0),
                offset: Offset(5),
                byte_pos: bp,
                offset_span: 1,
                timestamp_ms: 1005,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"gap")),
        ))
        .await
        .unwrap();
    sleep(Duration::from_millis(50)).await;

    let rf2_quarantined = hedged_cluster.read(s_rf2, Offset(0), 8).await.unwrap();
    assert_eq!(rf2_quarantined.len(), 8);
    for (i, rec) in rf2_quarantined.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("p-rec-{i}").as_bytes());
    }
    assert!(
        hedged_cluster
            .read(s_rf2, Offset(8), 4)
            .await
            .unwrap()
            .is_empty()
    );

    // Seal s_rf2 -> E1 becomes Sealed [0, 8); hedged read(0, 8) must still return all 8!
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let _ = sm_client.seal(s_rf2, Epoch(0)).await.unwrap();
    let rf2_sealed = hedged_cluster.read(s_rf2, Offset(0), 8).await.unwrap();
    assert_eq!(rf2_sealed.len(), 8);

    // ── Part 2: RF=3 killed Primary + quarantined S1 (role=1, 0..3) + complete S2 (role=2, 0..8) ──
    let (s_rf3, e_rf3) = meta
        .create_stream_with_initial_extent(
            "carbon002-rf3-killed-primary",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
            0,
            &[
                (slow_pri_addr.clone(), 0),
                (s1_addr.clone(), 1),
                (s2_addr.clone(), 2),
            ],
            Epoch(0),
        )
        .await
        .unwrap();
    meta.mark_extent_primary_ready(s_rf3, e_rf3).await.unwrap();

    let s2_client = StreamClient::connect(&s2_addr).await.unwrap();
    for (role, c) in [(1u8, &s1_client), (2u8, &s2_client)] {
        let resp = c
            .send_frame(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::RegisterExtent {
                    request_id: 3100 + role as u32,
                    extent_id: e_rf3,
                    role,
                    start_offset: Offset(0),
                    config: common::types::StreamConfig {
                        stream_id: s_rf3,
                        replication_factor: 3,
                        epoch: Epoch(0),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::LogAppendTime,
                        policy: ExtentPolicy::default(),
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ))
            .await
            .unwrap();
        assert!(!resp.is_error_response());
    }

    // Seed S1 with 0..3 + quarantine gap; seed S2 with full 0..8.
    let mut bp_rf3 = 0u64;
    for i in 0..8u64 {
        let p = Bytes::from(format!("rf3-rec-{i}"));
        let len = common::types::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        if i < 3 {
            s1_client
                .send_frame_no_response(rpc::frame::Frame::new(
                    rpc::frame::VariableHeader::Forward {
                        stream_id: s_rf3,
                        extent_id: e_rf3,
                        epoch: Epoch(0),
                        offset: Offset(i),
                        byte_pos: bp_rf3,
                        offset_span: 1,
                        timestamp_ms: 1000 + i,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(p.clone()),
                ))
                .await
                .unwrap();
        } else if i == 4 {
            // Quarantine S1 at offset 3.
            s1_client
                .send_frame_no_response(rpc::frame::Frame::new(
                    rpc::frame::VariableHeader::Forward {
                        stream_id: s_rf3,
                        extent_id: e_rf3,
                        epoch: Epoch(0),
                        offset: Offset(4),
                        byte_pos: bp_rf3,
                        offset_span: 1,
                        timestamp_ms: 1004,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(p.clone()),
                ))
                .await
                .unwrap();
        }
        s2_client
            .send_frame_no_response(rpc::frame::Frame::new(
                rpc::frame::VariableHeader::Forward {
                    stream_id: s_rf3,
                    extent_id: e_rf3,
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos: bp_rf3,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(p),
            ))
            .await
            .unwrap();
        bp_rf3 += len;
    }
    sleep(Duration::from_millis(80)).await;

    // Kill Primary -> live_replicas are [S1 (role=1), S2 (role=2)].
    slow_pri_task.abort();
    meta.mark_node_dead("c002-slow-pri").await.unwrap();

    // Test both non-hedged (`hedge_delay = 0`) and hedged (`hedge_delay = 5ms`) while E1 is still Active!
    let no_hedge_cluster =
        ClusterClient::new(vec![sm_addr.clone()]).with_hedge_delay(Duration::ZERO);
    for reader in [&no_hedge_cluster, &hedged_cluster] {
        let active_msgs = reader.read(s_rf3, Offset(0), 8).await.unwrap();
        assert_eq!(active_msgs.len(), 8);
        for (i, rec) in active_msgs.iter().enumerate() {
            assert_eq!(rec.payload.as_ref(), format!("rf3-rec-{i}").as_bytes());
        }
        assert!(reader.read(s_rf3, Offset(8), 4).await.unwrap().is_empty());
    }

    // Seal Epoch(0) via 2 surviving Secondaries -> E1 becomes Sealed [0, 8), E2 opens at Epoch(1) [8, ..).
    let (ep_rf3, _) = sm_client
        .seal(s_rf3, Epoch(0))
        .await
        .expect("RF=3 seal via S1+S2 must resolve committed end_offset=8");
    assert_eq!(ep_rf3, Epoch(1));

    // Append 4 more records 8..12 on Epoch(1), then read all 12 records across E1 + E2!
    for i in 8..12u64 {
        let r = hedged_cluster
            .append(s_rf3, Bytes::from(format!("rf3-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    for reader in [&no_hedge_cluster, &hedged_cluster] {
        let all_msgs = reader.read(s_rf3, Offset(0), 12).await.unwrap();
        assert_eq!(
            all_msgs.len(),
            12,
            "ClusterClient::read must span incomplete S1 -> complete S2 on Sealed E1 and continue into Active E2"
        );
        for (i, rec) in all_msgs.iter().enumerate() {
            assert_eq!(rec.payload.as_ref(), format!("rf3-rec-{i}").as_bytes());
        }
    }

    sm.stop().await;
    en_s1.stop().await;
    en_s2.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn register_extent_rejected_after_concurrent_prepare_succeeds_when_already_ready() {
    // Deterministic regression test for the concurrent seal + RegisterExtent race:
    // 1. Stale-seal path (`ensure_epoch_primary_ready`) when a delayed/redundant
    //    `RegisterExtent(E)` arrives after another SM already marked `E` ready
    //    (`primary_ready = 1`) and a subsequent `SealExtentNodePrepare(E)` fenced
    //    `E` on the EN BEFORE `E -> E+1` commits in MySQL.
    // 2. Winning-seal path (`seal_and_advance_epoch`) under the same window.
    // 3. Direct `seal(E)` on a never-activated (`primary_ready = 0`) epoch whose
    //    replicas have not received `RegisterExtent(E)` yet replaces `E` atomically
    //    via `bump_epoch_if_unready` without poisoning `sealed_epochs`, and
    //    `bump_epoch_if_unready` refuses once `primary_ready = 1`.
    use futures_util::{SinkExt, StreamExt};
    use tokio_util::codec::Framed;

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

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 60_000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(400)).await;

    // Mock EN that simulates the exact race window upon receiving `RegisterExtent`:
    // marks the target extent `primary_ready = 1` (as a concurrent SM would have done)
    // and rejects `RegisterExtent` with `EpochStale: "epoch has already been sealed"`
    // (as an EN fenced by an in-flight Phase 1 `SealExtentNodePrepare` before DB commit
    // of `E -> E+1` would reply).
    let mock_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mock_addr = mock_listener.local_addr().unwrap().to_string();
    let meta_srv = meta.clone();
    let mock_task = tokio::spawn(async move {
        while let Ok((sock, _)) = mock_listener.accept().await {
            let meta_conn = meta_srv.clone();
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, rpc::codec::FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    if let rpc::frame::VariableHeader::RegisterExtent {
                        extent_id, config, ..
                    } = frame.variable_header
                    {
                        meta_conn
                            .mark_extent_primary_ready(config.stream_id, extent_id)
                            .await
                            .unwrap();
                        let resp = rpc::frame::Frame::error_from_request(
                            &frame,
                            common::types::ErrorCode::EpochStale,
                            "epoch has already been sealed",
                            extent_id,
                        );
                        let _ = framed.send(resp).await;
                    }
                }
            });
        }
    });

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

    // ── Part 1: Stale-seal path (`ensure_epoch_primary_ready`) ──
    let (s1, e1, _, _) = cluster
        .create_stream(
            "race-stale-seal-already-ready",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let res1 = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            e1,
            0,
            0,
            0,
            &[(mock_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    assert!(matches!(
        res1,
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch: Epoch(2),
            ..
        }
    ));

    let (ep1, pri1) = sm_client
        .seal(s1, Epoch(1))
        .await
        .expect("stale seal must succeed when epoch is already primary_ready despite sealed-epoch rejection");
    assert_eq!(ep1, Epoch(2));
    assert_eq!(pri1, mock_addr);

    // ── Part 2: Winning-seal path (`seal_and_advance_epoch`) ──
    let (s2, _, _, _) = cluster
        .create_stream(
            "race-winning-seal-already-ready",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    // Register mock EN with high available memory and depress real EN metrics so
    // the allocator picks mock_addr for Epoch(2).
    meta.register_node("mock-sealed-en", &mock_addr, 60_000, "", "")
        .await
        .unwrap();
    meta.persist_node_metrics(
        "mock-sealed-en",
        &common::types::NodeMetrics {
            available_memory_bytes: 100 * 1024 * 1024 * 1024,
            total_memory_bytes: 100 * 1024 * 1024 * 1024,
            appends_per_sec: 0,
            active_extent_count: 0,
            bytes_written_per_sec: 0,
        },
    )
    .await
    .unwrap();
    for node in meta.get_alive_nodes().await.unwrap() {
        if node.node_id != "mock-sealed-en" {
            meta.persist_node_metrics(
                &node.node_id,
                &common::types::NodeMetrics {
                    available_memory_bytes: 0,
                    total_memory_bytes: 1,
                    appends_per_sec: 1_000_000,
                    active_extent_count: 10_000,
                    bytes_written_per_sec: 1_000_000_000,
                },
            )
            .await
            .unwrap();
        }
    }

    let (ep2, pri2) = sm_client
        .seal(s2, Epoch(1))
        .await
        .expect("winning seal must succeed when epoch is already primary_ready despite sealed-epoch rejection");
    assert_eq!(ep2, Epoch(2));
    assert_eq!(pri2, mock_addr);

    // Mark mock-sealed-en dead so Part 3 allocates onto the real EN.
    meta.mark_node_dead("mock-sealed-en").await.unwrap();

    // ── Part 3: Sealing an unready (`primary_ready = 0`) epoch directly does not wedge EN ──
    let (s3, e3, _, en_addr) = cluster
        .create_stream(
            "race-seal-unready-epoch",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster
        .append(s3, Bytes::from_static(b"s3-before-unready"))
        .await
        .unwrap();
    // Create an unready Epoch(2) pointing at `en_addr` WITHOUT registering Epoch(2) on `en`.
    let res3 = meta
        .bump_epoch_and_seal_allocate(
            s3,
            Epoch(1),
            e3,
            1,
            0,
            0,
            &[(en_addr.clone(), 0)],
            &[],
            &common::producer_state::ProducerStateUpdate::Preserve,
        )
        .await
        .unwrap();
    let e3_unready = match res3 {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };

    // Sealing Epoch(2) directly must atomically replace it with Epoch(3) on `en_addr`
    // without sending `SealExtentNodePrepare(2)` (which would return UnknownStream).
    let (ep3, pri3) = sm_client
        .seal(s3, Epoch(2))
        .await
        .expect("direct seal of unready epoch must atomically advance without wedging");
    assert_eq!(ep3, Epoch(3));
    assert_eq!(pri3, en_addr);

    let r_after = cluster
        .append(s3, Bytes::from_static(b"s3-on-epoch-3"))
        .await
        .expect("append on replacement Epoch(3) must succeed");
    assert_eq!(r_after.epoch, Epoch(3));
    assert_eq!(r_after.offset, Offset(1));

    // And `bump_epoch_if_unready` must refuse once the active extent is `primary_ready = 1`.
    let active_e3 = meta.get_active_extent(s3).await.unwrap().unwrap();
    assert!(active_e3.primary_ready);
    let refused = meta
        .bump_epoch_if_unready(
            s3,
            Epoch(3),
            active_e3.extent_id,
            active_e3.start_offset,
            &[(en_addr.clone(), 0)],
        )
        .await
        .unwrap();
    assert!(matches!(
        refused,
        stream_manager::metadata::EpochSealResult::ExtentAlreadyReady
    ));
    let _ = e3_unready;

    mock_task.abort();
    sm.stop().await;
    en.stop().await;
}
