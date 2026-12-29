//! Regression integration tests for proactive failover and Primary restart recovery:
//! - ISSUE-007: Proactive failover retries on subsequent heartbeat-checker ticks
//!   after a transient failure without requiring another node-state transition,
//!   and explicit `Disconnect` triggers proactive failover automatically.
//! - ISSUE3-001, ISSUE3-002, ISSUE3-004: In-place Primary restart on the same
//!   `(port, node_id)` preserves all acknowledged writes across client seal and
//!   heartbeat-checker incarnation mismatch, and blackholed Primary seals fast.

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{InitialActivation, StreamSpec};
use tokio::time::sleep;

use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn proactive_failover_retries_and_handles_explicit_disconnect() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 300,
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Part A: Transient failover failure retries on later ticks without new node transition ──
    let stream_a = cluster
        .create_stream(
            "issue007-retry",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep_a, primary_a) = cluster
        .wait_stream_ready(stream_a, cluster.request_timeout())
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
    // Give StreamController multiple ticks to attempt failover and fail due to only 1 alive node.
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
            let exts = sm_client
                .describe_stream(stream_a, 0, sm_client.request_timeout())
                .await
                .unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Mutable)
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

    let stream_b = cluster
        .create_stream(
            "issue007-disconnect",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, primary_b) = cluster
        .wait_stream_ready(stream_b, cluster.request_timeout())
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
            let exts = sm_client
                .describe_stream(stream_b, 0, sm_client.request_timeout())
                .await
                .unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Mutable)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
        controller_interval_ms: 400,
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Part 1: RF=2 Memory stream + autonomous rollover + in-place Primary restart + client seal ──
    let small_policy = ExtentPolicy {
        cache: 8,
        min_capacity: 1024,
        max_capacity: 1024,
        scale_factor: 1,
        enable_extent_pool: false,
    };
    let s_mem = cluster
        .create_stream(
            "issue3-001-mem-client",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            small_policy,
        )
        .await
        .unwrap();
    let (_, _, primary_mem) = cluster
        .wait_stream_ready(s_mem, cluster.request_timeout())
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
    let s_hb = cluster
        .create_stream(
            "issue3-001-s3-hb",
            3,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, primary_hb) = cluster
        .wait_stream_ready(s_hb, cluster.request_timeout())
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

    // Without any client seal, StreamController must see incarnation mismatch and advance s_hb!
    let hb_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut hb_recovered = false;
    while tokio::time::Instant::now() < hb_deadline {
        if meta.get_stream_epoch(s_hb).await.unwrap().0 >= 2 {
            let exts = sm_client
                .describe_stream(s_hb, 0, sm_client.request_timeout())
                .await
                .unwrap();
            if exts
                .iter()
                .any(|e| e.epoch.0 >= 2 && e.state == ExtentState::Mutable)
            {
                hb_recovered = true;
                break;
            }
        }
        sleep(Duration::from_millis(150)).await;
    }
    assert!(
        hb_recovered,
        "StreamController must proactively fail over s_hb after in-place Primary restart via incarnation_id"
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

    // Create an RF=2 stream atomically Ready pointing Primary at blackhole_addr and Secondary at a live EN.
    let live_en_addr = en_slots[0].2.as_ref().unwrap().addr().to_string();
    let (s_bh, e_bh, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "issue3-004-blackhole",
                replication_factor: 2,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(blackhole_addr.clone(), 0), (live_en_addr.clone(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    // Under Pillar 2 (eager replica registration), Secondary holds live RAM state
    // established via RegisterExtent(role=1) when the epoch became active.
    let live_sec_client = StreamClient::connect(
        &live_en_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let bh_reg = live_sec_client
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            live_sec_client.request_timeout(),
        )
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
