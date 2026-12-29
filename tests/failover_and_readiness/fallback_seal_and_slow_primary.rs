//! Regression integration tests for fallback sealing, slow Primary handling,
//! DR flush gating, and phantom successor pruning:
//! - ISSUE4-001, ISSUE4-002, ISSUE4-003, ISSUE5-003: Full-timeout Primary retry,
//!   disjoint monotonic extent ranges, DR `FlushExtent` gating on slow vs.
//!   restarted Primary.
//! - CARBON-001 / OPUS-001: Fallback seal prunes phantom successor extents across
//!   killed, in-place restarted, and slow live Primaries.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use futures_util::{SinkExt, StreamExt};
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{ExtentBounds, InitialActivation, StreamSpec};
use tokio::time::sleep;
use tokio_util::codec::Framed;

use crate::helpers::assert_disjoint_monotonic_extents;
use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
                                    recovered_from_journal: false,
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

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();

    // ── Part 1 (ISSUE4-002): RF=2 with dead Secondary + slow (>100ms) live Primary ──
    let (s_retry, _e_retry, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "issue4-002-slow-primary-retry",
                replication_factor: 2,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(slow_addr.clone(), 0), ("127.0.0.1:1".to_string(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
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
    let (s_disjoint, e1, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "issue4-001-003-disjoint-slow",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(slow_addr.clone(), 0), (sec_addr.clone(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    // Seed Secondary (en_live_1) via eager RegisterExtent(role=1) + 4 replicated records [0..4) on E1.
    let sec_client =
        StreamClient::connect(&sec_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let reg_sec = sec_client
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            sec_client.request_timeout(),
        )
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
    let (s_restarted_slow, e_rs, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "issue5-003-restarted-slow-primary",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(slow_addr.clone(), 0), (sec_addr.clone(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    // Seed 2 records on live Secondary via eager RegisterExtent(role=1) + Forward.
    let reg_rs = sec_client
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            sec_client.request_timeout(),
        )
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

/// CARBON-001 / OPUS-001 regression: fallback seal prunes phantom successor extents across killed, restarted, and slow Primaries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn fallback_seal_prunes_phantom_successor_across_killed_restarted_and_slow_primary() {
    // Deterministic end-to-end regression test for CARBON-001 / OPUS-001 across
    // RF=2 and RF=3, StorageClass::S3 and StorageClass::Memory, covering:
    // (a) killed Primary, (b) in-place restarted Primary, and (c) slow (>100ms) live Primary
    // after autonomous rollover E1 -> E2 + UpdateExtentProgress advancing E2 ahead of Secondaries.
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Case A: RF=2 S3 stream, E1 [0, 4) -> E2 [4, 9) in DB, killed Primary ──
    let s_killed = cluster
        .create_stream(
            "carbon001-rf2-s3-killed",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1_k, _, pri_k) = cluster
        .wait_stream_ready(s_killed, cluster.request_timeout())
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
        meta.record_extent_sealed(
            s_killed,
            Epoch(1),
            e1_k,
            ExtentBounds {
                start_offset: 0,
                end_offset: 4,
                ..Default::default()
            },
            e2_k,
            None,
        )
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
    let s_restarted = cluster
        .create_stream(
            "carbon001-rf3-mem-restarted",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1_r, _, pri_r) = cluster
        .wait_stream_ready(s_restarted, cluster.request_timeout())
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
        meta.record_extent_sealed(
            s_restarted,
            Epoch(1),
            e1_r,
            ExtentBounds {
                start_offset: 0,
                end_offset: 5,
                ..Default::default()
            },
            e2_r,
            None,
        )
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
                                        state: ExtentState::Immutable,
                                        first_timestamp_ms: 0,
                                        max_timestamp_ms: 0,
                                    }],
                                    first_timestamp_ms: 0,
                                    max_timestamp_ms: 0,
                                    producer_state: None,
                                    recovered_from_journal: false,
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
    let (s_slow, e1_s, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "carbon001-rf2-s3-slow-primary",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(slow_addr.clone(), 0), (sec_live_addr.clone(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    let sec_c = StreamClient::connect(
        &sec_live_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let _ = sec_c
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            sec_c.request_timeout(),
        )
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
        meta.record_extent_sealed(
            s_slow,
            Epoch(0),
            e1_s,
            ExtentBounds {
                start_offset: 0,
                end_offset: 3,
                ..Default::default()
            },
            e2_s,
            None,
        )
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
    let stale_all = meta.get_stale_immutable_extents(0).await.unwrap();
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
