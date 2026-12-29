//! Regression integration tests for read consistency, Phase 2 commit retry,
//! and hedged/failover reads across lagging or quarantined secondaries:
//! - ISSUE5-001: Clamped reads on lowered extents before Phase 2 commit delivery,
//!   and heartbeat-checker retry of pending `SealExtentNodeCommit`.
//! - CARBON-002: `ClusterClient::read` skips quarantined and lagging secondaries
//!   across RF=2 (hedged) and RF=3 (killed Primary + incomplete S1 + complete S2).

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, Offset, StorageClass};
use extent_node::ExtentNode;
use futures_util::{SinkExt, StreamExt};
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{InitialActivation, SealedEpochData, StreamSpec};
use tokio::time::sleep;
use tokio_util::codec::Framed;

use crate::support;

/// ISSUE5-001 regression: `ClusterClient::read` clamps lowered extents before Phase 2 Commit and StreamController retries pending commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn clamped_reads_and_retried_phase2_commit() {
    // End-to-end regression test for ISSUE5-001:
    // 1. Old Primary EN1 holds unacknowledged tail records 4..10 on E1 [0, 10)
    //    (Phase 2 Commit not yet delivered); DB lowered E1 to [0, 4) with
    //    commit_pending=1 and created E2 [4, ..) on EN2 at epoch 1 containing
    //    acknowledged records "new-4".."new-9".
    // 2. ClusterClient::read(0, 10) MUST clamp E1's read to metadata end_offset=4
    //    and return ["old-0".."old-3", "new-4".."new-9"] (never "old-4".."old-9").
    // 3. StreamController retries pending Phase 2 SealExtentNodeCommit(E1, 4)
    //    to EN1, clears commit_pending=0, and lowers EN1's local E1 seal limit to 4.
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000, // paused during Part 1 read-clamp check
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
    let stream_id = cluster
        .create_stream(
            "issue5-001-e2e",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, primary_addr) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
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
    let (res, _) = meta
        .bump_epoch_and_seal_allocate(
            stream_id,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 4,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(other_addr.clone(), 0)],
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    let e2 = match res {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    // Register E2 directly on `other_addr` (epoch 2 is already atomically Ready,
    // simulating an SM that succeeded in RegisterExtent + Ready but crashed BEFORE
    // delivering Phase 2 Commit to `primary_addr`).
    let other_client = StreamClient::connect(
        &other_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let reg_resp = other_client
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            other_client.request_timeout(),
        )
        .await
        .unwrap();
    assert!(!reg_resp.is_error_response());

    // Confirm old Primary STILL holds discarded records 4..10 in memory before Phase 2 Commit!
    // Also send a late SealExtentNodePrepare so old Primary seals E1 locally at 10
    // (the exact ISSUE5-001 state before Phase 2 Commit arrives and lowers it to 4).
    let old_primary_client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let _ = old_primary_client
        .send_frame(
            rpc::frame::Frame::new(
                rpc::frame::VariableHeader::SealExtentNodePrepare {
                    request_id: 98,
                    stream_id,
                    epoch: Epoch(1),
                    extent_id_from: e1,
                    start_offset: 0,
                },
                None,
            ),
            old_primary_client.request_timeout(),
        )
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

    // Stop the old SM (releasing leadership) and start a replacement SM with
    // fast ticks (`reconcile_on_startup` + leader tick) to retry pending Phase 2
    // Commit against old Primary!
    sm.stop().await;
    let sm2 = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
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
    en1.stop().await;
    en2.stop().await;
}

/// CARBON-002 regression: `ClusterClient::read` skips quarantined and lagging Secondaries across RF=2 and RF=3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cluster_read_skips_quarantined_and_lagging_secondaries_rf2_and_rf3() {
    // End-to-end regression test for CARBON-002:
    // 1. RF=2 hedged read (`hedge_delay = 5ms`): slow Primary (`40ms` read delay) holds
    //    records 0..8 while Secondary S1 holds only 0..3 (both unquarantined-lagging and
    //    quarantined). ClusterClient::read(0, 8) on Active and Sealed extents must return
    //    all 8 records without early termination, and read(8, 4) returns empty cleanly.
    // 2. RF=3 killed Primary + quarantined S1 (role=1, holds 0..3) + complete S2 (role=2,
    //    holds 0..8): ClusterClient::read must seamlessly fall over from S1 to S2 on both
    //    Active E1 [0..8) and Sealed E1 [0..8) + Active E2 [8..12), returning all 12 records.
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
    let (s_rf2, e_rf2, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "carbon002-rf2-hedged",
                replication_factor: 2,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(slow_pri_addr.clone(), 0), (s1_addr.clone(), 1)],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    let s1_client =
        StreamClient::connect(&s1_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let _ = s1_client
        .send_frame(
            rpc::frame::Frame::new(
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
            ),
            s1_client.request_timeout(),
        )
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let _ = sm_client.seal(s_rf2, Epoch(0)).await.unwrap();
    let rf2_sealed = hedged_cluster.read(s_rf2, Offset(0), 8).await.unwrap();
    assert_eq!(rf2_sealed.len(), 8);

    // ── Part 2: RF=3 killed Primary + quarantined S1 (role=1, 0..3) + complete S2 (role=2, 0..8) ──
    let (s_rf3, e_rf3, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "carbon002-rf3-killed-primary",
                replication_factor: 3,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                (slow_pri_addr.clone(), 0),
                (s1_addr.clone(), 1),
                (s2_addr.clone(), 2),
            ],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    let s2_client =
        StreamClient::connect(&s2_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    for (role, c) in [(1u8, &s1_client), (2u8, &s2_client)] {
        let resp = c
            .send_frame(
                rpc::frame::Frame::new(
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
                ),
                c.request_timeout(),
            )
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
