//! Integration tests for `SIGTERM` self-isolation, graceful shutdown S3 flush
//! durability (including C1, R2-2, R2-5, N=2/RF=2 restarts, and SM-unreachable uploads).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::producer_state::ProducerStateUpdate;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use extent_node::s3::S3Client;
use rpc::frame::{Frame, VariableHeader};
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{InitialActivation, SealedEpochData};
use tokio::time::sleep;

use crate::helpers::{
    ensure_s3_bucket, make_en_cfg, s3_test_config, send_raw_frame, wait_counter_at_least,
    wait_extent_flushed, wait_nodes_registered,
};
use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn extent_node_sigterm_self_isolation_rf2_rf1_and_timeout_zero_fallback() {
    support::init_logging("warn");

    // Disable background periodic controller ticks (60s) to prove `ExtentNode::stop()`
    // itself drives immediate 1-RTT self-isolation before stopping TCP ingress.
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
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-1", 5000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-2", 5000, Some(&s3))).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "sig-en-3", 5000, Some(&s3))).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = Arc::new(ClusterClient::connect(&sm_addr).await.unwrap());
    let s_rf2 = cluster
        .create_stream(
            "sigterm-rf2",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, primary_addr) = cluster
        .wait_stream_ready(s_rf2, cluster.request_timeout())
        .await
        .unwrap();
    let mut s_rf1_on_primary = None;
    for i in 0..8 {
        let sid = cluster
            .create_stream(
                &format!("sigterm-rf1-{i}"),
                1,
                StorageClass::S3,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, p_addr) = cluster
            .wait_stream_ready(sid, cluster.request_timeout())
            .await
            .unwrap();
        if p_addr == primary_addr {
            s_rf1_on_primary = Some(sid);
            break;
        }
    }
    let s_rf1 = s_rf1_on_primary.expect("expected at least one RF=1 stream on primary_addr");

    for i in 0..15u64 {
        cluster
            .append(s_rf2, Bytes::from(format!("rf2-pre-{i}")))
            .await
            .unwrap();
        cluster
            .append(s_rf1, Bytes::from(format!("rf1-pre-{i}")))
            .await
            .unwrap();
    }

    let mut nodes = vec![en1, en2, en3];
    let idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let primary_en = nodes.remove(idx);

    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_written = Arc::new(AtomicU64::new(15));
    let wc = Arc::clone(&cluster);
    let ws = Arc::clone(&stop_flag);
    let wt = Arc::clone(&total_written);
    let writer = tokio::spawn(async move {
        let mut seq = 15u64;
        while !ws.load(Ordering::Relaxed) {
            let res = wc
                .append(s_rf2, Bytes::from(format!("live-{seq}")))
                .await
                .unwrap_or_else(|e| panic!("append failed during SIGTERM stop at {seq}: {e}"));
            assert_eq!(res.offset, Offset(seq));
            seq += 1;
            wt.store(seq, Ordering::Release);
            sleep(Duration::from_millis(3)).await;
        }
    });

    wait_counter_at_least(&total_written, 18, Duration::from_secs(5)).await;
    primary_en.stop().await;
    let after_stop = total_written.load(Ordering::Acquire);
    wait_counter_at_least(&total_written, after_stop + 5, Duration::from_secs(5)).await;

    stop_flag.store(true, Ordering::Release);
    writer.await.unwrap();

    // Verify RF=2 and RF=1 both moved off primary_addr and flushed extent 1 to S3.
    for sid in [s_rf2, s_rf1] {
        let extents = sm_client
            .describe_stream(sid, 0, sm_client.request_timeout())
            .await
            .unwrap();
        let active = extents
            .iter()
            .find(|e| e.state == ExtentState::Mutable)
            .expect("active extent after SIGTERM stop");
        assert!(active.epoch.0 >= 2);
        assert!(active.replicas.iter().all(|r| r.node_addr != primary_addr));
        let ext1 = extents
            .iter()
            .find(|e| e.extent_id == 1)
            .expect("initial extent 1");
        assert_eq!(
            ext1.state,
            ExtentState::Flushed,
            "SIGTERM self-isolated primary must flush sealed extent for stream {sid} to S3"
        );
    }

    let rf2_count = total_written.load(Ordering::Acquire);
    let rf2_recs = cluster
        .read(s_rf2, Offset(0), rf2_count as u16)
        .await
        .unwrap();
    assert_eq!(rf2_recs.len() as u64, rf2_count);

    let rf1_recs = cluster.read(s_rf1, Offset(0), 20).await.unwrap();
    assert_eq!(rf1_recs.len(), 15);
    for (i, rec) in rf1_recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("rf1-pre-{i}")));
    }

    // Verify `shutdown_isolate_timeout_secs = 0` still flushes standalone RF=1 via CARBON-004.
    let mut cfg0 = make_en_cfg(&sm_addr, "sig-en-zero", 5000, Some(&s3));
    cfg0.shutdown_isolate_timeout_secs = 0;
    let en_zero = ExtentNode::start(cfg0).await;
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let mut s_zero = None;
    for i in 0..10 {
        let sid = cluster
            .create_stream(
                &format!("sigterm-zero-{i}"),
                1,
                StorageClass::S3,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, p_addr) = cluster
            .wait_stream_ready(sid, cluster.request_timeout())
            .await
            .unwrap();
        if p_addr == en_zero.addr().to_string() {
            s_zero = Some(sid);
            break;
        }
    }
    if let Some(sid) = s_zero {
        for i in 0..8u64 {
            cluster
                .append(sid, Bytes::from(format!("zero-rec-{i}")))
                .await
                .unwrap();
        }
        en_zero.stop().await;
        wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;
        let recs = cluster.read(sid, Offset(0), 8).await.unwrap();
        assert_eq!(recs.len(), 8);
    } else {
        en_zero.stop().await;
    }

    for n in nodes {
        n.stop().await;
    }
    sm.stop().await;
}

/// C1 regression: RF=1 `SIGTERM` shutdown promotes `FLAG_SEAL_FLUSH_PENDING` when Phase 2 Commit never arrives, preserving all S3 data.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn rf1_sigterm_when_phase2_never_arrives_preserves_all_s3_data() {
    support::init_logging("warn");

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
    let s3 = s3_test_config();
    ensure_s3_bucket(&make_en_cfg(&sm_addr, "probe", 5000, Some(&s3))).await;

    // Disable `isolate_self` on en1 so our manually injected Phase 1 Prepare (with NO
    // Phase 2 Commit!) exercises the exact C1 post-ingress RF=1 promotion safety net.
    let mut cfg1 = make_en_cfg(&sm_addr, "c1-en-1", 5000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 0;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "c1-en-2", 5000, Some(&s3))).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let mut target_sid = None;
    for i in 0..8 {
        let sid = cluster
            .create_stream(
                &format!("c1-rf1-{i}"),
                1,
                StorageClass::S3,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, p_addr) = cluster
            .wait_stream_ready(sid, cluster.request_timeout())
            .await
            .unwrap();
        if p_addr == en1.addr().to_string() {
            target_sid = Some(sid);
            break;
        }
    }
    let sid = target_sid.expect("expected an RF=1 stream placed on c1-en-1");
    for i in 0..10u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("c1-record-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Directly send Phase 1 `SealExtentNodePrepare` to en1 WITHOUT sending Phase 2
    // `SealExtentNodeCommit`. This leaves `epoch = 1` fenced (`is_epoch_sealed == true`)
    // and extent 1 marked `FLAG_SEAL_FLUSH_PENDING` (NOT `FLAG_FLUSH_AUTHORIZED`).
    let prep = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 99,
            stream_id: sid,
            epoch: Epoch(1),
            extent_id_from: ExtentId(1),
            start_offset: 0,
        },
        None,
    );
    let resp = send_raw_frame(&en1.addr().to_string(), prep).await;
    assert!(!resp.is_error_response());

    // Stop en1 now — Phase 2 never arrived! C1 fix MUST promote FLAG_SEAL_FLUSH_PENDING
    // to FLAG_FLUSH_AUTHORIZED, deliver UpdateExtentSealed + S3 upload + UpdateExtentFlushed,
    // and preserve all 10 ACKed records in S3.
    en1.stop().await;

    wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;

    // All 10 records MUST be readable via stateless S3 cold read on surviving en2.
    let recs = cluster.read(sid, Offset(0), 10).await.unwrap();
    assert_eq!(recs.len(), 10);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("c1-record-{i}")));
    }

    en2.stop().await;
    sm.stop().await;
}

/// R2-2 & R2-5 regression: older RF=1 epoch still flushes on stop after Epoch(2) registration, and concurrent isolations never wedge degraded RF=5 streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn older_rf1_epoch_flushes_on_stop_after_e2_registered_and_concurrent_isolation() {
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

    // ── Part A (R2-2): RF=1 S3 stream at Epoch(1) sealed by Phase 1 only (no Phase 2),
    //    then Epoch(2) registered on the SAME node A; stopping node A MUST still flush E1!
    let mut cfg1 = make_en_cfg(&sm_addr, "r2-en-1", 5000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 0;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-2", 5000, Some(&s3))).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let mut target_sid = None;
    for i in 0..8 {
        let sid = cluster
            .create_stream(
                &format!("r2-2-rf1-{i}"),
                1,
                StorageClass::S3,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, p_addr) = cluster
            .wait_stream_ready(sid, cluster.request_timeout())
            .await
            .unwrap();
        if p_addr == en1.addr().to_string() {
            target_sid = Some(sid);
            break;
        }
    }
    let sid = target_sid.expect("expected an RF=1 stream placed on r2-en-1");
    for i in 0..6u64 {
        cluster
            .append(sid, Bytes::from(format!("r2-2-e1-{i}")))
            .await
            .unwrap();
    }

    let en1_addr = en1.addr().to_string();
    // Phase 1 Prepare on E1 (no Phase 2 Commit!).
    let prep = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 501,
            stream_id: sid,
            epoch: Epoch(1),
            extent_id_from: ExtentId(1),
            start_offset: 0,
        },
        None,
    );
    let resp = send_raw_frame(&en1_addr, prep).await;
    assert!(!resp.is_error_response());

    // Advance metadata to Epoch(2) on the SAME node `en1_addr`, and register E2 on en1
    // (replacing stream.epoch() and ReplicaInfo on en1 while E1 remains FLAG_SEAL_FLUSH_PENDING).
    let (seal_res, _) = meta
        .bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            &SealedEpochData {
                extent_id: ExtentId(1),
                end_offset: 6,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Preserve,
            },
            &[(en1_addr.clone(), 0)],
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    let new_eid = match seal_res {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    let reg_e2 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 502,
            extent_id: new_eid,
            role: 0,
            start_offset: Offset(6),
            config: common::types::StreamConfig {
                stream_id: sid,
                replication_factor: 1,
                epoch: Epoch(2),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let reg_resp = send_raw_frame(&en1_addr, reg_e2).await;
    assert!(!reg_resp.is_error_response());

    // Stop en1 now — E1's Phase 2 Commit NEVER arrived and E2 is now current on en1!
    en1.stop().await;

    // E1 MUST still be promoted, uploaded to S3, marked Flushed, and readable via en2!
    wait_extent_flushed(&sm_client, sid, 1, Duration::from_secs(10)).await;
    let recs = cluster.read(sid, Offset(0), 6).await.unwrap();
    assert_eq!(recs.len(), 6);
    for (i, rec) in recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("r2-2-e1-{i}")));
    }

    // ── Part B (R2-5): Concurrent isolations on a 4-node cluster with degraded RF=5
    //    (3 replicas, quorum = 3) MUST NOT wedge the stream unwritable!
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-3", 5000, None)).await;
    let en4 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-4", 5000, None)).await;
    let en5 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-5", 5000, None)).await;
    let en6 = ExtentNode::start(make_en_cfg(&sm_addr, "r2-en-6", 5000, None)).await;
    wait_nodes_registered(&sm_client, 5, Duration::from_secs(5)).await;

    let sid5 = cluster
        .create_stream(
            "r2-5-rf5",
            5,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    cluster.append(sid5, Bytes::from("rf5-0")).await.unwrap();

    // Stop 1 node -> 4 Alive nodes remain; isolate 2 nodes concurrently!
    en6.stop().await;
    let c_a = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let c_b = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let (res_a, res_b) = tokio::join!(
        c_a.isolate_node("r2-en-2", common::types::IsolateMode::Planned),
        c_b.isolate_node("r2-en-3", common::types::IsolateMode::Planned)
    );
    assert!(res_a.is_ok(), "first concurrent isolate failed: {res_a:?}");
    assert!(res_b.is_ok(), "second concurrent isolate failed: {res_b:?}");

    // Even after concurrent isolations reduced Alive nodes from 4 -> 2 (< quorum 3),
    // the RF=5 stream MUST remain writable (not wedged by a fenced Phase 1)!
    let r = cluster
        .append(sid5, Bytes::from("rf5-after-race"))
        .await
        .unwrap();
    assert_eq!(r.offset, Offset(1));

    let _ = sm_client.unisolate_node("r2-en-2").await;
    let _ = sm_client.unisolate_node("r2-en-3").await;
    en2.stop().await;
    en3.stop().await;
    en4.stop().await;
    en5.stop().await;
    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn n2_rf2_sigterm_seals_and_flushes_to_s3_and_reopens_cleanly_on_restart() {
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

    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-1", 1000, Some(&s3))).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-2", 1000, Some(&s3))).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid = cluster
        .create_stream(
            "n2-rf2-stream",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (eid, ep, primary_addr) = cluster
        .wait_stream_ready(sid, cluster.request_timeout())
        .await
        .unwrap();
    assert_eq!(ep, Epoch(1));
    assert_eq!(eid, ExtentId(1));

    for i in 0..15u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("n2-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Stop the Primary on an N=2, RF=2 cluster (only 1 Alive peer remains < quorum 2).
    // SIGTERM MUST seal extent 1 at quorum-committed offset 15 (`SealedOnly`), upload
    // to S3, and record `Flushed` BEFORE exiting — avoiding Secondary-only fallback!
    let mut nodes = vec![en1, en2];
    let p_idx = nodes
        .iter()
        .position(|n| n.addr().to_string() == primary_addr)
        .unwrap();
    let primary_en = nodes.remove(p_idx);
    let secondary_en = nodes.remove(0);

    primary_en.stop().await;

    // Immediately verify extent 1 is Flushed in MySQL at exact [0, 15) and readable from S3.
    let exts = sm_client
        .describe_stream(sid, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(exts.len(), 1);
    assert_eq!(exts[0].extent_id, 1);
    assert_eq!(exts[0].state, ExtentState::Flushed);
    assert_eq!(exts[0].start_offset, 0);
    assert_eq!(exts[0].end_offset, 15);
    assert!(exts[0].s3_key.is_some());

    let pre_recs = cluster.read(sid, Offset(0), 15).await.unwrap();
    assert_eq!(pre_recs.len(), 15);
    for (i, rec) in pre_recs.iter().enumerate() {
        assert_eq!(rec.payload, Bytes::from(format!("n2-rec-{i}")));
    }

    // Also stop the Secondary (simulating full 2-node restart with zero RAM copies left)
    // and start 2 fresh nodes: SM MUST reopen Epoch(2) directly from Flushed metadata!
    secondary_en.stop().await;
    let en1_new = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-1", 1000, Some(&s3))).await;
    let en2_new = ExtentNode::start(make_en_cfg(&sm_addr, "n2-en-2", 1000, Some(&s3))).await;
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    // Poll until StreamController proactively reopens Epoch(2) as Active at start_offset=15.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let cur = sm_client
            .describe_stream(sid, 1, sm_client.request_timeout())
            .await
            .unwrap();
        if let Some(top) = cur.first()
            && top.state == ExtentState::Mutable
            && top.epoch.0 >= 2
            && top.start_offset == 15
            && top.replicas.len() == 2
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "StreamController did not proactively reopen SealedOnly stream: {cur:?}"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // Resume writes and verify all 20 records (15 from S3 + 5 new in RAM) read back intact.
    for i in 15..20u64 {
        let r = cluster
            .append(sid, Bytes::from(format!("n2-rec-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let all_recs = cluster.read(sid, Offset(0), 20).await.unwrap();
    assert_eq!(all_recs.len(), 20);
    for (i, rec) in all_recs.iter().enumerate() {
        assert_eq!(rec.offset, Offset(i as u64));
        assert_eq!(rec.payload, Bytes::from(format!("n2-rec-{i}")));
    }

    en1_new.stop().await;
    en2_new.stop().await;
    sm.stop().await;
}

/// Local `SIGTERM` durability fallbacks must upload canonical `.dat` objects to S3
/// for both standalone `RF = 1` and quorum-bounded `N = 2, RF = 2` S3 Primaries
/// even when Stream Manager is completely unreachable during `ExtentNode::stop()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn shutdown_uploads_s3_extents_when_sm_unreachable() {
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
    let s3 = s3_test_config();
    let probe_cfg = make_en_cfg(&sm_addr, "sm-down-probe", 1000, Some(&s3));
    ensure_s3_bucket(&probe_cfg).await;
    let s3_client = S3Client::new(&probe_cfg.object_storage).await.unwrap();

    let mut cfg1 = make_en_cfg(&sm_addr, "sm-down-en-1", 1000, Some(&s3));
    cfg1.shutdown_isolate_timeout_secs = 1;
    let mut cfg2 = make_en_cfg(&sm_addr, "sm-down-en-2", 1000, Some(&s3));
    cfg2.shutdown_isolate_timeout_secs = 1;
    let en1 = ExtentNode::start(cfg1).await;
    let en2 = ExtentNode::start(cfg2).await;
    let en1_addr = en1.addr().to_string();

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 2, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid_rf1 = cluster
        .create_stream(
            "sm-down-rf1",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_rf1) = cluster
        .wait_stream_ready(sid_rf1, cluster.request_timeout())
        .await
        .unwrap();
    let sid_rf2 = cluster
        .create_stream(
            "sm-down-rf2",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_rf2) = cluster
        .wait_stream_ready(sid_rf2, cluster.request_timeout())
        .await
        .unwrap();

    for i in 0..8u64 {
        cluster
            .append(sid_rf1, Bytes::from(format!("rf1-msg-{i}")))
            .await
            .unwrap();
        cluster
            .append(sid_rf2, Bytes::from(format!("rf2-msg-{i}")))
            .await
            .unwrap();
    }

    // Stop Stream Manager BEFORE stopping the ExtentNodes so `isolate_self` and
    // `UpdateExtentSealed` ACKs are completely unreachable during shutdown.
    sm.stop().await;

    // Stop whichever node(s) own Primary for rf1 / rf2.
    let (first_en, second_en) = if pri_rf2 == en1_addr {
        (en1, en2)
    } else {
        (en2, en1)
    };
    let _ = pri_rf1;
    first_en.stop().await;
    second_en.stop().await;

    // Both canonical S3 objects MUST exist in Silo despite SM being down!
    let key_rf1 = format!("{}/data/{}/0_8.dat", s3.1, sid_rf1.0);
    let key_rf2 = format!("{}/data/{}/0_8.dat", s3.1, sid_rf2.0);
    assert!(
        s3_client.exists(&key_rf1).await,
        "RF=1 S3 extent {key_rf1} was not uploaded when SM was unreachable during SIGTERM"
    );
    assert!(
        s3_client.exists(&key_rf2).await,
        "N=2/RF=2 S3 extent {key_rf2} was not uploaded when SM was unreachable during SIGTERM"
    );
}
