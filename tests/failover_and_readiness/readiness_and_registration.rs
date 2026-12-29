//! Regression integration tests for epoch readiness and `RegisterExtent` races:
//! - ISSUE-003: Unready successor extents (`primary_ready = 0`) are hidden from
//!   `DescribeStream` / `DescribeExtent` / `Seek`, stale-seal retries refuse to
//!   publish unregistered routes and idempotently drive registration when the
//!   Primary is reachable, and restarting SM repairs unready successors on boot.
//! - OPEN-004: Concurrent seals & stale retries always pair epoch with its own Primary.
//! - Concurrent seal + `RegisterExtent` race when already `primary_ready = 1`,
//!   and direct `seal(E)` on an unready epoch via `bump_epoch_if_unready`.

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use futures_util::{SinkExt, StreamExt};
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{InitialActivation, SealedEpochData};
use tokio::time::sleep;
use tokio_util::codec::Framed;

use crate::support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn unready_successor_hidden_until_registered_and_recovered() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000, // disable background ticks during deterministic checks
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Case 1: Unreachable Primary leaves successor unready & hidden ──
    let s1 = cluster
        .create_stream(
            "issue003-unreachable",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, ep1, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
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
    let (res1, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 3,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[("127.0.0.1:1".to_string(), 0)],
            InitialActivation::Pending,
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
    let visible = sm_client
        .describe_stream(s1, 0, sm_client.request_timeout())
        .await
        .unwrap();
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
    let s2 = cluster
        .create_stream(
            "issue003-retry-repair",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e2, _, _) = cluster
        .wait_stream_ready(s2, cluster.request_timeout())
        .await
        .unwrap();
    for i in 0..2u64 {
        cluster
            .append(s2, Bytes::from(format!("s2-rec-{i}")))
            .await
            .unwrap();
    }

    let en2_addr = en2.addr().to_string();
    let (res2, _) = meta
        .bump_epoch_and_seal_allocate(
            s2,
            Epoch(1),
            &SealedEpochData {
                extent_id: e2,
                end_offset: 2,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en2_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let new_e2 = match res2 {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };

    // Hidden before repair.
    let before = sm_client
        .describe_stream(s2, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert!(before.iter().all(|e| e.extent_id != new_e2.0));

    // Stale-seal retry drives idempotent RegisterExtent and flips primary_ready=1.
    let (repaired_ep, repaired_primary) = sm_client
        .seal(s2, Epoch(1))
        .await
        .expect("stale-seal retry must repair reachable Primary");
    assert_eq!(repaired_ep, Epoch(2));
    assert_eq!(repaired_primary, en2_addr);

    // Now visible and writable.
    let after = sm_client
        .describe_stream(s2, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert!(
        after
            .iter()
            .any(|e| e.extent_id == new_e2.0 && e.state == ExtentState::Mutable),
        "DescribeStream must expose successor after readiness confirmation: {after:?}"
    );
    let append_res = cluster
        .append(s2, Bytes::from_static(b"after-retry-repair"))
        .await
        .expect("append to repaired epoch must succeed");
    assert_eq!(append_res.epoch, Epoch(2));
    assert_eq!(append_res.offset, Offset(2));

    // ── Case 3: Restarted SM repairs unready successor during reconcile_on_startup ──
    let s3 = cluster
        .create_stream(
            "issue003-restart-repair",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e3, _, _) = cluster
        .wait_stream_ready(s3, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(s3, Bytes::from_static(b"s3-rec-0"))
        .await
        .unwrap();

    let (res3, _) = meta
        .bump_epoch_and_seal_allocate(
            s3,
            Epoch(1),
            &SealedEpochData {
                extent_id: e3,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en2_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let new_e3 = match res3 {
        stream_manager::metadata::EpochSealResult::Sealed { new_extent_id, .. } => new_extent_id,
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert!(
        sm_client
            .describe_stream(s3, 0, sm_client.request_timeout())
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != new_e3.0)
    );

    // Stop the old SM (releasing leadership) and start a restarted SM instance —
    // its leader startup reconcile_on_startup repairs s3!
    sm.stop().await;
    let sm2 = StreamManager::start(sm_cfg.clone()).await;
    let sm2_addr = sm2.addr().to_string();
    let sm2_client =
        StreamClient::connect(&sm2_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let after_restart = sm2_client
        .describe_stream(s3, 0, sm2_client.request_timeout())
        .await
        .unwrap();
    assert!(
        after_restart
            .iter()
            .any(|e| e.extent_id == new_e3.0 && e.state == ExtentState::Mutable),
        "restarted SM must repair unready active extent on startup: {after_restart:?}"
    );

    let cluster2 = ClusterClient::connect(&sm2_addr).await.unwrap();
    let r3 = cluster2
        .append(s3, Bytes::from_static(b"after-sm-restart"))
        .await
        .expect("append after SM restart repair must succeed");
    assert_eq!(r3.epoch, Epoch(2));
    assert_eq!(r3.offset, Offset(1));

    // ── Case 4 (OPEN-004): Concurrent seals & stale retries always pair epoch with its own Primary ──
    let sm3 = StreamManager::start(sm_cfg).await;
    let sm3_addr = sm3.addr().to_string();
    let mut seal_tasks = Vec::new();
    for i in 0..6u32 {
        let addr = sm3_addr.clone();
        let req_epoch = if i % 2 == 0 { Epoch(2) } else { Epoch(1) };
        seal_tasks.push(tokio::spawn(async move {
            let c = StreamClient::connect(&addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                .await
                .unwrap();
            c.seal(s3, req_epoch).await.unwrap()
        }));
    }
    let addr_bump = sm2_addr.clone();
    let bump_task = tokio::spawn(async move {
        let c = StreamClient::connect(&addr_bump, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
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

    sm3.stop().await;
    sm2.stop().await;
    en1.stop().await;
    en2.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn register_extent_rejected_after_concurrent_prepare_succeeds_when_already_ready() {
    // Deterministic regression test for the concurrent seal + RegisterExtent race:
    // 1. Stale-seal path (`ensure_epoch_ready`) when a delayed/redundant
    //    `RegisterExtent(E)` arrives after another SM already marked `E` ready
    //    (`primary_ready = 1`) and a subsequent `SealExtentNodePrepare(E)` fenced
    //    `E` on the EN BEFORE `E -> E+1` commits in MySQL.
    // 2. Winning-seal path (`seal_and_advance_epoch`) under the same window.
    // 3. Direct `seal(E)` on a never-activated (`primary_ready = 0`) epoch whose
    //    replicas have not received `RegisterExtent(E)` yet replaces `E` atomically
    //    via `bump_epoch_if_unready` without poisoning `sealed_epochs`, and
    //    `bump_epoch_if_unready` refuses once `primary_ready = 1`.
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
                        if let Some(tr) = meta_conn
                            .get_transition_by_new_extent(config.stream_id, extent_id)
                            .await
                            .unwrap()
                        {
                            let _ = meta_conn.mark_ready_if_current(&tr).await.unwrap();
                        }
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
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Part 1: Stale-seal path (`ensure_epoch_ready`) ──
    let s1 = cluster
        .create_stream(
            "race-stale-seal-already-ready",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
        .await
        .unwrap();
    let (res1, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 0,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(mock_addr.clone(), 0)],
            InitialActivation::Pending,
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
    let s2 = cluster
        .create_stream(
            "race-winning-seal-already-ready",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let _ = cluster
        .wait_stream_ready(s2, cluster.request_timeout())
        .await
        .unwrap();
    // Register mock EN through SM's Connect RPC (clearing Part 1 suspect state)
    // with high available memory and depress real EN metrics so the allocator
    // picks mock_addr for Epoch(2).
    sm_client
        .connect_extent_node("mock-sealed-en", &mock_addr, 60_000, "", "")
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
    let s3 = cluster
        .create_stream(
            "race-seal-unready-epoch",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e3, _, en_addr) = cluster
        .wait_stream_ready(s3, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(s3, Bytes::from_static(b"s3-before-unready"))
        .await
        .unwrap();
    // Create an unready Epoch(2) pointing at `en_addr` WITHOUT registering Epoch(2) on `en`.
    let (res3, _) = meta
        .bump_epoch_and_seal_allocate(
            s3,
            Epoch(1),
            &SealedEpochData {
                extent_id: e3,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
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

    // And `bump_epoch_if_unready` must refuse once activation is `Ready`.
    let active_e3 = meta.get_mutable_extent(s3).await.unwrap().unwrap();
    let transition_e3 = meta
        .get_advance_transition(s3, Epoch(3))
        .await
        .unwrap()
        .unwrap();
    assert!(
        transition_e3.is_ready(),
        "epoch 3 transition must be Ready: {transition_e3:?}"
    );
    let (refused, _) = meta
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

/// Explicit epoch-transition state machine: a `Pending` transition with a
/// recorded registration failure and an abandoned `Pending` transition (from a
/// crashed SM) are both driven to `Ready` by the reconciler path taken on a
/// stale seal, with the full timeline visible in the event log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn reconciler_recovers_pending_and_failed_activation_transitions() {
    use stream_manager::metadata::{ActivationState, Phase2State, TransitionAxis, TransitionKind};

    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000, // disable background ticks; drive via stale seal
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg.clone()).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 5000,
        ..Default::default()
    })
    .await;
    let en_addr = en.addr().to_string();
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let s1 = cluster
        .create_stream(
            "transition-reconciler",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
        .await
        .unwrap();
    let r0 = cluster
        .append(s1, Bytes::from_static(b"rec0"))
        .await
        .unwrap();
    assert_eq!(r0.offset, Offset(0));

    // ── Case 1: Pending -> record_activation_failure (crashed driver) -> Ready ──
    let (res, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let e2 = match res {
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
    let row = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.activation, ActivationState::Pending);
    assert_eq!(row.phase2, Phase2State::Pending);

    assert!(
        meta.record_activation_failure(
            &row,
            "simulated register boom",
            "register_failed",
            "test-crashed-driver"
        )
        .await
        .unwrap()
    );
    let failed = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.activation, ActivationState::Pending);
    assert_eq!(failed.register_attempts, 1);
    assert!(
        failed
            .last_error
            .as_deref()
            .unwrap_or_default()
            .contains("simulated register boom")
    );

    // Successor stays hidden while Pending.
    let visible = sm_client
        .describe_stream(s1, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert!(visible.iter().all(|e| e.extent_id != e2.0));

    // Stale seal drives the reconciler: Pending -> Ready.
    let (ep2, pri2) = sm_client
        .seal(s1, Epoch(1))
        .await
        .expect("stale seal must drive failed Pending transition to Ready");
    assert_eq!(ep2, Epoch(2));
    assert_eq!(pri2, en_addr);

    let ready_row = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert!(ready_row.is_ready(), "{ready_row:?}");

    // Event timeline records both the failed attempt and Ready.
    let events = meta
        .get_transition_events(s1, Epoch(2), TransitionKind::Advance, 10)
        .await
        .unwrap();
    assert!(
        events.iter().any(|ev| {
            ev.axis == TransitionAxis::Activation
                && ev.from_state == ActivationState::Pending.as_u8()
                && ev.to_state == ActivationState::Pending.as_u8()
                && ev.reason.as_deref() == Some("register_failed")
        }),
        "events must show failed attempt: {events:?}"
    );
    assert!(
        events.iter().any(|ev| {
            ev.axis == TransitionAxis::Activation && ev.to_state == ActivationState::Ready.as_u8()
        }),
        "events must show Ready: {events:?}"
    );

    let r1 = cluster
        .append(s1, Bytes::from_static(b"rec1"))
        .await
        .expect("append on recovered Epoch(2) must succeed");
    assert_eq!(r1.epoch, Epoch(2));
    assert_eq!(r1.offset, Offset(1));

    // Phase 2 for epoch 1 was spawned by the drive and completes asynchronously.
    let mut phase2_committed = false;
    for _ in 0..50 {
        let row = meta
            .get_advance_transition(s1, Epoch(2))
            .await
            .unwrap()
            .unwrap();
        if row.phase2 == Phase2State::Committed {
            phase2_committed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        phase2_committed,
        "phase2 must complete for epoch 2 transition"
    );

    // ── Case 2: abandoned Pending transition (crashed SM) recovers immediately ──
    let (res3, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(2),
            &SealedEpochData {
                extent_id: e2,
                end_offset: 2,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let e3 = match res3 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            ..
        } => {
            assert_eq!(new_epoch, Epoch(3));
            new_extent_id
        }
        other => panic!("expected Sealed, got {other:?}"),
    };
    let row3 = meta
        .get_advance_transition(s1, Epoch(3))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row3.activation, ActivationState::Pending);
    let _ = e3;

    // Stale seal registers and readies epoch 3 immediately (no lease wait).
    let (ep3, pri3) = sm_client
        .seal(s1, Epoch(2))
        .await
        .expect("stale seal must drive abandoned Pending transition to Ready");
    assert_eq!(ep3, Epoch(3));
    assert_eq!(pri3, en_addr);

    let row3 = meta
        .get_advance_transition(s1, Epoch(3))
        .await
        .unwrap()
        .unwrap();
    assert!(row3.is_ready(), "{row3:?}");

    // Diagnosis RPC: transitions + events are visible newest-first.
    let described = sm_client
        .describe_transitions(s1, 10)
        .await
        .expect("describe_transitions must succeed");
    assert!(
        described
            .iter()
            .any(|t| t.epoch == 3 && t.activation == "Ready" && !t.events.is_empty()),
        "describe_transitions must expose epoch 3 Ready row with events: {described:?}"
    );
    let events3 = meta
        .get_transition_events(s1, Epoch(3), TransitionKind::Advance, 10)
        .await
        .unwrap();
    assert!(
        events3.iter().any(|ev| {
            ev.axis == TransitionAxis::Activation && ev.to_state == ActivationState::Ready.as_u8()
        }),
        "events must show Ready transition: {events3:?}"
    );

    let r2 = cluster
        .append(s1, Bytes::from_static(b"rec2"))
        .await
        .expect("append on recovered Epoch(3) must succeed");
    assert_eq!(r2.epoch, Epoch(3));
    assert_eq!(r2.offset, Offset(2));

    sm.stop().await;
    en.stop().await;
}

/// Regression: a superseded transition's Phase 2 must still be driven to
/// `Committed` (by the heartbeat sweep). Superseded activation is terminal,
/// so without an explicit Phase 2 drive for that outcome the row would stay
/// `Pending` forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn superseded_transition_phase2_eventually_commits_via_sweep() {
    use stream_manager::metadata::{ActivationState, Phase2State};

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

    let sm = StreamManager::start(sm_cfg.clone()).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 5000,
        ..Default::default()
    })
    .await;
    let en_addr = en.addr().to_string();
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let s1 = cluster
        .create_stream(
            "transition-superseded-phase2",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(s1, Bytes::from_static(b"rec0"))
        .await
        .unwrap();

    // Epoch 2: Pending transition (prev = e1), never driven.
    let (res2, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let e2 = match res2 {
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

    // Supersede epoch 2: bump_epoch_if_unready marks its transition
    // Superseded (same tx) and creates the epoch 3 transition.
    let (res3, _) = meta
        .bump_epoch_if_unready(s1, Epoch(2), e2, 1, &[(en_addr.clone(), 0)])
        .await
        .unwrap();
    match res3 {
        stream_manager::metadata::EpochSealResult::Sealed { new_epoch, .. } => {
            assert_eq!(new_epoch, Epoch(3));
        }
        other => panic!("expected Sealed, got {other:?}"),
    }
    let row2 = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row2.activation, ActivationState::Superseded, "{row2:?}");
    assert_eq!(
        row2.phase2,
        Phase2State::Pending,
        "superseded row keeps its Phase 2 pending: {row2:?}"
    );

    // Heartbeat sweep must drive row2's Phase 2 to Committed (and row3 to Ready).
    let mut done = false;
    for _ in 0..100 {
        let row2 = meta
            .get_advance_transition(s1, Epoch(2))
            .await
            .unwrap()
            .unwrap();
        let row3 = meta
            .get_advance_transition(s1, Epoch(3))
            .await
            .unwrap()
            .unwrap();
        if row2.phase2 == Phase2State::Committed && row3.is_ready() {
            done = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        done,
        "superseded epoch 2 phase2 must commit and epoch 3 must become Ready via sweep"
    );

    let described = sm_client
        .describe_transitions(s1, 10)
        .await
        .expect("describe_transitions must succeed");
    assert!(
        described
            .iter()
            .any(|t| { t.epoch == 2 && t.activation == "Superseded" && t.phase2 == "Committed" }),
        "{described:?}"
    );

    let r1 = cluster
        .append(s1, Bytes::from_static(b"rec1"))
        .await
        .expect("append on Epoch(3) must succeed");
    assert_eq!(r1.epoch, Epoch(3));
    assert_eq!(r1.offset, Offset(1));

    sm.stop().await;
    en.stop().await;
}

/// The two axes CAS independently: a Phase 2 completion must neither
/// invalidate an in-flight registration claim (activation version unchanged)
/// nor refresh the registration lease timestamp. Registration errors are
/// bounded to the `last_error` column width instead of failing the CAS.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn phase2_cas_does_not_disturb_registration_and_errors_are_bounded() {
    use stream_manager::metadata::{ActivationState, Phase2State};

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

    let sm = StreamManager::start(sm_cfg.clone()).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 5000,
        ..Default::default()
    })
    .await;
    let en_addr = en.addr().to_string();
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let s1 = cluster
        .create_stream(
            "transition-axis-cas",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(s1, Bytes::from_static(b"rec0"))
        .await
        .unwrap();

    let (res, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    assert!(matches!(
        res,
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch: Epoch(2),
            ..
        }
    ));

    // A 5000-char registration error is stored bounded to VARCHAR(1024)
    // instead of failing the record_activation_failure CAS in strict mode.
    let row = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    let long_error = "x".repeat(5000);
    assert!(
        meta.record_activation_failure(&row, &long_error, "register_failed", "test-driver")
            .await
            .unwrap()
    );
    let failed = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.activation, ActivationState::Pending);
    assert_eq!(failed.register_attempts, 1);
    let stored = failed.last_error.as_deref().unwrap_or_default();
    assert!(
        stored.chars().count() <= 1024,
        "last_error must be bounded to the column width, got {} chars",
        stored.chars().count()
    );

    // Complete Phase 2: the activation CAS guard must be untouched by the Phase 2 update.
    assert!(meta.complete_phase2(&failed).await.unwrap());
    let after_phase2 = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(after_phase2.phase2, Phase2State::Committed);
    assert!(
        meta.mark_ready_if_current(&failed).await.unwrap(),
        "Phase 2 CAS must not invalidate the activation version"
    );
    let ready = meta
        .get_advance_transition(s1, Epoch(2))
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_ready(), "{ready:?}");

    sm.stop().await;
    en.stop().await;
}

/// Regression: a `Pending` transition pointing at a dead replica must be
/// superseded onto surviving alive nodes promptly even on short heartbeat
/// ticks, and both `Superseded` and `Ready` pending Phase 2 rows must commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn pending_transition_on_dead_replica_supersedes_with_short_heartbeat_interval() {
    use stream_manager::metadata::{ActivationState, Phase2State};

    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 250,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg.clone()).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 5000,
        ..Default::default()
    })
    .await;
    let _en_addr = en.addr().to_string();
    sleep(Duration::from_millis(500)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let s1 = cluster
        .create_stream(
            "transition-short-tick-supersede",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, _, _) = cluster
        .wait_stream_ready(s1, cluster.request_timeout())
        .await
        .unwrap();
    cluster
        .append(s1, Bytes::from_static(b"rec0"))
        .await
        .unwrap();

    // Register a dead node and allocate Epoch(2) onto it.
    meta.register_node("dead-en", "127.0.0.1:1", 60_000, "", "")
        .await
        .unwrap();
    meta.mark_node_dead("dead-en").await.unwrap();
    let (res, _) = meta
        .bump_epoch_and_seal_allocate(
            s1,
            Epoch(1),
            &SealedEpochData {
                extent_id: e1,
                end_offset: 1,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[("127.0.0.1:1".to_string(), 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    assert!(matches!(
        res,
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch: Epoch(2),
            ..
        }
    ));

    // Heartbeat sweep (250ms cadence) must fail once against the dead node and
    // supersede Epoch(2) -> Epoch(3) on the live EN without livelocking, and
    // both Epoch(2)'s and Epoch(3)'s Phase 2 must reach Committed.
    let mut recovered = false;
    for _ in 0..80 {
        let row2 = meta.get_advance_transition(s1, Epoch(2)).await.unwrap();
        let row3 = meta.get_advance_transition(s1, Epoch(3)).await.unwrap();
        if let (Some(r2), Some(r3)) = (row2, row3)
            && r2.activation == ActivationState::Superseded
            && r2.phase2 == Phase2State::Committed
            && r3.is_ready()
            && r3.phase2 == Phase2State::Committed
        {
            recovered = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        recovered,
        "Epoch(2) on dead replica must be superseded to Ready Epoch(3) with Phase 2 Committed"
    );

    let r1 = cluster
        .append(s1, Bytes::from_static(b"rec1"))
        .await
        .expect("append on superseded Epoch(3) must succeed");
    assert_eq!(r1.epoch, Epoch(3));
    assert_eq!(r1.offset, Offset(1));

    sm.stop().await;
    en.stop().await;
}
