//! Integration tests for `seal_epoch_only` pruning / `flushed_floor` invariants,
//! `ISO-4` flushed-tail clamping, and Model 1 zero-bump Secondary drain safety.

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, NodeState, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::{ExtentBounds, InitialActivation, SealedEpochData, StreamSpec};

use crate::helpers::{make_en_cfg, wait_nodes_registered};
use crate::support;

/// Verifies `seal_epoch_only` pruning / `flushed_floor` invariants and drain-safety
/// accounting on `Draining` nodes:
/// - `seal_epoch_only` prunes superseded non-Flushed extents, preserves unflushed
///   `Sealed` predecessors, and advances `effective_sealed_eid` when `flushed_floor > end_offset`.
/// - `at_risk_sealed_s3_extents` (in both `describe_nodes` and `get_cluster_drain_safety`)
///   counts strictly `NodeState::Alive` copies, so isolating `n-1` makes `n-2` and
///   `/cluster/drain-safe` report unsafe until the sealed extent flushes to S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn seal_epoch_only_pruning_and_at_risk_excludes_draining() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    // Register two Alive nodes directly in MetadataStore.
    meta.register_node_with_incarnation("n-1", "127.0.0.1:49001", 5000, "az-1", "pg-1", 11)
        .await
        .unwrap();
    meta.register_node_with_incarnation("n-2", "127.0.0.1:49002", 5000, "az-2", "pg-1", 22)
        .await
        .unwrap();

    // Create RF=2 S3 stream at Epoch(1), Extent(1).
    let ep1 = Epoch(1);
    let (sid, eid1, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "seal-prune-stream",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:49001".to_string(), 0),
                ("127.0.0.1:49002".to_string(), 1),
            ],
            ep1,
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    // Simulate autonomous rollover: Extent(1) [0, 100) Sealed (unflushed),
    // Extent(2) [100, 120) Active (progress-updated).
    meta.record_extent_sealed(
        sid,
        ep1,
        eid1,
        ExtentBounds {
            start_offset: 0,
            end_offset: 100,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 2000,
        },
        ExtentId(2),
        None,
    )
    .await
    .unwrap();
    meta.record_extent_progress(sid, ep1, ExtentId(2), 120)
        .await
        .unwrap();

    // Extent(1) is unflushed Sealed S3 on (n-1, n-2): marking n-1 Draining must
    // cause n-2 to report at_risk=1 / drain_safe=false and cluster drain safety
    // (exclude=None) to report unsafe.
    meta.mark_node_draining("n-1", common::types::IsolateMode::Planned)
        .await
        .unwrap();
    let cluster_safety = meta.get_cluster_drain_safety(None).await.unwrap();
    assert_eq!(
        cluster_safety.at_risk_sealed_s3_extents, 1,
        "Draining node must not count as a surviving backup copy"
    );
    assert!(!cluster_safety.is_safe());

    let n2_detail = meta
        .describe_nodes(Some("n-2"))
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(n2_detail.at_risk_immutable_s3_count, 1);
    assert!(!n2_detail.drain_safe);

    // Secondary fallback resolves Extent(1) at 80: superseded Extent(2) must be pruned.
    let res = meta
        .seal_epoch_only(
            sid,
            ep1,
            &SealedEpochData {
                extent_id: eid1,
                end_offset: 80,
                first_timestamp_ms: 1000,
                max_timestamp_ms: 1800,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res, (eid1, 80));
    let exts = meta.get_extents(sid).await.unwrap();
    assert_eq!(
        exts.len(),
        1,
        "phantom superseded Extent(2) must be pruned by seal_epoch_only: {exts:?}"
    );
    assert_eq!(exts[0].extent_id, eid1);
    assert_eq!(exts[0].state, ExtentState::Immutable);
    assert_eq!(exts[0].end_offset, 80);
    assert!(
        meta.has_unflushed_immutable_extents_at_epoch(sid, ep1)
            .await
            .unwrap()
    );

    // Flushed floor advances effective_sealed_eid without corrupting Extent(1).
    meta.record_extent_flushed(
        sid,
        ep1,
        eid1,
        ExtentBounds {
            start_offset: 0,
            end_offset: 80,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1800,
        },
        Some("ns/1/0_80.dat"),
    )
    .await
    .unwrap();
    meta.record_extent_sealed(
        sid,
        ep1,
        ExtentId(2),
        ExtentBounds {
            start_offset: 80,
            end_offset: 200,
            first_timestamp_ms: 1801,
            max_timestamp_ms: 3000,
        },
        ExtentId(0),
        None,
    )
    .await
    .unwrap();
    meta.record_extent_flushed(
        sid,
        ep1,
        ExtentId(2),
        ExtentBounds {
            start_offset: 80,
            end_offset: 200,
            first_timestamp_ms: 1801,
            max_timestamp_ms: 3000,
        },
        Some("ns/1/80_200.dat"),
    )
    .await
    .unwrap();

    let (eff_eid, eff_end) = meta
        .seal_epoch_only(
            sid,
            ep1,
            &SealedEpochData {
                extent_id: eid1,
                end_offset: 80,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (eff_eid, eff_end),
        (ExtentId(2), 200),
        "flushed_floor must advance effective_sealed_eid to Extent(2)"
    );
    let exts_after = meta.get_extents(sid).await.unwrap();
    let e1_row = exts_after
        .iter()
        .find(|e| e.extent_id == ExtentId(1))
        .unwrap();
    assert_eq!(
        e1_row.end_offset, 80,
        "Extent(1).end_offset must NOT be overwritten to 200"
    );
    assert_eq!(
        meta.get_max_timestamp_at_or_before_epoch(sid, ep1)
            .await
            .unwrap(),
        3000
    );

    // Once Extent(1) and Extent(2) are Flushed, cluster safety clears!
    let cluster_safety_after = meta.get_cluster_drain_safety(None).await.unwrap();
    assert_eq!(cluster_safety_after.at_risk_sealed_s3_extents, 0);
}

/// ISO-4 regression test:
/// When an extent in `expected_epoch` is already `Flushed` at `[start, X)` (e.g.,
/// from a Primary's shutdown `SealedOnly` upload at quorum-committed `X`), a
/// subsequent `bump_epoch_and_seal_allocate` resolving unacked `Y > X` from a
/// Secondary MUST clamp `effective_end_offset` down to immutable `X` so `Epoch(E+1)`
/// starts at `X` with zero `[X, Y)` offset hole (both for non-empty and 0-record
/// `Flushed` tails).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn seal_epoch_never_creates_offset_hole_above_flushed_tail() {
    let sm_cfg = StreamManagerConfig::default();
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    meta.register_node_with_incarnation("iso4-n1", "127.0.0.1:41001", 30_000, "", "", 101)
        .await
        .unwrap();
    meta.register_node_with_incarnation("iso4-n2", "127.0.0.1:41002", 30_000, "", "", 102)
        .await
        .unwrap();

    // Case 1: Non-empty Flushed tail `[0, 80)` raced against Secondary reporting `Y = 120`.
    let ep1 = Epoch(1);
    let (sid1, eid1, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "iso4-nonempty-flushed",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:41001".to_string(), 0),
                ("127.0.0.1:41002".to_string(), 1),
            ],
            ep1,
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    meta.record_extent_sealed(
        sid1,
        ep1,
        eid1,
        ExtentBounds {
            start_offset: 0,
            end_offset: 80,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1800,
        },
        ExtentId(0),
        None,
    )
    .await
    .unwrap();
    assert!(
        meta.record_extent_flushed(
            sid1,
            ep1,
            eid1,
            ExtentBounds {
                start_offset: 0,
                end_offset: 80,
                first_timestamp_ms: 1000,
                max_timestamp_ms: 1800,
            },
            Some("ns/1/0_80.dat"),
        )
        .await
        .unwrap()
    );

    let (seal_res, _) = meta
        .bump_epoch_and_seal_allocate(
            sid1,
            ep1,
            &SealedEpochData {
                extent_id: eid1,
                end_offset: 120,
                first_timestamp_ms: 1000,
                max_timestamp_ms: 2400,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[
                ("127.0.0.1:41002".to_string(), 0),
                ("127.0.0.1:41001".to_string(), 1),
            ],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    match seal_res {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            effective_sealed_extent_id,
            effective_end_offset,
        } => {
            assert_eq!(new_epoch, Epoch(2));
            assert_eq!(effective_sealed_extent_id, eid1);
            assert_eq!(
                effective_end_offset, 80,
                "effective_end_offset must clamp to immutable Flushed end_offset 80, not 120"
            );
            let exts = meta.get_extents(sid1).await.unwrap();
            let e1 = exts.iter().find(|e| e.extent_id == eid1).unwrap();
            let e2 = exts.iter().find(|e| e.extent_id == new_extent_id).unwrap();
            assert_eq!(e1.state, ExtentState::Flushed);
            assert_eq!((e1.start_offset, e1.end_offset), (0, 80));
            assert_eq!(
                e2.start_offset, 80,
                "Epoch(2) must start contiguously at 80 with zero [80, 120) gap"
            );
        }
        other => panic!("expected Sealed, got {other:?}"),
    }

    // Case 2: 0-record Flushed tail `[80, 80)` after Flushed `[0, 80)`, raced
    // against Secondary reporting unacked `Y = 95`.
    let (sid2, e2_1, _) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "iso4-empty-flushed-tail",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:41001".to_string(), 0),
                ("127.0.0.1:41002".to_string(), 1),
            ],
            ep1,
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    meta.record_extent_sealed(
        sid2,
        ep1,
        e2_1,
        ExtentBounds {
            start_offset: 0,
            end_offset: 80,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1800,
        },
        ExtentId(2),
        None,
    )
    .await
    .unwrap();
    assert!(
        meta.record_extent_flushed(
            sid2,
            ep1,
            e2_1,
            ExtentBounds {
                start_offset: 0,
                end_offset: 80,
                first_timestamp_ms: 1000,
                max_timestamp_ms: 1800,
            },
            Some("ns/2/0_80.dat"),
        )
        .await
        .unwrap()
    );
    meta.seal_epoch_only(
        sid2,
        ep1,
        &SealedEpochData {
            extent_id: ExtentId(2),
            end_offset: 80,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            reconciled_extents: &[],
            producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
        },
    )
    .await
    .unwrap()
    .unwrap();
    let (seal_res2, _) = meta
        .bump_epoch_and_seal_allocate(
            sid2,
            ep1,
            &SealedEpochData {
                extent_id: ExtentId(2),
                end_offset: 95,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[
                ("127.0.0.1:41002".to_string(), 0),
                ("127.0.0.1:41001".to_string(), 1),
            ],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    match seal_res2 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => {
            assert_eq!(effective_end_offset, 80);
            let exts = meta.get_extents(sid2).await.unwrap();
            let next = exts.iter().find(|e| e.extent_id == new_extent_id).unwrap();
            assert_eq!(next.start_offset, 80);
        }
        other => panic!("expected Sealed, got {other:?}"),
    }
}

/// Model 1 unified 0-bump Secondary drain regression test:
/// 1. `lsctl isolate <secondary> --mode planned --wait` on `N = 3, RF = 3` S3
///    with an unflushed `Sealed` extent (Trap #1: hot S3 rollover while Secondary
///    is skipped) MUST succeed (`exit 0`, `drain_safe = true`, `0` epoch bumps)
///    without livelocking on `unflushed_immutable_s3_count > 0`.
/// 2. On `N = 2, RF = 2`, a `StorageClass::Memory` Secondary skipped by
///    `IsolateMode::Planned` MUST report `drain_safe = false` (Trap #2: blocking
///    active secondary covers Memory streams as well as S3).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn model1_planned_secondary_zero_bump_under_sealed_s3_and_memory_rf2_blocks_drain_safe() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 200,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // No S3 configured on ENs so we can inject an unflushed Sealed S3 extent
    // directly in metadata (simulating a hot S3 stream with in-flight uploads on Primary).
    let en1 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-1", 30_000, None)).await;
    let en2 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-2", 30_000, None)).await;
    let en3 = ExtentNode::start(make_en_cfg(&sm_addr, "m1-en-3", 30_000, None)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    wait_nodes_registered(&sm_client, 3, Duration::from_secs(5)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sid_s3 = cluster
        .create_stream(
            "m1-rf3-s3",
            3,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, primary_addr) = cluster
        .wait_stream_ready(sid_s3, cluster.request_timeout())
        .await
        .unwrap();
    cluster.append(sid_s3, Bytes::from("m1-0")).await.unwrap();

    // Simulate an autonomous rollover leaving Extent(1) [0, 1) Sealed (unflushed)
    // and Extent(2) [1, 1) Active at Epoch(1) — just like a hot S3 stream whose
    // Primary is still uploading Extent(1) while a Secondary drains.
    meta.record_extent_sealed(
        sid_s3,
        Epoch(1),
        ExtentId(1),
        ExtentBounds {
            start_offset: 0,
            end_offset: 1,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1000,
        },
        ExtentId(2),
        None,
    )
    .await
    .unwrap();

    let secondary_id = [
        ("m1-en-1", en1.addr().to_string()),
        ("m1-en-2", en2.addr().to_string()),
        ("m1-en-3", en3.addr().to_string()),
    ]
    .into_iter()
    .find(|(_, addr)| addr != &primary_addr)
    .map(|(id, _)| id.to_string())
    .unwrap();

    // Part 1 (Trap #1): `lsctl isolate --mode planned --wait` on `secondary_id`
    // MUST succeed (exit 0, 0 epoch bumps, drain_safe = true) EVEN THOUGH
    // `unflushed_immutable_s3_count == 1` (since Primary + other Secondary are both
    // strictly Alive -> 2 surviving copies, zero livelock!).
    let lsctl_bin = env!("CARGO_BIN_EXE_lsctl");
    let out = tokio::process::Command::new(lsctl_bin)
        .args([
            "--sm-addr",
            &sm_addr,
            "isolate",
            &secondary_id,
            "--mode",
            "planned",
            "--wait",
            "--timeout",
            "5",
            "--poll-interval-ms",
            "100",
        ])
        .output()
        .await
        .expect("failed to execute lsctl isolate --mode planned --wait");
    assert!(
        out.status.success(),
        "Model 1: lsctl isolate --mode planned --wait on N=3 RF=3 Secondary with hot S3 rollover must not livelock: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let sec_detail = sm_client.describe_node(Some(&secondary_id)).await.unwrap();
    assert_eq!(sec_detail[0].state, NodeState::Draining);
    assert_eq!(sec_detail[0].active_secondary_count, 1);
    assert_eq!(sec_detail[0].unflushed_immutable_s3_count, 1);
    assert!(
        sec_detail[0].drain_safe,
        "quorum-safe RF=3 Secondary with 2 strictly-Alive copies of Sealed S3 extent must report drain_safe=true: {sec_detail:?}"
    );
    let s3_exts = sm_client
        .describe_stream(sid_s3, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(
        s3_exts[0].epoch,
        Epoch(1),
        "Model 1: Planned Secondary isolation on N=3 RF=3 must not bump epoch"
    );

    // Part 2 (Trap #2): On an N = 2, RF = 2 cluster with a `StorageClass::Memory`
    // stream, isolating its Secondary in `Planned` mode skips without fencing AND
    // MUST report `drain_safe = false` (Memory secondaries below quorum still block).
    // Remove `en3` and keep only 2 Alive nodes (`en1`, `en2`).
    sm_client.unisolate_node(&secondary_id).await.unwrap();
    // Mark Extent(1) Flushed so it doesn't interfere with Part 2's drain_safe check.
    meta.record_extent_flushed(
        sid_s3,
        Epoch(1),
        ExtentId(1),
        ExtentBounds {
            start_offset: 0,
            end_offset: 1,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1000,
        },
        Some("ns/1/0_1.dat"),
    )
    .await
    .unwrap();
    en3.stop().await;

    let sid_mem = cluster
        .create_stream(
            "m1-rf2-mem",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, mem_primary_addr) = cluster
        .wait_stream_ready(sid_mem, cluster.request_timeout())
        .await
        .unwrap();
    cluster.append(sid_mem, Bytes::from("mem-0")).await.unwrap();
    let mem_secondary_id = if en1.addr().to_string() == mem_primary_addr {
        "m1-en-2"
    } else {
        "m1-en-1"
    };
    let mem_iso = sm_client
        .isolate_node(mem_secondary_id, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(mem_iso.state, NodeState::Draining);
    assert!(
        !mem_iso.drain_safe,
        "Model 1 Trap #2: N=2 RF=2 Memory Secondary skipped by Planned must report drain_safe=false: {mem_iso:?}"
    );

    en2.stop().await;
    en1.stop().await;
    sm.stop().await;
}
