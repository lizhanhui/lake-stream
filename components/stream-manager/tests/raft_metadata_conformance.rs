//! Conformance test suite for the OpenRaft + RocksDB `MetadataStore` backend
//! (runs completely standalone without MySQL).

use std::time::Duration;

use common::config::{MetadataBackendKind, StreamManagerConfig};
use common::errors::StorageError;
use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentProgressEntry, ExtentState, NodeMetrics, NodeState,
    Offset, StorageClass, TimestampType,
};
use stream_manager::StreamManager;
use stream_manager::metadata::{
    ActivationState, EpochSealResult, ExtentBounds, InitialActivation, SealedEpochData, StreamSpec,
    TransitionKind,
};
use tempfile::TempDir;

async fn start_single_raft_sm() -> (StreamManager, TempDir) {
    let dir = TempDir::new().expect("create tempdir");
    let cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metadata_backend: MetadataBackendKind::Raft,
        raft: common::config::RaftConfig {
            raft_node_id: 1,
            raft_data_dir: dir.path().to_string_lossy().to_string(),
            ..Default::default()
        },
        controller_interval_ms: 60_000, // don't race manual assertions
        ..StreamManagerConfig::default()
    };
    let sm = StreamManager::start(cfg).await;
    // Wait until single-node Raft elects itself leader.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sm
            .metadata_store()
            .get_leader()
            .await
            .ok()
            .flatten()
            .is_some()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "single-node Raft SM failed to elect leader"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (sm, dir)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_metadata_conformance_streams_nodes_seal_transitions_and_gc() {
    let (sm, _dir) = start_single_raft_sm().await;
    let store = sm.metadata_store().clone();

    // 1. Node registration, same-incarnation Draining preservation, revival, metrics, and describe_nodes.
    store
        .register_node_with_incarnation("en-1", "10.0.0.1:9801", 5000, "az-1", "pg-1", 100)
        .await
        .unwrap();
    store
        .register_node_with_incarnation("en-2", "10.0.0.2:9801", 5000, "az-2", "pg-1", 200)
        .await
        .unwrap();
    assert_eq!(store.get_alive_nodes().await.unwrap().len(), 2);

    let draining = store
        .mark_node_draining("en-2", common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(draining.state, NodeState::Draining);
    assert_eq!(
        draining.drain_mode,
        Some(common::types::IsolateMode::Planned)
    );
    assert!(store.is_node_draining("en-2").await.unwrap());
    assert!(store.has_any_draining_node().await.unwrap());
    assert_eq!(store.get_draining_nodes().await.unwrap().len(), 1);

    // Escalating Planned -> Panic updates drain_mode idempotently while keeping Draining.
    let escalated = store
        .mark_node_draining("en-2", common::types::IsolateMode::Panic)
        .await
        .unwrap();
    assert_eq!(escalated.state, NodeState::Draining);
    assert_eq!(
        escalated.drain_mode,
        Some(common::types::IsolateMode::Panic)
    );

    // Reconnecting with same incarnation preserves Draining and drain_mode.
    store
        .register_node_with_incarnation("en-2", "10.0.0.2:9801", 5000, "az-2", "pg-1", 200)
        .await
        .unwrap();
    assert!(store.is_node_draining("en-2").await.unwrap());
    assert_eq!(
        store.get_draining_nodes().await.unwrap()[0].drain_mode,
        Some(common::types::IsolateMode::Panic)
    );

    // Heartbeat preserves Draining and persists metrics.
    let m2 = NodeMetrics {
        available_memory_bytes: 8_000_000_000,
        total_memory_bytes: 16_000_000_000,
        appends_per_sec: 123,
        active_extent_count: 4,
        bytes_written_per_sec: 1_000_000,
    };
    store
        .heartbeat_and_persist_metrics("en-2", &m2)
        .await
        .unwrap();
    assert!(store.is_node_draining("en-2").await.unwrap());
    let all_m = store.get_all_node_metrics().await.unwrap();
    assert_eq!(all_m.get("en-2").unwrap().appends_per_sec, 123);

    // Unisolate returns Draining -> Alive and clears drain_mode.
    let revived = store.mark_node_alive_from_draining("en-2").await.unwrap();
    assert_eq!(revived.state, NodeState::Alive);
    assert_eq!(revived.drain_mode, None);
    assert!(!store.has_any_draining_node().await.unwrap());
    assert!(store.get_draining_nodes().await.unwrap().is_empty());

    // 2. Stream CRUD + declarative Epoch(0) -> Epoch(1) allocation + duplicate name rejection.
    let replicas = vec![
        ("10.0.0.1:9801".to_string(), 0u8),
        ("10.0.0.2:9801".to_string(), 1u8),
    ];
    let (decl_sid, decl_tr0) = store
        .create_stream(
            "conf-declarative-stream",
            2,
            StorageClass::S3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(store.get_stream_epoch(decl_sid).await.unwrap(), Epoch(0));
    assert_eq!(decl_tr0.epoch, Epoch(0));
    assert_eq!(decl_tr0.activation, ActivationState::Pending);
    assert!(decl_tr0.new_extent_id.is_none());
    // Epoch(0) declarative stream must NOT be reported as SealedOnly.
    assert!(
        store
            .get_streams_without_mutable_extent()
            .await
            .unwrap()
            .iter()
            .all(|s| s.stream_id != decl_sid)
    );
    // Duplicate declarative name is rejected.
    let decl_dup = store
        .create_stream(
            "conf-declarative-stream",
            2,
            StorageClass::S3,
            TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await;
    assert!(matches!(
        decl_dup,
        Err(StorageError::StreamAlreadyExists { .. })
    ));
    // Allocate initial extent atomically (Epoch(0) -> Epoch(1)).
    match store
        .allocate_initial_extent(decl_sid, &replicas)
        .await
        .unwrap()
    {
        stream_manager::metadata::InitialExtentAllocation::Allocated {
            epoch,
            extent_id,
            allocated,
        } => {
            assert_eq!(epoch, Epoch(1));
            assert_eq!(extent_id, ExtentId(1));
            assert_eq!(allocated.transition.epoch, Epoch(1));
            assert_eq!(allocated.transition.activation, ActivationState::Pending);
            assert_eq!(allocated.transition.new_extent_id, Some(ExtentId(1)));
        }
        other => panic!("expected Allocated, got {other:?}"),
    }
    assert_eq!(
        store
            .get_advance_transition(decl_sid, Epoch(0))
            .await
            .unwrap()
            .unwrap()
            .activation,
        ActivationState::Superseded
    );
    // Second allocate_initial_extent is idempotent and returns AlreadyAllocated(Epoch(1)).
    assert!(matches!(
        store
            .allocate_initial_extent(decl_sid, &replicas)
            .await
            .unwrap(),
        stream_manager::metadata::InitialExtentAllocation::AlreadyAllocated {
            current_epoch: Epoch(1)
        }
    ));
    // Cleanup targets include live replicas even while Epoch(1) is still Pending.
    let targets = store.get_stream_cleanup_targets(decl_sid).await.unwrap();
    assert_eq!(targets.alive_replica_addrs.len(), 2);
    store.delete_stream(decl_sid).await.unwrap();
    assert!(store.get_stream(decl_sid).await.unwrap().is_none());

    let (sid, eid1, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "conf-stream",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: TimestampType::CreateTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &replicas,
            Epoch(1),
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    assert_eq!(eid1, ExtentId(1));

    let dup = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "conf-stream",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: TimestampType::CreateTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &replicas,
            Epoch(1),
            InitialActivation::Pending,
        )
        .await;
    assert!(matches!(dup, Err(StorageError::StreamAlreadyExists { .. })));

    let row = store
        .get_stream_by_name("conf-stream")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.stream_id, sid);
    assert_eq!(row.replication_factor, 2);

    // 3. Epoch transition dual-axis CAS: Pending -> Pending (record_activation_failure) -> Ready.
    // Verify ActivationState discriminants are 0, 1, 2, 3 in declaration order.
    assert_eq!(
        [
            ActivationState::NotApplicable.as_u8(),
            ActivationState::Pending.as_u8(),
            ActivationState::Ready.as_u8(),
            ActivationState::Superseded.as_u8(),
        ],
        [0, 1, 2, 3]
    );
    // Unready extent is hidden from client discovery.
    assert!(
        store
            .describe_stream_extents(sid, 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(!store.is_epoch_ready(sid, Epoch(1)).await.unwrap());

    let t1 = store
        .get_advance_transition(sid, Epoch(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(t1.activation, ActivationState::Pending);

    assert!(
        store
            .record_activation_failure(&t1, "en unreachable", "reg_err", "sm-1")
            .await
            .unwrap()
    );
    // Stale CAS version must miss.
    assert!(
        !store
            .record_activation_failure(&t1, "stale retry", "reg_err", "sm-2")
            .await
            .unwrap()
    );

    let failed = store
        .get_advance_transition(sid, Epoch(1))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(failed.activation, ActivationState::Pending);
    assert_eq!(failed.register_attempts, 1);
    assert_eq!(failed.last_error.as_deref(), Some("en unreachable"));
    assert!(store.mark_ready_if_current(&failed).await.unwrap());
    assert!(store.is_epoch_ready(sid, Epoch(1)).await.unwrap());

    let events = store
        .get_transition_events(sid, Epoch(1), TransitionKind::Advance, 10)
        .await
        .unwrap();
    assert!(events.len() >= 3);

    // Now visible to discovery.
    let visible = store.describe_stream_extents(sid, 0).await.unwrap();
    assert_eq!(visible.len(), 1);
    assert_eq!(visible[0].extent_id, 1);

    // 4. Progress batch + autonomous rollover (`record_extent_sealed`) + `record_extent_flushed` causal checks.
    store
        .record_extent_progress_batch(&[ExtentProgressEntry {
            stream_id: sid,
            epoch: Epoch(1),
            extent_id: ExtentId(1),
            current_offset: Offset(42),
        }])
        .await
        .unwrap();
    assert_eq!(
        store
            .get_mutable_extent(sid)
            .await
            .unwrap()
            .unwrap()
            .end_offset,
        42
    );

    // Flushing a Mutable extent must be rejected.
    assert!(
        !store
            .record_extent_flushed(
                sid,
                Epoch(1),
                ExtentId(1),
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 42,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("k1"),
            )
            .await
            .unwrap()
    );

    // Rollover Extent 1 [0..100) -> Extent 2 [100..100).
    assert!(
        store
            .record_extent_sealed(
                sid,
                Epoch(1),
                ExtentId(1),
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
            .unwrap()
    );

    // Mismatched end_offset on flush must be rejected.
    assert!(
        !store
            .record_extent_flushed(
                sid,
                Epoch(1),
                ExtentId(1),
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 99,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("k1"),
            )
            .await
            .unwrap()
    );
    // Exact flush succeeds and is idempotent.
    assert!(
        store
            .record_extent_flushed(
                sid,
                Epoch(1),
                ExtentId(1),
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 100,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("s3://b/e1"),
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .record_extent_flushed(
                sid,
                Epoch(1),
                ExtentId(1),
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 100,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("s3://b/e1"),
            )
            .await
            .unwrap()
    );

    // 5. RB-002 repeatable-read snapshot isolation on `seek_timestamp_with_hook`.
    let store_hook = store.clone();
    let ts_res = store
        .seek_timestamp_with_hook(sid, 3500, move || async move {
            let applied = store_hook
                .record_extent_sealed(
                    sid,
                    Epoch(1),
                    ExtentId(2),
                    ExtentBounds {
                        start_offset: 100,
                        end_offset: 200,
                        first_timestamp_ms: 3500,
                        max_timestamp_ms: 3500,
                    },
                    ExtentId(3),
                    None,
                )
                .await
                .unwrap();
            assert!(applied);
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ts_res.exact_match, None);
    assert_eq!(ts_res.extents.len(), 1);
    assert_eq!(ts_res.extents[0].extent_id, 2);
    assert_eq!(ts_res.extents[0].state, ExtentState::Mutable);

    // Subsequent seek sees Sealed Extent 2 with exact_match shortcut.
    let ts_after = store.seek_timestamp(sid, 3500).await.unwrap().unwrap();
    assert_eq!(ts_after.exact_match, Some((Offset(100), Some(3500))));
    assert_eq!(ts_after.extents[0].extent_id, 2);
    assert_eq!(ts_after.extents[0].state, ExtentState::Immutable);

    // 6. `bump_epoch_and_seal_allocate` + `bump_epoch_if_unready` + Phase 2 completion.
    let (bump, _) = store
        .bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            &SealedEpochData {
                extent_id: ExtentId(3),
                end_offset: 250,
                first_timestamp_ms: 4000,
                max_timestamp_ms: 5000,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Preserve,
            },
            &replicas,
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    let (new_epoch, new_eid) = match bump {
        EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            effective_end_offset,
            ..
        } => {
            assert_eq!(effective_end_offset, 250);
            (new_epoch, new_extent_id)
        }
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(new_epoch, Epoch(2));
    assert!(new_eid.0 >= 4);

    // Stale epoch bump returns EpochAlreadyAdvanced.
    let (stale, _) = store
        .bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            &SealedEpochData {
                extent_id: ExtentId(3),
                end_offset: 250,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Preserve,
            },
            &replicas,
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    assert!(matches!(
        stale,
        EpochSealResult::EpochAlreadyAdvanced {
            current_epoch: Epoch(2),
            ..
        }
    ));

    // Pending Phase 2 exists for Extent 3.
    let pending_p2 = store.get_commit_pending_extents().await.unwrap();
    assert_eq!(pending_p2.len(), 1);
    assert_eq!(pending_p2[0].extent_id, ExtentId(3));

    // Replace unready Epoch 2 with Epoch 3 via `bump_epoch_if_unready`.
    let (replaced, alloc3) = store
        .bump_epoch_if_unready(sid, Epoch(2), new_eid, 250, &replicas)
        .await
        .unwrap();
    let e3_eid = match replaced {
        EpochSealResult::Sealed {
            new_epoch: Epoch(3),
            new_extent_id,
            ..
        } => new_extent_id,
        other => panic!("expected Sealed epoch 3, got {other:?}"),
    };

    // Activate Epoch 3 and verify `bump_epoch_if_unready` now returns `ExtentAlreadyReady`.
    let row3 = alloc3.unwrap().transition;
    assert!(store.mark_ready_if_current(&row3).await.unwrap());
    let (already_ready, _) = store
        .bump_epoch_if_unready(sid, Epoch(3), e3_eid, 250, &replicas)
        .await
        .unwrap();
    assert!(matches!(already_ready, EpochSealResult::ExtentAlreadyReady));

    // Complete Phase 2 for Extent 3 (from Epoch 2) and new_eid (from Epoch 3).
    assert!(
        store
            .complete_phase2_for_extent(sid, ExtentId(3))
            .await
            .unwrap()
    );
    assert!(
        store
            .complete_phase2_for_extent(sid, new_eid)
            .await
            .unwrap()
    );
    assert!(store.get_commit_pending_extents().await.unwrap().is_empty());

    // 7. `seal_epoch_only` + `get_streams_without_mutable_extent` + SealedOnly EOF seek.
    let sealed_only = store
        .seal_epoch_only(
            sid,
            Epoch(3),
            &SealedEpochData {
                extent_id: e3_eid,
                end_offset: 260,
                first_timestamp_ms: 6000,
                max_timestamp_ms: 6000,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Preserve,
            },
        )
        .await
        .unwrap();
    assert!(sealed_only.is_some());
    assert!(store.has_seal_only_transition(sid, Epoch(3)).await.unwrap());
    let without_mut = store.get_streams_without_mutable_extent().await.unwrap();
    assert_eq!(without_mut.len(), 1);
    assert!(without_mut[0].epoch_sealed);

    let eof_seek = store.seek_extent(sid, 260).await.unwrap().unwrap();
    assert_eq!(eof_seek.end_offset, 260);

    // 8. Inventory, drain safety, describe_nodes, and retention GC.
    let inv = store.get_inventory_metrics().await.unwrap();
    assert_eq!(inv.nodes_alive, 2);
    assert_eq!(inv.streams_total, 1);

    let drain = store.get_cluster_drain_safety(None).await.unwrap();
    assert!(drain.is_safe());

    let node_details = store.describe_nodes(None).await.unwrap();
    assert_eq!(node_details.len(), 2);

    // Sleep 2s and prune Flushed prefix with retention_secs = 1.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let gc = store.prune_expired_metadata(1, 100).await.unwrap();
    assert_eq!(
        gc.extents_pruned, 1,
        "only contiguous flushed Extent 1 should prune"
    );
    assert_eq!(gc.streams_trimmed, 1);
    assert_eq!(
        store.get_stream(sid).await.unwrap().unwrap().trim_offset,
        100
    );
    // Seeking below trim_offset returns None.
    assert!(store.seek_extent(sid, 50).await.unwrap().is_none());

    // Delete stream cleans up inventory.
    store.delete_stream(sid).await.unwrap();
    assert_eq!(
        store.get_inventory_metrics().await.unwrap().streams_total,
        0
    );

    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn raft_apply_rollback_duplicate_batch_and_gc_starvation_regression() {
    let (sm, _dir) = start_single_raft_sm().await;
    let store = sm.metadata_store().clone();

    store
        .register_node_with_incarnation("en-1", "10.0.0.1:9801", 5000, "az-1", "pg-1", 1)
        .await
        .unwrap();
    let replicas = vec![("10.0.0.1:9801".to_string(), 0u8)];

    let (sid, eid1, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "rollback-and-batch-stream",
                replication_factor: 1,
                storage_class: StorageClass::S3,
                timestamp_type: TimestampType::CreateTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &replicas,
            Epoch(1),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    // P2-4: Out-of-order duplicate progress entries in a single batch must keep max offset.
    store
        .record_extent_progress_batch(&[
            ExtentProgressEntry {
                stream_id: sid,
                epoch: Epoch(1),
                extent_id: eid1,
                current_offset: Offset(50),
            },
            ExtentProgressEntry {
                stream_id: sid,
                epoch: Epoch(1),
                extent_id: eid1,
                current_offset: Offset(20),
            },
        ])
        .await
        .unwrap();
    assert_eq!(
        store
            .get_mutable_extent(sid)
            .await
            .unwrap()
            .unwrap()
            .end_offset,
        50
    );

    // P2-4: Duplicate new extent_id in reconcile_extents must not double-count inventory.
    let inv_before_rec = store.get_inventory_metrics().await.unwrap();
    store
        .reconcile_extents(
            sid,
            Epoch(1),
            &[
                (ExtentId(9), 50, 60, ExtentState::Immutable),
                (ExtentId(9), 50, 65, ExtentState::Immutable),
            ],
        )
        .await
        .unwrap();
    let inv_after_rec = store.get_inventory_metrics().await.unwrap();
    assert_eq!(
        inv_after_rec.extents_immutable,
        inv_before_rec.extents_immutable + 1,
        "duplicate extent_id in reconcile_extents must increment immutable inventory once"
    );

    // P2-1: Corrupt producer_state in bump_epoch_and_seal_allocate & seal_epoch_only
    // must roll back completely (no sealed extents, no epoch bump, unchanged inventory).
    let inv_before_err = store.get_inventory_metrics().await.unwrap();
    let corrupt_ps =
        ProducerStateUpdate::Replace(Some(bytes::Bytes::from_static(b"not-a-valid-ps-blob")));
    assert!(
        store
            .bump_epoch_and_seal_allocate(
                sid,
                Epoch(1),
                &SealedEpochData {
                    extent_id: eid1,
                    end_offset: 50,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                    reconciled_extents: &[],
                    producer_state: &corrupt_ps,
                },
                &replicas,
                InitialActivation::Pending,
            )
            .await
            .is_err()
    );
    assert!(
        store
            .seal_epoch_only(
                sid,
                Epoch(1),
                &SealedEpochData {
                    extent_id: eid1,
                    end_offset: 50,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                    reconciled_extents: &[],
                    producer_state: &corrupt_ps,
                },
            )
            .await
            .is_err()
    );
    assert_eq!(store.get_stream_epoch(sid).await.unwrap(), Epoch(1));
    assert_eq!(
        store
            .get_mutable_extent(sid)
            .await
            .unwrap()
            .unwrap()
            .extent_id,
        eid1
    );
    assert_eq!(
        store.get_inventory_metrics().await.unwrap(),
        inv_before_err,
        "failed command must not mutate RocksDB inventory"
    );
    store.delete_stream(sid).await.unwrap();

    // P2-2: 65 idle/SealedOnly streams with single Flushed anchor extents must NOT starve
    // retention GC for streams 66..=70 that have prunable Flushed prefixes.
    let mut prunable_sids = Vec::new();
    for i in 1..=70u32 {
        let (s, e1, _) = store
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: &format!("gc-stream-{i}"),
                    replication_factor: 1,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::CreateTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &replicas,
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let new_eid = if i <= 65 { ExtentId(0) } else { ExtentId(2) };
        assert!(
            store
                .record_extent_sealed(
                    s,
                    Epoch(1),
                    e1,
                    ExtentBounds {
                        start_offset: 0,
                        end_offset: 100,
                        first_timestamp_ms: 1000,
                        max_timestamp_ms: 2000,
                    },
                    new_eid,
                    None,
                )
                .await
                .unwrap()
        );
        assert!(
            store
                .record_extent_flushed(
                    s,
                    Epoch(1),
                    e1,
                    ExtentBounds {
                        start_offset: 0,
                        end_offset: 100,
                        first_timestamp_ms: 1000,
                        max_timestamp_ms: 2000,
                    },
                    Some(&format!("s3://b/gc-{i}")),
                )
                .await
                .unwrap()
        );
        if i > 65 {
            prunable_sids.push(s);
        }
    }

    tokio::time::sleep(Duration::from_secs(2)).await;
    let gc = store.prune_expired_metadata(1, 100).await.unwrap();
    assert_eq!(
        gc.extents_pruned, 5,
        "all 5 prunable streams past 65 anchor-only streams must prune in one pass"
    );
    assert_eq!(gc.streams_trimmed, 5);
    for s in prunable_sids {
        assert_eq!(store.get_stream(s).await.unwrap().unwrap().trim_offset, 100);
    }

    sm.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_window_counts_real_extents_and_fences_old_epochs() {
    let (sm, _dir) = start_single_raft_sm().await;
    let store = sm.metadata_store().clone();
    store
        .register_node_with_incarnation("en-1", "10.0.0.1:9801", 5000, "az-1", "pg-1", 1)
        .await
        .unwrap();
    let replicas = vec![("10.0.0.1:9801".to_string(), 0u8)];
    for class in [
        StorageClass::Memory,
        StorageClass::S3,
        StorageClass::JournalS3,
    ] {
        let (sid, _, _) = store
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: &format!("window-{class:?}"),
                    replication_factor: 1,
                    storage_class: class,
                    timestamp_type: TimestampType::CreateTime,
                    policy: ExtentPolicy {
                        cache: 2,
                        ..Default::default()
                    },
                },
                0,
                &replicas,
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        for (id, from, to, next) in [(1, 0, 10, 2), (2, 10, 25, 3), (1, 0, 10, 2)] {
            assert!(
                store
                    .record_extent_sealed(
                        sid,
                        Epoch(1),
                        ExtentId(id),
                        ExtentBounds {
                            start_offset: from,
                            end_offset: to,
                            first_timestamp_ms: 1,
                            max_timestamp_ms: 2,
                        },
                        ExtentId(next),
                        None,
                    )
                    .await
                    .unwrap()
            );
        }
        let floor = store.get_stream(sid).await.unwrap().unwrap().trim_offset;
        if class != StorageClass::Memory {
            assert_eq!(floor, 0);
            continue;
        }
        assert_eq!(floor, 10);
        assert!(store.seek_extent(sid, 9).await.unwrap().is_none());
        assert_eq!(
            store.seek_extent(sid, 10).await.unwrap().unwrap().extent_id,
            2
        );
        let (_, allocated) = store
            .bump_epoch_and_seal_allocate(
                sid,
                Epoch(1),
                &SealedEpochData {
                    extent_id: ExtentId(3),
                    end_offset: 40,
                    first_timestamp_ms: 3,
                    max_timestamp_ms: 4,
                    reconciled_extents: &[],
                    producer_state: &ProducerStateUpdate::Preserve,
                },
                &replicas,
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        assert!(allocated.is_some());
        assert!(
            !store
                .record_extent_sealed(
                    sid,
                    Epoch(1),
                    ExtentId(8),
                    ExtentBounds {
                        start_offset: 100,
                        end_offset: 110,
                        first_timestamp_ms: 5,
                        max_timestamp_ms: 6,
                    },
                    ExtentId(9),
                    None,
                )
                .await
                .unwrap()
        );
        assert_eq!(
            store.get_stream(sid).await.unwrap().unwrap().trim_offset,
            25
        );
    }
    sm.stop().await;
}
