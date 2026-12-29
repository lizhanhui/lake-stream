//! Live MySQL integration tests for `MetadataStore::record_extent_sealed`,
//! `record_extent_flushed`, and `bump_epoch_and_seal_allocate` under Pillars 1–3:
//!
//! - `UpdateExtentSealed` carries explicit `start_offset` and is acknowledged
//!   before S3 flush begins (`Sealed -> UpdateExtentAck -> Flush -> Flushed`).
//! - `record_extent_flushed` enforces strict `Sealed -> Flushed` (plus
//!   idempotent `Flushed -> Flushed`) at exact `(epoch, start_offset, end_offset)`
//!   and rejects `Active`, missing-row, wrong-epoch, or range-mismatched flushes.
//! - `bump_epoch_and_seal_allocate` seals cleanly without unreplicated-rollover
//!   pruning or flushed-floor upward clamping.
//!
//! MySQL connection: inherited from `StreamManagerConfig::default().mysql_url()`.
//!
//! All scenarios run in a single `#[serial]` test to avoid races on shared tables.

mod support;

use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, StorageClass, StreamId};
use serial_test::serial;
use stream_manager::metadata::{
    ExtentBounds, InitialActivation, MetadataStore, SealedEpochData, StreamSpec,
};

async fn fresh_store() -> MetadataStore {
    let url = StreamManagerConfig::default().mysql_url();
    support::clean_database(&url).await
}

/// Look up a single extent row so tests can assert on its state / offsets.
async fn get_extent(
    store: &MetadataStore,
    stream_id: StreamId,
    extent_id: ExtentId,
) -> ExtentRowSnapshot {
    let extents = store.get_extents(stream_id).await.expect("get_extents");
    let row = extents
        .into_iter()
        .find(|e| e.extent_id == extent_id)
        .unwrap_or_else(|| panic!("extent {extent_id} missing on stream {stream_id}"));
    ExtentRowSnapshot {
        state: row.state,
        start_offset: row.start_offset,
        end_offset: row.end_offset,
        epoch: row.epoch,
        s3_key: row.s3_key,
    }
}

#[derive(Debug)]
struct ExtentRowSnapshot {
    state: ExtentState,
    start_offset: u64,
    end_offset: u64,
    epoch: Epoch,
    s3_key: Option<String>,
}

/// Create a stream and allocate its first extent so Active-state tests have
/// something to transition. Returns `(stream_id, extent_id, epoch)`.
async fn setup_stream_with_active_extent(
    store: &MetadataStore,
    name: &str,
) -> (StreamId, ExtentId, Epoch) {
    let epoch = Epoch(0);
    let (stream_id, extent_id, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name,
                replication_factor: 1,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[("127.0.0.1:1".to_string(), 0)],
            epoch,
            InitialActivation::Ready,
        )
        .await
        .expect("create_stream_with_initial_extent");
    (stream_id, extent_id, epoch)
}

#[tokio::test]
#[serial]
async fn record_extent_flushed_ordering_variants() {
    lake_stream::telemetry::init_logging("warn");

    let store = fresh_store().await;

    // ── Scenario 1: sealed_then_flushed — baseline causal ordering ──────────
    let (s1, e1, ep1) = setup_stream_with_active_extent(&store, "scenario1").await;
    let new_ext1 = ExtentId(e1.0 + 1);
    assert!(
        store
            .record_extent_sealed(
                s1,
                ep1,
                e1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 1000,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                new_ext1,
                None,
            )
            .await
            .expect("sealed s1")
    );
    assert!(
        store
            .record_extent_flushed(
                s1,
                ep1,
                e1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 1000,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("ns/data/1/0_1000.dat"),
            )
            .await
            .expect("flushed s1")
    );

    let snap = get_extent(&store, s1, e1).await;
    assert_eq!(snap.state, ExtentState::Flushed, "s1 final state");
    assert_eq!(snap.start_offset, 0, "s1 start_offset");
    assert_eq!(snap.end_offset, 1000, "s1 end_offset");
    assert_eq!(snap.epoch, ep1);
    assert_eq!(snap.s3_key.as_deref(), Some("ns/data/1/0_1000.dat"));

    // Explicit start_offset on autonomous successor & SealedOnly (new_extent_id=0).
    let (s1b, e1b, ep1b) = setup_stream_with_active_extent(&store, "scenario1b").await;
    assert!(
        store
            .record_extent_sealed(
                s1b,
                ep1b,
                e1b,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 500,
                    ..Default::default()
                },
                ExtentId(0),
                None,
            )
            .await
            .expect("SealedOnly s1b")
    );
    let s1b_exts = store.get_extents(s1b).await.unwrap();
    assert_eq!(s1b_exts.len(), 1, "SealedOnly must not insert a successor");
    assert_eq!(s1b_exts[0].state, ExtentState::Immutable);
    assert_eq!(s1b_exts[0].end_offset, 500);
    // Stale epoch seal returns Ok(false).
    assert!(
        !store
            .record_extent_sealed(
                s1b,
                Epoch(99),
                e1b,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 500,
                    ..Default::default()
                },
                ExtentId(0),
                None,
            )
            .await
            .expect("stale seal returns Ok(false)")
    );

    // ── Scenario 2: flushed_on_active_rejected (Pillar 3 strict causal guard) ─
    //
    // Sequence: record_extent_flushed arrives while row is still Active -> must be
    // rejected (`Ok(false)`), leaving row Active. After record_extent_sealed moves
    // it to Sealed, record_extent_flushed transitions Sealed → Flushed cleanly.
    let (s2, e2, ep2) = setup_stream_with_active_extent(&store, "scenario2").await;
    let new_ext2 = ExtentId(e2.0 + 1);
    assert_eq!(get_extent(&store, s2, e2).await.state, ExtentState::Mutable);

    let active_accepted = store
        .record_extent_flushed(
            s2,
            ep2,
            e2,
            ExtentBounds {
                start_offset: 0,
                end_offset: 2048,
                ..Default::default()
            },
            None,
        )
        .await
        .expect("flushed on Active must not error");
    assert!(
        !active_accepted,
        "Pillar 3: Active → Flushed out-of-order transition must be rejected"
    );
    assert_eq!(get_extent(&store, s2, e2).await.state, ExtentState::Mutable);

    assert!(
        store
            .record_extent_sealed(
                s2,
                ep2,
                e2,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 2048,
                    ..Default::default()
                },
                new_ext2,
                None,
            )
            .await
            .expect("sealed s2")
    );
    assert!(
        store
            .record_extent_flushed(
                s2,
                ep2,
                e2,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 2048,
                    ..Default::default()
                },
                Some("ns/data/2/0_2048.dat"),
            )
            .await
            .expect("flushed s2 after sealed")
    );
    let after_sealed_then_flushed = get_extent(&store, s2, e2).await;
    assert_eq!(after_sealed_then_flushed.state, ExtentState::Flushed);
    assert_eq!(after_sealed_then_flushed.end_offset, 2048);

    // Late duplicate record_extent_sealed must NOT regress Flushed back to Sealed.
    assert!(
        store
            .record_extent_sealed(
                s2,
                ep2,
                e2,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 2048,
                    ..Default::default()
                },
                new_ext2,
                None,
            )
            .await
            .expect("idempotent duplicate seal")
    );
    assert_eq!(get_extent(&store, s2, e2).await.state, ExtentState::Flushed);

    // ── Scenario 3: flushed_twice — idempotent ──────────────────────────────
    let (s3, e3, ep3) = setup_stream_with_active_extent(&store, "scenario3").await;
    assert!(
        store
            .record_extent_sealed(
                s3,
                ep3,
                e3,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 512,
                    ..Default::default()
                },
                ExtentId(e3.0 + 1),
                None,
            )
            .await
            .expect("seal s3")
    );
    assert!(
        store
            .record_extent_flushed(
                s3,
                ep3,
                e3,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 512,
                    ..Default::default()
                },
                Some("ns/data/3/0_512.dat"),
            )
            .await
            .expect("flushed s3 first")
    );
    assert!(
        store
            .record_extent_flushed(
                s3,
                ep3,
                e3,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 512,
                    ..Default::default()
                },
                Some("ns/data/3/0_512.dat"),
            )
            .await
            .expect("flushed s3 second (idempotent)")
    );

    let snap3 = get_extent(&store, s3, e3).await;
    assert_eq!(
        snap3.state,
        ExtentState::Flushed,
        "s3 still Flushed after double notification"
    );
    assert_eq!(snap3.end_offset, 512);

    // ── Scenario 4: flushed_with_wrong_epoch — stale notification skipped ───
    let (s4, e4, ep4) = setup_stream_with_active_extent(&store, "scenario4").await;
    store
        .record_extent_sealed(
            s4,
            ep4,
            e4,
            ExtentBounds {
                start_offset: 0,
                end_offset: 777,
                ..Default::default()
            },
            ExtentId(e4.0 + 1),
            None,
        )
        .await
        .expect("seal s4");
    let wrong_epoch = Epoch(99);
    assert!(
        !store
            .record_extent_flushed(
                s4,
                wrong_epoch,
                e4,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 777,
                    ..Default::default()
                },
                None,
            )
            .await
            .expect("flushed s4 wrong-epoch must not error")
    );

    let snap4 = get_extent(&store, s4, e4).await;
    assert_eq!(
        snap4.state,
        ExtentState::Immutable,
        "s4 must remain Sealed under wrong epoch"
    );
    assert_eq!(snap4.end_offset, 777);

    // ── Scenario 5: truncated / wider / mismatched-start flush rejected ─────
    let (s5, e5, ep5) = setup_stream_with_active_extent(&store, "scenario5").await;
    store
        .record_extent_sealed(
            s5,
            ep5,
            e5,
            ExtentBounds {
                start_offset: 0,
                end_offset: 1000,
                ..Default::default()
            },
            ExtentId(e5.0 + 1),
            None,
        )
        .await
        .expect("seal s5 at 1000");

    // Truncated flush (992 < 1000) must be rejected.
    let truncated_accepted = store
        .record_extent_flushed(
            s5,
            ep5,
            e5,
            ExtentBounds {
                start_offset: 0,
                end_offset: 992,
                ..Default::default()
            },
            Some("chaos/data/5/0_992.dat"),
        )
        .await
        .expect("truncated flush should be ignored without error");
    assert!(
        !truncated_accepted,
        "truncated flush must return Ok(false) to prevent ForwardFlushed broadcast"
    );
    // Wider flush (1005 > 1000) must also be rejected.
    assert!(
        !store
            .record_extent_flushed(
                s5,
                ep5,
                e5,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 1005,
                    ..Default::default()
                },
                Some("chaos/data/5/0_1005.dat"),
            )
            .await
            .unwrap()
    );
    // Mismatched start_offset (1 != 0) must also be rejected.
    assert!(
        !store
            .record_extent_flushed(
                s5,
                ep5,
                e5,
                ExtentBounds {
                    start_offset: 1,
                    end_offset: 1000,
                    ..Default::default()
                },
                Some("chaos/data/5/1_1000.dat"),
            )
            .await
            .unwrap()
    );
    let snap5_truncated = get_extent(&store, s5, e5).await;
    assert_eq!(
        snap5_truncated.state,
        ExtentState::Immutable,
        "mismatched flush must leave extent Sealed"
    );
    assert_eq!(snap5_truncated.end_offset, 1000);
    assert!(
        snap5_truncated.s3_key.is_none(),
        "mismatched s3_key must not be stored"
    );

    // Wrong-epoch flush must also return Ok(false) (#5).
    let wrong_epoch_accepted = store
        .record_extent_flushed(
            s5,
            Epoch(ep5.0 + 1),
            e5,
            ExtentBounds {
                start_offset: 0,
                end_offset: 1000,
                ..Default::default()
            },
            Some("chaos/data/5/0_1000.dat"),
        )
        .await
        .expect("wrong-epoch flush should be skipped without error");
    assert!(
        !wrong_epoch_accepted,
        "wrong-epoch flush must return Ok(false) to prevent ForwardFlushed broadcast"
    );

    // Canonical flush (1000 == 1000) succeeds, returns Ok(true), and stores canonical s3_key.
    let canonical_accepted = store
        .record_extent_flushed(
            s5,
            ep5,
            e5,
            ExtentBounds {
                start_offset: 0,
                end_offset: 1000,
                ..Default::default()
            },
            Some("chaos/data/5/0_1000.dat"),
        )
        .await
        .expect("canonical flush should succeed");
    assert!(
        canonical_accepted,
        "canonical flush must return Ok(true) to authorize ForwardFlushed broadcast"
    );
    let snap5_final = get_extent(&store, s5, e5).await;
    assert_eq!(snap5_final.state, ExtentState::Flushed);
    assert_eq!(snap5_final.end_offset, 1000);
    assert_eq!(
        snap5_final.s3_key.as_deref(),
        Some("chaos/data/5/0_1000.dat")
    );

    // ── Scenario 6: ISSUE-008 — reconcile_extents populates sealed_at ───────
    //
    // Both a newly inserted missing Sealed predecessor AND an existing Active
    // extent transitioned Active → Sealed via reconcile_extents must have a
    // non-NULL `sealed_at` so `get_stale_immutable_extents` selects them for DR flush.
    let (s6, e6_active, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "scenario6-rf2",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:1".to_string(), 0),
                ("127.0.0.1:2".to_string(), 1),
            ],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .expect("create RF=2 stream s6");
    let e6_missing_sealed = ExtentId(e6_active.0 + 1);
    store
        .reconcile_extents(
            s6,
            Epoch(0),
            &[
                (e6_active, 0, 50, ExtentState::Immutable),
                (e6_missing_sealed, 50, 120, ExtentState::Immutable),
            ],
        )
        .await
        .expect("reconcile_extents");

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale = store
        .get_stale_immutable_extents(0)
        .await
        .expect("get_stale_immutable_extents");
    let s6_stale_ids: Vec<ExtentId> = stale
        .into_iter()
        .filter(|r| r.stream_id == s6)
        .map(|r| r.extent_id)
        .collect();
    assert!(
        s6_stale_ids.contains(&e6_active),
        "Active→Sealed reconciled extent must have sealed_at set for DR scan; got {s6_stale_ids:?}"
    );
    assert!(
        s6_stale_ids.contains(&e6_missing_sealed),
        "Newly inserted Sealed reconciled extent must have sealed_at set for DR scan; got {s6_stale_ids:?}"
    );

    // ── Scenario 7: Pillar 3 — missing extent row is rejected (never inserted) ─
    let (s7, e7_1, ep7) = setup_stream_with_active_extent(&store, "scenario7-missing-row").await;
    let missing_eid = ExtentId(e7_1.0 + 5);
    assert!(
        !store
            .record_extent_flushed(
                s7,
                ep7,
                missing_eid,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 100,
                    ..Default::default()
                },
                Some("ns/data/7/0_100.dat"),
            )
            .await
            .expect("missing row flush must not error")
    );
    assert!(
        store
            .get_extents(s7)
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != missing_eid),
        "Pillar 3: missing extent row must never be materialized by record_extent_flushed"
    );

    // ── Scenario 8: Quorum-backed epoch seal reconciles predecessors cleanly ──
    let (s8, e8_1, ep8) = setup_stream_with_active_extent(&store, "scenario8-reconcile").await;
    let e8_2 = ExtentId(e8_1.0 + 1);
    let (res8, _) = store
        .bump_epoch_and_seal_allocate(
            s8,
            ep8,
            &SealedEpochData {
                extent_id: e8_2,
                end_offset: 1500,
                first_timestamp_ms: 2000,
                max_timestamp_ms: 2500,
                reconciled_extents: &[
                    (e8_1, 0, 1000, ExtentState::Immutable, 1000, 1999),
                    (e8_2, 1000, 1500, ExtentState::Immutable, 2000, 2500),
                ],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[("127.0.0.1:2".to_string(), 0)],
            InitialActivation::Ready,
        )
        .await
        .expect("reconciled epoch seal");
    let (e8_3, eff_end8) = match res8 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => (new_extent_id, effective_end_offset),
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(eff_end8, 1500);
    let snap8_1 = get_extent(&store, s8, e8_1).await;
    assert_eq!(snap8_1.state, ExtentState::Immutable);
    assert_eq!((snap8_1.start_offset, snap8_1.end_offset), (0, 1000));
    let snap8_2 = get_extent(&store, s8, e8_2).await;
    assert_eq!(snap8_2.state, ExtentState::Immutable);
    assert_eq!((snap8_2.start_offset, snap8_2.end_offset), (1000, 1500));
    let snap8_3 = get_extent(&store, s8, e8_3).await;
    assert_eq!(snap8_3.start_offset, 1500);
    let sought = store.seek_extent(s8, 1500).await.unwrap().unwrap();
    assert_eq!(sought.extent_id, e8_3.0);

    // ── Scenario 9: blocking.md #13 — empty 0-record sealed extent marked Flushed ──
    let (s9, e9_1, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "scenario9-empty-sealed",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:1".to_string(), 0),
                ("127.0.0.1:2".to_string(), 1),
            ],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .expect("create RF=2 stream s9");
    store
        .bump_epoch_and_seal_allocate(
            s9,
            Epoch(0),
            &SealedEpochData {
                extent_id: e9_1,
                end_offset: 0,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[
                ("127.0.0.1:2".to_string(), 0),
                ("127.0.0.1:3".to_string(), 1),
            ],
            InitialActivation::Pending,
        )
        .await
        .expect("seal 0-record extent");
    let snap9_1 = get_extent(&store, s9, e9_1).await;
    assert_eq!(
        snap9_1.state,
        ExtentState::Flushed,
        "0-record sealed extent must transition directly to Flushed (s3_key=None)"
    );
    assert!(snap9_1.s3_key.is_none());

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale9 = store.get_stale_immutable_extents(0).await.unwrap();
    assert!(
        stale9.iter().all(|r| r.stream_id != s9),
        "0-record sealed extent must never be selected by get_stale_immutable_extents: {stale9:?}"
    );

    // ── Scenario 10: record_extent_sealed preserves explicit start_offset ────
    let (s10, e10_1, ep10) =
        setup_stream_with_active_extent(&store, "scenario10-explicit-start").await;
    let e10_2 = ExtentId(e10_1.0 + 1);
    let e10_3 = ExtentId(e10_1.0 + 2);
    assert!(
        store
            .record_extent_sealed(
                s10,
                ep10,
                e10_1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 1000,
                    ..Default::default()
                },
                e10_2,
                None,
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .record_extent_sealed(
                s10,
                ep10,
                e10_2,
                ExtentBounds {
                    start_offset: 1000,
                    end_offset: 2000,
                    ..Default::default()
                },
                e10_3,
                None,
            )
            .await
            .unwrap()
    );
    let snap10_2 = get_extent(&store, s10, e10_2).await;
    assert_eq!(snap10_2.state, ExtentState::Immutable);
    assert_eq!((snap10_2.start_offset, snap10_2.end_offset), (1000, 2000));
    assert!(
        store
            .record_extent_flushed(
                s10,
                ep10,
                e10_2,
                ExtentBounds {
                    start_offset: 1000,
                    end_offset: 2000,
                    ..Default::default()
                },
                Some("ns/data/10/1000_2000.dat"),
            )
            .await
            .unwrap()
    );
    let snap10_2_flushed = get_extent(&store, s10, e10_2).await;
    assert_eq!(snap10_2_flushed.state, ExtentState::Flushed);
    assert_eq!(
        snap10_2_flushed.s3_key.as_deref(),
        Some("ns/data/10/1000_2000.dat")
    );

    // ── Scenario 11: CARBON-001 / OPUS-001 — fallback seal prunes phantom successor with progress ──
    let (s11, e11_1, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "scenario11-carbon001-phantom-successor",
                replication_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[
                ("127.0.0.1:1".to_string(), 0),
                ("127.0.0.1:2".to_string(), 1),
            ],
            Epoch(0),
            InitialActivation::Ready,
        )
        .await
        .expect("create RF=2 stream s11");
    let e11_2 = ExtentId(e11_1.0 + 1);

    // Primary seals E1 at [0, 100) and opens E2 [100, 100); progress advances E2 to 150.
    assert!(
        store
            .record_extent_sealed(
                s11,
                Epoch(0),
                e11_1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 100,
                    ..Default::default()
                },
                e11_2,
                None,
            )
            .await
            .unwrap()
    );
    store
        .record_extent_progress(s11, Epoch(0), e11_2, 150)
        .await
        .unwrap();

    // Secondary only holds E1 [0, 100); fallback seal resolves (E1, end_offset=100).
    let (res11, _) = store
        .bump_epoch_and_seal_allocate(
            s11,
            Epoch(0),
            &SealedEpochData {
                extent_id: e11_1,
                end_offset: 100,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &common::producer_state::ProducerStateUpdate::Preserve,
            },
            &[
                ("127.0.0.1:2".to_string(), 0),
                ("127.0.0.1:3".to_string(), 1),
            ],
            InitialActivation::Ready,
        )
        .await
        .expect("fallback seal on s11");
    let e11_new = match res11 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_epoch,
            new_extent_id,
            effective_sealed_extent_id,
            effective_end_offset,
        } => {
            assert_eq!(new_epoch, Epoch(1));
            assert_eq!(effective_sealed_extent_id, e11_1);
            assert_eq!(effective_end_offset, 100);
            assert!(
                new_extent_id.0 > e11_2.0,
                "successor extent_id {} must not reuse pruned extent_id {}",
                new_extent_id.0,
                e11_2.0
            );
            new_extent_id
        }
        other => panic!("expected Sealed, got {other:?}"),
    };

    let exts11 = store.get_extents(s11).await.unwrap();
    assert!(
        exts11.iter().all(|e| e.extent_id != e11_2),
        "phantom unreplicated successor E2 [100, 150) must be pruned: {exts11:?}"
    );
    assert_eq!(
        exts11.len(),
        2,
        "expected only E1 and new epoch extent: {exts11:?}"
    );
    assert_eq!((exts11[0].start_offset, exts11[0].end_offset), (0, 100));
    assert_eq!((exts11[1].start_offset, exts11[1].end_offset), (100, 100));

    // Seek at offset 120 must route to Epoch-1 extent e11_new, NEVER phantom E2!
    let sought11 = store.seek_extent(s11, 120).await.unwrap().unwrap();
    assert_eq!(sought11.extent_id, e11_new.0);
    assert_eq!(sought11.epoch, Epoch(1));

    // Stale reconcile_extents from superseded Epoch(0) must be ignored cleanly.
    store
        .reconcile_extents(s11, Epoch(0), &[(e11_2, 100, 150, ExtentState::Immutable)])
        .await
        .unwrap();
    assert!(
        store
            .get_extents(s11)
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != e11_2),
        "reconcile_extents for superseded epoch must not resurrect pruned E2"
    );

    // Stale sealed scan must only contain E1 [0, 100), never phantom E2 [100, 150).
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale11: Vec<_> = store
        .get_stale_immutable_extents(0)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.stream_id == s11)
        .collect();
    assert_eq!(stale11.len(), 1);
    assert_eq!(stale11[0].extent_id, e11_1);
    assert_eq!((stale11[0].start_offset, stale11[0].end_offset), (0, 100));

    // ── Scenario 12: CARBON-005 — get_stale_immutable_extents includes RF=1 S3 streams ──
    let (s12_rf1, e12_1, ep12) =
        setup_stream_with_active_extent(&store, "scenario12-rf1-stale").await;
    assert!(
        store
            .record_extent_sealed(
                s12_rf1,
                ep12,
                e12_1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 42,
                    ..Default::default()
                },
                ExtentId(0),
                None,
            )
            .await
            .unwrap()
    );
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale12: Vec<_> = store
        .get_stale_immutable_extents(0)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.stream_id == s12_rf1)
        .collect();
    assert_eq!(
        stale12.len(),
        1,
        "RF=1 S3 sealed extent must be selected by get_stale_immutable_extents: {stale12:?}"
    );
    assert_eq!(stale12[0].extent_id, e12_1);
    assert_eq!((stale12[0].start_offset, stale12[0].end_offset), (0, 42));

    // ── Scenario 13: CARBON-006 — batched record_extent_progress_batch across >256 rows ──
    let mut batch_streams = Vec::with_capacity(270);
    for i in 0..270u32 {
        let (sid, eid, ep) =
            setup_stream_with_active_extent(&store, &format!("scenario13-batch-{i}")).await;
        batch_streams.push((sid, eid, ep));
    }
    // Seal the last stream so we verify Sealed extents are never mutated by progress batches.
    let (sealed_sid, sealed_eid, sealed_ep) = batch_streams[269];
    assert!(
        store
            .record_extent_sealed(
                sealed_sid,
                sealed_ep,
                sealed_eid,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 10,
                    ..Default::default()
                },
                ExtentId(0),
                None,
            )
            .await
            .unwrap()
    );

    let entries: Vec<common::types::ExtentProgressEntry> = batch_streams
        .iter()
        .enumerate()
        .map(
            |(idx, &(sid, eid, ep))| common::types::ExtentProgressEntry {
                stream_id: sid,
                // Entry 268 uses a wrong epoch -> must be ignored!
                epoch: if idx == 268 { Epoch(99) } else { ep },
                extent_id: eid,
                current_offset: common::types::Offset(100 + idx as u64),
            },
        )
        .collect();
    store
        .record_extent_progress_batch(&entries)
        .await
        .expect("record_extent_progress_batch");

    assert_eq!(
        get_extent(&store, batch_streams[0].0, batch_streams[0].1)
            .await
            .end_offset,
        100
    );
    assert_eq!(
        get_extent(&store, batch_streams[267].0, batch_streams[267].1)
            .await
            .end_offset,
        367
    );
    assert_eq!(
        get_extent(&store, batch_streams[268].0, batch_streams[268].1)
            .await
            .end_offset,
        0,
        "wrong-epoch progress entry must be ignored"
    );
    assert_eq!(
        get_extent(&store, sealed_sid, sealed_eid).await.end_offset,
        10,
        "Sealed extent must not be modified by progress batch"
    );

    // Lower offset regression attempt on entry 0 (50 < 100) must be a no-op.
    store
        .record_extent_progress_batch(&[common::types::ExtentProgressEntry {
            stream_id: batch_streams[0].0,
            epoch: batch_streams[0].2,
            extent_id: batch_streams[0].1,
            current_offset: common::types::Offset(50),
        }])
        .await
        .unwrap();
    assert_eq!(
        get_extent(&store, batch_streams[0].0, batch_streams[0].1)
            .await
            .end_offset,
        100
    );

    // ── Scenario 14: CARBON-013 — same-addr multi-node_id races in update_heartbeat & is_node_alive_by_addr ──
    let shared_addr = "127.0.0.1:41301";
    store
        .register_node_with_incarnation(
            "carbon013-node-a",
            shared_addr,
            100,
            "rack-a",
            "az-a",
            1001,
        )
        .await
        .expect("register node-a");
    // Re-registering a fresh node_id on the exact same addr supersedes node-a (marks it Dead).
    store
        .register_node_with_incarnation(
            "carbon013-node-b",
            shared_addr,
            100,
            "rack-a",
            "az-a",
            1002,
        )
        .await
        .expect("register node-b");

    // Late heartbeat from superseded node-a must NOT revive node-a while node-b owns shared_addr!
    store
        .update_heartbeat("carbon013-node-a")
        .await
        .expect("late heartbeat from node-a must not error");

    assert!(
        store
            .is_node_alive_by_addr(shared_addr)
            .await
            .expect("is_node_alive_by_addr"),
        "CARBON-013: is_node_alive_by_addr must return true when node-b is Alive despite older Dead node-a"
    );

    let alive_at_addr: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_at_addr.len(),
        1,
        "CARBON-013: only one Alive node_id may exist per addr: {alive_at_addr:?}"
    );
    assert_eq!(alive_at_addr[0].node_id, "carbon013-node-b");

    // Attach shared_addr to a stream replica and confirm get_replicas_with_liveness
    // returns exactly 1 row (no duplicate JOIN fanout!).
    let (s14, _e14, _) = store
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "scenario14-same-addr",
                replication_factor: 1,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(shared_addr.to_string(), 0)],
            Epoch(1),
            InitialActivation::Ready,
        )
        .await
        .unwrap();
    let reps14 = store
        .get_replicas_with_liveness(s14, Epoch(1))
        .await
        .unwrap();
    assert_eq!(reps14.len(), 1);
    assert!(reps14[0].is_alive);

    // If node-b is transiently marked Dead (e.g. brief GC pause) and NO other Alive node
    // owns shared_addr, node-b's own heartbeat MUST still restore it to Alive.
    store
        .mark_node_dead("carbon013-node-b")
        .await
        .expect("mark node-b dead");
    assert!(
        !store.is_node_alive_by_addr(shared_addr).await.unwrap(),
        "is_node_alive_by_addr must be false when all rows for addr are Dead"
    );
    store
        .update_heartbeat("carbon013-node-b")
        .await
        .expect("revive node-b via heartbeat");
    assert!(
        store.is_node_alive_by_addr(shared_addr).await.unwrap(),
        "node-b must revive when no other Alive node owns shared_addr"
    );

    // Concurrent heartbeats across multiple Alive nodes + a superseded Dead peer
    // must never deadlock in InnoDB and must never revive the superseded node.
    store
        .register_node_with_incarnation(
            "carbon013-peer-1",
            "127.0.0.1:41302",
            100,
            "rack-a",
            "az-a",
            1003,
        )
        .await
        .expect("register peer-1");
    store
        .register_node_with_incarnation(
            "carbon013-peer-2",
            "127.0.0.1:41303",
            100,
            "rack-a",
            "az-a",
            1004,
        )
        .await
        .expect("register peer-2");

    for _ in 0..30 {
        let (r1, r2, r3, r4) = tokio::join!(
            store.update_heartbeat("carbon013-node-a"),
            store.update_heartbeat("carbon013-node-b"),
            store.update_heartbeat("carbon013-peer-1"),
            store.update_heartbeat("carbon013-peer-2"),
        );
        r1.expect("concurrent superseded heartbeat must not deadlock");
        r2.expect("concurrent node-b heartbeat must not deadlock");
        r3.expect("concurrent peer-1 heartbeat must not deadlock");
        r4.expect("concurrent peer-2 heartbeat must not deadlock");
    }

    let alive_after_concurrent: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_after_concurrent.len(),
        1,
        "superseded node-a must not revive under concurrent heartbeats: {alive_after_concurrent:?}"
    );
    assert_eq!(alive_after_concurrent[0].node_id, "carbon013-node-b");

    // Concurrent revival race when both same-addr rows are Dead: must serialize
    // without deadlock and leave exactly one Alive node_id on shared_addr.
    store
        .mark_node_dead("carbon013-node-b")
        .await
        .expect("mark node-b dead for concurrent revival");
    let (ra, rb) = tokio::join!(
        store.update_heartbeat("carbon013-node-a"),
        store.update_heartbeat("carbon013-node-b"),
    );
    ra.expect("concurrent revival node-a must not deadlock");
    rb.expect("concurrent revival node-b must not deadlock");
    let alive_after_revival: Vec<_> = store
        .get_alive_nodes()
        .await
        .unwrap()
        .into_iter()
        .filter(|n| n.addr == shared_addr)
        .collect();
    assert_eq!(
        alive_after_revival.len(),
        1,
        "concurrent same-addr revival must leave exactly one Alive node_id: {alive_after_revival:?}"
    );

    // ── Scenario 15: Declarative Epoch(0) stream creation & initial allocation on MySQL ──
    let (s15, tr15_0) = store
        .create_stream(
            "scenario15-declarative",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(store.get_stream_epoch(s15).await.unwrap(), Epoch(0));
    assert_eq!(tr15_0.epoch, Epoch(0));
    assert!(tr15_0.new_extent_id.is_none());
    assert!(
        store
            .get_streams_without_mutable_extent()
            .await
            .unwrap()
            .iter()
            .all(|s| s.stream_id != s15),
        "Epoch(0) declarative stream must not appear in SealedOnly scan"
    );

    match store
        .allocate_initial_extent(s15, &[(shared_addr.to_string(), 0)])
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
            assert_eq!(allocated.transition.new_extent_id, Some(ExtentId(1)));
        }
        other => panic!("expected Allocated, got {other:?}"),
    }
    assert!(matches!(
        store
            .allocate_initial_extent(s15, &[(shared_addr.to_string(), 0)])
            .await
            .unwrap(),
        stream_manager::metadata::InitialExtentAllocation::AlreadyAllocated {
            current_epoch: Epoch(1)
        }
    ));
    let targets15 = store.get_stream_cleanup_targets(s15).await.unwrap();
    assert_eq!(targets15.alive_replica_addrs, vec![shared_addr.to_string()]);
    store.delete_stream(s15).await.unwrap();
    assert!(
        store
            .get_stream_by_name("scenario15-declarative")
            .await
            .unwrap()
            .is_none()
    );
}
