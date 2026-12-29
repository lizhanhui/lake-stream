//! Scenarios 8–12: quorum epoch seal reconciliation, 0-record Flushed transitions,
//! explicit `start_offset` persistence, CARBON-001 phantom successor pruning, and
//! CARBON-005 RF=1 stale scan inclusion.

use std::time::Duration;

use common::producer_state::ProducerStateUpdate;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, StorageClass, TimestampType};
use stream_manager::metadata::{
    EpochSealResult, ExtentBounds, InitialActivation, MetadataStore, SealedEpochData, StreamSpec,
};

use crate::{get_extent, setup_stream_with_active_extent};

pub(crate) async fn run(store: &MetadataStore) {
    // ── Scenario 8: Quorum-backed epoch seal reconciles predecessors cleanly ──
    let (s8, e8_1, ep8) = setup_stream_with_active_extent(store, "scenario8-reconcile").await;
    let e8_2 = ExtentId(e8_1.0 + 1);
    let reconciled8 = [
        (e8_1, 0, 1000, ExtentState::Immutable, 1000, 1999),
        (e8_2, 1000, 1500, ExtentState::Immutable, 2000, 2500),
    ];
    let sealed8 = SealedEpochData {
        extent_id: e8_2,
        end_offset: 1500,
        first_timestamp_ms: 2000,
        max_timestamp_ms: 2500,
        reconciled_extents: &reconciled8,
        producer_state: &ProducerStateUpdate::Preserve,
    };
    let (res8, _) = store
        .bump_epoch_and_seal_allocate(
            s8,
            ep8,
            &sealed8,
            &[("127.0.0.1:2".to_string(), 0)],
            InitialActivation::Ready,
        )
        .await
        .expect("reconciled epoch seal");
    let (e8_3, eff_end8) = match res8 {
        EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => (new_extent_id, effective_end_offset),
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(eff_end8, 1500);
    let snap8_1 = get_extent(store, s8, e8_1).await;
    assert_eq!(snap8_1.state, ExtentState::Immutable);
    assert_eq!((snap8_1.start_offset, snap8_1.end_offset), (0, 1000));
    let snap8_2 = get_extent(store, s8, e8_2).await;
    assert_eq!(snap8_2.state, ExtentState::Immutable);
    assert_eq!((snap8_2.start_offset, snap8_2.end_offset), (1000, 1500));
    let snap8_3 = get_extent(store, s8, e8_3).await;
    assert_eq!(snap8_3.start_offset, 1500);
    let sought = store.seek_extent(s8, 1500).await.unwrap().unwrap();
    assert_eq!(sought.extent_id, e8_3.0);

    // ── Scenario 9: blocking.md #13 — empty 0-record sealed extent marked Flushed ──
    let s9_spec = StreamSpec {
        name: "scenario9-empty-sealed",
        replication_factor: 2,
        storage_class: StorageClass::S3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let (s9, e9_1, _) = store
        .create_stream_with_initial_extent(
            &s9_spec,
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
    let sealed9 = SealedEpochData {
        extent_id: e9_1,
        end_offset: 0,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        reconciled_extents: &[],
        producer_state: &ProducerStateUpdate::Preserve,
    };
    store
        .bump_epoch_and_seal_allocate(
            s9,
            Epoch(0),
            &sealed9,
            &[
                ("127.0.0.1:2".to_string(), 0),
                ("127.0.0.1:3".to_string(), 1),
            ],
            InitialActivation::Pending,
        )
        .await
        .expect("seal 0-record extent");
    let snap9_1 = get_extent(store, s9, e9_1).await;
    assert_eq!(
        snap9_1.state,
        ExtentState::Flushed,
        "0-record sealed extent must transition directly to Flushed (s3_key=None)"
    );
    assert!(snap9_1.s3_key.is_none());

    tokio::time::sleep(Duration::from_millis(10)).await;
    let stale9 = store.get_stale_immutable_extents(0).await.unwrap();
    assert!(
        stale9.iter().all(|r| r.stream_id != s9),
        "0-record sealed extent must never be selected by get_stale_immutable_extents: {stale9:?}"
    );

    // ── Scenario 10: record_extent_sealed preserves explicit start_offset ────
    let (s10, e10_1, ep10) =
        setup_stream_with_active_extent(store, "scenario10-explicit-start").await;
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
    let e10_2_bounds = ExtentBounds {
        start_offset: 1000,
        end_offset: 2000,
        ..Default::default()
    };
    assert!(
        store
            .record_extent_sealed(s10, ep10, e10_2, e10_2_bounds, e10_3, None)
            .await
            .unwrap()
    );
    let snap10_2 = get_extent(store, s10, e10_2).await;
    assert_eq!(snap10_2.state, ExtentState::Immutable);
    assert_eq!((snap10_2.start_offset, snap10_2.end_offset), (1000, 2000));
    assert!(
        store
            .record_extent_flushed(
                s10,
                ep10,
                e10_2,
                e10_2_bounds,
                Some("ns/data/10/1000_2000.dat"),
            )
            .await
            .unwrap()
    );
    let snap10_2_flushed = get_extent(store, s10, e10_2).await;
    assert_eq!(snap10_2_flushed.state, ExtentState::Flushed);
    assert_eq!(
        snap10_2_flushed.s3_key.as_deref(),
        Some("ns/data/10/1000_2000.dat")
    );

    // ── Scenario 11: CARBON-001 / OPUS-001 — fallback seal prunes phantom successor with progress ──
    let s11_spec = StreamSpec {
        name: "scenario11-carbon001-phantom-successor",
        replication_factor: 2,
        storage_class: StorageClass::S3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let (s11, e11_1, _) = store
        .create_stream_with_initial_extent(
            &s11_spec,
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
    let sealed11 = SealedEpochData {
        extent_id: e11_1,
        end_offset: 100,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        reconciled_extents: &[],
        producer_state: &ProducerStateUpdate::Preserve,
    };
    let (res11, _) = store
        .bump_epoch_and_seal_allocate(
            s11,
            Epoch(0),
            &sealed11,
            &[
                ("127.0.0.1:2".to_string(), 0),
                ("127.0.0.1:3".to_string(), 1),
            ],
            InitialActivation::Ready,
        )
        .await
        .expect("fallback seal on s11");
    let e11_new = match res11 {
        EpochSealResult::Sealed {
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
    tokio::time::sleep(Duration::from_millis(10)).await;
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
        setup_stream_with_active_extent(store, "scenario12-rf1-stale").await;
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
    tokio::time::sleep(Duration::from_millis(10)).await;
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
}
