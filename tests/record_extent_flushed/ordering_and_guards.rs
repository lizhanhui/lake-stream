//! Scenarios 1–7: causal `Sealed -> Flushed` ordering, out-of-order rejection,
//! idempotent double-flush, epoch/offset-range guards, `reconcile_extents`, and
//! missing-row rejection.

use std::time::Duration;

use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, StorageClass, TimestampType};
use stream_manager::metadata::{ExtentBounds, InitialActivation, MetadataStore, StreamSpec};

use crate::{get_extent, setup_stream_with_active_extent};

pub(crate) async fn run(store: &MetadataStore) {
    // ── Scenario 1: sealed_then_flushed — baseline causal ordering ──────────
    let (s1, e1, ep1) = setup_stream_with_active_extent(store, "scenario1").await;
    let new_ext1 = ExtentId(e1.0 + 1);
    let s1_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 1000,
        first_timestamp_ms: 1000,
        max_timestamp_ms: 2000,
    };
    assert!(
        store
            .record_extent_sealed(s1, ep1, e1, s1_bounds, new_ext1, None)
            .await
            .expect("sealed s1")
    );
    assert!(
        store
            .record_extent_flushed(s1, ep1, e1, s1_bounds, Some("ns/data/1/0_1000.dat"))
            .await
            .expect("flushed s1")
    );

    let snap = get_extent(store, s1, e1).await;
    assert_eq!(snap.state, ExtentState::Flushed, "s1 final state");
    assert_eq!(snap.start_offset, 0, "s1 start_offset");
    assert_eq!(snap.end_offset, 1000, "s1 end_offset");
    assert_eq!(snap.epoch, ep1);
    assert_eq!(snap.s3_key.as_deref(), Some("ns/data/1/0_1000.dat"));

    // Explicit start_offset on autonomous successor & SealedOnly (new_extent_id=0).
    let (s1b, e1b, ep1b) = setup_stream_with_active_extent(store, "scenario1b").await;
    let s1b_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 500,
        ..Default::default()
    };
    assert!(
        store
            .record_extent_sealed(s1b, ep1b, e1b, s1b_bounds, ExtentId(0), None)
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
            .record_extent_sealed(s1b, Epoch(99), e1b, s1b_bounds, ExtentId(0), None)
            .await
            .expect("stale seal returns Ok(false)")
    );

    // ── Scenario 2: flushed_on_active_rejected (Pillar 3 strict causal guard) ─
    //
    // Sequence: record_extent_flushed arrives while row is still Active -> must be
    // rejected (`Ok(false)`), leaving row Active. After record_extent_sealed moves
    // it to Sealed, record_extent_flushed transitions Sealed → Flushed cleanly.
    let (s2, e2, ep2) = setup_stream_with_active_extent(store, "scenario2").await;
    let new_ext2 = ExtentId(e2.0 + 1);
    let s2_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 2048,
        ..Default::default()
    };
    assert_eq!(get_extent(store, s2, e2).await.state, ExtentState::Mutable);

    let active_accepted = store
        .record_extent_flushed(s2, ep2, e2, s2_bounds, None)
        .await
        .expect("flushed on Active must not error");
    assert!(
        !active_accepted,
        "Pillar 3: Active → Flushed out-of-order transition must be rejected"
    );
    assert_eq!(get_extent(store, s2, e2).await.state, ExtentState::Mutable);

    assert!(
        store
            .record_extent_sealed(s2, ep2, e2, s2_bounds, new_ext2, None)
            .await
            .expect("sealed s2")
    );
    assert!(
        store
            .record_extent_flushed(s2, ep2, e2, s2_bounds, Some("ns/data/2/0_2048.dat"))
            .await
            .expect("flushed s2 after sealed")
    );
    let after_sealed_then_flushed = get_extent(store, s2, e2).await;
    assert_eq!(after_sealed_then_flushed.state, ExtentState::Flushed);
    assert_eq!(after_sealed_then_flushed.end_offset, 2048);

    // Late duplicate record_extent_sealed must NOT regress Flushed back to Sealed.
    assert!(
        store
            .record_extent_sealed(s2, ep2, e2, s2_bounds, new_ext2, None)
            .await
            .expect("idempotent duplicate seal")
    );
    assert_eq!(get_extent(store, s2, e2).await.state, ExtentState::Flushed);

    // ── Scenario 3: flushed_twice — idempotent ──────────────────────────────
    let (s3, e3, ep3) = setup_stream_with_active_extent(store, "scenario3").await;
    let s3_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 512,
        ..Default::default()
    };
    assert!(
        store
            .record_extent_sealed(s3, ep3, e3, s3_bounds, ExtentId(e3.0 + 1), None)
            .await
            .expect("seal s3")
    );
    assert!(
        store
            .record_extent_flushed(s3, ep3, e3, s3_bounds, Some("ns/data/3/0_512.dat"))
            .await
            .expect("flushed s3 first")
    );
    assert!(
        store
            .record_extent_flushed(s3, ep3, e3, s3_bounds, Some("ns/data/3/0_512.dat"))
            .await
            .expect("flushed s3 second (idempotent)")
    );

    let snap3 = get_extent(store, s3, e3).await;
    assert_eq!(
        snap3.state,
        ExtentState::Flushed,
        "s3 still Flushed after double notification"
    );
    assert_eq!(snap3.end_offset, 512);

    // ── Scenario 4: flushed_with_wrong_epoch — stale notification skipped ───
    let (s4, e4, ep4) = setup_stream_with_active_extent(store, "scenario4").await;
    let s4_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 777,
        ..Default::default()
    };
    store
        .record_extent_sealed(s4, ep4, e4, s4_bounds, ExtentId(e4.0 + 1), None)
        .await
        .expect("seal s4");
    let wrong_epoch = Epoch(99);
    assert!(
        !store
            .record_extent_flushed(s4, wrong_epoch, e4, s4_bounds, None)
            .await
            .expect("flushed s4 wrong-epoch must not error")
    );

    let snap4 = get_extent(store, s4, e4).await;
    assert_eq!(
        snap4.state,
        ExtentState::Immutable,
        "s4 must remain Sealed under wrong epoch"
    );
    assert_eq!(snap4.end_offset, 777);

    // ── Scenario 5: truncated / wider / mismatched-start flush rejected ─────
    let (s5, e5, ep5) = setup_stream_with_active_extent(store, "scenario5").await;
    let s5_bounds = ExtentBounds {
        start_offset: 0,
        end_offset: 1000,
        ..Default::default()
    };
    store
        .record_extent_sealed(s5, ep5, e5, s5_bounds, ExtentId(e5.0 + 1), None)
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
    let snap5_truncated = get_extent(store, s5, e5).await;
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
            s5_bounds,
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
        .record_extent_flushed(s5, ep5, e5, s5_bounds, Some("chaos/data/5/0_1000.dat"))
        .await
        .expect("canonical flush should succeed");
    assert!(
        canonical_accepted,
        "canonical flush must return Ok(true) to authorize ForwardFlushed broadcast"
    );
    let snap5_final = get_extent(store, s5, e5).await;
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
    let s6_spec = StreamSpec {
        name: "scenario6-rf2",
        replication_factor: 2,
        storage_class: StorageClass::S3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let (s6, e6_active, _) = store
        .create_stream_with_initial_extent(
            &s6_spec,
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

    tokio::time::sleep(Duration::from_millis(10)).await;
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
    let (s7, e7_1, ep7) = setup_stream_with_active_extent(store, "scenario7-missing-row").await;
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
}
