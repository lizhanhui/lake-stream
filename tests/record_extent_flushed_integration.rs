//! Integration tests for `MetadataStore::record_extent_flushed`.
//!
//! `UpdateExtentSealed` and `UpdateExtentFlushed` are independent fire-and-forget
//! notifications. Their relative ordering at Stream Manager is not guaranteed
//! (channel backpressure `try_send` drops, SM reconnect between frames, SM
//! failover splitting the pair). `record_extent_flushed` must therefore be an
//! upsert that drives the extent row to `Flushed` from any starting state.
//!
//! MySQL connection: inherited from `StreamManagerConfig::default().mysql_url()`.
//!
//! All scenarios run in a single `#[serial]` test to avoid races on shared tables.

mod support;

use common::config::StreamManagerConfig;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, StorageClass, StreamId};
use serial_test::serial;
use stream_manager::metadata::MetadataStore;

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
    let (stream_id, extent_id) = store
        .create_stream_with_initial_extent(
            name,
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
            0,
            &[("127.0.0.1:1".to_string(), 0)],
            epoch,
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

    // ── Scenario 1: sealed_then_flushed — baseline, no regression ───────────
    //
    // Sequence: record_extent_sealed → record_extent_flushed. Row starts
    // Active, transitions to Sealed, then to Flushed. Offsets set by seal.
    let (s1, e1, ep1) = setup_stream_with_active_extent(&store, "scenario1").await;
    let new_ext1 = ExtentId(e1.0 + 1);
    store
        .record_extent_sealed(s1, ep1, e1, 1000, new_ext1)
        .await
        .expect("sealed s1");
    store
        .record_extent_flushed(s1, ep1, e1, 0, 1000, None)
        .await
        .expect("flushed s1");

    let snap = get_extent(&store, s1, e1).await;
    assert_eq!(snap.state, ExtentState::Flushed, "s1 final state");
    assert_eq!(snap.start_offset, 0, "s1 start_offset");
    assert_eq!(snap.end_offset, 1000, "s1 end_offset");
    assert_eq!(snap.epoch, ep1);

    // ── Scenario 2: flushed_then_sealed — out-of-order race ─────────────────
    //
    // Sequence: record_extent_flushed arrives FIRST (row is still Active),
    // record_extent_sealed arrives later. The flushed handler must upsert the
    // row directly to Flushed. The later sealed handler must NOT regress the
    // state.
    let (s2, e2, ep2) = setup_stream_with_active_extent(&store, "scenario2").await;
    let new_ext2 = ExtentId(e2.0 + 1);

    // At this point e2 is Active.
    assert_eq!(get_extent(&store, s2, e2).await.state, ExtentState::Active);

    store
        .record_extent_flushed(s2, ep2, e2, 0, 2048, None)
        .await
        .expect("flushed s2 out-of-order");

    let after_flushed = get_extent(&store, s2, e2).await;
    assert_eq!(
        after_flushed.state,
        ExtentState::Flushed,
        "s2 after out-of-order flushed"
    );
    assert_eq!(
        after_flushed.end_offset, 2048,
        "s2 adopted end_offset from flush notification"
    );

    // Now the late sealed notification arrives.
    store
        .record_extent_sealed(s2, ep2, e2, 2048, new_ext2)
        .await
        .expect("sealed s2 late");

    let after_late_sealed = get_extent(&store, s2, e2).await;
    assert_eq!(
        after_late_sealed.state,
        ExtentState::Flushed,
        "s2 must stay Flushed after late sealed"
    );
    assert_eq!(after_late_sealed.end_offset, 2048);

    // ── Scenario 3: flushed_twice — idempotent ──────────────────────────────
    let (s3, e3, ep3) = setup_stream_with_active_extent(&store, "scenario3").await;
    store
        .record_extent_flushed(s3, ep3, e3, 0, 512, None)
        .await
        .expect("flushed s3 first");
    store
        .record_extent_flushed(s3, ep3, e3, 0, 512, None)
        .await
        .expect("flushed s3 second (idempotent)");

    let snap3 = get_extent(&store, s3, e3).await;
    assert_eq!(
        snap3.state,
        ExtentState::Flushed,
        "s3 still Flushed after double notification"
    );
    assert_eq!(snap3.end_offset, 512);

    // ── Scenario 4: flushed_with_wrong_epoch — stale notification skipped ───
    //
    // The extent's epoch is 0. A flush notification carrying a different
    // epoch must be ignored (both the stream-epoch and extent-epoch guards).
    let (s4, e4, _ep4) = setup_stream_with_active_extent(&store, "scenario4").await;
    let wrong_epoch = Epoch(99);
    store
        .record_extent_flushed(s4, wrong_epoch, e4, 0, 777, None)
        .await
        .expect("flushed s4 wrong-epoch must not error");

    let snap4 = get_extent(&store, s4, e4).await;
    assert_eq!(
        snap4.state,
        ExtentState::Active,
        "s4 must remain Active under wrong epoch"
    );
    assert_eq!(
        snap4.end_offset, 0,
        "s4 end_offset unchanged under wrong epoch"
    );

    // ── Scenario 5: truncated flush on Sealed extent rejected ───────────────
    //
    // Regression test for ChaosBlade P2: a lagging Secondary promoted to Primary
    // in a newer epoch must never mark a Sealed extent Flushed with a truncated
    // end_offset < authoritative DB end_offset; only the canonical flush may
    // finalize Sealed → Flushed.
    let (s5, e5, ep5) = setup_stream_with_active_extent(&store, "scenario5").await;
    store
        .record_extent_sealed(s5, ep5, e5, 1000, ExtentId(e5.0 + 1))
        .await
        .expect("seal s5 at 1000");

    // Truncated flush (992 < 1000) must be rejected — returns Ok(false) so SM
    // does NOT broadcast ForwardFlushed, and extent remains Sealed (#5).
    let truncated_accepted = store
        .record_extent_flushed(s5, ep5, e5, 0, 992, Some("chaos/data/5/0_992.dat"))
        .await
        .expect("truncated flush should be ignored without error");
    assert!(
        !truncated_accepted,
        "truncated flush must return Ok(false) to prevent ForwardFlushed broadcast"
    );
    let snap5_truncated = get_extent(&store, s5, e5).await;
    assert_eq!(
        snap5_truncated.state,
        ExtentState::Sealed,
        "truncated flush must leave extent Sealed"
    );
    assert_eq!(snap5_truncated.end_offset, 1000);
    assert!(
        snap5_truncated.s3_key.is_none(),
        "truncated s3_key must not be stored"
    );

    // Wrong-epoch flush must also return Ok(false) (#5).
    let wrong_epoch_accepted = store
        .record_extent_flushed(
            s5,
            Epoch(ep5.0 + 1),
            e5,
            0,
            1000,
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
        .record_extent_flushed(s5, ep5, e5, 0, 1000, Some("chaos/data/5/0_1000.dat"))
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
    // non-NULL `sealed_at` so `get_stale_sealed_extents` selects them for DR flush.
    let (s6, e6_active) = store
        .create_stream_with_initial_extent(
            "scenario6-rf2",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
            0,
            &[
                ("127.0.0.1:1".to_string(), 0),
                ("127.0.0.1:2".to_string(), 1),
            ],
            Epoch(0),
        )
        .await
        .expect("create RF=2 stream s6");
    let e6_missing_sealed = ExtentId(e6_active.0 + 1);
    store
        .reconcile_extents(
            s6,
            Epoch(0),
            &[
                (e6_active, 0, 50, ExtentState::Sealed),
                (e6_missing_sealed, 50, 120, ExtentState::Sealed),
            ],
        )
        .await
        .expect("reconcile_extents");

    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    let stale = store
        .get_stale_sealed_extents(0)
        .await
        .expect("get_stale_sealed_extents");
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

    // ── Scenario 7: blocking.md #6 — fallback seal after unreplicated rollover ──
    //
    // Autonomous rollover persisted ext1 = Sealed [0, 1000) and ext2 = Active [1000, 1000).
    // Fallback quorum resolves (ext1, 950). bump_epoch_and_seal_allocate must prune
    // unreplicated ext2, lower ext1 to [0, 950), and start ext3 at 950 with NO overlap.
    let (s7, e7_1, ep7) = setup_stream_with_active_extent(&store, "scenario7-overlap").await;
    store.mark_extent_primary_ready(s7, e7_1).await.unwrap();
    let e7_2 = ExtentId(e7_1.0 + 1);
    store
        .record_extent_sealed(s7, ep7, e7_1, 1000, e7_2)
        .await
        .expect("autonomous rollover seal at 1000");

    let res7 = store
        .bump_epoch_and_seal_allocate(s7, ep7, e7_1, 950, &[("127.0.0.1:2".to_string(), 0)], &[])
        .await
        .expect("fallback seal at 950");
    let (e7_3, eff_end7) = match res7 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => (new_extent_id, effective_end_offset),
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(eff_end7, 950);
    store.mark_extent_primary_ready(s7, e7_3).await.unwrap();

    let s7_extents = store.get_extents(s7).await.unwrap();
    assert!(
        s7_extents.iter().all(|e| e.extent_id != e7_2),
        "unreplicated successor ext2 must be pruned: {s7_extents:?}"
    );
    let snap7_1 = get_extent(&store, s7, e7_1).await;
    assert_eq!(snap7_1.state, ExtentState::Sealed);
    assert_eq!(
        snap7_1.end_offset, 950,
        "ext1 end_offset must be lowered to 950"
    );
    let snap7_3 = get_extent(&store, s7, e7_3).await;
    assert_eq!(snap7_3.start_offset, 950);
    // seek(950) MUST resolve to new active ext3 (not overlapping ext1)!
    let sought = store.seek_extent(s7, 950).await.unwrap().unwrap();
    assert_eq!(sought.extent_id, e7_3.0);

    // ── Scenario 8: blocking.md #6 — fallback seal clamps above Flushed S3 floor ──
    let (s8, e8_1, ep8) = setup_stream_with_active_extent(&store, "scenario8-flushed-floor").await;
    store
        .record_extent_flushed(s8, ep8, e8_1, 0, 1000, Some("ns/data/8/0_1000.dat"))
        .await
        .unwrap();
    let res8 = store
        .bump_epoch_and_seal_allocate(s8, ep8, e8_1, 950, &[("127.0.0.1:2".to_string(), 0)], &[])
        .await
        .expect("fallback seal with flushed floor");
    let (e8_2, eff_end8) = match res8 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => (new_extent_id, effective_end_offset),
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(
        eff_end8, 1000,
        "fallback seal must clamp effective_end_offset up to Flushed S3 floor 1000"
    );
    let snap8_2 = get_extent(&store, s8, e8_2).await;
    assert_eq!(snap8_2.start_offset, 1000);

    // ── Scenario 9: blocking.md #13 — empty 0-record sealed extent marked Flushed ──
    let (s9, e9_1) = store
        .create_stream_with_initial_extent(
            "scenario9-empty-sealed",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
            0,
            &[
                ("127.0.0.1:1".to_string(), 0),
                ("127.0.0.1:2".to_string(), 1),
            ],
            Epoch(0),
        )
        .await
        .expect("create RF=2 stream s9");
    store
        .bump_epoch_and_seal_allocate(
            s9,
            Epoch(0),
            e9_1,
            0,
            &[
                ("127.0.0.1:2".to_string(), 0),
                ("127.0.0.1:3".to_string(), 1),
            ],
            &[],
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
    let stale9 = store.get_stale_sealed_extents(0).await.unwrap();
    assert!(
        stale9.iter().all(|r| r.stream_id != s9),
        "0-record sealed extent must never be selected by get_stale_sealed_extents: {stale9:?}"
    );

    // ── Scenario 10: ISSUE5-001 — reject longer flush & deleted old-epoch resurrection ──
    //
    // E1 rolled over autonomously to [0, 10) + E2 [10, 10); fallback seal lowered E1
    // to [0, 4), pruned E2, and bumped epoch 0 -> 1.
    // 1. Late flush for E1 with wider range [0, 10) MUST be rejected (Ok(false)).
    // 2. Late flush for deleted E2 in old epoch 0 MUST NOT re-insert E2 (Ok(false)).
    // 3. Authoritative flush for E1 [0, 4) succeeds (Ok(true)).
    let (s10, e10_1, ep10) = setup_stream_with_active_extent(&store, "scenario10-issue5").await;
    let e10_2 = ExtentId(e10_1.0 + 1);
    store
        .record_extent_sealed(s10, ep10, e10_1, 10, e10_2)
        .await
        .unwrap();
    store
        .bump_epoch_and_seal_allocate(s10, ep10, e10_1, 4, &[("127.0.0.1:2".to_string(), 0)], &[])
        .await
        .unwrap();

    // 1. Longer flush [0, 10) != DB [0, 4) -> rejected!
    let wider_accepted = store
        .record_extent_flushed(s10, ep10, e10_1, 0, 10, Some("ns/data/10/0_10.dat"))
        .await
        .unwrap();
    assert!(
        !wider_accepted,
        "ISSUE5-001: flush longer than lowered DB end_offset (10 > 4) must be rejected"
    );
    let snap10_1 = get_extent(&store, s10, e10_1).await;
    assert_eq!(snap10_1.state, ExtentState::Sealed);
    assert_eq!(snap10_1.end_offset, 4);
    assert!(snap10_1.s3_key.is_none());

    // 2. Deleted E2 in old epoch 0 (< stream current epoch 1) -> NOT re-inserted!
    let zombie_accepted = store
        .record_extent_flushed(s10, ep10, e10_2, 10, 12, Some("ns/data/10/10_12.dat"))
        .await
        .unwrap();
    assert!(
        !zombie_accepted,
        "ISSUE5-001: missing old-epoch extent E2 must NOT be re-inserted by flush notification"
    );
    assert!(
        store
            .get_extents(s10)
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != e10_2),
        "deleted E2 must remain absent from extent table"
    );

    // 3. Exact authoritative flush [0, 4) -> accepted!
    let exact_accepted = store
        .record_extent_flushed(s10, ep10, e10_1, 0, 4, Some("ns/data/10/0_4.dat"))
        .await
        .unwrap();
    assert!(exact_accepted);
    let snap10_final = get_extent(&store, s10, e10_1).await;
    assert_eq!(snap10_final.state, ExtentState::Flushed);
    assert_eq!(snap10_final.s3_key.as_deref(), Some("ns/data/10/0_4.dat"));

    // ── Scenario 11: ISSUE5-002 — lower Sealed E1 even when clamped up to Flushed E2 ──
    //
    // Primary rolled E1 Sealed [0, 1000) -> E2 Flushed [1000, 2000) -> E3 Active [2000, 2000).
    // Secondary only holds E1 [0, 950). Fallback seal clamps new epoch start to E2's
    // Flushed end (2000), prunes E3, AND lowers E1 to [0, 950) so Secondary's DR flush
    // completes canonically instead of retrying partial uploads forever.
    let (s11, e11_1, ep11) = setup_stream_with_active_extent(&store, "scenario11-issue5-002").await;
    let e11_2 = ExtentId(e11_1.0 + 1);
    let e11_3 = ExtentId(e11_1.0 + 2);
    store
        .record_extent_sealed(s11, ep11, e11_1, 1000, e11_2)
        .await
        .unwrap();
    store
        .record_extent_sealed(s11, ep11, e11_2, 2000, e11_3)
        .await
        .unwrap();
    assert!(
        store
            .record_extent_flushed(
                s11,
                ep11,
                e11_2,
                1000,
                2000,
                Some("ns/data/11/1000_2000.dat")
            )
            .await
            .unwrap()
    );

    let res11 = store
        .bump_epoch_and_seal_allocate(
            s11,
            ep11,
            e11_1,
            950,
            &[("127.0.0.1:2".to_string(), 0)],
            &[],
        )
        .await
        .unwrap();
    let (e11_4, eff_end11) = match res11 {
        stream_manager::metadata::EpochSealResult::Sealed {
            new_extent_id,
            effective_end_offset,
            ..
        } => (new_extent_id, effective_end_offset),
        other => panic!("expected Sealed, got {other:?}"),
    };
    assert_eq!(
        eff_end11, 2000,
        "successor must start at Flushed E2 end 2000"
    );

    let snap11_1 = get_extent(&store, s11, e11_1).await;
    assert_eq!(snap11_1.state, ExtentState::Sealed);
    assert_eq!(
        snap11_1.end_offset, 950,
        "ISSUE5-002: lower Sealed E1 must be lowered to 950 so Secondary DR flush can succeed"
    );
    let snap11_2 = get_extent(&store, s11, e11_2).await;
    assert_eq!(snap11_2.state, ExtentState::Flushed);
    assert_eq!(snap11_2.end_offset, 2000);
    assert!(
        store
            .get_extents(s11)
            .await
            .unwrap()
            .iter()
            .all(|e| e.extent_id != e11_3),
        "unreplicated Active E3 must be pruned"
    );
    let snap11_4 = get_extent(&store, s11, e11_4).await;
    assert_eq!(snap11_4.start_offset, 2000);

    // Secondary's DR flush of E1 [0, 950) now succeeds canonically!
    assert!(
        store
            .record_extent_flushed(s11, ep11, e11_1, 0, 950, Some("ns/data/11/0_950.dat"))
            .await
            .unwrap()
    );
    assert_eq!(
        get_extent(&store, s11, e11_1).await.state,
        ExtentState::Flushed
    );
}
