use super::*;

fn seq(pid: i64, epoch: i16, base: i32) -> EntrySequence {
    EntrySequence {
        producer_id: pid,
        producer_epoch: epoch,
        base_sequence: base,
    }
}

#[test]
fn sequence_wraparound_at_i32_max() {
    assert_eq!(increment_sequence(0, 1), 1);
    assert_eq!(increment_sequence(i32::MAX, 0), i32::MAX);
    assert_eq!(increment_sequence(i32::MAX, 1), 0);
    assert_eq!(increment_sequence(i32::MAX - 2, 5), 2);

    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;
    // Bootstrap at 0, then simulate advancing near i32::MAX.
    tbl.record_committed(seq(1000, 0, i32::MAX - 2), 100, 3, 500, 1_000, exp);
    // Last seq was i32::MAX; next expected must wrap to 0!
    assert_eq!(
        tbl.check_entry(seq(1000, 0, 0), 2, 1_001, exp),
        SequenceCheck::AcceptNext
    );
    tbl.record_committed(seq(1000, 0, 0), 103, 2, 501, 1_001, exp);
    // Retry across the wraparound boundary deduplicates cleanly.
    assert_eq!(
        tbl.check_entry(seq(1000, 0, i32::MAX - 2), 3, 1_002, exp),
        SequenceCheck::Duplicate(ProducerBatchMeta {
            producer_epoch: 0,
            first_seq: i32::MAX - 2,
            last_seq: i32::MAX,
            base_offset: 100,
            offset_span: 3,
            timestamp_ms: 500,
        })
    );
    assert_eq!(
        tbl.check_entry(seq(1000, 0, 2), 1, 1_002, exp),
        SequenceCheck::AcceptNext
    );
}

#[test]
fn five_batch_window_dedup_and_eviction() {
    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;

    // Unknown producer with non-zero sequence -> UnknownProducerId.
    assert!(matches!(
        tbl.check_entry(seq(1000, 0, 1), 1, 100, exp),
        SequenceCheck::Reject {
            code: ErrorCode::UnknownProducerId,
            ..
        }
    ));

    // Append 6 batches (span = 2 each: seqs 0..2, 2..4, 4..6, 6..8, 8..10, 10..12).
    for i in 0..6u32 {
        let s = (i * 2) as i32;
        let expected_check = if i == 0 {
            SequenceCheck::AcceptNew
        } else {
            SequenceCheck::AcceptNext
        };
        assert_eq!(
            tbl.check_entry(seq(1000, 0, s), 2, 100 + i as u64, exp),
            expected_check
        );
        tbl.record_committed(
            seq(1000, 0, s),
            (i * 2) as u64,
            2,
            1_000 + i as u64,
            100 + i as u64,
            exp,
        );
    }

    // Batches 1..=5 are in the 5-batch dedup window.
    for i in 1..6u32 {
        let s = (i * 2) as i32;
        assert_eq!(
            tbl.check_entry(seq(1000, 0, s), 2, 200, exp),
            SequenceCheck::Duplicate(ProducerBatchMeta {
                producer_epoch: 0,
                first_seq: s,
                last_seq: s + 1,
                base_offset: (i * 2) as u64,
                offset_span: 2,
                timestamp_ms: 1_000 + i as u64,
            })
        );
    }

    // Batch 0 was evicted from the 5-batch window -> OutOfOrderSequence.
    assert!(matches!(
        tbl.check_entry(seq(1000, 0, 0), 2, 200, exp),
        SequenceCheck::Reject {
            code: ErrorCode::OutOfOrderSequence,
            ..
        }
    ));
}

#[test]
fn epoch_bump_and_truncation_rollback() {
    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;

    tbl.record_committed(seq(1000, 0, 0), 0, 3, 100, 10, exp);
    tbl.record_committed(seq(1000, 0, 3), 3, 2, 101, 11, exp);

    // Stale epoch rejected.
    assert!(matches!(
        tbl.check_entry(seq(1000, 0, 0), 1, 12, exp),
        SequenceCheck::Reject {
            code: ErrorCode::OutOfOrderSequence,
            ..
        }
    ));

    // Epoch bump with non-zero base_seq rejected.
    assert!(matches!(
        tbl.check_entry(seq(1000, 1, 1), 1, 12, exp),
        SequenceCheck::Reject {
            code: ErrorCode::OutOfOrderSequence,
            ..
        }
    ));

    // Epoch bump with base_seq == 0 accepted.
    assert_eq!(
        tbl.check_entry(seq(1000, 1, 0), 2, 12, exp),
        SequenceCheck::AcceptEpochBump
    );
    tbl.record_committed(seq(1000, 1, 0), 5, 2, 102, 12, exp);

    // Old epoch 0 is now InvalidProducerEpoch.
    assert!(matches!(
        tbl.check_entry(seq(1000, 0, 5), 1, 13, exp),
        SequenceCheck::Reject {
            code: ErrorCode::InvalidProducerEpoch,
            ..
        }
    ));

    // Simulate fallback seal truncating uncommitted offset >= 5: must roll back to epoch 0!
    tbl.truncate_from_offset(5);
    assert_eq!(tbl.get(1000).unwrap().producer_epoch, 0);
    assert_eq!(tbl.get(1000).unwrap().batches.len(), 2);
    assert_eq!(
        tbl.check_entry(seq(1000, 0, 5), 1, 14, exp),
        SequenceCheck::AcceptNext
    );
    assert_eq!(
        tbl.check_entry(seq(1000, 1, 0), 2, 14, exp),
        SequenceCheck::AcceptEpochBump
    );
}

#[test]
fn batch_plan_handles_all_new_all_dup_prefix_dup_and_atomic_reject() {
    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;
    tbl.record_committed(seq(1000, 0, 0), 10, 2, 500, 1, exp);
    tbl.record_committed(seq(1000, 0, 2), 12, 3, 505, 2, exp);

    // All duplicate
    let p = tbl
        .plan_batch(&[(2, seq(1000, 0, 0)), (3, seq(1000, 0, 2))], 3, exp)
        .unwrap();
    assert_eq!(
        p,
        BatchSequencePlan::AllDuplicate {
            first_base_offset: 10,
            last_offset: 14,
            total_span: 5,
            max_timestamp_ms: 505,
        }
    );

    // Prefix duplicate + new suffix
    let p = tbl
        .plan_batch(
            &[
                (2, seq(1000, 0, 0)),
                (3, seq(1000, 0, 2)),
                (4, seq(1000, 0, 5)),
                (1, seq(1000, 0, 9)),
            ],
            3,
            exp,
        )
        .unwrap();
    assert_eq!(
        p,
        BatchSequencePlan::PrefixDuplicate {
            skip_count: 2,
            first_base_offset: 10,
            prefix_span: 5,
            prefix_end_offset: 15,
            prefix_max_ts: 505,
        }
    );

    // Atomic reject when second entry is out of order (gap: 5..7 then 8)
    let err = tbl
        .plan_batch(&[(2, seq(1000, 0, 5)), (1, seq(1000, 0, 8))], 3, exp)
        .unwrap_err();
    assert_eq!(err.0, ErrorCode::OutOfOrderSequence);
}

#[test]
fn two_uncommitted_epoch_bumps_roll_back_to_committed_epoch_0() {
    // IDP-001: Epoch 0 committed at [0, 5), Epoch 1 uncommitted at [5, 7),
    // Epoch 2 uncommitted at [7, 9). Fallback seal at 5 must restore Epoch 0!
    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;

    tbl.record_committed(seq(1000, 0, 0), 0, 3, 100, 10, exp);
    tbl.record_committed(seq(1000, 0, 3), 3, 2, 101, 11, exp);
    // First uncommitted client bump (epoch 1)
    tbl.record_committed(seq(1000, 1, 0), 5, 2, 102, 12, exp);
    // Second uncommitted client bump (epoch 2)
    tbl.record_committed(seq(1000, 2, 0), 7, 2, 103, 13, exp);

    // Snapshot before truncation must also preserve the full rollback stack!
    let raw_snap = tbl.encode_snapshot(None, 14, exp).unwrap();
    let decoded = ProducerStateTable::decode_snapshot(&raw_snap).unwrap();
    assert_eq!(decoded, tbl);

    // Truncate blob at offset 5 (simulating SM fallback seal) -> restores Epoch 0!
    let sealed_blob = truncate_producer_state_blob(&raw_snap, 5)
        .unwrap()
        .expect("epoch 0 must survive");
    let restored = ProducerStateTable::decode_snapshot(&sealed_blob).unwrap();
    assert_eq!(restored.get(1000).unwrap().producer_epoch, 0);
    assert_eq!(restored.get(1000).unwrap().batches.len(), 2);
    assert!(matches!(
        restored.check_entry(seq(1000, 0, 0), 3, 15, exp),
        SequenceCheck::Duplicate(m) if m.base_offset == 0
    ));
    assert!(matches!(
        restored.check_entry(seq(1000, 0, 3), 2, 15, exp),
        SequenceCheck::Duplicate(m) if m.base_offset == 3
    ));
    assert_eq!(
        restored.check_entry(seq(1000, 0, 5), 1, 15, exp),
        SequenceCheck::AcceptNext
    );

    // In-place truncate_from_offset(5) gives identical result.
    tbl.truncate_from_offset(5);
    assert_eq!(tbl, restored);
}

#[test]
fn non_contiguous_multi_entry_duplicate_batch_is_rejected() {
    // IDP-004: Producer A writes [0..2), Producer B interleaves [2..3), Producer A writes [3..5).
    // Retrying both Producer A batches inside one AppendBatch must NOT claim contiguous [0..4).
    let mut tbl = ProducerStateTable::new();
    let exp = 60_000;
    tbl.record_committed(seq(1000, 0, 0), 0, 2, 100, 1, exp);
    tbl.record_committed(seq(2000, 0, 0), 2, 1, 101, 2, exp);
    tbl.record_committed(seq(1000, 0, 2), 3, 2, 102, 3, exp);

    let err = tbl
        .plan_batch(&[(2, seq(1000, 0, 0)), (2, seq(1000, 0, 2))], 4, exp)
        .unwrap_err();
    assert_eq!(err.0, ErrorCode::OutOfOrderSequence);

    // Single-entry retries of each batch individually still deduplicate cleanly!
    assert_eq!(
        tbl.plan_batch(&[(2, seq(1000, 0, 0))], 4, exp).unwrap(),
        BatchSequencePlan::AllDuplicate {
            first_base_offset: 0,
            last_offset: 1,
            total_span: 2,
            max_timestamp_ms: 100,
        }
    );
    assert_eq!(
        tbl.plan_batch(&[(2, seq(1000, 0, 2))], 4, exp).unwrap(),
        BatchSequencePlan::AllDuplicate {
            first_base_offset: 3,
            last_offset: 4,
            total_span: 2,
            max_timestamp_ms: 102,
        }
    );
}

#[test]
fn producer_expiration_and_capacity_eviction() {
    // IDP-006: Idle producer entries expire after `expiration_ms`, and hitting cap evicts oldest.
    let mut tbl = ProducerStateTable::new();
    let exp = 1_000;

    tbl.record_committed_with_cap(
        ProducerRecordInput {
            seq: seq(1000, 0, 0),
            base_offset: 0,
            offset_span: 1,
            timestamp_ms: 10,
            now_ms: 100,
            expiration_ms: exp,
        },
        3,
    );
    tbl.record_committed_with_cap(
        ProducerRecordInput {
            seq: seq(1001, 0, 0),
            base_offset: 1,
            offset_span: 1,
            timestamp_ms: 11,
            now_ms: 200,
            expiration_ms: exp,
        },
        3,
    );
    tbl.record_committed_with_cap(
        ProducerRecordInput {
            seq: seq(1002, 0, 0),
            base_offset: 2,
            offset_span: 1,
            timestamp_ms: 12,
            now_ms: 300,
            expiration_ms: exp,
        },
        3,
    );
    assert_eq!(tbl.len(), 3);

    // 4th distinct producer within TTL evicts oldest (pid 1000 at t=100).
    tbl.record_committed_with_cap(
        ProducerRecordInput {
            seq: seq(1003, 0, 0),
            base_offset: 3,
            offset_span: 1,
            timestamp_ms: 13,
            now_ms: 400,
            expiration_ms: exp,
        },
        3,
    );
    assert_eq!(tbl.len(), 3);
    assert!(tbl.get(1000).is_none());
    assert!(tbl.get(1001).is_some());

    // After TTL elapses (t = 1500, so pid 1001..1003 are expired), pid 1001 is treated as absent:
    // seq=1 -> UnknownProducerId, seq=0 -> AcceptNew.
    assert!(matches!(
        tbl.check_entry(seq(1001, 0, 1), 1, 1_500, exp),
        SequenceCheck::Reject {
            code: ErrorCode::UnknownProducerId,
            ..
        }
    ));
    assert_eq!(
        tbl.check_entry(seq(1001, 0, 0), 1, 1_500, exp),
        SequenceCheck::AcceptNew
    );
    // Snapshot at t=1500 omits all expired entries.
    assert!(tbl.encode_snapshot(None, 1_500, exp).is_none());
}

#[test]
fn snapshot_encode_decode_and_truncate_round_trip() {
    let mut tbl = ProducerStateTable::new();
    tbl.record_committed(seq(1000, 0, 0), 0, 3, 1_000, 500, 0);
    tbl.record_committed(seq(1000, 0, 3), 3, 2, 1_010, 501, 0);
    tbl.record_committed(seq(2000, 2, 0), 5, 4, 1_020, 502, 0);

    let snap = tbl.encode_snapshot(None, 505, 0).expect("non-empty snap");
    let decoded = ProducerStateTable::decode_snapshot(&snap).unwrap();
    assert_eq!(decoded, tbl);

    // Truncate blob at offset 5 drops producer 2000 cleanly.
    let truncated_blob = truncate_producer_state_blob(&snap, 5)
        .unwrap()
        .expect("still has pid 1000");
    let truncated = ProducerStateTable::decode_snapshot(&truncated_blob).unwrap();
    assert_eq!(truncated.len(), 1);
    assert!(truncated.get(1000).is_some());
    assert!(truncated.get(2000).is_none());

    // Truncating below all batches returns Ok(None) (distinct from corrupt Err!).
    assert_eq!(truncate_producer_state_blob(&snap, 0).unwrap(), None);

    // Corrupt CRC fails both decode and truncate_producer_state_blob (`IDP-002`).
    let mut bad = snap.to_vec();
    *bad.last_mut().unwrap() ^= 0xFF;
    assert!(ProducerStateTable::decode_snapshot(&bad).is_err());
    assert!(truncate_producer_state_blob(&bad, 5).is_err());
}

#[test]
fn overlay_promotes_without_losing_sequences_or_mutating_rollback_history() {
    let mut table = ProducerStateTable::new();
    table.record_committed(seq(0, 0, 0), 0, 1, 100, 100, 0);
    table.record_committed(seq(0, 1, 0), 1, 1, 101, 101, 0);
    let original = table.get(0).unwrap().clone();
    assert_eq!(original.prev_epochs.len(), 1);
    let mut overlay = ProducerBatchOverlay::default();
    for pid in 0..1024 {
        let s = if pid == 0 {
            seq(0, 1, 1)
        } else {
            seq(pid, 0, 0)
        };
        overlay.record_speculative(
            &table,
            ProducerRecordInput {
                seq: s,
                base_offset: pid as u64 + 2,
                offset_span: 1,
                timestamp_ms: 102,
                now_ms: 102,
                expiration_ms: 0,
            },
        );
        assert_eq!(
            overlay.index.is_some(),
            pid as usize >= ProducerBatchOverlay::INDEX_THRESHOLD
        );
    }
    for pid in (0..1024).rev() {
        let s = if pid == 0 {
            seq(0, 1, 1)
        } else {
            seq(pid, 0, 0)
        };
        let SequenceCheck::Duplicate(meta) = overlay.check_entry(&table, s, 1, 103, 0) else {
            panic!("missing duplicate for {pid}")
        };
        assert_eq!(meta.base_offset, pid as u64 + 2);
        let next = EntrySequence {
            base_sequence: s.base_sequence + 1,
            ..s
        };
        assert_eq!(
            overlay.check_entry(&table, next, 1, 103, 0),
            SequenceCheck::AcceptNext
        );
    }
    assert!(matches!(
        overlay.check_entry(&table, seq(0, 1, 0), 1, 103, 0),
        SequenceCheck::Duplicate(_)
    ));
    overlay.record_speculative(
        &table,
        ProducerRecordInput {
            seq: seq(0, 2, 0),
            base_offset: 1026,
            offset_span: 1,
            timestamp_ms: 104,
            now_ms: 104,
            expiration_ms: 0,
        },
    );
    assert!(matches!(
        overlay.check_entry(&table, seq(0, 1, 1), 1, 105, 0),
        SequenceCheck::Reject {
            code: ErrorCode::InvalidProducerEpoch,
            ..
        }
    ));
    assert!(overlay.entries[0].prev_epochs.is_empty());
    assert_eq!(
        overlay.check_entry(&table, seq(0, 0, 0), 1, 200, 10),
        SequenceCheck::AcceptNew
    );
    overlay.record_speculative(
        &table,
        ProducerRecordInput {
            seq: seq(0, 0, 0),
            base_offset: 1027,
            offset_span: 1,
            timestamp_ms: 200,
            now_ms: 200,
            expiration_ms: 10,
        },
    );
    assert_eq!(
        overlay.check_entry(&table, seq(0, 0, 1), 1, 201, 10),
        SequenceCheck::AcceptNext
    );
    assert_eq!(table.get(0), Some(&original));
    assert_eq!(table.len(), 1);
}
