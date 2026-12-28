use super::*;

#[test]
fn watermark_is_monotonic_across_extents() {
    let aq = AckQueue::new(1);
    aq.activate(Epoch(0), 1);

    // Advance on extent 5 to offset 5000.
    aq.update_watermark(Epoch(0), ExtentId(5), 0, 5000);
    assert_eq!(aq.quorum_offset(), Some(5000));

    // Delayed watermark from older extent 4 must NOT regress acked offset.
    aq.update_watermark(Epoch(0), ExtentId(4), 0, 3000);
    assert_eq!(aq.quorum_offset(), Some(5000));

    // Advance onto successor extent 6 at offset 5001.
    aq.update_watermark(Epoch(0), ExtentId(6), 0, 5001);
    assert_eq!(aq.quorum_offset(), Some(5001));

    // Duplicate/lower offset on extent 6 must NOT regress acked offset.
    aq.update_watermark(Epoch(0), ExtentId(6), 0, 5000);
    assert_eq!(aq.quorum_offset(), Some(5001));
}

#[test]
fn seal_barrier_gates_until_quorum_and_clears_on_epoch_change() {
    let aq = AckQueue::new(1);
    aq.activate(Epoch(0), 1);

    // Empty extent at offset 0 is satisfied immediately without watermarks.
    let empty0 = PendingSealBarrier {
        stream_id: StreamId(1),
        epoch: Epoch(0),
        sealed_extent_id: ExtentId(1),
        start_offset: 0,
        end_offset: 0,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        new_extent_id: Some(ExtentId(2)),
        new_extent_capacity: 4096,
    };
    assert_eq!(
        aq.register_or_satisfy_seal_barrier(empty0.clone()),
        Some(empty0)
    );

    // Non-empty extent [0, 5) requires inclusive watermark >= 4.
    let b1 = PendingSealBarrier {
        stream_id: StreamId(1),
        epoch: Epoch(0),
        sealed_extent_id: ExtentId(1),
        start_offset: 0,
        end_offset: 5,
        first_timestamp_ms: 1000,
        max_timestamp_ms: 1004,
        new_extent_id: Some(ExtentId(2)),
        new_extent_capacity: 8192,
    };
    assert!(aq.register_or_satisfy_seal_barrier(b1.clone()).is_none());

    // Watermark at 3 does NOT satisfy end_offset=5.
    let (_, ready) = aq.update_watermark(Epoch(0), ExtentId(1), 0, 3);
    assert!(ready.is_empty());

    // Watermark at 4 satisfies end_offset=5!
    let (_, ready) = aq.update_watermark(Epoch(0), ExtentId(1), 0, 4);
    assert_eq!(ready.as_slice(), &[b1]);

    // Already-acked range (e.g. TimeBasedFlush / IdleShrink) satisfies immediately.
    let b2 = PendingSealBarrier {
        stream_id: StreamId(1),
        epoch: Epoch(0),
        sealed_extent_id: ExtentId(2),
        start_offset: 5,
        end_offset: 5,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        new_extent_id: Some(ExtentId(3)),
        new_extent_capacity: 4096,
    };
    assert_eq!(aq.register_or_satisfy_seal_barrier(b2.clone()), Some(b2));

    // Queued barrier for [5, 10) is discarded when epoch advances.
    let b3 = PendingSealBarrier {
        stream_id: StreamId(1),
        epoch: Epoch(0),
        sealed_extent_id: ExtentId(3),
        start_offset: 5,
        end_offset: 10,
        first_timestamp_ms: 2000,
        max_timestamp_ms: 2004,
        new_extent_id: Some(ExtentId(4)),
        new_extent_capacity: 4096,
    };
    assert!(aq.register_or_satisfy_seal_barrier(b3).is_none());
    aq.activate(Epoch(1), 1);
    let (_, ready_after_bump) = aq.update_watermark(Epoch(1), ExtentId(4), 0, 100);
    assert!(ready_after_bump.is_empty());
}

#[test]
fn detect_stalled_secondaries_distinguishes_progress_idle_rf2_and_quarantine() {
    // RF=2 (required_acks=1, num_secondaries=1) never reports minority stalls.
    let aq_rf2 = AckQueue::new(1);
    aq_rf2.activate(Epoch(1), 1);
    aq_rf2.update_watermark(Epoch(1), ExtentId(1), 0, 10);
    assert!(
        aq_rf2
            .detect_stalled_secondaries(Epoch(1), 1, Duration::ZERO)
            .is_empty()
    );

    // RF=3 (required_acks=1, num_secondaries=2):
    let aq = AckQueue::new(1);
    aq.activate(Epoch(1), 1);

    // Before any quorum watermark arrives, nothing is stalled.
    assert!(
        aq.detect_stalled_secondaries(Epoch(1), 2, Duration::ZERO)
            .is_empty()
    );

    // Secondary 0 advances to 10; Secondary 1 has never reported (u64::MAX).
    aq.update_watermark(Epoch(1), ExtentId(1), 0, 10);
    let grace = Duration::from_millis(30);

    // First observation only starts the stall timer (avoids idle-to-active false positive).
    assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());

    // If Secondary 1 makes progress (even while still behind quorum 20), timer resets.
    aq.update_watermark(Epoch(1), ExtentId(1), 0, 20);
    aq.update_watermark(Epoch(1), ExtentId(1), 1, 5);
    std::thread::sleep(Duration::from_millis(35));
    assert!(
        aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty(),
        "advancing lagging secondary must reset stall timer"
    );

    // Now Secondary 1 freezes at 5 (quarantined) while quorum stays at 20.
    std::thread::sleep(Duration::from_millis(35));
    let stalled = aq.detect_stalled_secondaries(Epoch(1), 2, grace);
    assert_eq!(stalled.as_slice(), &[1u8]);

    // Once Secondary 1 catches up to quorum 20, stall clears immediately.
    aq.update_watermark(Epoch(1), ExtentId(1), 1, 20);
    assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());

    // Re-activating for a new epoch resets stall state cleanly.
    aq.update_watermark(Epoch(1), ExtentId(1), 0, 30);
    assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());
    aq.activate(Epoch(2), 1);
    assert!(
        aq.detect_stalled_secondaries(Epoch(2), 2, Duration::ZERO)
            .is_empty()
    );
}

/// Two workers must be able to hand the consumer off. Clearing the debug borrow
/// flag after publishing `in_flight == 0` panics the new acquirer.
#[test]
fn concurrent_drainers_do_not_double_borrow_the_consumer() {
    let aq = std::sync::Arc::new(AckQueue::new(2));
    aq.activate(Epoch(1), 2);
    // Miri interprets every atomic operation, so keep the contention loop short.
    let iterations = if cfg!(miri) { 100u64 } else { 20_000u64 };
    let mut handles = Vec::new();
    for _ in 0..4 {
        let q = std::sync::Arc::clone(&aq);
        handles.push(std::thread::spawn(move || {
            for i in 0..iterations {
                q.update_watermark(Epoch(1), ExtentId(1), (i % 2) as u8, i);
                q.try_drain_quorum();
            }
        }));
    }
    for handle in handles {
        handle.join().expect("drainer thread panicked");
    }
    assert_eq!(aq.quorum_offset(), Some(iterations - 2));
}

#[test]
fn journal_s3_rf1_and_rf3_gating_requires_both_disk_and_quorum() {
    use tokio::sync::mpsc;

    // 1. RF=1 JournalS3 (`required_acks = 0`, `requires_journal = true`):
    //    must hold PendingAck until Primary journal completes.
    let aq_rf1 = AckQueue::new(0);
    aq_rf1.activate_with_journal(Epoch(1), 0, true);
    let (tx1, mut rx1) = mpsc::channel(4);
    aq_rf1.enqueue(PendingAck {
        request_id: 1,
        stream_id: StreamId(10),
        response_tx: tx1,
        assigned_offset: 5,
        override_base_offset: None,
        entry_count: 0,
        offset_span: 1,
        timestamp_ms: 100,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        trim_offset: 0,
        extent_id: ExtentId(1),
        epoch: Epoch(1),
        created_at: Instant::now(),
        received_at: None,
    });
    aq_rf1.try_drain_quorum();
    assert!(
        rx1.try_recv().is_err(),
        "RF=1 JournalS3 must not ACK before disk"
    );

    aq_rf1.update_journal_durable(Epoch(1), ExtentId(1), 5);
    assert!(
        rx1.try_recv().is_ok(),
        "RF=1 JournalS3 must ACK once journal reaches offset 5"
    );

    // 2. RF=3 JournalS3 (`required_acks = 1`, `requires_journal = true`):
    //    must wait for BOTH Secondary RAM quorum AND Primary disk.
    let aq_rf3 = AckQueue::new(1);
    aq_rf3.activate_with_journal(Epoch(1), 1, true);
    let (tx3, mut rx3) = mpsc::channel(4);
    aq_rf3.enqueue(PendingAck {
        request_id: 2,
        stream_id: StreamId(11),
        response_tx: tx3,
        assigned_offset: 10,
        override_base_offset: None,
        entry_count: 0,
        offset_span: 1,
        timestamp_ms: 100,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        trim_offset: 0,
        extent_id: ExtentId(1),
        epoch: Epoch(1),
        created_at: Instant::now(),
        received_at: None,
    });

    // Secondary RAM watermark arrives first -> still must wait for Primary disk.
    aq_rf3.update_watermark(Epoch(1), ExtentId(1), 0, 10);
    assert!(
        rx3.try_recv().is_err(),
        "RF=3 JournalS3 must not ACK on RAM quorum alone"
    );

    // Primary disk reaches offset 9 -> still behind offset 10.
    aq_rf3.update_journal_durable(Epoch(1), ExtentId(1), 9);
    assert!(rx3.try_recv().is_err());

    // Primary disk reaches offset 10 -> min(10, 10) == 10 -> ACK fires!
    aq_rf3.update_journal_durable(Epoch(1), ExtentId(1), 10);
    assert!(
        rx3.try_recv().is_ok(),
        "RF=3 JournalS3 must ACK once both RAM quorum and disk reach 10"
    );
}
