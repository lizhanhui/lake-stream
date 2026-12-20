use super::*;

#[test]
fn adaptive_shrink_on_idle_partial() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

    // Fill extent to trigger growth (256 → 512 via ExtentFull).
    loop {
        match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
            Ok(_) => {}
            Err(StorageError::ExtentFull { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let growth_notif = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(growth_notif.new_extent_capacity, min_cap * 2); // 512

    // Write a small amount to the new extent (less than half).
    stream
        .append(growth_notif.new_extent_id, Bytes::from_static(b"tiny"))
        .unwrap();

    // IdleShrink with partial fill — should halve (512 → 256).
    let notif = stream
        .seal_and_create_next(SealReason::IdleShrink)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, min_cap); // 256 (halved from 512, clamped to min)
}

#[test]
fn adaptive_shrink_empty_jumps_to_min() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);
    // Don't write anything — extent is completely empty.

    let notif = stream
        .seal_and_create_next(SealReason::IdleShrink)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, min_cap);
}

#[test]
fn adaptive_shrink_noop_at_min_empty() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);
    // Artificially set active_extent_created_at to the past.
    stream.set_active_extent_created_at(Some(Instant::now() - std::time::Duration::from_secs(600)));

    // Already at min + empty -> should_idle_shrink returns false.
    assert!(!stream.should_idle_shrink(std::time::Duration::from_secs(300)));
}

#[test]
fn adaptive_floor_at_min() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

    // Write a small amount.
    stream
        .append(ExtentId(0), Bytes::from_static(b"x"))
        .unwrap();

    // IdleShrink — already at min, should stay at min.
    let notif = stream
        .seal_and_create_next(SealReason::IdleShrink)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, min_cap);
}

#[test]
fn extent_pool_resize_on_growth() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(3);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

    // Fill and seal — creates extent at 512, evicts extent 0 into pool (capacity 256).
    loop {
        match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
            Ok(_) => {}
            Err(StorageError::ExtentFull { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let notif = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, min_cap * 2);

    // The new extent should have capacity 512 regardless of pool recycling.
    let capacity = stream
        .with_extent(notif.new_extent_id, |e| e.capacity())
        .unwrap();
    assert_eq!(capacity, min_cap * 2);
}

#[test]
fn sealed_replica_read_respects_downward_seal_correction() {
    // WAS §4.3.2: after SM's SealExtentNodeCommit lowers a replica's seal point
    // from 10 to 6, records 6..10 must never be exposed by reads, message_count,
    // next_offset, or committed_data.
    let stream = Stream::new(StreamId(7));
    stream.register_extent_simple(ExtentId(1), Offset(100), 4096, Epoch(0));
    for i in 0..10u64 {
        stream
            .append(ExtentId(1), Bytes::from(format!("rec-{i}")))
            .unwrap();
    }
    stream.seal(ExtentId(1), None);
    stream.with_extent(ExtentId(1), |ext| ext.correct_seal_offset(106));

    assert_eq!(stream.max_offset(), Offset(106));
    assert_eq!(
        stream.with_extent(ExtentId(1), |ext| ext.readable_offset_span()),
        Some(6)
    );
    // Local written count remains 10, while readable_count is bounded to 6.
    assert_eq!(
        stream.with_extent(ExtentId(1), |ext| ext.offset_span()),
        Some(10)
    );
    // Reading from offset 104 with count 10 must return ONLY offsets 104 and 105.
    let msgs = stream.read(ExtentId(1), Offset(104), 10).unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0].as_ref(), b"rec-4");
    assert_eq!(msgs[1].as_ref(), b"rec-5");
    // Reading at or past the corrected seal boundary returns empty.
    assert!(stream.read(ExtentId(1), Offset(106), 5).unwrap().is_empty());
    // committed_data() must match exact byte length of the first 6 records.
    let expected_bytes: usize = (0..6)
        .map(|i| crate::extent::ENTRY_HEADER_SIZE + format!("rec-{i}").len())
        .sum();
    assert_eq!(
        stream.with_extent(ExtentId(1), |ext| ext.committed_data().len()),
        Some(expected_bytes)
    );
}

#[test]
fn time_based_flush_preserves_capacity_and_jitter_spreads_streams() {
    let stream = Stream::new(StreamId(12));
    stream.set_storage_class(StorageClass::S3);
    stream.set_capacity_bounds(512, 4096, 2);
    stream.register_extent(ExtentId(1), Offset(0), Epoch(0), 1024);

    // Empty extent should NOT trigger time-based flush.
    stream.set_active_extent_created_at(Some(Instant::now() - Duration::from_secs(120)));
    assert!(!stream.should_time_based_flush(Duration::from_secs(60)));

    // Non-empty aged S3 extent triggers time-based flush while keeping capacity unchanged.
    stream
        .append(ExtentId(1), Bytes::from_static(b"dirty"))
        .unwrap();
    assert!(stream.should_time_based_flush(Duration::from_secs(60)));
    let notif = stream
        .seal_and_create_next(SealReason::TimeBasedFlush)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, 1024);

    // Jitter produces deterministic values within [base, 1.25 * base) across stream IDs.
    let base = Duration::from_secs(60);
    let j1 = jittered_threshold(StreamId(1), base);
    let j2 = jittered_threshold(StreamId(2), base);
    assert!(j1 >= base && j1 < Duration::from_secs(75));
    assert!(j2 >= base && j2 < Duration::from_secs(75));
    assert_ne!(j1, j2);
}

#[test]
fn tick_seals_skipped_under_s3_backpressure() {
    let stream = Stream::new(StreamId(42));
    stream.set_max_extents(2);
    stream.register_extent_simple(ExtentId(0), Offset(0), 1024, Epoch(0));
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();
    stream.seal(ExtentId(0), None); // sealed, NOT flushed -> arms backpressure at limit=2

    stream.register_extent_simple(ExtentId(1), Offset(1), 1024, Epoch(0));
    stream
        .append(ExtentId(1), Bytes::from_static(b"b"))
        .unwrap();

    // Both discretionary tick reasons must return Skipped without sealing active extent 1.
    assert!(matches!(
        stream.seal_and_create_next(SealReason::TimeBasedFlush),
        SealOutcome::Skipped
    ));
    assert!(matches!(
        stream.seal_and_create_next(SealReason::IdleShrink),
        SealOutcome::Skipped
    ));
    assert!(
        stream.is_mutable(),
        "active extent must remain open and writable after deferred tick seals"
    );
    stream
        .append(ExtentId(1), Bytes::from_static(b"still-writable"))
        .expect("appends must continue succeeding on active extent 1");
}

#[test]
fn mark_extent_flushed_triggers_immediate_count_eviction() {
    let stream = Stream::new(StreamId(43));
    stream.set_max_extents(2);

    // Register 3 extents: 0 (sealed, unflushed), 1 (sealed, unflushed), 2 (active).
    // Because extent 0 is not flushed yet, all 3 remain in memory.
    stream.register_extent_simple(ExtentId(0), Offset(0), 1024, Epoch(0));
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();
    stream.seal(ExtentId(0), None);

    stream.register_extent_simple(ExtentId(1), Offset(1), 1024, Epoch(0));
    stream
        .append(ExtentId(1), Bytes::from_static(b"b"))
        .unwrap();
    stream.seal(ExtentId(1), None);

    stream.register_extent_simple(ExtentId(2), Offset(2), 1024, Epoch(0));
    assert_eq!(stream.view().extents.len(), 3);

    // Epoch mismatch must be rejected without mutating or evicting.
    assert_eq!(
        stream.mark_extent_flushed(ExtentId(0), Some(Epoch(99))),
        Some(false)
    );
    assert_eq!(stream.view().extents.len(), 3);

    // Marking extent 0 flushed immediately evicts it (len 3 -> 2) without needing a new extent.
    assert_eq!(
        stream.mark_extent_flushed(ExtentId(0), Some(Epoch(0))),
        Some(true)
    );
    assert_eq!(stream.view().extents.len(), 2);
    assert!(stream.with_extent(ExtentId(0), |_| ()).is_none());
    let ev = stream.evicted_extent_meta(ExtentId(0)).unwrap();
    assert_eq!(ev.extent_id, ExtentId(0));
    assert_eq!(ev.start_offset, 0);
    assert_eq!(ev.end_offset, 1);
    assert!(ev.first_timestamp_ms > 0);
    assert_eq!(ev.first_timestamp_ms, ev.max_timestamp_ms);
}

#[test]
fn evict_expired_flushed_extents_reclaims_idle_memory_and_respects_ttl() {
    let stream = Stream::new(StreamId(44));
    stream.set_max_extents(4); // count limit would NOT evict 3 extents

    // Extent 0: flushed 10 minutes ago (expired under 300s TTL).
    stream.register_extent_simple(ExtentId(0), Offset(0), 2048, Epoch(0));
    stream
        .append(ExtentId(0), Bytes::from_static(b"old"))
        .unwrap();
    stream.seal(ExtentId(0), None);
    stream.with_extent(ExtentId(0), |e| {
        e.mark_flushed_at(Instant::now() - Duration::from_secs(600));
    });

    // Extent 1: flushed just now (unexpired under 300s TTL).
    stream.register_extent_simple(ExtentId(1), Offset(1), 2048, Epoch(0));
    stream
        .append(ExtentId(1), Bytes::from_static(b"recent"))
        .unwrap();
    stream.seal(ExtentId(1), None);
    stream.with_extent(ExtentId(1), |e| e.mark_flushed());

    // Extent 2: active (must never be evicted).
    stream.register_extent_simple(ExtentId(2), Offset(2), 2048, Epoch(0));

    // Seed 1 standby arena in extent_pool so we verify TTL eviction drains
    // both expired extents AND idle standby pool arenas.
    stream.push_test_pool_writer(crate::extent::ExtentWriter::with_capacity(
        ExtentId(0),
        Offset(0),
        2048,
        Epoch(0),
    ));

    // 3 extents + 1 standby arena in extent_pool = 4 * 2048 bytes.
    let bytes_before = stream.allocated_arena_bytes();
    assert_eq!(bytes_before, 4 * 2048);

    // TTL = 0 disables TTL eviction.
    assert_eq!(stream.evict_expired_flushed_extents(Duration::ZERO), 0);
    assert_eq!(stream.view().extents.len(), 3);

    // TTL = 300s evicts extent 0 and drains the idle pool arena,
    // preserving extent 1 (fresh) and extent 2 (active).
    let evicted = stream.evict_expired_flushed_extents(Duration::from_secs(300));
    assert_eq!(evicted, 1);
    assert_eq!(stream.view().extents.len(), 2);
    assert!(stream.with_extent(ExtentId(0), |_| ()).is_none());
    assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
    assert!(stream.evicted_extent_meta(ExtentId(0)).is_some());
    assert_eq!(
        stream.allocated_arena_bytes(),
        2 * 2048,
        "evicted idle extent and pooled standby arena must be freed"
    );
}

#[test]
fn secondary_register_extent_if_absent_recycles_flushed_extent_from_pool() {
    let stream = Stream::new(StreamId(77));
    stream.set_max_extents(2);
    stream.set_storage_class(StorageClass::S3);
    stream.set_enable_extent_pool(true);

    // Register extents 0 and 1 (fills max_extents = 2).
    assert_eq!(
        stream.register_extent_if_absent(ExtentId(0), Offset(0), Epoch(0), 4096),
        None
    );
    assert_eq!(
        stream.register_extent_if_absent(ExtentId(1), Offset(10), Epoch(0), 4096),
        None
    );
    // Capture extent 0's raw arena pointer before flushing.
    let ext0_ptr = stream
        .with_extent(ExtentId(0), |e| e.committed_data().as_ptr() as usize)
        .unwrap();
    stream.seal(ExtentId(0), None);
    stream.with_extent(ExtentId(0), |e| e.mark_flushed());

    // Registering extent 2 on Secondary must evict flushed extent 0 into
    // extent_pool and IMMEDIATELY recycle its arena for extent 2 (zero fresh alloc).
    assert_eq!(
        stream.register_extent_if_absent(ExtentId(2), Offset(20), Epoch(0), 4096),
        None
    );
    let ext2_ptr = stream
        .with_extent(ExtentId(2), |e| e.committed_data().as_ptr() as usize)
        .unwrap();
    assert_eq!(
        ext2_ptr, ext0_ptr,
        "Secondary must recycle flushed extent 0's arena instead of allocating fresh"
    );
    assert_eq!(stream.view().extents.len(), 2);
    assert!(stream.evicted_extent_meta(ExtentId(0)).is_some());
}

#[test]
fn primary_seal_and_create_next_evicts_and_recycles_immediately() {
    let stream = Stream::new(StreamId(88));
    stream.set_max_extents(2);
    stream.set_storage_class(StorageClass::S3);
    stream.set_enable_extent_pool(true);
    stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(0));
    let ext0_ptr = stream
        .with_extent(ExtentId(0), |e| e.committed_data().as_ptr() as usize)
        .unwrap();

    // Roll over to extent 1 (pool is empty in sync test, so fresh alloc).
    stream
        .append(ExtentId(0), Bytes::from_static(b"msg-0"))
        .unwrap();
    let n1 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n1.new_extent_id, ExtentId(1));

    // Mark extent 0 flushed; pool is still empty.
    stream.with_extent(ExtentId(0), |e| e.mark_flushed());
    assert_eq!(stream.pool_len_for_test(), 0);

    // Roll over to extent 2: pre_evict_before_push evicts extent 0 into
    // extent_pool and take_or_alloc_extent immediately recycles extent 0's arena!
    stream
        .append(ExtentId(1), Bytes::from_static(b"msg-1"))
        .unwrap();
    let n2 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n2.new_extent_id, ExtentId(2));
    let ext2_ptr = stream
        .with_extent(ExtentId(2), |e| e.committed_data().as_ptr() as usize)
        .unwrap();
    assert_eq!(
        ext2_ptr, ext0_ptr,
        "Primary must evict flushed extent 0 and recycle its arena immediately"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn async_standby_prealloc_warms_extent_pool_off_lock() {
    let stream = Stream::new(StreamId(99));
    stream.set_max_extents(4);
    stream.set_enable_extent_pool(true);
    stream.register_extent_if_absent(ExtentId(0), Offset(0), Epoch(0), 4096);

    // Wait briefly for the background spawn_blocking pre-allocation to populate extent_pool.
    let deadline = Instant::now() + Duration::from_secs(2);
    while stream.pool_len_for_test() == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let snap = stream.pool_snapshot_for_test();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap[0].0, 4096);

    // Next register_extent_if_absent must consume that pre-warmed standby arena.
    let standby_ptr = snap[0].1;
    stream.register_extent_if_absent(ExtentId(1), Offset(10), Epoch(0), 4096);
    let ext1_ptr = stream
        .with_extent(ExtentId(1), |e| e.committed_data().as_ptr() as usize)
        .unwrap();
    assert_eq!(
        ext1_ptr, standby_ptr,
        "next extent must consume the background-preallocated standby arena"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heuristic_extent_pool_activates_only_at_max_capacity_and_drains_on_shrink() {
    // Without explicit `enable_extent_pool`, a stream follows the 3-stage heuristic:
    //   1. Small initial extent (min=1024): NO standby pool allocated.
    //   2. Ramping up (1024 -> 2048 < max=4096): still NO standby pool allocated.
    //   3. Hot steady-state (2048 -> 4096 == max): standby 4096 arena pre-allocated.
    //   4. Idle shrink (4096 -> 2048 < max): standby pool drained immediately.
    let stream = Stream::new(StreamId(101));
    stream.set_max_extents(4);
    stream.set_storage_class(StorageClass::Memory);
    stream.set_capacity_bounds(1024, 4096, 2);
    assert!(!stream.extent_pool_enabled());

    // Stage 1: Initial 1024B extent — no standby pool.
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), 1024);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        stream.pool_len_for_test(),
        0,
        "stage 1 (min capacity) must not pre-allocate a standby arena"
    );

    // Stage 2: Roll over 1024 -> 2048 (< max=4096) — still no standby pool.
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();
    let n1 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n1.new_extent_capacity, 2048);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        stream.pool_len_for_test(),
        0,
        "stage 2 (ramping < max_capacity) must not pre-allocate a standby arena"
    );

    // Stage 3: Roll over 2048 -> 4096 (== max) — heuristic engages standby pre-allocation!
    stream
        .append(n1.new_extent_id, Bytes::from_static(b"b"))
        .unwrap();
    let n2 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n2.new_extent_capacity, 4096);
    let deadline = Instant::now() + Duration::from_secs(2);
    while stream.pool_len_for_test() == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let snap = stream.pool_snapshot_for_test();
    assert_eq!(
        snap.len(),
        1,
        "stage 3 (at max_capacity) must pre-warm a standby arena heuristically"
    );
    assert_eq!(snap[0].0, 4096);

    // Stage 4: Partial IdleShrink (4096 -> 2048 < max) — drains standby pool!
    stream
        .append(n2.new_extent_id, Bytes::from_static(b"c"))
        .unwrap();
    let n3 = stream
        .seal_and_create_next(SealReason::IdleShrink)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n3.new_extent_capacity, 2048);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        stream.pool_len_for_test(),
        0,
        "stage 4 (idle shrink below max_capacity) must drain standby pool"
    );
}

#[test]
fn s3_backpressure_sealed_only_auto_resumes_when_flush_completes() {
    let stream = Stream::new(StreamId(101));
    stream.set_max_extents(2);
    stream.set_storage_class(StorageClass::S3);
    stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(0));
    stream
        .append(ExtentId(0), Bytes::from_static(b"m0"))
        .unwrap();
    let n1 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(n1.new_extent_id, ExtentId(1));

    // Extent 0 is still unflushed -> max_extents=2 reached -> ExtentFull produces SealedOnly
    // and records a deferred successor.
    stream
        .append(ExtentId(1), Bytes::from_static(b"m1"))
        .unwrap();
    let outcome = stream.seal_and_create_next(SealReason::ExtentFull);
    assert!(matches!(
        outcome,
        SealOutcome::SealedOnly {
            sealed_extent_id: ExtentId(1),
            ..
        }
    ));
    assert!(stream.has_deferred_successor());
    // Still backpressured -> cannot resume yet.
    assert!(stream.try_create_deferred_successor().is_none());

    // Once extent 0 finishes flushing to S3, backpressure clears and
    // try_create_deferred_successor creates extent 2 seamlessly.
    assert_eq!(
        stream.mark_extent_flushed(ExtentId(0), Some(Epoch(0))),
        Some(true)
    );
    let resumed = stream
        .try_create_deferred_successor()
        .expect("must auto-resume once flushed extent frees cache slot");
    assert_eq!(resumed.sealed_extent_id, ExtentId(1));
    assert_eq!(resumed.new_extent_id, ExtentId(2));
    assert!(!stream.has_deferred_successor());

    // Appends succeed immediately on extent 2.
    let (res, eid) = stream.try_append_active(b"after-resume", 1, 1000).unwrap();
    assert_eq!(eid, ExtentId(2));
    assert_eq!(res.offset, Offset(2));
}

#[test]
fn budget_pressure_reclaims_flushed_prefix_before_cache_limit() {
    let budget = Arc::new(ArenaBudget::new(2 * 4096));
    let stream = Stream::with_budget(StreamId(99), Arc::clone(&budget));
    stream.set_max_extents(4);
    stream.set_storage_class(StorageClass::JournalS3);
    stream.set_capacity_bounds(4096, 4096, 1);
    stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(1));
    for id in 0..8 {
        stream
            .append(ExtentId(id), Bytes::from_static(b"record"))
            .unwrap();
        let next = stream
            .seal_and_create_next(SealReason::ExtentFull)
            .into_rolled_over()
            .expect("flushed history must yield to the next writer");
        assert_eq!(next.new_extent_id, ExtentId(id + 1));
        if id > 0 {
            let meta = stream.evicted_extent_meta(ExtentId(id - 1)).unwrap();
            assert_eq!(
                (meta.start_offset, meta.end_offset),
                ((id - 1) as u64, id as u64)
            );
        }
        assert_eq!(budget.reserved_bytes(), 8192);
        stream.with_extent(ExtentId(id), |e| e.mark_flushed());
    }
}

#[test]
fn budget_pressure_preserves_unflushed_prefix_and_pinned_readers() {
    let budget = Arc::new(ArenaBudget::new(8192));
    let stream = Stream::with_budget(StreamId(100), Arc::clone(&budget));
    stream.set_max_extents(4);
    stream.set_storage_class(StorageClass::JournalS3);
    stream.set_capacity_bounds(4096, 4096, 1);
    stream.register_extent_simple(ExtentId(0), Offset(0), 4096, Epoch(1));
    stream
        .append(ExtentId(0), Bytes::from_static(b"keep"))
        .unwrap();
    stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    stream
        .append(ExtentId(1), Bytes::from_static(b"next"))
        .unwrap();
    assert!(matches!(
        stream.seal_and_create_next(SealReason::ExtentFull),
        SealOutcome::SealedOnly { .. }
    ));
    let pinned = stream.view_full();
    assert_eq!(pinned.extents.len(), 2);
    assert_eq!(
        stream.mark_extent_flushed(ExtentId(0), Some(Epoch(1))),
        Some(true)
    );
    assert!(stream.try_create_deferred_successor().is_none());
    assert_eq!(budget.reserved_bytes(), 8192);
    assert!(pinned.extents[0].committed_data().ends_with(b"keep"));
    drop(pinned);
    assert_eq!(
        stream
            .try_create_deferred_successor()
            .unwrap()
            .new_extent_id,
        ExtentId(2)
    );
    assert_eq!(budget.reserved_bytes(), 8192);
}
