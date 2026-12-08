use super::*;
use common::config::DEFAULT_MIN_EXTENT_CAPACITY;

#[test]
fn basic_append_and_read() {
    let stream = new_stream_with_extent(StreamId(1));
    let extent_id = ExtentId(0);
    let r0 = stream
        .append(extent_id, Bytes::from_static(b"msg0"))
        .unwrap();
    let r1 = stream
        .append(extent_id, Bytes::from_static(b"msg1"))
        .unwrap();
    let r2 = stream
        .append(extent_id, Bytes::from_static(b"msg2"))
        .unwrap();

    assert_eq!(r0.offset, Offset(0));
    assert_eq!(r1.offset, Offset(1));
    assert_eq!(r2.offset, Offset(2));
    assert_eq!(stream.max_offset(), Offset(3));

    // Read all 3 from offset 0.
    let msgs = stream.read(extent_id, Offset(0), 3).unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
    assert_eq!(msgs[2], Bytes::from_static(b"msg2"));

    // Random access: read msg1 directly via its offset.
    let msgs = stream.read(extent_id, r1.offset, 1).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0], Bytes::from_static(b"msg1"));
}

#[test]
fn read_from_offset() {
    let stream = new_stream_with_extent(StreamId(1));
    let extent_id = ExtentId(0);
    let mut results = Vec::new();
    for i in 0..10 {
        results.push(
            stream
                .append(extent_id, Bytes::from(format!("msg{i}")))
                .unwrap(),
        );
    }

    // Read 3 messages starting at offset 5.
    let r5 = &results[5];
    let msgs = stream.read(extent_id, r5.offset, 3).unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0], Bytes::from("msg5"));
    assert_eq!(msgs[1], Bytes::from("msg6"));
    assert_eq!(msgs[2], Bytes::from("msg7"));
}

#[test]
fn read_beyond_end_returns_available() {
    let stream = new_stream_with_extent(StreamId(1));
    let extent_id = ExtentId(0);
    let r = stream
        .append(extent_id, Bytes::from_static(b"only"))
        .unwrap();

    let msgs = stream.read(extent_id, r.offset, 100).unwrap();
    assert_eq!(msgs.len(), 1);
}

#[test]
fn read_empty_stream() {
    let stream = Stream::new(StreamId(1));
    assert_eq!(stream.max_offset(), Offset(0));

    // Stream with no extents: read returns error (extent not found).
    let result = stream.read(ExtentId(0), Offset(0), 10);
    assert!(result.is_err());
}

#[test]
fn empty_stream_properties() {
    let stream = Stream::new(StreamId(1));
    assert_eq!(stream.max_offset(), Offset(0));
    assert!(!stream.is_mutable());
    assert_eq!(stream.mutable_extent_id(), None);
    assert!(
        stream
            .append(ExtentId(0), Bytes::from_static(b"fail"))
            .is_err()
    );
}

#[test]
fn seal_and_new() {
    let stream = new_stream_with_extent(StreamId(1));
    let first_extent_id = ExtentId(0);
    // Append 3 messages to first extent.
    for i in 0..3 {
        stream
            .append(first_extent_id, Bytes::from(format!("msg{i}")))
            .unwrap();
    }
    assert_eq!(stream.max_offset(), Offset(3));

    // Seal active extent.
    let (start_offset, end_offset) = stream.seal(first_extent_id, None).unwrap();
    assert_eq!(start_offset, 0);
    assert_eq!(end_offset, 3);

    // After seal, stream has no active extent until register_extent.
    assert!(!stream.is_mutable());

    // Register a new extent (simulating SM sending RegisterExtent).
    let second_extent_id = ExtentId(1);
    stream.register_extent_simple(
        second_extent_id,
        Offset(3),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    assert!(stream.is_mutable());
    assert_eq!(stream.max_offset(), Offset(3)); // new extent is empty

    // Append to the new extent.
    let r = stream
        .append(second_extent_id, Bytes::from_static(b"after-seal"))
        .unwrap();
    assert_eq!(r.offset, Offset(3));
    assert_eq!(r.byte_pos, 0); // new extent, byte_pos starts at 0
    assert_eq!(stream.max_offset(), Offset(4));

    // Read from the new extent.
    let msgs = stream.read(second_extent_id, r.offset, 1).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0], Bytes::from_static(b"after-seal"));
}

#[test]
fn seal_already_sealed_returns_none() {
    let stream = new_stream_with_extent(StreamId(1));
    let first_extent_id = ExtentId(0);
    let r = stream
        .append(first_extent_id, Bytes::from_static(b"a"))
        .unwrap();
    assert_eq!(r.offset, Offset(0));
    stream.seal(first_extent_id, None); // seals extent with 1 msg
    assert_eq!(stream.seal(first_extent_id, None), None); // already sealed, returns None

    // Register a new extent and append.
    let second_extent_id = ExtentId(1);
    stream.register_extent_simple(
        second_extent_id,
        Offset(1),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    let r = stream
        .append(second_extent_id, Bytes::from_static(b"b"))
        .unwrap();
    assert_eq!(r.offset, Offset(1));
    assert_eq!(stream.max_offset(), Offset(2));
}

#[test]
fn evict_oldest_immutable_extents() {
    let stream = Stream::new(StreamId(1));
    stream.set_storage_class(StorageClass::Memory);
    stream.set_max_extents(2);

    // Register extent 0 and append a message.
    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(0), Bytes::from_static(b"msg0"))
        .unwrap();

    // Seal extent 0, register extent 1.
    stream.seal(ExtentId(0), None);
    stream.register_extent_simple(
        ExtentId(1),
        Offset(1),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    // 2 extents (sealed + active) — at limit, no eviction.
    assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());

    // Seal extent 1, register extent 2 — now 3 extents, should evict extent 0.
    stream
        .append(ExtentId(1), Bytes::from_static(b"msg1"))
        .unwrap();
    stream.seal(ExtentId(1), None);
    stream.register_extent_simple(
        ExtentId(2),
        Offset(2),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_none(),
        "extent 0 should be evicted"
    );
    assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
}

#[test]
fn evict_via_create_next_extent() {
    let stream = Stream::new(StreamId(1));
    stream.set_storage_class(StorageClass::Memory);
    stream.set_max_extents(2);

    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();

    // seal_and_create_next triggers eviction via create_next_extent.
    let notif = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    // 2 extents: sealed extent 0 + new active extent 1. At limit.
    assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
    assert!(stream.with_extent(notif.new_extent_id, |_| ()).is_some());

    // Append to new extent, then seal_and_create again.
    stream
        .append(notif.new_extent_id, Bytes::from_static(b"b"))
        .unwrap();
    let notif2 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    // 3 would exceed limit — extent 0 should be evicted.
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_none(),
        "extent 0 should be evicted"
    );
    assert!(stream.with_extent(notif.new_extent_id, |_| ()).is_some());
    assert!(stream.with_extent(notif2.new_extent_id, |_| ()).is_some());
}

#[test]
fn no_eviction_when_limit_is_zero() {
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(0); // 0 means no limit

    for i in 0..5u32 {
        stream.register_extent_simple(
            ExtentId(i),
            Offset(i as u64),
            DEFAULT_MIN_EXTENT_CAPACITY,
            Epoch(0),
        );
        stream
            .append(ExtentId(i), Bytes::from_static(b"x"))
            .unwrap();
        stream.seal(ExtentId(i), None);
    }
    // Register one more active extent.
    stream.register_extent_simple(
        ExtentId(5),
        Offset(5),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );

    // All 6 extents should still be present.
    for i in 0..=5 {
        assert!(stream.with_extent(ExtentId(i), |_| ()).is_some());
    }
}

#[test]
fn evict_mutable_extents_secondary_scenario() {
    // On secondaries, old extents may not be sealed (autonomous extent-full
    // only seals on the Primary). Eviction should still work for Memory-class streams.
    let stream = Stream::new(StreamId(1));
    stream.set_storage_class(StorageClass::Memory);
    stream.set_max_extents(2);

    // Register extent 0 (not sealed — simulating secondary).
    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );

    // Register extent 1 — 2 extents, at limit.
    stream.register_extent_simple(
        ExtentId(1),
        Offset(100),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    assert!(stream.with_extent(ExtentId(0), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());

    // Register extent 2 — 3 extents, exceeds limit.
    // Extent 0 is NOT sealed, but should still be evicted.
    stream.register_extent_simple(
        ExtentId(2),
        Offset(200),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_none(),
        "unsealed extent 0 should be evicted"
    );
    assert!(stream.with_extent(ExtentId(1), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
}

#[test]
fn s3_stream_skips_eviction_until_flushed() {
    // S3-class streams must NOT evict extents that haven't been flushed.
    let stream = Stream::new(StreamId(1));
    // Default is StorageClass::S3, verify explicitly.
    assert_eq!(stream.storage_class(), StorageClass::S3);
    stream.set_max_extents(2);

    // Create 3 extents: extent 0 (sealed), extent 1 (sealed), extent 2 (active).
    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();
    stream.seal(ExtentId(0), None);

    stream.register_extent_simple(
        ExtentId(1),
        Offset(1),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(1), Bytes::from_static(b"b"))
        .unwrap();
    stream.seal(ExtentId(1), None);

    stream.register_extent_simple(
        ExtentId(2),
        Offset(2),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );

    // 3 extents exceed limit=2, but extent 0 is not flushed — no eviction.
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_some(),
        "unflushed S3 extent 0 must NOT be evicted"
    );

    // Mark extent 0 as flushed, then trigger eviction by adding extent 3.
    stream.with_extent(ExtentId(0), |ext| ext.mark_flushed());
    stream
        .append(ExtentId(2), Bytes::from_static(b"c"))
        .unwrap();
    stream.seal(ExtentId(2), None);
    stream.register_extent_simple(
        ExtentId(3),
        Offset(3),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );

    // Now extent 0 is flushed — should be evicted.
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_none(),
        "flushed S3 extent 0 should be evicted"
    );
    // Extent 1 is still not flushed — should remain even though we're over limit.
    assert!(
        stream.with_extent(ExtentId(1), |_| ()).is_some(),
        "unflushed S3 extent 1 must NOT be evicted"
    );
    assert!(stream.with_extent(ExtentId(2), |_| ()).is_some());
    assert!(stream.with_extent(ExtentId(3), |_| ()).is_some());
}

#[test]
fn s3_backpressure_blocks_new_extent_creation() {
    // S3-class stream: when eviction is blocked (unflushed extents),
    // seal_and_create_next should return None (backpressure).
    let stream = Stream::new(StreamId(1));
    assert_eq!(stream.storage_class(), StorageClass::S3);
    stream.set_max_extents(2);

    // Create extent 0, append, seal it (but NOT flushed).
    stream.register_extent_simple(
        ExtentId(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(0), Bytes::from_static(b"a"))
        .unwrap();
    stream.seal(ExtentId(0), None);

    // Create extent 1 (active) — 2 extents, at limit.
    stream.register_extent_simple(
        ExtentId(1),
        Offset(1),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(1), Bytes::from_static(b"b"))
        .unwrap();

    // Try seal_and_create_next — should seal extent 1 without creating a successor.
    let result = stream.seal_and_create_next(SealReason::ExtentFull);
    assert!(
        matches!(
            result,
            SealOutcome::SealedOnly {
                sealed_extent_id: ExtentId(1),
                start_offset: 1,
                end_offset: 2,
                epoch: Epoch(0),
                ..
            }
        ),
        "backpressure on ExtentFull should return SealedOnly with real ExtentId, got {result:?}"
    );

    // Extent 1 should be sealed (seal happened), but no new extent created.
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_some(),
        "extent 0 still present"
    );
    assert!(
        stream.with_extent(ExtentId(1), |_| ()).is_some(),
        "extent 1 still present"
    );

    // Flush both sealed extents (simulating S3 upload completing).
    stream.with_extent(ExtentId(0), |ext| ext.mark_flushed());
    stream.with_extent(ExtentId(1), |ext| ext.mark_flushed());

    // Register a new active extent so we can seal+create again.
    stream.register_extent_simple(
        ExtentId(2),
        Offset(2),
        DEFAULT_MIN_EXTENT_CAPACITY,
        Epoch(0),
    );
    stream
        .append(ExtentId(2), Bytes::from_static(b"c"))
        .unwrap();

    // Now both old extents are flushed — eviction is unblocked.
    let result = stream.seal_and_create_next(SealReason::ExtentFull);
    assert!(
        matches!(result, SealOutcome::RolledOver(_)),
        "after flush, seal_and_create_next should roll over, got {result:?}"
    );
    // Both old extents should be evicted (flushed + over limit).
    assert!(
        stream.with_extent(ExtentId(0), |_| ()).is_none(),
        "flushed extent 0 should be evicted"
    );
    assert!(
        stream.with_extent(ExtentId(1), |_| ()).is_none(),
        "flushed extent 1 should be evicted"
    );
}

// ── Adaptive capacity tests ─────────────────────────────────────────

#[test]
fn adaptive_growth_on_extent_full() {
    let min_cap: u32 = 256; // tiny for testing
    let max_cap: u32 = 2048;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

    // Fill extent to trigger extent-full on next append.
    // Each record = 4 bytes header + payload. With 256 bytes, we can fit ~25 records of 6 bytes.
    let mut offset = 0u64;
    loop {
        match stream.append(ExtentId(0), Bytes::from_static(b"xx")) {
            Ok(r) => offset = r.offset.0 + 1,
            Err(StorageError::ExtentFull { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    assert!(offset > 0);

    // Seal with ExtentFull reason — should scale up by growth_factor (2x).
    let notif = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif.new_extent_capacity, min_cap * 2);

    // Fill again and seal — should double again.
    loop {
        match stream.append(notif.new_extent_id, Bytes::from_static(b"xx")) {
            Ok(_) => {}
            Err(StorageError::ExtentFull { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let notif2 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif2.new_extent_capacity, min_cap * 4);
}

#[test]
fn adaptive_cap_at_max() {
    let min_cap: u32 = 256;
    let max_cap: u32 = 512;
    let stream = Stream::new(StreamId(1));
    stream.set_max_extents(4);
    stream.set_capacity_bounds(min_cap, max_cap, 2);
    stream.register_extent(ExtentId(0), Offset(0), Epoch(0), min_cap);

    // Fill and seal with ExtentFull — doubles to 512.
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
    assert_eq!(notif.new_extent_capacity, max_cap);

    // Fill and seal again — should stay at max.
    loop {
        match stream.append(notif.new_extent_id, Bytes::from_static(b"xx")) {
            Ok(_) => {}
            Err(StorageError::ExtentFull { .. }) => break,
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    let notif2 = stream
        .seal_and_create_next(SealReason::ExtentFull)
        .into_rolled_over()
        .unwrap();
    assert_eq!(notif2.new_extent_capacity, max_cap);
}
