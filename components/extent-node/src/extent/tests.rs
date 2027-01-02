use bytes::Bytes;
use common::errors::StorageError;
use common::types::{ExtentState, TimestampType};

use super::*;

#[test]
fn append_and_read() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let r0 = ext.append(Bytes::from_static(b"msg0")).unwrap();
    let r1 = ext.append(Bytes::from_static(b"msg1")).unwrap();
    let r2 = ext.append(Bytes::from_static(b"msg2")).unwrap();

    assert_eq!(r0.offset, Offset(0));
    assert_eq!(r1.offset, Offset(1));
    assert_eq!(r2.offset, Offset(2));
    assert_eq!(r0.offset_span, 1);
    assert_eq!(r0.byte_pos, 0);
    // "msg0" = 4 bytes payload, entry = 16 + 4 = 20 bytes
    assert_eq!(r1.byte_pos, 20);
    assert_eq!(r2.byte_pos, 40);
    assert_eq!(ext.entry_count(), 3);
    assert_eq!(ext.offset_span(), 3);
    assert_eq!(ext.next_offset(), Offset(3));

    let msgs = ext.read(r0.byte_pos, 3).unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0], Bytes::from_static(b"msg0"));
    assert_eq!(msgs[1], Bytes::from_static(b"msg1"));
    assert_eq!(msgs[2], Bytes::from_static(b"msg2"));
}

#[test]
fn read_from_middle() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let _r0 = ext.append(Bytes::from_static(b"aaa")).unwrap();
    let r1 = ext.append(Bytes::from_static(b"bbbbbb")).unwrap();
    let _r2 = ext.append(Bytes::from_static(b"cc")).unwrap();

    let msgs = ext.read(r1.byte_pos, 2).unwrap();
    assert_eq!(msgs.len(), 2);
    assert_eq!(msgs[0], Bytes::from_static(b"bbbbbb"));
    assert_eq!(msgs[1], Bytes::from_static(b"cc"));
}

#[test]
fn read_out_of_range_returns_empty() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let msgs = ext.read(0, 10).unwrap();
    assert!(msgs.is_empty());

    ext.append(Bytes::from_static(b"only")).unwrap();
    let msgs = ext.read(100, 10).unwrap();
    assert!(msgs.is_empty());
}

#[test]
fn seal_rejects_append() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    ext.append(Bytes::from_static(b"before")).unwrap();
    assert_eq!(ext.state(), ExtentState::Mutable);

    let sealed_offset = ext.seal(None);
    assert_eq!(sealed_offset, 1);
    assert_eq!(ext.state(), ExtentState::Immutable);

    let err = ext.append(Bytes::from_static(b"after")).unwrap_err();
    assert!(matches!(err, StorageError::ExtentImmutable { .. }));
}

#[test]
fn start_offset_nonzero() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(2), Offset(100), 4096, Epoch(0));
    let r0 = ext.append(Bytes::from_static(b"first")).unwrap();
    let r1 = ext.append(Bytes::from_static(b"second")).unwrap();

    assert_eq!(r0.offset, Offset(100));
    assert_eq!(r1.offset, Offset(101));
    assert_eq!(ext.next_offset(), Offset(102));
    assert_eq!(ext.seal(None), 102);
}

#[test]
fn extent_full_returns_error() {
    // 32 bytes fits 1 entry of 16 + 10 = 26 bytes, not 2.
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 32, Epoch(0));
    ext.append(Bytes::from_static(b"0123456789")).unwrap();
    let err = ext.append(Bytes::from_static(b"0123456789")).unwrap_err();
    assert!(matches!(err, StorageError::ExtentFull { .. }));
}

#[test]
fn committed_data_returns_arena_slice() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    assert!(ext.committed_data().is_empty());

    let r0 = ext.append(Bytes::from_static(b"hi")).unwrap();
    let r1 = ext.append(Bytes::from_static(b"bye")).unwrap();
    let data = ext.committed_data();
    assert_eq!(
        data.len(),
        (ENTRY_HEADER_SIZE + 2) + (ENTRY_HEADER_SIZE + 3)
    );

    let (len0, ts0, span0) = decode_entry_header(&data[0..]);
    assert_eq!(len0, 2);
    assert_eq!(ts0, r0.timestamp_ms);
    assert_eq!(span0, 1);
    assert_eq!(&data[ENTRY_HEADER_SIZE..ENTRY_HEADER_SIZE + 2], b"hi");

    let off1 = ENTRY_HEADER_SIZE + 2;
    let (len1, ts1, span1) = decode_entry_header(&data[off1..]);
    assert_eq!(len1, 3);
    assert_eq!(ts1, r1.timestamp_ms);
    assert_eq!(span1, 1);
    assert_eq!(
        &data[off1 + ENTRY_HEADER_SIZE..off1 + ENTRY_HEADER_SIZE + 3],
        b"bye"
    );
}

#[test]
fn variable_stride_floor_lookup_and_reads() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(100), 64 * 1024, Epoch(1));
    // Mixed strides: 1, 500, 10, 100_000 (> u16::MAX!).
    let r0 = ext.append_entry(b"single", 1, 1000).unwrap();
    let r1 = ext.append_entry(b"kafka-batch-500", 500, 2000).unwrap();
    let r2 = ext.append_entry(b"kafka-batch-10", 10, 3000).unwrap();
    let r3 = ext.append_entry(b"kafka-huge-100k", 100_000, 4000).unwrap();

    assert_eq!(r0.offset, Offset(100));
    assert_eq!(r1.offset, Offset(101));
    assert_eq!(r2.offset, Offset(601));
    assert_eq!(r3.offset, Offset(611));
    assert_eq!(ext.entry_count(), 4);
    assert_eq!(ext.readable_offset_span(), 100_511);
    assert_eq!(ext.readable_end_offset(), Offset(100_611));

    // Exact & mid-batch floor lookups.
    assert_eq!(ext.lookup_entry_floor(Offset(99)), None);
    assert_eq!(
        ext.lookup_entry_floor(Offset(100)),
        Some((Offset(100), r0.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(101)),
        Some((Offset(101), r1.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(350)),
        Some((Offset(101), r1.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(600)),
        Some((Offset(101), r1.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(601)),
        Some((Offset(601), r2.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(610)),
        Some((Offset(601), r2.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(50_000)),
        Some((Offset(611), r3.byte_pos))
    );
    assert_eq!(
        ext.lookup_entry_floor(Offset(100_610)),
        Some((Offset(611), r3.byte_pos))
    );
    assert_eq!(ext.lookup_entry_floor(Offset(100_611)), None);

    // Floor-aligned read bounded by max_offset (ISSUE5-001).
    let (base, bp) = ext.lookup_entry_floor(Offset(350)).unwrap();
    assert_eq!(base, Offset(101));
    let recs = ext.read_records(bp, base, 611, 10).unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].offset, Offset(101));
    assert_eq!(recs[0].offset_span, 500);
    assert_eq!(recs[0].next_offset(), Offset(601));
    assert_eq!(recs[1].offset, Offset(601));
    assert_eq!(recs[1].offset_span, 10);
    assert_eq!(recs[1].next_offset(), Offset(611));
}

#[test]
fn sparse_index_spans_across_multiple_4k_blocks_and_recycles() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(0), Offset(50), 32 * 1024, Epoch(0));
    assert_eq!(ext.index.capacity(), 32 * 1024 / 4096 + 1);
    assert_eq!(ext.index.len(), 0);

    let mut expected = Vec::new();
    let payload = vec![b'x'; 240]; // 256B per entry => 16 entries per 4 KiB
    for i in 0..80u64 {
        let span = if i % 5 == 0 { 7 } else { 1 };
        let r = ext.append_entry(&payload, span, 1000 + i * 10).unwrap();
        expected.push(r);
    }
    // 80 * 256 B = 20 KiB => ~5 sparse anchors, far fewer than 80 entries.
    assert!(ext.index.len() >= 5 && ext.index.len() <= 7);

    for r in &expected {
        // Check base offset and last offset inside each entry.
        assert_eq!(
            ext.lookup_entry_floor(r.offset),
            Some((r.offset, r.byte_pos))
        );
        assert_eq!(
            ext.lookup_entry_floor(Offset(r.offset.0 + r.offset_span as u64 - 1)),
            Some((r.offset, r.byte_pos))
        );
    }

    // Exact byte_end_for_offset on a mid-extent entry boundary.
    let cut = expected[42];
    assert_eq!(ext.byte_end_for_offset(cut.offset.0), Some(cut.byte_pos));

    // Recycling via reset drops sparse index length to 0 in O(1).
    ext.reset(ExtentId(1), Offset(500), Epoch(1));
    assert_eq!(ext.index.len(), 0);
    assert_eq!(ext.lookup_entry_floor(Offset(50)), None);
    let fresh = ext.append_entry(b"recycled", 3, 9999).unwrap();
    assert_eq!(fresh.offset, Offset(500));
    assert_eq!(ext.lookup_entry_floor(Offset(502)), Some((Offset(500), 0)));
}

#[test]
fn out_of_order_create_time_lookup_across_sparse_spans() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(100), 32 * 1024, Epoch(1));
    // Emit 3 spans (> 8 KiB) with out-of-order CreateTimes:
    // Span 0: entry 0 has ts=5000 (offset 100..110), entries 1..15 have ts=1000
    // Span 1: entries 16..31 have ts=2000..3500
    // Span 2: entry 32 has ts=4500, entry 33 has ts=6000
    let pad = vec![b'p'; 240]; // 256B/entry -> 16 entries per 4 KiB
    let r0 = ext.append_entry(&pad, 10, 5000).unwrap();
    assert_eq!(r0.offset, Offset(100));
    for _ in 1..16 {
        ext.append_entry(&pad, 10, 1000).unwrap();
    }
    let mut span1_offsets = Vec::new();
    for j in 0..16u64 {
        let r = ext.append_entry(&pad, 10, 2000 + j * 100).unwrap();
        span1_offsets.push(r.offset);
    }
    let r_4500 = ext.append_entry(&pad, 10, 4500).unwrap();
    let r_6000 = ext.append_entry(&pad, 10, 6000).unwrap();

    assert_eq!(ext.timestamp_bounds(), Some((5000, 6000)));
    // Earliest entry >= 3000 from start is offset 100 (ts=5000 >= 3000)!
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 3000),
        Some((Offset(100), 5000))
    );
    // Earliest entry >= 5001 is r_6000.
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 5001),
        Some((r_6000.offset, 6000))
    );
    // Skipping offset 100 via min_offset=110 must NOT be fooled by offset 100's ts=5000:
    // earliest entry in [110, end) with ts >= 4000 is r_4500!
    assert_eq!(
        ext.lookup_timestamp_in_range(110, u64::MAX, 4000),
        Some((r_4500.offset, 4500))
    );
    // And earliest entry in [110, end) with ts >= 2500 is span1_offsets[5] (ts=2500).
    assert_eq!(
        ext.lookup_timestamp_in_range(110, u64::MAX, 2500),
        Some((span1_offsets[5], 2500))
    );
    // Quorum bound excluding r_6000 must return None for 5500.
    assert_eq!(
        ext.lookup_timestamp_in_range(0, r_6000.offset.0, 5500),
        None
    );
    // Downward trim timestamp_bounds_up_to on out-of-order CreateTime.
    assert_eq!(
        ext.timestamp_bounds_up_to(r_4500.offset.0),
        Some((5000, 5000))
    );
}

#[test]
fn replicate_basic() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let r0 = ext
        .replicate_entry(Offset(0), 0, 5, 1000, b"hello")
        .unwrap();
    let bp1 = (ENTRY_HEADER_SIZE + 5) as u64;
    let r1 = ext
        .replicate_entry(Offset(5), bp1, 3, 2000, b"world")
        .unwrap();

    assert_eq!(r0.offset, Offset(0));
    assert_eq!(r0.offset_span, 5);
    assert_eq!(r1.offset, Offset(5));
    assert_eq!(r1.offset_span, 3);
    assert_eq!(ext.entry_count(), 2);
    assert_eq!(ext.offset_span(), 8);
    assert_eq!(ext.next_offset(), Offset(8));
    assert_eq!(ext.lookup_entry_floor(Offset(4)), Some((Offset(0), 0)));
    assert_eq!(ext.lookup_entry_floor(Offset(7)), Some((Offset(5), bp1)));
}

#[test]
fn replicate_rejects_offset_gap_without_advancing_frontier() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let bp1 = (ENTRY_HEADER_SIZE + 5) as u64;
    let err = ext
        .replicate_entry(Offset(1), bp1, 1, 1000, b"second")
        .unwrap_err();
    assert!(matches!(
        err,
        StorageError::ReplicationGap {
            expected_offset: Offset(0),
            received_offset: Offset(1),
            ..
        }
    ));
    assert_eq!(ext.committed_offset(), 0);
    assert_eq!(ext.lookup_entry_floor(Offset(0)), None);

    ext.replicate_entry(Offset(0), 0, 1, 1000, b"first")
        .unwrap();
    assert_eq!(ext.committed_offset(), 1);
}

#[test]
fn concurrent_duplicate_forwards_have_one_writer() {
    // Concurrent replication into the same extent is serialized at `Stream::writers`;
    // `ExtentWriter` itself is `!Sync` and requires `&mut self` (zero Mutex inside `Extent`).
    let stream = Arc::new(crate::stream::Stream::new(common::types::StreamId(7)));
    stream.register_extent_simple(ExtentId(1), Offset(0), 4096, Epoch(0));
    let mut handles = Vec::new();
    for _ in 0..8 {
        let stream = Arc::clone(&stream);
        handles.push(std::thread::spawn(move || {
            stream.replicate(ExtentId(1), Offset(0), 0, 1, 1000, b"hello")
        }));
    }

    let mut successes = 0;
    let mut gaps = 0;
    for handle in handles {
        match handle.join().unwrap() {
            Ok(_) => successes += 1,
            Err(StorageError::ReplicationGap { .. }) => gaps += 1,
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
    assert_eq!(successes, 1);
    assert_eq!(gaps, 7);
    assert_eq!(
        stream
            .with_extent(ExtentId(1), |e| e.committed_offset())
            .unwrap(),
        1
    );
}

#[test]
fn replicate_rejects_byte_position_gap_without_advancing_frontier() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    ext.replicate_entry(Offset(0), 0, 1, 1000, b"first")
        .unwrap();
    let expected_bp = (ENTRY_HEADER_SIZE + 5) as u64;
    let err = ext
        .replicate_entry(Offset(1), expected_bp + 10, 1, 1001, b"second")
        .unwrap_err();
    assert!(matches!(
        err,
        StorageError::ReplicationPositionMismatch {
            expected_byte_pos,
            received_byte_pos,
            ..
        } if expected_byte_pos == expected_bp && received_byte_pos == expected_bp + 10
    ));
    assert_eq!(ext.committed_offset(), 1);
}

#[test]
fn replicate_matches_append_layout() {
    let mut primary = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));
    let mut secondary = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 4096, Epoch(0));

    let r0 = primary.append_entry(b"alpha", 3, 1000).unwrap();
    let r1 = primary.append_entry(b"beta-longer", 7, 2000).unwrap();

    secondary
        .replicate_entry(
            r0.offset,
            r0.byte_pos,
            r0.offset_span,
            r0.timestamp_ms,
            b"alpha",
        )
        .unwrap();
    secondary
        .replicate_entry(
            r1.offset,
            r1.byte_pos,
            r1.offset_span,
            r1.timestamp_ms,
            b"beta-longer",
        )
        .unwrap();

    assert_eq!(primary.committed_data(), secondary.committed_data());
    primary.seal(None);
    secondary.seal(Some(primary.committed_offset()));
    secondary.store_primary_checksum_with_bytes(
        primary.finalized_crc32().unwrap(),
        primary.committed_data().len() as u64,
    );
    assert_eq!(secondary.try_verify_checksum(), Some(true));
}

#[test]
fn correct_seal_offset_clamps_committed_data_on_variable_stride() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
    let r0 = ext.append_entry(b"a", 4, 1000).unwrap();
    let r1 = ext.append_entry(b"bb", 6, 2000).unwrap();
    let _r2 = ext.append_entry(b"ccc", 5, 3000).unwrap();

    assert_eq!(ext.seal(None), 25);
    // Correct seal down to offset 20 (keeping r0 [10..14) and r1 [14..20), dropping r2 [20..25)).
    ext.correct_seal_offset(20);
    assert_eq!(ext.readable_end_offset(), Offset(20));
    assert_eq!(ext.readable_offset_span(), 10);
    let expected_bytes = r1.byte_pos as usize + ENTRY_HEADER_SIZE + 2;
    assert_eq!(ext.committed_data().len(), expected_bytes);
    assert_eq!(ext.timestamp_bounds(), Some((1000, 2000)));
    assert_eq!(
        ext.lookup_entry_floor(Offset(19)),
        Some((r1.offset, r1.byte_pos))
    );
    assert_eq!(ext.lookup_entry_floor(Offset(20)), None);
    let _ = r0;
}

#[test]
fn empty_payloads_fit_without_tail_loss() {
    // Capacity = 400 bytes => 25 empty entries (16 bytes each).
    let mut extent = ExtentWriter::with_capacity(ExtentId(1), Offset(0), 400, Epoch(0));
    for i in 0..25u64 {
        let res = extent
            .append(Bytes::new())
            .expect("empty append should fit");
        assert_eq!(res.offset, Offset(i));
        assert_eq!(res.byte_pos, i * ENTRY_HEADER_SIZE as u64);
    }
    assert!(extent.append(Bytes::new()).is_err());

    for i in 0..25u64 {
        assert_eq!(
            extent.lookup_entry_floor(Offset(i)),
            Some((Offset(i), i * ENTRY_HEADER_SIZE as u64))
        );
        let recs = extent.read(i * ENTRY_HEADER_SIZE as u64, 1).unwrap();
        assert_eq!(recs, vec![Bytes::new()]);
    }
}

#[test]
fn autonomous_secondary_seals_and_verifies_via_forward_checksum_bytes() {
    let mut primary = ExtentWriter::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
    let r0 = primary.append_entry(b"alpha", 5, 1000).unwrap();
    let r1 = primary.append_entry(b"beta", 3, 2000).unwrap();
    primary.seal(None);
    let crc = primary.finalized_crc32().unwrap();
    let bytes = primary.committed_data().len() as u64;

    let mut secondary = ExtentWriter::with_capacity(ExtentId(1), Offset(10), 4096, Epoch(0));
    secondary
        .replicate_entry(
            r0.offset,
            r0.byte_pos,
            r0.offset_span,
            r0.timestamp_ms,
            b"alpha",
        )
        .unwrap();
    secondary.store_primary_checksum_with_bytes(crc, bytes);
    assert_eq!(secondary.try_verify_checksum(), None);
    assert!(!secondary.is_immutable());

    secondary
        .replicate_entry(
            r1.offset,
            r1.byte_pos,
            r1.offset_span,
            r1.timestamp_ms,
            b"beta",
        )
        .unwrap();
    assert_eq!(secondary.try_verify_checksum(), Some(true));
    assert!(secondary.is_immutable());
    assert_eq!(secondary.readable_end_offset(), Offset(18));
}

#[test]
fn timestamp_lookup_duplicate_bounds_and_seal_truncation() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(100), 4096, Epoch(1));
    assert_eq!(ext.timestamp_bounds(), None);
    assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 1000), None);

    let ts_list = [1000u64, 2000, 2000, 2000, 3000, 5000, 5000];
    for (i, &ts) in ts_list.iter().enumerate() {
        ext.append_entry(format!("r{i}").as_bytes(), 1, ts).unwrap();
    }
    assert_eq!(ext.timestamp_bounds(), Some((1000, 5000)));
    assert_eq!(ext.timestamp_bounds_up_to(104), Some((1000, 2000)));

    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 500),
        Some((Offset(100), 1000))
    );
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 1000),
        Some((Offset(100), 1000))
    );
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 1500),
        Some((Offset(101), 2000))
    );
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 2000),
        Some((Offset(101), 2000))
    );
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 2001),
        Some((Offset(104), 3000))
    );
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 5000),
        Some((Offset(105), 5000))
    );
    assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 5001), None);

    assert_eq!(
        ext.lookup_timestamp_in_range(103, 106, 1000),
        Some((Offset(103), 2000))
    );
    assert_eq!(ext.lookup_timestamp_in_range(103, 105, 5000), None);

    ext.seal(None);
    ext.correct_seal_offset(104);
    assert_eq!(ext.timestamp_bounds(), Some((1000, 2000)));
    assert_eq!(ext.lookup_timestamp_in_range(0, u64::MAX, 3000), None);

    ext.reset(ExtentId(2), Offset(200), Epoch(2));
    assert_eq!(ext.timestamp_bounds(), None);
    ext.append_entry(b"fresh", 1, 9000).unwrap();
    assert_eq!(ext.timestamp_bounds(), Some((9000, 9000)));
    assert_eq!(
        ext.lookup_timestamp_in_range(0, u64::MAX, 8000),
        Some((Offset(200), 9000))
    );
}

#[test]
fn append_entries_batch_mixed_spans_and_timestamps() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(1), Offset(50), 4096, Epoch(1));
    let mut raw = Vec::new();
    // Entry 0: LogAppendTime (ts=0), span=1
    raw.extend_from_slice(&encode_entry_header(2, 0, 1));
    raw.extend_from_slice(b"aa");
    // Entry 1: CreateTime (ts=500), span=10
    raw.extend_from_slice(&encode_entry_header(3, 500, 10));
    raw.extend_from_slice(b"bbb");
    // Entry 2: LogAppendTime (ts=0), span=4
    raw.extend_from_slice(&encode_entry_header(1, 0, 4));
    raw.extend_from_slice(b"c");

    let res = ext
        .append_entries_batch(&raw, 3, TimestampType::CreateTime, 2000)
        .unwrap();
    assert_eq!(res.base_offset, Offset(50));
    assert_eq!(res.entry_count, 3);
    assert_eq!(res.offset_span, 15);
    assert_eq!(res.max_timestamp_ms, 500);
    assert_eq!(ext.readable_end_offset(), Offset(65));

    let recs = ext.read_records(0, Offset(50), 0, 10).unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(
        (recs[0].offset, recs[0].offset_span, recs[0].timestamp_ms),
        (Offset(50), 1, 0)
    );
    assert_eq!(
        (recs[1].offset, recs[1].offset_span, recs[1].timestamp_ms),
        (Offset(51), 10, 500)
    );
    assert_eq!(
        (recs[2].offset, recs[2].offset_span, recs[2].timestamp_ms),
        (Offset(61), 4, 0)
    );

    // Verify Secondary replicate_raw_batch produces bit-identical arena & CRC32.
    let mut sec = ExtentWriter::with_capacity(ExtentId(1), Offset(50), 4096, Epoch(1));
    let slice = ext.committed_slice(res.byte_pos, res.end_byte_pos);
    let (cnt, span, pbytes, max_ts) = sec
        .replicate_raw_batch(Offset(50), 0, 3, 15, &slice)
        .unwrap();
    assert_eq!((cnt, span, pbytes, max_ts), (3, 15, 6, 500));
    assert_eq!(ext.committed_data(), sec.committed_data());

    // Verify LogAppendTime mode overwrites all entries (including non-zero client ts) with batch_ts.
    let mut ext_lat = ExtentWriter::with_capacity(ExtentId(2), Offset(0), 4096, Epoch(1));
    let res_lat = ext_lat
        .append_entries_batch(&raw, 3, TimestampType::LogAppendTime, 9999)
        .unwrap();
    assert_eq!(res_lat.max_timestamp_ms, 9999);
    let recs_lat = ext_lat.read_records(0, Offset(0), 0, 10).unwrap();
    assert!(recs_lat.iter().all(|r| r.timestamp_ms == 9999));
}

/// RB-001 regression: out-of-order `CreateTime` lookup across 4 KiB sparse spans with anchor-aligned `min_offset`.
#[test]
fn out_of_order_create_time_anchor_aligned_min_offset_across_spans() {
    // RB-001 regression: 256-byte entries (~16 per 4 KiB span), offset_span=1.
    // Span 0 starts with high CreateTime ts=5000 (which used to inflate a prefix-max
    // time_index across all subsequent spans), span 1 has only ts=1000, and span 2
    // has a match ts=3000.
    let mut ext = ExtentWriter::with_capacity(ExtentId(9), Offset(0), 32 * 1024, Epoch(1));
    let payload = vec![b'x'; 240]; // 16 + 240 = 256 bytes/entry

    // Span 0: offset 0..16 -> [5000, 1000 x15]
    ext.append_entry(&payload, 1, 5000).unwrap();
    for _ in 1..16 {
        ext.append_entry(&payload, 1, 1000).unwrap();
    }
    // Span 1: offset 16..32 -> [1000 x16]
    for _ in 0..16 {
        ext.append_entry(&payload, 1, 1000).unwrap();
    }
    // Span 2: offset 32 -> [3000]
    ext.append_entry(&payload, 1, 3000).unwrap();

    // Confirm offset 16 is an exact span-1 anchor and span 2 starts at offset 32.
    assert!(ext.index.len() >= 3);
    assert_eq!(ext.index.offset_entry(1).0, 16);
    assert_eq!(ext.index.offset_entry(2).0, 32);

    // Anchor-aligned min_offset = 16 must skip span 1 (max=1000) and find offset 32 (ts=3000).
    assert_eq!(
        ext.lookup_timestamp_in_range(16, u64::MAX, 2500),
        Some((Offset(32), 3000))
    );
    // Mid-span min_offset = 1 inside span 0 (skipping entry 0's 5000) must also find offset 32.
    assert_eq!(
        ext.lookup_timestamp_in_range(1, u64::MAX, 2500),
        Some((Offset(32), 3000))
    );
    // Trimmed prefix timestamp_bounds_up_to on non-monotonic extent remains exact.
    assert_eq!(ext.timestamp_bounds_up_to(16), Some((5000, 5000)));
    assert_eq!(ext.timestamp_bounds_up_to(32), Some((5000, 5000)));
    assert_eq!(ext.timestamp_bounds_up_to(33), Some((5000, 5000)));

    // Mid-batch min_offset inside a multi-offset batch must clamp the returned offset
    // to min_offset rather than returning the batch base (< min_offset).
    let mut ext_batch = ExtentWriter::with_capacity(ExtentId(10), Offset(0), 4096, Epoch(1));
    ext_batch.append_entry(b"batch-0", 100, 5000).unwrap();
    assert_eq!(
        ext_batch.lookup_timestamp_in_range(50, u64::MAX, 4000),
        Some((Offset(50), 5000))
    );
}

/// CRB-004 regression: `timestamp_bounds_up_to` clamps cleanly when `end_offset` straddles a multi-offset entry.
#[test]
fn timestamp_bounds_up_to_straddling_multi_offset_entry() {
    // Non-monotonic extent: Entry 0 [0..10) ts=5000, Entry 1 [10..20) ts=1000.
    let mut ext_ooo = ExtentWriter::with_capacity(ExtentId(11), Offset(0), 4096, Epoch(1));
    ext_ooo.append_entry(b"e0", 10, 5000).unwrap();
    ext_ooo.append_entry(b"e1", 10, 1000).unwrap();
    // Straddling entry 0 -> zero complete entries -> must return None (never inverted Some((5000, 0))).
    assert_eq!(ext_ooo.timestamp_bounds_up_to(5), None);
    assert_eq!(ext_ooo.complete_prefix_end_for_offset(5), Some((0, 0)));
    // Straddling entry 1 -> only entry 0 is complete -> Some((5000, 5000)).
    assert_eq!(ext_ooo.timestamp_bounds_up_to(15), Some((5000, 5000)));
    assert_eq!(ext_ooo.complete_prefix_end_for_offset(15).unwrap().0, 10);

    // Monotonic extent: Entry 0 [0..10) ts=1000, Entry 1 [10..20) ts=5000.
    let mut ext_mono = ExtentWriter::with_capacity(ExtentId(12), Offset(0), 4096, Epoch(1));
    ext_mono.append_entry(b"e0", 10, 1000).unwrap();
    ext_mono.append_entry(b"e1", 10, 5000).unwrap();
    // Must agree identically with non-monotonic branch: exclude straddling entries.
    assert_eq!(ext_mono.timestamp_bounds_up_to(5), None);
    assert_eq!(ext_mono.timestamp_bounds_up_to(15), Some((1000, 1000)));
    assert_eq!(ext_mono.timestamp_bounds_up_to(20), Some((1000, 5000)));
}

#[test]
fn concurrent_writer_and_lock_free_readers_with_seal_soundness() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    // Compile-time structural split proofs:
    // - `Extent` is `Send + Sync + Clone` (lock-free multi-reader handle, zero Mutex)
    // - `ExtentWriter` is `Send` (and `!Sync`, `!Clone`)
    fn assert_send_sync_clone<T: Send + Sync + Clone>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync_clone::<Extent>();
    assert_send::<ExtentWriter>();

    let mut writer = ExtentWriter::with_capacity(ExtentId(100), Offset(0), 512 * 1024, Epoch(1));
    let reader = writer.reader();
    let done = Arc::new(AtomicBool::new(false));

    // Spawn 3 concurrent lock-free reader threads cloning `Extent` while the sole
    // `ExtentWriter` thread appends and seals with ZERO Mutex overhead.
    let mut readers = Vec::new();
    for _ in 0..3 {
        let ext_r = reader.clone();
        let done_r = Arc::clone(&done);
        readers.push(thread::spawn(move || {
            while !done_r.load(Ordering::Acquire) {
                let records = ext_r.read_records(0, Offset(0), 0, 64).unwrap();
                for rec in &records {
                    assert_eq!(rec.payload.len(), 48);
                    let seq = u32::from_be_bytes([
                        rec.payload[0],
                        rec.payload[1],
                        rec.payload[2],
                        rec.payload[3],
                    ]);
                    let fill = (seq & 0xff) as u8;
                    assert!(rec.payload[4..].iter().all(|&b| b == fill));
                }
                let (cnt, _, wire) = ext_r.read_wire_slice(0, Offset(0), 0, 64, 16 * 1024);
                assert_eq!(wire.len(), cnt as usize * (ENTRY_HEADER_SIZE + 48));
                let snap = ext_r.committed_data();
                assert_eq!(snap.len() % (ENTRY_HEADER_SIZE + 48), 0);
            }
        }));
    }

    // Sole writer thread appends 800 entries and seals with zero locking.
    for seq in 0u32..800 {
        let mut payload = vec![(seq & 0xff) as u8; 48];
        payload[0..4].copy_from_slice(&seq.to_be_bytes());
        writer.append_entry(&payload, 1, 1000 + seq as u64).unwrap();
    }
    let sealed_end = writer.seal(None);

    done.store(true, Ordering::Release);
    for r in readers {
        r.join().unwrap();
    }

    assert_eq!(sealed_end, 800);
    assert_eq!(reader.readable_end_offset().0, sealed_end);
    let data = reader.committed_data();
    assert_eq!(data.len(), sealed_end as usize * (ENTRY_HEADER_SIZE + 48));
    assert_eq!(
        reader.finalized_crc32(),
        Some(crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &data) as u32)
    );
}

#[test]
fn can_recycle_tracks_live_reader_handles_and_owned_arena_slices() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(101), Offset(0), 4096, Epoch(1));
    assert!(ext.can_recycle());

    let res = ext.append_entry(b"zero-copy-payload", 1, 1000).unwrap();
    assert!(ext.can_recycle());

    // 0. Holding an external `Extent` reader clone blocks recycling.
    let reader = ext.reader();
    assert!(!ext.can_recycle());
    drop(reader);
    assert!(ext.can_recycle());

    // 1. Holding `committed_data()` blocks recycling.
    let snap = ext.committed_data();
    assert!(!ext.can_recycle());
    drop(snap);
    assert!(ext.can_recycle());

    // 2. Holding a payload from `read_records()` blocks recycling.
    let recs = ext.read_records(0, Offset(0), 0, 10).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].payload.as_ref(), b"zero-copy-payload");
    assert!(!ext.can_recycle());
    drop(recs);
    assert!(ext.can_recycle());

    // 3. Holding a wire slice from `read_wire_slice()` or `committed_slice()` blocks recycling.
    let (cnt, _, wire) = ext.read_wire_slice(0, Offset(0), 0, 10, 4096);
    assert_eq!(cnt, 1);
    let sub = ext.committed_slice(res.byte_pos, res.byte_pos + ENTRY_HEADER_SIZE as u64 + 17);
    assert!(!ext.can_recycle());
    drop(wire);
    assert!(!ext.can_recycle());
    drop(sub);
    assert!(ext.can_recycle());

    // Once all readers and slices are dropped, reset succeeds and arena can be reused cleanly.
    ext.reset(ExtentId(102), Offset(50), Epoch(2));
    assert_eq!(ext.id, ExtentId(102));
    assert_eq!(ext.start_offset, Offset(50));
    assert_eq!(ext.committed_data().len(), 0);
    ext.append_entry(b"reused", 1, 2000).unwrap();
    let recs = ext.read_records(0, Offset(50), 0, 10).unwrap();
    assert_eq!(recs[0].payload.as_ref(), b"reused");
}

#[test]
#[should_panic(expected = "cannot reset Extent while outstanding Bytes slices reference its arena")]
fn reset_panics_while_owned_arena_slice_is_live() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(103), Offset(0), 4096, Epoch(1));
    ext.append_entry(b"pinned", 1, 1000).unwrap();
    let _pinned = ext.committed_data();
    ext.reset(ExtentId(104), Offset(10), Epoch(2));
}

#[test]
#[should_panic(
    expected = "cannot reset Extent while outstanding Extent reader handles still exist"
)]
fn reset_panics_while_external_reader_handle_is_live() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(105), Offset(0), 4096, Epoch(1));
    let _reader = ext.reader();
    ext.reset(ExtentId(106), Offset(10), Epoch(2));
}

#[test]
fn replicate_batch_is_all_or_nothing_on_mid_batch_error() {
    let mut ext = ExtentWriter::with_capacity(ExtentId(200), Offset(0), 4096, Epoch(1));
    let bp1 = (ENTRY_HEADER_SIZE + 5) as u64;
    // Entry 0 is valid, Entry 1 has an offset gap -> entire batch must be rejected
    // without mutating committed_offset, bytes_written, entry_count, index, or hasher.
    let err = ext
        .replicate_batch(&[
            (Offset(0), 0, 1, 1000, b"first"),
            (Offset(99), bp1, 1, 5000, b"gapped"),
        ])
        .unwrap_err();
    assert!(matches!(err, StorageError::ReplicationGap { .. }));
    assert_eq!(ext.committed_offset(), 0);
    assert_eq!(ext.bytes_written(), 0);
    assert_eq!(ext.entry_count(), 0);
    assert_eq!(ext.index.len(), 0);
    assert_eq!(ext.timestamp_bounds(), None);

    // Subsequent valid batch succeeds cleanly and matches primary CRC32.
    let mut primary = ExtentWriter::with_capacity(ExtentId(200), Offset(0), 4096, Epoch(1));
    let r0 = primary.append_entry(b"first", 1, 1000).unwrap();
    let r1 = primary.append_entry(b"second", 2, 2000).unwrap();
    primary.seal(None);

    let (cnt, span, pbytes, max_ts) = ext
        .replicate_batch(&[
            (
                r0.offset,
                r0.byte_pos,
                r0.offset_span,
                r0.timestamp_ms,
                b"first",
            ),
            (
                r1.offset,
                r1.byte_pos,
                r1.offset_span,
                r1.timestamp_ms,
                b"second",
            ),
        ])
        .unwrap();
    assert_eq!((cnt, span, pbytes, max_ts), (2, 3, 11, 2000));
    ext.seal(Some(primary.committed_offset()));
    ext.store_primary_checksum_with_bytes(
        primary.finalized_crc32().unwrap(),
        primary.committed_data().len() as u64,
    );
    assert_eq!(ext.try_verify_checksum(), Some(true));
}

#[test]
fn replicate_raw_batch_is_atomic_on_reject_and_matches_multi_span_index() {
    // Seed both primary and replica with one initial entry at ts=100 so orig_idx_len == 1.
    let mut primary = ExtentWriter::with_capacity(ExtentId(201), Offset(0), 65536, Epoch(1));
    let mut replica = ExtentWriter::with_capacity(ExtentId(201), Offset(0), 65536, Epoch(1));

    let seed_payload = vec![b'a'; 100];
    let r0 = primary.append_entry(&seed_payload, 1, 100).unwrap();
    replica
        .replicate_entry(
            r0.offset,
            r0.byte_pos,
            r0.offset_span,
            r0.timestamp_ms,
            &seed_payload,
        )
        .unwrap();

    // Build a multi-span raw batch (crosses multiple 4 KiB anchors, raises the
    // initial span's max timestamp to 500, and includes out-of-order timestamps).
    let mut raw = Vec::new();
    let batch_specs: Vec<(u64, u32, usize)> = vec![
        (500, 2, 4100), // starts at bp=116 (< 4096) -> raises orig span 0 tail max from 100 to 500
        (300, 1, 2500), // starts at bp=4232 (>= 4096) -> new anchor (span 1)
        (900, 3, 2500), // starts at bp=6748 (< 4232+4096) -> raises span 1 max to 900
        (400, 1, 1000), // starts at bp=9264 (>= 4232+4096) -> new anchor (span 2)
    ];
    for (i, &(ts, span, plen)) in batch_specs.iter().enumerate() {
        raw.extend_from_slice(&encode_entry_header(plen as u32, ts, span));
        raw.extend(std::iter::repeat_n(b'b' + i as u8, plen));
    }

    let start_off = Offset(replica.committed_offset());
    let start_bp = replica.bytes_written();

    // 1. Rejected due to expected_offset_span mismatch: must NOT mutate index/time/hasher.
    let err = replica
        .replicate_raw_batch(start_off, start_bp, batch_specs.len() as u32, 999, &raw)
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidFrame { .. }));
    assert_eq!(replica.committed_offset(), start_off.0);
    assert_eq!(replica.bytes_written(), start_bp);
    assert_eq!(replica.entry_count(), 1);
    assert_eq!(replica.index.len(), 1);
    assert_eq!(replica.index.time_entry(0), 100);
    assert_eq!(replica.timestamp_bounds(), Some((100, 100)));

    // 2. Now commit the exact same raw batch on both primary and replica and compare.
    let p_res = primary
        .append_entries_batch(
            &raw,
            batch_specs.len() as u32,
            TimestampType::CreateTime,
            9999,
        )
        .unwrap();
    let (cnt, span, pbytes, max_ts) = replica
        .replicate_raw_batch(
            start_off,
            start_bp,
            batch_specs.len() as u32,
            p_res.offset_span,
            &raw,
        )
        .unwrap();
    assert_eq!((cnt, span, pbytes, max_ts), (4, 7, 10100, 900));

    // Sparse index anchors and per-span max timestamps must match bit-for-bit.
    assert_eq!(replica.index.len(), primary.index.len());
    assert!(replica.index.len() >= 3);
    for i in 0..primary.index.len() {
        assert_eq!(replica.index.offset_entry(i), primary.index.offset_entry(i));
        assert_eq!(replica.index.time_entry(i), primary.index.time_entry(i));
    }

    // Timestamp lookups and finalized CRC32 must match identically.
    for ts in [50, 100, 300, 400, 500, 900, 1000] {
        assert_eq!(
            replica.lookup_timestamp_in_range(0, u64::MAX, ts),
            primary.lookup_timestamp_in_range(0, u64::MAX, ts),
            "timestamp lookup mismatch for ts={ts}"
        );
    }
    primary.seal(None);
    replica.seal(Some(primary.committed_offset()));
    replica.store_primary_checksum_with_bytes(
        primary.finalized_crc32().unwrap(),
        primary.committed_data().len() as u64,
    );
    assert_eq!(replica.try_verify_checksum(), Some(true));
}

#[test]
fn standby_respects_projected_headroom_and_hysteresis() {
    let budget = std::sync::Arc::new(super::ArenaBudget::new(100));
    let demand = budget.try_reserve(65).unwrap();
    let spare = budget.try_reserve_standby(10).unwrap();
    assert!(budget.try_reserve_standby(1).is_none());
    drop(spare);
    assert!(budget.try_reserve_standby(1).is_none());
    let required = budget.try_reserve(35).unwrap();
    assert!(budget.try_reserve(1).is_none());
    drop((demand, required));
    assert!(budget.take_reclaim_request());
    assert!(budget.try_reserve_standby(70).is_some());
    assert_eq!(budget.reserved_bytes(), 0);
}
