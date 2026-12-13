use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff() {
    use common::types::EntrySequence;

    let store1 = ExtentNodeStore::new();
    let stream_id = StreamId(777);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(10),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 2,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 10,
            producer_state: None,
        },
        None,
    );
    store1.handle_frame(reg, None).await;

    // 1. Unknown producer with non-zero base_seq -> UnknownProducerId with inline trim_offset=10.
    let err = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 1,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"bad", 1000, 1)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(err.error_code(), ErrorCode::UnknownProducerId as u16);
    assert_eq!(err.trim_offset(), 10);

    // 2. Append 2-entry batch (seq 0..2, seq 2..5) -> base_offset=10, span=5.
    let seqs_0_1 = vec![
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 2,
        },
    ];
    let p01 = pack_test_batch_entries(&[(b"b0", 1000, 2), (b"b1", 1010, 3)]);
    let ack1 = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: seqs_0_1.clone(),
                },
                Some(p01.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack1.is_error_response());
    assert_eq!(ack1.offset(), Offset(10));
    assert_eq!(ack1.offset_span(), 5);
    assert_eq!(ack1.trim_offset(), 10);

    // 3. Exact retry -> returns same base_offset=10 and does NOT advance stream offset!
    let ack_dup = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: seqs_0_1,
                },
                Some(p01),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_dup.is_error_response());
    assert_eq!(ack_dup.offset(), Offset(10));
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(15)
    );

    // 4. Prefix-duplicate (seq=2..5) + new suffix (seq=5..7) strips duplicate and appends only suffix!
    let ack_prefix = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 5,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 2,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 5,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"b1", 1010, 3),
                    (b"b2", 1020, 2),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_prefix.is_error_response());
    assert_eq!(ack_prefix.offset(), Offset(12));
    assert_eq!(ack_prefix.offset_span(), 5);
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );

    // 5. Atomic reject when 2nd entry is out of order (0 bytes written!).
    let err_ooo = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 6,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 7,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 99,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"ok", 1030, 1),
                    (b"gap", 1040, 1),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(err_ooo.error_code(), ErrorCode::OutOfOrderSequence as u16);
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );

    // 6. Seal store1 -> carry producer_state snapshot into fresh store2 via RegisterExtent(epoch=2).
    let seal_resp = store1
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 7,
                    stream_id,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1),
                    start_offset: 10,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    let snap = match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp {
            end_offset,
            producer_state,
            ..
        } => {
            assert_eq!(end_offset, 17);
            producer_state.expect("non-empty producer_state snapshot")
        }
        other => panic!("expected SealExtentNodeResp, got {other:?}"),
    };

    let store2 = ExtentNodeStore::new();
    store2
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 8,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(17),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(2),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 1020,
                    trim_offset: 10,
                    producer_state: Some(snap),
                },
                None,
            ),
            None,
        )
        .await;

    // Retrying seq=5..7 on fresh store2 deduplicates and returns original offset 15!
    let ack_handoff_dup = store2
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 9,
                    stream_id,
                    epoch: Epoch(2),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 5,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"b2", 1020, 2)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_handoff_dup.is_error_response());
    assert_eq!(ack_handoff_dup.offset(), Offset(15));
    assert_eq!(
        store2.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idempotent_rf2_duplicate_ack_gates_on_quorum_watermark() {
    use common::types::EntrySequence;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(778);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 2,
                        epoch: Epoch(1),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: vec!["127.0.0.1:9999".to_string()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await;

    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(8);
    let payload = pack_test_batch_entries(&[(b"hello", 1000, 3)]);
    let seqs = vec![EntrySequence {
        producer_id: 2000,
        producer_epoch: 0,
        base_sequence: 0,
    }];

    // First send (un-quorumed yet): deferred in AckQueue.
    let r1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 10,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: seqs.clone(),
                },
                Some(payload.clone()),
            ),
            Some(&resp_tx),
        )
        .await;
    assert!(r1.is_none());
    assert!(resp_rx.try_recv().is_err());

    // Duplicate retry BEFORE watermark arrives: MUST ALSO wait for quorum!
    let r2 = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 11,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: seqs,
                },
                Some(payload),
            ),
            Some(&resp_tx),
        )
        .await;
    assert!(r2.is_none());
    assert!(
        resp_rx.try_recv().is_err(),
        "duplicate retry must not ACK before quorum watermark"
    );

    // Secondary watermark reaches offset 2 (covers [0..3)): both original and duplicate drain!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let aq = stream.ack_queue().unwrap();
        aq.update_watermark(Epoch(1), ExtentId(1), 0, 2);
    }

    let ack1 = resp_rx.try_recv().expect("original ACK drained");
    let ack2 = resp_rx.try_recv().expect("duplicate ACK drained");
    assert_eq!(ack1.request_id(), 10);
    assert_eq!(ack1.offset(), Offset(0));
    assert_eq!(ack2.request_id(), 11);
    assert_eq!(ack2.offset(), Offset(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_rejects_corrupt_producer_state_snapshot() {
    use common::types::EntrySequence;

    // Build a valid snapshot, then corrupt its CRC byte (`IDP-003`).
    let mut tbl = crate::producer_state::ProducerStateTable::new();
    tbl.record_committed(
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        0,
        2,
        1000,
        100,
        0,
    );
    let mut bad_blob = tbl.encode_snapshot(None, 100, 0).unwrap().to_vec();
    *bad_blob.last_mut().unwrap() ^= 0xFF;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(779);
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(2),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(2),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 1000,
                    trim_offset: 0,
                    producer_state: Some(Bytes::from(bad_blob)),
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::InternalError as u16);
    assert!(
        store.get_replica_info(stream_id).is_none(),
        "failed RegisterExtent must not publish ReplicaInfo"
    );
    assert!(
        store.streams.pin().get(&stream_id).is_none(),
        "failed RegisterExtent must not leave half-initialized Stream"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idempotent_non_contiguous_prefix_duplicate_batch_is_rejected() {
    use common::types::EntrySequence;

    // IDP-004: Producer A writes [0..2), Producer B writes [2..3). A multi-entry AppendBatch
    // carrying [A.seq=0 (dup at 0..2), A.seq=2 (new)] would span across Producer B's offset 2
    // and must be rejected with OutOfOrderSequence (0 bytes written).
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(780);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(1),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await;

    // Producer A: offset [0..2)
    let r_a = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 0,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"a0", 1000, 2)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!r_a.is_error_response());
    assert_eq!(r_a.offset(), Offset(0));

    // Producer B: offset [2..3)
    let r_b = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 2000,
                        producer_epoch: 0,
                        base_sequence: 0,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"b0", 1005, 1)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!r_b.is_error_response());
    assert_eq!(r_b.offset(), Offset(2));

    // Multi-entry [A.seq=0 (dup), A.seq=2 (new)] is non-contiguous across B -> rejected with 0 bytes written!
    let r_non_contig = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 0,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 2,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"a0", 1000, 2),
                    (b"a1", 1010, 2),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        r_non_contig.error_code(),
        ErrorCode::OutOfOrderSequence as u16
    );
    assert_eq!(
        store.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(3)
    );
}
