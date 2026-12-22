use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sealed_epoch_stops_autonomous_primary_flushes_and_allows_sm_commit_flush() {
    // Regression test for ISSUE5-001:
    // 1. Once epoch 0 is sealed, reconcile_unflushed_extents MUST NOT enqueue
    //    autonomous Primary flushes for epoch 0.
    // 2. An in-flight autonomous FlushRequest (sm_directed=false) in s3_flusher
    //    is skipped if epoch 0 is sealed.
    // 3. Phase 2 SealExtentNodeCommit(end_offset=2) lowers local seal offset to 2
    //    and enqueues an SM-directed FlushRequest(end_offset=2, sm_directed=true).
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(720);
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(stream_id.0, 1),
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!reg.is_error_response());

    for i in 0..4u32 {
        let r = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("rec-{i}"))),
                ),
                None,
            )
            .await
            .unwrap();
        assert!(!r.is_error_response());
    }

    // Seal epoch 0 via SealExtentNodePrepare -> marks sealed_epochs[stream] = 0.
    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!seal_resp.is_error_response());
    assert!(flush_rx.try_recv().is_err());

    // reconcile_unflushed_extents MUST skip sealed epoch 0!
    store.reconcile_unflushed_extents();
    assert!(
        flush_rx.try_recv().is_err(),
        "reconcile_unflushed_extents must not enqueue autonomous flushes for sealed epoch"
    );

    // Phase 2 SealExtentNodeCommit(end_offset=2) lowers local limit to 2 AND
    // enqueues an SM-directed flush with end_offset=2!
    let commit_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 21,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 2,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_resp.is_error_response());

    let req = flush_rx
        .try_recv()
        .expect("SealExtentNodeCommit must enqueue flush");
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rf2_rollover_opens_successor_immediately_and_gates_seal_until_quorum() {
    // Pillar 1 + Pillar 3 invariant:
    // 1. On RF=2 ExtentFull rollover, successor E2 opens immediately so writes never stall.
    // 2. E1's UpdateExtentSealed and FlushRequest stay gated until Secondary watermark
    //    reaches E1.end_offset - 1.
    // 3. After quorum watermark arrives, UpdateExtentSealed is emitted with explicit
    //    start_offset, while FlushRequest STILL waits for SM UpdateExtentAck!
    let mut store = ExtentNodeStore::new();
    let (update_tx, mut update_rx) = mpsc::channel(16);
    let (flush_tx, mut flush_rx) = mpsc::channel(16);
    store.set_update_tx(update_tx);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(730);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.policy.min_capacity = 4096;
    cfg.policy.max_capacity = 8192;
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: vec!["127.0.0.1:19991".to_string()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!reg.is_error_response());

    // Write 3 x 2048B records: records 0 & 1 fill E1 (4096B), record 2 triggers
    // autonomous rollover to E2 immediately without waiting for Secondary watermark.
    let (resp_tx, _resp_rx) = mpsc::channel(16);
    let payload = Bytes::from(vec![b'x'; 2032]); // 16B hdr + 2032B = 2048B
    for i in 0..3u32 {
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(payload.clone()),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    // Successor E2 is already active and accepted record 2!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert_eq!(stream.mutable_extent_id(), Some(ExtentId(2)));
        assert_eq!(stream.max_offset(), Offset(3));
    }

    // Before Secondary watermark covers offset 1 (end_offset - 1 = 1), NEITHER
    // UpdateExtentSealed NOR FlushRequest may be emitted (even after reconcile!).
    assert!(update_rx.try_recv().is_err());
    assert!(flush_rx.try_recv().is_err());
    store.reconcile_unflushed_extents();
    assert!(update_rx.try_recv().is_err());
    assert!(flush_rx.try_recv().is_err());

    // Simulate Secondary watermark reaching offset 0 (still below E1 end_offset - 1 = 1).
    let ready0 = {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        aq.update_watermark(Epoch(0), ExtentId(1), 0, 0).1
    };
    assert!(ready0.is_empty());
    assert!(update_rx.try_recv().is_err());

    // Simulate Secondary watermark reaching offset 1 -> satisfies E1 barrier!
    let ready1 = {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        aq.update_watermark(Epoch(0), ExtentId(1), 0, 1).1
    };
    assert_eq!(ready1.len(), 1);
    for b in ready1 {
        store.complete_quorum_seal(b);
    }

    // UpdateExtentSealed is now emitted with explicit start_offset=0, end_offset=2!
    let upd = update_rx
        .try_recv()
        .expect("quorum watermark must emit UpdateExtentSealed");
    match upd {
        ExtentUpdate::Sealed {
            stream_id: sid,
            sealed_extent_id,
            start_offset,
            end_offset,
            new_extent_id,
            epoch,
            ..
        } => {
            assert_eq!(sid, stream_id);
            assert_eq!(sealed_extent_id, ExtentId(1));
            assert_eq!(start_offset, 0);
            assert_eq!(end_offset, 2);
            assert_eq!(new_extent_id, ExtentId(2));
            assert_eq!(epoch, Epoch(0));
        }
        other => panic!("expected ExtentUpdate::Sealed, got {other:?}"),
    }

    // FlushRequest MUST still be gated until SM ACKs UpdateExtentSealed!
    assert!(flush_rx.try_recv().is_err());

    // Simulate SM returning UpdateExtentAck { epoch_active: true }.
    store.mark_extent_sm_seal_acked(stream_id, ExtentId(1));
    store.enqueue_acked_flush(stream_id, ExtentId(1), 0, 2, Epoch(0));

    let flush_req = flush_rx
        .try_recv()
        .expect("SM UpdateExtentAck must enqueue FlushRequest");
    assert_eq!(flush_req.stream_id, stream_id);
    assert_eq!(flush_req.extent_id, ExtentId(1));
    assert_eq!(flush_req.start_offset, 0);
    assert_eq!(flush_req.end_offset, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forward_flushed_returns_ack_frame() {
    let store = ExtentNodeStore::new();
    let sid = StreamId(731);
    let reg = register_secondary_extent_sync(&store, sid, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    let ack = store
        .handle_frame(
            Frame::new(
                VariableHeader::ForwardFlushed {
                    request_id: 55,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                },
                None,
            ),
            None,
        )
        .await
        .expect("ForwardFlushed must return ForwardFlushedAck");
    assert!(!ack.is_error_response());
    assert!(matches!(
        ack.variable_header,
        VariableHeader::ForwardFlushedAck {
            request_id: 55,
            stream_id: StreamId(731),
            extent_id: ExtentId(1),
        }
    ));
}

/// CARBON-001 regression: extent progress/report respects write quorum and Phase 2 commit prunes superseded extents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn progress_and_report_respect_quorum_and_commit_prunes_superseded() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(64 * 1024);
    let store = Arc::new(store);
    let stream_id = StreamId(732);

    // Secondary store must NEVER emit active extent progress.
    let sec_store = ExtentNodeStore::new();
    let _ = register_secondary_extent_sync(
        &sec_store,
        stream_id,
        ExtentId(1),
        Epoch(0),
        Offset(0),
        4096,
    );
    sec_store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"sec-only")),
            ),
            None,
        )
        .await;
    assert!(
        sec_store.snapshot_active_extents().is_empty(),
        "Secondary must never emit UpdateExtentProgress"
    );

    // Register RF=2 Primary with small 64B extent capacity (2 records fill E1).
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64,
                    max_capacity: 64,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec!["127.0.0.1:19991".to_string()],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(reg, None)
            .await
            .unwrap()
            .is_error_response()
    );

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    let payload = Bytes::from_static(&[b'p'; 16]); // 28B per record (12B hdr + 16B) -> 2 records = 56B, 3rd rolls to E2.

    // Append record 0 and record 1 on E1 without Secondary watermark -> 0 quorum progress!
    for req_id in [10u32, 11u32] {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(payload.clone()),
                ),
                Some(&resp_tx),
            )
            .await;
    }
    assert!(
        store.snapshot_active_extents().is_empty(),
        "unacknowledged RF=2 writes must not surface in snapshot_active_extents"
    );

    // Secondary ACKs offset 0 (quorum_end = 1 < local_end = 2) -> progress reports 1, not 2!
    {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        let _ = aq.update_watermark(Epoch(0), ExtentId(1), 0, 0);
    }
    assert_eq!(
        store.snapshot_active_extents(),
        vec![(stream_id, ExtentId(1), 1, Epoch(0))]
    );

    // Append record 2 -> locally seals E1 [0, 2) (NOT yet quorum-sealed at offset 1!) and opens E2 [2, 3).
    store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 12,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            Some(&resp_tx),
        )
        .await;

    // Before E1 reaches write quorum at offset 1, report_extents MUST NOT report E1 as Sealed,
    // and E2's active end_offset must be start_offset (2), never 0!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let reported = stream.report_extents(Epoch(0));
        assert_eq!(
            reported,
            vec![
                (
                    ExtentId(1),
                    Offset(0),
                    0,
                    common::types::ExtentState::Mutable,
                    0,
                    0,
                ),
                (
                    ExtentId(2),
                    Offset(2),
                    2,
                    common::types::ExtentState::Mutable,
                    0,
                    0,
                ),
            ]
        );
    }
    assert_eq!(store.allocated_arena_bytes(), 128);

    // Now simulate Secondary fallback seal committing E1 at end_offset=1 via Phase 2 Commit:
    // E2 (superseded extent > E1) must be pruned from memory and release its 64B arena budget!
    let commit_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 99,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 1,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_resp.is_error_response());
    assert_eq!(
        store.allocated_arena_bytes(),
        64,
        "superseded extent E2 must be pruned and release ArenaBudget on SealExtentNodeCommit"
    );
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert!(
            stream.with_extent(ExtentId(2), |_| ()).is_none(),
            "superseded extent E2 must be removed from stream"
        );
        assert_eq!(
            stream.read(ExtentId(1), Offset(0), 10).unwrap().len(),
            1,
            "E1 must be truncated to authoritative end_offset=1"
        );
    }
}

/// CARBON-002 regression: incomplete sealed and quarantined active Secondary reads return an error so clients fail over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incomplete_sealed_and_quarantined_active_secondary_reads_error() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(733);
    let extent_id = ExtentId(1);

    let reg =
        register_secondary_extent_sync(&store, stream_id, extent_id, Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    // Replicate contiguous records 0, 1, 2 on Secondary.
    let mut bp = 0u64;
    for i in 0..3u64 {
        let p = Bytes::from(format!("rec-{i}"));
        let len = crate::extent::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        let wm = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id,
                        extent_id,
                        epoch: Epoch(0),
                        offset: Offset(i),
                        byte_pos: bp,
                        offset_span: 1,
                        timestamp_ms: 1000,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(p),
                ),
                None,
            )
            .await;
        assert!(wm.is_some());
        bp += len;
    }

    // Inject a gap at offset 4 (skipping offset 3) -> Secondary quarantines Epoch(0).
    let gapped = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    offset: Offset(4),
                    byte_pos: bp,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"gap")),
            ),
            None,
        )
        .await;
    assert!(gapped.is_none());
    assert!(store.forwarding_quarantined(stream_id, Epoch(0)));

    // 1. Active quarantined extent: reading existing prefix 0..3 succeeds, while
    //    reading at frozen frontier offset 3 MUST return an error (not empty EOF).
    let ok_prefix = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 1,
                    stream_id,
                    extent_id,
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 0,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ok_prefix.is_error_response());
    assert_eq!(ok_prefix.count(), 3);

    let active_quarantined_tail = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 2,
                    stream_id,
                    extent_id,
                    offset: Offset(3),
                    max_entries: 5,
                    max_offset: 0,
                    max_bytes: 0,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        active_quarantined_tail.is_error_response(),
        "quarantined Active Secondary read at frozen frontier must error instead of returning empty EOF"
    );

    // 2. Phase 2 SealExtentNodeCommit seals extent 1 at authoritative end_offset = 6
    //    (while Secondary only holds 0..3).
    let commit = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 3,
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 6,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit.is_error_response());

    // Prefix 0..3 remains readable; missing range [3, 6) errors; offset >= 6 returns empty.
    let sealed_prefix = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 4,
                    stream_id,
                    extent_id,
                    offset: Offset(1),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 0,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!sealed_prefix.is_error_response());
    assert_eq!(sealed_prefix.count(), 2);

    for missing_off in [3u64, 5u64] {
        let incomplete = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Read {
                        request_id: 10 + missing_off as u32,
                        stream_id,
                        extent_id,
                        offset: Offset(missing_off),
                        max_entries: 4,
                        max_offset: 0,
                        max_bytes: 0,
                        s3_key: None,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert!(
            incomplete.is_error_response(),
            "incomplete Sealed Secondary must error at missing committed offset {missing_off}"
        );
    }

    let at_sealed_end = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 20,
                    stream_id,
                    extent_id,
                    offset: Offset(6),
                    max_entries: 4,
                    max_offset: 0,
                    max_bytes: 0,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!at_sealed_end.is_error_response());
    assert_eq!(at_sealed_end.count(), 0);
}

async fn register_memory(store: &ExtentNodeStore, id: u32, role: u8) -> Frame {
    let mut config = test_config(id, 2);
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 256;
    config.policy.max_capacity = 2048;
    store
        .handle_register_extent(Frame::new(
            VariableHeader::RegisterExtent {
                request_id: id,
                extent_id: ExtentId(1),
                role,
                start_offset: Offset(0),
                config,
                replica_addrs: vec!["peer".into()],
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
}

#[tokio::test]
async fn memory_admission_charges_primary_and_secondary_once() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(3071);
    for (id, role) in [(1, 0), (1, 0), (2, 1)] {
        assert!(!register_memory(&store, id, role).await.is_error_response());
    }
    assert_eq!(store.arena_budget.minimum_windows(), 2048);
    assert_eq!(
        register_memory(&store, 3, 0).await.error_code(),
        ErrorCode::ResourceExhausted as u16
    );
    assert_eq!(store.arena_budget.minimum_windows(), 2048);
    for i in 0..10 {
        let n = store
            .seal_and_create(StreamId(1), SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap();
        assert_eq!(n.new_extent_capacity, 256);
        let stream = store.streams.pin().get(&StreamId(1)).unwrap().clone();
        assert_eq!(stream.view().extents.len(), (i + 2).min(4));
        assert!(store.allocated_arena_bytes() <= store.arena_budget.max_bytes());
    }
}

#[tokio::test]
async fn memory_growth_respects_peer_and_falls_back_on_demand_pressure() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(8192);
    assert!(!register_memory(&store, 1, 0).await.is_error_response());
    store
        .arena_budget
        .update_peer_growth([("peer".into(), 1)].into());
    let roll = || {
        store
            .seal_and_create(StreamId(1), SealReason::ExtentFull)
            .into_rolled_over()
            .unwrap()
            .new_extent_capacity
    };
    assert_eq!(roll(), 256);
    store.arena_budget.update_peer_growth(Default::default());
    assert_eq!(roll(), 512);
    let pin = store.arena_budget.try_reserve(6550).unwrap();
    assert_eq!(roll(), 512);
    drop(pin);
    assert_eq!(roll(), 1024);
}

#[tokio::test]
async fn memory_cross_stream_reclamation_preserves_active_arenas() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(4096);
    for id in 1..=2 {
        assert!(!register_memory(&store, id, 0).await.is_error_response());
        let stream = store.streams.pin().get(&StreamId(id)).unwrap().clone();
        stream.push_test_pool_writer(crate::extent::ExtentWriter::with_capacity_and_budget(
            ExtentId(0),
            Offset(0),
            256,
            Epoch(0),
            store.arena_budget.try_reserve(256),
        ));
    }
    let pin = store.arena_budget.try_reserve(2600).unwrap();
    store.reclaim_spares().await;
    drop(pin);
    for id in 1..=2 {
        let stream = store.streams.pin().get(&StreamId(id)).unwrap().clone();
        assert_eq!(stream.resource_stats().arena_pool_bytes, 0);
        assert_eq!(stream.mutable_extent_id(), Some(ExtentId(1)));
    }
}

#[tokio::test]
async fn memory_deferred_retry_preserves_framed_request_size() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(2048);
    assert!(!register_memory(&store, 1, 0).await.is_error_response());
    let stream = store.streams.pin().get(&StreamId(1)).unwrap().clone();
    let pin = store.arena_budget.try_reserve(1500).unwrap();
    let mut leader = stream.try_acquire_leader(1).ok().unwrap();
    leader.with_state_mut(|state| state.require_framed_append(400));
    let _ = leader.finish();
    assert!(matches!(
        store.seal_and_create(StreamId(1), SealReason::ExtentFull),
        crate::stream::SealOutcome::SealedOnly { .. }
    ));
    drop(pin);
    let successor = stream.try_create_deferred_successor().unwrap();
    assert_eq!(successor.new_extent_capacity, 400);
    assert_eq!(successor.new_extent_id, ExtentId(2));
    assert!(!stream.has_deferred_successor());
}

#[tokio::test]
async fn memory_delete_releases_window_inline_even_with_external_stream_ref() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(2048);
    assert!(!register_memory(&store, 1, 0).await.is_error_response());
    assert_eq!(store.arena_budget.minimum_windows(), 1024);

    // Simulate a concurrent reader / reclamation task holding an Arc<Stream>.
    let held_ref = store.streams.pin().get(&StreamId(1)).unwrap().clone();
    let resp = store
        .handle_delete_stream(Frame::new(
            VariableHeader::DeleteStream {
                request_id: 99,
                stream_id: StreamId(1),
                s3_keys: Vec::new(),
            },
            None,
        ))
        .await;
    assert!(!resp.is_error_response());
    // Must release immediately on the inline delete path, before `held_ref` drops.
    assert_eq!(store.arena_budget.minimum_windows(), 0);
    drop(held_ref);
}

#[tokio::test]
async fn whole_batch_grows_successor_beyond_normal_tier_without_splitting() {
    for class in [StorageClass::Memory, StorageClass::S3] {
        let store = ExtentNodeStore::new();
        let sid = StreamId(501);
        let mut config = test_config(sid.0, 1);
        config.storage_class = class;
        config.policy.min_capacity = 256;
        config.policy.max_capacity = 2048;
        config.policy.scale_factor = 2;
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 1,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config,
                replica_addrs: vec![],
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        );
        assert!(
            !store
                .handle_frame(reg, None)
                .await
                .unwrap()
                .is_error_response()
        );
        let stream = store.streams.pin().get(&sid).unwrap().clone();
        let request = |size| {
            let data = vec![1u8; size];
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 2,
                    stream_id: sid,
                    epoch: Epoch(0),
                    entry_count: 2,
                    sequences: vec![],
                },
                Some(pack_test_batch_entries(&[(&data, 0, 3), (&data, 0, 5)])),
            )
        };
        // Each entry fits individually. Together they exceed the maximum by two bytes.
        let err = store.handle_frame(request(1009), None).await.unwrap();
        assert_eq!(err.error_code(), ErrorCode::PayloadTooLarge as u16);
        assert_eq!(stream.max_offset(), Offset(0));
        assert_eq!(stream.mutable_extent_id(), Some(ExtentId(1)));
        let ack = store.handle_frame(request(1008), None).await.unwrap();
        assert!(!ack.is_error_response(), "{}", ack.error_message());
        assert_eq!(ack.extent_id(), ExtentId(2));
        assert_eq!(stream.max_offset(), Offset(8));
        let view = stream.view();
        let active = view.extents.last().unwrap();
        assert_eq!(active.capacity(), 2048);
        assert_eq!(active.bytes_written(), 2048);
    }
}
