use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extent_full_under_s3_backpressure_emits_flush_checksum_and_real_extent_id() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(211);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 2, // allow 2 extents total
                    min_capacity: 64,
                    max_capacity: 64,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    store.handle_frame(reg, None).await;

    // Attach a downstream channel to verify ForwardChecksum is sent on SealedOnly.
    let (fwd_tx, mut fwd_rx) = crate::downstream::DownstreamSender::test_channel(16);
    {
        let guard = store.streams.pin();
        guard
            .get(&stream_id)
            .unwrap()
            .set_downstream_txs(vec![fwd_tx]);
    }

    // Fill extent 1 (64B arena -> 1 record of 40B fits, 2nd triggers autonomous rollover to extent 2).
    let payload = Bytes::from(vec![b'a'; 40]);
    for req_id in 2..=3u32 {
        let resp = store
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
                None,
            )
            .await
            .unwrap();
        assert!(!resp.is_error_response(), "req {req_id} should succeed");
    }
    // Drain extent 1's flush & checksum (do NOT mark extent 1 flushed -> backpressure armed).
    let flush1 = flush_rx.try_recv().expect("extent 1 flush queued");
    assert_eq!(flush1.extent_id, ExtentId(1));
    while fwd_rx.try_recv().is_ok() {}

    // Now extents=[1(Sealed, unflushed), 2(Active, 44B used)].
    // Another 40B append overflows extent 2 and hits S3 backpressure.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(
        resp.extent_id(),
        ExtentId(2),
        "backpressure error must carry the real sealed extent_id, not ExtentId(0)"
    );

    // Immediate FlushRequest and ForwardChecksum must have been emitted for extent 2.
    let flush2 = flush_rx
        .try_recv()
        .expect("extent 2 must be queued for S3 flush immediately on SealedOnly");
    assert_eq!(flush2.extent_id, ExtentId(2));
    assert_eq!(flush2.end_offset, 2);

    let mut saw_checksum_ext2 = false;
    while let Ok(item) = fwd_rx.try_recv() {
        let frame = item.into_frame();
        if let VariableHeader::ForwardChecksum { extent_id, .. } = frame.variable_header
            && extent_id == ExtentId(2)
        {
            saw_checksum_ext2 = true;
        }
    }
    assert!(
        saw_checksum_ext2,
        "ForwardChecksum for extent 2 must be sent on SealedOnly"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn extent_full_under_memory_budget_seals_flushes_and_tick_defers() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);
    let created = Instant::now();
    // See `system_tick_triggers_time_based_flush_for_s3_stream`: 1µs stays exact
    // after jitter rounding, and fastant cannot subtract 60s before its anchor.
    store.set_flush_interval(Duration::from_micros(1));
    store.set_idle_shrink_threshold(Duration::from_secs(300));
    // Budget fits only 1 extent (64 bytes), blocking successor creation.
    store.set_max_memory_bytes(64);

    let stream_id = StreamId(212);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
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
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    store.handle_frame(reg, None).await;

    // Append one 40B record and age the extent past flush_interval.
    let payload = Bytes::from(vec![b'b'; 40]);
    let ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ok.is_error_response());
    {
        let streams = store.streams.pin();
        streams
            .get(&stream_id)
            .unwrap()
            .set_active_extent_created_at(Some(created));
    }

    // TimeBasedFlush tick must defer (Skipped) when memory budget blocks successor creation,
    // leaving extent 1 Active and writable.
    store
        .handle_frame(Frame::system_tick(stream_id, Epoch(0)), None)
        .await;
    assert!(
        flush_rx.try_recv().is_err(),
        "TimeBasedFlush tick must defer when memory budget is full"
    );
    {
        let streams = store.streams.pin();
        assert!(
            streams.get(&stream_id).unwrap().is_mutable(),
            "active extent must remain mutable after deferred tick seal"
        );
    }

    // Overflowing extent 1 (ExtentFull) MUST seal extent 1, enqueue flush, and return real ExtentId(1).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(resp.extent_id(), ExtentId(1));

    let flush_req = flush_rx
        .try_recv()
        .expect("ExtentFull under memory budget must still seal and enqueue S3 flush");
    assert_eq!(flush_req.extent_id, ExtentId(1));
    assert_eq!(flush_req.end_offset, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn phase1_seal_defers_s3_flush_until_phase2_commit_with_authoritative_offset() {
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 42, 1).await;
    append_n(&store, sid, 5).await;

    // Phase 1 (Prepare): seals locally at 5, must NOT flush uncommitted data yet.
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 5);
    assert!(
        flush_rx.try_recv().is_err(),
        "Phase 1 Prepare must defer S3 flush until Phase 2 Commit"
    );

    // Phase 2 (Commit): SM delivers authoritative committed offset = 3.
    let commit = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 99,
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            start_offset: 0,
            end_offset: 3,
        },
        None,
    );
    let resp = store.handle_frame(commit, None).await.unwrap();
    assert!(!resp.is_error_response());

    let req = flush_rx
        .try_recv()
        .expect("Phase 2 Commit must enqueue Primary S3 flush with authoritative offset");
    assert_eq!(req.stream_id, sid);
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 3);
    assert!(
        flush_rx.try_recv().is_err(),
        "duplicate Commit must not enqueue duplicate flush"
    );

    // Readable count on the extent must also be capped at 3.
    let readable = store
        .streams
        .pin()
        .get(&sid)
        .and_then(|s| s.with_extent(ExtentId(1), |e| e.readable_offset_span()))
        .unwrap();
    assert_eq!(readable, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_clears_deferred_backpressure_successor() {
    let (flush_tx, _flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);
    // Tight budget: fits 1 x 4096 extent, blocks 2nd extent -> SealedOnly + deferred_successor.
    store.set_max_memory_bytes(5000);

    let stream_id = StreamId(43);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 4096,
                    max_capacity: 4096,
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
    );
    store.handle_frame(reg, None).await;

    let payload = Bytes::from(vec![b'x'; 2500]);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await;
    // Second append overflows -> SealedOnly -> sets deferred_successor (Stage 1: ResourceExhausted).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.error_code(), ErrorCode::ResourceExhausted as u16);
    assert!(
        store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .has_deferred_successor()
    );

    // Explicit SM Phase 2 SealExtentNodeCommit MUST clear deferred_successor.
    let commit = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 4,
            stream_id,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            start_offset: 0,
            end_offset: 1,
        },
        None,
    );
    store.handle_frame(commit, None).await;
    assert!(
        !store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .has_deferred_successor()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handle_seal_fences_epoch_against_appends_and_rollovers() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 44, 1).await;
    append_n(&store, sid, 2).await;

    // SM seals epoch 0.
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 2);

    // Epoch 0 is now fenced: autonomous seal_and_create must skip and new appends fail.
    assert!(matches!(
        store.seal_and_create(sid, crate::stream::SealReason::ExtentFull),
        crate::stream::SealOutcome::Skipped
    ));
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 99,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"blocked")),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::EpochSealed as u16);

    // Re-registering at epoch 1 unblocks writes cleanly.
    let reg_e1 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 100,
            extent_id: ExtentId(2),
            role: 0,
            start_offset: Offset(2),
            config: StreamConfig {
                stream_id: sid,
                replication_factor: 1,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 4096,
                    max_capacity: 4096,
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
    );
    let ack = store.handle_frame(reg_e1, None).await.unwrap();
    assert!(!ack.is_error_response());

    let ok_append = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 101,
                    stream_id: sid,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"allowed-e1")),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ok_append.is_error_response());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_crc32_mismatch_marks_corrupt_quarantines_and_blocks_read_and_flush() {
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = StreamId(45);
    // Secondary receives ForwardInitExtent + 1 Forward record.
    let reg = register_secondary_extent_sync(&store, sid, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    let fwd = Frame::new(
        VariableHeader::Forward {
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            offset: Offset(0),
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"hello")),
    );
    let wm = store.handle_frame(fwd, None).await;
    assert!(wm.is_some());

    // Deliver a intentionally wrong CRC32 checksum with exact byte length (4 + 5 = 9).
    let bad_cs = Frame::new(
        VariableHeader::ForwardChecksum {
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            checksum: 0xDEAD_BEEF,
            committed_bytes: 9,
        },
        None,
    );
    store.handle_frame(bad_cs, None).await;

    // 1. Extent must be marked corrupt and stream epoch quarantined.
    let is_corrupt = store
        .streams
        .pin()
        .get(&sid)
        .and_then(|s| s.with_extent(ExtentId(1), |e| e.is_corrupt()))
        .unwrap();
    assert!(is_corrupt);
    assert!(store.forwarding_quarantined(sid, Epoch(0)));

    // 2. Local Read must refuse to serve corrupted bytes.
    let read_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 200,
                    stream_id: sid,
                    extent_id: ExtentId(1),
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
    assert!(read_resp.is_error_response());

    // 3. DR FlushExtent must refuse to upload corrupted bytes to S3.
    let flush_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 201,
                    stream_id: sid,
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
    assert!(!flush_resp.is_error_response());
    assert!(
        flush_rx.try_recv().is_err(),
        "corrupt extent must never be enqueued for S3 DR flush"
    );
}

#[test]
fn send_forward_with_init_does_not_deadlock_with_concurrent_writer() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // Regression test for re-entrant `parking_lot::RwLock::read()` deadlock:
    // previously `maybe_build_init_forward` called `stream.max_extents()` and
    // `stream.storage_class()` inside `stream.with_extent(...)`, deadlocking
    // whenever a concurrent writer (e.g. standby pre-allocation or eviction)
    // parked on `stream.inner.write()` between the outer and inner reads.
    let store = Arc::new(ExtentNodeStore::new());
    let stream = Arc::new(Stream::new(StreamId(77)));
    stream.set_max_extents(4);
    let (tx, mut rx) = crate::downstream::DownstreamSender::test_channel(1024);
    stream.set_downstream_txs(vec![tx]);
    for i in 1..=200u32 {
        stream.register_extent(ExtentId(i), Offset(i as u64 * 10), Epoch(1), 4096);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writer_stream = Arc::clone(&stream);
    let writer_stop = Arc::clone(&stop);
    let writer = std::thread::spawn(move || {
        while !writer_stop.load(Ordering::Relaxed) {
            writer_stream.set_max_extents(4);
        }
    });

    for i in 1..=200u32 {
        let fwd = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id: StreamId(77),
                extent_id: ExtentId(i),
                epoch: Epoch(1),
                checksum: 0xdeadbeef,
                committed_bytes: 128,
            },
            None,
        );
        store.send_forward_with_init(&stream, fwd);
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let mut init_count = 0usize;
    let mut checksum_count = 0usize;
    while let Ok(item) = rx.try_recv() {
        let frame = item.into_frame();
        match frame.variable_header {
            VariableHeader::ForwardInitExtent {
                cache_extents: 4, ..
            } => init_count += 1,
            VariableHeader::ForwardChecksum { .. } => checksum_count += 1,
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert_eq!(init_count, 200);
    assert_eq!(checksum_count, 200);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_unflushed_extents_skips_prior_epoch_secondary_extents() {
    // Regression test for ChaosBlade P2: when a node was a lagging Secondary in
    // epoch 0 and is promoted to Primary in epoch 1, `reconcile_unflushed_extents()`
    // must NOT enqueue a local flush for the epoch-0 Secondary extent (whose
    // local end_offset may be shorter than SM's authoritative end_offset).
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(88);

    // 1. Node acts as Secondary in epoch 0 and receives 2 records on extent 1.
    let reg0 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg0.is_error_response());
    for i in 0..2u64 {
        let _ = store
            .handle_forward(Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    offset: Offset(i),
                    byte_pos: i * 20,
                    offset_span: 1,
                    timestamp_ms: 1000 + i,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"1234")),
            ))
            .await;
    }
    // SM seals epoch-0 extent 1 (suppose Primary actually committed 5 records).
    {
        let guard = store.streams.pin();
        guard.get(&stream_id).unwrap().seal(ExtentId(1), Some(5));
    }

    // 2. Node is promoted to Primary in epoch 1 on extent 2 (start_offset=5).
    let mut cfg = test_config(stream_id.0, 1);
    cfg.epoch = Epoch(1);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 10,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(5),
                    config: cfg,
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

    // 3. Reconcile must skip epoch-0 extent 1 (prior epoch!).
    store.reconcile_unflushed_extents();
    assert!(
        flush_rx.try_recv().is_err(),
        "newly promoted epoch-1 Primary must never reconcile epoch-0 Secondary extent 1"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deferred_successor_two_stage_grace_s3_escalation_and_proactive_resume() {
    use common::config::DEFAULT_S3_FAILOVER_ERROR_THRESHOLD;
    use std::time::Duration;

    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);
    // Tight budget: fits 1 x 4096 extent, blocks 2nd extent -> SealedOnly + deferred_successor.
    store.set_max_memory_bytes(5000);
    store.set_backpressure_failover_grace(Duration::from_millis(80));

    let stream_id = StreamId(45);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 4096,
                    max_capacity: 4096,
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
    );
    store.handle_frame(reg, None).await;

    let payload = Bytes::from(vec![b'x'; 2500]);
    let ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ok.is_error_response());

    // 1. Overflow -> SealedOnly + deferred_successor -> Stage 1 returns ResourceExhausted.
    let resp1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp1.error_code(), ErrorCode::ResourceExhausted as u16);

    // AppendBatch within Stage 1 grace window ALSO returns ResourceExhausted.
    let mut raw_batch = bytes::BytesMut::new();
    raw_batch.extend_from_slice(&(10u32.to_be_bytes()));
    raw_batch.extend_from_slice(&(0u64.to_be_bytes()));
    raw_batch.extend_from_slice(&(1u32.to_be_bytes()));
    raw_batch.extend_from_slice(&[b'y'; 10]);
    let batch_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(0),
                    entry_count: 1,
                    sequences: Vec::new(),
                },
                Some(raw_batch.clone().freeze()),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(batch_resp.error_code(), ErrorCode::ResourceExhausted as u16);

    // 2. Stage 2 fast escalation on S3 impairment even while elapsed < grace.
    for _ in 0..DEFAULT_S3_FAILOVER_ERROR_THRESHOLD {
        store.record_s3_flush_err();
    }
    assert!(store.is_s3_impaired());
    let resp_impaired = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 5,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp_impaired.error_code(), ErrorCode::SealRequired as u16);

    // Clearing S3 impairment returns to Stage 1 while grace hasn't expired yet.
    store.record_s3_flush_ok();
    assert!(!store.is_s3_impaired());

    // 3. Stage 2 escalation once backpressure_failover_grace elapses.
    tokio::time::sleep(Duration::from_millis(95)).await;
    let resp_expired = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 6,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp_expired.error_code(), ErrorCode::SealRequired as u16);

    // 4. Proactive resume: marking extent 1 flushed (and raising budget / evicting)
    //    allows `try_resume_deferred_successors_after_flush` to create extent 2 in epoch 0.
    store.arena_budget.set_max_bytes(16_384);
    store
        .try_resume_deferred_successors_after_flush(stream_id)
        .await;
    assert!(
        !store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .has_deferred_successor(),
        "proactive resume should clear deferred_successor once arena budget frees"
    );
    let resp_resumed = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 7,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        !resp_resumed.is_error_response(),
        "append should succeed on resumed epoch-0 successor extent, got {:?}",
        resp_resumed.error_message()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_sm_seal_always_returns_epoch_sealed_even_with_grace_enabled() {
    let mut store = ExtentNodeStore::new();
    store.set_backpressure_failover_grace(std::time::Duration::from_secs(30));
    let sid = register_stream(&store, 46, 1).await;
    append_n(&store, sid, 2).await;

    // SM seals epoch 0 directly (deferred_successor == None).
    let _ = seal_via_rpc(&store, sid, ExtentId(1)).await;

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 99,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"after-sm-seal")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.error_code(), ErrorCode::EpochSealed as u16);
}
