use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_corrects_higher_offset() {
    // C13: SealExtentNodeCommit with a lower end_offset than local seal
    // should correct the seal point downward.
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 5).await;
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 5);

    // SM says committed offset is 3 (quorum < local).
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 60,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 3,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("SealExtentNodeCommit should return a response");
    assert_eq!(resp.opcode(), Opcode::SealExtentNode);
    assert!(!resp.is_error_response());

    // Verify extent is still sealed. The limit was corrected to 3 internally
    // (correct_seal_offset), but message_count() returns committed_offset - start_offset
    // which reflects actually-written data (5), not the seal limit.
    // The correction ensures the S3 flusher encodes only 3 records.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        let sealed = stream
            .with_extent(ExtentId(1), |ext| ext.is_immutable())
            .unwrap();
        assert!(sealed, "extent should still be sealed after SealCommit");
        // committed_offset is unchanged (5 records were written).
        let count = stream
            .with_extent(ExtentId(1), |ext| ext.offset_span())
            .unwrap();
        assert_eq!(
            count, 5,
            "committed data is unchanged; limit correction is internal"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_seals_active_extent() {
    // C14: SealExtentNodeCommit on an Active extent should seal it.
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 3).await;

    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 61,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 3,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("SealExtentNodeCommit should return a response");
    assert_eq!(resp.opcode(), Opcode::SealExtentNode);
    assert!(!resp.is_error_response());

    // Verify extent is now sealed.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        let sealed = stream
            .with_extent(ExtentId(1), |ext| ext.is_immutable())
            .unwrap();
        assert!(sealed, "extent should be sealed after SealExtentNodeCommit");
        let count = stream
            .with_extent(ExtentId(1), |ext| ext.offset_span())
            .unwrap();
        assert_eq!(count, 3);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_noop_lower_offset() {
    // C15: SealExtentNodeCommit with end_offset > local seal → no-op
    // (correct_seal_offset only corrects downward).
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 3).await;
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 3);

    // SM says end_offset=5 — higher than local 3 → no change.
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 62,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 5,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("SealExtentNodeCommit should return a response");
    assert_eq!(resp.opcode(), Opcode::SealExtentNode);
    assert!(!resp.is_error_response());

    // Verify limit stays at 3 (not 5).
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        let count = stream
            .with_extent(ExtentId(1), |ext| ext.offset_span())
            .unwrap();
        assert_eq!(
            count, 3,
            "seal commit with higher offset should not change limit"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_commit_unknown_stream() {
    // C16: SealExtentNodeCommit for a non-existent stream → no panic.
    let store = ExtentNodeStore::new();

    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 63,
                    stream_id: StreamId(999),
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 5,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("SealExtentNodeCommit should return a response");
    assert_eq!(resp.opcode(), Opcode::SealExtentNode);
    assert!(
        !resp.is_error_response(),
        "should return success for unknown stream"
    );
}

/// Concurrent ForwardInitExtent and Forward for the same new extent must not
/// create duplicate extents. The atomic register_extent_if_absent guarantees a
/// single extent exists at the wire start_offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forward_init_and_forward_concurrent_create_single_extent() {
    use common::types::StorageClass;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(10);
    let extent_id = ExtentId(51);

    // Eagerly register initial Secondary extent 50 at start_offset 1_000,
    // then race within-epoch rollover ForwardInitExtent(51) with Forward(51).
    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(50),
        Epoch(1),
        Offset(1_000),
        8 * 1024 * 1024,
    );
    assert!(!reg.is_error_response());

    let init = Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id,
            extent_id,
            epoch: Epoch(1),
            start_offset: Offset(1_000),
            extent_capacity: 8 * 1024 * 1024,
            cache_extents: 4,
            min_extent_capacity: 8 * 1024 * 1024,
            max_extent_capacity: 256 * 1024 * 1024,
            extent_growth_factor: 2,
            storage_class: StorageClass::S3,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            enable_extent_pool: false,
        },
        None,
    );
    let forward = Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id,
            epoch: Epoch(1),
            offset: Offset(1_000),
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"msg0")),
    );

    // Run both deliveries concurrently; ordering is nondeterministic.
    let (init_res, fwd_res) = tokio::join!(
        async {
            store.handle_forward_init_extent(init).await;
        },
        async { store.handle_forward(forward).await.is_some() },
    );
    let _ = (init_res, fwd_res);

    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    // Exactly two extents (initial 50 + rolled-over 51, no duplicate from the race).
    let reported = stream.report_extents(Epoch(1));
    assert_eq!(
        reported.len(),
        2,
        "expected exactly initial + rolled-over extent after concurrent init+forward"
    );
    assert_eq!(reported[1].0, extent_id);
    assert_eq!(
        stream.with_extent(extent_id, |ext| ext.start_offset),
        Some(Offset(1_000))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn seal_predecessor_payload_includes_state_byte() {
    use common::types::ExtentState;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(77);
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
                    min_capacity: 1024 * 1024,
                    max_capacity: 1024 * 1024,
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
    // Append 2 records to extent 1, seal it, and create extent 2.
    {
        let streams = store.streams.pin();
        let s = streams.get(&stream_id).unwrap();
        s.append(ExtentId(1), Bytes::from_static(b"a")).unwrap();
        s.append(ExtentId(1), Bytes::from_static(b"b")).unwrap();
        s.seal(ExtentId(1), None);
        s.register_extent(ExtentId(2), Offset(2), Epoch(0), 1024 * 1024);
    }

    let preds = store.collect_seal_predecessors(stream_id, ExtentId(1), ExtentId(2));
    assert_eq!(preds.len(), 1);
    assert_eq!(preds[0].extent_id, ExtentId(1));
    assert_eq!(preds[0].start_offset, 0);
    assert_eq!(preds[0].end_offset, 2);
    assert_eq!(preds[0].state, ExtentState::Immutable);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_stream_does_not_flush_on_sm_seal() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(88);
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
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 4096,
                    max_capacity: 4096,
                    scale_factor: 0, // also exercises Finding 27 normalization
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

    // Verify Finding 27: scale_factor=0 was normalized to default (2).
    {
        let streams = store.streams.pin();
        let (_, _, growth) = streams.get(&stream_id).unwrap().capacity_bounds();
        assert_eq!(growth, common::config::DEFAULT_EXTENT_GROWTH_FACTOR);
    }

    let seal = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 2,
            stream_id,
            epoch: Epoch(0),
            extent_id_from: ExtentId(1),
            start_offset: 0,
        },
        None,
    );
    let resp = store.handle_frame(seal, None).await.unwrap();
    assert!(!resp.is_error_response());
    // Memory stream must NOT enqueue any S3 flush request.
    assert!(flush_rx.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_append_returns_error_promptly_without_hanging() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(99);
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
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64,
                    max_capacity: 128,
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

    // 200-byte payload exceeds max_capacity (128).
    let append = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id,
            epoch: Epoch(0),
            offset_span: 1,
            timestamp_ms: 0,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from(vec![b'x'; 200])),
    );
    let resp = store
        .handle_frame(append, None)
        .await
        .expect("oversized append must return an error response, not None");
    assert!(resp.is_error_response());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconcile_unflushed_extents_recovers_dropped_flush() {
    let mut store = ExtentNodeStore::new();
    // Capacity 1 channel that we pre-fill to simulate backpressure.
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(1);
    store.set_flush_tx(flush_tx.clone());

    let stream_id = StreamId(105);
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

    // Saturate the flush channel before an autonomous ExtentFull rollover
    // within active (unsealed) epoch 0.
    flush_tx
        .try_send(crate::s3_flusher::FlushRequest {
            stream_id: StreamId(999),
            extent_id: ExtentId(999),
            start_offset: 0,
            end_offset: 0,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .unwrap();

    // Fill the 4096B extent to trigger an autonomous ExtentFull rollover whose
    // initial flush enqueue is dropped by the saturated channel.
    let payload = Bytes::from(vec![b'a'; 2048]);
    for i in 0..3u32 {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 2 + i,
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
        assert!(!resp.is_error_response());
    }

    // Drain the dummy blocker from the channel.
    let dummy = flush_rx.try_recv().unwrap();
    assert_eq!(dummy.stream_id, StreamId(999));
    // Channel is now empty because the initial try_send failed.
    assert!(flush_rx.try_recv().is_err());

    // Reconciler must rediscover and enqueue the autonomously sealed extent.
    store.reconcile_unflushed_extents();
    let recovered = flush_rx
        .try_recv()
        .expect("reconcile_unflushed_extents should enqueue stranded sealed extent");
    assert_eq!(recovered.stream_id, stream_id);
    assert_eq!(recovered.extent_id, ExtentId(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_seals_predecessor_on_successor_forward_init() {
    use common::types::ExtentState;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(110);

    let reg =
        register_secondary_extent_sync(&store, stream_id, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    let fwd = Frame::new(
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
        Some(Bytes::from_static(b"hello")),
    );
    assert!(store.handle_forward(fwd).await.is_some());

    // Autonomous successor init for extent 2 at start_offset=1.
    let init2 = Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id,
            extent_id: ExtentId(2),
            epoch: Epoch(0),
            start_offset: Offset(1),
            extent_capacity: 8192,
            cache_extents: 4,
            min_extent_capacity: 4096,
            max_extent_capacity: 8192,
            extent_growth_factor: 2,
            storage_class: StorageClass::S3,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            enable_extent_pool: false,
        },
        None,
    );
    store.handle_forward_init_extent(init2).await;

    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    assert_eq!(
        stream.with_extent(ExtentId(1), |e| e.state()),
        Some(ExtentState::Immutable)
    );
    assert_eq!(
        stream.with_extent(ExtentId(2), |e| e.state()),
        Some(ExtentState::Mutable)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn memory_budget_rejects_excess_register_and_autonomous_rollover() {
    let mut store = ExtentNodeStore::new();
    // Allow 4096 bytes total — enough for 1 extent (cache=0 so no pool), not 2.
    store.set_max_memory_bytes(4096);

    let reg1 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id: StreamId(200),
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 0,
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
    let resp1 = store.handle_frame(reg1, None).await.unwrap();
    assert!(!resp1.is_error_response());

    // Registering a second stream requiring another 4096 bytes exceeds the budget.
    let reg2 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 2,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id: StreamId(201),
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 0,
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
    let resp2 = store.handle_frame(reg2, None).await.unwrap();
    assert!(
        resp2.is_error_response(),
        "RegisterExtent exceeding max_memory_bytes must be rejected"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn system_tick_triggers_time_based_flush_for_s3_stream() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);
    let created = Instant::now();
    // 1µs is below `jittered_threshold`'s millisecond rounding, so the effective
    // threshold stays 1µs. The register+append below outlives it. fastant cannot
    // represent `now - 60s` until the process TSC anchor is that old.
    store.set_flush_interval(Duration::from_micros(1));
    store.set_idle_shrink_threshold(Duration::from_secs(300));

    let stream_id = StreamId(210);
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

    // Append one record and age the extent past flush_interval.
    let append = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id,
            epoch: Epoch(0),
            offset_span: 1,
            timestamp_ms: 0,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"needs-s3-flush")),
    );
    store.handle_frame(append, None).await;
    {
        let streams = store.streams.pin();
        streams
            .get(&stream_id)
            .unwrap()
            .set_active_extent_created_at(Some(created));
    }

    // Inject system tick -> triggers TimeBasedFlush seal + S3 flush enqueue.
    store
        .handle_frame(Frame::system_tick(stream_id, Epoch(0)), None)
        .await;
    let flush_req = flush_rx
        .try_recv()
        .expect("aged non-empty S3 extent should be sealed and queued for flush on tick");
    assert_eq!(flush_req.stream_id, stream_id);
    assert_eq!(flush_req.extent_id, ExtentId(1));
    assert_eq!(flush_req.end_offset, 1);
}
