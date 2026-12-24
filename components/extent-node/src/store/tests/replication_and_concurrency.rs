use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_readers_and_writers_different_streams() {
    const NUM_WRITER_STREAMS: u32 = 4;
    const NUM_READER_STREAMS: u32 = 4;
    const APPENDS_PER_STREAM: u64 = 2_000;
    const READS_PER_STREAM: u64 = 2_000;

    let store = Arc::new(ExtentNodeStore::new());

    let mut writer_sids = Vec::new();
    for i in 0..NUM_WRITER_STREAMS {
        let sid = register_stream(&store, i + 1, i).await;
        writer_sids.push(sid);
    }

    let mut reader_sids = Vec::new();
    for i in 0..NUM_READER_STREAMS {
        let sid = register_stream(&store, 100 + i + 1, 100 + i).await;
        for j in 0..100u32 {
            store
                .handle_frame(
                    Frame::new(
                        VariableHeader::Append {
                            request_id: j,
                            stream_id: sid,
                            epoch: Epoch(0),
                            offset_span: 1,
                            timestamp_ms: 0,
                            sequence: common::types::EntrySequence::NONE,
                        },
                        Some(Bytes::from(format!("pre-{j}"))),
                    ),
                    None,
                )
                .await
                .unwrap();
        }
        reader_sids.push(sid);
    }

    store.snapshot_metrics();

    let mut handles = Vec::new();

    for &sid in &writer_sids {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for seq in 0..APPENDS_PER_STREAM {
                let resp = store
                    .handle_frame(
                        Frame::new(
                            VariableHeader::Append {
                                request_id: seq as u32,
                                stream_id: sid,
                                epoch: Epoch(0),
                                offset_span: 1,
                                timestamp_ms: 0,
                                sequence: common::types::EntrySequence::NONE,
                            },
                            Some(Bytes::from_static(b"write-payload")),
                        ),
                        None,
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.opcode(), Opcode::Append);
            }
            "writer_done"
        }));
    }

    for &sid in &reader_sids {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            for _ in 0..READS_PER_STREAM {
                let resp = store
                    .handle_frame(
                        Frame::new(
                            VariableHeader::Read {
                                request_id: 0,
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
                assert_eq!(resp.opcode(), Opcode::Read);
                assert!(resp.count() > 0, "reader should get at least 1 message");
            }
            "reader_done"
        }));
    }

    for handle in handles {
        let result = handle.await.unwrap();
        assert!(result == "writer_done" || result == "reader_done");
    }

    for &sid in &writer_sids {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::QueryOffset {
                        request_id: 0,
                        stream_id: sid,
                        require_active_primary: false,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(resp.offset(), Offset(APPENDS_PER_STREAM));
    }

    for &sid in &reader_sids {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::QueryOffset {
                        request_id: 0,
                        stream_id: sid,
                        require_active_primary: false,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(resp.offset(), Offset(100));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_appends_same_stream() {
    const NUM_TASKS: u64 = 8;
    const APPENDS_PER_TASK: u64 = 2_000;

    let store = Arc::new(ExtentNodeStore::new());
    let sid = register_stream(&store, 1, 1).await;

    let start = Instant::now();

    let mut handles = Vec::new();
    for task_idx in 0..NUM_TASKS {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(16);
            let mut offsets = Vec::with_capacity(APPENDS_PER_TASK as usize);
            for seq in 0..APPENDS_PER_TASK {
                let result = store
                    .handle_frame(
                        Frame::new(
                            VariableHeader::Append {
                                request_id: seq as u32,
                                stream_id: sid,
                                epoch: Epoch(0),
                                offset_span: 1,
                                timestamp_ms: 0,
                                sequence: common::types::EntrySequence::NONE,
                            },
                            Some(Bytes::from(format!("t{task_idx}-m{seq}"))),
                        ),
                        Some(&resp_tx),
                    )
                    .await;

                let resp = if let Some(frame) = result {
                    frame
                } else {
                    resp_rx.recv().await.unwrap()
                };

                assert_eq!(resp.opcode(), Opcode::Append);
                offsets.push(resp.offset().0);
            }
            offsets
        }));
    }

    let mut all_offsets: Vec<u64> = Vec::new();
    for handle in handles {
        all_offsets.extend(handle.await.unwrap());
    }

    let elapsed = start.elapsed();

    let total = (NUM_TASKS * APPENDS_PER_TASK) as usize;
    assert_eq!(all_offsets.len(), total);

    all_offsets.sort_unstable();
    all_offsets.dedup();
    assert_eq!(
        all_offsets.len(),
        total,
        "duplicate offsets detected across tasks"
    );
    assert_eq!(*all_offsets.first().unwrap(), 0);
    assert_eq!(*all_offsets.last().unwrap(), (total - 1) as u64);

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 0,
                    stream_id: sid,
                    require_active_primary: false,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.offset(), Offset(total as u64));

    let throughput = total as f64 / elapsed.as_secs_f64();
    eprintln!(
        "\n=== Concurrent Same-Stream Benchmark ===\n\
         Tasks: {NUM_TASKS}, Appends/task: {APPENDS_PER_TASK}\n\
         Total appends: {total}\n\
         Elapsed: {:.2}ms\n\
         Throughput: {throughput:.0} ops/sec\n\
         =========================================\n",
        elapsed.as_secs_f64() * 1000.0,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_accepts_forwarded_append_after_seal() {
    let store = ExtentNodeStore::new();

    let reg = register_secondary_extent_sync(
        &store,
        StreamId(10),
        ExtentId(50),
        Epoch(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());

    for i in 0u32..2 {
        let byte_pos = i as u64 * 20;
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id: StreamId(10),
                        extent_id: ExtentId(50),
                        epoch: Epoch(0),
                        offset: Offset(i as u64),
                        byte_pos,
                        offset_span: 1,
                        timestamp_ms: 1000 + i as u64,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("msg{i}"))),
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(resp.opcode(), Opcode::Watermark);
    }

    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
                    stream_id: StreamId(10),
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(50),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(seal_resp.opcode(), Opcode::SealExtentNode);
    match &seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => {
            assert_eq!(*end_offset, 2);
        }
        _ => panic!("expected SealExtentNodeResp"),
    }

    for i in 2u32..4 {
        let byte_pos = i as u64 * 20;
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id: StreamId(10),
                        extent_id: ExtentId(50),
                        epoch: Epoch(0),
                        offset: Offset(i as u64),
                        byte_pos,
                        offset_span: 1,
                        timestamp_ms: 1000 + i as u64,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("msg{i}"))),
                ),
                None,
            )
            .await;
        assert!(
            resp.is_none(),
            "late forward for offset {i} beyond sealed limit should return None"
        );
    }

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: StreamId(10),
                    extent_id: ExtentId(50),
                    epoch: Epoch(0),
                    offset: Offset(4),
                    byte_pos: 80,
                    offset_span: 1,
                    timestamp_ms: 1004,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"should-fail")),
            ),
            None,
        )
        .await;
    assert!(
        resp.is_none(),
        "forward beyond sealed limit should return None"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handle_seal_is_idempotent() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;

    for i in 0u32..3 {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id: sid,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("msg{i}"))),
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(resp.opcode(), Opcode::Append);
    }

    let seal1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
                    stream_id: sid,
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
    assert_eq!(seal1.opcode(), Opcode::SealExtentNode);
    match &seal1.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => {
            assert_eq!(*end_offset, 3);
        }
        _ => panic!("expected SealExtentNodeResp"),
    }

    let seal2 = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 21,
                    stream_id: sid,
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
    assert_eq!(
        seal2.opcode(),
        Opcode::SealExtentNode,
        "second seal should return SealExtentNodeResp, not Error"
    );
    match &seal2.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => {
            assert_eq!(
                *end_offset, 3,
                "second seal should report same committed offset"
            );
        }
        _ => panic!("expected SealExtentNodeResp"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_with_stale_epoch_returns_epoch_stale() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;

    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        stream.set_epoch(Epoch(5));
    }

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 10,
                    stream_id: sid,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"stale")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::Append);
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::EpochStale as u16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_with_epoch_zero_bypasses_epoch_check() {
    let store = ExtentNodeStore::new();
    let sid = register_stream_at_epoch(&store, 1, 1, Epoch(5)).await;

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 10,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"wildcard")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::Append);
    assert!(!resp.is_error_response());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_with_matching_epoch_succeeds() {
    let store = ExtentNodeStore::new();
    let sid = register_stream_at_epoch(&store, 1, 1, Epoch(3)).await;

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 10,
                    stream_id: sid,
                    epoch: Epoch(3),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"correct")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::Append);
    assert!(!resp.is_error_response());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_seals_active_extent() {
    // B6: FlushExtent on an Active extent should seal it and enqueue a FlushRequest.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 3).await;

    // Extent is Active — send FlushExtent with end_offset=3.
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 50,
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
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(!resp.is_error_response());

    // Verify extent is now sealed.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        let sealed = stream
            .with_extent(ExtentId(1), |ext| ext.is_immutable())
            .unwrap();
        assert!(sealed, "extent should be sealed after FlushExtent");
    }

    // Verify FlushRequest was received.
    let req = flush_rx.try_recv().expect("expected FlushRequest");
    assert_eq!(req.stream_id, sid);
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_corrects_sealed_extent() {
    // B7: FlushExtent on a Sealed extent with a lower end_offset (SM quorum < local)
    // should correct the seal offset downward and enqueue a FlushRequest.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 5).await;
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 5);

    // Phase 1 (SealExtentNodePrepare) defers S3 flush until Phase 2 Commit or
    // DR FlushExtent delivers SM's authoritative offset.
    assert!(flush_rx.try_recv().is_err());

    // SM says quorum committed offset is 3 (lower than local 5).
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 51,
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
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(!resp.is_error_response());

    // Verify extent is still sealed and the FlushRequest carries the corrected offset.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        let sealed = stream
            .with_extent(ExtentId(1), |ext| ext.is_immutable())
            .unwrap();
        assert!(sealed, "extent should still be sealed after FlushExtent");
    }

    let req = flush_rx
        .try_recv()
        .expect("FlushExtent should enqueue FlushRequest");
    assert_eq!(req.stream_id, sid);
    assert_eq!(
        req.end_offset, 3,
        "FlushRequest should carry SM's corrected offset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_skips_flushed() {
    // B8: FlushExtent on an already-flushed extent → no FlushRequest.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 2).await;
    seal_via_rpc(&store, sid, ExtentId(1)).await;

    // Phase 1 does not enqueue flush prematurely before Phase 2 Commit.
    assert!(flush_rx.try_recv().is_err());

    // Mark as flushed.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&sid).unwrap();
        stream.with_extent(ExtentId(1), |ext| ext.mark_flushed());
    }

    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 52,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 2,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(!resp.is_error_response());
    assert!(
        flush_rx.try_recv().is_err(),
        "no FlushRequest should be sent for already-flushed extent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_skips_missing_extent() {
    // B9: FlushExtent for a non-existent extent → no FlushRequest, no panic.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let _sid = register_stream(&store, 1, 1).await;

    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 53,
                    stream_id: StreamId(1),
                    extent_id: ExtentId(99),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 10,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(!resp.is_error_response());
    assert!(
        flush_rx.try_recv().is_err(),
        "no FlushRequest for missing extent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_skips_missing_stream() {
    // B10: FlushExtent for a non-existent stream → no FlushRequest, no panic.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 54,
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
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(!resp.is_error_response());
    assert!(
        flush_rx.try_recv().is_err(),
        "no FlushRequest for missing stream"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_dedup() {
    // B11: Duplicate FlushExtent for the same (stream, extent) should be deduplicated.
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 3).await;
    seal_via_rpc(&store, sid, ExtentId(1)).await;

    // Phase 1 does not enqueue flush prematurely before Phase 2 Commit.
    assert!(flush_rx.try_recv().is_err());

    let flush_frame = Frame::new(
        VariableHeader::FlushExtent {
            request_id: 55,
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            start_offset: 0,
            end_offset: 3,
        },
        None,
    );

    // First FlushExtent → should enqueue.
    let resp1 = store.handle_frame(flush_frame.clone(), None).await;
    assert!(resp1.is_some());
    let req = flush_rx
        .try_recv()
        .expect("first FlushExtent should enqueue");
    assert_eq!(req.stream_id, sid);

    // Second FlushExtent → deduplicated, no new FlushRequest.
    let resp2 = store.handle_frame(flush_frame, None).await;
    assert!(resp2.is_some());
    assert!(
        flush_rx.try_recv().is_err(),
        "second FlushExtent should be deduplicated"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_extent_no_s3_configured() {
    // B12: FlushExtent on a store without flush_tx (S3 not configured) → no panic.
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;
    append_n(&store, sid, 2).await;
    seal_via_rpc(&store, sid, ExtentId(1)).await;

    // flush_tx is None — should return error response without panicking.
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 56,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 2,
                },
                None,
            ),
            None,
        )
        .await;
    let resp = result.expect("FlushExtent should return a response");
    assert_eq!(resp.opcode(), Opcode::FlushExtent);
    assert!(resp.is_error_response());
}

// ── C. handle_seal_commit tests ──────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expire_pending_acks_triggers_urgent_heal_for_rf3_and_rf5_lagging_secondaries() {
    let mut store = ExtentNodeStore::new();
    store.set_replication_timeout(Duration::from_millis(20));
    let (urgent_tx, mut urgent_rx) = mpsc::channel(16);
    store.set_urgent_heal_tx(urgent_tx);

    // 1. RF=3 stream where both secondaries fail to ACK -> urgent QuorumTimeout
    //    must fire with both secondary addresses (previously skipped by `len == req`).
    let sid_rf3 = StreamId(301);
    let mut cfg3 = test_config(sid_rf3.0, 3);
    cfg3.epoch = Epoch(1);
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg3,
                    replica_addrs: vec!["10.0.0.2:9801".into(), "10.0.0.3:9801".into()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=3");
    assert!(!resp.is_error_response());

    // 2. RF=5 stream (req=2 secondary ACKs) where secondary 0 ACKs offset 0
    //    while secondaries 1..=3 lag -> urgent QuorumTimeout must report only 1..=3.
    let sid_rf5 = StreamId(302);
    let mut cfg5 = test_config(sid_rf5.0, 5);
    cfg5.epoch = Epoch(1);
    let resp5 = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg5,
                    replica_addrs: vec![
                        "10.0.0.2:9801".into(),
                        "10.0.0.3:9801".into(),
                        "10.0.0.4:9801".into(),
                        "10.0.0.5:9801".into(),
                    ],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=5");
    assert!(!resp5.is_error_response());

    let (tx3, mut rx3) = mpsc::channel(8);
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 10,
                    stream_id: sid_rf3,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 1,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"hello-rf3")),
            ),
            Some(&tx3),
        )
        .await;

    let (tx5, mut rx5) = mpsc::channel(8);
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 11,
                    stream_id: sid_rf5,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 1,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"hello-rf5")),
            ),
            Some(&tx5),
        )
        .await;

    // Secondary 0 ACKs offset 0 on RF=5 (still short of req=2).
    {
        let streams = store.streams.pin();
        let aq5 = streams.get(&sid_rf5).unwrap().ack_queue().unwrap();
        aq5.update_watermark(Epoch(1), ExtentId(1), 0, 0);
    }

    tokio::time::sleep(Duration::from_millis(35)).await;
    store.expire_pending_acks();

    // Both clients received typed ReplicationTimeout error responses.
    let err3 = rx3.try_recv().expect("RF=3 expired ack");
    assert!(err3.is_error_response());
    assert_eq!(err3.error_code(), ErrorCode::ReplicationTimeout as u16);
    let err5 = rx5.try_recv().expect("RF=5 expired ack");
    assert!(err5.is_error_response());
    assert_eq!(err5.error_code(), ErrorCode::ReplicationTimeout as u16);

    // Collect both UrgentHealEvent::QuorumTimeout events.
    let mut events = std::collections::HashMap::new();
    while let Ok(ev) = urgent_rx.try_recv() {
        if let crate::store::UrgentHealEvent::QuorumTimeout {
            stream_id,
            epoch,
            secondary_addrs,
        } = ev
        {
            events.insert(stream_id, (epoch, secondary_addrs));
        }
    }

    assert_eq!(
        events.get(&sid_rf3),
        Some(&(
            Epoch(1),
            vec!["10.0.0.2:9801".to_string(), "10.0.0.3:9801".to_string()]
        ))
    );
    assert_eq!(
        events.get(&sid_rf5),
        Some(&(
            Epoch(1),
            vec![
                "10.0.0.3:9801".to_string(),
                "10.0.0.4:9801".to_string(),
                "10.0.0.5:9801".to_string(),
            ]
        ))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_follower_jobs_caps_coalesced_forward_batch_wire_size() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(777);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.epoch = epoch;
    cfg.policy.min_capacity = 32 * 1024 * 1024;
    cfg.policy.max_capacity = 32 * 1024 * 1024;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg,
                    replica_addrs: vec!["10.0.0.2:9801".into()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=2 stream");
    assert!(!reg.is_error_response());

    let (fwd_tx, mut fwd_rx) = crate::downstream::DownstreamSender::test_channel(64);
    let collector = tokio::spawn(async move {
        let mut frames = Vec::new();
        while let Some(qf) = fwd_rx.recv().await {
            frames.push(qf.into_frame());
        }
        let mut forward_batches = Vec::new();
        for frame in frames {
            if let VariableHeader::ForwardBatch {
                start_offset,
                entry_count,
                offset_span,
                ..
            } = &frame.variable_header
            {
                let mut enc = bytes::BytesMut::new();
                frame
                    .try_encode(&mut enc)
                    .expect("coalesced ForwardBatch must fit within MAX_FRAME_BODY_LEN");
                assert!(
                    enc.len() <= 8 * 1024 * 1024,
                    "coalesced ForwardBatch should stay bounded (got {}B)",
                    enc.len()
                );
                forward_batches.push((*start_offset, *entry_count, *offset_span));
            }
        }
        forward_batches
    });
    let job_payload = Bytes::from(vec![0xABu8; 3 * 1024 * 1024]); // 3 MiB each -> 5 jobs = 15 MiB > 8 MiB cap
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        stream.set_downstream_txs(vec![fwd_tx]);
        stream.in_flight().store(5, Ordering::Release);
        for i in 0..5u32 {
            stream
                .job_tx()
                .send(crate::store::StreamJob::Append(crate::store::AppendJob {
                    request_id: 100 + i,
                    stream_id,
                    epoch,
                    writer_token: 0,
                    entry_count: 0,
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                    sequences: Vec::new(),
                    payload: job_payload.clone(),
                    response_tx: None,
                    received_at: None,
                }))
                .expect("enqueue follower job");
        }
    }

    let seals = store.drain_follower_jobs(stream_id).await;
    assert!(seals.is_empty());

    {
        let guard = store.streams.pin();
        guard
            .get(&stream_id)
            .unwrap()
            .set_downstream_txs(Vec::new());
    }
    let forward_batches = collector.await.expect("collector task");

    assert_eq!(
        forward_batches,
        vec![(Offset(0), 2, 2), (Offset(2), 2, 2), (Offset(4), 1, 1)],
        "expected 5 x 3 MiB follower jobs to split into bounded ForwardBatch chunks"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_follower_jobs_caps_coalesced_run_job_count() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(778);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.epoch = epoch;
    cfg.policy.min_capacity = 4 * 1024 * 1024;
    cfg.policy.max_capacity = 4 * 1024 * 1024;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg,
                    replica_addrs: vec!["10.0.0.2:9801".into()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=2 stream");
    assert!(!reg.is_error_response());

    let (fwd_tx, mut fwd_rx) = crate::downstream::DownstreamSender::test_channel(64);
    const TOTAL_JOBS: u32 = 1050;
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        stream.set_downstream_txs(vec![fwd_tx]);
        stream
            .in_flight()
            .store(TOTAL_JOBS as u64, Ordering::Release);
        for i in 0..TOTAL_JOBS {
            stream
                .job_tx()
                .send(crate::store::StreamJob::Append(crate::store::AppendJob {
                    request_id: 100 + i,
                    stream_id,
                    epoch,
                    writer_token: 0,
                    entry_count: 0,
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                    sequences: Vec::new(),
                    payload: Bytes::new(),
                    response_tx: None,
                    received_at: None,
                }))
                .expect("enqueue tiny follower job");
        }
    }

    let seals = store.drain_follower_jobs(stream_id).await;
    assert!(seals.is_empty());

    let mut counts = Vec::new();
    while let Ok(qf) = fwd_rx.try_recv() {
        let Some(ref frame) = qf.frame else {
            continue;
        };
        if let VariableHeader::ForwardBatch { entry_count, .. } = &frame.variable_header {
            counts.push(*entry_count);
        }
    }
    assert_eq!(counts, vec![1024, 26]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_follower_jobs_rejects_fenced_epoch_without_reactivating_ack_queue() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(779);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.epoch = epoch;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg,
                    replica_addrs: vec!["10.0.0.2:9801".into()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=2 stream");
    assert!(!reg.is_error_response());

    let (resp_tx, mut resp_rx) = mpsc::channel(8);
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        stream.init_ack_queue(epoch, 1, Duration::from_secs(5));
        stream.in_flight().store(1, Ordering::Release);
        stream
            .job_tx()
            .send(crate::store::StreamJob::Append(crate::store::AppendJob {
                request_id: 42,
                stream_id,
                epoch,
                writer_token: 0,
                entry_count: 0,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
                sequences: Vec::new(),
                payload: Bytes::from_static(b"after-fence"),
                response_tx: Some(resp_tx),
                received_at: None,
            }))
            .expect("enqueue follower job");
    }

    // Fence epoch without sealing the active extent (simulating SkippedStaleEpoch).
    // `tokio::join!` polls `fence_stale_epoch` first (fencing and enqueueing onto
    // `admin_tx` while `in_flight == 1`), then `drain_follower_jobs` drains
    // `admin_rx` with priority ahead of the queued `AppendJob`.
    let ((), seals) = tokio::join!(
        store.fence_stale_epoch(stream_id, epoch),
        store.drain_follower_jobs(stream_id),
    );
    assert!(seals.is_empty());

    let resp = resp_rx.try_recv().expect("fenced follower error response");
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::EpochSealed as u16);

    let guard = store.streams.pin();
    let stream = guard.get(&stream_id).unwrap();
    assert_eq!(stream.max_offset(), Offset(0));
    assert!(
        !stream.ack_queue().unwrap().is_active_at(epoch),
        "AckQueue must remain deactivated after fence_stale_epoch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handle_read_clamps_unquorumed_autonomously_sealed_primary_extent() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(780);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.epoch = epoch;
    cfg.policy.min_capacity = 64;
    cfg.policy.max_capacity = 64;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
                    config: cfg,
                    replica_addrs: vec!["10.0.0.2:9801".into()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await
        .expect("register RF=2 stream");
    assert!(!reg.is_error_response());

    // Append two 40B records (64B arena -> record 0 lands in extent 1, record 1 triggers
    // autonomous rollover sealing extent 1 locally before Secondary watermarks arrive).
    let (resp_tx, _resp_rx) = mpsc::channel(8);
    let payload = Bytes::from(vec![b'x'; 40]);
    for req_id in 2..=3u32 {
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id,
                        epoch,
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

    // Extent 1 is locally immutable, but NOT yet quorum-sealed (hwm == 0).
    // Reading extent 1 must stay clamped to hwm (0 entries), never exposing un-quorumed records.
    let read_before = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 10,
                    stream_id,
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
        .expect("read response before quorum");
    assert!(!read_before.is_error_response());
    assert_eq!(read_before.count(), 0);

    // Once Secondary watermark satisfies the seal barrier, reading extent 1 succeeds.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let aq = stream.ack_queue().unwrap();
        let (_, barriers) = aq.update_watermark(epoch, ExtentId(1), 0, 0);
        assert_eq!(barriers.len(), 1);
        for b in barriers {
            store.complete_quorum_seal(b);
        }
    }

    let read_after = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 11,
                    stream_id,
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
        .expect("read response after quorum");
    assert!(!read_after.is_error_response());
    assert_eq!(read_after.count(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handle_append_batch_inner_rejects_zero_offset_span_without_raising_create_time_floor() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(781);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 1);
    cfg.epoch = epoch;
    cfg.timestamp_type = common::types::TimestampType::CreateTime;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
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
        .await
        .expect("register CreateTime stream");
    assert!(!reg.is_error_response());

    let bad_frame = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id,
            epoch,
            offset_span: 0,
            timestamp_ms: 999_999,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"invalid")),
    );
    let good_frame = Frame::new(
        VariableHeader::Append {
            request_id: 3,
            stream_id,
            epoch,
            offset_span: 1,
            timestamp_ms: 123_456,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"valid")),
    );

    let responses = store
        .handle_append_batch_inner(&[bad_frame, good_frame], None)
        .await;
    assert_eq!(responses.len(), 2);
    assert!(responses[0].is_error_response());
    assert_eq!(responses[0].error_code(), ErrorCode::InvalidRequest as u16);
    assert!(!responses[1].is_error_response());

    let guard = store.streams.pin();
    let stream = guard.get(&stream_id).unwrap();
    assert_eq!(
        stream.last_timestamp_ms(),
        123_456,
        "rejected offset_span=0 frame must not advance CreateTime timestamp floor"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_append_seal_commit_and_epoch_register() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(782);
    let mut cfg = test_config(stream_id.0, 1);
    cfg.epoch = Epoch(1);
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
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
        .await
        .expect("register initial epoch");
    assert!(!reg.is_error_response());

    let current_epoch = Arc::new(std::sync::atomic::AtomicU32::new(1));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let epoch_max_acked: Arc<parking_lot::Mutex<std::collections::HashMap<u32, u64>>> =
        Arc::new(parking_lot::Mutex::new(std::collections::HashMap::new()));

    // Spawn 4 concurrent appender tasks continuously pushing on the current epoch.
    let mut writers = Vec::new();
    for worker in 0..4u32 {
        let store = Arc::clone(&store);
        let cur_ep = Arc::clone(&current_epoch);
        let stop = Arc::clone(&stop);
        let acked = Arc::clone(&epoch_max_acked);
        writers.push(tokio::spawn(async move {
            let (tx, mut rx) = mpsc::channel::<Frame>(4096);
            let mut req_id = worker * 100_000 + 1;
            let mut in_flight_sent = 0usize;
            let mut received = 0usize;
            while !stop.load(Ordering::Relaxed) {
                while in_flight_sent - received >= 512 {
                    let resp = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                        .await
                        .expect("timed out waiting for backpressure response")
                        .expect("response channel closed");
                    received += 1;
                    if let VariableHeader::AppendAck {
                        epoch,
                        offset,
                        offset_span,
                        ..
                    } = resp.variable_header
                    {
                        let end = offset.0 + offset_span as u64;
                        let mut m = acked.lock();
                        let entry = m.entry(epoch.0).or_insert(0);
                        *entry = (*entry).max(end);
                    }
                }
                let ep = Epoch(cur_ep.load(Ordering::Acquire));
                let frame = Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id,
                        epoch: ep,
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"concurrent-write")),
                );
                req_id += 1;
                in_flight_sent += 1;
                if let Some(inline_resp) = store.handle_frame(frame, Some(&tx)).await {
                    received += 1;
                    if let VariableHeader::AppendAck {
                        epoch,
                        offset,
                        offset_span,
                        ..
                    } = inline_resp.variable_header
                    {
                        let end = offset.0 + offset_span as u64;
                        let mut m = acked.lock();
                        let entry = m.entry(epoch.0).or_insert(0);
                        *entry = (*entry).max(end);
                    }
                }
                while let Ok(resp) = rx.try_recv() {
                    received += 1;
                    if let VariableHeader::AppendAck {
                        epoch,
                        offset,
                        offset_span,
                        ..
                    } = resp.variable_header
                    {
                        let end = offset.0 + offset_span as u64;
                        let mut m = acked.lock();
                        let entry = m.entry(epoch.0).or_insert(0);
                        *entry = (*entry).max(end);
                    }
                }
            }
            // Drain all deferred ACKs — must equal total sent (zero lost ACKs).
            while received < in_flight_sent {
                let resp = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .expect("timed out waiting for deferred append response")
                    .expect("response channel closed unexpectedly");
                received += 1;
                if let VariableHeader::AppendAck {
                    epoch,
                    offset,
                    offset_span,
                    ..
                } = resp.variable_header
                {
                    let end = offset.0 + offset_span as u64;
                    let mut m = acked.lock();
                    let entry = m.entry(epoch.0).or_insert(0);
                    *entry = (*entry).max(end);
                }
            }
        }));
    }

    // Drive 10 consecutive SealPrepare -> SealCommit -> RegisterExtent(E+1) cycles
    // while writers hammer the stream concurrently.
    let mut sealed_ends = std::collections::HashMap::new();
    let mut next_extent_id = 1u32;
    let mut next_start_offset = 0u64;
    for ep in 1..=10u32 {
        tokio::time::sleep(Duration::from_millis(8)).await;
        let prep = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: 9000 + ep,
                        stream_id,
                        extent_id_from: ExtentId(next_extent_id),
                        epoch: Epoch(ep),
                        start_offset: next_start_offset,
                    },
                    None,
                ),
                None,
            )
            .await
            .expect("seal prepare response");
        let (sealed_eid, start_off, end_off) = match prep.variable_header {
            VariableHeader::SealExtentNodeResp {
                extent_id,
                start_offset,
                end_offset,
                ..
            } => (extent_id, start_offset, end_offset),
            other => panic!("unexpected SealExtentNodePrepare response: {other:?}"),
        };
        sealed_ends.insert(ep, end_off);

        let commit = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodeCommit {
                        request_id: 9500 + ep,
                        stream_id,
                        extent_id: sealed_eid,
                        epoch: Epoch(ep),
                        start_offset: start_off,
                        end_offset: end_off,
                    },
                    None,
                ),
                None,
            )
            .await
            .expect("seal commit response");
        assert!(!commit.is_error_response());

        next_extent_id = sealed_eid.0 + 1;
        next_start_offset = end_off;
        if ep < 10 {
            let mut next_cfg = test_config(stream_id.0, 1);
            next_cfg.epoch = Epoch(ep + 1);
            let reg_next = store
                .handle_frame(
                    Frame::new(
                        VariableHeader::RegisterExtent {
                            request_id: 9900 + ep,
                            extent_id: ExtentId(next_extent_id),
                            start_offset: Offset(next_start_offset),
                            role: 0,
                            config: next_cfg,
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
                .expect("register next epoch");
            assert!(!reg_next.is_error_response());
            current_epoch.store(ep + 1, Ordering::Release);
        }
    }

    stop.store(true, Ordering::Release);
    for w in writers {
        w.await.unwrap();
    }

    // No append acknowledged in epoch `ep` may ever exceed `SealPrepare`'s returned `end_offset`.
    let max_acked = epoch_max_acked.lock();
    for (ep, &sealed_end) in &sealed_ends {
        let acked_end = max_acked.get(ep).copied().unwrap_or(0);
        assert!(
            acked_end <= sealed_end,
            "epoch {ep}: acked end_offset {acked_end} exceeded sealed end_offset {sealed_end}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn concurrent_append_and_delete_stream_reclaims_arena_budget() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(16 * 1024 * 1024);
    let store = Arc::new(store);
    let stream_id = StreamId(783);
    let mut cfg = test_config(stream_id.0, 1);
    cfg.epoch = Epoch(1);
    cfg.policy.min_capacity = 64 * 1024;
    cfg.policy.max_capacity = 64 * 1024;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 0,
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
        .await
        .expect("register stream");
    assert!(!reg.is_error_response());
    assert!(store.allocated_arena_bytes() >= 64 * 1024);

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = Vec::new();
    for worker in 0..4u32 {
        let store = Arc::clone(&store);
        let stop = Arc::clone(&stop);
        writers.push(tokio::spawn(async move {
            let (tx, mut rx) = mpsc::channel::<Frame>(4096);
            let mut req_id = worker * 100_000 + 1;
            let mut sent = 0usize;
            let mut recvd = 0usize;
            while !stop.load(Ordering::Relaxed) {
                while sent - recvd >= 512 {
                    tokio::time::timeout(Duration::from_secs(5), rx.recv())
                        .await
                        .expect("timed out waiting for backpressure response")
                        .expect("response channel closed");
                    recvd += 1;
                }
                let frame = Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"delete-race-payload")),
                );
                req_id += 1;
                sent += 1;
                if store.handle_frame(frame, Some(&tx)).await.is_some() {
                    recvd += 1;
                }
                while rx.try_recv().is_ok() {
                    recvd += 1;
                }
            }
            while recvd < sent {
                tokio::time::timeout(Duration::from_secs(5), rx.recv())
                    .await
                    .expect("timed out draining append responses during DeleteStream")
                    .expect("response channel closed");
                recvd += 1;
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(15)).await;
    let del = store
        .handle_frame(
            Frame::new(
                VariableHeader::DeleteStream {
                    request_id: 999,
                    stream_id,
                    s3_keys: Vec::new(),
                },
                None,
            ),
            None,
        )
        .await
        .expect("DeleteStreamResp");
    assert!(!del.is_error_response());

    stop.store(true, Ordering::Release);
    for w in writers {
        w.await.unwrap();
    }

    assert_eq!(
        store.allocated_arena_bytes(),
        0,
        "DeleteStream must reclaim all arena reservations cleanly"
    );

    // Subsequent append sees UnknownStream.
    let late = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 1000,
                    stream_id,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"late")),
            ),
            None,
        )
        .await
        .expect("late append response");
    assert!(late.is_error_response());
    assert_eq!(late.error_code(), ErrorCode::UnknownStream as u16);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_secondary_forward_batch_and_seal_prepare() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(784);
    let epoch = Epoch(1);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.epoch = epoch;
    cfg.policy.min_capacity = 4 * 1024 * 1024;
    cfg.policy.max_capacity = 4 * 1024 * 1024;

    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    start_offset: Offset(0),
                    role: 1, // Secondary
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
        .await
        .expect("register secondary");
    assert!(!reg.is_error_response());

    let store_fwd = Arc::clone(&store);
    let fwd_task = tokio::spawn(async move {
        let mut next_offset = 0u64;
        let mut next_bp = 0u64;
        let mut last_watermark = None;
        let payload_bytes = b"sec-fwd-item";
        let mut entry = Vec::with_capacity(crate::extent::ENTRY_HEADER_SIZE + payload_bytes.len());
        entry.extend_from_slice(&(payload_bytes.len() as u32).to_be_bytes());
        entry.extend_from_slice(&1000u64.to_be_bytes());
        entry.extend_from_slice(&1u32.to_be_bytes());
        entry.extend_from_slice(payload_bytes);
        let raw_entry = Bytes::from(entry);

        for _ in 0..2000u64 {
            let frame = Frame::new(
                VariableHeader::ForwardBatch {
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch,
                    start_offset: Offset(next_offset),
                    start_byte_pos: next_bp,
                    entry_count: 1,
                    offset_span: 1,
                    sequences: Vec::new(),
                },
                Some(raw_entry.clone()),
            );
            match store_fwd.handle_frame(frame, None).await {
                Some(resp) => {
                    if let VariableHeader::Watermark { offset, .. } = resp.variable_header {
                        last_watermark = Some(offset.0);
                        next_offset += 1;
                        next_bp += raw_entry.len() as u64;
                    }
                }
                None => break, // Fenced by SealPrepare
            }
        }
        last_watermark
    });

    tokio::time::sleep(Duration::from_millis(2)).await;
    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 99,
                    stream_id,
                    extent_id_from: ExtentId(1),
                    epoch,
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .expect("secondary seal prepare resp");
    let sealed_end = match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => end_offset,
        other => panic!("unexpected SealExtentNodePrepare resp: {other:?}"),
    };

    let last_wm = fwd_task.await.unwrap();
    if let Some(wm) = last_wm {
        assert!(
            wm < sealed_end,
            "secondary watermark {wm} must be strictly below sealed end_offset {sealed_end}"
        );
    }
    let final_max = {
        let guard = store.streams.pin();
        guard.get(&stream_id).unwrap().max_offset().0
    };
    assert_eq!(
        final_max, sealed_end,
        "no Secondary ForwardBatch may advance extent past SealPrepare end_offset"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_system_tick_append_and_seal_preserves_in_flight_exclusion() {
    let mut store = ExtentNodeStore::new();
    store.set_flush_interval(Duration::from_millis(1));
    let store = Arc::new(store);
    let sid = StreamId(9104);

    let mut cfg = test_config(sid.0, 1);
    cfg.epoch = Epoch(1);
    cfg.storage_class = StorageClass::S3;
    // No S3 flusher is attached in this unit test, so sealed extents are never
    // marked flushed; keep `cache` large enough that 1ms TimeBasedFlush and
    // ExtentFull rollovers during the 15ms race never trip S3 backpressure
    // (`ErrorCode::ResourceExhausted`).
    cfg.policy.cache = 4096;
    cfg.policy.min_capacity = 64 * 1024;
    cfg.policy.max_capacity = 64 * 1024;
    cfg.policy.enable_extent_pool = false;
    let reg = store
        .handle_register_extent(Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 1,
                extent_id: ExtentId(1),
                start_offset: Offset(0),
                role: 0,
                config: cfg,
                replica_addrs: vec![],
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await;
    assert!(!reg.is_error_response());

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut appenders = Vec::new();
    for worker in 0..3u32 {
        let s = Arc::clone(&store);
        let stop_flag = Arc::clone(&stop);
        appenders.push(tokio::spawn(async move {
            let (tx, mut rx) = tokio::sync::mpsc::channel(256);
            let mut ok_offsets = Vec::new();
            let mut req_id = 1000 * (worker + 1);
            while !stop_flag.load(Ordering::Acquire) {
                req_id += 1;
                let frame = Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"tick-race-payload")),
                );
                let resp = match s.handle_frame(frame, Some(&tx)).await {
                    Some(r) => r,
                    None => rx.recv().await.expect("follower append always replies"),
                };
                match resp.variable_header {
                    VariableHeader::AppendAck { offset, .. } => ok_offsets.push(offset.0),
                    VariableHeader::AppendAckError { error_code, .. } => {
                        assert!(
                            matches!(error_code, ErrorCode::EpochSealed | ErrorCode::EpochStale),
                            "unexpected append error under tick+seal race: {error_code:?}"
                        );
                        break;
                    }
                    other => panic!("unexpected append resp: {other:?}"),
                }
            }
            ok_offsets
        }));
    }

    // Hammer FLAG_SYSTEM_TICK concurrently to exercise both `compare_exchange(0, 1)`
    // bailout and `seal_and_create_on_stream` held inside `in_flight`.
    let mut tickers = Vec::new();
    for _ in 0..2 {
        let s = Arc::clone(&store);
        let stop_flag = Arc::clone(&stop);
        tickers.push(tokio::spawn(async move {
            while !stop_flag.load(Ordering::Acquire) {
                let tick = Frame::system_tick(sid, Epoch(1));
                let _ = s.handle_frame(tick, None).await;
                tokio::task::yield_now().await;
            }
        }));
    }

    tokio::time::sleep(Duration::from_millis(15)).await;

    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 9001,
                    stream_id: sid,
                    extent_id_from: ExtentId(1),
                    epoch: Epoch(1),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .expect("seal prepare resp");
    let sealed_end = match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => end_offset,
        other => panic!("unexpected SealExtentNodePrepare resp: {other:?}"),
    };

    tokio::time::sleep(Duration::from_millis(5)).await;
    stop.store(true, Ordering::Release);

    let mut all_offsets = Vec::new();
    for h in appenders {
        all_offsets.extend(h.await.unwrap());
    }
    for h in tickers {
        h.await.unwrap();
    }

    all_offsets.sort_unstable();
    let unique_count = all_offsets.len();
    all_offsets.dedup();
    assert_eq!(
        all_offsets.len(),
        unique_count,
        "concurrent tick+append must never assign duplicate offsets"
    );
    assert_eq!(
        all_offsets.len() as u64,
        sealed_end,
        "all acknowledged epoch-1 appends must match SealPrepare end_offset"
    );
    let (final_max, final_in_flight) = {
        let guard = store.streams.pin();
        let st = guard.get(&sid).unwrap();
        (st.max_offset().0, st.in_flight().load(Ordering::Acquire))
    };
    assert_eq!(final_max, sealed_end);
    assert_eq!(final_in_flight, 0);
}

#[tokio::test]
async fn rf3_downstream_denial_preserves_offsets_sequences_and_init() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(903);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 3);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 4096;
    config.policy.max_capacity = 4096;
    let registration = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into(), "peer-b".into()],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(registration, None)
            .await
            .unwrap()
            .is_error_response()
    );
    let stream = store.streams.pin().get(&sid).unwrap().clone();
    let (fast, mut a) = DownstreamSender::test_channel(2);
    let (slow, mut b) = DownstreamSender::test_channel(2);
    stream.set_downstream_txs(vec![fast.clone(), slow.clone()]);
    let filler = Frame::system_tick(sid, epoch);
    slow.try_send(filler.clone()).unwrap();
    slow.try_send(filler).unwrap();
    let single = |sequence| {
        Frame::new(
            VariableHeader::Append {
                request_id: 2,
                stream_id: sid,
                epoch,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence {
                    producer_id: 88,
                    producer_epoch: 0,
                    base_sequence: sequence,
                },
            },
            Some(Bytes::from_static(b"value")),
        )
    };
    let raw = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 3,
            stream_id: sid,
            epoch,
            entry_count: 1,
            sequences: vec![],
        },
        Some(pack_test_batch_entries(&[(b"raw", 0, 1)])),
    );
    for request in [single(0), raw.clone()] {
        let err = store.handle_frame(request, None).await.unwrap();
        assert_eq!(err.error_code(), ErrorCode::ResourceExhausted as u16);
    }
    let responses = store
        .handle_append_batch(&[single(0), single(1)], None)
        .await;
    assert_eq!(responses.len(), 2);
    assert!(
        responses
            .iter()
            .all(|response| response.error_code() == ErrorCode::ResourceExhausted as u16)
    );
    assert_eq!(stream.last_timestamp_ms(), 0);
    assert!(matches!(
        store.seal_and_create(sid, SealReason::ExtentFull),
        crate::stream::SealOutcome::DownstreamBusy
    ));
    assert_eq!(stream.max_offset(), Offset(0));
    assert!(a.try_recv().is_err());
    assert_eq!(fast.queued_bytes(), 0);
    drop(b.try_recv().unwrap());
    drop(b.try_recv().unwrap());
    assert!(store.handle_frame(single(0), None).await.is_none());
    assert_eq!(stream.max_offset(), Offset(1));
    for rx in [&mut a, &mut b] {
        assert!(matches!(
            rx.try_recv().unwrap().into_frame().variable_header,
            VariableHeader::Forward {
                offset: Offset(0),
                ..
            }
        ));
    }
    assert!(
        store
            .seal_and_create(sid, SealReason::ExtentFull)
            .into_rolled_over()
            .is_some()
    );
    // One queued checksum leaves only one free slot: init + data must fail together.
    let err = store.handle_frame(raw.clone(), None).await.unwrap();
    assert_eq!(err.error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(stream.max_offset(), Offset(1));
    for rx in [&mut a, &mut b] {
        assert!(matches!(
            rx.try_recv().unwrap().into_frame().variable_header,
            VariableHeader::ForwardChecksum { .. }
        ));
        assert!(rx.try_recv().is_err());
    }
    assert!(store.handle_frame(raw, None).await.is_none());
    for rx in [&mut a, &mut b] {
        assert!(matches!(
            rx.try_recv().unwrap().into_frame().variable_header,
            VariableHeader::ForwardInitExtent {
                extent_id: ExtentId(2),
                ..
            }
        ));
        assert!(matches!(
            rx.try_recv().unwrap().into_frame().variable_header,
            VariableHeader::ForwardBatch {
                start_offset: Offset(1),
                ..
            }
        ));
    }
    assert_eq!(stream.max_offset(), Offset(2));
    drop(b);
    let err = store.handle_frame(single(1), None).await.unwrap();
    assert_eq!(err.error_code(), ErrorCode::SealRequired as u16);
    assert_eq!(stream.max_offset(), Offset(2));
    assert!(a.try_recv().is_err());
}

#[tokio::test]
async fn sealed_epoch_does_not_return_downstream_busy_or_increment_denials() {
    use crate::downstream::DownstreamSender;
    let store = ExtentNodeStore::new();
    let sid = StreamId(904);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 4096;
    config.policy.max_capacity = 4096;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    let (tx, _rx) = DownstreamSender::test_channel(1);
    stream.set_downstream_txs(vec![tx.clone()]);
    tx.try_send(Frame::system_tick(sid, epoch)).unwrap();
    assert_eq!(tx.denials(), 0);

    // Fence the epoch while the downstream channel is completely full.
    stream.mark_epoch_sealed(epoch);
    assert!(matches!(
        store.seal_and_create(sid, SealReason::ExtentFull),
        crate::stream::SealOutcome::Skipped
    ));
    assert_eq!(tx.denials(), 0);
}

#[tokio::test]
async fn post_rollover_batch_and_drain_denial_do_not_let_suffix_overtake_head() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(905);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 128;
    config.policy.max_capacity = 128;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    // 16-slot channel with 304B byte budget:
    // After committing f0 (80B payload -> 80B charged, 96B framed in 128B extent 1),
    // rollover sends ForwardChecksum (64B) so 144B are queued (160B free).
    // On extent 2 (needs init = 64B), ff0 (100B payload -> 164B total > 160B free)
    // is denied, while ff1 (16B payload -> 128B total <= 160B free) would fit
    // if the post-rollover retry loop failed to stop on ff0's denial.
    let (tx, mut rx) = DownstreamSender::channel(16, 304);
    stream.set_downstream_txs(vec![tx.clone()]);

    let make_append = |request_id, payload: &'static [u8]| {
        Frame::new(
            VariableHeader::Append {
                request_id,
                stream_id: sid,
                epoch,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
            },
            Some(Bytes::from_static(payload)),
        )
    };
    let f0 = make_append(10, &[b'a'; 80]);
    assert!(store.handle_frame(f0, None).await.is_none());
    let f1 = make_append(11, &[b'b'; 100]);
    let f2 = make_append(12, &[b'c'; 16]);
    let responses = store.handle_append_batch_inner(&[f1, f2], None).await;
    assert_eq!(responses.len(), 2);
    assert_eq!(responses[0].request_id(), 11);
    assert_eq!(
        responses[0].error_code(),
        ErrorCode::ResourceExhausted as u16
    );
    assert_eq!(responses[1].request_id(), 12);
    assert_eq!(
        responses[1].error_code(),
        ErrorCode::ResourceExhausted as u16
    );
    assert_eq!(stream.max_offset(), Offset(1));

    // Drain rx so we can test multi-job AppendBatch drain ordering cleanly.
    while rx.try_recv().is_ok() {}
    // Seed 144B in the channel (160B free out of 304B).
    // Extent 2 still needs init (64B).
    // job0: AppendBatch with 116B raw payload (116 + 64 = 180B > 160B free) -> denied.
    // job1: AppendBatch with 20B raw payload (64 + 64 = 128B <= 160B free) -> must also be denied.
    tx.try_send(Frame::new(
        VariableHeader::ForwardChecksum {
            stream_id: sid,
            extent_id: ExtentId(99),
            epoch,
            checksum: 0,
            committed_bytes: 144,
        },
        Some(Bytes::from_static(&[0u8; 144])),
    ))
    .unwrap();
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel(8);
    stream.in_flight().store(2, Ordering::Release);
    stream
        .job_tx()
        .send(crate::store::StreamJob::Append(crate::store::AppendJob {
            request_id: 20,
            stream_id: sid,
            epoch,
            writer_token: 0,
            entry_count: 1,
            offset_span: 0,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
            sequences: vec![EntrySequence {
                producer_id: 77,
                producer_epoch: 0,
                base_sequence: 0,
            }],
            payload: pack_test_batch_entries(&[(&[b'x'; 100], 0, 1)]),
            response_tx: Some(resp_tx.clone()),
            received_at: None,
        }))
        .unwrap();
    stream
        .job_tx()
        .send(crate::store::StreamJob::Append(crate::store::AppendJob {
            request_id: 21,
            stream_id: sid,
            epoch,
            writer_token: 0,
            entry_count: 1,
            offset_span: 0,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
            sequences: vec![EntrySequence {
                producer_id: 77,
                producer_epoch: 0,
                base_sequence: 1,
            }],
            payload: pack_test_batch_entries(&[(b"tiny", 0, 1)]),
            response_tx: Some(resp_tx),
            received_at: None,
        }))
        .unwrap();

    let seals = store.drain_follower_jobs(sid).await;
    assert!(seals.is_empty());
    let r0 = resp_rx.try_recv().expect("job0 response");
    let r1 = resp_rx.try_recv().expect("job1 response");
    assert_eq!(r0.request_id(), 20);
    assert_eq!(r0.error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(r1.request_id(), 21);
    assert_eq!(r1.error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(stream.max_offset(), Offset(1));
}

#[tokio::test]
async fn whole_batch_rollover_denial_stops_later_follower_jobs() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(906);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 128;
    config.policy.max_capacity = 128;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 0,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    // Two 64-byte framed entries fill a fresh 128-byte extent exactly.
    // After rollover the checksum leaves 160 bytes. Init + batch needs 192,
    // but the smaller follower needs only 128 and must not overtake it.
    let (tx, mut rx) = DownstreamSender::channel(5, 224);
    stream.set_downstream_txs(vec![tx.clone()]);
    let seed = Frame::new(
        VariableHeader::Append {
            request_id: 1,
            stream_id: sid,
            epoch,
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"seed")),
    );
    assert!(store.handle_frame(seed, None).await.is_none());
    drop(rx.try_recv().unwrap());
    let (resp_tx, mut resp_rx) = mpsc::channel(4);
    stream.in_flight().store(2, Ordering::Release);
    for (request_id, entry_count, payload) in [
        (
            2,
            2,
            pack_test_batch_entries(&[(&[1; 48], 0, 1), (&[2; 48], 0, 1)]),
        ),
        (3, 1, pack_test_batch_entries(&[(b"tiny", 0, 1)])),
    ] {
        stream
            .job_tx()
            .send(StreamJob::Append(AppendJob {
                request_id,
                stream_id: sid,
                epoch,
                writer_token: 0,
                entry_count,
                offset_span: 0,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
                sequences: vec![],
                payload,
                response_tx: Some(resp_tx.clone()),
                received_at: None,
            }))
            .unwrap();
    }
    let seals = store.drain_follower_jobs(sid).await;
    assert_eq!(seals.len(), 1);
    assert_eq!(tx.denials(), 1);
    assert_eq!(stream.max_offset(), Offset(1));
    for id in [2, 3] {
        let response = resp_rx.try_recv().unwrap();
        assert_eq!(response.request_id(), id);
        assert_eq!(response.error_code(), ErrorCode::ResourceExhausted as u16);
    }
    assert_eq!(stream.in_flight().load(Ordering::Acquire), 0);
    assert_eq!(rx.len(), 1);
}

#[tokio::test]
async fn pipelined_sequenced_appends_and_retries_observe_previous_commit() {
    use common::types::EntrySequence;
    for queued in [false, true] {
        let store = ExtentNodeStore::new();
        let sid = register_stream(&store, 910, 1).await;
        let stream = store.streams.pin().get(&sid).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(8);
        let mut frames = Vec::new();
        for (id, base_sequence) in [0, 0, 3, 6].into_iter().enumerate() {
            let sequence = EntrySequence {
                producer_id: 123,
                producer_epoch: 0,
                base_sequence,
            };
            let payload = Bytes::from_static(b"batch");
            if queued {
                stream.in_flight().fetch_add(1, Ordering::Release);
                stream
                    .job_tx()
                    .send(StreamJob::Append(AppendJob {
                        request_id: id as u32,
                        stream_id: sid,
                        epoch: Epoch(0),
                        writer_token: 0,
                        entry_count: 0,
                        offset_span: 3,
                        timestamp_ms: 0,
                        sequence,
                        sequences: vec![],
                        payload,
                        response_tx: Some(tx.clone()),
                        received_at: None,
                    }))
                    .unwrap();
            } else {
                frames.push(Frame::new(
                    VariableHeader::Append {
                        request_id: id as u32,
                        stream_id: sid,
                        epoch: Epoch(0),
                        offset_span: 3,
                        timestamp_ms: 0,
                        sequence,
                    },
                    Some(payload),
                ));
            }
        }
        if queued {
            assert!(store.drain_follower_jobs(sid).await.is_empty());
        } else {
            assert!(
                store
                    .handle_append_batch(&frames, Some(&tx))
                    .await
                    .is_empty()
            );
        }
        for (id, offset) in [0, 0, 3, 6].into_iter().enumerate() {
            let ack = rx.try_recv().unwrap();
            assert!(!ack.is_error_response(), "{}", ack.error_message());
            assert_eq!(
                (ack.request_id(), ack.offset(), ack.offset_span()),
                (id as u32, Offset(offset), 3)
            );
        }
        assert_eq!(stream.max_offset(), Offset(9));
    }
}

#[tokio::test]
async fn sequenced_handle_append_batch_denial_stops_later_frames() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(911);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 512;
    config.policy.max_capacity = 512;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    // 180B budget: f0 uses 80B (data), leaving 100B free.
    // f1 (120B > 100B) is denied; f2 (16B, charge 64B <= 100B) would fit if
    // `handle_append_batch` continued after `f1`'s denial.
    let (tx, _rx) = DownstreamSender::channel(16, 180);
    stream.set_downstream_txs(vec![tx]);

    let make_seq = |request_id, seq, payload: &'static [u8]| {
        Frame::new(
            VariableHeader::Append {
                request_id,
                stream_id: sid,
                epoch,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence {
                    producer_id: 77,
                    producer_epoch: 0,
                    base_sequence: seq,
                },
            },
            Some(Bytes::from_static(payload)),
        )
    };
    assert!(
        store
            .handle_frame(make_seq(10, 0, &[b'a'; 80]), None)
            .await
            .is_none()
    );

    // Same producer: f2 must receive ResourceExhausted, not OutOfOrderSequence.
    let same_prod = store
        .handle_append_batch(
            &[make_seq(11, 1, &[b'b'; 120]), make_seq(12, 2, &[b'c'; 16])],
            None,
        )
        .await;
    assert_eq!(same_prod.len(), 2);
    assert_eq!(same_prod[0].request_id(), 11);
    assert_eq!(
        same_prod[0].error_code(),
        ErrorCode::ResourceExhausted as u16
    );
    assert_eq!(same_prod[1].request_id(), 12);
    assert_eq!(
        same_prod[1].error_code(),
        ErrorCode::ResourceExhausted as u16
    );
    assert_eq!(stream.max_offset(), Offset(1));

    // Mixed sequenced head + smaller non-sequenced suffix: suffix must not overtake.
    let non_seq = Frame::new(
        VariableHeader::Append {
            request_id: 14,
            stream_id: sid,
            epoch,
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(&[b'd'; 16])),
    );
    let mixed = store
        .handle_append_batch(&[make_seq(13, 1, &[b'b'; 120]), non_seq], None)
        .await;
    assert_eq!(mixed.len(), 2);
    assert_eq!(mixed[0].error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(mixed[1].error_code(), ErrorCode::ResourceExhausted as u16);
    assert_eq!(stream.max_offset(), Offset(1));
}

#[tokio::test]
async fn coalesced_batch_reserve_forward_ignores_oversized_invalid_suffix() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(912);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 128;
    config.policy.max_capacity = 128;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    // 256B budget with 100B already queued -> 156B free.
    // Valid head needs 64B (init) + 64B (framed 48B) = 128B <= 156B free.
    // Invalid oversized suffix (200B > 128B max_cap) must not inflate reservation.
    let (tx, _rx) = DownstreamSender::channel(16, 256);
    tx.try_send(Frame::new(
        VariableHeader::ForwardChecksum {
            stream_id: sid,
            extent_id: ExtentId(99),
            epoch,
            checksum: 0,
            committed_bytes: 100,
        },
        Some(Bytes::from_static(&[0u8; 100])),
    ))
    .unwrap();
    stream.set_downstream_txs(vec![tx]);

    let valid = Frame::new(
        VariableHeader::Append {
            request_id: 10,
            stream_id: sid,
            epoch,
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(&[b'a'; 48])),
    );
    let oversized = Frame::new(
        VariableHeader::Append {
            request_id: 11,
            stream_id: sid,
            epoch,
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(&[b'b'; 200])),
    );
    let responses = store.handle_append_batch(&[valid, oversized], None).await;
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0].request_id(), 11);
    assert_eq!(responses[0].error_code(), ErrorCode::PayloadTooLarge as u16);
    assert_eq!(stream.max_offset(), Offset(1));
}

#[tokio::test]
async fn handle_append_batch_guards_offset_span_u32_overflow() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    let store = ExtentNodeStore::new();
    let sid = StreamId(913);
    let epoch = Epoch(1);
    let mut config = test_config(sid.0, 2);
    config.epoch = epoch;
    config.storage_class = StorageClass::Memory;
    config.policy.min_capacity = 512;
    config.policy.max_capacity = 512;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config,
            replica_addrs: vec!["peer-a".into()],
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
    let (tx, mut rx) = DownstreamSender::test_channel(16);
    stream.set_downstream_txs(vec![tx]);

    let f0 = Frame::new(
        VariableHeader::Append {
            request_id: 10,
            stream_id: sid,
            epoch,
            offset_span: u32::MAX,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"big-span")),
    );
    let f1 = Frame::new(
        VariableHeader::Append {
            request_id: 11,
            stream_id: sid,
            epoch,
            offset_span: 1,
            timestamp_ms: 0,
            sequence: EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"plus-one")),
    );
    assert!(store.handle_append_batch(&[f0, f1], None).await.is_empty());
    assert_eq!(stream.max_offset(), Offset(u64::from(u32::MAX) + 1));

    let fwd0 = rx.try_recv().unwrap().into_frame();
    let checksum = rx.try_recv().unwrap().into_frame();
    let init = rx.try_recv().unwrap().into_frame();
    let fwd1 = rx.try_recv().unwrap().into_frame();
    assert!(rx.try_recv().is_err());
    assert!(matches!(
        fwd0.variable_header,
        VariableHeader::Forward {
            extent_id: ExtentId(1),
            offset: Offset(0),
            offset_span: u32::MAX,
            ..
        }
    ));
    assert!(matches!(
        checksum.variable_header,
        VariableHeader::ForwardChecksum {
            extent_id: ExtentId(1),
            ..
        }
    ));
    assert!(matches!(
        init.variable_header,
        VariableHeader::ForwardInitExtent {
            extent_id: ExtentId(2),
            ..
        }
    ));
    assert!(matches!(
        fwd1.variable_header,
        VariableHeader::Forward {
            extent_id: ExtentId(2),
            offset,
            offset_span: 1,
            ..
        } if offset == Offset(u64::from(u32::MAX))
    ));
}

#[tokio::test]
async fn sequenced_appends_coalesce_into_single_forward_batch_with_in_turn_dedup() {
    use crate::downstream::DownstreamSender;
    use common::types::EntrySequence;
    for queued in [false, true] {
        let store = ExtentNodeStore::new();
        let sid = StreamId(if queued { 915 } else { 914 });
        let epoch = Epoch(1);
        let mut config = test_config(sid.0, 2);
        config.epoch = epoch;
        config.storage_class = StorageClass::Memory;
        config.policy.min_capacity = 4096;
        config.policy.max_capacity = 4096;
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 1,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config,
                replica_addrs: vec!["peer-a".into()],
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
        let (fwd_tx, mut fwd_rx) = DownstreamSender::test_channel(16);
        stream.set_downstream_txs(vec![fwd_tx]);
        let (resp_tx, mut resp_rx) = mpsc::channel(8);

        let mut frames = Vec::new();
        for (id, base_sequence) in [0, 0, 3, 6].into_iter().enumerate() {
            let sequence = EntrySequence {
                producer_id: 555,
                producer_epoch: 0,
                base_sequence,
            };
            let payload = Bytes::from_static(b"kafka-batch");
            if queued {
                stream.in_flight().fetch_add(1, Ordering::Release);
                stream
                    .job_tx()
                    .send(StreamJob::Append(AppendJob {
                        request_id: id as u32,
                        stream_id: sid,
                        epoch,
                        writer_token: 0,
                        entry_count: 0,
                        offset_span: 3,
                        timestamp_ms: 0,
                        sequence,
                        sequences: vec![],
                        payload,
                        response_tx: Some(resp_tx.clone()),
                        received_at: None,
                    }))
                    .unwrap();
            } else {
                frames.push(Frame::new(
                    VariableHeader::Append {
                        request_id: id as u32,
                        stream_id: sid,
                        epoch,
                        offset_span: 3,
                        timestamp_ms: 0,
                        sequence,
                    },
                    Some(payload),
                ));
            }
        }
        if queued {
            assert!(store.drain_follower_jobs(sid).await.is_empty());
        } else {
            assert!(
                store
                    .handle_append_batch(&frames, Some(&resp_tx))
                    .await
                    .is_empty()
            );
        }

        // All 3 unique sequenced entries must coalesce into ONE ForwardBatch frame.
        let fwd = fwd_rx.try_recv().unwrap().into_frame();
        assert!(fwd_rx.try_recv().is_err());
        match fwd.variable_header {
            VariableHeader::ForwardBatch {
                start_offset,
                entry_count,
                offset_span,
                sequences,
                ..
            } => {
                assert_eq!(start_offset, Offset(0));
                assert_eq!(entry_count, 3);
                assert_eq!(offset_span, 9);
                let seq_bases: Vec<i32> = sequences.iter().map(|s| s.base_sequence).collect();
                assert_eq!(seq_bases, vec![0, 3, 6]);
            }
            other => panic!("expected ForwardBatch, got {other:?}"),
        }
        assert_eq!(stream.max_offset(), Offset(9));

        // Replicate watermark to satisfy quorum for all 4 ACKs (including in-turn dup).
        let aq = stream.ack_queue().expect("ack_queue initialized");
        let _ = aq.update_watermark(epoch, ExtentId(1), 0, 8);
        let mut acks: Vec<(u32, Offset, u32)> = (0..4)
            .map(|_| {
                let ack = resp_rx.try_recv().expect("expected quorum ack");
                assert!(!ack.is_error_response(), "{}", ack.error_message());
                (ack.request_id(), ack.offset(), ack.offset_span())
            })
            .collect();
        acks.sort_by_key(|(id, _, _)| *id);
        assert_eq!(
            acks,
            vec![
                (0, Offset(0), 3),
                (1, Offset(0), 3),
                (2, Offset(3), 3),
                (3, Offset(6), 3),
            ]
        );
    }
}
