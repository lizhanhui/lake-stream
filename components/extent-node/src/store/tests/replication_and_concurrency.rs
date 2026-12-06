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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
            .with_extent(ExtentId(1), |ext| ext.is_sealed())
            .unwrap();
        assert!(sealed, "extent should be sealed after FlushExtent");
    }

    // Verify FlushRequest was received.
    let req = flush_rx.try_recv().expect("expected FlushRequest");
    assert_eq!(req.stream_id, sid);
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 3);
}

#[tokio::test]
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
            .with_extent(ExtentId(1), |ext| ext.is_sealed())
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
