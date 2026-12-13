use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_append_secondary_returns_not_primary_without_mutation() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(47);
    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(30),
        Epoch(7),
        Offset(12),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());
    let frames = vec![
        Frame::new(
            VariableHeader::Append {
                request_id: 1,
                stream_id,
                epoch: Epoch(7),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"a")),
        ),
        Frame::new(
            VariableHeader::Append {
                request_id: 2,
                stream_id,
                epoch: Epoch(7),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"b")),
        ),
    ];

    let responses = store.handle_append_batch_inner(&frames, None).await;
    assert_eq!(responses.len(), 2);
    assert!(responses.iter().all(Frame::is_error_response));
    assert!(
        responses
            .iter()
            .all(|response| response.error_code() == ErrorCode::NotPrimary as u16)
    );
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(12));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_epoch_batch_validates_each_frame() {
    let store = ExtentNodeStore::new();
    let stream_id = register_stream_at_epoch(&store, 48, 1, Epoch(3)).await;
    let frames = vec![
        Frame::new(
            VariableHeader::Append {
                request_id: 1,
                stream_id,
                epoch: Epoch(3),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"accepted")),
        ),
        Frame::new(
            VariableHeader::Append {
                request_id: 2,
                stream_id,
                epoch: Epoch(4),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"rejected")),
        ),
    ];

    let responses = RequestHandler::handle_append_batch(&store, &frames, None).await;
    assert_eq!(responses.len(), 2);
    assert!(!responses[0].is_error_response());
    assert!(responses[1].is_error_response());
    assert_eq!(responses[1].error_code(), ErrorCode::EpochStale as u16);
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replication_gap_quarantines_secondary_until_new_epoch() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(49);
    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(40),
        Epoch(7),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());
    assert!(
        store
            .handle_forward(Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id: ExtentId(40),
                    epoch: Epoch(7),
                    offset: Offset(2),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"gap")),
            ))
            .await
            .is_none()
    );

    // A successor in the same epoch must not let the gapped replica rejoin.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id: ExtentId(41),
                epoch: Epoch(7),
                start_offset: Offset(3),
                extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
                cache_extents: DEFAULT_CACHE_EXTENTS,
                min_extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
                max_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
                extent_growth_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;
    {
        let streams = store.streams.pin();
        assert!(
            streams
                .get(&stream_id)
                .unwrap()
                .with_extent(ExtentId(41), |_| ())
                .is_none()
        );
    }

    // Only a newer epoch registered via SM clears the quarantine.
    let reg_new = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(42),
        Epoch(8),
        Offset(3),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg_new.is_error_response());
    let streams = store.streams.pin();
    assert!(
        streams
            .get(&stream_id)
            .unwrap()
            .with_extent(ExtentId(42), |_| ())
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_epoch_successor_rejects_missing_predecessor_tail() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(51);
    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(50),
        Epoch(7),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());
    assert!(
        store
            .handle_forward(Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id: ExtentId(50),
                    epoch: Epoch(7),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"only-prefix")),
            ))
            .await
            .is_some()
    );

    // start_offset 2 proves offset 1 was committed on the Primary but absent here.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id: ExtentId(51),
                epoch: Epoch(7),
                start_offset: Offset(2),
                extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
                cache_extents: DEFAULT_CACHE_EXTENTS,
                min_extent_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
                max_extent_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
                extent_growth_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;

    assert!(store.forwarding_quarantined(stream_id, Epoch(7)));
    let streams = store.streams.pin();
    assert!(
        streams
            .get(&stream_id)
            .unwrap()
            .with_extent(ExtentId(51), |_| ())
            .is_none()
    );
}

#[test]
fn quarantine_epoch_update_is_monotonic() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(52);
    let mut threads = Vec::new();
    for epoch in [7, 8].into_iter().cycle().take(64) {
        let store = Arc::clone(&store);
        threads.push(std::thread::spawn(move || {
            store.quarantine_forwarding(stream_id, Epoch(epoch));
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    assert!(store.forwarding_quarantined(stream_id, Epoch(8)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_then_append_rf1() {
    let store = ExtentNodeStore::new();

    // Register as Primary, RF=1 (standalone).
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(50),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(10, 1),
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

    // Append — standalone should ACK immediately.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: StreamId(10),
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"hello standalone")),
            ),
            None,
        )
        .await
        .unwrap();

    assert_eq!(resp.opcode(), Opcode::Append);
    assert_eq!(resp.offset(), Offset(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primary_append_defers_and_broadcasts() {
    use futures_util::StreamExt;
    use rpc::codec::FrameCodec;
    use tokio_util::codec::FramedRead;

    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(100);

    // Start two mock TCP listeners (acting as secondaries).
    let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = listener1.local_addr().unwrap().to_string();
    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap().to_string();

    let store = Arc::new(ExtentNodeStore::new());
    let pool = Arc::new(crate::downstream::DownstreamPool::new(Arc::clone(&store)));
    store.set_downstream(Arc::clone(&pool));

    // Register as Primary with 2 secondaries (RF=3).
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(50),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(10, 3),
                    replica_addrs: vec![addr1.clone(), addr2.clone()],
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

    // Append — should return None (deferred), send 2 Forward frames over TCP.
    let result = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: StreamId(10),
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"broadcast msg")),
            ),
            Some(&resp_tx),
        )
        .await;

    assert!(
        result.is_none(),
        "Primary with secondaries should defer ACK"
    );

    // Under Pillar 2 (eager replica registration), the initial epoch extent's
    // FLAG_INIT_FORWARD is cleared at RegisterExtent time, so the first write
    // broadcasts the data Forward directly without a redundant ForwardInitExtent.
    let (conn1, _) = listener1.accept().await.unwrap();
    let mut reader1 = FramedRead::new(conn1, FrameCodec);
    let fwd1 = reader1.next().await.unwrap().unwrap();
    assert!(matches!(
        fwd1.variable_header,
        VariableHeader::Forward {
            stream_id: StreamId(10),
            extent_id: ExtentId(50),
            offset: Offset(0),
            ..
        }
    ));

    let (conn2, _) = listener2.accept().await.unwrap();
    let mut reader2 = FramedRead::new(conn2, FrameCodec);
    let fwd2 = reader2.next().await.unwrap().unwrap();
    assert!(matches!(
        fwd2.variable_header,
        VariableHeader::Forward {
            stream_id: StreamId(10),
            extent_id: ExtentId(50),
            offset: Offset(0),
            ..
        }
    ));

    let streams_guard = store.streams.pin();
    let stream = streams_guard.get(&StreamId(10)).unwrap();
    let aq = stream.ack_queue().expect("Primary should have AckQueue");

    // PendingAck should be in the ack_queue.
    assert_eq!(aq.pending_len_for_test(), 1);
    // RF=3 requires 1 secondary ACK.
    assert_eq!(aq.required_acks(), 1);

    // Simulate watermark from first secondary (quorum met with 1 ACK for RF=3).
    aq.update_watermark(Epoch(0), ExtentId(50), 0, 0);

    // The client response channel should now have the AppendAck.
    let ack = resp_rx.try_recv().unwrap();
    assert_eq!(ack.opcode(), Opcode::Append);
    assert_eq!(ack.offset(), Offset(0));
    assert_eq!(ack.request_id(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_returns_watermark() {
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

    // Forward frame (dedicated opcode for replication).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: StreamId(10),
                    extent_id: ExtentId(50),
                    epoch: Epoch(0),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"forwarded msg")),
            ),
            None,
        )
        .await
        .unwrap();

    assert_eq!(resp.opcode(), Opcode::Watermark);
    assert_eq!(resp.stream_id(), StreamId(10));
    assert_eq!(resp.offset(), Offset(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_withholds_watermark_after_forward_gap() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(10);
    let extent_id = ExtentId(50);

    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        extent_id,
        Epoch(0),
        Offset(0),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());

    let first = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"msg0")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(first.offset(), Offset(0));

    let gap = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    offset: Offset(2),
                    byte_pos: 16,
                    offset_span: 1,
                    timestamp_ms: 1002,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"msg2")),
            ),
            None,
        )
        .await;

    assert!(
        gap.is_none(),
        "a gap must not produce a cumulative watermark"
    );
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cumulative_ack_drains_multiple_pending() {
    // Test that a single watermark can drain multiple pending ACKs.
    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(100);

    let ack_queue = AckQueue::new(1); // need 1 secondary ACK

    // Queue 3 pending ACKs at offsets 0, 1, 2.
    for i in 0u64..3 {
        ack_queue.enqueue(PendingAck {
            request_id: i as u32,
            stream_id: StreamId(10),
            extent_id: ExtentId(0),
            epoch: Epoch(0),
            response_tx: resp_tx.clone(),
            assigned_offset: i,
            override_base_offset: None,
            entry_count: 0,
            offset_span: 1,
            timestamp_ms: 1000 + i,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            trim_offset: 0,
            created_at: fastant::Instant::now(),
            received_at: None,
        });
    }

    // Single cumulative ACK at offset 2 from one secondary.
    ack_queue.update_watermark(Epoch(0), ExtentId(0), 0, 2);

    // All 3 should be drained.
    let ack0 = resp_rx.try_recv().unwrap();
    let ack1 = resp_rx.try_recv().unwrap();
    let ack2 = resp_rx.try_recv().unwrap();
    assert_eq!(ack0.offset(), Offset(0));
    assert_eq!(ack1.offset(), Offset(1));
    assert_eq!(ack2.offset(), Offset(2));
    assert!(resp_rx.try_recv().is_err()); // no more
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_offset_with_multiple_secondaries() {
    let aq = AckQueue::new(2); // RF=4: need 2 secondary ACKs

    // Only 1 secondary has reported — not enough for quorum.
    aq.update_watermark(Epoch(0), ExtentId(0), 0, 5);
    assert!(aq.quorum_offset().is_none());

    // Second secondary reports — now we have quorum.
    aq.update_watermark(Epoch(0), ExtentId(0), 1, 3);
    // quorum_offset = min of top-2 = 3
    assert_eq!(aq.quorum_offset(), Some(3));

    // Third secondary reports higher.
    aq.update_watermark(Epoch(0), ExtentId(0), 2, 10);
    // top-2 descending: [10, 5], so quorum_offset = 5
    assert_eq!(aq.quorum_offset(), Some(5));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_ack_timeout() {
    // Verify that PendingAcks expire after the configured replication timeout.
    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(100);

    let ack_queue = AckQueue::with_timeout(1, Duration::from_millis(20)); // need 1 secondary ACK

    // Queue a PendingAck and let it age past the 20ms replication timeout.
    ack_queue.enqueue(PendingAck {
        request_id: 42,
        stream_id: StreamId(10),
        extent_id: ExtentId(0),
        epoch: Epoch(0),
        response_tx: resp_tx.clone(),
        assigned_offset: 0,
        override_base_offset: None,
        entry_count: 0,
        offset_span: 1,
        timestamp_ms: 1000,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        trim_offset: 0,
        created_at: fastant::Instant::now(),
        received_at: None,
    });
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Queue a second PendingAck that is NOT expired.
    ack_queue.enqueue(PendingAck {
        request_id: 43,
        stream_id: StreamId(10),
        extent_id: ExtentId(0),
        epoch: Epoch(0),
        response_tx: resp_tx.clone(),
        assigned_offset: 1,
        override_base_offset: None,
        entry_count: 0,
        offset_span: 1,
        timestamp_ms: 1001,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        trim_offset: 0,
        created_at: fastant::Instant::now(),
        received_at: None,
    });

    // No quorum (no secondary has acked), but timeout sweep should fire.
    let (expired, remaining) = ack_queue.drain_quorum_for_test();
    assert_eq!(expired, 1);

    // First PendingAck should have been expired with an error.
    let err_frame = resp_rx.try_recv().unwrap();
    assert_eq!(err_frame.opcode(), Opcode::Append);
    assert!(err_frame.is_error_response());
    assert_eq!(err_frame.request_id(), 42);

    // Second PendingAck should still be pending (not expired).
    assert!(resp_rx.try_recv().is_err());
    assert_eq!(remaining, 1);
}

// ── Concurrent multi-stream benchmark ────────────────────────────────────

/// Benchmark: N tokio tasks appending concurrently to N independent streams.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn concurrent_multi_stream_appends() {
    const NUM_STREAMS: u32 = 8;
    const APPENDS_PER_STREAM: u64 = 5_000;
    const PAYLOAD_SIZE: usize = 128;

    let store = Arc::new(ExtentNodeStore::new());

    let mut stream_ids = Vec::new();
    for i in 0..NUM_STREAMS {
        let sid = register_stream(&store, i + 1, i).await;
        stream_ids.push(sid);
    }

    let start = Instant::now();

    let mut handles = Vec::new();
    for (task_idx, &sid) in stream_ids.iter().enumerate() {
        let store = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            let payload_data = vec![b'A' + (task_idx as u8 % 26); PAYLOAD_SIZE];
            let mut offsets = Vec::with_capacity(APPENDS_PER_STREAM as usize);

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
                            Some(Bytes::from(payload_data.clone())),
                        ),
                        None,
                    )
                    .await
                    .unwrap();

                assert_eq!(
                    resp.opcode(),
                    Opcode::Append,
                    "task {task_idx} seq {seq}: expected AppendAck"
                );
                offsets.push(resp.offset().0);
            }
            offsets
        }));
    }

    let mut all_offsets: Vec<Vec<u64>> = Vec::new();
    for handle in handles {
        all_offsets.push(handle.await.unwrap());
    }

    let elapsed = start.elapsed();

    for (task_idx, offsets) in all_offsets.iter().enumerate() {
        assert_eq!(
            offsets.len(),
            APPENDS_PER_STREAM as usize,
            "task {task_idx}: wrong number of offsets"
        );
        let mut sorted = offsets.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(
            sorted.len(),
            APPENDS_PER_STREAM as usize,
            "task {task_idx}: duplicate offsets detected"
        );
        assert_eq!(*sorted.first().unwrap(), 0);
        assert_eq!(*sorted.last().unwrap(), APPENDS_PER_STREAM - 1);
    }

    for (task_idx, &sid) in stream_ids.iter().enumerate() {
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
        assert_eq!(
            resp.offset(),
            Offset(APPENDS_PER_STREAM),
            "task {task_idx}: stream max_offset mismatch"
        );
    }

    for (task_idx, &sid) in stream_ids.iter().enumerate() {
        let expected_byte = b'A' + (task_idx as u8 % 26);
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Read {
                        request_id: 0,
                        stream_id: sid,
                        extent_id: ExtentId(1),
                        offset: Offset(0),
                        max_entries: 100,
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
        let count = resp.count() as usize;
        assert!(count > 0, "task {task_idx}: expected at least 1 message");

        let resp_payload = resp.payload.as_ref().unwrap();
        let len = u32::from_be_bytes([
            resp_payload[0],
            resp_payload[1],
            resp_payload[2],
            resp_payload[3],
        ]) as usize;
        assert_eq!(len, PAYLOAD_SIZE, "task {task_idx}: payload size mismatch");
        assert_eq!(
            resp_payload[16], expected_byte,
            "task {task_idx}: payload content mismatch"
        );
    }

    let total_expected = NUM_STREAMS as u64 * APPENDS_PER_STREAM;
    let (appends, bytes, active_count) = store.snapshot_metrics();
    assert_eq!(appends, total_expected, "metrics: append count mismatch");
    assert_eq!(
        bytes,
        total_expected * PAYLOAD_SIZE as u64,
        "metrics: bytes_written mismatch"
    );
    assert_eq!(
        active_count, NUM_STREAMS,
        "metrics: active extent count mismatch"
    );

    let total_ops = total_expected;
    let throughput = total_ops as f64 / elapsed.as_secs_f64();
    let mb_per_sec = (bytes as f64) / elapsed.as_secs_f64() / (1024.0 * 1024.0);
    eprintln!(
        "\n=== Concurrent Multi-Stream Benchmark ===\n\
         Streams: {NUM_STREAMS}, Appends/stream: {APPENDS_PER_STREAM}, \
         Payload: {PAYLOAD_SIZE}B\n\
         Total appends: {total_ops}\n\
         Elapsed: {:.2}ms\n\
         Throughput: {throughput:.0} ops/sec ({mb_per_sec:.1} MiB/sec)\n\
         ==========================================\n",
        elapsed.as_secs_f64() * 1000.0,
    );
}
