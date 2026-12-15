use super::*;

/// CARBON-006 regression: batched delta progress across 5,000 streams skips unchanged streams and keeps seal latency < 50ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batched_delta_progress_for_5000_streams_skips_unchanged_and_keeps_seal_latency_sub_50ms() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    let mut store_inner = ExtentNodeStore::new();
    let (update_tx, update_rx) = tokio::sync::mpsc::channel(256);
    store_inner.set_update_tx(update_tx);
    let store = Arc::new(store_inner);

    // Register 5,000 Primary streams + 1,000 Secondary streams (6,000 total) with 4 KiB arenas.
    for sid in 1..=5_000u32 {
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: sid,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: StreamId(sid),
                    replication_factor: 1,
                    epoch: Epoch(0),
                    storage_class: StorageClass::Memory,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 2,
                        min_capacity: 4096,
                        max_capacity: 4096,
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
    }
    for sid in 5_001..=6_000u32 {
        let _ = register_secondary_extent_sync(
            &store,
            StreamId(sid),
            ExtentId(1),
            Epoch(0),
            Offset(0),
            4096,
        );
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id: StreamId(sid),
                        extent_id: ExtentId(1),
                        epoch: Epoch(0),
                        offset: Offset(0),
                        byte_pos: 0,
                        offset_span: 1,
                        timestamp_ms: 1000,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"sec")),
                ),
                None,
            )
            .await;
    }

    // Write 1 record to only 1,000 of the 5,000 Primary streams (4,000 idle, 1,000 Secondary).
    for sid in 1..=1_000u32 {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: sid,
                        stream_id: StreamId(sid),
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"hot")),
                ),
                None,
            )
            .await;
    }

    // Mock multiplexed SM server: intentionally delays UpdateExtentProgressBatch by 35ms per batch
    // to prove UpdateExtentImmutable shares ONE single TCP socket with <50ms p99 latency!
    let batch_rpc_count = Arc::new(AtomicUsize::new(0));
    let total_entries_seen = Arc::new(AtomicUsize::new(0));
    let single_progress_seen = Arc::new(AtomicUsize::new(0));
    let secondary_entries_seen = Arc::new(AtomicUsize::new(0));
    let active_conns = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let connect_count = Arc::new(AtomicUsize::new(0));

    struct MockMuxSm {
        batch_rpc_count: Arc<AtomicUsize>,
        total_entries_seen: Arc<AtomicUsize>,
        single_progress_seen: Arc<AtomicUsize>,
        secondary_entries_seen: Arc<AtomicUsize>,
        connect_count: Arc<AtomicUsize>,
    }

    impl RequestHandler for MockMuxSm {
        async fn handle_frame(
            &self,
            frame: Frame,
            _response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
        ) -> Option<Frame> {
            match frame.variable_header {
                VariableHeader::Connect { request_id, .. } => {
                    self.connect_count.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::new(VariableHeader::ConnectAck { request_id }, None))
                }
                VariableHeader::Heartbeat { request_id, .. } => Some(Frame::new(
                    VariableHeader::HeartbeatAck { request_id },
                    None,
                )),
                VariableHeader::Disconnect { request_id, .. } => Some(Frame::new(
                    VariableHeader::DisconnectAck { request_id },
                    None,
                )),
                VariableHeader::UpdateExtentProgress {
                    request_id,
                    stream_id,
                    extent_id,
                    ..
                } => {
                    self.single_progress_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id,
                            stream_id,
                            extent_id,
                            epoch_active: true,
                        },
                        None,
                    ))
                }
                VariableHeader::UpdateExtentProgressBatch {
                    request_id,
                    entries,
                } => {
                    for entry in &entries {
                        if entry.stream_id.0 > 5_000 {
                            self.secondary_entries_seen.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    self.batch_rpc_count.fetch_add(1, Ordering::Relaxed);
                    self.total_entries_seen
                        .fetch_add(entries.len(), Ordering::Relaxed);
                    // Simulate slow DB batch update to prove multiplexed lifecycle isolation!
                    tokio::time::sleep(Duration::from_millis(35)).await;
                    Some(Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id,
                            stream_id: StreamId(0),
                            extent_id: ExtentId(0),
                            epoch_active: true,
                        },
                        None,
                    ))
                }
                VariableHeader::UpdateExtentImmutable {
                    request_id,
                    stream_id,
                    sealed_extent_id,
                    ..
                } => Some(Frame::new(
                    VariableHeader::UpdateExtentAck {
                        request_id,
                        stream_id,
                        extent_id: sealed_extent_id,
                        epoch_active: true,
                    },
                    None,
                )),
                _ => None,
            }
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = listener.local_addr().unwrap().to_string();
    let (srv_shutdown_tx, srv_shutdown_rx) = tokio::sync::broadcast::channel(1);
    let mock_sm = Arc::new(MockMuxSm {
        batch_rpc_count: Arc::clone(&batch_rpc_count),
        total_entries_seen: Arc::clone(&total_entries_seen),
        single_progress_seen: Arc::clone(&single_progress_seen),
        secondary_entries_seen: Arc::clone(&secondary_entries_seen),
        connect_count: Arc::clone(&connect_count),
    });
    let srv_active_conns = Arc::clone(&active_conns);
    let srv_task = tokio::spawn(async move {
        server::Server::builder("mock-sm")
            .listener(listener)
            .handler(mock_sm)
            .multiplexed(true)
            .active_connections(srv_active_conns)
            .shutdown(srv_shutdown_rx)
            .build()
            .run()
            .await;
    });

    let sm_client = crate::stream_manager_client::StreamManagerClient::spawn(
        Arc::clone(&store),
        "c006-node".to_string(),
        "127.0.0.1:19999".to_string(),
        String::new(),
        String::new(),
        vec![sm_addr],
        100, // 100ms progress tick cadence
        Duration::from_millis(500),
        Duration::from_millis(2000),
        update_rx,
    );

    // Wait until the initial 1,000 changed streams are reported (1,000 / 512 = 2 batches).
    let init_deadline = Instant::now() + Duration::from_secs(3);
    while e_count(&total_entries_seen) < 1_000 && Instant::now() < init_deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    fn e_count(a: &AtomicUsize) -> usize {
        a.load(Ordering::Acquire)
    }
    assert_eq!(e_count(&total_entries_seen), 1_000);
    assert_eq!(
        e_count(&batch_rpc_count),
        2,
        "1,000 changed streams must coalesce into ceil(1000/512) = 2 batch RPCs"
    );
    assert_eq!(e_count(&single_progress_seen), 0);
    assert_eq!(e_count(&secondary_entries_seen), 0);

    // Wait 250ms (> 2 ticks) with zero new writes -> MUST emit ZERO additional progress RPCs!
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(
        e_count(&batch_rpc_count),
        2,
        "unchanged warm streams must emit 0 progress RPCs across subsequent ticks"
    );

    // Now advance 1,000 streams again so the next tick runs two 35ms-delayed progress batches,
    // AND concurrently fire 20 UpdateExtentImmutable lifecycle RPCs, measuring round-trip latency!
    for sid in 1_001..=2_000u32 {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10_000 + sid,
                        stream_id: StreamId(sid),
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"wave2")),
                ),
                None,
            )
            .await;
    }

    let mut seal_latencies_us: Vec<u128> = Vec::with_capacity(20);
    for i in 0..20u32 {
        let sid = StreamId(4_500 + i);
        {
            let guard = store.streams.pin();
            let s = guard.get(&sid).unwrap();
            let _ = s.seal(ExtentId(1), None);
        }
        let t0 = Instant::now();
        store.complete_quorum_seal(crate::ack_queue::PendingSealBarrier {
            stream_id: sid,
            epoch: Epoch(0),
            sealed_extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 0,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            new_extent_id: None,
            new_extent_capacity: 0,
        });
        while !{
            let guard = store.streams.pin();
            guard
                .get(&sid)
                .unwrap()
                .with_extent(ExtentId(1), |e| e.is_sm_seal_acked())
                .unwrap_or(false)
        } {
            tokio::task::yield_now().await;
        }
        seal_latencies_us.push(t0.elapsed().as_micros());
        tokio::time::sleep(Duration::from_millis(8)).await;
    }

    seal_latencies_us.sort_unstable();
    let p99_ms = seal_latencies_us[seal_latencies_us.len() - 1] as f64 / 1000.0;
    assert!(
        p99_ms < 50.0,
        "UpdateExtentImmutable -> UpdateExtentAck max/p99 latency must stay < 50ms during 5,000-stream progress ticks, got {p99_ms:.2}ms"
    );
    assert_eq!(
        active_conns.load(Ordering::Acquire),
        1,
        "ExtentNode must maintain exactly 1 multiplexed TCP connection to StreamManager (connect_count={})",
        connect_count.load(Ordering::Acquire)
    );
    assert_eq!(
        connect_count.load(Ordering::Acquire),
        1,
        "ExtentNode must perform Connect handshake exactly once per session"
    );

    sm_client.stop().await;
    let _ = srv_shutdown_tx.send(());
    let _ = srv_task.await;
}

/// CARBON-012 (part 1): A delayed `ForwardChecksum` arriving on a Secondary after
/// the target extent was already legitimately evicted (e.g., via `ForwardFlushed`
/// or `cache_extents` LRU) must NOT falsely quarantine the healthy Secondary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_eviction_forward_checksum_does_not_quarantine() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(1201);
    let epoch = Epoch(1);

    // Register Secondary at Epoch(1), ExtentId(1).
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_SECONDARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 1,
                    min_capacity: 1024,
                    max_capacity: 1024,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec![],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let resp = store
        .handle_frame(reg, None)
        .await
        .expect("RegisterExtent response");
    assert!(!resp.is_error_response());

    // Forward one record into ExtentId(1), init ExtentId(2), then evict ExtentId(1)
    // via `ForwardFlushed` (simulating fast Primary S3 flush overtaking checksum).
    let fwd1 = Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(1),
            offset: Offset(0),
            epoch,
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"rec-0")),
    );
    store.handle_frame(fwd1, None).await;

    let init2 = Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id,
            extent_id: ExtentId(2),
            start_offset: Offset(1),
            epoch,
            extent_capacity: 1024,
            cache_extents: 1,
            min_extent_capacity: 1024,
            max_extent_capacity: 1024,
            extent_growth_factor: 1,
            storage_class: StorageClass::S3,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            enable_extent_pool: false,
        },
        None,
    );
    store.handle_frame(init2, None).await;

    let flushed1 = Frame::new(
        VariableHeader::ForwardFlushed {
            request_id: 2,
            stream_id,
            extent_id: ExtentId(1),
            epoch,
        },
        None,
    );
    store.handle_frame(flushed1, None).await;

    // Confirm ExtentId(1) was actually evicted from RAM before ForwardChecksum arrives.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert!(
            stream.with_extent(ExtentId(1), |_| ()).is_none(),
            "test precondition: ExtentId(1) must be evicted before delayed ForwardChecksum"
        );
    }

    // Now deliver the delayed `ForwardChecksum` for the already-evicted ExtentId(1).
    let delayed_cs = Frame::new(
        VariableHeader::ForwardChecksum {
            stream_id,
            extent_id: ExtentId(1),
            epoch,
            checksum: 0xdeadbeef,
            committed_bytes: 5,
        },
        None,
    );
    store.handle_frame(delayed_cs, None).await;

    // Secondary must NOT be quarantined, and forwarding into ExtentId(2) must succeed.
    assert!(
        !store.forwarding_quarantined(stream_id, epoch),
        "CARBON-012: post-eviction ForwardChecksum must not quarantine Secondary"
    );

    let fwd2 = Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(2),
            offset: Offset(1),
            epoch,
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"rec-1")),
    );
    store.handle_frame(fwd2, None).await;

    assert!(!store.forwarding_quarantined(stream_id, epoch));
    let guard = store.streams.pin();
    let stream = guard.get(&stream_id).unwrap();
    assert_eq!(
        stream.with_extent(ExtentId(2), |e| e.readable_end_offset()),
        Some(Offset(2)),
        "Subsequent Forward on ExtentId(2) must still be accepted"
    );
}

/// CARBON-012 (part 2): On extent-full rollover, Primary must enqueue
/// `ForwardChecksum(E1)` strictly BEFORE `ForwardInitExtent(E2)` on the FIFO
/// downstream channel so a fast flush of `E1` cannot overtake its checksum.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rollover_emits_forward_checksum_before_successor_init() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(1202);
    let epoch = Epoch(1);

    // Small extent capacity (128 bytes) so 2nd write triggers rollover E1 -> E2.
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 2,
                    min_capacity: 128,
                    max_capacity: 128,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec!["127.0.0.1:19999".to_string()],
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let resp = store
        .handle_frame(reg, None)
        .await
        .expect("RegisterExtent response");
    assert!(!resp.is_error_response());

    // Attach an in-memory FIFO downstream channel to capture exact wire frame ordering.
    let (fwd_tx, mut fwd_rx) = crate::downstream::DownstreamSender::test_channel(64);
    {
        let guard = store.streams.pin();
        guard
            .get(&stream_id)
            .unwrap()
            .set_downstream_txs(vec![fwd_tx]);
    }

    // Write 1 fits in E1 (80 bytes); Write 2 (80 bytes) forces rollover E1 -> E2.
    let (resp_tx, _resp_rx) = mpsc::channel::<Frame>(16);
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch,
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from(vec![b'a'; 80])),
            ),
            Some(&resp_tx),
        )
        .await;
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch,
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from(vec![b'b'; 80])),
            ),
            Some(&resp_tx),
        )
        .await;

    let mut headers = Vec::new();
    while let Ok(qf) = fwd_rx.try_recv() {
        if let Some(ref frame) = qf.frame {
            headers.push(frame.variable_header.clone());
        }
    }

    let cs_pos = headers
        .iter()
        .position(|h| {
            matches!(
                h,
                VariableHeader::ForwardChecksum {
                    extent_id: ExtentId(1),
                    ..
                }
            )
        })
        .expect("must capture ForwardChecksum for ExtentId(1)");
    let init2_pos = headers
        .iter()
        .position(|h| {
            matches!(
                h,
                VariableHeader::ForwardInitExtent {
                    extent_id: ExtentId(2),
                    ..
                }
            )
        })
        .expect("must capture ForwardInitExtent for ExtentId(2)");
    assert!(
        cs_pos < init2_pos,
        "CARBON-012: ForwardChecksum(E1) (idx {cs_pos}) must precede ForwardInitExtent(E2) (idx {init2_pos}): {headers:?}"
    );
}

/// R2-1 regression: shutdown seals fenced-but-still-active RF=1 extents and rejects late Phase 1 Prepare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_seals_fenced_but_still_active_rf1_extent_and_rejects_late_prepare() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(8);
    let (update_tx, _update_rx) = tokio::sync::mpsc::channel(8);
    store.set_flush_tx(flush_tx);
    store.set_update_tx(update_tx);

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    let sid = StreamId(9101);
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id: sid,
                        replication_factor: 1,
                        epoch: Epoch(1),
                        storage_class: StorageClass::S3,
                        timestamp_type: common::types::TimestampType::LogAppendTime,
                        policy: ExtentPolicy::default(),
                    },
                    replica_addrs: vec![],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            Some(&resp_tx),
        )
        .await;
    for i in 0..3u32 {
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("r2-1-{i}"))),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    // Simulate an admitted Prepare that fenced Epoch(1) (`mark_epoch_sealed`) and
    // was cancelled before calling `stream.seal()`, leaving extent 1 still Active.
    store.mark_epoch_sealed(sid, Epoch(1));

    // Rejecting new prepares must reject any subsequent Prepare atomically.
    store.reject_new_seal_prepares();
    let rej = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 99,
                    stream_id: sid,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1),
                    start_offset: 0,
                },
                None,
            ),
            Some(&resp_tx),
        )
        .await
        .expect("rejected prepare response");
    assert!(rej.is_error_response());

    // Post-ingress RF=1 shutdown seal MUST still seal the fenced-but-Active extent.
    let updates = store
        .seal_standalone_s3_active_extents_for_shutdown_updates()
        .await;
    assert_eq!(updates.len(), 1);
    match &updates[0] {
        ExtentUpdate::Sealed {
            stream_id,
            sealed_extent_id,
            start_offset,
            end_offset,
            epoch,
            ..
        } => {
            assert_eq!(*stream_id, sid);
            assert_eq!(*sealed_extent_id, ExtentId(1));
            assert_eq!(*start_offset, 0);
            assert_eq!(*end_offset, 3);
            assert_eq!(*epoch, Epoch(1));
        }
        other => panic!("expected Sealed update, got {other:?}"),
    }
}
