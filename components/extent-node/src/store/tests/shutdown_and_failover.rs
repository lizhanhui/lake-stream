use crate::stream_manager_client::{StreamManagerClient, StreamManagerClientConfig};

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
                    VariableHeader::HeartbeatAck {
                        request_id,
                        arena_hints: Vec::new(),
                    },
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

    let sm_client = StreamManagerClient::spawn(
        Arc::clone(&store),
        StreamManagerClientConfig {
            node_id: "c006-node".to_string(),
            advertise_addr: "127.0.0.1:19999".to_string(),
            availability_zone: String::new(),
            placement_group: String::new(),
            stream_manager_addrs: vec![sm_addr],
            heartbeat_interval_ms: 100, // 100ms progress tick cadence
            rpc_connect_timeout: Duration::from_millis(500),
            rpc_request_timeout: Duration::from_millis(2000),
        },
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

/// P1-1 & P1-2 regression:
/// 1. When connected to a partitioned Follower SM that keeps TCP open and returns
///    `InternalError` frames, `StreamManagerSession` invalidates and fails over to a healthy SM.
/// 2. `isolate_self` honors its caller-supplied timeout (> `rpc_request_timeout`)
///    without being truncated by `StreamClient`'s shorter default timeout or dropping
///    the shared multiplexed TCP socket.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_manager_session_fails_over_on_internal_error_and_honors_isolate_self_timeout() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    struct PartitionedSm {
        hb_seen: Arc<AtomicUsize>,
        iso_seen: Arc<AtomicUsize>,
    }
    impl RequestHandler for PartitionedSm {
        async fn handle_frame(
            &self,
            frame: Frame,
            _response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
        ) -> Option<Frame> {
            match frame.variable_header {
                VariableHeader::Connect { request_id, .. } => {
                    Some(Frame::new(VariableHeader::ConnectAck { request_id }, None))
                }
                VariableHeader::Heartbeat { request_id, .. } => {
                    self.hb_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::heartbeat_error(
                        request_id,
                        ErrorCode::InternalError,
                        "partitioned follower: no raft leader",
                    ))
                }
                VariableHeader::IsolateNode { request_id, .. } => {
                    self.iso_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::isolate_node_resp_error(
                        request_id,
                        ErrorCode::InternalError,
                        "partitioned follower: forward failed",
                    ))
                }
                VariableHeader::Disconnect { request_id, .. } => Some(Frame::new(
                    VariableHeader::DisconnectAck { request_id },
                    None,
                )),
                _ => None,
            }
        }
    }

    struct HealthySlowIsolateSm {
        hb_seen: Arc<AtomicUsize>,
        connect_seen: Arc<AtomicUsize>,
    }
    impl RequestHandler for HealthySlowIsolateSm {
        async fn handle_frame(
            &self,
            frame: Frame,
            _response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
        ) -> Option<Frame> {
            match frame.variable_header {
                VariableHeader::Connect { request_id, .. } => {
                    self.connect_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::new(VariableHeader::ConnectAck { request_id }, None))
                }
                VariableHeader::Heartbeat { request_id, .. } => {
                    self.hb_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::new(
                        VariableHeader::HeartbeatAck {
                            request_id,
                            arena_hints: Vec::new(),
                        },
                        None,
                    ))
                }
                VariableHeader::IsolateNode {
                    request_id, target, ..
                } => {
                    // Exceeds default rpc_request_timeout (1000ms) while well within
                    // isolate_self's 5s budget.
                    tokio::time::sleep(Duration::from_millis(1400)).await;
                    Some(Frame::new(
                        VariableHeader::IsolateNodeResp {
                            request_id,
                            node: common::types::NodeDetail {
                                node_id: target,
                                addr: "127.0.0.1:9999".into(),
                                state: common::types::NodeState::Draining,
                                drain_mode: Some(common::types::IsolateMode::Panic),
                                availability_zone: String::new(),
                                placement_group: String::new(),
                                incarnation_id: 1,
                                heartbeat_interval_ms: 5000,
                                last_heartbeat_age_ms: 0,
                                metrics: None,
                                active_primary_count: 0,
                                active_secondary_count: 0,
                                unflushed_immutable_s3_count: 0,
                                at_risk_immutable_s3_count: 0,
                                drain_safe: true,
                                journal_enabled: false,
                            },
                        },
                        None,
                    ))
                }
                VariableHeader::Disconnect { request_id, .. } => Some(Frame::new(
                    VariableHeader::DisconnectAck { request_id },
                    None,
                )),
                _ => None,
            }
        }
    }

    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm1_addr = l1.local_addr().unwrap().to_string();
    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm2_addr = l2.local_addr().unwrap().to_string();
    let (s1_tx, s1_rx) = tokio::sync::broadcast::channel(1);
    let (s2_tx, s2_rx) = tokio::sync::broadcast::channel(1);

    let sm1_hb = Arc::new(AtomicUsize::new(0));
    let sm1_iso = Arc::new(AtomicUsize::new(0));
    let sm2_hb = Arc::new(AtomicUsize::new(0));
    let sm2_connect = Arc::new(AtomicUsize::new(0));
    let sm2_conns = Arc::new(AtomicU64::new(0));

    let sm1_handler = Arc::new(PartitionedSm {
        hb_seen: Arc::clone(&sm1_hb),
        iso_seen: Arc::clone(&sm1_iso),
    });
    let sm2_handler = Arc::new(HealthySlowIsolateSm {
        hb_seen: Arc::clone(&sm2_hb),
        connect_seen: Arc::clone(&sm2_connect),
    });
    let sm2_conns_srv = Arc::clone(&sm2_conns);

    let t1 = tokio::spawn(async move {
        server::Server::builder("partitioned-sm")
            .listener(l1)
            .handler(sm1_handler)
            .multiplexed(true)
            .shutdown(s1_rx)
            .build()
            .run()
            .await;
    });
    let t2 = tokio::spawn(async move {
        server::Server::builder("healthy-sm")
            .listener(l2)
            .handler(sm2_handler)
            .multiplexed(true)
            .active_connections(sm2_conns_srv)
            .shutdown(s2_rx)
            .build()
            .run()
            .await;
    });

    let store = Arc::new(ExtentNodeStore::new());
    let (_tx, rx) = tokio::sync::mpsc::channel(16);
    let sm_client = StreamManagerClient::spawn(
        store,
        StreamManagerClientConfig {
            node_id: "en-failover".into(),
            advertise_addr: "127.0.0.1:9999".into(),
            availability_zone: String::new(),
            placement_group: String::new(),
            stream_manager_addrs: vec![sm1_addr, sm2_addr],
            heartbeat_interval_ms: 100,
            rpc_connect_timeout: Duration::from_millis(1000),
            rpc_request_timeout: Duration::from_millis(1000),
        },
        rx,
    );

    // Wait for heartbeat on SM-1 to receive HeartbeatError and fail over to SM-2.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while sm2_hb.load(Ordering::Relaxed) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "StreamManagerSession failed to fail over from partitioned SM-1 (hb={}) to healthy SM-2",
            sm1_hb.load(Ordering::Relaxed)
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(sm1_hb.load(Ordering::Relaxed) >= 1);

    // isolate_self with 5s budget must succeed across SM-2's 1400ms delay (> 1000ms
    // default rpc_request_timeout) without reconnecting.
    let iso_res = sm_client
        .isolate_self(Duration::from_secs(5))
        .await
        .expect("isolate_self must honor per-call timeout > default rpc_request_timeout");
    assert!(iso_res.drain_safe);
    assert_eq!(sm2_connect.load(Ordering::Relaxed), 1);
    assert_eq!(sm2_conns.load(Ordering::Relaxed), 1);

    sm_client.stop().await;
    let _ = s1_tx.send(());
    let _ = s2_tx.send(());
    let _ = t1.await;
    let _ = t2.await;
}

/// P3-1 regression: `Connect` handshake on `StreamManagerSession::get_or_connect`
/// honors a >= 5s timeout floor so a slow forwarded `Connect` (e.g. 2.5s) does not
/// time out at `StreamClient`'s 2s default and keeps the shared session up for
/// subsequent heartbeats.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_manager_session_connect_honors_slow_forwarded_handshake() {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    struct SlowConnectSm {
        connect_seen: Arc<AtomicUsize>,
        hb_seen: Arc<AtomicUsize>,
    }
    impl RequestHandler for SlowConnectSm {
        async fn handle_frame(
            &self,
            frame: Frame,
            _response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
        ) -> Option<Frame> {
            match frame.variable_header {
                VariableHeader::Connect { request_id, .. } => {
                    self.connect_seen.fetch_add(1, Ordering::Relaxed);
                    // Exceeds default StreamClient 2s timeout and test's 1s rpc_request_timeout.
                    tokio::time::sleep(Duration::from_millis(2300)).await;
                    Some(Frame::new(VariableHeader::ConnectAck { request_id }, None))
                }
                VariableHeader::Heartbeat { request_id, .. } => {
                    self.hb_seen.fetch_add(1, Ordering::Relaxed);
                    Some(Frame::new(
                        VariableHeader::HeartbeatAck {
                            request_id,
                            arena_hints: Vec::new(),
                        },
                        None,
                    ))
                }
                VariableHeader::Disconnect { request_id, .. } => Some(Frame::new(
                    VariableHeader::DisconnectAck { request_id },
                    None,
                )),
                _ => None,
            }
        }
    }

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = listener.local_addr().unwrap().to_string();
    let (shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(1);
    let connect_seen = Arc::new(AtomicUsize::new(0));
    let hb_seen = Arc::new(AtomicUsize::new(0));
    let active_conns = Arc::new(AtomicU64::new(0));

    let handler = Arc::new(SlowConnectSm {
        connect_seen: Arc::clone(&connect_seen),
        hb_seen: Arc::clone(&hb_seen),
    });
    let active_conns_srv = Arc::clone(&active_conns);
    let srv_task = tokio::spawn(async move {
        server::Server::builder("slow-connect-sm")
            .listener(listener)
            .handler(handler)
            .multiplexed(true)
            .active_connections(active_conns_srv)
            .shutdown(shutdown_rx)
            .build()
            .run()
            .await;
    });

    let store = Arc::new(ExtentNodeStore::new());
    let (_tx, rx) = tokio::sync::mpsc::channel(16);
    let sm_client = StreamManagerClient::spawn(
        store,
        StreamManagerClientConfig {
            node_id: "en-slow-connect".into(),
            advertise_addr: "127.0.0.1:9998".into(),
            availability_zone: String::new(),
            placement_group: String::new(),
            stream_manager_addrs: vec![sm_addr],
            heartbeat_interval_ms: 100,
            rpc_connect_timeout: Duration::from_secs(1),
            rpc_request_timeout: Duration::from_secs(1),
        },
        rx,
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while hb_seen.load(Ordering::Relaxed) == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "slow forwarded Connect (2.3s) + subsequent Heartbeat did not complete"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(connect_seen.load(Ordering::Relaxed), 1);
    assert_eq!(active_conns.load(Ordering::Relaxed), 1);

    sm_client.stop().await;
    let _ = shutdown_tx.send(());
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
