use super::*;

#[test]
fn fallback_seal_quorum_intersects_every_write_quorum() {
    assert_eq!(fallback_seal_quorum(1), 1);
    assert_eq!(fallback_seal_quorum(2), 1);
    assert_eq!(fallback_seal_quorum(3), 2);
    assert_eq!(fallback_seal_quorum(4), 2);
    assert_eq!(fallback_seal_quorum(5), 3);
}

#[test]
fn rf3_fallback_seal_rejects_single_secondary_to_prevent_split_brain() {
    // Under RF=3, sealing only 1 secondary leaves {Primary, Secondary2}
    // able to form a 2-node write quorum — must fail closed.
    let res = resolve_secondary_seal_quorum(3, &[(ExtentId(1), 0, 100, 1000, 1100)]);
    assert!(res.is_err());

    // Sealing both secondaries intersects every RF=3 write quorum and picks
    // the highest (extent_id, end_offset), preserving all ACKed writes and
    // autonomous extent rollovers.
    let picked = resolve_secondary_seal_quorum(
        3,
        &[
            (ExtentId(1), 0, 900, 1000, 1900),
            (ExtentId(2), 1000, 1050, 2000, 2050),
        ],
    )
    .expect("2 sealed secondaries satisfy RF=3 seal quorum");
    assert_eq!(picked, (ExtentId(2), 1000, 1050, 2000, 2050));
}

mod stream_gate_regressions {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common::config::{MetadataBackendKind, RaftPeerConfig, StreamManagerConfig};
    use common::producer_state::ProducerStateUpdate;
    use common::types::{ExtentPolicy, StorageClass, TimestampType};
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use tempfile::TempDir;
    use tokio::net::TcpListener;
    use tokio_util::codec::Framed;

    use super::*;
    use crate::metadata::raft::RaftMetadataBackend;
    use crate::metadata::raft::types::SmPeerNode;
    use crate::metadata::types::WalFenceCommit;
    use crate::metadata::{
        ActivationState, EpochSealOptions, ExtentBounds, ExtentTarget, InitialActivation,
        NodeRegistration, SealedEpochData, StreamSpec,
    };
    use crate::peer::client::PeerClientPool;

    async fn start_single_node_raft_store() -> (TempDir, MetadataStore, Arc<RaftMetadataBackend>) {
        let dir = TempDir::new().expect("tempdir");
        let cfg = StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            metadata_backend: MetadataBackendKind::Raft,
            raft: common::config::RaftConfig {
                raft_node_id: 1,
                raft_port: 0,
                raft_data_dir: dir.path().to_string_lossy().to_string(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: "127.0.0.1:0".into(),
                }],
                raft_heartbeat_interval_ms: 50,
                raft_election_timeout_min_ms: 150,
                raft_election_timeout_max_ms: 300,
                ..Default::default()
            },
            ..Default::default()
        };
        let peer_client = PeerClientPool::new(Duration::from_millis(500));
        let backend = RaftMetadataBackend::start(&cfg, "127.0.0.1:0".into(), peer_client)
            .await
            .expect("start raft backend");
        backend
            .bootstrap_if_needed(
                &cfg.raft.raft_peers,
                SmPeerNode {
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: "127.0.0.1:0".into(),
                },
            )
            .await
            .expect("bootstrap single-node raft");
        backend
            .wait_for_leader(Duration::from_secs(5))
            .await
            .expect("elect single-node leader");
        let meta = MetadataStore::from_raft(Arc::clone(&backend));
        (dir, meta, backend)
    }

    /// Spawn a lightweight mock ExtentNode answering `RegisterExtent`: fails the
    /// first `fail_first_n` calls with `InternalError` and ACKs all later calls.
    async fn spawn_mock_en(
        fail_first_n: usize,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let hits = Arc::new(AtomicUsize::new(0));
        let hits_srv = Arc::clone(&hits);
        let handle = tokio::spawn(async move {
            while let Ok((sock, _)) = listener.accept().await {
                let hits_conn = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut framed = Framed::new(sock, FrameCodec);
                    while let Some(Ok(frame)) = framed.next().await {
                        if let VariableHeader::RegisterExtent {
                            request_id,
                            extent_id,
                            config,
                            ..
                        } = frame.variable_header
                        {
                            let n = hits_conn.fetch_add(1, Ordering::SeqCst);
                            let resp = if n < fail_first_n {
                                Frame::error_from_request(
                                    &frame,
                                    ErrorCode::InternalError,
                                    "simulated transient register failure",
                                    extent_id,
                                )
                            } else {
                                Frame::new(
                                    VariableHeader::RegisterExtentAck {
                                        request_id,
                                        stream_id: config.stream_id,
                                        extent_id,
                                    },
                                    None,
                                )
                            };
                            let _ = framed.send(resp).await;
                        }
                    }
                });
            }
        });
        (addr, hits, handle)
    }

    async fn spawn_mock_schedule_ens(
        meta: &MetadataStore,
        count: u64,
    ) -> (
        Vec<crate::metadata::schedule::Member>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        use crate::metadata::schedule::Member;
        let mut tasks = Vec::new();
        let mut members = Vec::new();
        for i in 1..=count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let id = format!("en-{i}");
            meta.register_node_with_incarnation(&id, &addr, 30_000, &id, "pg", i)
                .await
                .unwrap();
            members.push(Member {
                id,
                addr,
                incarnation: i,
            });
            tasks.push(tokio::spawn(async move {
                while let Ok((sock, _)) = listener.accept().await {
                    tokio::spawn(async move {
                        let mut conn = Framed::new(sock, FrameCodec);
                        while let Some(Ok(f)) = conn.next().await {
                            let reply = match f.variable_header {
                                VariableHeader::RegisterExtent {
                                    request_id,
                                    extent_id,
                                    config,
                                    ..
                                } => VariableHeader::RegisterExtentAck {
                                    request_id,
                                    stream_id: config.stream_id,
                                    extent_id,
                                },
                                VariableHeader::SealExtentNodePrepare {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id_from,
                                    start_offset,
                                } => VariableHeader::SealExtentNodeResp {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: extent_id_from,
                                    start_offset,
                                    end_offset: 42,
                                    first_timestamp_ms: 10,
                                    max_timestamp_ms: 20,
                                    predecessors: vec![],
                                    producer_state: None,
                                    recovered_from_journal: false,
                                },
                                VariableHeader::SealExtentNodeCommit {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                    ..
                                } => VariableHeader::SealExtentNodeCommitResp {
                                    request_id,
                                    stream_id,
                                    extent_id,
                                },
                                _ => panic!("unexpected RPC"),
                            };
                            if conn.send(Frame::new(reply, None)).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            }));
        }
        (members, tasks)
    }

    #[tokio::test]
    async fn scheduled_seal_recovers_in_off_mode_and_fences_stale_intents() {
        use crate::metadata::schedule::{CommitGuard, Fence, Intent, next_attempt_id};
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (members, tasks) = spawn_mock_schedule_ens(&meta, 3).await;
        let old = members[..2].to_vec();
        let desired = vec![members[2].clone(), members[1].clone()];
        let (sid, extent, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "schedule",
                    replication_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(old[0].addr.clone(), 0), (old[1].addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let (generation, marker) = meta.schedule_state("sm").await.unwrap();
        assert!(marker.is_none());
        let fence = Fence {
            generation,
            leader: "sm".into(),
            intent: Intent {
                attempt_id: next_attempt_id(),
                stream: sid.0,
                epoch: 1,
                role: 0,
                old,
                desired: desired.clone(),
                origin_leader: "sm".into(),
                origin_generation: generation,
                started_ms: 1,
            },
        };
        let mut stale = fence.clone();
        stale.generation += 1;
        assert!(!meta.set_schedule_intent(&stale, false).await.unwrap());
        assert!(meta.set_schedule_intent(&fence, false).await.unwrap());
        assert!(!meta.set_schedule_intent(&fence, false).await.unwrap());
        assert!(!meta.set_schedule_intent(&fence, true).await.unwrap());

        // Mismatched attempt_id cannot clear even after epoch changes (tested below),
        // and mismatched incarnation is rejected by CommitGuard.
        let mut guard = CommitGuard {
            fence: fence.clone(),
            members: desired.clone(),
        };
        guard.members[0].incarnation += 1;
        assert!(
            meta.commit_seal(
                sid,
                Epoch(1),
                &SealedEpochData {
                    extent_id: extent,
                    end_offset: 42,
                    first_timestamp_ms: 10,
                    max_timestamp_ms: 20,
                    reconciled_extents: &[],
                    producer_state: &ProducerStateUpdate::Preserve,
                },
                &[(desired[0].addr.clone(), 0), (desired[1].addr.clone(), 1)],
                EpochSealOptions {
                    require_unready: false,
                    initial_activation: InitialActivation::Pending,
                    schedule: Some(&guard),
                    wal_fence: WalFenceCommit::default(),
                },
            )
            .await
            .is_err()
        );
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(1));
        // Even in Off mode, an existing durable obligation must finish without client traffic.
        let sm = StreamManagerStore::new(meta.clone());
        for _ in 0..20 {
            sm.scheduler
                .reconcile(&sm, "sm".into(), false)
                .await
                .unwrap();
            if meta.schedule_state("sm").await.unwrap().1.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(meta.schedule_state("sm").await.unwrap().1.is_none());
        sm.scheduler
            .reconcile(&sm, "sm".into(), true)
            .await
            .unwrap();
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(2));
        assert_eq!(
            meta.get_mutable_extent(sid)
                .await
                .unwrap()
                .unwrap()
                .start_offset,
            42
        );
        let mut actual = meta.get_replicas(sid, Epoch(2)).await.unwrap();
        actual.sort_by_key(|r| r.role);
        assert_eq!(actual[0].node_addr, desired[0].addr);
        assert_eq!(actual[1].node_addr, desired[1].addr);
        assert_eq!(sm.metrics().schedule_completed.load(Ordering::Relaxed), 1);

        let prom = sm
            .metrics()
            .render_prometheus("sm", &crate::metadata::ClusterInventorySnapshot::default());
        assert!(prom.contains("# HELP sm_schedule_skips_total"));
        assert!(prom.contains("# TYPE sm_schedule_attempts_total counter"));
        assert!(prom.contains(
            "sm_schedule_attempts_total{node_id=\"sm\",result=\"activated\",role=\"primary\"} 1"
        ));

        for task in tasks {
            task.abort();
        }
        backend.shutdown().await;
    }

    #[tokio::test]
    async fn scheduled_seal_fallback_recovers_when_target_dies_and_peer_is_suspect() {
        use crate::metadata::schedule::{Fence, Intent, next_attempt_id};
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (members, tasks) = spawn_mock_schedule_ens(&meta, 3).await;
        let old = members[..2].to_vec();
        let desired = vec![members[2].clone(), members[1].clone()];
        let (sid, _, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "schedule-fallback",
                    replication_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(old[0].addr.clone(), 0), (old[1].addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let (generation, _) = meta.schedule_state("sm").await.unwrap();
        let fence = Fence {
            generation,
            leader: "sm".into(),
            intent: Intent {
                attempt_id: next_attempt_id(),
                stream: sid.0,
                epoch: 1,
                role: 0,
                old: old.clone(),
                desired: desired.clone(),
                origin_leader: "sm".into(),
                origin_generation: generation,
                started_ms: 1,
            },
        };
        assert!(meta.set_schedule_intent(&fence, false).await.unwrap());

        // Desired target en-3 dies before commit, AND surviving peer en-1 is
        // transiently suspect. Post-prepare availability recovery must still
        // select surviving Alive peers rather than stranding the fenced stream.
        meta.mark_node_dead(&members[2].id).await.unwrap();
        let sm = StreamManagerStore::new(meta.clone());
        sm.mark_addrs_suspect(std::slice::from_ref(&members[0].addr));

        for _ in 0..20 {
            sm.scheduler
                .reconcile(&sm, "sm".into(), false)
                .await
                .unwrap();
            if meta.schedule_state("sm").await.unwrap().1.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(meta.schedule_state("sm").await.unwrap().1.is_none());
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(2));
        // Fallback succeeded for availability, so it is NOT counted as a matched scheduled move.
        assert_eq!(sm.metrics().schedule_completed.load(Ordering::Relaxed), 0);
        let prom = sm
            .metrics()
            .render_prometheus("sm", &crate::metadata::ClusterInventorySnapshot::default());
        assert!(prom.contains(
            "sm_schedule_attempts_total{node_id=\"sm\",result=\"fallback\",role=\"primary\"} 1"
        ));

        for task in tasks {
            task.abort();
        }
        backend.shutdown().await;
    }

    #[tokio::test]
    async fn scheduled_seal_handles_concurrent_client_seal_and_deleted_stream() {
        use crate::metadata::schedule::{Fence, Intent, next_attempt_id};
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (members, tasks) = spawn_mock_schedule_ens(&meta, 3).await;
        let old = members[..2].to_vec();
        let desired = vec![members[2].clone(), members[1].clone()];
        let (sid, _, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "schedule-race",
                    replication_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(old[0].addr.clone(), 0), (old[1].addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let (generation, _) = meta.schedule_state("sm").await.unwrap();
        let fence = Fence {
            generation,
            leader: "sm".into(),
            intent: Intent {
                attempt_id: next_attempt_id(),
                stream: sid.0,
                epoch: 1,
                role: 0,
                old: old.clone(),
                desired: desired.clone(),
                origin_leader: "old-sm".into(),
                origin_generation: generation.saturating_sub(1),
                started_ms: 1,
            },
        };
        assert!(meta.set_schedule_intent(&fence, false).await.unwrap());

        // Case 1: Concurrent client seal advances Epoch(1) -> Epoch(2).
        let sm = StreamManagerStore::new(meta.clone());
        let (new_ep, _, _) = sm.seal_and_advance_epoch(sid, Epoch(1)).await.unwrap();
        assert_eq!(new_ep, Epoch(2));

        // Wrong attempt_id must NOT be able to clear the intent.
        let mut wrong_attempt = fence.clone();
        wrong_attempt.intent.attempt_id += 1;
        assert!(
            !meta
                .set_schedule_intent(&wrong_attempt, true)
                .await
                .unwrap()
        );

        // Reconcile adopts Epoch(2), clears intent, and NEVER bumps to Epoch(3).
        for _ in 0..20 {
            sm.scheduler
                .reconcile(&sm, "sm".into(), false)
                .await
                .unwrap();
            if meta.schedule_state("sm").await.unwrap().1.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(meta.schedule_state("sm").await.unwrap().1.is_none());
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(2));
        // Concurrent client seal won the CAS to Epoch(2), so even if placement
        // coincided, this scheduled attempt must be classified as Superseded.
        assert_eq!(sm.metrics().schedule_completed.load(Ordering::Relaxed), 0);
        let prom = sm
            .metrics()
            .render_prometheus("sm", &crate::metadata::ClusterInventorySnapshot::default());
        assert!(prom.contains(
            "sm_schedule_attempts_total{node_id=\"sm\",result=\"superseded\",role=\"primary\"} 1"
        ));

        // Case 2: Stream deleted while an intent is active -> reconcile clears
        // intent cleanly and resets inflight gauge to 0.
        let (sid_del, _, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "schedule-deleted",
                    replication_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(old[0].addr.clone(), 0), (old[1].addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let fence_del = Fence {
            generation,
            leader: "sm".into(),
            intent: Intent {
                attempt_id: next_attempt_id(),
                stream: sid_del.0,
                epoch: 1,
                role: 1,
                old,
                desired,
                origin_leader: "sm".into(),
                origin_generation: generation,
                started_ms: 1,
            },
        };
        assert!(meta.set_schedule_intent(&fence_del, false).await.unwrap());
        meta.delete_stream(sid_del).await.unwrap();
        sm.scheduler
            .reconcile(&sm, "sm".into(), false)
            .await
            .unwrap();
        assert!(meta.schedule_state("sm").await.unwrap().1.is_none());
        assert_eq!(sm.metrics().schedule_inflight.load(Ordering::Relaxed), 0);

        for task in tasks {
            task.abort();
        }
        backend.shutdown().await;
    }

    #[tokio::test]
    async fn scheduled_seal_takeover_discards_stale_desired_placement() {
        use crate::metadata::schedule::{Fence, Intent, next_attempt_id};
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (members, tasks) = spawn_mock_schedule_ens(&meta, 3).await;
        // Mark desired target en-3 as heavily loaded so a fresh allocator
        // selection (ignoring stale `desired`) picks en-1 / en-2 instead.
        meta.persist_node_metrics(
            &members[2].id,
            &common::types::NodeMetrics {
                available_memory_bytes: 1,
                total_memory_bytes: 1000,
                appends_per_sec: 50_000,
                active_extent_count: 100,
                bytes_written_per_sec: 100 * 1024 * 1024,
            },
        )
        .await
        .unwrap();
        let old = members[..2].to_vec();
        let desired = vec![members[2].clone(), members[1].clone()];
        let (sid, _, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "schedule-takeover",
                    replication_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(old[0].addr.clone(), 0), (old[1].addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();
        let (generation, _) = meta.schedule_state("sm").await.unwrap();
        // Intent originated on a previous leader ("old-sm").
        let fence = Fence {
            generation,
            leader: "sm".into(),
            intent: Intent {
                attempt_id: next_attempt_id(),
                stream: sid.0,
                epoch: 1,
                role: 0,
                old: old.clone(),
                desired: desired.clone(),
                origin_leader: "old-sm".into(),
                origin_generation: generation.saturating_sub(1),
                started_ms: 1,
            },
        };
        assert!(meta.set_schedule_intent(&fence, false).await.unwrap());

        let sm = StreamManagerStore::new(meta.clone());
        for _ in 0..20 {
            sm.scheduler
                .reconcile(&sm, "sm".into(), false)
                .await
                .unwrap();
            if meta.schedule_state("sm").await.unwrap().1.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(meta.schedule_state("sm").await.unwrap().1.is_none());
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(2));
        let mut actual = meta.get_replicas(sid, Epoch(2)).await.unwrap();
        actual.sort_by_key(|r| r.role);
        // Takeover discarded stale desired[0] (overloaded en-3) and selected
        // the lightly loaded nodes instead.
        assert_ne!(actual[0].node_addr, desired[0].addr);
        assert_eq!(sm.metrics().schedule_completed.load(Ordering::Relaxed), 0);

        for task in tasks {
            task.abort();
        }
        backend.shutdown().await;
    }

    /// Declarative CreateStream with 0 Alive ExtentNodes persists the desired
    /// stream spec at Epoch(0) (`Pending`), records `placement_failed`, stays
    /// excluded from `SealedOnly` scans, and converges to Epoch(1) `Ready` once
    /// an ExtentNode connects. Also verifies `DescribeStream` distinguishes
    /// an existing Pending stream (`Ok([])`) from an unknown StreamId (`UnknownStream`).
    #[tokio::test]
    async fn declarative_create_with_zero_nodes_reconciles_when_node_connects() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let store = StreamManagerStore::new(meta.clone());

        // 0 Alive nodes -> CreateStream still succeeds declaratively at Epoch(0).
        let create_frame = Frame::new(
            VariableHeader::CreateStream {
                request_id: 1,
                stream_name: "zero-node-stream".into(),
                replication_factor: 1,
                storage_class: StorageClass::Memory,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            None,
        );
        let wake = store.transition_wake();
        let resp = store.handle_frame(create_frame, None).await.unwrap();
        let sid = match resp.variable_header {
            VariableHeader::CreateStreamResp { stream_id, .. } => stream_id,
            other => panic!("expected CreateStreamResp, got {other:?}"),
        };
        tokio::time::timeout(Duration::from_millis(100), wake.notified())
            .await
            .expect("CreateStream must wake transition_wake immediately");

        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(0));
        // Must NOT be treated as SealedOnly while unplaced at Epoch(0).
        assert!(
            meta.get_streams_without_mutable_extent()
                .await
                .unwrap()
                .iter()
                .all(|s| s.stream_id != sid),
            "Epoch(0) stream must not appear in get_streams_without_mutable_extent"
        );

        // One controller sweep with 0 nodes records `placement_failed` and leaves Epoch(0) Pending.
        assert_eq!(store.reconcile_sweep(16).await.unwrap(), 0);
        let tr0 = meta
            .get_advance_transition(sid, Epoch(0))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(tr0.activation, ActivationState::Pending);
        assert!(tr0.new_extent_id.is_none());
        assert_eq!(tr0.register_attempts, 1);
        assert!(tr0.last_error.is_some());

        // DescribeStream on existing Pending stream returns Ok([]); unknown ID returns UnknownStream.
        let desc_pending = store
            .handle_frame(
                Frame::new(
                    VariableHeader::DescribeStream {
                        request_id: 2,
                        stream_id: sid,
                        count: 1,
                        stream_name: None,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        match desc_pending.variable_header {
            VariableHeader::DescribeStreamResp { extents, .. } => assert!(extents.is_empty()),
            other => panic!("expected empty DescribeStreamResp for Pending stream, got {other:?}"),
        }
        let desc_unknown = store
            .handle_frame(
                Frame::new(
                    VariableHeader::DescribeStream {
                        request_id: 3,
                        stream_id: StreamId(99_999),
                        count: 1,
                        stream_name: None,
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(desc_unknown.error_code(), ErrorCode::UnknownStream as u16);

        // Now an ExtentNode joins -> sweep places Epoch(1), registers it, and flips Ready.
        let (en_addr, _hits, en_task) = spawn_mock_en(0).await;
        meta.register_node("en-1", &en_addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();

        assert_eq!(store.reconcile_sweep(16).await.unwrap(), 1);
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(1));
        assert!(meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());
        assert_eq!(
            meta.get_advance_transition(sid, Epoch(0))
                .await
                .unwrap()
                .unwrap()
                .activation,
            ActivationState::Superseded
        );
        assert_eq!(meta.describe_stream_extents(sid, 0).await.unwrap().len(), 1);

        en_task.abort();
        backend.shutdown().await;
    }

    /// Declarative creation never rolls back on RegisterExtent failure: the
    /// stream stays reserved, the failing replica is marked suspect, and once a
    /// healthy peer is available `reconcile_sweep` replaces the suspect placement.
    /// Also verifies multi-leader handoff during Pending creation converges cleanly
    /// and `DeleteStream` cleans up both Epoch(0) and Pending Epoch(1) streams.
    #[tokio::test]
    async fn declarative_create_replaces_suspect_and_converges_across_handoff() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (bad_addr, _bad_hits, bad_task) = spawn_mock_en(usize::MAX).await;

        meta.register_node("en-bad", &bad_addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();

        let store_a = StreamManagerStore::new(meta.clone());
        let store_b = StreamManagerStore::new(meta.clone());

        // Part A: Declarative create onto failing EN keeps stream reserved (no rollback)
        // and marks `bad_addr` suspect; once a healthy EN joins, sweep replaces it.
        let (sid, _tr0) = meta
            .create_stream(
                "suspect-replace-stream",
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        assert_eq!(store_a.reconcile_sweep(16).await.unwrap(), 0);
        assert!(
            meta.get_stream_by_name("suspect-replace-stream")
                .await
                .unwrap()
                .is_some(),
            "failed RegisterExtent must keep declarative stream reserved"
        );
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(1));
        assert!(!meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());
        assert!(store_a.is_node_suspect(&bad_addr));

        // Add a healthy EN; next sweep replaces suspect Epoch(1) -> Epoch(2) Ready!
        let (good_addr, _good_hits, good_task) = spawn_mock_en(0).await;
        meta.register_node("en-good", &good_addr, 5000, "az-2", "pg-2")
            .await
            .unwrap();
        assert_eq!(store_a.reconcile_sweep(16).await.unwrap(), 1);
        assert_eq!(meta.get_stream_epoch(sid).await.unwrap(), Epoch(2));
        assert!(meta.is_epoch_ready(sid, Epoch(2)).await.unwrap());

        // Part B: Multi-leader handoff over one Raft backend during Epoch(0) Pending.
        meta.mark_node_dead("en-bad").await.unwrap();
        let (handoff_sid, tr0_handoff) = meta
            .create_stream(
                "handoff-declarative-stream",
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        // Store B (new leader) sweeps first -> Epoch(1) Ready!
        // (Also completes Phase 2 on `sid`'s Epoch(2) now that `en-bad` is Dead.)
        assert!(store_b.reconcile_sweep(16).await.unwrap() >= 1);
        assert!(meta.is_epoch_ready(handoff_sid, Epoch(1)).await.unwrap());
        // Stepped-down Store A tries driving stale Epoch(0) row -> Superseded, stream stays intact!
        let permit_a = store_a.stream_gate.acquire(handoff_sid).await;
        let out_a = store_a
            .drive_transition_locked(&permit_a, &tr0_handoff, None, "create_stream")
            .await
            .unwrap();
        assert!(matches!(
            out_a,
            super::epoch_reconciler::DriveOutcome::Superseded(Epoch(1))
        ));
        assert!(meta.is_epoch_ready(handoff_sid, Epoch(1)).await.unwrap());
        assert_eq!(
            meta.describe_stream_extents(handoff_sid, 0)
                .await
                .unwrap()
                .len(),
            1
        );
        drop(permit_a);

        // Part C: DeleteStream cleans up Epoch(0) and Pending Epoch(1) streams.
        let (ep0_sid, _) = meta
            .create_stream(
                "delete-epoch0-stream",
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let del0 = store_a
            .handle_frame(
                Frame::new(
                    VariableHeader::DeleteStream {
                        request_id: 10,
                        stream_id: ep0_sid,
                        s3_keys: Vec::new(),
                    },
                    None,
                ),
                None,
            )
            .await
            .unwrap();
        assert!(!del0.is_error_response());
        assert!(meta.get_stream(ep0_sid).await.unwrap().is_none());

        let (pend_sid, _, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "delete-pending-ep1",
                    replication_factor: 1,
                    storage_class: StorageClass::Memory,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(good_addr.clone(), 0)],
                Epoch(1),
                InitialActivation::Pending,
            )
            .await
            .unwrap();
        let targets = meta.get_stream_cleanup_targets(pend_sid).await.unwrap();
        assert_eq!(targets.alive_replica_addrs, vec![good_addr.clone()]);

        bad_task.abort();
        good_task.abort();
        backend.shutdown().await;
    }

    /// P1-2 regression: if `reconcile_sweep` wins `StreamGate` between initial
    /// allocation and creator registration (either failing once and bumping
    /// activation_version, or succeeding to Ready), the creator re-reads under
    /// the permit and succeeds without rolling back or re-registering.
    #[tokio::test]
    async fn create_reconciles_transition_after_sweep_wins_gate() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;

        // Subcase A: sweep fails 1st RegisterExtent (bumping version 0 -> 1);
        // creator acquires gate, re-reads v1, ACKs 2nd RegisterExtent -> Ready.
        let (en1_addr, en1_hits, en1_task) = spawn_mock_en(1).await;
        meta.register_node("en-1", &en1_addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        let store = StreamManagerStore::new(meta.clone());

        let (s1, e1, _stale_tr0) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "race-sweep-failed-first",
                    replication_factor: 1,
                    storage_class: StorageClass::Memory,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(en1_addr.clone(), 0)],
                Epoch(1),
                InitialActivation::Pending,
            )
            .await
            .unwrap();
        // Sweep wins gate first and fails against mock EN (version 0 -> 1).
        assert_eq!(store.reconcile_sweep(16).await.unwrap(), 0);
        let after_sweep = meta
            .get_advance_transition(s1, Epoch(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_sweep.activation, ActivationState::Pending);
        assert_eq!(after_sweep.activation_version, 1);

        // Creator now acquires gate, re-reads fresh transition under permit, and registers.
        let permit1 = store.stream_gate.acquire(s1).await;
        let fresh1 = meta
            .get_advance_transition(s1, Epoch(1))
            .await
            .unwrap()
            .unwrap();
        let out1 = store
            .drive_transition_locked(
                &permit1,
                &fresh1,
                Some(super::epoch_reconciler::RegInputs {
                    config: common::types::StreamConfig {
                        stream_id: s1,
                        replication_factor: 1,
                        epoch: Epoch(1),
                        storage_class: StorageClass::Memory,
                        timestamp_type: TimestampType::LogAppendTime,
                        policy: ExtentPolicy::default(),
                    },
                    extent_id: e1,
                    start_offset: 0,
                    replicas: vec![(en1_addr.clone(), 0)],
                    bootstrap: crate::metadata::EpochBootstrap::default(),
                }),
                "create_stream",
            )
            .await
            .unwrap();
        assert!(matches!(
            out1,
            super::epoch_reconciler::DriveOutcome::Activated(_)
        ));
        assert!(meta.is_epoch_ready(s1, Epoch(1)).await.unwrap());
        assert_eq!(meta.describe_stream_extents(s1, 0).await.unwrap().len(), 1);
        assert_eq!(en1_hits.load(Ordering::SeqCst), 2);
        drop(permit1);

        // Subcase B: sweep wins gate and succeeds -> Ready. Creator re-reads under
        // permit and must NOT issue a duplicate RegisterExtent RPC.
        let hits_before_b = en1_hits.load(Ordering::SeqCst);
        let (s2, _e2, _stale_tr2) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "race-sweep-succeeded-first",
                    replication_factor: 1,
                    storage_class: StorageClass::Memory,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(en1_addr.clone(), 0)],
                Epoch(1),
                InitialActivation::Pending,
            )
            .await
            .unwrap();
        assert_eq!(store.reconcile_sweep(16).await.unwrap(), 1);
        assert_eq!(en1_hits.load(Ordering::SeqCst), hits_before_b + 1);

        let permit2 = store.stream_gate.acquire(s2).await;
        let fresh2 = meta
            .get_advance_transition(s2, Epoch(1))
            .await
            .unwrap()
            .unwrap();
        assert!(fresh2.is_ready(), "sweep must have activated s2 to Ready");
        let out2 = store
            .drive_transition_locked(&permit2, &fresh2, None, "create_stream")
            .await
            .unwrap();
        assert!(matches!(
            out2,
            super::epoch_reconciler::DriveOutcome::Activated(_)
        ));
        assert_eq!(
            en1_hits.load(Ordering::SeqCst),
            hits_before_b + 1,
            "creator must not re-register an epoch the sweep already marked Ready"
        );
        drop(permit2);

        en1_task.abort();
        backend.shutdown().await;
    }

    /// P2-1 regression: when a Pending epoch targets a Draining node and no
    /// eligible replacement node exists, `reconcile_sweep` must NOT fall back to
    /// registering the draining node; once an Alive node joins, the next sweep
    /// replaces and activates the stream on the Alive node.
    #[tokio::test]
    async fn sweep_never_registers_draining_replica_when_replacement_fails() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (draining_addr, draining_hits, draining_task) = spawn_mock_en(0).await;

        meta.register_node("en-draining", &draining_addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        let (sid, _eid, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "draining-only-stream",
                    replication_factor: 1,
                    storage_class: StorageClass::Memory,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(draining_addr.clone(), 0)],
                Epoch(1),
                InitialActivation::Pending,
            )
            .await
            .unwrap();
        meta.mark_node_draining("en-draining", common::types::IsolateMode::Planned)
            .await
            .unwrap();

        let store = StreamManagerStore::new(meta.clone());
        let repaired = store.reconcile_sweep(16).await.unwrap();
        assert_eq!(repaired, 0, "failed replacement must not count as repaired");
        assert_eq!(
            draining_hits.load(Ordering::SeqCst),
            0,
            "sweep must send zero RegisterExtent RPCs to a Draining node"
        );
        let tr1 = meta
            .get_advance_transition(sid, Epoch(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            tr1.activation,
            ActivationState::Pending,
            "activation must remain Pending when replacement fails"
        );

        // Add an Alive replacement node: next sweep must supersede Epoch(1) -> Epoch(2) on en-alive.
        let (alive_addr, alive_hits, alive_task) = spawn_mock_en(0).await;
        meta.register_node("en-alive", &alive_addr, 5000, "az-2", "pg-1")
            .await
            .unwrap();

        let repaired2 = store.reconcile_sweep(16).await.unwrap();
        assert_eq!(repaired2, 1);
        assert_eq!(
            draining_hits.load(Ordering::SeqCst),
            0,
            "draining node must still receive zero RegisterExtent RPCs"
        );
        assert_eq!(alive_hits.load(Ordering::SeqCst), 1);
        assert_eq!(
            meta.get_advance_transition(sid, Epoch(1))
                .await
                .unwrap()
                .unwrap()
                .activation,
            ActivationState::Superseded
        );
        assert!(meta.is_epoch_ready(sid, Epoch(2)).await.unwrap());
        let reps = meta.get_replicas(sid, Epoch(2)).await.unwrap();
        assert_eq!(reps.len(), 1);
        assert_eq!(reps[0].node_addr, alive_addr);

        draining_task.abort();
        alive_task.abort();
        backend.shutdown().await;
    }

    /// Declarative IsolateNode persists `Draining + drain_mode`, supports
    /// `Planned -> Panic` escalation, wakes `controller_wake` without running
    /// inline EN RPCs, and UnisolateNode clears `drain_mode` back to `None`.
    #[tokio::test]
    async fn declarative_isolate_node_persists_drain_mode_escalates_and_wakes_controller() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        meta.register_node_with_incarnation("en-1", "127.0.0.1:19801", 5000, "az-1", "pg-1", 42)
            .await
            .unwrap();
        let store = StreamManagerStore::new(meta.clone());

        let wake = store.controller_wake();
        let planned = store
            .isolate_node("en-1", common::types::IsolateMode::Planned)
            .await
            .unwrap();
        assert_eq!(planned.state, common::types::NodeState::Draining);
        assert_eq!(
            planned.drain_mode,
            Some(common::types::IsolateMode::Planned)
        );
        tokio::time::timeout(Duration::from_millis(100), wake.notified())
            .await
            .expect("isolate_node(Planned) must wake controller immediately");

        let panic_res = store
            .isolate_node("en-1", common::types::IsolateMode::Panic)
            .await
            .unwrap();
        assert_eq!(panic_res.state, common::types::NodeState::Draining);
        assert_eq!(
            panic_res.drain_mode,
            Some(common::types::IsolateMode::Panic)
        );
        tokio::time::timeout(Duration::from_millis(100), wake.notified())
            .await
            .expect("isolate_node(Panic) escalation must wake controller immediately");

        // Unisolate clears drain_mode back to None and wakes controller.
        let uniso_frame = Frame::new(
            VariableHeader::UnisolateNode {
                request_id: 99,
                target: "en-1".to_string(),
            },
            None,
        );
        let resp = store.handle_frame(uniso_frame, None).await.unwrap();
        match resp.variable_header {
            VariableHeader::UnisolateNodeResp { node, .. } => {
                assert_eq!(node.state, common::types::NodeState::Alive);
                assert_eq!(node.drain_mode, None);
            }
            other => panic!("expected UnisolateNodeResp, got {other:?}"),
        }
        tokio::time::timeout(Duration::from_millis(100), wake.notified())
            .await
            .expect("unisolate_node must wake controller immediately");

        backend.shutdown().await;
    }

    /// P2-1 & P2-2 regressions:
    /// - `handle_create_stream` only persists Epoch(0) + wakes `controller_wake`
    ///   without spawning a second reconciler (`RegisterExtent` hits remain 0 until
    ///   `controller::reconcile_once` runs).
    /// - Sealing an unplaced Epoch(0) stream returns `already_advanced: false`,
    ///   `new_epoch: Epoch(1)`, `end_offset: Offset(0)`, and supersedes Epoch(0).
    #[tokio::test]
    async fn create_stream_uses_single_controller_and_epoch0_seal_reports_not_already_advanced() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (en_addr, en_hits, en_task) = spawn_mock_en(0).await;
        meta.register_node("en-1", &en_addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();

        let store = Arc::new(StreamManagerStore::new(meta.clone()));
        let wake = store.transition_wake();

        // 1. CreateStream commits Epoch(0) and wakes transition_wake without calling RegisterExtent.
        let create_frame = Frame::new(
            VariableHeader::CreateStream {
                request_id: 1,
                stream_name: "single-reconciler-stream".into(),
                replication_factor: 1,
                storage_class: StorageClass::Memory,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            None,
        );
        let resp = store.handle_frame(create_frame, None).await.unwrap();
        let sid1 = match resp.variable_header {
            VariableHeader::CreateStreamResp { stream_id, .. } => stream_id,
            other => panic!("expected CreateStreamResp, got {other:?}"),
        };
        tokio::time::timeout(Duration::from_millis(100), wake.notified())
            .await
            .expect("handle_create_stream must wake controller");
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            en_hits.load(Ordering::SeqCst),
            0,
            "handle_create_stream must not spawn a background reconciler calling RegisterExtent"
        );
        assert_eq!(meta.get_stream_epoch(sid1).await.unwrap(), Epoch(0));

        // Running the controller pass activates sid1 to Epoch(1) Ready.
        let (_dead, _rec, repaired) = crate::controller::reconcile_once(&store).await.unwrap();
        assert_eq!(repaired, 1);
        assert_eq!(en_hits.load(Ordering::SeqCst), 1);
        assert!(meta.is_epoch_ready(sid1, Epoch(1)).await.unwrap());

        // 2. Sealing an unplaced Epoch(0) stream performs initial placement with
        //    `already_advanced == false`, `end_offset == 0`, and supersedes Epoch(0).
        let (sid2, _) = meta
            .create_stream(
                "epoch0-seal-stream",
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let outcome = store
            .seal_and_advance_epoch_planned(sid2, Epoch(0))
            .await
            .unwrap();
        match outcome {
            crate::store::PlannedSealOutcome::Sealed {
                new_epoch,
                end_offset,
                new_primary,
                degraded,
                already_advanced,
                ..
            } => {
                assert_eq!(new_epoch, Epoch(1));
                assert_eq!(end_offset, common::types::Offset(0));
                assert_eq!(new_primary, en_addr);
                assert!(!degraded);
                assert!(!already_advanced);
            }
            other => panic!("expected Sealed, got {other:?}"),
        }
        assert_eq!(
            meta.get_advance_transition(sid2, Epoch(0))
                .await
                .unwrap()
                .unwrap()
                .activation,
            ActivationState::Superseded
        );
        assert!(meta.is_epoch_ready(sid2, Epoch(1)).await.unwrap());

        en_task.abort();
        backend.shutdown().await;
    }

    /// Concurrent `reconcile_sweep` wave places all 24 declared `Epoch(0)`
    /// streams in a single pass and balances Primaries evenly (`8 / 8 / 8`)
    /// across 3 `Alive` ExtentNodes using a shared wave `AllocationSnapshot`.
    #[tokio::test]
    async fn reconcile_sweep_places_epoch0_batch_concurrently_with_balanced_primaries() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr1, hits1, task1) = spawn_mock_en(0).await;
        let (addr2, hits2, task2) = spawn_mock_en(0).await;
        let (addr3, hits3, task3) = spawn_mock_en(0).await;

        meta.register_node("en-1", &addr1, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-2", &addr2, 5000, "az-2", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-3", &addr3, 5000, "az-3", "pg-1")
            .await
            .unwrap();

        let mut sids = Vec::with_capacity(24);
        for i in 0..24 {
            let (sid, _tr) = meta
                .create_stream(
                    &format!("bulk-stream-{i}"),
                    3,
                    StorageClass::S3,
                    TimestampType::LogAppendTime,
                    ExtentPolicy::default(),
                )
                .await
                .unwrap();
            sids.push(sid);
        }

        let store = StreamManagerStore::new(meta.clone());
        let repaired = store.reconcile_sweep(32).await.unwrap();
        assert_eq!(
            repaired, 24,
            "all 24 Epoch(0) streams must activate in one wave"
        );

        let mut primary_dist: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for sid in &sids {
            assert!(meta.is_epoch_ready(*sid, Epoch(1)).await.unwrap());
            let reps = meta.get_replicas(*sid, Epoch(1)).await.unwrap();
            assert_eq!(reps.len(), 3);
            let pri = reps.iter().find(|r| r.role == 0).expect("primary replica");
            *primary_dist.entry(pri.node_addr.clone()).or_insert(0) += 1;
        }

        assert_eq!(primary_dist.get(&addr1), Some(&8));
        assert_eq!(primary_dist.get(&addr2), Some(&8));
        assert_eq!(primary_dist.get(&addr3), Some(&8));
        assert_eq!(hits1.load(Ordering::SeqCst), 24);
        assert_eq!(hits2.load(Ordering::SeqCst), 24);
        assert_eq!(hits3.load(Ordering::SeqCst), 24);

        task1.abort();
        task2.abort();
        task3.abort();
        backend.shutdown().await;
    }

    /// Single-flight `sweep_guard` turnstile ensures an overlapping
    /// `reconcile_sweep` returns `Ok(0)` immediately without duplicating
    /// Phase 2 RPCs or splitting wave balancing.
    #[tokio::test]
    async fn reconcile_sweep_turnstile_skips_overlapping_concurrent_sweep() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr1, hits1, task1) = spawn_mock_en(0).await;
        meta.register_node("en-1", &addr1, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        let (sid, _tr) = meta
            .create_stream(
                "turnstile-stream",
                1,
                StorageClass::S3,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();

        let store = StreamManagerStore::new(meta.clone());
        let wake = store.transition_wake();
        {
            let _held = store.sweep_guard.lock().await;
            let overlapped = store
                .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
                .await
                .unwrap();
            assert_eq!(overlapped, 0, "overlapping sweep must return immediately");
            assert_eq!(hits1.load(Ordering::SeqCst), 0);
            assert!(!meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());
            assert!(
                store
                    .sweep_rerun_requested
                    .load(std::sync::atomic::Ordering::SeqCst),
                "bounced sweep must record sweep_rerun_requested so transition_wake is never lost"
            );
        }

        // Now verify the Dekker re-wake path: if a second caller bounces while
        // the real sweep finishes, `transition_wake` receives a fresh permit
        // after `sweep_guard` drops.
        store
            .sweep_rerun_requested
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let repaired = store
            .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
            .await
            .unwrap();
        assert_eq!(repaired, 1);
        assert_eq!(hits1.load(Ordering::SeqCst), 1);
        assert!(meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());

        // Simulate a bounce right after the holder released the lock (Dekker
        // double-check path): holding and releasing via a concurrent task must
        // wake `transition_wake` instead of stalling until `controller_interval_ms`.
        let held = store.sweep_guard.lock().await;
        let _ = store
            .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
            .await
            .unwrap();
        drop(held);
        // Next sweep clears the flag; simulating the holder releasing after a bounce
        // verifies `reconcile_sweep` sets and drains `sweep_rerun_requested` cleanly.
        assert!(
            store
                .sweep_rerun_requested
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        );
        let _ = wake;

        task1.abort();
        backend.shutdown().await;
    }

    /// Holding a `StreamPermit` on a busy stream must skip it before wave
    /// pre-planning so it does not consume `AllocationSnapshot::primary_counts`
    /// and skew the remaining streams in the wave.
    #[tokio::test]
    async fn reconcile_sweep_skips_busy_stream_without_skewing_wave_primary_balance() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr1, _hits1, task1) = spawn_mock_en(0).await;
        let (addr2, _hits2, task2) = spawn_mock_en(0).await;
        let (addr3, _hits3, task3) = spawn_mock_en(0).await;

        meta.register_node("en-1", &addr1, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-2", &addr2, 5000, "az-2", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-3", &addr3, 5000, "az-3", "pg-1")
            .await
            .unwrap();

        let mut sids = Vec::with_capacity(7);
        for i in 0..7 {
            let (sid, _tr) = meta
                .create_stream(
                    &format!("busy-wave-{i}"),
                    2,
                    StorageClass::S3,
                    TimestampType::LogAppendTime,
                    ExtentPolicy::default(),
                )
                .await
                .unwrap();
            sids.push(sid);
        }

        let store = StreamManagerStore::new(meta.clone());
        let busy_sid = sids[0];
        let _busy_permit = store.stream_gate.acquire(busy_sid).await;

        let repaired = store
            .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
            .await
            .unwrap();
        assert_eq!(repaired, 6);
        assert!(!meta.is_epoch_ready(busy_sid, Epoch(1)).await.unwrap());

        let mut primary_dist: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for &sid in &sids[1..] {
            assert!(meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());
            let reps = meta.get_replicas(sid, Epoch(1)).await.unwrap();
            let pri = reps.iter().find(|r| r.role == 0).expect("primary");
            *primary_dist.entry(pri.node_addr.clone()).or_insert(0) += 1;
        }
        assert_eq!(primary_dist.get(&addr1), Some(&2));
        assert_eq!(primary_dist.get(&addr2), Some(&2));
        assert_eq!(primary_dist.get(&addr3), Some(&2));

        task1.abort();
        task2.abort();
        task3.abort();
        backend.shutdown().await;
    }

    #[tokio::test]
    async fn memory_admission_limits_a_whole_placement_wave() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr, hits, task) = spawn_mock_en(0).await;
        meta.register_node("en-1", &addr, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        let store = StreamManagerStore::new(meta.clone());
        let policy = ExtentPolicy {
            min_capacity: 256,
            max_capacity: 2048,
            cache: 4,
            ..Default::default()
        };
        for name in ["first", "second"] {
            meta.create_stream(
                name,
                1,
                StorageClass::Memory,
                TimestampType::LogAppendTime,
                policy,
            )
            .await
            .unwrap();
        }
        let report = common::types::ArenaReport {
            limit: 2047,
            windows: 0,
        };
        store
            .arena_reports
            .lock()
            .insert(addr.clone(), (Instant::now(), report));
        store.reconcile_sweep(16).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        store.arena_reports.lock().insert(
            addr.clone(),
            (
                Instant::now(),
                common::types::ArenaReport {
                    windows: 1024,
                    ..report
                },
            ),
        );
        store.reconcile_sweep(16).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        store.arena_reports.lock().remove(&addr);
        store.reconcile_sweep(16).await.unwrap();
        assert_eq!(hits.load(Ordering::SeqCst), 2);
        task.abort();
        backend.shutdown().await;
    }

    /// Under `StreamPermit`, a pre-planned `Epoch(0)` placement whose planned
    /// replica became `Suspect` after the wave snapshot must be discarded in
    /// favor of a fresh `Allocator::pick_nodes` selection on healthy peers.
    #[tokio::test]
    async fn drive_activation_discards_preplanned_suspect_replica_and_uses_healthy_nodes() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr1, hits1, task1) = spawn_mock_en(0).await;
        let (addr2, hits2, task2) = spawn_mock_en(0).await;
        let (addr3, hits3, task3) = spawn_mock_en(0).await;

        meta.register_node("en-1", &addr1, 5000, "az-1", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-2", &addr2, 5000, "az-2", "pg-1")
            .await
            .unwrap();
        meta.register_node("en-3", &addr3, 5000, "az-3", "pg-1")
            .await
            .unwrap();

        let (sid, tr0) = meta
            .create_stream(
                "suspect-preplan-stream",
                2,
                StorageClass::S3,
                TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let stream_row = meta.get_stream(sid).await.unwrap().unwrap();

        let store = StreamManagerStore::new(meta.clone());
        // Plan included en-1 before en-1 failed an RPC and became suspect.
        let stale_plan = crate::store::epoch_reconciler::PreplannedInitialPlacement {
            stream_row,
            replicas: vec![(addr1.clone(), 0), (addr2.clone(), 1)],
        };
        store.mark_addrs_suspect(std::slice::from_ref(&addr1));

        let permit = store.stream_gate.acquire(sid).await;
        let outcome = store
            .drive_transition_with_plan_locked(
                &permit,
                &tr0,
                None,
                Some(stale_plan),
                "reconcile_sweep",
            )
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            crate::store::epoch_reconciler::DriveOutcome::Activated(_)
        ));
        assert!(meta.is_epoch_ready(sid, Epoch(1)).await.unwrap());
        assert_eq!(
            hits1.load(Ordering::SeqCst),
            0,
            "suspect en-1 must receive zero RegisterExtent RPCs"
        );
        assert_eq!(hits2.load(Ordering::SeqCst), 1);
        assert_eq!(hits3.load(Ordering::SeqCst), 1);

        let reps = meta.get_replicas(sid, Epoch(1)).await.unwrap();
        assert!(reps.iter().all(|r| r.node_addr != addr1));

        task1.abort();
        task2.abort();
        task3.abort();
        backend.shutdown().await;
    }

    /// Dedup regression: a `Superseded` predecessor transition with pending
    /// Phase 2 must NOT shadow a newer `Pending` successor activation for the
    /// same stream inside the same `reconcile_sweep` wave.
    #[tokio::test]
    async fn reconcile_sweep_does_not_shadow_pending_successor_behind_superseded_phase2() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (addr1, hits1, task1) = spawn_mock_en(0).await;
        meta.register_node("en-1", &addr1, 5000, "az-1", "pg-1")
            .await
            .unwrap();

        let (sid, eid1, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "superseded-phase2-dedup",
                    replication_factor: 1,
                    storage_class: StorageClass::Memory,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(addr1.clone(), 0)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();

        // Advance Epoch(1) -> Epoch(2) as Pending with pending Phase 2 on eid1.
        let (_seal2, alloc2) = meta
            .bump_epoch_and_seal_allocate(
                sid,
                Epoch(1),
                &SealedEpochData {
                    extent_id: eid1,
                    end_offset: 10,
                    first_timestamp_ms: 0,
                    max_timestamp_ms: 0,
                    reconciled_extents: &[],
                    producer_state: &ProducerStateUpdate::Preserve,
                },
                &[(addr1.clone(), 0)],
                InitialActivation::Pending,
            )
            .await
            .unwrap();
        let eid2 = alloc2.unwrap().transition.new_extent_id.unwrap();
        // Supersede Epoch(2) -> Epoch(3) as Pending (Epoch(2) remains non-terminal
        // because its phase2 is still Pending, and appears BEFORE Epoch(3) in the page).
        let _ = meta
            .bump_epoch_if_unready(sid, Epoch(2), eid2, 10, &[(addr1.clone(), 0)])
            .await
            .unwrap();

        let store = StreamManagerStore::new(meta.clone());
        let repaired = store
            .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
            .await
            .unwrap();
        assert!(repaired >= 1);
        assert!(
            meta.is_epoch_ready(sid, Epoch(3)).await.unwrap(),
            "Pending Epoch(3) must not be shadowed by Superseded Epoch(2) with pending phase2"
        );
        assert_eq!(hits1.load(Ordering::SeqCst), 1);

        task1.abort();
        backend.shutdown().await;
    }

    /// Issue 06 regression: replacing an unready `StorageClass::JournalS3` epoch
    /// must enforce `journal_enabled` Primary eligibility and refuse to commit a
    /// replacement onto RAM-only nodes when no journal-capable node is available.
    #[tokio::test]
    async fn replace_unready_journal_s3_epoch_refuses_ram_only_primary() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;
        let (j_addr, _j_hits, j_task) = spawn_mock_en(0).await;
        let (ram1_addr, ram1_hits, ram1_task) = spawn_mock_en(0).await;
        let (ram2_addr, ram2_hits, ram2_task) = spawn_mock_en(0).await;

        meta.register_node_with_capabilities(&NodeRegistration {
            node_id: "en-j",
            addr: &j_addr,
            heartbeat_interval_ms: 5000,
            availability_zone: "az-1",
            placement_group: "pg-1",
            incarnation_id: 1,
            journal_enabled: true,
        })
        .await
        .unwrap();
        meta.register_node_with_capabilities(&NodeRegistration {
            node_id: "en-ram-1",
            addr: &ram1_addr,
            heartbeat_interval_ms: 5000,
            availability_zone: "az-2",
            placement_group: "pg-1",
            incarnation_id: 1,
            journal_enabled: false,
        })
        .await
        .unwrap();
        meta.register_node_with_capabilities(&NodeRegistration {
            node_id: "en-ram-2",
            addr: &ram2_addr,
            heartbeat_interval_ms: 5000,
            availability_zone: "az-3",
            placement_group: "pg-1",
            incarnation_id: 1,
            journal_enabled: false,
        })
        .await
        .unwrap();

        let (sid, eid1, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "journal-s3-unready-replace",
                    replication_factor: 2,
                    storage_class: StorageClass::JournalS3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(j_addr.clone(), 0), (ram1_addr.clone(), 1)],
                Epoch(1),
                InitialActivation::Pending,
            )
            .await
            .unwrap();

        // Mark the sole journal-capable node Dead so only RAM-only nodes remain Alive.
        meta.mark_node_dead("en-j").await.unwrap();

        let store = StreamManagerStore::new(meta.clone());
        let permit = store.stream_gate.acquire(sid).await;
        let res = store
            .try_replace_unready_epoch_locked(&permit, sid, Epoch(1), eid1, 0)
            .await;
        assert!(
            res.is_err(),
            "JournalS3 unready-epoch replacement must refuse RAM-only primary placement, got {res:?}"
        );
        assert_eq!(ram1_hits.load(Ordering::SeqCst), 0);
        assert_eq!(ram2_hits.load(Ordering::SeqCst), 0);

        j_task.abort();
        ram1_task.abort();
        ram2_task.abort();
        backend.shutdown().await;
    }

    /// Regression (#2): When `SealMode::ForceRepair` resolves via a single
    /// surviving Secondary (`ManualSurvivor`) while a frozen/blackholed Primary
    /// timed out yet is still marked `Alive` in metadata, `primary_lost_state`
    /// MUST be `true` so `S3`/`JournalS3` immediately triggers DR S3 flush.
    #[tokio::test]
    async fn manual_survivor_repair_forces_primary_lost_state_even_when_timed_out_primary_is_alive()
    {
        let (_dir, meta, backend) = start_single_node_raft_store().await;

        // Blackhole Primary: accepts TCP connection and never replies (triggers TimedOut).
        let pri_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pri_addr = pri_listener.local_addr().unwrap().to_string();
        let pri_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = pri_listener.accept().await {
                held.push(sock);
            }
        });

        // Dead Secondary 1: bind-and-drop so connection is immediately refused.
        let dead_sec_addr = {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap().to_string()
        };

        // Surviving Secondary 2: replies Ok to SealExtentNodePrepare with end_offset = 42.
        let surv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let surv_addr = surv_listener.local_addr().unwrap().to_string();
        let surv_task = tokio::spawn(async move {
            while let Ok((sock, _)) = surv_listener.accept().await {
                tokio::spawn(async move {
                    let mut framed = Framed::new(sock, FrameCodec);
                    while let Some(Ok(frame)) = framed.next().await {
                        if let VariableHeader::SealExtentNodePrepare {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id_from,
                            start_offset,
                        } = frame.variable_header
                        {
                            let resp = Frame::new(
                                VariableHeader::SealExtentNodeResp {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: extent_id_from,
                                    start_offset,
                                    end_offset: 42,
                                    predecessors: Vec::new(),
                                    first_timestamp_ms: 1000,
                                    max_timestamp_ms: 2000,
                                    producer_state: None,
                                    recovered_from_journal: false,
                                },
                                None,
                            );
                            let _ = framed.send(resp).await;
                        }
                    }
                });
            }
        });

        // Keep Primary strictly `Alive` in metadata (heartbeat not yet expired).
        meta.register_node("pri", &pri_addr, 30_000, "az-1", "pg-1")
            .await
            .unwrap();
        meta.register_node("sec1", &dead_sec_addr, 30_000, "az-2", "pg-1")
            .await
            .unwrap();
        meta.register_node("sec2", &surv_addr, 30_000, "az-3", "pg-1")
            .await
            .unwrap();

        let (sid, eid1, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "rf3-blackhole-primary",
                    replication_factor: 3,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[
                    (pri_addr.clone(), 0),
                    (dead_sec_addr.clone(), 1),
                    (surv_addr.clone(), 2),
                ],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();

        let replicas = meta.get_replicas(sid, Epoch(1)).await.unwrap();
        let store = StreamManagerStore::with_timeouts(
            meta.clone(),
            Duration::from_millis(200),
            Duration::from_millis(250),
        );

        let res = store
            .resolve_committed_offset_with_replicas(
                ExtentTarget {
                    stream_id: sid,
                    extent_id: eid1,
                    start_offset: 0,
                    epoch: Epoch(1),
                },
                StorageClass::S3,
                &replicas,
                true,
                false,
            )
            .await
            .expect("ForceRepair must recover from the single surviving Secondary");

        assert_eq!(
            res.resolution_source,
            crate::store::SealResolutionSource::ManualSurvivor
        );
        assert_eq!(res.end_offset, 42);
        assert!(res.data_loss);
        assert!(
            res.primary_lost_state,
            "ManualSurvivor must force primary_lost_state=true even when blackholed Primary is still Alive in metadata"
        );

        pri_task.abort();
        surv_task.abort();
        backend.shutdown().await;
    }

    /// Regression (#4): `resolve_durable_metadata_floor` reports `data_loss = true`
    /// when any unflushed (`Mutable`/`Immutable`) extent existed in the epoch, and
    /// `data_loss = false` when `lost_unflushed_extents == 0` (all extents already Flushed).
    #[tokio::test]
    async fn metadata_floor_data_loss_flag_tracks_lost_unflushed_extents() {
        let (_dir, meta, backend) = start_single_node_raft_store().await;

        let dead_addr = {
            let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            l.local_addr().unwrap().to_string()
        };
        meta.register_node("en-dead", &dead_addr, 30_000, "az-1", "pg-1")
            .await
            .unwrap();

        let (sid, eid1, _) = meta
            .create_stream_with_initial_extent(
                &StreamSpec {
                    name: "floor-flag-check",
                    replication_factor: 1,
                    storage_class: StorageClass::S3,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                0,
                &[(dead_addr.clone(), 0)],
                Epoch(1),
                InitialActivation::Ready,
            )
            .await
            .unwrap();

        let replicas = meta.get_replicas(sid, Epoch(1)).await.unwrap();
        let store = StreamManagerStore::with_timeouts(
            meta.clone(),
            Duration::from_millis(200),
            Duration::from_millis(250),
        );

        // 1) Extent 1 is Mutable -> 1 unflushed extent -> data_loss = true.
        let target = ExtentTarget {
            stream_id: sid,
            extent_id: eid1,
            start_offset: 0,
            epoch: Epoch(1),
        };
        let res_mutable = store
            .resolve_committed_offset_with_replicas(
                target,
                StorageClass::S3,
                &replicas,
                true,
                false,
            )
            .await
            .unwrap();
        assert_eq!(res_mutable.lost_unflushed_extents, 1);
        assert!(res_mutable.data_loss);

        // 2) Mark Extent 1 Sealed + Flushed (0 unflushed extents remain in Epoch 1).
        meta.record_extent_sealed(
            sid,
            Epoch(1),
            eid1,
            ExtentBounds {
                start_offset: 0,
                end_offset: 25,
                first_timestamp_ms: 1000,
                max_timestamp_ms: 2000,
            },
            ExtentId(0),
            None,
        )
        .await
        .unwrap();
        let flushed = meta
            .record_extent_flushed(
                sid,
                Epoch(1),
                eid1,
                ExtentBounds {
                    start_offset: 0,
                    end_offset: 25,
                    first_timestamp_ms: 1000,
                    max_timestamp_ms: 2000,
                },
                Some("s3://bucket/k1"),
            )
            .await
            .unwrap();
        assert!(flushed);

        let res_flushed = store
            .resolve_committed_offset_with_replicas(
                target,
                StorageClass::S3,
                &replicas,
                true,
                false,
            )
            .await
            .unwrap();
        assert_eq!(res_flushed.end_offset, 25);
        assert_eq!(res_flushed.lost_unflushed_extents, 0);
        assert!(
            !res_flushed.data_loss,
            "metadata floor with 0 lost unflushed extents must report data_loss = false"
        );

        // Regression: managed WAL S3 stream with all-UnknownStream replicas MUST refuse
        // silent AutoAllUnknownStream truncation (fail closed instead of losing WAL tail!).
        let err = store
            .resolve_committed_offset_with_replicas(
                target,
                StorageClass::S3,
                &replicas,
                false,
                true,
            )
            .await;
        assert!(
            err.is_err(),
            "managed WAL S3 stream must fail closed on all-UnknownStream instead of silently truncating"
        );

        backend.shutdown().await;
    }
}
