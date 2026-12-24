use std::sync::atomic::Ordering;

use common::types::{EntrySequence, ROLE_PRIMARY, TimestampType};
use journal::{JournalConfig, JournalEngine, JournalRecord, ReplayedBatch};

use super::*;

async fn register_journals3_primary(
    store: &ExtentNodeStore,
    stream_id: u32,
    extent_id: u32,
    epoch: u32,
    rf: u8,
    min_capacity: u32,
) {
    let mut cfg = test_config(stream_id, rf);
    cfg.epoch = Epoch(epoch);
    cfg.storage_class = StorageClass::JournalS3;
    cfg.policy.min_capacity = min_capacity;
    cfg.policy.max_capacity = min_capacity;
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(extent_id),
            role: ROLE_PRIMARY,
            start_offset: Offset(0),
            config: cfg,
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    let resp = store.handle_register_extent(reg).await;
    assert!(
        !resp.is_error_response(),
        "RegisterExtent failed: {}",
        resp.error_message()
    );
}

#[test]
fn default_journal_holds_a_maximum_kafka_batch_with_sequence() {
    let framed = 1_048_588 + common::types::ENTRY_HEADER_SIZE;
    let required =
        journal::BATCH_HEADER_SIZE + journal::JournalRecord::append_entries_encoded_len(framed, 1);
    assert!(JournalConfig::default().max_batch_bytes >= required);
}

#[tokio::test]
async fn journal_s3_group_and_whole_batch_rollover_gate_acks() {
    let unique = format!(
        "en-store-journal-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    // Force seal-only rollover: all but the cleaner and wrap reserve
    // are held, so no successor initializer can be admitted.
    register_journals3_primary(&store, 41, 1, 1, 1, 16 * 1024).await;
    let held = engine
        .reserve(
            4 * 1024 * 1024
                - journal::RING_DATA_OFFSET as usize
                - 64 * 1024
                - 2 * journal::BLOCK_SIZE
                - journal::BATCH_HEADER_SIZE,
            4096,
        )
        .unwrap();
    assert!(matches!(
        store.seal_and_create(StreamId(41), SealReason::ExtentFull),
        SealOutcome::SealedOnly { .. }
    ));
    let deferred = store.streams.pin().get(&StreamId(41)).cloned().unwrap();
    assert!(deferred.has_deferred_successor());
    assert!(deferred.mutable_extent_at_epoch(Epoch(1)).is_none());
    drop(held);
    store
        .try_resume_deferred_successors_after_flush(StreamId(41))
        .await;
    assert_eq!(
        deferred.mutable_extent_at_epoch(Epoch(1)),
        Some(ExtentId(2))
    );
    assert!(store.wait_init(StreamId(41), Epoch(1), ExtentId(2)).await);
    engine.flush_sync().unwrap();
    let previous_writes = engine.stats().writes_total.load(Ordering::Relaxed);
    assert!(previous_writes >= 2);

    // A complete six-entry batch fits a fresh 16 KiB extent, but not its current tail.
    register_journals3_primary(&store, 42, 1, 1, 1, 16 * 1024).await;

    // Concurrent retries must not emit another initializer.
    tokio::join!(
        register_journals3_primary(&store, 42, 1, 1, 1, 16 * 1024),
        register_journals3_primary(&store, 42, 1, 1, 1, 16 * 1024)
    );
    engine.flush_sync().unwrap();
    assert_eq!(
        engine.stats().writes_total.load(Ordering::Relaxed),
        previous_writes + 1
    );

    // 1. Multi-frame same-stream Append batch (`handle_append_batch_inner`) MUST
    //    journal all entries and gate ACKs via AckQueue -> JournalEngine.
    let (tx, mut rx) = mpsc::channel(32);
    let frames: Vec<Frame> = (1..=4u32)
        .map(|req_id| {
            Frame::new(
                VariableHeader::Append {
                    request_id: req_id,
                    stream_id: StreamId(42),
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: EntrySequence::NONE,
                },
                Some(Bytes::from(vec![b'a'; 512])),
            )
        })
        .collect();
    let inline_resps = store.handle_append_batch_inner(&frames, Some(&tx)).await;
    assert!(
        inline_resps.is_empty(),
        "RF=1 JournalS3 must defer ACK until journal RWF_DSYNC completes"
    );

    let mut acked = 0usize;
    for _ in 0..4 {
        let ack = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("timed out waiting for journaled AppendAck")
            .expect("channel closed");
        assert!(!ack.is_error_response(), "err: {}", ack.error_message());
        acked += 1;
    }
    assert_eq!(acked, 4);
    let writes_after_batch = engine.stats().writes_total.load(Ordering::Relaxed);
    assert!(
        writes_after_batch >= 2,
        "handle_append_batch_inner must emit InitExtent + AppendEntries (got {writes_after_batch})"
    );

    // 2. 6 × 2516 bytes will roll over after the 4 × 528 bytes above.
    let mut raw = Vec::new();
    for i in 0..6u32 {
        let payload = vec![b'b' + (i as u8); 2500];
        raw.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        raw.extend_from_slice(&0u64.to_be_bytes());
        raw.extend_from_slice(&1u32.to_be_bytes());
        raw.extend_from_slice(&payload);
    }
    let batch_frame = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 100,
            stream_id: StreamId(42),
            epoch: Epoch(1),
            entry_count: 6,
            sequences: Vec::new(),
        },
        Some(Bytes::from(raw)),
    );
    let immediate = store.handle_append(batch_frame, Some(&tx)).await;
    assert!(
        immediate.is_none(),
        "whole batch on RF=1 JournalS3 must gate ACK on journal durability"
    );
    let batch_ack = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out waiting for whole batch AppendBatchAck")
        .expect("channel closed");
    assert!(
        !batch_ack.is_error_response(),
        "whole batch failed: {}",
        batch_ack.error_message()
    );
    assert!(
        engine.stats().writes_total.load(Ordering::Relaxed) > writes_after_batch,
        "whole batch must submit journal records for rolled-over entries"
    );

    assert_eq!(batch_ack.extent_id(), ExtentId(2));
    let oversized = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 101,
            stream_id: StreamId(42),
            epoch: Epoch(1),
            entry_count: 2,
            sequences: vec![],
        },
        Some(pack_test_batch_entries(&[
            (&[0; 8192], 0, 1),
            (&[1; 8192], 0, 1),
        ])),
    );
    let rejected = store.handle_append(oversized, None).await.unwrap();
    assert_eq!(rejected.error_code(), ErrorCode::PayloadTooLarge as u16);
    let stream = store.streams.pin().get(&StreamId(42)).unwrap().clone();
    assert_eq!(stream.mutable_extent_at_epoch(Epoch(1)), Some(ExtentId(2)));
    assert_eq!(stream.max_offset(), Offset(10));

    // 3. QueryOffset on RF=1 JournalS3 returns durable HWM (10 = 4 + 6).
    let qo = store.handle_query_offset(Frame::new(
        VariableHeader::QueryOffset {
            request_id: 200,
            stream_id: StreamId(42),
            require_active_primary: true,
        },
        None,
    ));
    match qo.variable_header {
        VariableHeader::QueryOffsetResp { offset, .. } => assert_eq!(offset.0, 10),
        other => panic!("unexpected QueryOffsetResp: {other:?}"),
    }

    engine.shutdown();
    let _ = std::fs::remove_file(&jpath);
}

#[tokio::test]
async fn rf1_journal_s3_read_and_query_offset_hide_unjournaled_ram_entries() {
    let unique = format!(
        "en-store-read-gate-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    register_journals3_primary(&store, 77, 1, 1, 1, 64 * 1024).await;

    // Directly mutate active extent RAM without advancing AckQueue's journal_offset
    // (simulating the window after RAM write and before RWF_DSYNC CQE returns).
    let stream = store.streams.pin().get(&StreamId(77)).cloned().unwrap();
    stream.with_standalone_state(|state| {
        let _ = stream.try_append_active_with_state(state, b"unflushed-rec", 1, 1000);
    });
    assert_eq!(stream.max_offset(), Offset(1));

    // QueryOffset must return 0 (NOT 1) because journal durability has not advanced yet.
    let qo = store.handle_query_offset(Frame::new(
        VariableHeader::QueryOffset {
            request_id: 1,
            stream_id: StreamId(77),
            require_active_primary: true,
        },
        None,
    ));
    match qo.variable_header {
        VariableHeader::QueryOffsetResp { offset, .. } => {
            assert_eq!(
                offset.0, 0,
                "RF=1 JournalS3 QueryOffset must not expose un-journaled RAM appends"
            );
        }
        other => panic!("unexpected QueryOffsetResp: {other:?}"),
    }

    // Read must clamp at HWM = 0 and return 0 entries until on_journal_durable runs.
    let read_resp = store
        .handle_read(Frame::new(
            VariableHeader::Read {
                request_id: 2,
                stream_id: StreamId(77),
                extent_id: ExtentId(1),
                offset: Offset(0),
                max_entries: 10,
                s3_key: None,
                max_offset: 0,
                max_bytes: 0,
            },
            None,
        ))
        .await;
    match read_resp.variable_header {
        VariableHeader::ReadResp {
            entry_count,
            high_watermark,
            ..
        } => {
            assert_eq!(
                entry_count, 0,
                "un-journaled entry must be hidden from Read"
            );
            assert_eq!(high_watermark.0, 0);
        }
        other => panic!("unexpected ReadResp: {other:?}"),
    }

    // Once on_journal_durable advances to offset 0, QueryOffset and Read reveal it.
    let _ = stream.init_ack_queue(Epoch(1), 0, Duration::from_secs(5));
    store.on_journal_durable(StreamId(77), Epoch(1), ExtentId(1), 0);
    let qo2 = store.handle_query_offset(Frame::new(
        VariableHeader::QueryOffset {
            request_id: 3,
            stream_id: StreamId(77),
            require_active_primary: true,
        },
        None,
    ));
    match qo2.variable_header {
        VariableHeader::QueryOffsetResp { offset, .. } => assert_eq!(offset.0, 1),
        other => panic!("unexpected QueryOffsetResp: {other:?}"),
    }

    engine.shutdown();
    let _ = std::fs::remove_file(&jpath);
}

#[tokio::test]
async fn journal_replay_retries_when_first_describe_precedes_epoch_seal() {
    use common::types::{ExtentInfo, ExtentState};
    use futures_util::{SinkExt, StreamExt};
    use tokio_util::codec::Framed;

    let (flush_tx, mut flush_rx) = mpsc::channel(1);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);
    let store = Arc::new(store);
    let stream_id = StreamId(10);
    let epoch = Epoch(1);
    let extent_id = ExtentId(1);
    let recovered = store.apply_replayed_journal_batches(&[ReplayedBatch {
        batch_lsn: 0,
        end_lsn: 4096,
        records: vec![
            JournalRecord::InitExtent {
                stream_id,
                epoch,
                extent_id,
                start_offset: 0,
                extent_capacity: 64 * 1024,
                replication_factor: 1,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            },
            JournalRecord::AppendEntries {
                stream_id,
                epoch,
                extent_id,
                start_offset: 0,
                max_offset: 0,
                start_byte_pos: 0,
                entry_count: 1,
                offset_span: 1,
                sequences: Vec::new(),
                raw_entries: Bytes::from(replay_test_entry()),
            },
        ],
    }]);
    assert_eq!(recovered.len(), 1);

    // The restarted primary is not a phase-two target. Only a second DescribeStream
    // can tell it that the seal committed and the recovered data may be uploaded.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let (_shutdown_tx, shutdown_rx) = tokio::sync::broadcast::channel(1);
    let reconcile = ExtentNodeStore::reconcile_recovered_journal_streams(
        store,
        vec![addr],
        recovered,
        shutdown_rx,
    );
    let manager = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut rpc = Framed::new(socket, rpc::codec::FrameCodec);
        let mut tail = ExtentInfo {
            extent_id: extent_id.0,
            epoch,
            start_offset: 0,
            end_offset: 0,
            state: ExtentState::Mutable,
            replicas: vec![],
            s3_key: None,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
        };
        let before = vec![tail.clone()];
        tail.state = ExtentState::Immutable;
        tail.end_offset = 1;
        let successor = ExtentInfo {
            extent_id: 2,
            epoch: Epoch(2),
            start_offset: 1,
            state: ExtentState::Mutable,
            ..tail.clone()
        };
        for extents in [before, vec![successor, tail]] {
            let req = rpc
                .next()
                .await
                .expect("expected another DescribeStream")
                .unwrap();
            let VariableHeader::DescribeStream { request_id, .. } = req.variable_header else {
                panic!("expected DescribeStream");
            };
            assert!(flush_rx.try_recv().is_err(), "flush before seal");
            rpc.send(Frame::new(
                VariableHeader::DescribeStreamResp {
                    request_id,
                    stream_id,
                    extents,
                },
                None,
            ))
            .await
            .unwrap();
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(reconcile, manager)
    })
    .await
    .unwrap();
    let flush = flush_rx.try_recv().expect("missing recovered extent flush");
    assert_eq!(flush.extent_id, extent_id);
    assert_eq!(flush.epoch, epoch);
    assert_eq!(flush.end_offset, 1);
}

fn replay_test_entry() -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(&4u32.to_be_bytes());
    raw.extend_from_slice(&1000u64.to_be_bytes());
    raw.extend_from_slice(&1u32.to_be_bytes());
    raw.extend_from_slice(b"test");
    raw
}

#[test]
fn journal_replay_rf2_not_standalone_tracks_older_epochs_and_fails_closed_on_corrupt_batch() {
    let store = Arc::new(ExtentNodeStore::new());
    let good_raw = replay_test_entry();

    let batches = vec![
        // Stream 10: RF=2 with an older-epoch extent 1 (epoch 1) and latest extent 2 (epoch 2).
        ReplayedBatch {
            batch_lsn: 0,
            end_lsn: 4096,
            records: vec![
                JournalRecord::InitExtent {
                    stream_id: StreamId(10),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                    start_offset: 0,
                    extent_capacity: 64 * 1024,
                    replication_factor: 2,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                JournalRecord::InitExtent {
                    stream_id: StreamId(10),
                    epoch: Epoch(2),
                    extent_id: ExtentId(2),
                    start_offset: 0,
                    extent_capacity: 64 * 1024,
                    replication_factor: 2,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                JournalRecord::AppendEntries {
                    stream_id: StreamId(10),
                    epoch: Epoch(2),
                    extent_id: ExtentId(2),
                    start_offset: 0,
                    max_offset: 0,
                    start_byte_pos: 0,
                    entry_count: 1,
                    offset_span: 1,
                    sequences: Vec::new(),
                    raw_entries: Bytes::from(good_raw.clone()),
                },
            ],
        },
        // Stream 20: corrupted gap (start_offset=99 on fresh extent starting at 0) -> must fail closed.
        ReplayedBatch {
            batch_lsn: 4096,
            end_lsn: 8192,
            records: vec![
                JournalRecord::InitExtent {
                    stream_id: StreamId(20),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                    start_offset: 0,
                    extent_capacity: 64 * 1024,
                    replication_factor: 1,
                    timestamp_type: TimestampType::LogAppendTime,
                    policy: ExtentPolicy::default(),
                },
                JournalRecord::AppendEntries {
                    stream_id: StreamId(20),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                    start_offset: 99, // gap -> replicate_raw_batch error
                    max_offset: 99,
                    start_byte_pos: 0,
                    entry_count: 1,
                    offset_span: 1,
                    sequences: Vec::new(),
                    raw_entries: Bytes::from(good_raw),
                },
            ],
        },
    ];

    let summary = store.apply_replayed_journal_batches(&batches);
    // Stream 20 failed reconstruction and must be excluded + removed (fail closed).
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].stream_id, StreamId(10));
    assert_eq!(summary[0].epoch, Epoch(2));
    assert_eq!(summary[0].extent_ids, vec![ExtentId(2)]);
    assert_eq!(
        summary[0].older_epoch_extents,
        vec![(Epoch(1), ExtentId(1))],
        "older-epoch extents must be tracked with their original epoch for pin reconciliation"
    );
    assert!(
        store.streams.pin().get(&StreamId(20)).is_none(),
        "corrupted stream must be dropped rather than served as recovered_from_journal"
    );

    // Stream 10 is RF=2 -> ReplicaInfo::is_standalone() MUST be false despite empty replica_addrs.
    let s10 = store.streams.pin().get(&StreamId(10)).cloned().unwrap();
    let ri = s10.view().primary_replica_at(Epoch(2)).cloned().unwrap();
    assert_eq!(ri.replication_factor, 2);
    assert!(
        !ri.is_standalone(),
        "replayed RF>=2 Primary must never be misclassified as standalone"
    );
}

#[test]
fn replay_copies_are_idempotent_and_empty_extents_do_not_reserve_payload_capacity() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(4096);
    let make = |sid, ep, id, start| JournalRecord::InitExtent {
        stream_id: StreamId(sid),
        epoch: Epoch(ep),
        extent_id: ExtentId(id),
        start_offset: start,
        extent_capacity: 64 * 1024 * 1024,
        replication_factor: 3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    };
    let summary = store.apply_replayed_journal_batches(&[ReplayedBatch {
        batch_lsn: 0,
        end_lsn: 4096,
        records: vec![
            make(1, 1, 1, 0),
            make(1, 2, 2, 0),
            make(1, 1, 1, 0),
            make(2, 1, 1, 0),
            make(2, 1, 1, 7),
        ],
    }]);
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].epoch, Epoch(2));
    assert_eq!(summary[0].extent_ids, vec![ExtentId(2)]);
    assert_eq!(
        summary[0].older_epoch_extents,
        vec![(Epoch(1), ExtentId(1))]
    );
    assert!(store.is_corrupt_journal_stream(StreamId(2)));
    let stream = store.streams.pin().get(&StreamId(1)).cloned().unwrap();
    assert_eq!(stream.epoch(), Epoch(2));
    assert!(stream.is_epoch_sealed(Epoch(2)));
}

#[tokio::test]
async fn journal_replay_oom_allocation_failure_fails_closed_and_preserves_pins() {
    // Tiny 4 KiB arena budget cannot allocate a 64 KiB replayed extent.
    let store = Arc::new(ExtentNodeStore {
        max_memory_bytes: 4096,
        arena_budget: Arc::new(ArenaBudget::new(4096)),
        ..ExtentNodeStore::new()
    });
    let mut good_raw = Vec::new();
    good_raw.extend_from_slice(&4u32.to_be_bytes());
    good_raw.extend_from_slice(&1000u64.to_be_bytes());
    good_raw.extend_from_slice(&1u32.to_be_bytes());
    good_raw.extend_from_slice(b"data");

    let batches = vec![ReplayedBatch {
        batch_lsn: 0,
        end_lsn: 4096,
        records: vec![
            JournalRecord::InitExtent {
                stream_id: StreamId(30),
                epoch: Epoch(1),
                extent_id: ExtentId(1),
                start_offset: 0,
                extent_capacity: 64 * 1024,
                replication_factor: 1,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    ..ExtentPolicy::default()
                },
            },
            JournalRecord::AppendEntries {
                stream_id: StreamId(30),
                epoch: Epoch(1),
                extent_id: ExtentId(1),
                start_offset: 0,
                max_offset: 0,
                start_byte_pos: 0,
                entry_count: 1,
                offset_span: 1,
                sequences: Vec::new(),
                raw_entries: Bytes::from(good_raw),
            },
        ],
    }];

    let summary = store.apply_replayed_journal_batches(&batches);
    assert!(
        summary.is_empty(),
        "OOM InitExtent failure must fail closed and exclude stream from recovered summary"
    );
    assert!(store.streams.pin().get(&StreamId(30)).is_none());
    assert!(
        store.is_corrupt_journal_stream(StreamId(30)),
        "failed replay stream must be tracked so handle_journal_reclaim preserves its journal pins"
    );
}

#[tokio::test]
async fn journal_recovered_flag_is_scoped_to_recovered_epoch_only() {
    let unique = format!(
        "en-store-rec-epoch-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    let batches = vec![ReplayedBatch {
        batch_lsn: 0,
        end_lsn: 4096,
        records: vec![JournalRecord::InitExtent {
            stream_id: StreamId(55),
            epoch: Epoch(1),
            extent_id: ExtentId(1),
            start_offset: 0,
            extent_capacity: 64 * 1024,
            replication_factor: 2,
            timestamp_type: TimestampType::LogAppendTime,
            policy: ExtentPolicy::default(),
        }],
    }];
    let summary = store.apply_replayed_journal_batches(&batches);
    assert_eq!(summary.len(), 1);

    // A new SM leader may reconcile between Prepare and Commit. Replayed
    // extents have no quorum seal yet; reporting them as mutable would move
    // the next Prepare past unreported predecessors.
    let stream = store.streams.pin().get(&StreamId(55)).unwrap().clone();
    assert!(stream.report_extents(Epoch(1)).is_empty());

    // Seal at recovered Epoch(1) reports recovered_from_journal = true.
    let seal_ep1 = store
        .handle_seal(Frame::new(
            VariableHeader::SealExtentNodePrepare {
                request_id: 1,
                stream_id: StreamId(55),
                epoch: Epoch(1),
                extent_id_from: ExtentId(1),
                start_offset: 0,
            },
            None,
        ))
        .await;
    match seal_ep1.variable_header {
        VariableHeader::SealExtentNodeResp {
            recovered_from_journal,
            ..
        } => assert!(
            recovered_from_journal,
            "recovered epoch 1 must report recovered_from_journal=true"
        ),
        other => panic!("unexpected SealExtentNodeResp for epoch 1: {other:?}"),
    }

    // Register a live successor Epoch(2) on the same stream & node.
    register_journals3_primary(&store, 55, 2, 2, 2, 64 * 1024).await;
    let live_report = stream.report_extents(Epoch(2));
    assert_eq!(live_report.len(), 1);
    assert_eq!(live_report[0].0, ExtentId(2));

    // Sealing the live successor Epoch(2) must report recovered_from_journal = false!
    let seal_ep2 = store
        .handle_seal(Frame::new(
            VariableHeader::SealExtentNodePrepare {
                request_id: 2,
                stream_id: StreamId(55),
                epoch: Epoch(2),
                extent_id_from: ExtentId(2),
                start_offset: 0,
            },
            None,
        ))
        .await;
    match seal_ep2.variable_header {
        VariableHeader::SealExtentNodeResp {
            recovered_from_journal,
            ..
        } => assert!(
            !recovered_from_journal,
            "live successor epoch 2 must NOT inherit recovered_from_journal from epoch 1"
        ),
        other => panic!("unexpected SealExtentNodeResp for epoch 2: {other:?}"),
    }

    engine.shutdown();
    let _ = std::fs::remove_file(&jpath);
}

/// Issue 01 regression: when `store.update_tx` is attached, `s3_flusher` MUST
/// NOT mark the local extent `Flushed` or release its journal pin until
/// StreamManager confirms `UpdateExtentFlushed` via `confirm_extent_flushed`.
#[tokio::test]
async fn s3_flusher_defers_local_flushed_and_unpin_until_sm_ack() {
    let unique = format!(
        "en-store-flush-ack-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let (update_tx, mut update_rx) = mpsc::channel(16);
    let (flush_tx, flush_rx) = mpsc::channel(16);
    let mut store_raw = ExtentNodeStore::new();
    store_raw.set_update_tx(update_tx);
    store_raw.set_flush_tx(flush_tx.clone());
    let store = Arc::new(store_raw);

    let s3_client = Arc::new(crate::s3::S3Client::from_store(
        Arc::new(object_store::memory::InMemory::new()),
        "test-bucket",
        &common::config::ObjectStorageConfig::default(),
    ));
    store.set_s3_client(Arc::clone(&s3_client));

    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    register_journals3_primary(&store, 88, 1, 1, 1, 64 * 1024).await;
    let (resp_tx, mut resp_rx) = mpsc::channel(8);
    let _ = store
        .handle_append(
            Frame::new(
                VariableHeader::Append {
                    request_id: 1,
                    stream_id: StreamId(88),
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"durable-payload")),
            ),
            Some(&resp_tx),
        )
        .await;
    let ack = tokio::time::timeout(Duration::from_secs(3), resp_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(!ack.is_error_response());

    // Seal the extent locally and spawn the S3 flusher.
    let stream = store.streams.pin().get(&StreamId(88)).cloned().unwrap();
    stream.with_standalone_state(|state| {
        let _ = stream.seal_with_state(state, ExtentId(1), None, 60_000);
    });
    let (flusher_stop_tx, flusher_stop_rx) = tokio::sync::oneshot::channel();
    let flusher_store = Arc::clone(&store);
    let flusher_handle = tokio::spawn(async move {
        crate::s3_flusher::run(
            s3_client,
            flusher_store,
            flush_rx,
            flusher_stop_rx,
            Duration::from_secs(2),
            1,
        )
        .await;
    });

    assert!(stream.start_flush(ExtentId(1)));
    flush_tx
        .send(crate::s3_flusher::FlushRequest {
            stream_id: StreamId(88),
            extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(1),
            check_exists_before_put: false,
        })
        .await
        .unwrap();

    // Wait until S3 PUT finishes and sends `ExtentUpdate::Flushed` to `update_rx`.
    let upd = tokio::time::timeout(Duration::from_secs(3), update_rx.recv())
        .await
        .expect("expected ExtentUpdate::Flushed")
        .expect("update channel closed");
    assert!(matches!(
        upd,
        ExtentUpdate::Flushed {
            stream_id: StreamId(88),
            extent_id: ExtentId(1),
            ..
        }
    ));

    // Before StreamManager ACKs `UpdateExtentFlushed`, the extent MUST NOT be marked Flushed!
    let flushed_before_ack = stream
        .with_extent(ExtentId(1), |ext| ext.is_flushed())
        .unwrap();
    assert!(
        !flushed_before_ack,
        "extent must remain !is_flushed() until StreamManager acknowledges UpdateExtentFlushed"
    );

    // Once StreamManager ACKs (`confirm_extent_flushed`), local extent transitions to Flushed.
    store
        .confirm_extent_flushed(StreamId(88), ExtentId(1))
        .await;
    let flushed_after_ack = stream
        .with_extent(ExtentId(1), |ext| ext.is_flushed())
        .unwrap();
    assert!(flushed_after_ack);

    let _ = flusher_stop_tx.send(None);
    let _ = flusher_handle.await;
    engine.shutdown();
    let _ = std::fs::remove_file(&jpath);
}

/// Issue 08 regression: fatal journal I/O error fences active local `JournalS3`
/// Primaries and wakes `StreamManagerClient` to withdraw `journal_enabled`.
#[tokio::test]
async fn on_journal_fatal_error_fences_journals3_primary_and_wakes_resync() {
    let unique = format!(
        "en-store-impair-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    register_journals3_primary(&store, 91, 1, 1, 1, 64 * 1024).await;
    let stream = store.streams.pin().get(&StreamId(91)).cloned().unwrap();
    assert!(!stream.is_epoch_sealed(Epoch(1)));

    let notify = store.journal_impaired_notify();
    let waiter = tokio::spawn(async move {
        notify.notified().await;
    });
    tokio::task::yield_now().await;

    store.on_journal_fatal_error("simulated nvme eio");
    assert!(
        stream.is_epoch_sealed(Epoch(1)),
        "fatal journal error must fence active JournalS3 Primary epoch for client failover"
    );
    tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("journal_impaired_notify must wake StreamManagerClient immediately")
        .unwrap();

    engine.shutdown();
    let _ = std::fs::remove_file(&jpath);
}

#[tokio::test]
async fn oversized_single_append_on_journal_s3_returns_payload_too_large_before_journal() {
    let unique = format!(
        "en-store-oversize-{}-{}.ring",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let jpath = std::env::temp_dir().join(unique);
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let jcfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(jcfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));

    register_journals3_primary(&store, 92, 1, 1, 1, 128).await;
    // Shut down the journal after registration so `reserve_journal_bytes` would
    // fail with an error other than PayloadTooLarge if invoked before `max_cap`.
    engine.shutdown();

    let oversized = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id: StreamId(92),
            epoch: Epoch(1),
            offset_span: 1,
            timestamp_ms: 0,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from(vec![b'x'; 200])),
    );
    let err = store.handle_append(oversized, None).await.unwrap();
    assert_eq!(err.error_code(), ErrorCode::PayloadTooLarge as u16);

    let _ = std::fs::remove_file(&jpath);
}

#[tokio::test]
async fn mixed_journal_chunks_preserve_standalone_limits_and_sequence_positions() {
    let jpath = std::env::temp_dir().join(format!(
        "en-mixed-{}-{}.ring",
        std::process::id(),
        common::producer_state::unix_now_ms()
    ));
    let store = Arc::new(ExtentNodeStore::new());
    let sink = Arc::new(ExtentNodeJournalSink::new(&store));
    let cfg = JournalConfig {
        path: jpath.clone(),
        size_bytes: 4 * 1024 * 1024,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let (engine, _) = JournalEngine::open_and_replay(cfg, sink).unwrap();
    let engine = Arc::new(engine);
    store.set_journal(Arc::clone(&engine));
    let limit = engine.max_record_encoded_bytes();
    let size =
        limit - JournalRecord::append_entries_encoded_len(common::types::ENTRY_HEADER_SIZE, 0);
    let seq = EntrySequence {
        producer_id: 55,
        producer_epoch: 0,
        base_sequence: 0,
    };
    for queued in [false, true] {
        let sid = StreamId(if queued { 94 } else { 93 });
        register_journals3_primary(&store, sid.0, 1, 1, 1, 128 * 1024).await;
        let stream = store.streams.pin().get(&sid).unwrap().clone();
        let (tx, mut rx) = mpsc::channel(8);
        let mut frames = Vec::new();
        for (request_id, sequence, n) in [
            (1, EntrySequence::NONE, size),
            (2, seq, 16),
            (3, EntrySequence::NONE, 16),
        ] {
            let payload = Bytes::from(vec![0; n]);
            if queued {
                stream.in_flight().fetch_add(1, Ordering::Release);
                stream
                    .job_tx()
                    .send(StreamJob::Append(AppendJob {
                        request_id,
                        stream_id: sid,
                        epoch: Epoch(1),
                        writer_token: 0,
                        entry_count: 0,
                        offset_span: 1,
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
                        request_id,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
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
        for offset in 0..3 {
            let ack = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(!ack.is_error_response(), "{}", ack.error_message());
            assert_eq!(ack.offset(), Offset(offset));
        }
        assert_eq!(stream.max_offset(), Offset(3));
    }
    let mut raw = Vec::new();
    for n in [size, 16, 16] {
        raw.extend_from_slice(&crate::extent::encode_entry_header(n as u32, 0, 1));
        raw.resize(raw.len() + n, 0);
    }
    let sequences = [EntrySequence::NONE, seq, EntrySequence::NONE];
    let mut chunks = Vec::new();
    store
        .visit_journal_chunks(&raw, 3, &sequences, |_, _, _, s| chunks.push(s.to_vec()))
        .unwrap();
    assert_eq!(chunks, [vec![], vec![seq, EntrySequence::NONE]]);
    let too_large = store
        .estimate_chunked_journal_batch(&raw, 3, &[seq, EntrySequence::NONE, EntrySequence::NONE])
        .unwrap_err();
    assert_eq!(too_large.0, ErrorCode::PayloadTooLarge);
    engine.shutdown();
    let _ = std::fs::remove_file(jpath);
}
