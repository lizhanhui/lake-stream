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

#[tokio::test]
async fn journal_s3_append_batch_inner_and_split_batch_journal_and_gate_acks() {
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

    // Register RF=1 JournalS3 stream with 16 KiB extent capacity so an AppendBatch
    // larger than 16 KiB exercises `split_batch.rs`.
    register_journals3_primary(&store, 42, 1, 1, 1, 16 * 1024).await;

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

    // 2. AppendBatch exceeding 16 KiB extent capacity exercises `split_batch.rs`
    //    and must journal every entry across rollovers + gate final ACK on journal.
    let mut raw = Vec::new();
    for i in 0..6u32 {
        let payload = vec![b'b' + (i as u8); 4000];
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
        "split_batch on RF=1 JournalS3 must gate ACK on journal durability"
    );
    let split_ack = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("timed out waiting for split_batch AppendBatchAck")
        .expect("channel closed");
    assert!(
        !split_ack.is_error_response(),
        "split_batch failed: {}",
        split_ack.error_message()
    );
    assert!(
        engine.stats().writes_total.load(Ordering::Relaxed) > writes_after_batch,
        "split_batch must submit journal records for rolled-over entries"
    );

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

#[test]
fn journal_replay_rf2_not_standalone_tracks_older_epochs_and_fails_closed_on_corrupt_batch() {
    let store = Arc::new(ExtentNodeStore::new());

    // Build a valid framed 16-byte entry at offset 0.
    let mut good_raw = Vec::new();
    good_raw.extend_from_slice(&4u32.to_be_bytes());
    good_raw.extend_from_slice(&1000u64.to_be_bytes());
    good_raw.extend_from_slice(&1u32.to_be_bytes());
    good_raw.extend_from_slice(b"test");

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
