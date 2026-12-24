use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_and_append() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"hello")),
            ),
            None,
        )
        .await
        .unwrap();

    assert_eq!(resp.opcode(), Opcode::Append);
    assert_eq!(resp.offset(), Offset(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_to_unknown_stream() {
    let store = ExtentNodeStore::new();
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 1,
                    stream_id: StreamId(999),
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"fail")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::Append);
    assert!(resp.is_error_response());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_to_sealed_stream_reports_extent_id() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 1, 1).await;

    {
        let streams = store.streams.pin();
        let stream = streams.get(&sid).unwrap();
        assert_eq!(stream.seal(ExtentId(1), None), Some((0, 0)));
    }

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"sealed")),
            ),
            None,
        )
        .await
        .unwrap();

    assert_eq!(resp.opcode(), Opcode::Append);
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::EpochSealed as u16);
    assert_eq!(resp.extent_id(), ExtentId(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_read_query_offset() {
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
        assert_eq!(resp.offset(), Offset(i as u64));
    }

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 20,
                    stream_id: sid,
                    require_active_primary: false,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::QueryOffset);
    assert_eq!(resp.offset(), Offset(3));

    // Read all 3 from offset 0.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 30,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    offset: Offset(0),
                    max_entries: 3,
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
    assert_eq!(resp.count(), 3);

    let resp_payload = resp.payload.as_ref().unwrap();
    let mut payload = &resp_payload[..];
    for i in 0..3 {
        let len = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) as usize;
        let ts = u64::from_be_bytes(payload[4..12].try_into().unwrap());
        let span = u32::from_be_bytes(payload[12..16].try_into().unwrap());
        assert!(ts > 0);
        assert_eq!(span, 1);
        payload = &payload[16..];
        let msg = &payload[..len];
        assert_eq!(msg, format!("msg{i}").as_bytes());
        payload = &payload[len..];
    }
    assert!(payload.is_empty());

    // Read msg1 directly via its offset.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 31,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    offset: Offset(1),
                    max_entries: 1,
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
    assert_eq!(resp.count(), 1);
    let resp_payload = resp.payload.as_ref().unwrap();
    let len = u32::from_be_bytes([
        resp_payload[0],
        resp_payload[1],
        resp_payload[2],
        resp_payload[3],
    ]) as usize;
    assert_eq!(&resp_payload[16..16 + len], b"msg1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_creates_stream() {
    let store = ExtentNodeStore::new();

    // RegisterExtent as Primary with 1 secondary (RF=2).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(100),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(42, 2),
                    replica_addrs: vec!["127.0.0.1:9802".to_string()],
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

    assert_eq!(resp.opcode(), Opcode::RegisterExtent);
    assert_eq!(resp.stream_id(), StreamId(42));

    assert!(store.streams.pin().contains_key(&StreamId(42)));

    let ri = store.get_replica_info(StreamId(42)).unwrap();
    assert!(ri.is_primary());
    assert!(!ri.is_standalone());
    assert_eq!(ri.replica_addrs, vec!["127.0.0.1:9802"]);
    assert_eq!(ri.extent_id, ExtentId(100));
    assert_eq!(ri.replication_factor, 2);

    // AckQueue should be initialized for Primary.
    {
        let streams = store.streams.pin();
        let stream = streams.get(&StreamId(42)).unwrap();
        let aq = stream.ack_queue().expect("Primary should have AckQueue");
        assert_eq!(aq.required_acks(), 1);
    }
}

/// Secondaries are created solely via ForwardInitExtent (the Primary's in-band
/// init frame), not via a RegisterExtent RPC. The extent must be created at the
/// wire `start_offset` with no AckQueue.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forward_init_extent_creates_secondary_extent() {
    let store = ExtentNodeStore::new();

    // Eagerly register initial Secondary extent 100 via RegisterExtent(role=1).
    let reg = register_secondary_extent_sync(
        &store,
        StreamId(42),
        ExtentId(100),
        Epoch(1),
        Offset(1_000),
        8 * 1024 * 1024,
    );
    assert!(!reg.is_error_response());

    // Within-epoch autonomous rollover via ForwardInitExtent creates successor extent 101.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id: StreamId(42),
                extent_id: ExtentId(101),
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
        ))
        .await;

    // The rolled-over extent exists at the wire start_offset with no AckQueue.
    {
        let streams = store.streams.pin();
        let stream = streams.get(&StreamId(42)).unwrap();
        let start = stream.with_extent(ExtentId(101), |ext| ext.start_offset);
        assert_eq!(start, Some(Offset(1_000)));
        assert!(stream.ack_queue().is_none());
    }

    // ForwardInitExtent for an unknown/unregistered stream must NOT create a stream.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id: StreamId(999),
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                start_offset: Offset(0),
                extent_capacity: 4096,
                cache_extents: 4,
                min_extent_capacity: 4096,
                max_extent_capacity: 8192,
                extent_growth_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ))
        .await;
    assert!(store.streams.pin().get(&StreamId(999)).is_none());
}

/// Regression test (finding 3): a node with no prior state for the stream must
/// create the extent at the SM-assigned start_offset carried by RegisterExtent,
/// not at its local (empty) frontier of 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_uses_wire_start_offset_on_fresh_node() {
    let store = ExtentNodeStore::new();

    let mut config = test_config(42, 1);
    config.epoch = Epoch(1);
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(7),
                    role: 0,
                    start_offset: Offset(1_000),
                    config,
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
    assert_eq!(resp.opcode(), Opcode::RegisterExtent);

    // The first append after the epoch change must land at offset 1000, not 0.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: StreamId(42),
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"hello")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.offset(), Offset(1_000));
}

/// Regression test (finding 3): a lagging node holding stale local state must
/// also honor the SM-assigned start_offset rather than its stale frontier.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_uses_wire_start_offset_over_stale_local_state() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 42, 1).await;

    // Local frontier advances to 1 — stale relative to the SM's view (1000).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"old")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.offset(), Offset(0));

    // SM registers the successor extent (epoch 1) with authoritative start_offset.
    let mut config = test_config(42, 1);
    config.epoch = Epoch(1);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 3,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(1_000),
                    config,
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

    // Append under the new epoch lands at 1000, not at the stale frontier (1).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 4,
                    stream_id: sid,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"new")),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.offset(), Offset(1_000));
}

/// RegisterExtent is idempotent: when the extent already exists (lazily created
/// by ForwardInitExtent), registration must not clobber the established
/// start_offset — neither with a matching nor with a mismatched value.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_after_lazy_init_keeps_start_offset() {
    let store = ExtentNodeStore::new();

    // Primary's ForwardInitExtent arrives first and creates the extent at 1000.
    store
        .handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id: StreamId(42),
                extent_id: ExtentId(7),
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
        ))
        .await;

    // Late RegisterExtent with the matching value: no-op.
    let mut config = test_config(42, 1);
    config.epoch = Epoch(1);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(7),
                    role: 0,
                    start_offset: Offset(1_000),
                    config,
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
    {
        let streams = store.streams.pin();
        let stream = streams.get(&StreamId(42)).unwrap();
        assert_eq!(stream.max_offset(), Offset(1_000));
    }

    // Late RegisterExtent with a mismatched value must not clobber either.
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(7),
                    role: 0,
                    start_offset: Offset(0),
                    config,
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
    {
        let streams = store.streams.pin();
        let stream = streams.get(&StreamId(42)).unwrap();
        assert_eq!(stream.max_offset(), Offset(1_000));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_accepts_secondary_role() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(42);
    let response = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(100),
                    role: 1,
                    start_offset: Offset(0),
                    config: test_config(stream_id.0, 2),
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

    assert!(!response.is_error_response());
    assert!(store.streams.pin().get(&stream_id).is_some());
    let ri = store.get_replica_info(stream_id).unwrap();
    assert!(!ri.is_primary());
    assert_eq!(ri.role, 1);
    assert_eq!(ri.extent_id, ExtentId(100));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secondary_rejects_client_append_without_mutation() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(43);

    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(101),
        Epoch(7),
        Offset(12),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());
    let replica = store
        .get_replica_info(stream_id)
        .expect("RegisterExtent(role=1) must install explicit Secondary authority");
    assert!(!replica.is_primary());
    assert_eq!(replica.epoch, Epoch(7));
    assert_eq!(replica.extent_id, ExtentId(101));

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(7),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"must not be written")),
            ),
            None,
        )
        .await
        .unwrap();

    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::NotPrimary as u16);
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(12));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_newer_epoch_secondary_demotes_former_primary() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(44);
    let mut primary_config = test_config(stream_id.0, 2);
    primary_config.epoch = Epoch(3);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(10),
                    role: 0,
                    start_offset: Offset(20),
                    config: primary_config,
                    replica_addrs: vec!["127.0.0.1:9802".to_string()],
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
    assert!(store.get_replica_info(stream_id).unwrap().is_primary());

    // Under Pillar 2, ForwardInitExtent cannot demote or initialize a new epoch;
    // SM eagerly sends RegisterExtent(role=1, epoch=4).
    let reg = register_secondary_extent_sync(
        &store,
        stream_id,
        ExtentId(11),
        Epoch(4),
        Offset(20),
        DEFAULT_MIN_EXTENT_CAPACITY,
    );
    assert!(!reg.is_error_response());

    let replica = store.get_replica_info(stream_id).unwrap();
    assert!(!replica.is_primary());
    assert_eq!(replica.epoch, Epoch(4));
    assert_eq!(replica.extent_id, ExtentId(11));

    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(4),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"must not be written")),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::NotPrimary as u16);
    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    assert_eq!(stream.max_offset(), Offset(20));
    assert!(stream.view().downstream_txs.is_empty());
    assert!(!stream.ack_queue().unwrap().is_active_at(Epoch(4)));
    drop(streams);
    assert!(
        matches!(
            store.seal_and_create(stream_id, SealReason::ExtentFull),
            crate::stream::SealOutcome::Skipped
        ),
        "a demoted Primary must not autonomously seal/create"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forward_rejects_primary_role_without_mutation() {
    let store = ExtentNodeStore::new();
    let stream_id = register_stream(&store, 45, 1).await;

    let resp = store
        .handle_forward(Frame::new(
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
            Some(Bytes::from_static(b"must not replicate into primary")),
        ))
        .await;

    assert!(resp.is_none());
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn older_or_equal_forward_init_does_not_demote_current_primary() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(46);
    let mut config = test_config(stream_id.0, 1);
    config.epoch = Epoch(5);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(20),
                    role: 0,
                    start_offset: Offset(100),
                    config,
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

    for (init_epoch, init_extent) in [(Epoch(4), ExtentId(19)), (Epoch(5), ExtentId(21))] {
        store
            .handle_forward_init_extent(Frame::new(
                VariableHeader::ForwardInitExtent {
                    stream_id,
                    extent_id: init_extent,
                    epoch: init_epoch,
                    start_offset: Offset(0),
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

        let replica = store.get_replica_info(stream_id).unwrap();
        assert!(replica.is_primary());
        assert_eq!(replica.epoch, Epoch(5));
        let streams = store.streams.pin();
        let stream = streams.get(&stream_id).unwrap();
        assert_eq!(stream.epoch(), Epoch(5));
        assert!(stream.with_extent(init_extent, |_| ()).is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_extent_rejects_same_id_from_new_epoch() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(50);
    let mut first = test_config(stream_id.0, 1);
    first.epoch = Epoch(1);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(20),
                    role: 0,
                    start_offset: Offset(10),
                    config: first,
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

    let mut conflicting = first;
    conflicting.epoch = Epoch(2);
    let response = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(20),
                    role: 0,
                    start_offset: Offset(10),
                    config: conflicting,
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
    assert!(response.is_error_response());
    assert_eq!(response.error_code(), ErrorCode::EpochStale as u16);
    assert_eq!(store.get_replica_info(stream_id).unwrap().epoch, Epoch(1));
}

#[tokio::test]
async fn managed_wal_writer_token_enforces_exact_ownership_on_all_append_paths() {
    use common::types::{EntrySequence, TimestampType};
    let store = ExtentNodeStore::new();
    let sid = StreamId(77);
    let cfg = StreamConfig {
        stream_id: sid,
        replication_factor: 1,
        epoch: Epoch(1),
        storage_class: StorageClass::S3,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy {
            cache: 2,
            min_capacity: 1024 * 1024,
            max_capacity: 1024 * 1024,
            scale_factor: 2,
            enable_extent_pool: false,
        },
    };
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            )
            .with_writer_token(5),
            None,
        )
        .await
        .unwrap();
    assert!(!reg.is_error_response());

    // Absent (0), stale (4), and self-promoted (6) tokens must ALL fail with WriterFenced
    // before mutating the stream or producer state!
    for bad_token in [0u64, 4, 6] {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"bad")),
                )
                .with_writer_token(bad_token),
                None,
            )
            .await
            .unwrap();
        assert!(resp.is_error_response(), "token {bad_token} must fail");
        assert_eq!(resp.error_code(), ErrorCode::WriterFenced as u16);

        let batch_resp = store
            .handle_append_batch_inner(
                &[Frame::new(
                    VariableHeader::Append {
                        request_id: 11,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"bad-batch")),
                )
                .with_writer_token(bad_token)],
                None,
            )
            .await;
        assert_eq!(batch_resp.len(), 1);
        assert_eq!(batch_resp[0].error_code(), ErrorCode::WriterFenced as u16);
    }

    // Exact matching token (5) succeeds at offset 0 (proving rejected writes did not mutate!).
    let ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 20,
                    stream_id: sid,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"good")),
            )
            .with_writer_token(5),
            None,
        )
        .await
        .unwrap();
    assert!(!ok.is_error_response());
    assert_eq!(ok.offset(), Offset(0));

    // Regressing writer_token on a newer RegisterExtent epoch must be rejected.
    let mut next_cfg = cfg;
    next_cfg.epoch = Epoch(2);
    let stale_reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 21,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(1),
                    config: next_cfg,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            )
            .with_writer_token(4),
            None,
        )
        .await
        .unwrap();
    assert!(stale_reg.is_error_response());
    assert_eq!(stale_reg.error_code(), ErrorCode::WriterFenced as u16);

    // Advancing to epoch 2 with writer_token 6 fences old token 5 immediately!
    let adv_reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 22,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(1),
                    config: next_cfg,
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            )
            .with_writer_token(6),
            None,
        )
        .await
        .unwrap();
    assert!(!adv_reg.is_error_response());

    let fenced_old = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 23,
                    stream_id: sid,
                    epoch: Epoch(2),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"late-old")),
            )
            .with_writer_token(5),
            None,
        )
        .await
        .unwrap();
    assert_eq!(fenced_old.error_code(), ErrorCode::WriterFenced as u16);
}
