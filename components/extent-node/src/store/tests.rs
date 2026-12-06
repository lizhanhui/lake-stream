use super::*;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, Offset, Opcode, StorageClass, StreamConfig, StreamId,
};
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;
use tokio::sync::mpsc;

use crate::ack_queue::{AckQueue, PendingAck};
use crate::stream::SealReason;

/// Build a default `StreamConfig` for tests.
fn test_config(stream_id: u32, replication_factor: u8) -> StreamConfig {
    StreamConfig {
        stream_id: StreamId(stream_id),
        replication_factor,
        epoch: Epoch(0),
        storage_class: StorageClass::S3,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        policy: ExtentPolicy {
            cache: DEFAULT_CACHE_EXTENTS,
            min_capacity: DEFAULT_MIN_EXTENT_CAPACITY,
            max_capacity: DEFAULT_MAX_EXTENT_CAPACITY,
            scale_factor: DEFAULT_EXTENT_GROWTH_FACTOR,
            enable_extent_pool: false,
        },
    }
}

/// Register a Secondary replica via `RegisterExtent(role=1)` (Pillar 2 eager registration).
fn register_secondary_extent_sync(
    store: &ExtentNodeStore,
    stream_id: StreamId,
    extent_id: ExtentId,
    epoch: Epoch,
    start_offset: Offset,
    min_capacity: u32,
) -> Frame {
    let mut config = test_config(stream_id.0, 2);
    config.epoch = epoch;
    config.policy.min_capacity = min_capacity;
    config.policy.max_capacity = min_capacity.max(DEFAULT_MAX_EXTENT_CAPACITY);
    store.handle_register_extent(Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id,
            role: 1,
            start_offset,
            config,
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    ))
}

/// Register a stream on the ExtentNode via RegisterExtent (RF=1, Primary, no secondaries).
/// This is the production path: StreamManager assigns a stream_id and sends RegisterExtent.
async fn register_stream(store: &ExtentNodeStore, stream_id: u32, req_id: u32) -> StreamId {
    let sid = StreamId(stream_id);
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: req_id,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(stream_id, 1),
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
    sid
}

async fn register_stream_at_epoch(
    store: &ExtentNodeStore,
    stream_id: u32,
    req_id: u32,
    epoch: Epoch,
) -> StreamId {
    let sid = StreamId(stream_id);
    let mut config = test_config(stream_id, 1);
    config.epoch = epoch;
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: req_id,
                    extent_id: ExtentId(1),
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
    sid
}

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
    assert_eq!(resp.error_code(), ErrorCode::ExtentSealed as u16);
    assert_eq!(resp.extent_id(), ExtentId(1));
}

#[tokio::test]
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

#[tokio::test]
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
        let aq = stream
            .ack_queue()
            .expect("Primary should have AckQueue")
            .lock_inner();
        assert_eq!(aq.required_acks, 1);
    }
}

/// Secondaries are created solely via ForwardInitExtent (the Primary's in-band
/// init frame), not via a RegisterExtent RPC. The extent must be created at the
/// wire `start_offset` with no AckQueue.
#[tokio::test]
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
    store.handle_forward_init_extent(Frame::new(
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
    ));

    // The rolled-over extent exists at the wire start_offset with no AckQueue.
    {
        let streams = store.streams.pin();
        let stream = streams.get(&StreamId(42)).unwrap();
        let start = stream.with_extent(ExtentId(101), |ext| ext.start_offset);
        assert_eq!(start, Some(Offset(1_000)));
        assert!(stream.ack_queue().is_none());
    }

    // ForwardInitExtent for an unknown/unregistered stream must NOT create a stream.
    store.handle_forward_init_extent(Frame::new(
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
    ));
    assert!(store.streams.pin().get(&StreamId(999)).is_none());
}

/// Regression test (finding 3): a node with no prior state for the stream must
/// create the extent at the SM-assigned start_offset carried by RegisterExtent,
/// not at its local (empty) frontier of 0.
#[tokio::test]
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
#[tokio::test]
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
#[tokio::test]
async fn register_extent_after_lazy_init_keeps_start_offset() {
    let store = ExtentNodeStore::new();

    // Primary's ForwardInitExtent arrives first and creates the extent at 1000.
    store.handle_forward_init_extent(Frame::new(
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
    ));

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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
    assert!(!stream.has_secondaries());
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

#[tokio::test]
async fn forward_rejects_primary_role_without_mutation() {
    let store = ExtentNodeStore::new();
    let stream_id = register_stream(&store, 45, 1).await;

    let resp = store.handle_forward(Frame::new(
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
    ));

    assert!(resp.is_none());
    let streams = store.streams.pin();
    assert_eq!(streams.get(&stream_id).unwrap().max_offset(), Offset(0));
}

#[tokio::test]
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
        store.handle_forward_init_extent(Frame::new(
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
        ));

        let replica = store.get_replica_info(stream_id).unwrap();
        assert!(replica.is_primary());
        assert_eq!(replica.epoch, Epoch(5));
        let streams = store.streams.pin();
        let stream = streams.get(&stream_id).unwrap();
        assert_eq!(stream.epoch(), Epoch(5));
        assert!(stream.with_extent(init_extent, |_| ()).is_none());
    }
}

#[tokio::test]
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

#[tokio::test]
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

#[test]
fn replication_gap_quarantines_secondary_until_new_epoch() {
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
            .is_none()
    );

    // A successor in the same epoch must not let the gapped replica rejoin.
    store.handle_forward_init_extent(Frame::new(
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
    ));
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

#[test]
fn same_epoch_successor_rejects_missing_predecessor_tail() {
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
            .is_some()
    );

    // start_offset 2 proves offset 1 was committed on the Primary but absent here.
    store.handle_forward_init_extent(Frame::new(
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
    ));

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

#[tokio::test]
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

#[tokio::test]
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
    {
        let mut inner = aq.lock_inner();
        inner.receive_pending();
        assert_eq!(inner.pending.len(), 1);
        assert_eq!(inner.pending[0].assigned_offset, 0);
        // RF=3 requires 1 secondary ACK.
        assert_eq!(inner.required_acks, 1);
    }

    // Simulate watermark from first secondary (quorum met with 1 ACK for RF=3).
    {
        let mut inner = aq.lock_inner();
        inner.update_watermark(0, ExtentId(50), 0);
        inner.drain_quorum();
    }

    // The client response channel should now have the AppendAck.
    let ack = resp_rx.try_recv().unwrap();
    assert_eq!(ack.opcode(), Opcode::Append);
    assert_eq!(ack.offset(), Offset(0));
    assert_eq!(ack.request_id(), 2);
}

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
        });
    }

    // Single cumulative ACK at offset 2 from one secondary.
    let mut inner = ack_queue.lock_inner();
    inner.receive_pending();
    inner.update_watermark(0, ExtentId(0), 2);
    inner.drain_quorum();
    drop(inner);

    // All 3 should be drained.
    let ack0 = resp_rx.try_recv().unwrap();
    let ack1 = resp_rx.try_recv().unwrap();
    let ack2 = resp_rx.try_recv().unwrap();
    assert_eq!(ack0.offset(), Offset(0));
    assert_eq!(ack1.offset(), Offset(1));
    assert_eq!(ack2.offset(), Offset(2));
    assert!(resp_rx.try_recv().is_err()); // no more
}

#[tokio::test]
async fn quorum_offset_with_multiple_secondaries() {
    let aq = AckQueue::new(2); // RF=4: need 2 secondary ACKs
    let mut inner = aq.lock_inner();

    // Only 1 secondary has reported — not enough for quorum.
    inner.update_watermark(0, ExtentId(0), 5);
    assert!(inner.quorum_offset().is_none());

    // Second secondary reports — now we have quorum.
    inner.update_watermark(1, ExtentId(0), 3);
    // quorum_offset = min of top-2 = 3
    assert_eq!(inner.quorum_offset(), Some(3));

    // Third secondary reports higher.
    inner.update_watermark(2, ExtentId(0), 10);
    // top-2 descending: [10, 5], so quorum_offset = 5
    assert_eq!(inner.quorum_offset(), Some(5));
}

#[tokio::test]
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
    });

    // No quorum (no secondary has acked), but timeout sweep should fire.
    let mut inner = ack_queue.lock_inner();
    inner.receive_pending();
    inner.drain_quorum();

    // First PendingAck should have been expired with an error.
    let err_frame = resp_rx.try_recv().unwrap();
    assert_eq!(err_frame.opcode(), Opcode::Append);
    assert!(err_frame.is_error_response());
    assert_eq!(err_frame.request_id(), 42);

    // Second PendingAck should still be pending (not expired).
    assert!(resp_rx.try_recv().is_err());
    assert_eq!(inner.pending.len(), 1);
    assert_eq!(inner.pending[0].request_id, 43);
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

// ── Helper: append N records to a stream ─────────────────────────────────

/// Append `n` records to the given stream and return the last offset.
async fn append_n(store: &ExtentNodeStore, sid: StreamId, n: u32) -> Offset {
    let mut last = Offset(0);
    for i in 0..n {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 100 + i,
                        stream_id: sid,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("rec{i}"))),
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(resp.opcode(), Opcode::Append);
        last = resp.offset();
    }
    last
}

/// Seal an extent via SealExtentNodePrepare (the production RPC path).
/// Returns the end_offset from the SealExtentNodeResp.
async fn seal_via_rpc(store: &ExtentNodeStore, sid: StreamId, extent_id: ExtentId) -> u64 {
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 200,
                    stream_id: sid,
                    epoch: Epoch(0),
                    extent_id_from: extent_id,
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.opcode(), Opcode::SealExtentNode);
    match &resp.variable_header {
        VariableHeader::SealExtentNodeResp { end_offset, .. } => *end_offset,
        other => panic!("expected SealExtentNodeResp, got {:?}", other),
    }
}

// ── B. handle_flush_extent tests ─────────────────────────────────────────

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

#[tokio::test]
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
            .with_extent(ExtentId(1), |ext| ext.is_sealed())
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

#[tokio::test]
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
            .with_extent(ExtentId(1), |ext| ext.is_sealed())
            .unwrap();
        assert!(sealed, "extent should be sealed after SealExtentNodeCommit");
        let count = stream
            .with_extent(ExtentId(1), |ext| ext.offset_span())
            .unwrap();
        assert_eq!(count, 3);
    }
}

#[tokio::test]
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

#[tokio::test]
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
#[tokio::test]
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
            store.handle_forward_init_extent(init);
        },
        async { store.handle_forward(forward).is_some() },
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

#[tokio::test]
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
    assert_eq!(preds[0].state, ExtentState::Sealed);
}

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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
    assert!(store.handle_forward(fwd).is_some());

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
    store.handle_forward_init_extent(init2);

    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    assert_eq!(
        stream.with_extent(ExtentId(1), |e| e.state()),
        Some(ExtentState::Sealed)
    );
    assert_eq!(
        stream.with_extent(ExtentId(2), |e| e.state()),
        Some(ExtentState::Active)
    );
}

#[tokio::test]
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

#[tokio::test]
async fn system_tick_triggers_time_based_flush_for_s3_stream() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);
    store.set_flush_interval(Duration::from_secs(30));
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

    // Append one record and age the extent past flush_interval + max jitter (37.5s).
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
            .set_active_extent_created_at(Some(Instant::now() - Duration::from_secs(60)));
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

#[tokio::test]
async fn extent_full_under_s3_backpressure_emits_flush_checksum_and_real_extent_id() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(211);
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
                    cache: 2, // allow 2 extents total
                    min_capacity: 64,
                    max_capacity: 64,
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

    // Attach a downstream channel to verify ForwardChecksum is sent on SealedOnly.
    let (fwd_tx, mut fwd_rx) = crate::downstream::DownstreamSender::test_channel(16);
    {
        let guard = store.streams.pin();
        guard
            .get(&stream_id)
            .unwrap()
            .set_downstream_txs(vec![fwd_tx]);
    }

    // Fill extent 1 (64B arena -> 1 record of 40B fits, 2nd triggers autonomous rollover to extent 2).
    let payload = Bytes::from(vec![b'a'; 40]);
    for req_id in 2..=3u32 {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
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
        assert!(!resp.is_error_response(), "req {req_id} should succeed");
    }
    // Drain extent 1's flush & checksum (do NOT mark extent 1 flushed -> backpressure armed).
    let flush1 = flush_rx.try_recv().expect("extent 1 flush queued");
    assert_eq!(flush1.extent_id, ExtentId(1));
    while fwd_rx.try_recv().is_ok() {}

    // Now extents=[1(Sealed, unflushed), 2(Active, 44B used)].
    // Another 40B append overflows extent 2 and hits S3 backpressure.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 4,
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
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::ExtentSealed as u16);
    assert_eq!(
        resp.extent_id(),
        ExtentId(2),
        "ExtentSealed must carry the real sealed extent_id, not ExtentId(0)"
    );

    // Immediate FlushRequest and ForwardChecksum must have been emitted for extent 2.
    let flush2 = flush_rx
        .try_recv()
        .expect("extent 2 must be queued for S3 flush immediately on SealedOnly");
    assert_eq!(flush2.extent_id, ExtentId(2));
    assert_eq!(flush2.end_offset, 2);

    let mut saw_checksum_ext2 = false;
    while let Ok(item) = fwd_rx.try_recv() {
        let frame = item.into_frame();
        if let VariableHeader::ForwardChecksum { extent_id, .. } = frame.variable_header
            && extent_id == ExtentId(2)
        {
            saw_checksum_ext2 = true;
        }
    }
    assert!(
        saw_checksum_ext2,
        "ForwardChecksum for extent 2 must be sent on SealedOnly"
    );
}

#[tokio::test]
async fn extent_full_under_memory_budget_seals_flushes_and_tick_defers() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);
    store.set_flush_interval(Duration::from_secs(30));
    store.set_idle_shrink_threshold(Duration::from_secs(300));
    // Budget fits only 1 extent (64 bytes), blocking successor creation.
    store.set_max_memory_bytes(64);

    let stream_id = StreamId(212);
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
                    min_capacity: 64,
                    max_capacity: 64,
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

    // Append one 40B record and age the extent past flush_interval.
    let payload = Bytes::from(vec![b'b'; 40]);
    let ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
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
    assert!(!ok.is_error_response());
    {
        let streams = store.streams.pin();
        streams
            .get(&stream_id)
            .unwrap()
            .set_active_extent_created_at(Some(Instant::now() - Duration::from_secs(60)));
    }

    // TimeBasedFlush tick must defer (Skipped) when memory budget blocks successor creation,
    // leaving extent 1 Active and writable.
    store
        .handle_frame(Frame::system_tick(stream_id, Epoch(0)), None)
        .await;
    assert!(
        flush_rx.try_recv().is_err(),
        "TimeBasedFlush tick must defer when memory budget is full"
    );
    {
        let streams = store.streams.pin();
        assert!(
            streams.get(&stream_id).unwrap().is_mutable(),
            "active extent must remain mutable after deferred tick seal"
        );
    }

    // Overflowing extent 1 (ExtentFull) MUST seal extent 1, enqueue flush, and return real ExtentId(1).
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::ExtentSealed as u16);
    assert_eq!(resp.extent_id(), ExtentId(1));

    let flush_req = flush_rx
        .try_recv()
        .expect("ExtentFull under memory budget must still seal and enqueue S3 flush");
    assert_eq!(flush_req.extent_id, ExtentId(1));
    assert_eq!(flush_req.end_offset, 1);
}

#[tokio::test]
async fn phase1_seal_defers_s3_flush_until_phase2_commit_with_authoritative_offset() {
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = register_stream(&store, 42, 1).await;
    append_n(&store, sid, 5).await;

    // Phase 1 (Prepare): seals locally at 5, must NOT flush uncommitted data yet.
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 5);
    assert!(
        flush_rx.try_recv().is_err(),
        "Phase 1 Prepare must defer S3 flush until Phase 2 Commit"
    );

    // Phase 2 (Commit): SM delivers authoritative committed offset = 3.
    let commit = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 99,
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            start_offset: 0,
            end_offset: 3,
        },
        None,
    );
    let resp = store.handle_frame(commit, None).await.unwrap();
    assert!(!resp.is_error_response());

    let req = flush_rx
        .try_recv()
        .expect("Phase 2 Commit must enqueue Primary S3 flush with authoritative offset");
    assert_eq!(req.stream_id, sid);
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 3);
    assert!(
        flush_rx.try_recv().is_err(),
        "duplicate Commit must not enqueue duplicate flush"
    );

    // Readable count on the extent must also be capped at 3.
    let readable = store
        .streams
        .pin()
        .get(&sid)
        .and_then(|s| s.with_extent(ExtentId(1), |e| e.readable_offset_span()))
        .unwrap();
    assert_eq!(readable, 3);
}

#[tokio::test]
async fn seal_commit_clears_deferred_backpressure_successor() {
    let (flush_tx, _flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);
    // Tight budget: fits 1 x 4096 extent, blocks 2nd extent -> SealedOnly + deferred_successor.
    store.set_max_memory_bytes(5000);

    let stream_id = StreamId(43);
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

    let payload = Bytes::from(vec![b'x'; 2500]);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 2,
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
        .await;
    // Second append overflows -> SealedOnly -> sets deferred_successor.
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(resp.error_code(), ErrorCode::ExtentSealed as u16);
    assert!(
        store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .has_deferred_successor()
    );

    // Explicit SM Phase 2 SealExtentNodeCommit MUST clear deferred_successor.
    let commit = Frame::new(
        VariableHeader::SealExtentNodeCommit {
            request_id: 4,
            stream_id,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            start_offset: 0,
            end_offset: 1,
        },
        None,
    );
    store.handle_frame(commit, None).await;
    assert!(
        !store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .has_deferred_successor()
    );
}

#[tokio::test]
async fn handle_seal_fences_epoch_against_appends_and_rollovers() {
    let store = ExtentNodeStore::new();
    let sid = register_stream(&store, 44, 1).await;
    append_n(&store, sid, 2).await;

    // SM seals epoch 0.
    let end = seal_via_rpc(&store, sid, ExtentId(1)).await;
    assert_eq!(end, 2);

    // Epoch 0 is now fenced: autonomous seal_and_create must skip and new appends fail.
    assert!(matches!(
        store.seal_and_create(sid, crate::stream::SealReason::ExtentFull),
        crate::stream::SealOutcome::Skipped
    ));
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 99,
                    stream_id: sid,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"blocked")),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::ExtentSealed as u16);

    // Re-registering at epoch 1 unblocks writes cleanly.
    let reg_e1 = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 100,
            extent_id: ExtentId(2),
            role: 0,
            start_offset: Offset(2),
            config: StreamConfig {
                stream_id: sid,
                replication_factor: 1,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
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
    let ack = store.handle_frame(reg_e1, None).await.unwrap();
    assert!(!ack.is_error_response());

    let ok_append = store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 101,
                    stream_id: sid,
                    epoch: Epoch(1),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"allowed-e1")),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ok_append.is_error_response());
}

#[tokio::test]
async fn secondary_crc32_mismatch_marks_corrupt_quarantines_and_blocks_read_and_flush() {
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    let mut store = ExtentNodeStore::new();
    store.set_flush_tx(flush_tx);

    let sid = StreamId(45);
    // Secondary receives ForwardInitExtent + 1 Forward record.
    let reg = register_secondary_extent_sync(&store, sid, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    let fwd = Frame::new(
        VariableHeader::Forward {
            stream_id: sid,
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
    let wm = store.handle_frame(fwd, None).await;
    assert!(wm.is_some());

    // Deliver a intentionally wrong CRC32 checksum with exact byte length (4 + 5 = 9).
    let bad_cs = Frame::new(
        VariableHeader::ForwardChecksum {
            stream_id: sid,
            extent_id: ExtentId(1),
            epoch: Epoch(0),
            checksum: 0xDEAD_BEEF,
            committed_bytes: 9,
        },
        None,
    );
    store.handle_frame(bad_cs, None).await;

    // 1. Extent must be marked corrupt and stream epoch quarantined.
    let is_corrupt = store
        .streams
        .pin()
        .get(&sid)
        .and_then(|s| s.with_extent(ExtentId(1), |e| e.is_corrupt()))
        .unwrap();
    assert!(is_corrupt);
    assert!(store.forwarding_quarantined(sid, Epoch(0)));

    // 2. Local Read must refuse to serve corrupted bytes.
    let read_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 200,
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
    assert!(read_resp.is_error_response());

    // 3. DR FlushExtent must refuse to upload corrupted bytes to S3.
    let flush_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::FlushExtent {
                    request_id: 201,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 1,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!flush_resp.is_error_response());
    assert!(
        flush_rx.try_recv().is_err(),
        "corrupt extent must never be enqueued for S3 DR flush"
    );
}

#[test]
fn send_forward_with_init_does_not_deadlock_with_concurrent_writer() {
    use std::sync::atomic::{AtomicBool, Ordering};

    // Regression test for re-entrant `parking_lot::RwLock::read()` deadlock:
    // previously `maybe_build_init_forward` called `stream.max_extents()` and
    // `stream.storage_class()` inside `stream.with_extent(...)`, deadlocking
    // whenever a concurrent writer (e.g. standby pre-allocation or eviction)
    // parked on `stream.inner.write()` between the outer and inner reads.
    let store = Arc::new(ExtentNodeStore::new());
    let stream = Arc::new(Stream::new(StreamId(77)));
    stream.set_max_extents(4);
    let (tx, mut rx) = crate::downstream::DownstreamSender::test_channel(1024);
    stream.set_downstream_txs(vec![tx]);
    for i in 1..=200u32 {
        stream.register_extent(ExtentId(i), Offset(i as u64 * 10), Epoch(1), 4096);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let writer_stream = Arc::clone(&stream);
    let writer_stop = Arc::clone(&stop);
    let writer = std::thread::spawn(move || {
        while !writer_stop.load(Ordering::Relaxed) {
            writer_stream.set_max_extents(4);
        }
    });

    for i in 1..=200u32 {
        let fwd = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id: StreamId(77),
                extent_id: ExtentId(i),
                epoch: Epoch(1),
                checksum: 0xdeadbeef,
                committed_bytes: 128,
            },
            None,
        );
        store.send_forward_with_init(&stream, fwd);
    }
    stop.store(true, Ordering::Relaxed);
    writer.join().unwrap();

    let mut init_count = 0usize;
    let mut checksum_count = 0usize;
    while let Ok(item) = rx.try_recv() {
        let frame = item.into_frame();
        match frame.variable_header {
            VariableHeader::ForwardInitExtent {
                cache_extents: 4, ..
            } => init_count += 1,
            VariableHeader::ForwardChecksum { .. } => checksum_count += 1,
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    assert_eq!(init_count, 200);
    assert_eq!(checksum_count, 200);
}

#[tokio::test]
async fn reconcile_unflushed_extents_skips_prior_epoch_secondary_extents() {
    // Regression test for ChaosBlade P2: when a node was a lagging Secondary in
    // epoch 0 and is promoted to Primary in epoch 1, `reconcile_unflushed_extents()`
    // must NOT enqueue a local flush for the epoch-0 Secondary extent (whose
    // local end_offset may be shorter than SM's authoritative end_offset).
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = mpsc::channel::<crate::s3_flusher::FlushRequest>(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(88);

    // 1. Node acts as Secondary in epoch 0 and receives 2 records on extent 1.
    let reg0 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg0.is_error_response());
    for i in 0..2u64 {
        let _ = store.handle_forward(Frame::new(
            VariableHeader::Forward {
                stream_id,
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                offset: Offset(i),
                byte_pos: i * 20,
                offset_span: 1,
                timestamp_ms: 1000 + i,
                sequence: common::types::EntrySequence::NONE,
            },
            Some(Bytes::from_static(b"1234")),
        ));
    }
    // SM seals epoch-0 extent 1 (suppose Primary actually committed 5 records).
    {
        let guard = store.streams.pin();
        guard.get(&stream_id).unwrap().seal(ExtentId(1), Some(5));
    }

    // 2. Node is promoted to Primary in epoch 1 on extent 2 (start_offset=5).
    let mut cfg = test_config(stream_id.0, 1);
    cfg.epoch = Epoch(1);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 10,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(5),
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
        .await;

    // 3. Reconcile must skip epoch-0 extent 1 (prior epoch!).
    store.reconcile_unflushed_extents();
    assert!(
        flush_rx.try_recv().is_err(),
        "newly promoted epoch-1 Primary must never reconcile epoch-0 Secondary extent 1"
    );
}

#[tokio::test]
async fn fallback_seal_on_absent_stream_fences_delayed_forward_init_and_forward() {
    // Regression test for ISSUE-001 (P0):
    // SM fallback-seals an absent Secondary at epoch 0. Delayed old-epoch
    // ForwardInitExtent and Forward frames must be rejected (no stream created,
    // no Watermark returned), repeated seals remain idempotent, and epoch 1 succeeds.
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(401);

    // 1. Fallback seal Prepare + Commit on absent Secondary for epoch 0.
    // Under Pillar 2, absent stream returns UnknownStream error AND still fences epoch 0.
    let prep = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 1,
                    stream_id,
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
    assert!(prep.is_error_response());
    assert_eq!(prep.error_code(), ErrorCode::UnknownStream as u16);
    let commit = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 2,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit.is_error_response());

    // Repeated Prepare on absent stream must keep failing closed with UnknownStream.
    let prep2 = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 3,
                    stream_id,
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
    assert!(prep2.is_error_response());
    assert_eq!(prep2.error_code(), ErrorCode::UnknownStream as u16);

    // 2. Delayed ForwardInitExtent + Forward for sealed epoch 0 MUST be rejected.
    store.handle_forward_init_extent(Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id,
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
    ));
    assert!(
        store.streams.pin().get(&stream_id).is_none(),
        "delayed ForwardInitExtent for sealed epoch 0 must not create stream"
    );
    let wm = store.handle_forward(Frame::new(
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
        Some(Bytes::from_static(b"stale-write")),
    ));
    assert!(
        wm.is_none(),
        "delayed Forward for sealed epoch 0 must never produce a Watermark ACK"
    );

    // 3. New epoch 1 RegisterExtent(role=1) + Forward succeeds normally.
    let reg1 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(2), Epoch(1), Offset(0), 4096);
    assert!(!reg1.is_error_response());
    let wm1 = store.handle_forward(Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(2),
            epoch: Epoch(1),
            offset: Offset(0),
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"epoch1-write")),
    ));
    assert!(
        wm1.is_some(),
        "epoch 1 Forward must succeed after epoch 0 seal"
    );
}

#[tokio::test]
async fn fallback_seal_on_existing_secondary_fences_successor_init_and_forward() {
    // Regression test for ISSUE-001 (existing Secondary successor path):
    // After sealing an existing Secondary at epoch 3, a delayed same-epoch
    // successor ForwardInitExtent and Forward must be rejected; epoch 4 succeeds.
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(402);

    let reg3 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(10), Epoch(3), Offset(0), 4096);
    assert!(!reg3.is_error_response());
    let wm0 = store.handle_forward(Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(10),
            epoch: Epoch(3),
            offset: Offset(0),
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"ok")),
    ));
    assert!(wm0.is_some());

    // Seal epoch 3 on this Secondary.
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 10,
                    stream_id,
                    epoch: Epoch(3),
                    extent_id_from: ExtentId(10),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();

    // Delayed same-epoch successor ForwardInitExtent(extent 11, epoch 3) must be ignored.
    store.handle_forward_init_extent(Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id,
            extent_id: ExtentId(11),
            epoch: Epoch(3),
            start_offset: Offset(1),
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
    ));
    assert!(
        store
            .streams
            .pin()
            .get(&stream_id)
            .unwrap()
            .with_extent(ExtentId(11), |_| ())
            .is_none(),
        "sealed epoch 3 must reject successor ForwardInitExtent"
    );

    // Further Forward for sealed epoch 3 must return no Watermark.
    let wm_stale = store.handle_forward(Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(10),
            epoch: Epoch(3),
            offset: Offset(1),
            byte_pos: 14,
            offset_span: 1,
            timestamp_ms: 1001,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"late")),
    ));
    assert!(wm_stale.is_none());

    // Epoch 4 registered eagerly via SM succeeds.
    let reg4 =
        register_secondary_extent_sync(&store, stream_id, ExtentId(12), Epoch(4), Offset(1), 4096);
    assert!(!reg4.is_error_response());
    let wm4 = store.handle_forward(Frame::new(
        VariableHeader::Forward {
            stream_id,
            extent_id: ExtentId(12),
            epoch: Epoch(4),
            offset: Offset(1),
            byte_pos: 0,
            offset_span: 1,
            timestamp_ms: 1000,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"new-epoch")),
    ));
    assert!(wm4.is_some());
}

#[tokio::test]
async fn arena_budget_enforced_atomically_across_primary_secondary_and_standby() {
    // Regression test for ISSUE-004:
    // Budget fits exactly 2 x 4096B extents (8192B).
    // 1. Primary stream with enable_extent_pool=true uses 4096B active + 4096B standby = 8192B,
    //    or if budget is 4096B, standby prealloc must NOT overshoot 4096B.
    // 2. Concurrent Secondary ForwardInitExtent exceeding budget must be rejected & quarantined
    //    without ever exceeding max_memory_bytes.
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(8192);
    let store = Arc::new(store);

    // Register Primary stream 500 with 4096B capacity and enable_extent_pool=true.
    let mut cfg = test_config(500, 1);
    cfg.policy.min_capacity = 4096;
    cfg.policy.max_capacity = 4096;
    cfg.policy.cache = 2;
    cfg.policy.enable_extent_pool = true;
    let resp = store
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
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!resp.is_error_response());
    // Wait briefly for standby prealloc to complete (4096 active + 4096 standby = 8192 == budget).
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "reserved bytes {} exceeded budget 8192",
        store.allocated_arena_bytes()
    );

    // Concurrent Secondary ForwardInitExtent across 8 streams of 4096B each must NEVER exceed 8192B!
    let mut handles = Vec::new();
    for i in 501..=508u32 {
        let s = Arc::clone(&store);
        handles.push(tokio::spawn(async move {
            s.handle_forward_init_extent(Frame::new(
                VariableHeader::ForwardInitExtent {
                    stream_id: StreamId(i),
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: Offset(0),
                    extent_capacity: 4096,
                    cache_extents: 2,
                    min_extent_capacity: 4096,
                    max_extent_capacity: 4096,
                    extent_growth_factor: 2,
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    enable_extent_pool: true,
                },
                None,
            ));
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "concurrent Secondary ForwardInitExtent + standby exceeded 8192B budget: {}",
        store.allocated_arena_bytes()
    );
    // At least one rejected Secondary must have been quarantined.
    assert!(
        (501..=508u32).any(|i| store.forwarding_quarantined(StreamId(i), Epoch(0))),
        "budget-rejected Secondary ForwardInitExtent must quarantine the stream epoch"
    );
}

#[tokio::test]
async fn exact_budget_active_plus_standby_rollover_and_recycle_register() {
    // Regression test for OPEN-001:
    // 1. Memory stream with fixed 4096B capacity, cache=2, enable_extent_pool=true,
    //    and exact node budget = 8192B (fits active 4096B + standby 4096B).
    // 2. Appending through multiple ExtentFull rollovers MUST reuse the standby
    //    and recycled evicted arenas without stalling or exceeding 8192B.
    // 3. RegisterExtent at a new epoch on the full-budget stream MUST recycle
    //    an eligible cached arena rather than failing on a pre-eviction precheck.
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(8192);
    let store = Arc::new(store);

    let stream_id = StreamId(600);
    let cfg = StreamConfig {
        stream_id,
        replication_factor: 1,
        epoch: Epoch(0),
        storage_class: StorageClass::Memory,
        timestamp_type: common::types::TimestampType::LogAppendTime,
        policy: ExtentPolicy {
            cache: 2,
            min_capacity: 4096,
            max_capacity: 4096,
            scale_factor: 1,
            enable_extent_pool: true,
        },
    };
    let resp = store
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
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!resp.is_error_response());

    // Wait for standby prealloc to fill the exact 8192B budget (4096 active + 4096 standby).
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(store.allocated_arena_bytes(), 8192);

    // Append 12 x 1024B records -> triggers multiple full rollovers at exact 8192B budget.
    let payload = Bytes::from(vec![b'Z'; 1024]);
    for i in 0..12u64 {
        let r = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i as u32,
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
        assert!(
            !r.is_error_response(),
            "append {i} failed under exact active+standby budget: {}",
            r.error_message()
        );
        assert!(
            store.allocated_arena_bytes() <= 8192,
            "budget exceeded during rollover at append {i}: {}",
            store.allocated_arena_bytes()
        );
    }

    // Verify rollover actually occurred (multiple extents created).
    {
        let streams = store.streams.pin();
        let s = streams.get(&stream_id).unwrap();
        assert!(
            s.active_extent_id().unwrap().0 >= 3,
            "expected >= 3 extents after 12 KiB of appends on 4 KiB arenas"
        );
    }

    // Seal epoch 0 and register epoch 1 at exact 8192B budget: must succeed by
    // recycling an eligible cached/pooled arena without exceeding 8192B!
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 99,
                    stream_id,
                    extent_id_from: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();

    let mut cfg1 = cfg;
    cfg1.epoch = Epoch(1);
    let reg1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 100,
                    extent_id: ExtentId(10),
                    role: 0,
                    start_offset: Offset(12),
                    config: cfg1,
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
    assert!(
        !reg1.is_error_response(),
        "RegisterExtent at full budget must recycle eligible cached arena, got: {}",
        reg1.error_message()
    );
    assert!(
        store.allocated_arena_bytes() <= 8192,
        "reserved bytes {} exceeded budget 8192 after RegisterExtent recycle",
        store.allocated_arena_bytes()
    );
}

#[tokio::test]
async fn seal_prepare_rejects_absent_stream_and_succeeds_for_registered_replicas() {
    // Pillar 2 invariant:
    // - Absent (restarted/uninitialized) EN fails closed with UnknownStream error
    //   and still fences `epoch` in `sealed_epochs`.
    // - Eagerly registered Primary (role=0) and Secondary (role=1) both succeed
    //   on SealExtentNodePrepare (and on idempotent retry).
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(701);

    // 1. Absent stream (restarted EN) -> SealExtentNodeRespError(UnknownStream).
    let absent_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 1,
                    stream_id,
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
    assert!(
        absent_resp.is_error_response(),
        "absent/restarted EN must return error instead of fabricating Ok(start_offset)"
    );
    assert_eq!(absent_resp.error_code(), ErrorCode::UnknownStream as u16);
    assert!(
        store.is_epoch_sealed(stream_id, Epoch(0)),
        "absent/restarted EN must still fence epoch 0"
    );

    // 2. Registered Primary -> Ok(SealExtentNodeResp) (initial & retry).
    let primary_sid = StreamId(702);
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(primary_sid.0, 1),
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
    assert!(!reg.is_error_response());

    for req_id in [3u32, 4u32] {
        let resp = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: req_id,
                        stream_id: primary_sid,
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
        assert!(
            matches!(
                resp.variable_header,
                VariableHeader::SealExtentNodeResp { .. }
            ),
            "live Primary must return SealExtentNodeResp (req_id={req_id}), got {resp:?}"
        );
    }

    // 3. Eagerly registered Secondary (role=1) -> Ok(SealExtentNodeResp).
    let sec_sid = StreamId(703);
    let sec_reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 5,
                    extent_id: ExtentId(1),
                    role: 1,
                    start_offset: Offset(0),
                    config: test_config(sec_sid.0, 2),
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
    assert!(!sec_reg.is_error_response());
    let sec_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 6,
                    stream_id: sec_sid,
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
    assert!(
        matches!(
            sec_resp.variable_header,
            VariableHeader::SealExtentNodeResp { .. }
        ),
        "eagerly registered Secondary must return SealExtentNodeResp, got {sec_resp:?}"
    );
}

#[tokio::test]
async fn capacity_bounds_reject_zero_and_oversized_without_ub() {
    // Regression test for blocking.md #7:
    // 1. ForwardInitExtent with extent_capacity=0 or 3 must be rejected & quarantined
    //    without invoking alloc on a zero-sized Layout (UB).
    // 2. RegisterExtent with min_capacity < 4 or max_capacity > 256 MiB must return error.
    let store = ExtentNodeStore::new();

    for (sid, bad_cap) in [
        (StreamId(710), 0u32),
        (StreamId(711), 3u32),
        (StreamId(712), 512 * 1024 * 1024),
    ] {
        store.handle_forward_init_extent(Frame::new(
            VariableHeader::ForwardInitExtent {
                stream_id: sid,
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                start_offset: Offset(0),
                extent_capacity: bad_cap,
                cache_extents: 4,
                min_extent_capacity: 4096,
                max_extent_capacity: 4096,
                extent_growth_factor: 2,
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                enable_extent_pool: false,
            },
            None,
        ));
        assert!(
            store.forwarding_quarantined(sid, Epoch(0)),
            "invalid extent_capacity={bad_cap} must quarantine stream {sid}"
        );
        assert!(
            store.streams.pin().get(&sid).is_none(),
            "invalid extent_capacity={bad_cap} must not create stream {sid}"
        );
    }

    // RegisterExtent with min_capacity = 2 (< MIN_EXTENT_CAPACITY_FLOOR = 4) -> rejected.
    let mut cfg_small = test_config(713, 1);
    cfg_small.policy.min_capacity = 2;
    cfg_small.policy.max_capacity = 4096;
    let r_small = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg_small,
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
    assert!(
        r_small.is_error_response(),
        "min_capacity=2 must be rejected"
    );

    // RegisterExtent with max_capacity > 256 MiB -> rejected.
    let mut cfg_huge = test_config(714, 1);
    cfg_huge.policy.min_capacity = 4096;
    cfg_huge.policy.max_capacity = 512 * 1024 * 1024;
    let r_huge = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 2,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg_huge,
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
    assert!(
        r_huge.is_error_response(),
        "max_capacity=512MiB must be rejected"
    );
}

#[tokio::test]
async fn sealed_epoch_stops_autonomous_primary_flushes_and_allows_sm_commit_flush() {
    // Regression test for ISSUE5-001:
    // 1. Once epoch 0 is sealed, reconcile_unflushed_extents MUST NOT enqueue
    //    autonomous Primary flushes for epoch 0.
    // 2. An in-flight autonomous FlushRequest (sm_directed=false) in s3_flusher
    //    is skipped if epoch 0 is sealed.
    // 3. Phase 2 SealExtentNodeCommit(end_offset=2) lowers local seal offset to 2
    //    and enqueues an SM-directed FlushRequest(end_offset=2, sm_directed=true).
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(720);
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: test_config(stream_id.0, 1),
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
    assert!(!reg.is_error_response());

    for i in 0..4u32 {
        let r = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("rec-{i}"))),
                ),
                None,
            )
            .await
            .unwrap();
        assert!(!r.is_error_response());
    }

    // Seal epoch 0 via SealExtentNodePrepare -> marks sealed_epochs[stream] = 0.
    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
                    stream_id,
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
    assert!(!seal_resp.is_error_response());
    assert!(flush_rx.try_recv().is_err());

    // reconcile_unflushed_extents MUST skip sealed epoch 0!
    store.reconcile_unflushed_extents();
    assert!(
        flush_rx.try_recv().is_err(),
        "reconcile_unflushed_extents must not enqueue autonomous flushes for sealed epoch"
    );

    // Phase 2 SealExtentNodeCommit(end_offset=2) lowers local limit to 2 AND
    // enqueues an SM-directed flush with end_offset=2!
    let commit_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 21,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 2,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_resp.is_error_response());

    let req = flush_rx
        .try_recv()
        .expect("SealExtentNodeCommit must enqueue flush");
    assert_eq!(req.extent_id, ExtentId(1));
    assert_eq!(req.end_offset, 2);
}

#[tokio::test]
async fn rf2_rollover_opens_successor_immediately_and_gates_seal_until_quorum() {
    // Pillar 1 + Pillar 3 invariant:
    // 1. On RF=2 ExtentFull rollover, successor E2 opens immediately so writes never stall.
    // 2. E1's UpdateExtentSealed and FlushRequest stay gated until Secondary watermark
    //    reaches E1.end_offset - 1.
    // 3. After quorum watermark arrives, UpdateExtentSealed is emitted with explicit
    //    start_offset, while FlushRequest STILL waits for SM UpdateExtentAck!
    let mut store = ExtentNodeStore::new();
    let (update_tx, mut update_rx) = mpsc::channel(16);
    let (flush_tx, mut flush_rx) = mpsc::channel(16);
    store.set_update_tx(update_tx);
    store.set_flush_tx(flush_tx);

    let stream_id = StreamId(730);
    let mut cfg = test_config(stream_id.0, 2);
    cfg.policy.min_capacity = 4096;
    cfg.policy.max_capacity = 8192;
    let reg = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: cfg,
                    replica_addrs: vec!["127.0.0.1:19991".to_string()],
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
    assert!(!reg.is_error_response());

    // Write 3 x 2048B records: records 0 & 1 fill E1 (4096B), record 2 triggers
    // autonomous rollover to E2 immediately without waiting for Secondary watermark.
    let (resp_tx, _resp_rx) = mpsc::channel(16);
    let payload = Bytes::from(vec![b'x'; 2032]); // 16B hdr + 2032B = 2048B
    for i in 0..3u32 {
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 10 + i,
                        stream_id,
                        epoch: Epoch(0),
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

    // Successor E2 is already active and accepted record 2!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert_eq!(stream.active_extent_id(), Some(ExtentId(2)));
        assert_eq!(stream.max_offset(), Offset(3));
    }

    // Before Secondary watermark covers offset 1 (end_offset - 1 = 1), NEITHER
    // UpdateExtentSealed NOR FlushRequest may be emitted (even after reconcile!).
    assert!(update_rx.try_recv().is_err());
    assert!(flush_rx.try_recv().is_err());
    store.reconcile_unflushed_extents();
    assert!(update_rx.try_recv().is_err());
    assert!(flush_rx.try_recv().is_err());

    // Simulate Secondary watermark reaching offset 0 (still below E1 end_offset - 1 = 1).
    let ready0 = {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        aq.update_watermark(Epoch(0), ExtentId(1), 0, 0).1
    };
    assert!(ready0.is_empty());
    assert!(update_rx.try_recv().is_err());

    // Simulate Secondary watermark reaching offset 1 -> satisfies E1 barrier!
    let ready1 = {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        aq.update_watermark(Epoch(0), ExtentId(1), 0, 1).1
    };
    assert_eq!(ready1.len(), 1);
    for b in ready1 {
        store.complete_quorum_seal(b);
    }

    // UpdateExtentSealed is now emitted with explicit start_offset=0, end_offset=2!
    let upd = update_rx
        .try_recv()
        .expect("quorum watermark must emit UpdateExtentSealed");
    match upd {
        ExtentUpdate::Sealed {
            stream_id: sid,
            sealed_extent_id,
            start_offset,
            end_offset,
            new_extent_id,
            epoch,
            ..
        } => {
            assert_eq!(sid, stream_id);
            assert_eq!(sealed_extent_id, ExtentId(1));
            assert_eq!(start_offset, 0);
            assert_eq!(end_offset, 2);
            assert_eq!(new_extent_id, ExtentId(2));
            assert_eq!(epoch, Epoch(0));
        }
        other => panic!("expected ExtentUpdate::Sealed, got {other:?}"),
    }

    // FlushRequest MUST still be gated until SM ACKs UpdateExtentSealed!
    assert!(flush_rx.try_recv().is_err());

    // Simulate SM returning UpdateExtentAck { epoch_active: true }.
    store.mark_extent_sm_seal_acked(stream_id, ExtentId(1));
    store.enqueue_acked_flush(stream_id, ExtentId(1), 0, 2, Epoch(0));

    let flush_req = flush_rx
        .try_recv()
        .expect("SM UpdateExtentAck must enqueue FlushRequest");
    assert_eq!(flush_req.stream_id, stream_id);
    assert_eq!(flush_req.extent_id, ExtentId(1));
    assert_eq!(flush_req.start_offset, 0);
    assert_eq!(flush_req.end_offset, 2);
}

#[tokio::test]
async fn forward_flushed_returns_ack_frame() {
    let store = ExtentNodeStore::new();
    let sid = StreamId(731);
    let reg = register_secondary_extent_sync(&store, sid, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    let ack = store
        .handle_frame(
            Frame::new(
                VariableHeader::ForwardFlushed {
                    request_id: 55,
                    stream_id: sid,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                },
                None,
            ),
            None,
        )
        .await
        .expect("ForwardFlushed must return ForwardFlushedAck");
    assert!(!ack.is_error_response());
    assert!(matches!(
        ack.variable_header,
        VariableHeader::ForwardFlushedAck {
            request_id: 55,
            stream_id: StreamId(731),
            extent_id: ExtentId(1),
        }
    ));
}

#[tokio::test]
async fn carbon_001_progress_and_report_respect_quorum_and_commit_prunes_superseded() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(64 * 1024);
    let store = Arc::new(store);
    let stream_id = StreamId(732);

    // Secondary store must NEVER emit active extent progress.
    let sec_store = ExtentNodeStore::new();
    let _ = register_secondary_extent_sync(
        &sec_store,
        stream_id,
        ExtentId(1),
        Epoch(0),
        Offset(0),
        4096,
    );
    sec_store
        .handle_frame(
            Frame::new(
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
                Some(Bytes::from_static(b"sec-only")),
            ),
            None,
        )
        .await;
    assert!(
        sec_store.snapshot_active_extents().is_empty(),
        "Secondary must never emit UpdateExtentProgress"
    );

    // Register RF=2 Primary with small 64B extent capacity (2 records fill E1).
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64,
                    max_capacity: 64,
                    scale_factor: 1,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: vec!["127.0.0.1:19991".to_string()],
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

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    let payload = Bytes::from_static(&[b'p'; 16]); // 28B per record (12B hdr + 16B) -> 2 records = 56B, 3rd rolls to E2.

    // Append record 0 and record 1 on E1 without Secondary watermark -> 0 quorum progress!
    for req_id in [10u32, 11u32] {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id,
                        epoch: Epoch(0),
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
    assert!(
        store.snapshot_active_extents().is_empty(),
        "unacknowledged RF=2 writes must not surface in snapshot_active_extents"
    );

    // Secondary ACKs offset 0 (quorum_end = 1 < local_end = 2) -> progress reports 1, not 2!
    {
        let guard = store.streams.pin();
        let aq = guard.get(&stream_id).unwrap().ack_queue().unwrap();
        let _ = aq.update_watermark(Epoch(0), ExtentId(1), 0, 0);
    }
    assert_eq!(
        store.snapshot_active_extents(),
        vec![(stream_id, ExtentId(1), 1, Epoch(0))]
    );

    // Append record 2 -> locally seals E1 [0, 2) (NOT yet quorum-sealed at offset 1!) and opens E2 [2, 3).
    store
        .handle_frame(
            Frame::new(
                VariableHeader::Append {
                    request_id: 12,
                    stream_id,
                    epoch: Epoch(0),
                    offset_span: 1,
                    timestamp_ms: 0,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(payload.clone()),
            ),
            Some(&resp_tx),
        )
        .await;

    // Before E1 reaches write quorum at offset 1, report_extents MUST NOT report E1 as Sealed,
    // and E2's active end_offset must be start_offset (2), never 0!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let reported = stream.report_extents(Epoch(0));
        assert_eq!(
            reported,
            vec![
                (
                    ExtentId(1),
                    Offset(0),
                    0,
                    common::types::ExtentState::Active,
                    0,
                    0,
                ),
                (
                    ExtentId(2),
                    Offset(2),
                    2,
                    common::types::ExtentState::Active,
                    0,
                    0,
                ),
            ]
        );
    }
    assert_eq!(store.allocated_arena_bytes(), 128);

    // Now simulate Secondary fallback seal committing E1 at end_offset=1 via Phase 2 Commit:
    // E2 (superseded extent > E1) must be pruned from memory and release its 64B arena budget!
    let commit_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 99,
                    stream_id,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 1,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_resp.is_error_response());
    assert_eq!(
        store.allocated_arena_bytes(),
        64,
        "superseded extent E2 must be pruned and release ArenaBudget on SealExtentNodeCommit"
    );
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert!(
            stream.with_extent(ExtentId(2), |_| ()).is_none(),
            "superseded extent E2 must be removed from stream"
        );
        assert_eq!(
            stream.read(ExtentId(1), Offset(0), 10).unwrap().len(),
            1,
            "E1 must be truncated to authoritative end_offset=1"
        );
    }
}

#[tokio::test]
async fn carbon_002_incomplete_sealed_and_quarantined_active_secondary_reads_error() {
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(733);
    let extent_id = ExtentId(1);

    let reg =
        register_secondary_extent_sync(&store, stream_id, extent_id, Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    // Replicate contiguous records 0, 1, 2 on Secondary.
    let mut bp = 0u64;
    for i in 0..3u64 {
        let p = Bytes::from(format!("rec-{i}"));
        let len = crate::extent::ENTRY_HEADER_SIZE as u64 + p.len() as u64;
        let wm = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id,
                        extent_id,
                        epoch: Epoch(0),
                        offset: Offset(i),
                        byte_pos: bp,
                        offset_span: 1,
                        timestamp_ms: 1000,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(p),
                ),
                None,
            )
            .await;
        assert!(wm.is_some());
        bp += len;
    }

    // Inject a gap at offset 4 (skipping offset 3) -> Secondary quarantines Epoch(0).
    let gapped = store
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    offset: Offset(4),
                    byte_pos: bp,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"gap")),
            ),
            None,
        )
        .await;
    assert!(gapped.is_none());
    assert!(store.forwarding_quarantined(stream_id, Epoch(0)));

    // 1. Active quarantined extent: reading existing prefix 0..3 succeeds, while
    //    reading at frozen frontier offset 3 MUST return an error (not empty EOF).
    let ok_prefix = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 1,
                    stream_id,
                    extent_id,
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
    assert!(!ok_prefix.is_error_response());
    assert_eq!(ok_prefix.count(), 3);

    let active_quarantined_tail = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 2,
                    stream_id,
                    extent_id,
                    offset: Offset(3),
                    max_entries: 5,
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
    assert!(
        active_quarantined_tail.is_error_response(),
        "quarantined Active Secondary read at frozen frontier must error instead of returning empty EOF"
    );

    // 2. Phase 2 SealExtentNodeCommit seals extent 1 at authoritative end_offset = 6
    //    (while Secondary only holds 0..3).
    let commit = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 3,
                    stream_id,
                    extent_id,
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 6,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit.is_error_response());

    // Prefix 0..3 remains readable; missing range [3, 6) errors; offset >= 6 returns empty.
    let sealed_prefix = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 4,
                    stream_id,
                    extent_id,
                    offset: Offset(1),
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
    assert!(!sealed_prefix.is_error_response());
    assert_eq!(sealed_prefix.count(), 2);

    for missing_off in [3u64, 5u64] {
        let incomplete = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Read {
                        request_id: 10 + missing_off as u32,
                        stream_id,
                        extent_id,
                        offset: Offset(missing_off),
                        max_entries: 4,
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
        assert!(
            incomplete.is_error_response(),
            "incomplete Sealed Secondary must error at missing committed offset {missing_off}"
        );
    }

    let at_sealed_end = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 20,
                    stream_id,
                    extent_id,
                    offset: Offset(6),
                    max_entries: 4,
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
    assert!(!at_sealed_end.is_error_response());
    assert_eq!(at_sealed_end.count(), 0);
}

#[tokio::test]
async fn carbon_003_ttl_evicted_secondary_handles_resumed_rollover_and_higher_extent_seal() {
    use std::time::Duration;

    let mut store = ExtentNodeStore::new();
    store.set_flushed_cache_ttl(Duration::from_millis(1));
    let store = Arc::new(store);
    let stream_id = StreamId(734);

    // Register Secondary at Epoch(0), ExtentId(1), Offset(0).
    let reg =
        register_secondary_extent_sync(&store, stream_id, ExtentId(1), Epoch(0), Offset(0), 4096);
    assert!(!reg.is_error_response());

    // Roll across 1,050 flushed extents (> MAX_EVICTED_EXTENT_META = 1024) on Secondary,
    // then TTL-evict ALL of them so `stream.extents` is completely empty!
    for eid in 1..=1050u32 {
        let off = (eid - 1) as u64;
        if eid > 1 {
            store.handle_forward_init_extent(Frame::new(
                VariableHeader::ForwardInitExtent {
                    stream_id,
                    extent_id: ExtentId(eid),
                    epoch: Epoch(0),
                    start_offset: Offset(off),
                    extent_capacity: 4096,
                    cache_extents: 4,
                    min_extent_capacity: 4096,
                    max_extent_capacity: 4096,
                    extent_growth_factor: 1,
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    enable_extent_pool: false,
                },
                None,
            ));
        }
        let wm = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Forward {
                        stream_id,
                        extent_id: ExtentId(eid),
                        epoch: Epoch(0),
                        offset: Offset(off),
                        byte_pos: 0,
                        offset_span: 1,
                        timestamp_ms: 1000,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"x")),
                ),
                None,
            )
            .await;
        assert!(wm.is_some(), "forward on extent {eid} should succeed");

        // Seal locally via ForwardChecksum and mark flushed via ForwardFlushed.
        let crc = {
            let g = store.streams.pin();
            let s = g.get(&stream_id).unwrap();
            s.with_extent(ExtentId(eid), |e| crc32fast::hash(&e.committed_data()))
                .unwrap()
        };
        store.handle_forward_checksum(Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id,
                extent_id: ExtentId(eid),
                epoch: Epoch(0),
                checksum: crc,
                committed_bytes: 5,
            },
            None,
        ));
        store.handle_forward_flushed(Frame::new(
            VariableHeader::ForwardFlushed {
                request_id: eid,
                stream_id,
                extent_id: ExtentId(eid),
                epoch: Epoch(0),
            },
            None,
        ));
    }

    tokio::time::sleep(Duration::from_millis(5)).await;
    let evicted_count = store.evict_expired_flushed_extents();
    assert!(evicted_count > 0);
    {
        let g = store.streams.pin();
        let s = g.get(&stream_id).unwrap();
        assert_eq!(
            s.active_extent_id(),
            None,
            "all extents must be TTL-evicted"
        );
        assert_eq!(
            s.max_offset(),
            Offset(1050),
            "max_offset must preserve evicted end_offset=1050 instead of regressing to 0"
        );
    }

    // 1. Sub-case A: If Primary resumes writing on ExtentId(1051) after idle TTL eviction,
    //    ForwardInitExtent(1051, start_offset=1050) must NOT falsely quarantine Secondary!
    let store_resume = ExtentNodeStore::new();
    let sid_resume = StreamId(735);
    let _ = register_secondary_extent_sync(
        &store_resume,
        sid_resume,
        ExtentId(1),
        Epoch(0),
        Offset(0),
        4096,
    );
    store_resume
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: sid_resume,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    offset: Offset(0),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"idle-0")),
            ),
            None,
        )
        .await;
    {
        let g = store_resume.streams.pin();
        let s = g.get(&sid_resume).unwrap();
        s.seal(ExtentId(1), Some(1));
        s.mark_extent_flushed(ExtentId(1), Some(Epoch(0)));
    }
    tokio::time::sleep(Duration::from_millis(5)).await;
    {
        let g = store_resume.streams.pin();
        let s = g.get(&sid_resume).unwrap();
        assert_eq!(s.evict_expired_flushed_extents(Duration::from_millis(1)), 1);
        assert_eq!(s.active_extent_id(), None);
    }
    store_resume.handle_forward_init_extent(Frame::new(
        VariableHeader::ForwardInitExtent {
            stream_id: sid_resume,
            extent_id: ExtentId(2),
            epoch: Epoch(0),
            start_offset: Offset(1),
            extent_capacity: 4096,
            cache_extents: 4,
            min_extent_capacity: 4096,
            max_extent_capacity: 4096,
            extent_growth_factor: 1,
            storage_class: StorageClass::S3,
            timestamp_type: common::types::TimestampType::LogAppendTime,
            enable_extent_pool: false,
        },
        None,
    ));
    assert!(
        !store_resume.forwarding_quarantined(sid_resume, Epoch(0)),
        "resumed ForwardInitExtent after TTL eviction must not quarantine Secondary"
    );
    let wm_resumed = store_resume
        .handle_frame(
            Frame::new(
                VariableHeader::Forward {
                    stream_id: sid_resume,
                    extent_id: ExtentId(2),
                    epoch: Epoch(0),
                    offset: Offset(1),
                    byte_pos: 0,
                    offset_span: 1,
                    timestamp_ms: 1000,
                    sequence: common::types::EntrySequence::NONE,
                },
                Some(Bytes::from_static(b"resumed-1")),
            ),
            None,
        )
        .await;
    assert!(wm_resumed.is_some());

    // 2. Sub-case B: Primary opened ExtentId(1051) via TimeBasedFlush (recorded in SM as
    //    active extent_id_from=1051) and then died. Secondary (with 0 in-memory extents
    //    and >1024 evicted extents) MUST answer SealExtentNodePrepare(Epoch(0), 1051) with
    //    (ExtentId(1050), 1049, 1050)!
    let seal_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 77,
                    stream_id,
                    epoch: Epoch(0),
                    extent_id_from: ExtentId(1051),
                    start_offset: 1050,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        !seal_resp.is_error_response(),
        "TTL-evicted Secondary must succeed on SealExtentNodePrepare for higher extent_id_from: {seal_resp:?}"
    );
    match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp {
            extent_id,
            start_offset,
            end_offset,
            ..
        } => {
            assert_eq!(extent_id, ExtentId(1050));
            assert_eq!(start_offset, 1049);
            assert_eq!(end_offset, 1050);
        }
        other => panic!("expected SealExtentNodeResp, got {other:?}"),
    }

    // Epoch isolation: querying an unregistered Epoch(1) must STILL fail closed with UnknownStream!
    let wrong_epoch_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 78,
                    stream_id,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1051),
                    start_offset: 1050,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(wrong_epoch_resp.is_error_response());
    assert_eq!(
        wrong_epoch_resp.error_code(),
        ErrorCode::UnknownStream as u16
    );
}

#[tokio::test]
async fn carbon_004_shutdown_seals_only_non_empty_standalone_s3_active_extents() {
    let mut store = ExtentNodeStore::new();
    let (update_tx, mut update_rx) = tokio::sync::mpsc::channel(16);
    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(16);
    store.set_update_tx(update_tx);
    store.set_flush_tx(flush_tx);

    let s_rf1_s3 = StreamId(740);
    let s_rf1_empty = StreamId(741);
    let s_rf1_mem = StreamId(742);
    let s_rf2_s3 = StreamId(743);

    for (sid, rf, sc, addrs) in [
        (s_rf1_s3, 1u8, StorageClass::S3, Vec::new()),
        (s_rf1_empty, 1u8, StorageClass::S3, Vec::new()),
        (s_rf1_mem, 1u8, StorageClass::Memory, Vec::new()),
        (
            s_rf2_s3,
            2u8,
            StorageClass::S3,
            vec!["127.0.0.1:19992".to_string()],
        ),
    ] {
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: sid.0,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: sid,
                    replication_factor: rf,
                    epoch: Epoch(0),
                    storage_class: sc,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 4096,
                        max_capacity: 4096,
                        scale_factor: 1,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: addrs,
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
    }

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    // Append 3 records to s_rf1_s3, 1 to s_rf1_mem, 1 to s_rf2_s3; leave s_rf1_empty at 0.
    for i in 0..3u32 {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 100 + i,
                        stream_id: s_rf1_s3,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("s3-rf1-{i}"))),
                ),
                Some(&resp_tx),
            )
            .await;
    }
    for sid in [s_rf1_mem, s_rf2_s3] {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: 200 + sid.0,
                        stream_id: sid,
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"other")),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    let sealed_count = store.seal_standalone_s3_active_extents_for_shutdown();
    assert_eq!(
        sealed_count, 1,
        "only non-empty standalone RF=1 S3 active extent must be sealed on shutdown"
    );

    let upd = update_rx
        .try_recv()
        .expect("shutdown seal must emit ExtentUpdate::Sealed");
    match upd {
        ExtentUpdate::Sealed {
            stream_id,
            sealed_extent_id,
            start_offset,
            end_offset,
            new_extent_id,
            epoch,
            ..
        } => {
            assert_eq!(stream_id, s_rf1_s3);
            assert_eq!(sealed_extent_id, ExtentId(1));
            assert_eq!(start_offset, 0);
            assert_eq!(end_offset, 3);
            assert_eq!(new_extent_id, ExtentId(0));
            assert_eq!(epoch, Epoch(0));
        }
        other => panic!("expected ExtentUpdate::Sealed, got {other:?}"),
    }
    assert!(update_rx.try_recv().is_err());

    let guard = store.streams.pin();
    assert!(!guard.get(&s_rf1_s3).unwrap().is_mutable());
    assert!(guard.get(&s_rf1_empty).unwrap().is_mutable());
    assert!(guard.get(&s_rf1_mem).unwrap().is_mutable());
    assert!(guard.get(&s_rf2_s3).unwrap().is_mutable());
}

#[tokio::test]
async fn carbon_005_seal_commit_fails_on_full_flush_tx_and_recovers_via_retry_and_reconciler() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(1);
    store.set_flush_tx(flush_tx.clone());

    let s_reconcile = StreamId(745);
    let s_retry = StreamId(746);

    for sid in [s_reconcile, s_retry] {
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: sid.0,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: sid,
                    replication_factor: 1,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 4,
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
        assert!(
            !store
                .handle_frame(reg, None)
                .await
                .unwrap()
                .is_error_response()
        );
        for i in 0..3u32 {
            let r = store
                .handle_frame(
                    Frame::new(
                        VariableHeader::Append {
                            request_id: 100 + i,
                            stream_id: sid,
                            epoch: Epoch(0),
                            offset_span: 1,
                            timestamp_ms: 0,
                            sequence: common::types::EntrySequence::NONE,
                        },
                        Some(Bytes::from(format!("rec-{i}"))),
                    ),
                    None,
                )
                .await
                .unwrap();
            assert!(!r.is_error_response());
        }
        let prep = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: 200 + sid.0,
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
        assert!(!prep.is_error_response());
    }

    // Saturate the 1-slot flush_tx channel before Phase 2 SealExtentNodeCommit arrives.
    flush_tx
        .try_send(crate::s3_flusher::FlushRequest {
            stream_id: StreamId(999),
            extent_id: ExtentId(999),
            start_offset: 0,
            end_offset: 1,
            epoch: Epoch(0),
            check_exists_before_put: false,
        })
        .unwrap();

    // 1. Both SealExtentNodeCommit calls MUST return error responses when flush_tx is full
    //    so SM retains commit_pending=1!
    for sid in [s_reconcile, s_retry] {
        let commit_err = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodeCommit {
                        request_id: 300 + sid.0,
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
            .await
            .unwrap();
        assert!(
            commit_err.is_error_response(),
            "SealExtentNodeCommit must error on saturated flush_tx so SM retries: {commit_err:?}"
        );
    }

    // Even if `s_reconcile` is subsequently demoted to Secondary at Epoch(1):
    let demote =
        register_secondary_extent_sync(&store, s_reconcile, ExtentId(2), Epoch(1), Offset(3), 4096);
    assert!(!demote.is_error_response());

    // Drain blocker -> retry SealExtentNodeCommit on `s_retry` succeeds!
    assert_eq!(flush_rx.try_recv().unwrap().stream_id, StreamId(999));
    let commit_ok = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodeCommit {
                    request_id: 400,
                    stream_id: s_retry,
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    start_offset: 0,
                    end_offset: 3,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!commit_ok.is_error_response());
    let req_retry = flush_rx
        .try_recv()
        .expect("retried SealExtentNodeCommit must enqueue FlushRequest");
    assert_eq!(req_retry.stream_id, s_retry);
    assert_eq!(req_retry.end_offset, 3);

    // And `reconcile_unflushed_extents()` recovers `s_reconcile`'s Epoch(0) extent even
    // though Epoch(0) is sealed and this node is now a Secondary at Epoch(1)!
    store.reconcile_unflushed_extents();
    let req_reconciled = flush_rx
        .try_recv()
        .expect("reconcile_unflushed_extents must recover flush-authorized sealed-epoch extent");
    assert_eq!(req_reconciled.stream_id, s_reconcile);
    assert_eq!(req_reconciled.extent_id, ExtentId(1));
    assert_eq!(req_reconciled.end_offset, 3);
    assert_eq!(req_reconciled.epoch, Epoch(0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn carbon_006_5000_streams_batched_delta_progress_skips_unchanged_and_keeps_seal_latency_sub_50ms()
 {
    use futures_util::{SinkExt, StreamExt};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};
    use tokio_util::codec::Framed;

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

    // Mock SM server: intentionally delays UpdateExtentProgressBatch by 35ms per batch
    // to prove UpdateExtentSealed runs on its own isolated socket with <50ms p99 latency!
    let batch_rpc_count = Arc::new(AtomicUsize::new(0));
    let total_entries_seen = Arc::new(AtomicUsize::new(0));
    let single_progress_seen = Arc::new(AtomicUsize::new(0));
    let secondary_entries_seen = Arc::new(AtomicUsize::new(0));

    let b_cnt = Arc::clone(&batch_rpc_count);
    let e_cnt = Arc::clone(&total_entries_seen);
    let s_cnt = Arc::clone(&single_progress_seen);
    let sec_cnt = Arc::clone(&secondary_entries_seen);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_addr = listener.local_addr().unwrap().to_string();
    let srv_task = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            let _ = sock.set_nodelay(true);
            let b_cnt = Arc::clone(&b_cnt);
            let e_cnt = Arc::clone(&e_cnt);
            let s_cnt = Arc::clone(&s_cnt);
            let sec_cnt = Arc::clone(&sec_cnt);
            tokio::spawn(async move {
                let mut framed = Framed::new(sock, rpc::codec::FrameCodec);
                while let Some(Ok(frame)) = framed.next().await {
                    match frame.variable_header {
                        VariableHeader::Connect { request_id, .. } => {
                            let _ = framed
                                .send(Frame::new(VariableHeader::ConnectAck { request_id }, None))
                                .await;
                        }
                        VariableHeader::Heartbeat { request_id, .. } => {
                            let _ = framed
                                .send(Frame::new(
                                    VariableHeader::HeartbeatAck { request_id },
                                    None,
                                ))
                                .await;
                        }
                        VariableHeader::Disconnect { request_id, .. } => {
                            let _ = framed
                                .send(Frame::new(
                                    VariableHeader::DisconnectAck { request_id },
                                    None,
                                ))
                                .await;
                        }
                        VariableHeader::UpdateExtentProgress {
                            request_id,
                            stream_id,
                            extent_id,
                            ..
                        } => {
                            s_cnt.fetch_add(1, Ordering::Relaxed);
                            let _ = framed
                                .send(Frame::new(
                                    VariableHeader::UpdateExtentAck {
                                        request_id,
                                        stream_id,
                                        extent_id,
                                        epoch_active: true,
                                    },
                                    None,
                                ))
                                .await;
                        }
                        VariableHeader::UpdateExtentProgressBatch {
                            request_id,
                            entries,
                        } => {
                            for entry in &entries {
                                if entry.stream_id.0 > 5_000 {
                                    sec_cnt.fetch_add(1, Ordering::Relaxed);
                                }
                            }
                            b_cnt.fetch_add(1, Ordering::Relaxed);
                            e_cnt.fetch_add(entries.len(), Ordering::Relaxed);
                            // Simulate slow DB batch update to prove lifecycle isolation!
                            tokio::time::sleep(Duration::from_millis(35)).await;
                            let _ = framed
                                .send(Frame::new(
                                    VariableHeader::UpdateExtentAck {
                                        request_id,
                                        stream_id: StreamId(0),
                                        extent_id: ExtentId(0),
                                        epoch_active: true,
                                    },
                                    None,
                                ))
                                .await;
                        }
                        VariableHeader::UpdateExtentSealed {
                            request_id,
                            stream_id,
                            sealed_extent_id,
                            ..
                        } => {
                            let _ = framed
                                .send(Frame::new(
                                    VariableHeader::UpdateExtentAck {
                                        request_id,
                                        stream_id,
                                        extent_id: sealed_extent_id,
                                        epoch_active: true,
                                    },
                                    None,
                                ))
                                .await;
                        }
                        _ => {}
                    }
                }
            });
        }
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
    // AND concurrently fire 20 UpdateExtentSealed lifecycle RPCs, measuring round-trip latency!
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
        "UpdateExtentSealed -> UpdateExtentAck max/p99 latency must stay < 50ms during 5,000-stream progress ticks, got {p99_ms:.2}ms"
    );

    sm_client.stop().await;
    srv_task.abort();
}

/// CARBON-012 (part 1): A delayed `ForwardChecksum` arriving on a Secondary after
/// the target extent was already legitimately evicted (e.g., via `ForwardFlushed`
/// or `cache_extents` LRU) must NOT falsely quarantine the healthy Secondary.
#[tokio::test]
async fn carbon_012_post_eviction_forward_checksum_does_not_quarantine() {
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
#[tokio::test]
async fn carbon_012_rollover_emits_forward_checksum_before_successor_init() {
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

#[tokio::test]
async fn r2_1_shutdown_seals_fenced_but_still_active_rf1_extent_and_rejects_late_prepare() {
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
    let updates = store.seal_standalone_s3_active_extents_for_shutdown_updates();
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

#[tokio::test]
async fn r2_2_shutdown_promotion_recovers_older_rf1_epoch_after_newer_register_extent() {
    let mut store = ExtentNodeStore::new();
    let (flush_tx, _flush_rx) = tokio::sync::mpsc::channel(8);
    let (update_tx, _update_rx) = tokio::sync::mpsc::channel(8);
    store.set_flush_tx(flush_tx);
    store.set_update_tx(update_tx);

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(16);
    let sid = StreamId(9102);

    // 1. Register standalone RF=1 Epoch(1) and append 4 records.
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
    for i in 0..4u32 {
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
                    Some(Bytes::from(format!("e1-{i}"))),
                ),
                Some(&resp_tx),
            )
            .await;
    }

    // 2. Phase 1 Prepare seals Epoch(1) WITHOUT delivering Phase 2 Commit.
    let prep = store
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 20,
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
        .expect("prepare response");
    assert!(!prep.is_error_response());

    // 3. Register Epoch(2) on the SAME node (replacing stream.epoch() and ReplicaInfo!).
    let _ = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 21,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(4),
                    config: StreamConfig {
                        stream_id: sid,
                        replication_factor: 1,
                        epoch: Epoch(2),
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

    // 4. R2-2: shutdown promotion MUST still discover and promote older Epoch(1)
    //    WITHOUT falsely setting FLAG_SM_SEAL_ACKED locally (R2-3).
    let updates = store.promote_standalone_pending_seal_flushes_for_shutdown();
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
            assert_eq!(*end_offset, 4);
            assert_eq!(*epoch, Epoch(1));
        }
        other => panic!("expected Sealed update for Epoch(1), got {other:?}"),
    }

    // Verify extent 1 is flush-authorized but NOT falsely marked SM_SEAL_ACKED.
    let guard = store.streams.pin();
    let stream = guard.get(&sid).unwrap();
    let (auth, acked) = stream
        .with_extent(ExtentId(1), |e| {
            (e.is_flush_authorized(), e.is_sm_seal_acked())
        })
        .unwrap();
    assert!(auth, "extent 1 must be flush-authorized after promotion");
    assert!(
        !acked,
        "R2-3: shutdown promotion must not falsely mark FLAG_SM_SEAL_ACKED before SM ACKs"
    );
}

#[tokio::test]
async fn r2_3_and_r2_4_shutdown_delivers_updates_and_flushes_with_backpressure_on_tiny_queues() {
    let mut store = ExtentNodeStore::new();
    // Deliberately tiny capacity-1 channels to prove awaited backpressure never drops!
    let (flush_tx, mut flush_rx) = tokio::sync::mpsc::channel(1);
    let (update_tx, mut update_rx) = tokio::sync::mpsc::channel(1);
    store.set_flush_tx(flush_tx);
    store.set_update_tx(update_tx);

    let (resp_tx, _resp_rx) = tokio::sync::mpsc::channel(32);

    // Create 4 standalone RF=1 S3 streams with data and prepare them (no Phase 2 Commit).
    for s in 1..=4u32 {
        let sid = StreamId(9200 + s);
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::RegisterExtent {
                        request_id: s * 10,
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
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: s * 10 + 1,
                        stream_id: sid,
                        epoch: Epoch(1),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from(format!("payload-{s}"))),
                ),
                Some(&resp_tx),
            )
            .await;
        let _ = store
            .handle_frame(
                Frame::new(
                    VariableHeader::SealExtentNodePrepare {
                        request_id: s * 10 + 2,
                        stream_id: sid,
                        epoch: Epoch(1),
                        extent_id_from: ExtentId(1),
                        start_offset: 0,
                    },
                    None,
                ),
                Some(&resp_tx),
            )
            .await;
    }

    let updates = store.promote_standalone_pending_seal_flushes_for_shutdown();
    assert_eq!(updates.len(), 4);

    // Consumer drains update_rx slowly so capacity-1 update_tx exercises backpressure (R2-3).
    let update_consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while update_rx.recv().await.is_some() {
            received += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if received == 4 {
                break;
            }
        }
        received
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    assert!(
        store
            .deliver_shutdown_sealed_updates(updates, deadline)
            .await
    );
    assert_eq!(update_consumer.await.unwrap(), 4);

    // Consumer drains flush_rx slowly so capacity-1 flush_tx exercises backpressure (R2-4).
    let flush_consumer = tokio::spawn(async move {
        let mut received = 0usize;
        while flush_rx.recv().await.is_some() {
            received += 1;
            tokio::time::sleep(Duration::from_millis(5)).await;
            if received == 4 {
                break;
            }
        }
        received
    });

    let enqueued = store
        .enqueue_all_authorized_flushes_for_shutdown(
            tokio::time::Instant::now() + Duration::from_secs(2),
        )
        .await;
    assert_eq!(enqueued, 4);
    assert_eq!(flush_consumer.await.unwrap(), 4);
}

#[tokio::test]
async fn crb_003_append_batch_rejects_oversized_entry_without_partial_commit_or_rollover() {
    use crate::extent::encode_entry_header;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(303);
    let epoch = Epoch(1);
    let max_cap = 64u32;

    // Register stream with tight max_extent_capacity = 64 bytes.
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch,
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: max_cap,
                    max_capacity: max_cap,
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
    let reg_resp = store.handle_frame(reg, None).await.unwrap();
    assert!(!reg_resp.is_error_response());

    // Build a 2-entry AppendBatch: entry 0 fits (16 + 4 = 20B <= 64B), entry 1 exceeds 64B (16 + 60 = 76B > 64B).
    let mut raw = Vec::new();
    raw.extend_from_slice(&encode_entry_header(4, 1000, 1));
    raw.extend_from_slice(b"good");
    raw.extend_from_slice(&encode_entry_header(60, 2000, 1));
    raw.extend_from_slice(&[b'x'; 60]);

    let batch_req = Frame::new(
        VariableHeader::AppendBatch {
            request_id: 2,
            stream_id,
            epoch,
            entry_count: 2,
            sequences: Vec::new(),
        },
        Some(Bytes::from(raw)),
    );
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel(4);
    let immediate = store.handle_frame(batch_req, Some(&resp_tx)).await;
    let resp = match immediate {
        Some(f) => f,
        None => tokio::time::timeout(Duration::from_secs(2), resp_rx.recv())
            .await
            .expect("oversized AppendBatch must return promptly")
            .unwrap(),
    };
    assert!(
        resp.is_error_response(),
        "oversized AppendBatch must return AppendAckError, got {:?}",
        resp.variable_header
    );

    // Verify atomic rejection: entry 0 was NOT partially committed and ExtentId(1) did NOT roll over!
    let streams = store.streams.pin();
    let stream = streams.get(&stream_id).unwrap();
    assert_eq!(stream.active_extent_id(), Some(ExtentId(1)));
    assert_eq!(stream.max_offset(), Offset(0));
}

/// Regression test for `KB-001`: On an RF=2 Primary, local appends must remain invisible to
/// `Read` and `QueryOffset` (returning `high_watermark = 0` and 0 entries) until a Secondary
/// `Watermark` advances the quorum-committed frontier in `AckQueue`.
#[tokio::test]
async fn rf2_primary_read_and_query_offset_hide_unquorumed_appends_until_watermark() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(777);
    let epoch = Epoch(1);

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
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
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
    let reg_resp = store.handle_frame(reg, None).await.unwrap();
    assert!(!reg_resp.is_error_response());

    // Append 1 entry spanning 3 logical offsets (offsets 0..3). Without a downstream Secondary
    // Watermark, the record sits in Primary's local arena (`max_offset() == 3`), NOT quorum-acked!
    let (resp_tx, mut resp_rx) = tokio::sync::mpsc::channel(4);
    let append = Frame::new(
        VariableHeader::Append {
            request_id: 2,
            stream_id,
            epoch,
            offset_span: 3,
            timestamp_ms: 12345,
            sequence: common::types::EntrySequence::NONE,
        },
        Some(Bytes::from_static(b"unquorumed-batch")),
    );
    let immediate = store.handle_frame(append, Some(&resp_tx)).await;
    assert!(
        immediate.is_none(),
        "RF=2 append must defer ACK until quorum"
    );

    // Local arena wrote it, so max_offset() == 3, but quorum_committed_offset == 0.
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        assert_eq!(stream.max_offset(), Offset(3));
        assert_eq!(stream.quorum_committed_offset(epoch, false), Offset(0));
    }

    // QueryOffset must return 0 (quorum HWM), NOT 3!
    let qo = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 3,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(qo.offset(), Offset(0));

    // Read(offset=0) must return 0 entries and high_watermark=0!
    let rd_before = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 4,
                    stream_id,
                    extent_id: ExtentId(1),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_before.variable_header {
        VariableHeader::ReadResp {
            entry_count,
            high_watermark,
            ..
        } => {
            assert_eq!(entry_count, 0, "unquorumed append must NOT be readable");
            assert_eq!(high_watermark, Offset(0));
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }

    // Simulate Secondary Watermark(offset=2) confirming offsets 0..=2 (exclusive end = 3).
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let aq = stream.ack_queue().expect("AckQueue initialized");
        let _ = aq.update_watermark(epoch, ExtentId(1), 0, 2);
    }
    let ack = resp_rx
        .try_recv()
        .expect("AppendAck delivered after quorum");
    assert!(!ack.is_error_response());

    // Now QueryOffset == 3 and Read(0) returns the entry with high_watermark == 3!
    let qo_after = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 5,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(qo_after.offset(), Offset(3));

    let rd_after = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 6,
                    stream_id,
                    extent_id: ExtentId(1),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_after.variable_header {
        VariableHeader::ReadResp {
            entry_count,
            high_watermark,
            ..
        } => {
            assert_eq!(entry_count, 1);
            assert_eq!(high_watermark, Offset(3));
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }

    // DeleteStream fails closed if S3 keys are requested on an EN without S3 configured (`KB2-003`).
    let del_s3_fail = store
        .handle_frame(
            Frame::new(
                VariableHeader::DeleteStream {
                    request_id: 7,
                    stream_id,
                    s3_keys: vec![format!("default/data/{}/0_3.dat", stream_id.0)],
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(
        del_s3_fail.is_error_response(),
        "DeleteStream must fail closed when S3 keys cannot be deleted"
    );
    assert!(store.streams.pin().get(&stream_id).is_some());

    // DeleteStream with empty S3 keys evicts in-memory stream and replica state immediately (`KB-004`).
    let del_resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::DeleteStream {
                    request_id: 8,
                    stream_id,
                    s3_keys: Vec::new(),
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!del_resp.is_error_response());
    assert!(store.streams.pin().get(&stream_id).is_none());
    assert!(store.replicas.pin().get(&stream_id).is_none());
}

/// Regression test for `KBC-002`: `QueryOffset { require_active_primary: true }` returns
/// `NotPrimary` on both a Secondary replica and a sealed former Primary, and `ReadResp` reports
/// `is_active_primary = false` once an extent is sealed so brokers invalidate stale caches.
#[tokio::test]
async fn query_offset_require_active_primary_rejects_secondary_and_sealed_primary() {
    let store = Arc::new(ExtentNodeStore::new());
    let stream_id = StreamId(778);

    // 1. Register as Secondary (role = ROLE_SECONDARY) at epoch 1.
    let reg_sec = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: common::types::ROLE_SECONDARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 2,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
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
    assert!(
        !store
            .handle_frame(reg_sec, None)
            .await
            .unwrap()
            .is_error_response()
    );

    // Strict primary QueryOffset on a Secondary MUST fail with NotPrimary!
    let qo_sec = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 2,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(qo_sec.is_error_response());
    assert_eq!(qo_sec.error_code(), ErrorCode::NotPrimary as u16);

    // 2. Promote to Primary at epoch 2, then seal epoch 2 -> must return NotPrimary & is_active_primary=false!
    let reg_pri = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 3,
            extent_id: ExtentId(2),
            role: common::types::ROLE_PRIMARY,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(2),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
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
    assert!(
        !store
            .handle_frame(reg_pri, None)
            .await
            .unwrap()
            .is_error_response()
    );

    // Seal epoch 2 via SealExtentNodePrepare.
    let seal = Frame::new(
        VariableHeader::SealExtentNodePrepare {
            request_id: 4,
            stream_id,
            epoch: Epoch(2),
            extent_id_from: ExtentId(2),
            start_offset: 0,
        },
        None,
    );
    assert!(
        !store
            .handle_frame(seal, None)
            .await
            .unwrap()
            .is_error_response()
    );

    let qo_sealed = store
        .handle_frame(
            Frame::new(
                VariableHeader::QueryOffset {
                    request_id: 5,
                    stream_id,
                    require_active_primary: true,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(qo_sealed.is_error_response());
    assert_eq!(qo_sealed.error_code(), ErrorCode::NotPrimary as u16);

    let rd_sealed = store
        .handle_frame(
            Frame::new(
                VariableHeader::Read {
                    request_id: 6,
                    stream_id,
                    extent_id: ExtentId(2),
                    offset: Offset(0),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 64 * 1024,
                    s3_key: None,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    match rd_sealed.variable_header {
        VariableHeader::ReadResp {
            extent_sealed,
            is_active_primary,
            ..
        } => {
            assert!(extent_sealed);
            assert!(!is_active_primary);
        }
        other => panic!("expected ReadResp, got {other:?}"),
    }
}

fn pack_test_batch_entries(entries: &[(&[u8], u64, u32)]) -> Bytes {
    use bytes::{BufMut, BytesMut};
    let mut buf = BytesMut::new();
    for &(payload, ts, span) in entries {
        buf.put_u32(payload.len() as u32);
        buf.put_u64(ts);
        buf.put_u32(span);
        buf.extend_from_slice(payload);
    }
    buf.freeze()
}

#[tokio::test]
async fn idempotent_append_batch_dedup_prefix_strip_atomic_reject_and_seal_handoff() {
    use common::types::EntrySequence;

    let store1 = ExtentNodeStore::new();
    let stream_id = StreamId(777);
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(10),
            config: StreamConfig {
                stream_id,
                replication_factor: 1,
                epoch: Epoch(1),
                storage_class: StorageClass::Memory,
                timestamp_type: common::types::TimestampType::CreateTime,
                policy: ExtentPolicy {
                    cache: 4,
                    min_capacity: 64 * 1024,
                    max_capacity: 64 * 1024,
                    scale_factor: 2,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 10,
            producer_state: None,
        },
        None,
    );
    store1.handle_frame(reg, None).await;

    // 1. Unknown producer with non-zero base_seq -> UnknownProducerId with inline trim_offset=10.
    let err = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 1,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"bad", 1000, 1)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(err.error_code(), ErrorCode::UnknownProducerId as u16);
    assert_eq!(err.trim_offset(), 10);

    // 2. Append 2-entry batch (seq 0..2, seq 2..5) -> base_offset=10, span=5.
    let seqs_0_1 = vec![
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 2,
        },
    ];
    let p01 = pack_test_batch_entries(&[(b"b0", 1000, 2), (b"b1", 1010, 3)]);
    let ack1 = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: seqs_0_1.clone(),
                },
                Some(p01.clone()),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack1.is_error_response());
    assert_eq!(ack1.offset(), Offset(10));
    assert_eq!(ack1.offset_span(), 5);
    assert_eq!(ack1.trim_offset(), 10);

    // 3. Exact retry -> returns same base_offset=10 and does NOT advance stream offset!
    let ack_dup = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: seqs_0_1,
                },
                Some(p01),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_dup.is_error_response());
    assert_eq!(ack_dup.offset(), Offset(10));
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(15)
    );

    // 4. Prefix-duplicate (seq=2..5) + new suffix (seq=5..7) strips duplicate and appends only suffix!
    let ack_prefix = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 5,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 2,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 5,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"b1", 1010, 3),
                    (b"b2", 1020, 2),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_prefix.is_error_response());
    assert_eq!(ack_prefix.offset(), Offset(12));
    assert_eq!(ack_prefix.offset_span(), 5);
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );

    // 5. Atomic reject when 2nd entry is out of order (0 bytes written!).
    let err_ooo = store1
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 6,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 7,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 99,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"ok", 1030, 1),
                    (b"gap", 1040, 1),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(err_ooo.error_code(), ErrorCode::OutOfOrderSequence as u16);
    assert_eq!(
        store1.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );

    // 6. Seal store1 -> carry producer_state snapshot into fresh store2 via RegisterExtent(epoch=2).
    let seal_resp = store1
        .handle_frame(
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: 7,
                    stream_id,
                    epoch: Epoch(1),
                    extent_id_from: ExtentId(1),
                    start_offset: 10,
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    let snap = match seal_resp.variable_header {
        VariableHeader::SealExtentNodeResp {
            end_offset,
            producer_state,
            ..
        } => {
            assert_eq!(end_offset, 17);
            producer_state.expect("non-empty producer_state snapshot")
        }
        other => panic!("expected SealExtentNodeResp, got {other:?}"),
    };

    let store2 = ExtentNodeStore::new();
    store2
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 8,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(17),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(2),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 1020,
                    trim_offset: 10,
                    producer_state: Some(snap),
                },
                None,
            ),
            None,
        )
        .await;

    // Retrying seq=5..7 on fresh store2 deduplicates and returns original offset 15!
    let ack_handoff_dup = store2
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 9,
                    stream_id,
                    epoch: Epoch(2),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 5,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"b2", 1020, 2)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!ack_handoff_dup.is_error_response());
    assert_eq!(ack_handoff_dup.offset(), Offset(15));
    assert_eq!(
        store2.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(17)
    );
}

#[tokio::test]
async fn idempotent_rf2_duplicate_ack_gates_on_quorum_watermark() {
    use common::types::EntrySequence;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(778);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 2,
                        epoch: Epoch(1),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: vec!["127.0.0.1:9999".to_string()],
                    timestamp_floor_ms: 0,
                    trim_offset: 0,
                    producer_state: None,
                },
                None,
            ),
            None,
        )
        .await;

    let (resp_tx, mut resp_rx) = mpsc::channel::<Frame>(8);
    let payload = pack_test_batch_entries(&[(b"hello", 1000, 3)]);
    let seqs = vec![EntrySequence {
        producer_id: 2000,
        producer_epoch: 0,
        base_sequence: 0,
    }];

    // First send (un-quorumed yet): deferred in AckQueue.
    let r1 = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 10,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: seqs.clone(),
                },
                Some(payload.clone()),
            ),
            Some(&resp_tx),
        )
        .await;
    assert!(r1.is_none());
    assert!(resp_rx.try_recv().is_err());

    // Duplicate retry BEFORE watermark arrives: MUST ALSO wait for quorum!
    let r2 = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 11,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: seqs,
                },
                Some(payload),
            ),
            Some(&resp_tx),
        )
        .await;
    assert!(r2.is_none());
    assert!(
        resp_rx.try_recv().is_err(),
        "duplicate retry must not ACK before quorum watermark"
    );

    // Secondary watermark reaches offset 2 (covers [0..3)): both original and duplicate drain!
    {
        let guard = store.streams.pin();
        let stream = guard.get(&stream_id).unwrap();
        let aq = stream.ack_queue().unwrap();
        aq.update_watermark(Epoch(1), ExtentId(1), 0, 2);
    }

    let ack1 = resp_rx.try_recv().expect("original ACK drained");
    let ack2 = resp_rx.try_recv().expect("duplicate ACK drained");
    assert_eq!(ack1.request_id(), 10);
    assert_eq!(ack1.offset(), Offset(0));
    assert_eq!(ack2.request_id(), 11);
    assert_eq!(ack2.offset(), Offset(0));
}

#[tokio::test]
async fn register_extent_rejects_corrupt_producer_state_snapshot() {
    use common::types::EntrySequence;

    // Build a valid snapshot, then corrupt its CRC byte (`IDP-003`).
    let mut tbl = crate::producer_state::ProducerStateTable::new();
    tbl.record_committed(
        EntrySequence {
            producer_id: 1000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        0,
        2,
        1000,
        100,
        0,
    );
    let mut bad_blob = tbl.encode_snapshot(None, 100, 0).unwrap().to_vec();
    *bad_blob.last_mut().unwrap() ^= 0xFF;

    let store = ExtentNodeStore::new();
    let stream_id = StreamId(779);
    let resp = store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(2),
                    role: 0,
                    start_offset: Offset(2),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(2),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
                            scale_factor: 2,
                            enable_extent_pool: false,
                        },
                    },
                    replica_addrs: Vec::new(),
                    timestamp_floor_ms: 1000,
                    trim_offset: 0,
                    producer_state: Some(Bytes::from(bad_blob)),
                },
                None,
            ),
            None,
        )
        .await
        .unwrap();
    assert!(resp.is_error_response());
    assert_eq!(resp.error_code(), ErrorCode::InternalError as u16);
    assert!(
        store.replicas.pin().get(&stream_id).is_none(),
        "failed RegisterExtent must not publish ReplicaInfo"
    );
    assert!(
        store.streams.pin().get(&stream_id).is_none(),
        "failed RegisterExtent must not leave half-initialized Stream"
    );
}

#[tokio::test]
async fn idempotent_non_contiguous_prefix_duplicate_batch_is_rejected() {
    use common::types::EntrySequence;

    // IDP-004: Producer A writes [0..2), Producer B writes [2..3). A multi-entry AppendBatch
    // carrying [A.seq=0 (dup at 0..2), A.seq=2 (new)] would span across Producer B's offset 2
    // and must be rejected with OutOfOrderSequence (0 bytes written).
    let store = ExtentNodeStore::new();
    let stream_id = StreamId(780);
    store
        .handle_frame(
            Frame::new(
                VariableHeader::RegisterExtent {
                    request_id: 1,
                    extent_id: ExtentId(1),
                    role: 0,
                    start_offset: Offset(0),
                    config: StreamConfig {
                        stream_id,
                        replication_factor: 1,
                        epoch: Epoch(1),
                        storage_class: StorageClass::Memory,
                        timestamp_type: common::types::TimestampType::CreateTime,
                        policy: ExtentPolicy {
                            cache: 4,
                            min_capacity: 64 * 1024,
                            max_capacity: 64 * 1024,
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
            ),
            None,
        )
        .await;

    // Producer A: offset [0..2)
    let r_a = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 2,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 1000,
                        producer_epoch: 0,
                        base_sequence: 0,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"a0", 1000, 2)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!r_a.is_error_response());
    assert_eq!(r_a.offset(), Offset(0));

    // Producer B: offset [2..3)
    let r_b = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 3,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 1,
                    sequences: vec![EntrySequence {
                        producer_id: 2000,
                        producer_epoch: 0,
                        base_sequence: 0,
                    }],
                },
                Some(pack_test_batch_entries(&[(b"b0", 1005, 1)])),
            ),
            None,
        )
        .await
        .unwrap();
    assert!(!r_b.is_error_response());
    assert_eq!(r_b.offset(), Offset(2));

    // Multi-entry [A.seq=0 (dup), A.seq=2 (new)] is non-contiguous across B -> rejected with 0 bytes written!
    let r_non_contig = store
        .handle_frame(
            Frame::new(
                VariableHeader::AppendBatch {
                    request_id: 4,
                    stream_id,
                    epoch: Epoch(1),
                    entry_count: 2,
                    sequences: vec![
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 0,
                        },
                        EntrySequence {
                            producer_id: 1000,
                            producer_epoch: 0,
                            base_sequence: 2,
                        },
                    ],
                },
                Some(pack_test_batch_entries(&[
                    (b"a0", 1000, 2),
                    (b"a1", 1010, 2),
                ])),
            ),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        r_non_contig.error_code(),
        ErrorCode::OutOfOrderSequence as u16
    );
    assert_eq!(
        store.streams.pin().get(&stream_id).unwrap().max_offset(),
        Offset(3)
    );
}
