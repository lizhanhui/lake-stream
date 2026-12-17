mod arena_budget_and_eviction;
mod basic_and_register;
mod extra_cases;
mod journal_s3;
mod query_offset_and_idempotent;
mod quorum_rollover_and_shutdown;
mod replication_and_concurrency;
mod roles_and_quarantine;
mod s3_backpressure_and_checksums;
mod seal_and_flush;
mod seal_commit_and_rollover;
mod shutdown_and_failover;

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
pub(super) fn test_config(stream_id: u32, replication_factor: u8) -> StreamConfig {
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
pub(super) fn register_secondary_extent_sync(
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
    use futures_util::FutureExt;
    store
        .handle_register_extent(Frame::new(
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
        .now_or_never()
        .expect("sync test registration completes without awaiting")
}

/// Register a stream on the ExtentNode via RegisterExtent (RF=1, Primary, no secondaries).
/// This is the production path: StreamManager assigns a stream_id and sends RegisterExtent.
pub(super) async fn register_stream(
    store: &ExtentNodeStore,
    stream_id: u32,
    req_id: u32,
) -> StreamId {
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

pub(super) async fn register_stream_at_epoch(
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

// ── Helper: append N records to a stream ─────────────────────────────────

/// Append `n` records to the given stream and return the last offset.
pub(super) async fn append_n(store: &ExtentNodeStore, sid: StreamId, n: u32) -> Offset {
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
pub(super) async fn seal_via_rpc(
    store: &ExtentNodeStore,
    sid: StreamId,
    extent_id: ExtentId,
) -> u64 {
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

pub(super) fn pack_test_batch_entries(entries: &[(&[u8], u64, u32)]) -> Bytes {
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
