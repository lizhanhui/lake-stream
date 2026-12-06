use bytes::{Buf, Bytes, BytesMut};
use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, ExtentInfo, ExtentPolicy, ExtentProgressEntry,
    ExtentState, ExtentSummary, FLAG_RESPONSE, FLAG_RESPONSE_ERROR, FLAG_SYSTEM_TICK,
    FRAME_LENGTH_FIELD_LEN, HealReplicaAction, IsolateMode, IsolateNodeResult,
    METADATA_LENGTH_FIELD_LEN, NodeDetail, NodeMetrics, NodeState, Offset, PROTOCOL_VERSION,
    ReplicaDetail, StorageClass, StreamConfig, StreamId, TimestampType,
};

use super::{FixedHeader, Frame, MAX_FRAME_BODY_LEN, VariableHeader};
use crate::fb::lake_stream::rpc as fb;

#[inline]
fn from_fb_storage_class(sc: fb::StorageClass) -> Result<StorageClass, StorageError> {
    StorageClass::from_u8(sc.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown StorageClass value: {}", sc.0),
        }
        .build()
    })
}

#[inline]
fn from_fb_timestamp_type(tt: fb::TimestampType) -> Result<TimestampType, StorageError> {
    TimestampType::from_u8(tt.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown TimestampType value: {}", tt.0),
        }
        .build()
    })
}

#[inline]
fn from_fb_extent_state(state: fb::ExtentState) -> ExtentState {
    ExtentState::from_u8(state.0).unwrap_or(ExtentState::Unspecified)
}

#[inline]
fn from_fb_node_state(state: fb::NodeState) -> NodeState {
    NodeState::from_u8(state.0).unwrap_or(NodeState::Unspecified)
}

#[inline]
fn from_fb_isolate_mode(mode: fb::IsolateMode) -> IsolateMode {
    IsolateMode::from_u8(mode.0).unwrap_or(IsolateMode::Planned)
}

#[inline]
fn from_fb_heal_replica_action(
    action: fb::HealReplicaAction,
) -> Result<HealReplicaAction, StorageError> {
    HealReplicaAction::from_u8(action.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown HealReplicaAction value: {}", action.0),
        }
        .build()
    })
}

#[inline]
fn from_fb_node_metrics(m: Option<fb::NodeMetrics<'_>>) -> NodeMetrics {
    match m {
        Some(m) => NodeMetrics {
            available_memory_bytes: m.available_memory_bytes(),
            total_memory_bytes: m.total_memory_bytes(),
            appends_per_sec: m.appends_per_sec(),
            active_extent_count: m.active_extent_count(),
            bytes_written_per_sec: m.bytes_written_per_sec(),
        },
        None => NodeMetrics::default(),
    }
}

fn from_fb_node_detail(n: fb::NodeDetail<'_>) -> NodeDetail {
    NodeDetail {
        node_id: n.node_id().unwrap_or_default().to_string(),
        addr: n.addr().unwrap_or_default().to_string(),
        state: from_fb_node_state(n.state()),
        availability_zone: n.availability_zone().unwrap_or_default().to_string(),
        placement_group: n.placement_group().unwrap_or_default().to_string(),
        incarnation_id: n.incarnation_id(),
        heartbeat_interval_ms: n.heartbeat_interval_ms(),
        last_heartbeat_age_ms: n.last_heartbeat_age_ms(),
        metrics: n.metrics().map(|m| from_fb_node_metrics(Some(m))),
        active_primary_count: n.active_primary_count(),
        active_secondary_count: n.active_secondary_count(),
        unflushed_sealed_s3_count: n.unflushed_sealed_s3_count(),
        at_risk_sealed_s3_count: n.at_risk_sealed_s3_count(),
        drain_safe: n.drain_safe(),
    }
}

fn from_fb_node_details(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::NodeDetail<'_>>>>,
) -> Vec<NodeDetail> {
    match vec {
        Some(v) => v.iter().map(from_fb_node_detail).collect(),
        None => Vec::new(),
    }
}

fn from_fb_extent_summaries(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::ExtentSummary<'_>>>>,
) -> Vec<ExtentSummary> {
    match vec {
        Some(v) => v
            .iter()
            .map(|s| ExtentSummary {
                extent_id: ExtentId(s.extent_id()),
                start_offset: s.start_offset(),
                end_offset: s.end_offset(),
                state: from_fb_extent_state(s.state()),
                first_timestamp_ms: s.first_timestamp_ms(),
                max_timestamp_ms: s.max_timestamp_ms(),
            })
            .collect(),
        None => Vec::new(),
    }
}

fn from_fb_extent_infos(
    vec: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<fb::ExtentInfo<'_>>>>,
) -> Vec<ExtentInfo> {
    match vec {
        Some(v) => v
            .iter()
            .map(|ext| {
                let replicas = match ext.replicas() {
                    Some(reps) => reps
                        .iter()
                        .map(|r| ReplicaDetail {
                            node_addr: r.node_addr().unwrap_or_default().to_string(),
                            role: r.role(),
                            is_alive: r.is_alive(),
                        })
                        .collect(),
                    None => Vec::new(),
                };
                let s3_key = ext.s3_key().filter(|s| !s.is_empty()).map(str::to_string);
                ExtentInfo {
                    extent_id: ext.extent_id(),
                    start_offset: ext.start_offset(),
                    end_offset: ext.end_offset(),
                    state: from_fb_extent_state(ext.state()),
                    epoch: Epoch(ext.epoch()),
                    replicas,
                    s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms(),
                    max_timestamp_ms: ext.max_timestamp_ms(),
                }
            })
            .collect(),
        None => Vec::new(),
    }
}

#[inline]
fn from_fb_error_code(code: fb::ErrorCode) -> Result<ErrorCode, StorageError> {
    ErrorCode::from_u16(code.0).ok_or_else(|| {
        InvalidFrameSnafu {
            message: format!("unknown ErrorCode value: {}", code.0),
        }
        .build()
    })
}

#[inline]
fn from_fb_policy(p: Option<&fb::ExtentPolicy>) -> ExtentPolicy {
    match p {
        Some(p) => ExtentPolicy {
            cache: p.cache(),
            min_capacity: p.min_capacity(),
            max_capacity: p.max_capacity(),
            scale_factor: p.scale_factor(),
            enable_extent_pool: p.enable_extent_pool(),
        },
        None => ExtentPolicy::default(),
    }
}

fn from_fb_sequences(
    vec: Option<flatbuffers::Vector<'_, fb::EntrySequenceMeta>>,
) -> Vec<EntrySequence> {
    match vec {
        Some(v) => v
            .iter()
            .map(|s| EntrySequence {
                producer_id: s.producer_id(),
                producer_epoch: s.producer_epoch(),
                base_sequence: s.base_sequence(),
            })
            .collect(),
        None => Vec::new(),
    }
}

fn from_fb_bytes(vec: Option<flatbuffers::Vector<'_, u8>>) -> Option<Bytes> {
    vec.filter(|v| !v.is_empty())
        .map(|v| Bytes::copy_from_slice(v.bytes()))
}

impl Frame {
    /// Decode a length-field FlatBuffers frame from `src`:
    ///
    /// `[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`
    ///
    /// Returns `Ok(None)` when more bytes are needed. Enforces [`MAX_FRAME_BODY_LEN`]
    /// before reserving memory, verifies the FlatBuffers payload with `flatbuffers::root`,
    /// and slices the trailing binary bulk payload zero-copy into `Option<Bytes>`.
    pub fn decode(src: &mut BytesMut) -> Result<Option<Frame>, StorageError> {
        if src.len() < FRAME_LENGTH_FIELD_LEN {
            return Ok(None);
        }

        let frame_len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if frame_len < METADATA_LENGTH_FIELD_LEN {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "frame_length {frame_len} is smaller than metadata_length field ({METADATA_LENGTH_FIELD_LEN})"
                ),
            }
            .build());
        }
        if frame_len > MAX_FRAME_BODY_LEN {
            return Err(InvalidFrameSnafu {
                message: format!("frame_length {frame_len} exceeds maximum {MAX_FRAME_BODY_LEN}"),
            }
            .build());
        }

        let total_len = FRAME_LENGTH_FIELD_LEN + frame_len;
        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        // Read metadata_length and decode FlatBuffers metadata directly in-place
        // from `&src[..]` so frames without a bulk payload (AppendAck, Watermark, etc.)
        // perform zero `BytesMut::split_to` refcount splits.
        let metadata_len = u32::from_be_bytes([
            src[FRAME_LENGTH_FIELD_LEN],
            src[FRAME_LENGTH_FIELD_LEN + 1],
            src[FRAME_LENGTH_FIELD_LEN + 2],
            src[FRAME_LENGTH_FIELD_LEN + 3],
        ]) as usize;
        let max_metadata_len = frame_len - METADATA_LENGTH_FIELD_LEN;
        if metadata_len == 0 || metadata_len > max_metadata_len {
            src.advance(total_len);
            return Err(InvalidFrameSnafu {
                message: format!(
                    "invalid metadata_length {metadata_len} for remaining frame bytes {max_metadata_len}"
                ),
            }
            .build());
        }

        let meta_start = FRAME_LENGTH_FIELD_LEN + METADATA_LENGTH_FIELD_LEN;
        let meta_end = meta_start + metadata_len;
        let bulk_len = total_len - meta_end;

        let (variable_header, opcode, flags, error_message) = {
            let metadata_slice = &src[meta_start..meta_end];
            if !fb::frame_metadata_buffer_has_identifier(metadata_slice) {
                src.advance(total_len);
                return Err(InvalidFrameSnafu {
                    message: "invalid FlatBuffers frame identifier (expected LSTR)",
                }
                .build());
            }

            let meta = fb::root_as_frame_metadata(metadata_slice).map_err(|e| {
                InvalidFrameSnafu {
                    message: format!("FlatBuffers verification failed: {e}"),
                }
                .build()
            })?;

            let version = meta.version();
            if version != PROTOCOL_VERSION {
                return Err(InvalidFrameSnafu {
                    message: format!("unsupported protocol version: {version}"),
                }
                .build());
            }

            let raw_flags = meta.flags();
            if raw_flags & FLAG_RESPONSE_ERROR != 0 && raw_flags & FLAG_RESPONSE != 0 {
                return Err(InvalidFrameSnafu {
                    message: format!("invalid flag combination: {raw_flags:#04x}"),
                }
                .build());
            }

            let variable_header = Self::decode_fb_message(&meta)?;
            let opcode = variable_header.opcode();
            let flags = match &variable_header {
                VariableHeader::Append { .. } => raw_flags & FLAG_SYSTEM_TICK,
                _ => 0,
            };
            let error_message = meta
                .error_message()
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            (variable_header, opcode, flags, error_message)
        };

        // Advance past frame header + FlatBuffers metadata; only split_to if bulk bytes exist.
        src.advance(meta_end);
        let payload = if bulk_len == 0 {
            None
        } else {
            // Zero-copy slice directly from the socket read buffer.
            Some(src.split_to(bulk_len).freeze())
        };

        let mut frame = Frame {
            header: FixedHeader {
                opcode,
                version: PROTOCOL_VERSION,
                flags,
            },
            variable_header,
            payload,
            error_message,
        };
        // Populate canonical computed flags on FixedHeader for consistency.
        frame.header.flags = frame.flags();
        Ok(Some(frame))
    }

    fn decode_fb_message(meta: &fb::FrameMetadata<'_>) -> Result<VariableHeader, StorageError> {
        let missing = || {
            InvalidFrameSnafu {
                message: "missing FlatBuffers message table for union tag",
            }
            .build()
        };

        let vh = match meta.message_type() {
            fb::Message::Append => {
                let m = meta.message_as_append().ok_or_else(missing)?;
                VariableHeader::Append {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    offset_span: m.offset_span(),
                    timestamp_ms: m.timestamp_ms(),
                    sequence: EntrySequence {
                        producer_id: m.producer_id(),
                        producer_epoch: m.producer_epoch(),
                        base_sequence: m.base_sequence(),
                    },
                }
            }
            fb::Message::AppendAck => {
                let m = meta.message_as_append_ack().ok_or_else(missing)?;
                VariableHeader::AppendAck {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    offset: Offset(m.offset()),
                    offset_span: m.offset_span(),
                    timestamp_ms: m.timestamp_ms(),
                    trim_offset: m.trim_offset(),
                }
            }
            fb::Message::AppendAckError => {
                let m = meta.message_as_append_ack_error().ok_or_else(missing)?;
                VariableHeader::AppendAckError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                    trim_offset: m.trim_offset(),
                }
            }
            fb::Message::AppendBatch => {
                let m = meta.message_as_append_batch().ok_or_else(missing)?;
                VariableHeader::AppendBatch {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    entry_count: m.entry_count(),
                    sequences: from_fb_sequences(m.sequences()),
                }
            }
            fb::Message::AppendBatchAck => {
                let m = meta.message_as_append_batch_ack().ok_or_else(missing)?;
                VariableHeader::AppendBatchAck {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    base_offset: Offset(m.base_offset()),
                    entry_count: m.entry_count(),
                    offset_span: m.offset_span(),
                    timestamp_ms: m.timestamp_ms(),
                    timestamp_type: from_fb_timestamp_type(m.timestamp_type())?,
                    trim_offset: m.trim_offset(),
                }
            }
            fb::Message::Read => {
                let m = meta.message_as_read().ok_or_else(missing)?;
                let s3_key = m.s3_key().filter(|s| !s.is_empty()).map(|s| s.to_string());
                VariableHeader::Read {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    offset: Offset(m.offset()),
                    max_entries: m.max_entries(),
                    max_offset: m.max_offset(),
                    max_bytes: m.max_bytes(),
                    s3_key,
                }
            }
            fb::Message::ReadResp => {
                let m = meta.message_as_read_resp().ok_or_else(missing)?;
                VariableHeader::ReadResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    base_offset: Offset(m.base_offset()),
                    entry_count: m.entry_count(),
                    high_watermark: Offset(m.high_watermark()),
                    extent_sealed: m.extent_sealed(),
                    is_active_primary: m.is_active_primary(),
                }
            }
            fb::Message::ReadRespError => {
                let m = meta.message_as_read_resp_error().ok_or_else(missing)?;
                VariableHeader::ReadRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    offset: Offset(m.offset()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::SealStreamManagerRequest => {
                let m = meta
                    .message_as_seal_stream_manager_request()
                    .ok_or_else(missing)?;
                VariableHeader::SealStreamManagerRequest {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                }
            }
            fb::Message::SealStreamManagerResp => {
                let m = meta
                    .message_as_seal_stream_manager_resp()
                    .ok_or_else(missing)?;
                VariableHeader::SealStreamManagerResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                    new_epoch: Epoch(m.new_epoch()),
                    primary_addr: Bytes::copy_from_slice(
                        m.primary_addr().unwrap_or_default().as_bytes(),
                    ),
                }
            }
            fb::Message::SealStreamManagerRespError => {
                let m = meta
                    .message_as_seal_stream_manager_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::SealStreamManagerRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::SealExtentNodePrepare => {
                let m = meta
                    .message_as_seal_extent_node_prepare()
                    .ok_or_else(missing)?;
                VariableHeader::SealExtentNodePrepare {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id_from: ExtentId(m.extent_id_from()),
                    start_offset: m.start_offset(),
                }
            }
            fb::Message::SealExtentNodeResp => {
                let m = meta
                    .message_as_seal_extent_node_resp()
                    .ok_or_else(missing)?;
                VariableHeader::SealExtentNodeResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    start_offset: m.start_offset(),
                    end_offset: m.end_offset(),
                    predecessors: from_fb_extent_summaries(m.predecessors()),
                    first_timestamp_ms: m.first_timestamp_ms(),
                    max_timestamp_ms: m.max_timestamp_ms(),
                    producer_state: from_fb_bytes(m.producer_state()),
                }
            }
            fb::Message::SealExtentNodeRespError => {
                let m = meta
                    .message_as_seal_extent_node_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::SealExtentNodeRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::SealExtentNodeCommit => {
                let m = meta
                    .message_as_seal_extent_node_commit()
                    .ok_or_else(missing)?;
                VariableHeader::SealExtentNodeCommit {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    start_offset: m.start_offset(),
                    end_offset: m.end_offset(),
                }
            }
            fb::Message::SealExtentNodeCommitResp => {
                let m = meta
                    .message_as_seal_extent_node_commit_resp()
                    .ok_or_else(missing)?;
                VariableHeader::SealExtentNodeCommitResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                }
            }
            fb::Message::CreateStream => {
                let m = meta.message_as_create_stream().ok_or_else(missing)?;
                VariableHeader::CreateStream {
                    request_id: m.request_id(),
                    stream_name: Bytes::copy_from_slice(
                        m.stream_name().unwrap_or_default().as_bytes(),
                    ),
                    replication_factor: m.replication_factor(),
                    storage_class: from_fb_storage_class(m.storage_class())?,
                    timestamp_type: from_fb_timestamp_type(m.timestamp_type())?,
                    policy: from_fb_policy(m.policy()),
                }
            }
            fb::Message::CreateStreamResp => {
                let m = meta.message_as_create_stream_resp().ok_or_else(missing)?;
                VariableHeader::CreateStreamResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    primary_addr: Bytes::copy_from_slice(
                        m.primary_addr().unwrap_or_default().as_bytes(),
                    ),
                }
            }
            fb::Message::CreateStreamRespError => {
                let m = meta
                    .message_as_create_stream_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::CreateStreamRespError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::QueryOffset => {
                let m = meta.message_as_query_offset().ok_or_else(missing)?;
                VariableHeader::QueryOffset {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    require_active_primary: m.require_active_primary(),
                }
            }
            fb::Message::QueryOffsetResp => {
                let m = meta.message_as_query_offset_resp().ok_or_else(missing)?;
                VariableHeader::QueryOffsetResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                }
            }
            fb::Message::QueryOffsetRespError => {
                let m = meta
                    .message_as_query_offset_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::QueryOffsetRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::LookupTimestamp => {
                let m = meta.message_as_lookup_timestamp().ok_or_else(missing)?;
                let extent_id = m.has_extent_id().then(|| ExtentId(m.extent_id()));
                let s3_key = m.s3_key().filter(|s| !s.is_empty()).map(str::to_string);
                VariableHeader::LookupTimestamp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    timestamp_ms: m.timestamp_ms(),
                    extent_id,
                    min_offset: m.min_offset(),
                    max_offset: m.max_offset(),
                    s3_key,
                }
            }
            fb::Message::LookupTimestampResp => {
                let m = meta
                    .message_as_lookup_timestamp_resp()
                    .ok_or_else(missing)?;
                VariableHeader::LookupTimestampResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                    matched_timestamp_ms: m.found().then(|| m.matched_timestamp_ms()),
                    need_sm_fallback: m.need_sm_fallback(),
                }
            }
            fb::Message::LookupTimestampRespError => {
                let m = meta
                    .message_as_lookup_timestamp_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::LookupTimestampRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Connect => {
                let m = meta.message_as_connect().ok_or_else(missing)?;
                VariableHeader::Connect {
                    request_id: m.request_id(),
                    node_id: m.node_id().unwrap_or_default().to_string(),
                    addr: m.addr().unwrap_or_default().to_string(),
                    heartbeat_interval_ms: m.heartbeat_interval_ms(),
                    availability_zone: m.availability_zone().unwrap_or_default().to_string(),
                    placement_group: m.placement_group().unwrap_or_default().to_string(),
                    incarnation_id: m.incarnation_id(),
                }
            }
            fb::Message::ConnectAck => {
                let m = meta.message_as_connect_ack().ok_or_else(missing)?;
                VariableHeader::ConnectAck {
                    request_id: m.request_id(),
                }
            }
            fb::Message::ConnectAckError => {
                let m = meta.message_as_connect_ack_error().ok_or_else(missing)?;
                VariableHeader::ConnectAckError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Disconnect => {
                let m = meta.message_as_disconnect().ok_or_else(missing)?;
                VariableHeader::Disconnect {
                    request_id: m.request_id(),
                    node_id: m.node_id().unwrap_or_default().to_string(),
                }
            }
            fb::Message::DisconnectAck => {
                let m = meta.message_as_disconnect_ack().ok_or_else(missing)?;
                VariableHeader::DisconnectAck {
                    request_id: m.request_id(),
                }
            }
            fb::Message::DisconnectAckError => {
                let m = meta.message_as_disconnect_ack_error().ok_or_else(missing)?;
                VariableHeader::DisconnectAckError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Heartbeat => {
                let m = meta.message_as_heartbeat().ok_or_else(missing)?;
                VariableHeader::Heartbeat {
                    request_id: m.request_id(),
                    node_id: m.node_id().unwrap_or_default().to_string(),
                    metrics: from_fb_node_metrics(m.metrics()),
                }
            }
            fb::Message::HeartbeatAck => {
                let m = meta.message_as_heartbeat_ack().ok_or_else(missing)?;
                VariableHeader::HeartbeatAck {
                    request_id: m.request_id(),
                }
            }
            fb::Message::HeartbeatError => {
                let m = meta.message_as_heartbeat_error().ok_or_else(missing)?;
                VariableHeader::HeartbeatError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::RegisterExtent => {
                let m = meta.message_as_register_extent().ok_or_else(missing)?;
                let replica_addrs = match m.replica_addrs() {
                    Some(v) => v.iter().map(str::to_string).collect(),
                    None => Vec::new(),
                };
                VariableHeader::RegisterExtent {
                    request_id: m.request_id(),
                    extent_id: ExtentId(m.extent_id()),
                    role: m.role(),
                    start_offset: Offset(m.start_offset()),
                    config: StreamConfig {
                        stream_id: StreamId(m.stream_id()),
                        replication_factor: m.replication_factor(),
                        epoch: Epoch(m.epoch()),
                        storage_class: from_fb_storage_class(m.storage_class())?,
                        timestamp_type: from_fb_timestamp_type(m.timestamp_type())?,
                        policy: from_fb_policy(m.policy()),
                    },
                    replica_addrs,
                    timestamp_floor_ms: m.timestamp_floor_ms(),
                    trim_offset: m.trim_offset(),
                    producer_state: from_fb_bytes(m.producer_state()),
                }
            }
            fb::Message::RegisterExtentAck => {
                let m = meta.message_as_register_extent_ack().ok_or_else(missing)?;
                VariableHeader::RegisterExtentAck {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                }
            }
            fb::Message::RegisterExtentAckError => {
                let m = meta
                    .message_as_register_extent_ack_error()
                    .ok_or_else(missing)?;
                VariableHeader::RegisterExtentAckError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Watermark => {
                let m = meta.message_as_watermark().ok_or_else(missing)?;
                VariableHeader::Watermark {
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    offset: Offset(m.offset()),
                }
            }
            fb::Message::UpdateExtentSealed => {
                let m = meta.message_as_update_extent_sealed().ok_or_else(missing)?;
                VariableHeader::UpdateExtentSealed {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    sealed_extent_id: ExtentId(m.sealed_extent_id()),
                    start_offset: Offset(m.start_offset()),
                    end_offset: Offset(m.end_offset()),
                    new_extent_id: ExtentId(m.new_extent_id()),
                    new_extent_capacity: m.new_extent_capacity(),
                    first_timestamp_ms: m.first_timestamp_ms(),
                    max_timestamp_ms: m.max_timestamp_ms(),
                    producer_state: from_fb_bytes(m.producer_state()),
                }
            }
            fb::Message::UpdateExtentProgress => {
                let m = meta
                    .message_as_update_extent_progress()
                    .ok_or_else(missing)?;
                VariableHeader::UpdateExtentProgress {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    current_offset: Offset(m.current_offset()),
                }
            }
            fb::Message::UpdateExtentProgressBatch => {
                let m = meta
                    .message_as_update_extent_progress_batch()
                    .ok_or_else(missing)?;
                let entries = match m.entries() {
                    Some(v) => v
                        .iter()
                        .map(|e| ExtentProgressEntry {
                            stream_id: StreamId(e.stream_id()),
                            epoch: Epoch(e.epoch()),
                            extent_id: ExtentId(e.extent_id()),
                            current_offset: Offset(e.current_offset()),
                        })
                        .collect(),
                    None => Vec::new(),
                };
                VariableHeader::UpdateExtentProgressBatch {
                    request_id: m.request_id(),
                    entries,
                }
            }
            fb::Message::UpdateExtentFlushed => {
                let m = meta
                    .message_as_update_extent_flushed()
                    .ok_or_else(missing)?;
                VariableHeader::UpdateExtentFlushed {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extent_id: ExtentId(m.extent_id()),
                    start_offset: Offset(m.start_offset()),
                    end_offset: Offset(m.end_offset()),
                    s3_key: m.s3_key().filter(|s| !s.is_empty()).map(str::to_string),
                    first_timestamp_ms: m.first_timestamp_ms(),
                    max_timestamp_ms: m.max_timestamp_ms(),
                }
            }
            fb::Message::UpdateExtentAck => {
                let m = meta.message_as_update_extent_ack().ok_or_else(missing)?;
                VariableHeader::UpdateExtentAck {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch_active: m.epoch_active(),
                }
            }
            fb::Message::UpdateExtentError => {
                let m = meta.message_as_update_extent_error().ok_or_else(missing)?;
                VariableHeader::UpdateExtentError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::ReportExtents => {
                let m = meta.message_as_report_extents().ok_or_else(missing)?;
                VariableHeader::ReportExtents {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                }
            }
            fb::Message::ReportExtentsResp => {
                let m = meta.message_as_report_extents_resp().ok_or_else(missing)?;
                VariableHeader::ReportExtentsResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    extents: from_fb_extent_summaries(m.extents()),
                }
            }
            fb::Message::ReportExtentsRespError => {
                let m = meta
                    .message_as_report_extents_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::ReportExtentsRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Forward => {
                let m = meta.message_as_forward().ok_or_else(missing)?;
                VariableHeader::Forward {
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    offset: Offset(m.offset()),
                    byte_pos: m.byte_pos(),
                    offset_span: m.offset_span(),
                    timestamp_ms: m.timestamp_ms(),
                    sequence: EntrySequence {
                        producer_id: m.producer_id(),
                        producer_epoch: m.producer_epoch(),
                        base_sequence: m.base_sequence(),
                    },
                }
            }
            fb::Message::ForwardBatch => {
                let m = meta.message_as_forward_batch().ok_or_else(missing)?;
                VariableHeader::ForwardBatch {
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    start_offset: Offset(m.start_offset()),
                    start_byte_pos: m.start_byte_pos(),
                    entry_count: m.entry_count(),
                    offset_span: m.offset_span(),
                    sequences: from_fb_sequences(m.sequences()),
                }
            }
            fb::Message::ForwardInitExtent => {
                let m = meta.message_as_forward_init_extent().ok_or_else(missing)?;
                VariableHeader::ForwardInitExtent {
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    start_offset: Offset(m.start_offset()),
                    extent_capacity: m.extent_capacity(),
                    cache_extents: m.cache_extents(),
                    min_extent_capacity: m.min_extent_capacity(),
                    max_extent_capacity: m.max_extent_capacity(),
                    extent_growth_factor: m.extent_growth_factor(),
                    storage_class: from_fb_storage_class(m.storage_class())?,
                    timestamp_type: from_fb_timestamp_type(m.timestamp_type())?,
                    enable_extent_pool: m.enable_extent_pool(),
                }
            }
            fb::Message::ForwardChecksum => {
                let m = meta.message_as_forward_checksum().ok_or_else(missing)?;
                VariableHeader::ForwardChecksum {
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    checksum: m.checksum(),
                    committed_bytes: m.committed_bytes(),
                }
            }
            fb::Message::ForwardFlushed => {
                let m = meta.message_as_forward_flushed().ok_or_else(missing)?;
                VariableHeader::ForwardFlushed {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                }
            }
            fb::Message::ForwardFlushedAck => {
                let m = meta.message_as_forward_flushed_ack().ok_or_else(missing)?;
                VariableHeader::ForwardFlushedAck {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                }
            }
            fb::Message::FlushExtent => {
                let m = meta.message_as_flush_extent().ok_or_else(missing)?;
                VariableHeader::FlushExtent {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    epoch: Epoch(m.epoch()),
                    start_offset: m.start_offset(),
                    end_offset: m.end_offset(),
                }
            }
            fb::Message::FlushExtentResp => {
                let m = meta.message_as_flush_extent_resp().ok_or_else(missing)?;
                VariableHeader::FlushExtentResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                }
            }
            fb::Message::FlushExtentRespError => {
                let m = meta
                    .message_as_flush_extent_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::FlushExtentRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::DescribeStream => {
                let m = meta.message_as_describe_stream().ok_or_else(missing)?;
                VariableHeader::DescribeStream {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    count: m.count(),
                    stream_name: m
                        .stream_name()
                        .map(|s| Bytes::copy_from_slice(s.as_bytes())),
                }
            }
            fb::Message::DescribeStreamResp => {
                let m = meta.message_as_describe_stream_resp().ok_or_else(missing)?;
                VariableHeader::DescribeStreamResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extents: from_fb_extent_infos(m.extents()),
                }
            }
            fb::Message::DescribeStreamRespError => {
                let m = meta
                    .message_as_describe_stream_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::DescribeStreamRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::DescribeExtent => {
                let m = meta.message_as_describe_extent().ok_or_else(missing)?;
                VariableHeader::DescribeExtent {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                }
            }
            fb::Message::DescribeExtentResp => {
                let m = meta.message_as_describe_extent_resp().ok_or_else(missing)?;
                VariableHeader::DescribeExtentResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extents: from_fb_extent_infos(m.extents()),
                }
            }
            fb::Message::DescribeExtentRespError => {
                let m = meta
                    .message_as_describe_extent_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::DescribeExtentRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    extent_id: ExtentId(m.extent_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::Seek => {
                let m = meta.message_as_seek().ok_or_else(missing)?;
                VariableHeader::Seek {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                }
            }
            fb::Message::SeekResp => {
                let m = meta.message_as_seek_resp().ok_or_else(missing)?;
                VariableHeader::SeekResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                    extents: from_fb_extent_infos(m.extents()),
                }
            }
            fb::Message::SeekRespError => {
                let m = meta.message_as_seek_resp_error().ok_or_else(missing)?;
                VariableHeader::SeekRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    offset: Offset(m.offset()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::SeekTimestamp => {
                let m = meta.message_as_seek_timestamp().ok_or_else(missing)?;
                VariableHeader::SeekTimestamp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    timestamp_ms: m.timestamp_ms(),
                }
            }
            fb::Message::SeekTimestampResp => {
                let m = meta.message_as_seek_timestamp_resp().ok_or_else(missing)?;
                let exact_match = if m.has_exact() {
                    Some((
                        Offset(m.exact_offset()),
                        m.has_exact_timestamp().then(|| m.exact_timestamp_ms()),
                    ))
                } else {
                    None
                };
                VariableHeader::SeekTimestampResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    timestamp_ms: m.timestamp_ms(),
                    trim_offset: m.trim_offset(),
                    exact_match,
                    extents: from_fb_extent_infos(m.extents()),
                }
            }
            fb::Message::SeekTimestampRespError => {
                let m = meta
                    .message_as_seek_timestamp_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::SeekTimestampRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    timestamp_ms: m.timestamp_ms(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::DescribeNode => {
                let m = meta.message_as_describe_node().ok_or_else(missing)?;
                let target = m.target().filter(|s| !s.is_empty()).map(str::to_string);
                VariableHeader::DescribeNode {
                    request_id: m.request_id(),
                    target,
                }
            }
            fb::Message::DescribeNodeResp => {
                let m = meta.message_as_describe_node_resp().ok_or_else(missing)?;
                VariableHeader::DescribeNodeResp {
                    request_id: m.request_id(),
                    nodes: from_fb_node_details(m.nodes()),
                }
            }
            fb::Message::DescribeNodeRespError => {
                let m = meta
                    .message_as_describe_node_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::DescribeNodeRespError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::IsolateNode => {
                let m = meta.message_as_isolate_node().ok_or_else(missing)?;
                VariableHeader::IsolateNode {
                    request_id: m.request_id(),
                    target: m.target().unwrap_or_default().to_string(),
                    mode: from_fb_isolate_mode(m.mode()),
                }
            }
            fb::Message::IsolateNodeResp => {
                let m = meta.message_as_isolate_node_resp().ok_or_else(missing)?;
                VariableHeader::IsolateNodeResp {
                    request_id: m.request_id(),
                    result: IsolateNodeResult {
                        node_id: m.node_id().unwrap_or_default().to_string(),
                        addr: m.addr().unwrap_or_default().to_string(),
                        state: from_fb_node_state(m.state()),
                        streams_sealed: m.streams_sealed(),
                        streams_failed: m.streams_failed(),
                        streams_skipped: m.streams_skipped(),
                        streams_degraded: m.streams_degraded(),
                        streams_sealed_only: m.streams_sealed_only(),
                        remaining_active_extents: m.remaining_active_extents(),
                        unflushed_sealed_s3_extents: m.unflushed_sealed_s3_extents(),
                        at_risk_sealed_s3_extents: m.at_risk_sealed_s3_extents(),
                        drain_safe: m.drain_safe(),
                    },
                }
            }
            fb::Message::IsolateNodeRespError => {
                let m = meta
                    .message_as_isolate_node_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::IsolateNodeRespError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::UnisolateNode => {
                let m = meta.message_as_unisolate_node().ok_or_else(missing)?;
                VariableHeader::UnisolateNode {
                    request_id: m.request_id(),
                    target: m.target().unwrap_or_default().to_string(),
                }
            }
            fb::Message::UnisolateNodeResp => {
                let m = meta.message_as_unisolate_node_resp().ok_or_else(missing)?;
                let node = m.node().ok_or_else(missing)?;
                VariableHeader::UnisolateNodeResp {
                    request_id: m.request_id(),
                    node: from_fb_node_detail(node),
                }
            }
            fb::Message::UnisolateNodeRespError => {
                let m = meta
                    .message_as_unisolate_node_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::UnisolateNodeRespError {
                    request_id: m.request_id(),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::HealReplica => {
                let m = meta.message_as_heal_replica().ok_or_else(missing)?;
                let stalled_addrs = m
                    .stalled_addrs()
                    .map(|v| v.iter().map(str::to_owned).collect())
                    .unwrap_or_default();
                VariableHeader::HealReplica {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    epoch: Epoch(m.epoch()),
                    stalled_addrs,
                }
            }
            fb::Message::HealReplicaResp => {
                let m = meta.message_as_heal_replica_resp().ok_or_else(missing)?;
                VariableHeader::HealReplicaResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    new_epoch: Epoch(m.new_epoch()),
                    action: from_fb_heal_replica_action(m.action())?,
                }
            }
            fb::Message::HealReplicaRespError => {
                let m = meta
                    .message_as_heal_replica_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::HealReplicaRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            fb::Message::DeleteStream => {
                let m = meta.message_as_delete_stream().ok_or_else(missing)?;
                let s3_keys = m
                    .s3_keys()
                    .map(|v| v.iter().map(str::to_owned).collect())
                    .unwrap_or_default();
                VariableHeader::DeleteStream {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    s3_keys,
                }
            }
            fb::Message::DeleteStreamResp => {
                let m = meta.message_as_delete_stream_resp().ok_or_else(missing)?;
                VariableHeader::DeleteStreamResp {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                }
            }
            fb::Message::DeleteStreamRespError => {
                let m = meta
                    .message_as_delete_stream_resp_error()
                    .ok_or_else(missing)?;
                VariableHeader::DeleteStreamRespError {
                    request_id: m.request_id(),
                    stream_id: StreamId(m.stream_id()),
                    error_code: from_fb_error_code(m.error_code())?,
                }
            }
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("unknown or missing FlatBuffers message type: {}", other.0),
                }
                .build());
            }
        };

        Ok(vh)
    }
}
