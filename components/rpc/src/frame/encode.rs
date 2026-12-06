use std::cell::RefCell;

use bytes::{BufMut, BytesMut};
use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{
    EntrySequence, ErrorCode, ExtentInfo, ExtentPolicy, ExtentProgressEntry, ExtentState,
    ExtentSummary, FRAME_LENGTH_FIELD_LEN, HealReplicaAction, IsolateMode,
    METADATA_LENGTH_FIELD_LEN, NodeDetail, NodeMetrics, NodeState, PROTOCOL_VERSION, StorageClass,
    TimestampType,
};
use flatbuffers::FlatBufferBuilder;

use super::{Frame, MAX_FRAME_BODY_LEN, VariableHeader};
use crate::fb::lake_stream::rpc as fb;

thread_local! {
    /// Reusable per-thread FlatBufferBuilder for metadata serialization.
    /// Avoids heap allocation on every frame on the hot append/forward path.
    static FB_BUILDER: RefCell<FlatBufferBuilder<'static>> =
        RefCell::new(FlatBufferBuilder::with_capacity(256));
}

#[inline]
fn to_fb_storage_class(sc: StorageClass) -> fb::StorageClass {
    match sc {
        StorageClass::S3 => fb::StorageClass::S3,
        StorageClass::Memory => fb::StorageClass::Memory,
    }
}

#[inline]
fn to_fb_timestamp_type(tt: TimestampType) -> fb::TimestampType {
    match tt {
        TimestampType::LogAppendTime => fb::TimestampType::LogAppendTime,
        TimestampType::CreateTime => fb::TimestampType::CreateTime,
    }
}

#[inline]
fn to_fb_extent_state(state: ExtentState) -> fb::ExtentState {
    match state {
        ExtentState::Unspecified => fb::ExtentState::Unspecified,
        ExtentState::Active => fb::ExtentState::Active,
        ExtentState::Sealed => fb::ExtentState::Sealed,
        ExtentState::Flushed => fb::ExtentState::Flushed,
    }
}

#[inline]
fn to_fb_node_state(state: NodeState) -> fb::NodeState {
    match state {
        NodeState::Unspecified => fb::NodeState::Unspecified,
        NodeState::Alive => fb::NodeState::Alive,
        NodeState::Dead => fb::NodeState::Dead,
        NodeState::Draining => fb::NodeState::Draining,
    }
}

#[inline]
fn to_fb_isolate_mode(mode: IsolateMode) -> fb::IsolateMode {
    match mode {
        IsolateMode::Planned => fb::IsolateMode::Planned,
        IsolateMode::Panic => fb::IsolateMode::Panic,
    }
}

#[inline]
fn to_fb_heal_replica_action(action: HealReplicaAction) -> fb::HealReplicaAction {
    match action {
        HealReplicaAction::Healed => fb::HealReplicaAction::Healed,
        HealReplicaAction::SkippedNoSpare => fb::HealReplicaAction::SkippedNoSpare,
        HealReplicaAction::SkippedStaleEpoch => fb::HealReplicaAction::SkippedStaleEpoch,
    }
}

fn build_fb_node_metrics<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    m: &NodeMetrics,
) -> flatbuffers::WIPOffset<fb::NodeMetrics<'a>> {
    fb::NodeMetrics::create(
        fbb,
        &fb::NodeMetricsArgs {
            available_memory_bytes: m.available_memory_bytes,
            total_memory_bytes: m.total_memory_bytes,
            appends_per_sec: m.appends_per_sec,
            active_extent_count: m.active_extent_count,
            bytes_written_per_sec: m.bytes_written_per_sec,
        },
    )
}

fn build_fb_node_detail<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    node: &NodeDetail,
) -> flatbuffers::WIPOffset<fb::NodeDetail<'a>> {
    let node_id = fbb.create_string(&node.node_id);
    let addr = fbb.create_string(&node.addr);
    let availability_zone = fbb.create_string(&node.availability_zone);
    let placement_group = fbb.create_string(&node.placement_group);
    let metrics = node.metrics.as_ref().map(|m| build_fb_node_metrics(fbb, m));
    fb::NodeDetail::create(
        fbb,
        &fb::NodeDetailArgs {
            node_id: Some(node_id),
            addr: Some(addr),
            state: to_fb_node_state(node.state),
            availability_zone: Some(availability_zone),
            placement_group: Some(placement_group),
            incarnation_id: node.incarnation_id,
            heartbeat_interval_ms: node.heartbeat_interval_ms,
            last_heartbeat_age_ms: node.last_heartbeat_age_ms,
            metrics,
            active_primary_count: node.active_primary_count,
            active_secondary_count: node.active_secondary_count,
            unflushed_sealed_s3_count: node.unflushed_sealed_s3_count,
            at_risk_sealed_s3_count: node.at_risk_sealed_s3_count,
            drain_safe: node.drain_safe,
        },
    )
}

fn build_fb_node_details<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    nodes: &[NodeDetail],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::NodeDetail<'a>>>,
    >,
> {
    if nodes.is_empty() {
        return None;
    }
    let items: Vec<_> = nodes.iter().map(|n| build_fb_node_detail(fbb, n)).collect();
    Some(fbb.create_vector(&items))
}

fn build_fb_progress_entries<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    entries: &[ExtentProgressEntry],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentProgressEntry<'a>>>,
    >,
> {
    if entries.is_empty() {
        return None;
    }
    let items: Vec<_> = entries
        .iter()
        .map(|e| {
            fb::ExtentProgressEntry::create(
                fbb,
                &fb::ExtentProgressEntryArgs {
                    stream_id: e.stream_id.0,
                    epoch: e.epoch.0,
                    extent_id: e.extent_id.0,
                    current_offset: e.current_offset.0,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

fn build_fb_extent_summaries<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    summaries: &[ExtentSummary],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentSummary<'a>>>,
    >,
> {
    if summaries.is_empty() {
        return None;
    }
    let items: Vec<_> = summaries
        .iter()
        .map(|s| {
            fb::ExtentSummary::create(
                fbb,
                &fb::ExtentSummaryArgs {
                    extent_id: s.extent_id.0,
                    start_offset: s.start_offset,
                    end_offset: s.end_offset,
                    state: to_fb_extent_state(s.state),
                    first_timestamp_ms: s.first_timestamp_ms,
                    max_timestamp_ms: s.max_timestamp_ms,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

fn build_fb_extent_infos<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    extents: &[ExtentInfo],
) -> Option<
    flatbuffers::WIPOffset<
        flatbuffers::Vector<'a, flatbuffers::ForwardsUOffset<fb::ExtentInfo<'a>>>,
    >,
> {
    if extents.is_empty() {
        return None;
    }
    let items: Vec<_> = extents
        .iter()
        .map(|ext| {
            let replicas = if ext.replicas.is_empty() {
                None
            } else {
                let reps: Vec<_> = ext
                    .replicas
                    .iter()
                    .map(|r| {
                        let addr_off = fbb.create_string(&r.node_addr);
                        fb::ReplicaDetail::create(
                            fbb,
                            &fb::ReplicaDetailArgs {
                                node_addr: Some(addr_off),
                                role: r.role,
                                is_alive: r.is_alive,
                            },
                        )
                    })
                    .collect();
                Some(fbb.create_vector(&reps))
            };
            let s3_key = ext
                .s3_key
                .as_deref()
                .filter(|k| !k.is_empty())
                .map(|k| fbb.create_string(k));
            fb::ExtentInfo::create(
                fbb,
                &fb::ExtentInfoArgs {
                    extent_id: ext.extent_id,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    state: to_fb_extent_state(ext.state),
                    epoch: ext.epoch.0,
                    replicas,
                    s3_key,
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                },
            )
        })
        .collect();
    Some(fbb.create_vector(&items))
}

#[inline]
fn to_fb_error_code(code: ErrorCode) -> fb::ErrorCode {
    match code {
        ErrorCode::Ok => fb::ErrorCode::Ok,
        ErrorCode::UnknownStream => fb::ErrorCode::UnknownStream,
        ErrorCode::InvalidOffset => fb::ErrorCode::InvalidOffset,
        ErrorCode::ExtentSealed => fb::ErrorCode::ExtentSealed,
        ErrorCode::InternalError => fb::ErrorCode::InternalError,
        ErrorCode::EpochStale => fb::ErrorCode::EpochStale,
        ErrorCode::NotPrimary => fb::ErrorCode::NotPrimary,
        ErrorCode::OutOfOrderSequence => fb::ErrorCode::OutOfOrderSequence,
        ErrorCode::InvalidProducerEpoch => fb::ErrorCode::InvalidProducerEpoch,
        ErrorCode::UnknownProducerId => fb::ErrorCode::UnknownProducerId,
    }
}

fn build_fb_sequences<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    sequences: &[EntrySequence],
) -> Option<flatbuffers::WIPOffset<flatbuffers::Vector<'a, fb::EntrySequenceMeta>>> {
    if sequences.is_empty() || sequences.iter().all(|s| !s.is_enabled()) {
        return None;
    }
    let items: Vec<fb::EntrySequenceMeta> = sequences
        .iter()
        .map(|s| fb::EntrySequenceMeta::new(s.producer_id, s.producer_epoch, 0, s.base_sequence))
        .collect();
    Some(fbb.create_vector(&items))
}

fn build_fb_bytes<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    data: Option<&bytes::Bytes>,
) -> Option<flatbuffers::WIPOffset<flatbuffers::Vector<'a, u8>>> {
    data.filter(|b| !b.is_empty()).map(|b| fbb.create_vector(b))
}

#[inline]
fn to_fb_policy(p: ExtentPolicy) -> fb::ExtentPolicy {
    fb::ExtentPolicy::new(
        p.cache,
        p.min_capacity,
        p.max_capacity,
        p.scale_factor,
        p.enable_extent_pool,
    )
}

fn checked_str<'a>(field: &str, bytes: &'a [u8]) -> Result<&'a str, StorageError> {
    std::str::from_utf8(bytes).map_err(|e| {
        InvalidFrameSnafu {
            message: format!("{field} is not valid UTF-8: {e}"),
        }
        .build()
    })
}

impl Frame {
    /// Encode ONLY the frame length prefix and FlatBuffers metadata header into `dst`,
    /// returning the zero-copy bulk payload slice so scatter-gather writers (`writev`)
    /// can transmit `[header, bulk_bytes]` directly without copying the bulk payload.
    pub fn encode_header<'a>(&'a self, dst: &mut BytesMut) -> Result<&'a [u8], StorageError> {
        let bulk_bytes = self.payload.as_deref().unwrap_or(&[]);
        let flags = self.flags();

        FB_BUILDER.with(|cell| {
            let mut fbb = cell.borrow_mut();
            fbb.reset();

            let (msg_type, msg_offset) = self.build_fb_message(&mut fbb)?;
            let err_msg_off = self
                .error_message
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(|s| fbb.create_string(s));
            let meta = fb::FrameMetadata::create(
                &mut fbb,
                &fb::FrameMetadataArgs {
                    version: PROTOCOL_VERSION,
                    flags,
                    message_type: msg_type,
                    message: Some(msg_offset),
                    error_message: err_msg_off,
                },
            );
            fb::finish_frame_metadata_buffer(&mut fbb, meta);
            let meta_bytes = fbb.finished_data();

            let frame_len = METADATA_LENGTH_FIELD_LEN
                .checked_add(meta_bytes.len())
                .and_then(|v| v.checked_add(bulk_bytes.len()))
                .ok_or_else(|| {
                    InvalidFrameSnafu {
                        message: "frame length overflow",
                    }
                    .build()
                })?;

            if frame_len > MAX_FRAME_BODY_LEN {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "frame length {frame_len} exceeds MAX_FRAME_BODY_LEN ({MAX_FRAME_BODY_LEN})"
                    ),
                }
                .build());
            }

            dst.reserve(FRAME_LENGTH_FIELD_LEN + METADATA_LENGTH_FIELD_LEN + meta_bytes.len());
            dst.put_u32(frame_len as u32);
            dst.put_u32(meta_bytes.len() as u32);
            dst.extend_from_slice(meta_bytes);
            Ok(bulk_bytes)
        })
    }

    /// Fallibly encode this frame in length-field FlatBuffers format:
    ///
    /// `[frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]`
    ///
    /// where `frame_length = 4 + metadata_length + binary_bulk_payload.len()`.
    /// Bulk payload bytes are written directly without copying into the FlatBufferBuilder.
    pub fn try_encode(&self, dst: &mut BytesMut) -> Result<(), StorageError> {
        let bulk_bytes = self.encode_header(dst)?;
        if !bulk_bytes.is_empty() {
            dst.extend_from_slice(bulk_bytes);
        }
        Ok(())
    }

    /// Encode this frame into the destination buffer.
    ///
    /// Panics if the frame violates wire encoding limits. Network callers
    /// should use [`Frame::try_encode`] (via [`crate::codec::FrameCodec`]).
    pub fn encode(&self, dst: &mut BytesMut) {
        self.try_encode(dst)
            .expect("frame violates wire encoding limits");
    }

    fn build_fb_message<'a>(
        &self,
        fbb: &mut FlatBufferBuilder<'a>,
    ) -> Result<
        (
            fb::Message,
            flatbuffers::WIPOffset<flatbuffers::UnionWIPOffset>,
        ),
        StorageError,
    > {
        let res = match &self.variable_header {
            VariableHeader::Append {
                request_id,
                stream_id,
                epoch,
                offset_span,
                timestamp_ms,
                sequence,
            } => (
                fb::Message::Append,
                fb::Append::create(
                    fbb,
                    &fb::AppendArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        offset_span: *offset_span,
                        timestamp_ms: *timestamp_ms,
                        producer_id: sequence.producer_id,
                        producer_epoch: sequence.producer_epoch,
                        base_sequence: sequence.base_sequence,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::AppendAck {
                request_id,
                stream_id,
                epoch,
                extent_id,
                offset,
                offset_span,
                timestamp_ms,
                trim_offset,
            } => (
                fb::Message::AppendAck,
                fb::AppendAck::create(
                    fbb,
                    &fb::AppendAckArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        extent_id: extent_id.0,
                        offset: offset.0,
                        offset_span: *offset_span,
                        timestamp_ms: *timestamp_ms,
                        trim_offset: *trim_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::AppendAckError {
                request_id,
                stream_id,
                epoch,
                extent_id,
                error_code,
                trim_offset,
            } => (
                fb::Message::AppendAckError,
                fb::AppendAckError::create(
                    fbb,
                    &fb::AppendAckErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        extent_id: extent_id.0,
                        error_code: to_fb_error_code(*error_code),
                        trim_offset: *trim_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::AppendBatch {
                request_id,
                stream_id,
                epoch,
                entry_count,
                sequences,
            } => {
                let seqs_off = build_fb_sequences(fbb, sequences);
                (
                    fb::Message::AppendBatch,
                    fb::AppendBatch::create(
                        fbb,
                        &fb::AppendBatchArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            entry_count: *entry_count,
                            sequences: seqs_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::AppendBatchAck {
                request_id,
                stream_id,
                epoch,
                extent_id,
                base_offset,
                entry_count,
                offset_span,
                timestamp_ms,
                timestamp_type,
                trim_offset,
            } => (
                fb::Message::AppendBatchAck,
                fb::AppendBatchAck::create(
                    fbb,
                    &fb::AppendBatchAckArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        extent_id: extent_id.0,
                        base_offset: base_offset.0,
                        entry_count: *entry_count,
                        offset_span: *offset_span,
                        timestamp_ms: *timestamp_ms,
                        timestamp_type: to_fb_timestamp_type(*timestamp_type),
                        trim_offset: *trim_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Read {
                request_id,
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                s3_key,
            } => {
                let key = s3_key.as_deref().map(|k| fbb.create_string(k));
                (
                    fb::Message::Read,
                    fb::Read::create(
                        fbb,
                        &fb::ReadArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            extent_id: extent_id.0,
                            offset: offset.0,
                            max_entries: *max_entries,
                            max_offset: *max_offset,
                            max_bytes: *max_bytes,
                            s3_key: key,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::ReadResp {
                request_id,
                stream_id,
                base_offset,
                entry_count,
                high_watermark,
                extent_sealed,
                is_active_primary,
            } => (
                fb::Message::ReadResp,
                fb::ReadResp::create(
                    fbb,
                    &fb::ReadRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        base_offset: base_offset.0,
                        entry_count: *entry_count,
                        high_watermark: high_watermark.0,
                        extent_sealed: *extent_sealed,
                        is_active_primary: *is_active_primary,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ReadRespError {
                request_id,
                stream_id,
                extent_id,
                offset,
                error_code,
            } => (
                fb::Message::ReadRespError,
                fb::ReadRespError::create(
                    fbb,
                    &fb::ReadRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        offset: offset.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealStreamManagerRequest {
                request_id,
                stream_id,
                epoch,
            } => (
                fb::Message::SealStreamManagerRequest,
                fb::SealStreamManagerRequest::create(
                    fbb,
                    &fb::SealStreamManagerRequestArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealStreamManagerResp {
                request_id,
                stream_id,
                offset,
                new_epoch,
                primary_addr,
            } => {
                let addr_str = checked_str("primary_addr", primary_addr)?;
                let addr_off = fbb.create_string(addr_str);
                (
                    fb::Message::SealStreamManagerResp,
                    fb::SealStreamManagerResp::create(
                        fbb,
                        &fb::SealStreamManagerRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            offset: offset.0,
                            new_epoch: new_epoch.0,
                            primary_addr: Some(addr_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::SealStreamManagerRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::SealStreamManagerRespError,
                fb::SealStreamManagerRespError::create(
                    fbb,
                    &fb::SealStreamManagerRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealExtentNodePrepare {
                request_id,
                stream_id,
                epoch,
                extent_id_from,
                start_offset,
            } => (
                fb::Message::SealExtentNodePrepare,
                fb::SealExtentNodePrepare::create(
                    fbb,
                    &fb::SealExtentNodePrepareArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        extent_id_from: extent_id_from.0,
                        start_offset: *start_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealExtentNodeResp {
                request_id,
                stream_id,
                epoch,
                extent_id,
                start_offset,
                end_offset,
                predecessors,
                first_timestamp_ms,
                max_timestamp_ms,
                producer_state,
            } => {
                let preds_off = build_fb_extent_summaries(fbb, predecessors);
                let ps_off = build_fb_bytes(fbb, producer_state.as_ref());
                (
                    fb::Message::SealExtentNodeResp,
                    fb::SealExtentNodeResp::create(
                        fbb,
                        &fb::SealExtentNodeRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            extent_id: extent_id.0,
                            start_offset: *start_offset,
                            end_offset: *end_offset,
                            predecessors: preds_off,
                            first_timestamp_ms: *first_timestamp_ms,
                            max_timestamp_ms: *max_timestamp_ms,
                            producer_state: ps_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::SealExtentNodeRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::SealExtentNodeRespError,
                fb::SealExtentNodeRespError::create(
                    fbb,
                    &fb::SealExtentNodeRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealExtentNodeCommit {
                request_id,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            } => (
                fb::Message::SealExtentNodeCommit,
                fb::SealExtentNodeCommit::create(
                    fbb,
                    &fb::SealExtentNodeCommitArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        start_offset: *start_offset,
                        end_offset: *end_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SealExtentNodeCommitResp {
                request_id,
                stream_id,
                extent_id,
            } => (
                fb::Message::SealExtentNodeCommitResp,
                fb::SealExtentNodeCommitResp::create(
                    fbb,
                    &fb::SealExtentNodeCommitRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::CreateStream {
                request_id,
                stream_name,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
            } => {
                let name_str = checked_str("stream_name", stream_name)?;
                let name_off = fbb.create_string(name_str);
                let fb_policy = to_fb_policy(*policy);
                (
                    fb::Message::CreateStream,
                    fb::CreateStream::create(
                        fbb,
                        &fb::CreateStreamArgs {
                            request_id: *request_id,
                            stream_name: Some(name_off),
                            replication_factor: *replication_factor,
                            storage_class: to_fb_storage_class(*storage_class),
                            timestamp_type: to_fb_timestamp_type(*timestamp_type),
                            policy: Some(&fb_policy),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::CreateStreamResp {
                request_id,
                stream_id,
                extent_id,
                epoch,
                primary_addr,
            } => {
                let addr_str = checked_str("primary_addr", primary_addr)?;
                let addr_off = fbb.create_string(addr_str);
                (
                    fb::Message::CreateStreamResp,
                    fb::CreateStreamResp::create(
                        fbb,
                        &fb::CreateStreamRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            extent_id: extent_id.0,
                            epoch: epoch.0,
                            primary_addr: Some(addr_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::CreateStreamRespError {
                request_id,
                error_code,
            } => (
                fb::Message::CreateStreamRespError,
                fb::CreateStreamRespError::create(
                    fbb,
                    &fb::CreateStreamRespErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::QueryOffset {
                request_id,
                stream_id,
                require_active_primary,
            } => (
                fb::Message::QueryOffset,
                fb::QueryOffset::create(
                    fbb,
                    &fb::QueryOffsetArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        require_active_primary: *require_active_primary,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::QueryOffsetResp {
                request_id,
                stream_id,
                offset,
            } => (
                fb::Message::QueryOffsetResp,
                fb::QueryOffsetResp::create(
                    fbb,
                    &fb::QueryOffsetRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        offset: offset.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::QueryOffsetRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::QueryOffsetRespError,
                fb::QueryOffsetRespError::create(
                    fbb,
                    &fb::QueryOffsetRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::LookupTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
                extent_id,
                min_offset,
                max_offset,
                s3_key,
            } => {
                let key_off = s3_key
                    .as_deref()
                    .filter(|k| !k.is_empty())
                    .map(|k| fbb.create_string(k));
                (
                    fb::Message::LookupTimestamp,
                    fb::LookupTimestamp::create(
                        fbb,
                        &fb::LookupTimestampArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            timestamp_ms: *timestamp_ms,
                            has_extent_id: extent_id.is_some(),
                            extent_id: extent_id.map_or(0, |e| e.0),
                            min_offset: *min_offset,
                            max_offset: *max_offset,
                            s3_key: key_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::LookupTimestampResp {
                request_id,
                stream_id,
                offset,
                matched_timestamp_ms,
                need_sm_fallback,
            } => (
                fb::Message::LookupTimestampResp,
                fb::LookupTimestampResp::create(
                    fbb,
                    &fb::LookupTimestampRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        offset: offset.0,
                        matched_timestamp_ms: matched_timestamp_ms.unwrap_or(0),
                        found: matched_timestamp_ms.is_some(),
                        need_sm_fallback: *need_sm_fallback,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::LookupTimestampRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::LookupTimestampRespError,
                fb::LookupTimestampRespError::create(
                    fbb,
                    &fb::LookupTimestampRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Connect {
                request_id,
                node_id,
                addr,
                heartbeat_interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
            } => {
                let node_id_off = fbb.create_string(node_id);
                let addr_off = fbb.create_string(addr);
                let az_off =
                    (!availability_zone.is_empty()).then(|| fbb.create_string(availability_zone));
                let pg_off =
                    (!placement_group.is_empty()).then(|| fbb.create_string(placement_group));
                (
                    fb::Message::Connect,
                    fb::Connect::create(
                        fbb,
                        &fb::ConnectArgs {
                            request_id: *request_id,
                            node_id: Some(node_id_off),
                            addr: Some(addr_off),
                            heartbeat_interval_ms: *heartbeat_interval_ms,
                            availability_zone: az_off,
                            placement_group: pg_off,
                            incarnation_id: *incarnation_id,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::ConnectAck { request_id } => (
                fb::Message::ConnectAck,
                fb::ConnectAck::create(
                    fbb,
                    &fb::ConnectAckArgs {
                        request_id: *request_id,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ConnectAckError {
                request_id,
                error_code,
            } => (
                fb::Message::ConnectAckError,
                fb::ConnectAckError::create(
                    fbb,
                    &fb::ConnectAckErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Disconnect {
                request_id,
                node_id,
            } => {
                let node_id_off = fbb.create_string(node_id);
                (
                    fb::Message::Disconnect,
                    fb::Disconnect::create(
                        fbb,
                        &fb::DisconnectArgs {
                            request_id: *request_id,
                            node_id: Some(node_id_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DisconnectAck { request_id } => (
                fb::Message::DisconnectAck,
                fb::DisconnectAck::create(
                    fbb,
                    &fb::DisconnectAckArgs {
                        request_id: *request_id,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DisconnectAckError {
                request_id,
                error_code,
            } => (
                fb::Message::DisconnectAckError,
                fb::DisconnectAckError::create(
                    fbb,
                    &fb::DisconnectAckErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Heartbeat {
                request_id,
                node_id,
                metrics,
            } => {
                let node_id_off = fbb.create_string(node_id);
                let metrics_off = build_fb_node_metrics(fbb, metrics);
                (
                    fb::Message::Heartbeat,
                    fb::Heartbeat::create(
                        fbb,
                        &fb::HeartbeatArgs {
                            request_id: *request_id,
                            node_id: Some(node_id_off),
                            metrics: Some(metrics_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::HeartbeatAck { request_id } => (
                fb::Message::HeartbeatAck,
                fb::HeartbeatAck::create(
                    fbb,
                    &fb::HeartbeatAckArgs {
                        request_id: *request_id,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::HeartbeatError {
                request_id,
                error_code,
            } => (
                fb::Message::HeartbeatError,
                fb::HeartbeatError::create(
                    fbb,
                    &fb::HeartbeatErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::RegisterExtent {
                request_id,
                extent_id,
                role,
                start_offset,
                config,
                replica_addrs,
                timestamp_floor_ms,
                trim_offset,
                producer_state,
            } => {
                let fb_policy = to_fb_policy(config.policy);
                let addrs_off = if replica_addrs.is_empty() {
                    None
                } else {
                    let strs: Vec<_> = replica_addrs.iter().map(|s| fbb.create_string(s)).collect();
                    Some(fbb.create_vector(&strs))
                };
                let ps_off = build_fb_bytes(fbb, producer_state.as_ref());
                (
                    fb::Message::RegisterExtent,
                    fb::RegisterExtent::create(
                        fbb,
                        &fb::RegisterExtentArgs {
                            request_id: *request_id,
                            stream_id: config.stream_id.0,
                            extent_id: extent_id.0,
                            role: *role,
                            replication_factor: config.replication_factor,
                            epoch: config.epoch.0,
                            start_offset: start_offset.0,
                            storage_class: to_fb_storage_class(config.storage_class),
                            timestamp_type: to_fb_timestamp_type(config.timestamp_type),
                            policy: Some(&fb_policy),
                            replica_addrs: addrs_off,
                            timestamp_floor_ms: *timestamp_floor_ms,
                            trim_offset: *trim_offset,
                            producer_state: ps_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::RegisterExtentAck {
                request_id,
                stream_id,
                extent_id,
            } => (
                fb::Message::RegisterExtentAck,
                fb::RegisterExtentAck::create(
                    fbb,
                    &fb::RegisterExtentAckArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::RegisterExtentAckError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            } => (
                fb::Message::RegisterExtentAckError,
                fb::RegisterExtentAckError::create(
                    fbb,
                    &fb::RegisterExtentAckErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Watermark {
                stream_id,
                extent_id,
                epoch,
                offset,
            } => (
                fb::Message::Watermark,
                fb::Watermark::create(
                    fbb,
                    &fb::WatermarkArgs {
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        offset: offset.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::UpdateExtentSealed {
                request_id,
                stream_id,
                epoch,
                sealed_extent_id,
                start_offset,
                end_offset,
                new_extent_id,
                new_extent_capacity,
                first_timestamp_ms,
                max_timestamp_ms,
                producer_state,
            } => {
                let ps_off = build_fb_bytes(fbb, producer_state.as_ref());
                (
                    fb::Message::UpdateExtentSealed,
                    fb::UpdateExtentSealed::create(
                        fbb,
                        &fb::UpdateExtentSealedArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            sealed_extent_id: sealed_extent_id.0,
                            start_offset: start_offset.0,
                            end_offset: end_offset.0,
                            new_extent_id: new_extent_id.0,
                            new_extent_capacity: *new_extent_capacity,
                            first_timestamp_ms: *first_timestamp_ms,
                            max_timestamp_ms: *max_timestamp_ms,
                            producer_state: ps_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::UpdateExtentProgress {
                request_id,
                stream_id,
                epoch,
                extent_id,
                current_offset,
            } => (
                fb::Message::UpdateExtentProgress,
                fb::UpdateExtentProgress::create(
                    fbb,
                    &fb::UpdateExtentProgressArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        extent_id: extent_id.0,
                        current_offset: current_offset.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::UpdateExtentProgressBatch {
                request_id,
                entries,
            } => {
                let entries_off = build_fb_progress_entries(fbb, entries);
                (
                    fb::Message::UpdateExtentProgressBatch,
                    fb::UpdateExtentProgressBatch::create(
                        fbb,
                        &fb::UpdateExtentProgressBatchArgs {
                            request_id: *request_id,
                            entries: entries_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::UpdateExtentFlushed {
                request_id,
                stream_id,
                epoch,
                extent_id,
                start_offset,
                end_offset,
                s3_key,
                first_timestamp_ms,
                max_timestamp_ms,
            } => {
                let s3_key_off = s3_key
                    .as_deref()
                    .filter(|k| !k.is_empty())
                    .map(|k| fbb.create_string(k));
                (
                    fb::Message::UpdateExtentFlushed,
                    fb::UpdateExtentFlushed::create(
                        fbb,
                        &fb::UpdateExtentFlushedArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            extent_id: extent_id.0,
                            start_offset: start_offset.0,
                            end_offset: end_offset.0,
                            s3_key: s3_key_off,
                            first_timestamp_ms: *first_timestamp_ms,
                            max_timestamp_ms: *max_timestamp_ms,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::UpdateExtentAck {
                request_id,
                stream_id,
                extent_id,
                epoch_active,
            } => (
                fb::Message::UpdateExtentAck,
                fb::UpdateExtentAck::create(
                    fbb,
                    &fb::UpdateExtentAckArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch_active: *epoch_active,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::UpdateExtentError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::UpdateExtentError,
                fb::UpdateExtentError::create(
                    fbb,
                    &fb::UpdateExtentErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ReportExtents {
                request_id,
                stream_id,
                epoch,
            } => (
                fb::Message::ReportExtents,
                fb::ReportExtents::create(
                    fbb,
                    &fb::ReportExtentsArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ReportExtentsResp {
                request_id,
                stream_id,
                epoch,
                extents,
            } => {
                let extents_off = build_fb_extent_summaries(fbb, extents);
                (
                    fb::Message::ReportExtentsResp,
                    fb::ReportExtentsResp::create(
                        fbb,
                        &fb::ReportExtentsRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            extents: extents_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::ReportExtentsRespError {
                request_id,
                stream_id,
                epoch,
                error_code,
            } => (
                fb::Message::ReportExtentsRespError,
                fb::ReportExtentsRespError::create(
                    fbb,
                    &fb::ReportExtentsRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        epoch: epoch.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Forward {
                stream_id,
                extent_id,
                epoch,
                offset,
                byte_pos,
                offset_span,
                timestamp_ms,
                sequence,
            } => (
                fb::Message::Forward,
                fb::Forward::create(
                    fbb,
                    &fb::ForwardArgs {
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        offset: offset.0,
                        byte_pos: *byte_pos,
                        offset_span: *offset_span,
                        timestamp_ms: *timestamp_ms,
                        producer_id: sequence.producer_id,
                        producer_epoch: sequence.producer_epoch,
                        base_sequence: sequence.base_sequence,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ForwardBatch {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                start_byte_pos,
                entry_count,
                offset_span,
                sequences,
            } => {
                let seqs_off = build_fb_sequences(fbb, sequences);
                (
                    fb::Message::ForwardBatch,
                    fb::ForwardBatch::create(
                        fbb,
                        &fb::ForwardBatchArgs {
                            stream_id: stream_id.0,
                            extent_id: extent_id.0,
                            epoch: epoch.0,
                            start_offset: start_offset.0,
                            start_byte_pos: *start_byte_pos,
                            entry_count: *entry_count,
                            offset_span: *offset_span,
                            sequences: seqs_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::ForwardInitExtent {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                extent_capacity,
                cache_extents,
                min_extent_capacity,
                max_extent_capacity,
                extent_growth_factor,
                storage_class,
                timestamp_type,
                enable_extent_pool,
            } => (
                fb::Message::ForwardInitExtent,
                fb::ForwardInitExtent::create(
                    fbb,
                    &fb::ForwardInitExtentArgs {
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        start_offset: start_offset.0,
                        extent_capacity: *extent_capacity,
                        cache_extents: *cache_extents,
                        min_extent_capacity: *min_extent_capacity,
                        max_extent_capacity: *max_extent_capacity,
                        extent_growth_factor: *extent_growth_factor,
                        storage_class: to_fb_storage_class(*storage_class),
                        timestamp_type: to_fb_timestamp_type(*timestamp_type),
                        enable_extent_pool: *enable_extent_pool,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ForwardChecksum {
                stream_id,
                extent_id,
                epoch,
                checksum,
                committed_bytes,
            } => (
                fb::Message::ForwardChecksum,
                fb::ForwardChecksum::create(
                    fbb,
                    &fb::ForwardChecksumArgs {
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        checksum: *checksum,
                        committed_bytes: *committed_bytes,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ForwardFlushed {
                request_id,
                stream_id,
                extent_id,
                epoch,
            } => (
                fb::Message::ForwardFlushed,
                fb::ForwardFlushed::create(
                    fbb,
                    &fb::ForwardFlushedArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::ForwardFlushedAck {
                request_id,
                stream_id,
                extent_id,
            } => (
                fb::Message::ForwardFlushedAck,
                fb::ForwardFlushedAck::create(
                    fbb,
                    &fb::ForwardFlushedAckArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::FlushExtent {
                request_id,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            } => (
                fb::Message::FlushExtent,
                fb::FlushExtent::create(
                    fbb,
                    &fb::FlushExtentArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        epoch: epoch.0,
                        start_offset: *start_offset,
                        end_offset: *end_offset,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::FlushExtentResp {
                request_id,
                stream_id,
                extent_id,
            } => (
                fb::Message::FlushExtentResp,
                fb::FlushExtentResp::create(
                    fbb,
                    &fb::FlushExtentRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::FlushExtentRespError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            } => (
                fb::Message::FlushExtentRespError,
                fb::FlushExtentRespError::create(
                    fbb,
                    &fb::FlushExtentRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DescribeStream {
                request_id,
                stream_id,
                count,
                stream_name,
            } => {
                let name_off = match stream_name {
                    Some(name) => Some(fbb.create_string(checked_str("stream_name", name)?)),
                    None => None,
                };
                (
                    fb::Message::DescribeStream,
                    fb::DescribeStream::create(
                        fbb,
                        &fb::DescribeStreamArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            count: *count,
                            stream_name: name_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DescribeStreamResp {
                request_id,
                stream_id,
                extents,
            } => {
                let extents_off = build_fb_extent_infos(fbb, extents);
                (
                    fb::Message::DescribeStreamResp,
                    fb::DescribeStreamResp::create(
                        fbb,
                        &fb::DescribeStreamRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            extents: extents_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DescribeStreamRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::DescribeStreamRespError,
                fb::DescribeStreamRespError::create(
                    fbb,
                    &fb::DescribeStreamRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DescribeExtent {
                request_id,
                stream_id,
                extent_id,
            } => (
                fb::Message::DescribeExtent,
                fb::DescribeExtent::create(
                    fbb,
                    &fb::DescribeExtentArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DescribeExtentResp {
                request_id,
                stream_id,
                extents,
            } => {
                let extents_off = build_fb_extent_infos(fbb, extents);
                (
                    fb::Message::DescribeExtentResp,
                    fb::DescribeExtentResp::create(
                        fbb,
                        &fb::DescribeExtentRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            extents: extents_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DescribeExtentRespError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            } => (
                fb::Message::DescribeExtentRespError,
                fb::DescribeExtentRespError::create(
                    fbb,
                    &fb::DescribeExtentRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        extent_id: extent_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::Seek {
                request_id,
                stream_id,
                offset,
            } => (
                fb::Message::Seek,
                fb::Seek::create(
                    fbb,
                    &fb::SeekArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        offset: offset.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SeekResp {
                request_id,
                stream_id,
                offset,
                extents,
            } => {
                let extents_off = build_fb_extent_infos(fbb, extents);
                (
                    fb::Message::SeekResp,
                    fb::SeekResp::create(
                        fbb,
                        &fb::SeekRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            offset: offset.0,
                            extents: extents_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::SeekRespError {
                request_id,
                stream_id,
                offset,
                error_code,
            } => (
                fb::Message::SeekRespError,
                fb::SeekRespError::create(
                    fbb,
                    &fb::SeekRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        offset: offset.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SeekTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
            } => (
                fb::Message::SeekTimestamp,
                fb::SeekTimestamp::create(
                    fbb,
                    &fb::SeekTimestampArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        timestamp_ms: *timestamp_ms,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::SeekTimestampResp {
                request_id,
                stream_id,
                timestamp_ms,
                trim_offset,
                exact_match,
                extents,
            } => {
                let extents_off = build_fb_extent_infos(fbb, extents);
                let (has_exact, exact_offset, has_exact_timestamp, exact_timestamp_ms) =
                    match exact_match {
                        Some((off, Some(ts))) => (true, off.0, true, *ts),
                        Some((off, None)) => (true, off.0, false, 0),
                        None => (false, 0, false, 0),
                    };
                (
                    fb::Message::SeekTimestampResp,
                    fb::SeekTimestampResp::create(
                        fbb,
                        &fb::SeekTimestampRespArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            timestamp_ms: *timestamp_ms,
                            trim_offset: *trim_offset,
                            has_exact,
                            exact_offset,
                            has_exact_timestamp,
                            exact_timestamp_ms,
                            extents: extents_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::SeekTimestampRespError {
                request_id,
                stream_id,
                timestamp_ms,
                error_code,
            } => (
                fb::Message::SeekTimestampRespError,
                fb::SeekTimestampRespError::create(
                    fbb,
                    &fb::SeekTimestampRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        timestamp_ms: *timestamp_ms,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DescribeNode { request_id, target } => {
                let target_off = target.as_deref().map(|t| fbb.create_string(t));
                (
                    fb::Message::DescribeNode,
                    fb::DescribeNode::create(
                        fbb,
                        &fb::DescribeNodeArgs {
                            request_id: *request_id,
                            target: target_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DescribeNodeResp { request_id, nodes } => {
                let nodes_off = build_fb_node_details(fbb, nodes);
                (
                    fb::Message::DescribeNodeResp,
                    fb::DescribeNodeResp::create(
                        fbb,
                        &fb::DescribeNodeRespArgs {
                            request_id: *request_id,
                            nodes: nodes_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DescribeNodeRespError {
                request_id,
                error_code,
            } => (
                fb::Message::DescribeNodeRespError,
                fb::DescribeNodeRespError::create(
                    fbb,
                    &fb::DescribeNodeRespErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::IsolateNode {
                request_id,
                target,
                mode,
            } => {
                let target_off = fbb.create_string(target);
                (
                    fb::Message::IsolateNode,
                    fb::IsolateNode::create(
                        fbb,
                        &fb::IsolateNodeArgs {
                            request_id: *request_id,
                            target: Some(target_off),
                            mode: to_fb_isolate_mode(*mode),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::IsolateNodeResp { request_id, result } => {
                let node_id_off = fbb.create_string(&result.node_id);
                let addr_off = fbb.create_string(&result.addr);
                (
                    fb::Message::IsolateNodeResp,
                    fb::IsolateNodeResp::create(
                        fbb,
                        &fb::IsolateNodeRespArgs {
                            request_id: *request_id,
                            node_id: Some(node_id_off),
                            addr: Some(addr_off),
                            state: to_fb_node_state(result.state),
                            streams_sealed: result.streams_sealed,
                            streams_failed: result.streams_failed,
                            remaining_active_extents: result.remaining_active_extents,
                            unflushed_sealed_s3_extents: result.unflushed_sealed_s3_extents,
                            at_risk_sealed_s3_extents: result.at_risk_sealed_s3_extents,
                            drain_safe: result.drain_safe,
                            streams_skipped: result.streams_skipped,
                            streams_degraded: result.streams_degraded,
                            streams_sealed_only: result.streams_sealed_only,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::IsolateNodeRespError {
                request_id,
                error_code,
            } => (
                fb::Message::IsolateNodeRespError,
                fb::IsolateNodeRespError::create(
                    fbb,
                    &fb::IsolateNodeRespErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::UnisolateNode { request_id, target } => {
                let target_off = fbb.create_string(target);
                (
                    fb::Message::UnisolateNode,
                    fb::UnisolateNode::create(
                        fbb,
                        &fb::UnisolateNodeArgs {
                            request_id: *request_id,
                            target: Some(target_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::UnisolateNodeResp { request_id, node } => {
                let node_off = build_fb_node_detail(fbb, node);
                (
                    fb::Message::UnisolateNodeResp,
                    fb::UnisolateNodeResp::create(
                        fbb,
                        &fb::UnisolateNodeRespArgs {
                            request_id: *request_id,
                            node: Some(node_off),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::UnisolateNodeRespError {
                request_id,
                error_code,
            } => (
                fb::Message::UnisolateNodeRespError,
                fb::UnisolateNodeRespError::create(
                    fbb,
                    &fb::UnisolateNodeRespErrorArgs {
                        request_id: *request_id,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::HealReplica {
                request_id,
                stream_id,
                epoch,
                stalled_addrs,
            } => {
                let addr_offs: Vec<_> =
                    stalled_addrs.iter().map(|a| fbb.create_string(a)).collect();
                let addrs_vec = fbb.create_vector(&addr_offs);
                (
                    fb::Message::HealReplica,
                    fb::HealReplica::create(
                        fbb,
                        &fb::HealReplicaArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            epoch: epoch.0,
                            stalled_addrs: Some(addrs_vec),
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::HealReplicaResp {
                request_id,
                stream_id,
                new_epoch,
                action,
            } => (
                fb::Message::HealReplicaResp,
                fb::HealReplicaResp::create(
                    fbb,
                    &fb::HealReplicaRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        new_epoch: new_epoch.0,
                        action: to_fb_heal_replica_action(*action),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::HealReplicaRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::HealReplicaRespError,
                fb::HealReplicaRespError::create(
                    fbb,
                    &fb::HealReplicaRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DeleteStream {
                request_id,
                stream_id,
                s3_keys,
            } => {
                let s3_keys_off = if s3_keys.is_empty() {
                    None
                } else {
                    let offs: Vec<_> = s3_keys.iter().map(|k| fbb.create_string(k)).collect();
                    Some(fbb.create_vector(&offs))
                };
                (
                    fb::Message::DeleteStream,
                    fb::DeleteStream::create(
                        fbb,
                        &fb::DeleteStreamArgs {
                            request_id: *request_id,
                            stream_id: stream_id.0,
                            s3_keys: s3_keys_off,
                        },
                    )
                    .as_union_value(),
                )
            }
            VariableHeader::DeleteStreamResp {
                request_id,
                stream_id,
            } => (
                fb::Message::DeleteStreamResp,
                fb::DeleteStreamResp::create(
                    fbb,
                    &fb::DeleteStreamRespArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                    },
                )
                .as_union_value(),
            ),
            VariableHeader::DeleteStreamRespError {
                request_id,
                stream_id,
                error_code,
            } => (
                fb::Message::DeleteStreamRespError,
                fb::DeleteStreamRespError::create(
                    fbb,
                    &fb::DeleteStreamRespErrorArgs {
                        request_id: *request_id,
                        stream_id: stream_id.0,
                        error_code: to_fb_error_code(*error_code),
                    },
                )
                .as_union_value(),
            ),
        };
        Ok(res)
    }
}
