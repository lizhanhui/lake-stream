use bytes::Bytes;
use common::errors::StorageError;
use common::types::{
    EntrySequence, Epoch, ExtentId, ExtentProgressEntry, Offset, StreamConfig, StreamId,
};

use super::helpers::{
    from_fb_bytes, from_fb_epoch_transitions, from_fb_error_code, from_fb_extent_infos,
    from_fb_extent_summaries, from_fb_heal_replica_action, from_fb_isolate_mode,
    from_fb_node_detail, from_fb_node_details, from_fb_node_metrics, from_fb_policy,
    from_fb_sequences, from_fb_storage_class, from_fb_timestamp_type, missing_table,
};
use crate::fb::lake_stream::rpc as fb;
use crate::frame::VariableHeader;

pub(super) fn decode(meta: &fb::FrameMetadata<'_>) -> Option<Result<VariableHeader, StorageError>> {
    Some(decode_inner(meta))
}

fn decode_inner(meta: &fb::FrameMetadata<'_>) -> Result<VariableHeader, StorageError> {
    let missing = missing_table;

    let vh = match meta.message_type() {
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
                journal_enabled: m.journal_enabled(),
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
            let arena = m
                .arena()
                .map(|a| common::types::ArenaReport {
                    limit: a.limit(),
                    windows: a.windows(),
                })
                .unwrap_or_default();
            VariableHeader::Heartbeat {
                request_id: m.request_id(),
                node_id: m.node_id().unwrap_or_default().to_string(),
                metrics: from_fb_node_metrics(m.metrics()),
                arena,
            }
        }
        fb::Message::HeartbeatAck => {
            let m = meta.message_as_heartbeat_ack().ok_or_else(missing)?;
            let arena_hints = m
                .arena_hints()
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|h| {
                            Some(common::types::ArenaHint {
                                addr: h.addr()?.to_owned(),
                                multiplier: h.multiplier().max(1),
                            })
                        })
                        .collect()
                })
                .unwrap_or_default();
            VariableHeader::HeartbeatAck {
                request_id: m.request_id(),
                arena_hints,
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
        fb::Message::UpdateExtentImmutable => {
            let m = meta
                .message_as_update_extent_immutable()
                .ok_or_else(missing)?;
            VariableHeader::UpdateExtentImmutable {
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
        fb::Message::DescribeTransitions => {
            let m = meta.message_as_describe_transitions().ok_or_else(missing)?;
            VariableHeader::DescribeTransitions {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                limit: m.limit(),
            }
        }
        fb::Message::DescribeTransitionsResp => {
            let m = meta
                .message_as_describe_transitions_resp()
                .ok_or_else(missing)?;
            VariableHeader::DescribeTransitionsResp {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                transitions: from_fb_epoch_transitions(m.transitions()),
            }
        }
        fb::Message::DescribeTransitionsRespError => {
            let m = meta
                .message_as_describe_transitions_resp_error()
                .ok_or_else(missing)?;
            VariableHeader::DescribeTransitionsRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code: from_fb_error_code(m.error_code())?,
            }
        }
        fb::Message::RepairStream => {
            let m = meta.message_as_repair_stream().ok_or_else(missing)?;
            VariableHeader::RepairStream {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                stream_name: m.stream_name().filter(|s| !s.is_empty()).map(str::to_owned),
                all_stuck: m.all_stuck(),
                dry_run: m.dry_run(),
                accept_data_loss: m.accept_data_loss(),
            }
        }
        fb::Message::RepairStreamResp => {
            let m = meta.message_as_repair_stream_resp().ok_or_else(missing)?;
            let mut results = Vec::new();
            if let Some(vec) = m.results() {
                results.reserve(vec.len());
                for item in vec {
                    let outcome = common::types::RepairOutcome::from_u8(item.outcome().0)
                        .unwrap_or(common::types::RepairOutcome::Failed);
                    results.push(common::types::RepairStreamItem {
                        stream_id: item.stream_id(),
                        stream_name: item.stream_name().unwrap_or_default().to_string(),
                        storage_class: from_fb_storage_class(item.storage_class())?,
                        old_epoch: item.old_epoch(),
                        new_epoch: item.new_epoch(),
                        sealed_end_offset: item.sealed_end_offset(),
                        new_primary_addr: item.new_primary_addr().unwrap_or_default().to_string(),
                        outcome,
                        data_loss: item.data_loss(),
                        detail: item.detail().unwrap_or_default().to_string(),
                    });
                }
            }
            VariableHeader::RepairStreamResp {
                request_id: m.request_id(),
                results,
            }
        }
        fb::Message::RepairStreamRespError => {
            let m = meta
                .message_as_repair_stream_resp_error()
                .ok_or_else(missing)?;
            VariableHeader::RepairStreamRespError {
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
            let node = m.node().ok_or_else(missing)?;
            VariableHeader::IsolateNodeResp {
                request_id: m.request_id(),
                node: from_fb_node_detail(node),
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
        fb::Message::FenceWalWriterRequest => {
            let m = meta
                .message_as_fence_wal_writer_request()
                .ok_or_else(missing)?;
            VariableHeader::FenceWalWriterRequest {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                writer_token: m.writer_token(),
                expected_min_committed_end: m.expected_min_committed_end(),
            }
        }
        fb::Message::FenceWalWriterResp => {
            let m = meta
                .message_as_fence_wal_writer_resp()
                .ok_or_else(missing)?;
            VariableHeader::FenceWalWriterResp {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                previous_epoch: Epoch(m.previous_epoch()),
                sealed_epoch: Epoch(m.sealed_epoch()),
                committed_end: m.committed_end(),
                writer_token: m.writer_token(),
                primary_addr: m.primary_addr().unwrap_or_default().to_string(),
            }
        }
        fb::Message::FenceWalWriterRespError => {
            let m = meta
                .message_as_fence_wal_writer_resp_error()
                .ok_or_else(missing)?;
            VariableHeader::FenceWalWriterRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code: from_fb_error_code(m.error_code())?,
            }
        }
        fb::Message::CloseTopicCreatesRequest => {
            let m = meta
                .message_as_close_topic_creates_request()
                .ok_or_else(missing)?;
            let ns: [u8; 16] = m
                .namespace_id()
                .map(|v| v.bytes())
                .unwrap_or_default()
                .try_into()
                .map_err(|_| {
                    common::errors::InvalidFrameSnafu {
                        message: "CloseTopicCreatesRequest.namespace_id must be 16 bytes",
                    }
                    .build()
                })?;
            VariableHeader::CloseTopicCreatesRequest {
                request_id: m.request_id(),
                namespace_id: ns,
                provision_seq: m.provision_seq(),
            }
        }
        fb::Message::CloseTopicCreatesResp => {
            let m = meta
                .message_as_close_topic_creates_resp()
                .ok_or_else(missing)?;
            VariableHeader::CloseTopicCreatesResp {
                request_id: m.request_id(),
            }
        }
        fb::Message::CloseTopicCreatesRespError => {
            let m = meta
                .message_as_close_topic_creates_resp_error()
                .ok_or_else(missing)?;
            VariableHeader::CloseTopicCreatesRespError {
                request_id: m.request_id(),
                error_code: from_fb_error_code(m.error_code())?,
            }
        }
        other => {
            return Err(common::errors::InvalidFrameSnafu {
                message: format!("unknown or missing FlatBuffers message type: {}", other.0),
            }
            .build());
        }
    };

    Ok(vh)
}
