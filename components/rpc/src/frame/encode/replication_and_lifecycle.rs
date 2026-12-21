use common::errors::StorageError;
use flatbuffers::FlatBufferBuilder;

use super::helpers::{
    EncodedMessage, build_fb_bytes, build_fb_extent_summaries, build_fb_node_metrics,
    build_fb_progress_entries, build_fb_sequences, to_fb_error_code, to_fb_policy,
    to_fb_storage_class, to_fb_timestamp_type,
};
use crate::fb::lake_stream::rpc as fb;
use crate::frame::VariableHeader;

pub(super) fn encode<'a>(
    vh: &VariableHeader,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Result<EncodedMessage, StorageError> {
    let res = match vh {
        VariableHeader::Connect {
            request_id,
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            journal_enabled,
        } => {
            let node_id_off = fbb.create_string(node_id);
            let addr_off = fbb.create_string(addr);
            let az_off =
                (!availability_zone.is_empty()).then(|| fbb.create_string(availability_zone));
            let pg_off = (!placement_group.is_empty()).then(|| fbb.create_string(placement_group));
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
                        journal_enabled: *journal_enabled,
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
            arena,
        } => {
            let node_id_off = fbb.create_string(node_id);
            let metrics_off = build_fb_node_metrics(fbb, metrics);
            let arena_off = fb::ArenaReport::create(
                fbb,
                &fb::ArenaReportArgs {
                    limit: arena.limit,
                    windows: arena.windows,
                },
            );
            (
                fb::Message::Heartbeat,
                fb::Heartbeat::create(
                    fbb,
                    &fb::HeartbeatArgs {
                        request_id: *request_id,
                        node_id: Some(node_id_off),
                        metrics: Some(metrics_off),
                        arena: Some(arena_off),
                    },
                )
                .as_union_value(),
            )
        }
        VariableHeader::HeartbeatAck {
            request_id,
            arena_hints,
        } => {
            let hints_off = if arena_hints.is_empty() {
                None
            } else {
                let items: Vec<_> = arena_hints
                    .iter()
                    .map(|hint| {
                        let addr_off = fbb.create_string(&hint.addr);
                        fb::ArenaHint::create(
                            fbb,
                            &fb::ArenaHintArgs {
                                addr: Some(addr_off),
                                multiplier: hint.multiplier,
                            },
                        )
                    })
                    .collect();
                Some(fbb.create_vector(&items))
            };
            (
                fb::Message::HeartbeatAck,
                fb::HeartbeatAck::create(
                    fbb,
                    &fb::HeartbeatAckArgs {
                        request_id: *request_id,
                        arena_hints: hints_off,
                    },
                )
                .as_union_value(),
            )
        }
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
        VariableHeader::UpdateExtentImmutable {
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
                fb::Message::UpdateExtentImmutable,
                fb::UpdateExtentImmutable::create(
                    fbb,
                    &fb::UpdateExtentImmutableArgs {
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
        _ => unreachable!(
            "non-replication/lifecycle header routed to replication_and_lifecycle::encode"
        ),
    };
    Ok(res)
}
