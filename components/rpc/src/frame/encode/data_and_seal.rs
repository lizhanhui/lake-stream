use common::errors::StorageError;
use flatbuffers::FlatBufferBuilder;

use super::helpers::{
    EncodedMessage, build_fb_bytes, build_fb_extent_summaries, build_fb_sequences, checked_str,
    to_fb_error_code, to_fb_policy, to_fb_storage_class, to_fb_timestamp_type,
};
use crate::fb::lake_stream::rpc as fb;
use crate::frame::VariableHeader;

pub(super) fn encode<'a>(
    vh: &VariableHeader,
    fbb: &mut FlatBufferBuilder<'a>,
) -> Result<EncodedMessage, StorageError> {
    let res = match vh {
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
        _ => unreachable!("non-data/seal header routed to data_and_seal::encode"),
    };
    Ok(res)
}
