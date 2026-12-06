use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ExtentId, Offset, StreamId};

use super::helpers::{
    from_fb_bytes, from_fb_error_code, from_fb_extent_summaries, from_fb_policy, from_fb_sequences,
    from_fb_storage_class, from_fb_timestamp_type, missing_table,
};
use crate::fb::lake_stream::rpc as fb;
use crate::frame::VariableHeader;

pub(super) fn decode(meta: &fb::FrameMetadata<'_>) -> Option<Result<VariableHeader, StorageError>> {
    let vh = match meta.message_type() {
        fb::Message::Append => {
            let m = match meta.message_as_append().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta.message_as_append_ack().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta.message_as_append_ack_error().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::AppendAckError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                epoch: Epoch(m.epoch()),
                extent_id: ExtentId(m.extent_id()),
                error_code,
                trim_offset: m.trim_offset(),
            }
        }
        fb::Message::AppendBatch => {
            let m = match meta.message_as_append_batch().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::AppendBatch {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                epoch: Epoch(m.epoch()),
                entry_count: m.entry_count(),
                sequences: from_fb_sequences(m.sequences()),
            }
        }
        fb::Message::AppendBatchAck => {
            let m = match meta.message_as_append_batch_ack().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let timestamp_type = match from_fb_timestamp_type(m.timestamp_type()) {
                Ok(t) => t,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::AppendBatchAck {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                epoch: Epoch(m.epoch()),
                extent_id: ExtentId(m.extent_id()),
                base_offset: Offset(m.base_offset()),
                entry_count: m.entry_count(),
                offset_span: m.offset_span(),
                timestamp_ms: m.timestamp_ms(),
                timestamp_type,
                trim_offset: m.trim_offset(),
            }
        }
        fb::Message::Read => {
            let m = match meta.message_as_read().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta.message_as_read_resp().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta.message_as_read_resp_error().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::ReadRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                extent_id: ExtentId(m.extent_id()),
                offset: Offset(m.offset()),
                error_code,
            }
        }
        fb::Message::SealStreamManagerRequest => {
            let m = match meta
                .message_as_seal_stream_manager_request()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::SealStreamManagerRequest {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                epoch: Epoch(m.epoch()),
            }
        }
        fb::Message::SealStreamManagerResp => {
            let m = match meta
                .message_as_seal_stream_manager_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta
                .message_as_seal_stream_manager_resp_error()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::SealStreamManagerRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code,
            }
        }
        fb::Message::SealExtentNodePrepare => {
            let m = match meta
                .message_as_seal_extent_node_prepare()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::SealExtentNodePrepare {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                epoch: Epoch(m.epoch()),
                extent_id_from: ExtentId(m.extent_id_from()),
                start_offset: m.start_offset(),
            }
        }
        fb::Message::SealExtentNodeResp => {
            let m = match meta
                .message_as_seal_extent_node_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta
                .message_as_seal_extent_node_resp_error()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::SealExtentNodeRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code,
            }
        }
        fb::Message::SealExtentNodeCommit => {
            let m = match meta
                .message_as_seal_extent_node_commit()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta
                .message_as_seal_extent_node_commit_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::SealExtentNodeCommitResp {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                extent_id: ExtentId(m.extent_id()),
            }
        }
        fb::Message::CreateStream => {
            let m = match meta.message_as_create_stream().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let storage_class = match from_fb_storage_class(m.storage_class()) {
                Ok(sc) => sc,
                Err(e) => return Some(Err(e)),
            };
            let timestamp_type = match from_fb_timestamp_type(m.timestamp_type()) {
                Ok(t) => t,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::CreateStream {
                request_id: m.request_id(),
                stream_name: Bytes::copy_from_slice(m.stream_name().unwrap_or_default().as_bytes()),
                replication_factor: m.replication_factor(),
                storage_class,
                timestamp_type,
                policy: from_fb_policy(m.policy()),
            }
        }
        fb::Message::CreateStreamResp => {
            let m = match meta
                .message_as_create_stream_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta
                .message_as_create_stream_resp_error()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::CreateStreamRespError {
                request_id: m.request_id(),
                error_code,
            }
        }
        fb::Message::QueryOffset => {
            let m = match meta.message_as_query_offset().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::QueryOffset {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                require_active_primary: m.require_active_primary(),
            }
        }
        fb::Message::QueryOffsetResp => {
            let m = match meta
                .message_as_query_offset_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::QueryOffsetResp {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                offset: Offset(m.offset()),
            }
        }
        fb::Message::QueryOffsetRespError => {
            let m = match meta
                .message_as_query_offset_resp_error()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::QueryOffsetRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code,
            }
        }
        fb::Message::LookupTimestamp => {
            let m = match meta.message_as_lookup_timestamp().ok_or_else(missing_table) {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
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
            let m = match meta
                .message_as_lookup_timestamp_resp()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::LookupTimestampResp {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                offset: Offset(m.offset()),
                matched_timestamp_ms: m.found().then(|| m.matched_timestamp_ms()),
                need_sm_fallback: m.need_sm_fallback(),
            }
        }
        fb::Message::LookupTimestampRespError => {
            let m = match meta
                .message_as_lookup_timestamp_resp_error()
                .ok_or_else(missing_table)
            {
                Ok(m) => m,
                Err(e) => return Some(Err(e)),
            };
            let error_code = match from_fb_error_code(m.error_code()) {
                Ok(c) => c,
                Err(e) => return Some(Err(e)),
            };
            VariableHeader::LookupTimestampRespError {
                request_id: m.request_id(),
                stream_id: StreamId(m.stream_id()),
                error_code,
            }
        }
        _ => return None,
    };

    Some(Ok(vh))
}
