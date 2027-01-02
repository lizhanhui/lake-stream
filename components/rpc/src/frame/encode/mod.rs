mod data_and_seal;
mod discovery_and_admin;
mod helpers;
mod replication_and_lifecycle;

use std::cell::RefCell;

use bytes::{BufMut, BytesMut};
use common::errors::{InvalidFrameSnafu, StorageError};
use common::types::{FRAME_LENGTH_FIELD_LEN, METADATA_LENGTH_FIELD_LEN, PROTOCOL_VERSION};
use flatbuffers::FlatBufferBuilder;

use self::helpers::EncodedMessage;
use super::{Frame, MAX_FRAME_BODY_LEN, VariableHeader};
use crate::fb::lake_stream::rpc as fb;

thread_local! {
    /// Reusable per-thread FlatBufferBuilder for metadata serialization.
    /// Avoids heap allocation on every frame on the hot append/forward path.
    static FB_BUILDER: RefCell<FlatBufferBuilder<'static>> =
        RefCell::new(FlatBufferBuilder::with_capacity(256));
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
            let topic_token_off = self.topic_token.map(|t| {
                let ns = fbb.create_vector(&t.namespace_id);
                fb::TopicCreateTokenFb::create(
                    &mut fbb,
                    &fb::TopicCreateTokenFbArgs {
                        namespace_id: Some(ns),
                        provision_seq: t.provision_seq,
                    },
                )
            });
            let stream_spec_off = self.stream_spec.map(|s| {
                let pol = fb::ExtentPolicy::new(
                    s.policy.cache,
                    s.policy.min_capacity,
                    s.policy.max_capacity,
                    s.policy.scale_factor,
                    s.policy.enable_extent_pool,
                );
                let tok = s.topic_token.map(|t| {
                    let ns = fbb.create_vector(&t.namespace_id);
                    fb::TopicCreateTokenFb::create(
                        &mut fbb,
                        &fb::TopicCreateTokenFbArgs {
                            namespace_id: Some(ns),
                            provision_seq: t.provision_seq,
                        },
                    )
                });
                fb::StreamDescribeSpecFb::create(
                    &mut fbb,
                    &fb::StreamDescribeSpecFbArgs {
                        replication_factor: s.replication_factor,
                        storage_class: helpers::to_fb_storage_class(s.storage_class),
                        timestamp_type: helpers::to_fb_timestamp_type(s.timestamp_type),
                        policy: Some(&pol),
                        topic_token: tok,
                    },
                )
            });
            let meta = fb::FrameMetadata::create(
                &mut fbb,
                &fb::FrameMetadataArgs {
                    version: PROTOCOL_VERSION,
                    flags,
                    message_type: msg_type,
                    message: Some(msg_offset),
                    error_message: err_msg_off,
                    writer_token: self.writer_token,
                    topic_token: topic_token_off,
                    stream_spec: stream_spec_off,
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
    ) -> Result<EncodedMessage, StorageError> {
        match &self.variable_header {
            vh @ (VariableHeader::Append { .. }
            | VariableHeader::AppendAck { .. }
            | VariableHeader::AppendAckError { .. }
            | VariableHeader::AppendBatch { .. }
            | VariableHeader::AppendBatchAck { .. }
            | VariableHeader::Read { .. }
            | VariableHeader::ReadResp { .. }
            | VariableHeader::ReadRespError { .. }
            | VariableHeader::SealStreamManagerRequest { .. }
            | VariableHeader::SealStreamManagerResp { .. }
            | VariableHeader::SealStreamManagerRespError { .. }
            | VariableHeader::SealExtentNodePrepare { .. }
            | VariableHeader::SealExtentNodeResp { .. }
            | VariableHeader::SealExtentNodeRespError { .. }
            | VariableHeader::SealExtentNodeCommit { .. }
            | VariableHeader::SealExtentNodeCommitResp { .. }
            | VariableHeader::CreateStream { .. }
            | VariableHeader::CreateStreamResp { .. }
            | VariableHeader::CreateStreamRespError { .. }
            | VariableHeader::QueryOffset { .. }
            | VariableHeader::QueryOffsetResp { .. }
            | VariableHeader::QueryOffsetRespError { .. }
            | VariableHeader::LookupTimestamp { .. }
            | VariableHeader::LookupTimestampResp { .. }
            | VariableHeader::LookupTimestampRespError { .. }) => data_and_seal::encode(vh, fbb),

            vh @ (VariableHeader::Connect { .. }
            | VariableHeader::ConnectAck { .. }
            | VariableHeader::ConnectAckError { .. }
            | VariableHeader::Disconnect { .. }
            | VariableHeader::DisconnectAck { .. }
            | VariableHeader::DisconnectAckError { .. }
            | VariableHeader::Heartbeat { .. }
            | VariableHeader::HeartbeatAck { .. }
            | VariableHeader::HeartbeatError { .. }
            | VariableHeader::RegisterExtent { .. }
            | VariableHeader::RegisterExtentAck { .. }
            | VariableHeader::RegisterExtentAckError { .. }
            | VariableHeader::Watermark { .. }
            | VariableHeader::UpdateExtentImmutable { .. }
            | VariableHeader::UpdateExtentProgress { .. }
            | VariableHeader::UpdateExtentProgressBatch { .. }
            | VariableHeader::UpdateExtentFlushed { .. }
            | VariableHeader::UpdateExtentAck { .. }
            | VariableHeader::UpdateExtentError { .. }
            | VariableHeader::ReportExtents { .. }
            | VariableHeader::ReportExtentsResp { .. }
            | VariableHeader::ReportExtentsRespError { .. }
            | VariableHeader::Forward { .. }
            | VariableHeader::ForwardBatch { .. }
            | VariableHeader::ForwardInitExtent { .. }
            | VariableHeader::ForwardChecksum { .. }
            | VariableHeader::ForwardFlushed { .. }
            | VariableHeader::ForwardFlushedAck { .. }
            | VariableHeader::FlushExtent { .. }
            | VariableHeader::FlushExtentResp { .. }
            | VariableHeader::FlushExtentRespError { .. }) => {
                replication_and_lifecycle::encode(vh, fbb)
            }

            vh @ (VariableHeader::DescribeStream { .. }
            | VariableHeader::DescribeStreamResp { .. }
            | VariableHeader::DescribeStreamRespError { .. }
            | VariableHeader::DescribeExtent { .. }
            | VariableHeader::DescribeExtentResp { .. }
            | VariableHeader::DescribeExtentRespError { .. }
            | VariableHeader::Seek { .. }
            | VariableHeader::SeekResp { .. }
            | VariableHeader::SeekRespError { .. }
            | VariableHeader::SeekTimestamp { .. }
            | VariableHeader::SeekTimestampResp { .. }
            | VariableHeader::SeekTimestampRespError { .. }
            | VariableHeader::DescribeNode { .. }
            | VariableHeader::DescribeNodeResp { .. }
            | VariableHeader::DescribeNodeRespError { .. }
            | VariableHeader::IsolateNode { .. }
            | VariableHeader::IsolateNodeResp { .. }
            | VariableHeader::IsolateNodeRespError { .. }
            | VariableHeader::UnisolateNode { .. }
            | VariableHeader::UnisolateNodeResp { .. }
            | VariableHeader::UnisolateNodeRespError { .. }
            | VariableHeader::HealReplica { .. }
            | VariableHeader::HealReplicaResp { .. }
            | VariableHeader::HealReplicaRespError { .. }
            | VariableHeader::DeleteStream { .. }
            | VariableHeader::DeleteStreamResp { .. }
            | VariableHeader::DeleteStreamRespError { .. }
            | VariableHeader::DescribeTransitions { .. }
            | VariableHeader::DescribeTransitionsResp { .. }
            | VariableHeader::DescribeTransitionsRespError { .. }
            | VariableHeader::RepairStream { .. }
            | VariableHeader::RepairStreamResp { .. }
            | VariableHeader::RepairStreamRespError { .. }
            | VariableHeader::FenceWalWriterRequest { .. }
            | VariableHeader::FenceWalWriterResp { .. }
            | VariableHeader::FenceWalWriterRespError { .. }
            | VariableHeader::CloseTopicCreatesRequest { .. }
            | VariableHeader::CloseTopicCreatesResp { .. }
            | VariableHeader::CloseTopicCreatesRespError { .. }) => {
                discovery_and_admin::encode(vh, fbb)
            }
        }
    }
}
