pub mod header;

mod decode;
mod encode;
mod error_constructors;

#[cfg(test)]
mod tests;

use bytes::Bytes;
use common::topic_fence::{StreamDescribeSpec, TopicCreateToken};
use common::types::{
    EntrySequence, Epoch, ExtentId, FLAG_DESCRIBE_STREAM_BY_NAME, FLAG_EXTENT_FLUSHED,
    FLAG_EXTENT_PROGRESS, FLAG_EXTENT_SEALED, FLAG_FORWARD_APPEND, FLAG_FORWARD_CHECKSUM,
    FLAG_FORWARD_FLUSHED, FLAG_FORWARD_FLUSHED_ACK, FLAG_FORWARD_INIT_EXTENT, FLAG_RESPONSE,
    FLAG_RESPONSE_ERROR, FLAG_SEAL_COMMIT, FLAG_SEAL_COMMIT_RESP, FLAG_SYSTEM_TICK, Offset, Opcode,
    PROTOCOL_VERSION, StreamId,
};

pub use header::{FixedHeader, VariableHeader};

/// Maximum permitted frame body length (`remaining_length`, 64 MiB).
///
/// Enforced on both encode and decode so a malformed or malicious peer cannot
/// trigger multi-gigabyte allocations from a 32-bit wire length prefix.
pub use common::types::MAX_FRAME_BODY_LEN;

/// A wire protocol frame.
///
/// Wire layout (length-field style with FlatBuffers metadata):
/// ```text
/// [frame_length: u32 BE][metadata_length: u32 BE][flatbuffer_metadata][binary_bulk_payload]
/// ```
///
/// - `frame_length` = `4 + metadata_length + binary_bulk_payload.len()`
/// - `metadata_length` = byte length of the FlatBuffer-encoded `FrameMetadata` table
///   (`components/rpc/flatbuffers/protocol.fbs`, file identifier `"LSTR"`).
/// - `binary_bulk_payload` = raw zero-copy application/bulk payload bytes (never copied
///   through the FlatBufferBuilder).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub header: FixedHeader,
    pub variable_header: VariableHeader,
    /// Raw zero-copy user message data (`Append`, `AppendBatch`, `Forward`, `ForwardBatch`, `ReadResp`).
    /// Always `None` for control-plane frames.
    pub payload: Option<Bytes>,
    /// Human-readable error detail carried in `FrameMetadata.error_message` on `*Error` responses.
    pub error_message: Option<String>,
    /// Optional managed-WAL writer token (`0` for unmanaged streams, `>= 1` for managed WAL streams).
    pub writer_token: u64,
    /// Optional broker topic create-fence token (`(namespace_id, provision_seq)`).
    pub topic_token: Option<TopicCreateToken>,
    /// Optional immutable stream spec returned on `DescribeStreamResp`.
    pub stream_spec: Option<StreamDescribeSpec>,
}

impl Default for Frame {
    fn default() -> Self {
        Frame {
            header: FixedHeader {
                opcode: Opcode::Connect,
                version: PROTOCOL_VERSION,
                flags: 0,
            },
            variable_header: VariableHeader::ConnectAck { request_id: 0 },
            payload: None,
            error_message: None,
            writer_token: 0,
            topic_token: None,
            stream_spec: None,
        }
    }
}

impl Frame {
    /// Create a new frame from a variable header and optional user-data bulk payload.
    pub fn new(variable_header: VariableHeader, payload: Option<Bytes>) -> Self {
        let opcode = variable_header.opcode();
        Frame {
            header: FixedHeader {
                opcode,
                version: PROTOCOL_VERSION,
                flags: 0, // computed on encode
            },
            variable_header,
            payload,
            error_message: None,
            writer_token: 0,
            topic_token: None,
            stream_spec: None,
        }
    }

    /// Attach a managed-WAL writer token (`>= 1`) to this frame.
    pub fn with_writer_token(mut self, writer_token: u64) -> Self {
        self.writer_token = writer_token;
        self
    }

    /// Attach a broker topic create-fence token to this frame.
    pub fn with_topic_token(mut self, topic_token: Option<TopicCreateToken>) -> Self {
        self.topic_token = topic_token;
        self
    }

    /// Return the broker topic create-fence token carried on this frame.
    #[inline]
    pub fn topic_token(&self) -> Option<TopicCreateToken> {
        self.topic_token
    }

    /// Attach immutable stream metadata to a `DescribeStreamResp` frame.
    pub fn with_stream_spec(mut self, stream_spec: Option<StreamDescribeSpec>) -> Self {
        self.stream_spec = stream_spec;
        self
    }

    /// Return the immutable stream spec carried on a `DescribeStreamResp` frame.
    #[inline]
    pub fn stream_spec(&self) -> Option<StreamDescribeSpec> {
        self.stream_spec
    }

    /// Return the managed-WAL writer token carried on this frame (`0` if unmanaged).
    #[inline]
    pub fn writer_token(&self) -> u64 {
        self.writer_token
    }

    /// Create an error response frame carrying `message` in FlatBuffers `FrameMetadata.error_message`.
    pub fn with_error_message(variable_header: VariableHeader, message: &str) -> Self {
        let opcode = variable_header.opcode();
        Frame {
            header: FixedHeader {
                opcode,
                version: PROTOCOL_VERSION,
                flags: 0, // computed on encode
            },
            variable_header,
            payload: None,
            error_message: (!message.is_empty()).then(|| message.to_string()),
            writer_token: 0,
            topic_token: None,
            stream_spec: None,
        }
    }

    /// Return the error message carried in FlatBuffers metadata (empty string if none).
    #[inline]
    pub fn error_message(&self) -> &str {
        self.error_message.as_deref().unwrap_or("")
    }

    /// Create a system tick frame for idle-shrink capacity scaling.
    ///
    /// This is a synthetic Append with `FLAG_SYSTEM_TICK` set and no payload.
    /// It flows through the normal `handle_append` path but triggers idle-shrink
    /// instead of writing to the arena.
    pub fn system_tick(stream_id: StreamId, epoch: Epoch) -> Self {
        Frame {
            header: FixedHeader {
                opcode: Opcode::Append,
                version: PROTOCOL_VERSION,
                flags: FLAG_SYSTEM_TICK,
            },
            variable_header: VariableHeader::Append {
                request_id: 0,
                stream_id,
                epoch,
                offset_span: 1,
                timestamp_ms: 0,
                sequence: EntrySequence::NONE,
            },
            payload: None,
            error_message: None,
            writer_token: 0,
            topic_token: None,
            stream_spec: None,
        }
    }

    /// Get the opcode for this frame.
    pub fn opcode(&self) -> Opcode {
        self.header.opcode
    }

    /// Get the request_id for this frame (0 for opcodes without request_id).
    pub fn request_id(&self) -> u32 {
        match &self.variable_header {
            VariableHeader::Append { request_id, .. }
            | VariableHeader::AppendAck { request_id, .. }
            | VariableHeader::AppendAckError { request_id, .. }
            | VariableHeader::AppendBatch { request_id, .. }
            | VariableHeader::AppendBatchAck { request_id, .. }
            | VariableHeader::Read { request_id, .. }
            | VariableHeader::ReadResp { request_id, .. }
            | VariableHeader::ReadRespError { request_id, .. }
            | VariableHeader::SealStreamManagerRequest { request_id, .. }
            | VariableHeader::SealStreamManagerResp { request_id, .. }
            | VariableHeader::SealStreamManagerRespError { request_id, .. }
            | VariableHeader::SealExtentNodePrepare { request_id, .. }
            | VariableHeader::SealExtentNodeResp { request_id, .. }
            | VariableHeader::SealExtentNodeRespError { request_id, .. }
            | VariableHeader::CreateStream { request_id, .. }
            | VariableHeader::CreateStreamResp { request_id, .. }
            | VariableHeader::CreateStreamRespError { request_id, .. }
            | VariableHeader::QueryOffset { request_id, .. }
            | VariableHeader::QueryOffsetResp { request_id, .. }
            | VariableHeader::QueryOffsetRespError { request_id, .. }
            | VariableHeader::LookupTimestamp { request_id, .. }
            | VariableHeader::LookupTimestampResp { request_id, .. }
            | VariableHeader::LookupTimestampRespError { request_id, .. }
            | VariableHeader::Connect { request_id, .. }
            | VariableHeader::ConnectAck { request_id }
            | VariableHeader::ConnectAckError { request_id, .. }
            | VariableHeader::Disconnect { request_id, .. }
            | VariableHeader::DisconnectAck { request_id }
            | VariableHeader::DisconnectAckError { request_id, .. }
            | VariableHeader::Heartbeat { request_id, .. }
            | VariableHeader::HeartbeatAck { request_id, .. }
            | VariableHeader::HeartbeatError { request_id, .. }
            | VariableHeader::RegisterExtent { request_id, .. }
            | VariableHeader::RegisterExtentAck { request_id, .. }
            | VariableHeader::RegisterExtentAckError { request_id, .. }
            | VariableHeader::ReportExtents { request_id, .. }
            | VariableHeader::ReportExtentsResp { request_id, .. }
            | VariableHeader::ReportExtentsRespError { request_id, .. }
            | VariableHeader::DescribeStream { request_id, .. }
            | VariableHeader::DescribeStreamResp { request_id, .. }
            | VariableHeader::DescribeStreamRespError { request_id, .. }
            | VariableHeader::DescribeExtent { request_id, .. }
            | VariableHeader::DescribeExtentResp { request_id, .. }
            | VariableHeader::DescribeExtentRespError { request_id, .. }
            | VariableHeader::Seek { request_id, .. }
            | VariableHeader::SeekResp { request_id, .. }
            | VariableHeader::SeekRespError { request_id, .. }
            | VariableHeader::SeekTimestamp { request_id, .. }
            | VariableHeader::SeekTimestampResp { request_id, .. }
            | VariableHeader::SeekTimestampRespError { request_id, .. }
            | VariableHeader::DescribeNode { request_id, .. }
            | VariableHeader::DescribeNodeResp { request_id, .. }
            | VariableHeader::DescribeNodeRespError { request_id, .. }
            | VariableHeader::IsolateNode { request_id, .. }
            | VariableHeader::IsolateNodeResp { request_id, .. }
            | VariableHeader::IsolateNodeRespError { request_id, .. }
            | VariableHeader::UnisolateNode { request_id, .. }
            | VariableHeader::UnisolateNodeResp { request_id, .. }
            | VariableHeader::UnisolateNodeRespError { request_id, .. }
            | VariableHeader::HealReplica { request_id, .. }
            | VariableHeader::HealReplicaResp { request_id, .. }
            | VariableHeader::HealReplicaRespError { request_id, .. }
            | VariableHeader::DeleteStream { request_id, .. }
            | VariableHeader::DeleteStreamResp { request_id, .. }
            | VariableHeader::DeleteStreamRespError { request_id, .. }
            | VariableHeader::DescribeTransitions { request_id, .. }
            | VariableHeader::DescribeTransitionsResp { request_id, .. }
            | VariableHeader::DescribeTransitionsRespError { request_id, .. }
            | VariableHeader::RepairStream { request_id, .. }
            | VariableHeader::RepairStreamResp { request_id, .. }
            | VariableHeader::RepairStreamRespError { request_id, .. }
            | VariableHeader::FenceWalWriterRequest { request_id, .. }
            | VariableHeader::FenceWalWriterResp { request_id, .. }
            | VariableHeader::FenceWalWriterRespError { request_id, .. }
            | VariableHeader::CloseTopicCreatesRequest { request_id, .. }
            | VariableHeader::CloseTopicCreatesResp { request_id }
            | VariableHeader::CloseTopicCreatesRespError { request_id, .. }
            | VariableHeader::FlushExtent { request_id, .. }
            | VariableHeader::FlushExtentResp { request_id, .. }
            | VariableHeader::FlushExtentRespError { request_id, .. }
            | VariableHeader::SealExtentNodeCommit { request_id, .. }
            | VariableHeader::SealExtentNodeCommitResp { request_id, .. }
            | VariableHeader::UpdateExtentImmutable { request_id, .. }
            | VariableHeader::UpdateExtentProgress { request_id, .. }
            | VariableHeader::UpdateExtentProgressBatch { request_id, .. }
            | VariableHeader::UpdateExtentFlushed { request_id, .. }
            | VariableHeader::UpdateExtentAck { request_id, .. }
            | VariableHeader::UpdateExtentError { request_id, .. }
            | VariableHeader::ForwardFlushed { request_id, .. }
            | VariableHeader::ForwardFlushedAck { request_id, .. } => *request_id,
            VariableHeader::Watermark { .. }
            | VariableHeader::Forward { .. }
            | VariableHeader::ForwardBatch { .. }
            | VariableHeader::ForwardInitExtent { .. }
            | VariableHeader::ForwardChecksum { .. } => 0,
        }
    }

    /// Get the stream_id for this frame (StreamId(0) for opcodes without stream_id).
    pub fn stream_id(&self) -> StreamId {
        match &self.variable_header {
            VariableHeader::Append { stream_id, .. }
            | VariableHeader::AppendAck { stream_id, .. }
            | VariableHeader::AppendAckError { stream_id, .. }
            | VariableHeader::AppendBatch { stream_id, .. }
            | VariableHeader::AppendBatchAck { stream_id, .. }
            | VariableHeader::Read { stream_id, .. }
            | VariableHeader::ReadResp { stream_id, .. }
            | VariableHeader::ReadRespError { stream_id, .. }
            | VariableHeader::SealStreamManagerRequest { stream_id, .. }
            | VariableHeader::SealStreamManagerResp { stream_id, .. }
            | VariableHeader::SealStreamManagerRespError { stream_id, .. }
            | VariableHeader::FenceWalWriterRequest { stream_id, .. }
            | VariableHeader::FenceWalWriterResp { stream_id, .. }
            | VariableHeader::FenceWalWriterRespError { stream_id, .. }
            | VariableHeader::SealExtentNodePrepare { stream_id, .. }
            | VariableHeader::SealExtentNodeResp { stream_id, .. }
            | VariableHeader::SealExtentNodeRespError { stream_id, .. }
            | VariableHeader::CreateStreamResp { stream_id, .. }
            | VariableHeader::QueryOffset { stream_id, .. }
            | VariableHeader::QueryOffsetResp { stream_id, .. }
            | VariableHeader::QueryOffsetRespError { stream_id, .. }
            | VariableHeader::LookupTimestamp { stream_id, .. }
            | VariableHeader::LookupTimestampResp { stream_id, .. }
            | VariableHeader::LookupTimestampRespError { stream_id, .. }
            | VariableHeader::RegisterExtentAck { stream_id, .. }
            | VariableHeader::RegisterExtentAckError { stream_id, .. }
            | VariableHeader::Watermark { stream_id, .. }
            | VariableHeader::Forward { stream_id, .. }
            | VariableHeader::ForwardBatch { stream_id, .. }
            | VariableHeader::ForwardInitExtent { stream_id, .. }
            | VariableHeader::ForwardChecksum { stream_id, .. }
            | VariableHeader::FlushExtent { stream_id, .. }
            | VariableHeader::FlushExtentResp { stream_id, .. }
            | VariableHeader::FlushExtentRespError { stream_id, .. }
            | VariableHeader::SealExtentNodeCommit { stream_id, .. }
            | VariableHeader::SealExtentNodeCommitResp { stream_id, .. }
            | VariableHeader::UpdateExtentImmutable { stream_id, .. }
            | VariableHeader::UpdateExtentProgress { stream_id, .. }
            | VariableHeader::UpdateExtentFlushed { stream_id, .. }
            | VariableHeader::UpdateExtentAck { stream_id, .. }
            | VariableHeader::UpdateExtentError { stream_id, .. }
            | VariableHeader::ForwardFlushed { stream_id, .. }
            | VariableHeader::ForwardFlushedAck { stream_id, .. }
            | VariableHeader::ReportExtents { stream_id, .. }
            | VariableHeader::ReportExtentsResp { stream_id, .. }
            | VariableHeader::ReportExtentsRespError { stream_id, .. }
            | VariableHeader::DescribeStream { stream_id, .. }
            | VariableHeader::DescribeStreamResp { stream_id, .. }
            | VariableHeader::DescribeStreamRespError { stream_id, .. }
            | VariableHeader::DescribeExtent { stream_id, .. }
            | VariableHeader::DescribeExtentResp { stream_id, .. }
            | VariableHeader::DescribeExtentRespError { stream_id, .. }
            | VariableHeader::Seek { stream_id, .. }
            | VariableHeader::SeekResp { stream_id, .. }
            | VariableHeader::SeekRespError { stream_id, .. }
            | VariableHeader::SeekTimestamp { stream_id, .. }
            | VariableHeader::SeekTimestampResp { stream_id, .. }
            | VariableHeader::SeekTimestampRespError { stream_id, .. }
            | VariableHeader::HealReplica { stream_id, .. }
            | VariableHeader::HealReplicaResp { stream_id, .. }
            | VariableHeader::HealReplicaRespError { stream_id, .. }
            | VariableHeader::DeleteStream { stream_id, .. }
            | VariableHeader::DeleteStreamResp { stream_id, .. }
            | VariableHeader::DeleteStreamRespError { stream_id, .. }
            | VariableHeader::DescribeTransitions { stream_id, .. }
            | VariableHeader::DescribeTransitionsResp { stream_id, .. }
            | VariableHeader::DescribeTransitionsRespError { stream_id, .. }
            | VariableHeader::RepairStream { stream_id, .. } => *stream_id,
            VariableHeader::RegisterExtent { config, .. } => config.stream_id,
            _ => StreamId(0),
        }
    }

    /// Get the offset for this frame (Offset(0) for opcodes without offset).
    pub fn offset(&self) -> Offset {
        match &self.variable_header {
            VariableHeader::AppendAck { offset, .. }
            | VariableHeader::AppendBatchAck {
                base_offset: offset,
                ..
            }
            | VariableHeader::ReadResp {
                base_offset: offset,
                ..
            }
            | VariableHeader::ReadRespError { offset, .. }
            | VariableHeader::SealStreamManagerResp { offset, .. }
            | VariableHeader::QueryOffsetResp { offset, .. }
            | VariableHeader::LookupTimestampResp { offset, .. }
            | VariableHeader::Watermark { offset, .. }
            | VariableHeader::Forward { offset, .. }
            | VariableHeader::ForwardBatch {
                start_offset: offset,
                ..
            }
            | VariableHeader::Seek { offset, .. }
            | VariableHeader::SeekResp { offset, .. }
            | VariableHeader::SeekRespError { offset, .. } => *offset,
            VariableHeader::Read { offset, .. } => *offset,
            _ => Offset(0),
        }
    }

    /// Get the extent_id for this frame (ExtentId(0) for opcodes without extent_id).
    pub fn extent_id(&self) -> ExtentId {
        match &self.variable_header {
            VariableHeader::AppendAck { extent_id, .. }
            | VariableHeader::AppendAckError { extent_id, .. }
            | VariableHeader::AppendBatchAck { extent_id, .. }
            | VariableHeader::Read { extent_id, .. }
            | VariableHeader::ReadRespError { extent_id, .. }
            | VariableHeader::SealExtentNodeResp { extent_id, .. }
            | VariableHeader::RegisterExtentAck { extent_id, .. }
            | VariableHeader::RegisterExtentAckError { extent_id, .. }
            | VariableHeader::RegisterExtent { extent_id, .. }
            | VariableHeader::Forward { extent_id, .. }
            | VariableHeader::ForwardBatch { extent_id, .. }
            | VariableHeader::ForwardInitExtent { extent_id, .. }
            | VariableHeader::ForwardChecksum { extent_id, .. }
            | VariableHeader::FlushExtent { extent_id, .. }
            | VariableHeader::FlushExtentResp { extent_id, .. }
            | VariableHeader::FlushExtentRespError { extent_id, .. }
            | VariableHeader::SealExtentNodeCommit { extent_id, .. }
            | VariableHeader::SealExtentNodeCommitResp { extent_id, .. }
            | VariableHeader::UpdateExtentProgress { extent_id, .. }
            | VariableHeader::UpdateExtentFlushed { extent_id, .. }
            | VariableHeader::UpdateExtentAck { extent_id, .. }
            | VariableHeader::ForwardFlushed { extent_id, .. }
            | VariableHeader::ForwardFlushedAck { extent_id, .. }
            | VariableHeader::Watermark { extent_id, .. }
            | VariableHeader::DescribeExtent { extent_id, .. }
            | VariableHeader::DescribeExtentRespError { extent_id, .. } => *extent_id,
            VariableHeader::UpdateExtentImmutable {
                sealed_extent_id, ..
            } => *sealed_extent_id,
            VariableHeader::SealExtentNodePrepare { extent_id_from, .. } => *extent_id_from,
            _ => ExtentId(0),
        }
    }

    /// Get the epoch for this frame (Epoch(0) for opcodes without epoch).
    pub fn epoch(&self) -> Epoch {
        match &self.variable_header {
            VariableHeader::Append { epoch, .. }
            | VariableHeader::AppendAck { epoch, .. }
            | VariableHeader::AppendAckError { epoch, .. }
            | VariableHeader::AppendBatch { epoch, .. }
            | VariableHeader::AppendBatchAck { epoch, .. } => *epoch,
            VariableHeader::SealStreamManagerRequest { epoch, .. }
            | VariableHeader::SealExtentNodePrepare { epoch, .. }
            | VariableHeader::SealExtentNodeResp { epoch, .. }
            | VariableHeader::SealExtentNodeCommit { epoch, .. } => *epoch,
            VariableHeader::SealStreamManagerResp { new_epoch, .. } => *new_epoch,
            VariableHeader::RegisterExtent { config, .. } => config.epoch,
            VariableHeader::UpdateExtentImmutable { epoch, .. }
            | VariableHeader::UpdateExtentProgress { epoch, .. }
            | VariableHeader::UpdateExtentFlushed { epoch, .. } => *epoch,
            VariableHeader::Forward { epoch, .. }
            | VariableHeader::ForwardBatch { epoch, .. }
            | VariableHeader::ForwardInitExtent { epoch, .. }
            | VariableHeader::ForwardChecksum { epoch, .. }
            | VariableHeader::ForwardFlushed { epoch, .. }
            | VariableHeader::FlushExtent { epoch, .. } => *epoch,
            VariableHeader::ReportExtents { epoch, .. }
            | VariableHeader::ReportExtentsResp { epoch, .. }
            | VariableHeader::ReportExtentsRespError { epoch, .. } => *epoch,
            _ => Epoch(0),
        }
    }

    /// Get the count for this frame (0 for opcodes without count).
    pub fn count(&self) -> u32 {
        match &self.variable_header {
            VariableHeader::Read {
                max_entries: count, ..
            }
            | VariableHeader::ReadResp {
                entry_count: count, ..
            }
            | VariableHeader::DescribeStream { count, .. }
            | VariableHeader::AppendBatch {
                entry_count: count, ..
            }
            | VariableHeader::AppendBatchAck {
                entry_count: count, ..
            }
            | VariableHeader::ForwardBatch {
                entry_count: count, ..
            } => *count,
            _ => 0,
        }
    }

    /// Get the logical offset span for this frame (0 for opcodes without offset_span).
    pub fn offset_span(&self) -> u32 {
        match &self.variable_header {
            VariableHeader::Append { offset_span, .. }
            | VariableHeader::AppendAck { offset_span, .. }
            | VariableHeader::AppendBatchAck { offset_span, .. }
            | VariableHeader::Forward { offset_span, .. }
            | VariableHeader::ForwardBatch { offset_span, .. } => *offset_span,
            _ => 0,
        }
    }

    /// Get the inline `trim_offset` carried by `AppendAck` / `AppendBatchAck` / `AppendAckError`.
    pub fn trim_offset(&self) -> u64 {
        match &self.variable_header {
            VariableHeader::AppendAck { trim_offset, .. }
            | VariableHeader::AppendBatchAck { trim_offset, .. }
            | VariableHeader::AppendAckError { trim_offset, .. } => *trim_offset,
            _ => 0,
        }
    }

    /// Get the optional S3 object key carried by a `Read` frame for stateless cold reads.
    pub fn s3_key(&self) -> Option<&str> {
        match &self.variable_header {
            VariableHeader::Read { s3_key, .. } => s3_key.as_deref(),
            _ => None,
        }
    }

    /// Get the error_code for this frame (0 for non-error frames).
    pub fn error_code(&self) -> u16 {
        match &self.variable_header {
            VariableHeader::AppendAckError { error_code, .. }
            | VariableHeader::ReadRespError { error_code, .. }
            | VariableHeader::SealStreamManagerRespError { error_code, .. }
            | VariableHeader::SealExtentNodeRespError { error_code, .. }
            | VariableHeader::CreateStreamRespError { error_code, .. }
            | VariableHeader::QueryOffsetRespError { error_code, .. }
            | VariableHeader::LookupTimestampRespError { error_code, .. }
            | VariableHeader::ConnectAckError { error_code, .. }
            | VariableHeader::DisconnectAckError { error_code, .. }
            | VariableHeader::HeartbeatError { error_code, .. }
            | VariableHeader::RegisterExtentAckError { error_code, .. }
            | VariableHeader::ReportExtentsRespError { error_code, .. }
            | VariableHeader::DescribeStreamRespError { error_code, .. }
            | VariableHeader::DescribeExtentRespError { error_code, .. }
            | VariableHeader::SeekRespError { error_code, .. }
            | VariableHeader::SeekTimestampRespError { error_code, .. }
            | VariableHeader::DescribeNodeRespError { error_code, .. }
            | VariableHeader::IsolateNodeRespError { error_code, .. }
            | VariableHeader::UnisolateNodeRespError { error_code, .. }
            | VariableHeader::HealReplicaRespError { error_code, .. }
            | VariableHeader::DeleteStreamRespError { error_code, .. }
            | VariableHeader::DescribeTransitionsRespError { error_code, .. }
            | VariableHeader::RepairStreamRespError { error_code, .. }
            | VariableHeader::FenceWalWriterRespError { error_code, .. }
            | VariableHeader::CloseTopicCreatesRespError { error_code, .. }
            | VariableHeader::FlushExtentRespError { error_code, .. }
            | VariableHeader::UpdateExtentError { error_code, .. } => *error_code as u16,
            _ => 0,
        }
    }

    pub fn is_error_response(&self) -> bool {
        self.flags() & FLAG_RESPONSE_ERROR != 0
    }

    /// Get the flags byte for this frame on the wire.
    ///
    /// For response/error variants, flags are computed from the variant type.
    /// For other opcodes, returns `header.flags`.
    pub fn flags(&self) -> u8 {
        let computed = match &self.variable_header {
            // ── Error responses: FLAG_RESPONSE_ERROR (0x80) ──
            VariableHeader::AppendAckError { .. }
            | VariableHeader::ReadRespError { .. }
            | VariableHeader::SealStreamManagerRespError { .. }
            | VariableHeader::SealExtentNodeRespError { .. }
            | VariableHeader::CreateStreamRespError { .. }
            | VariableHeader::QueryOffsetRespError { .. }
            | VariableHeader::LookupTimestampRespError { .. }
            | VariableHeader::ConnectAckError { .. }
            | VariableHeader::DisconnectAckError { .. }
            | VariableHeader::HeartbeatError { .. }
            | VariableHeader::RegisterExtentAckError { .. }
            | VariableHeader::ReportExtentsRespError { .. }
            | VariableHeader::DescribeStreamRespError { .. }
            | VariableHeader::DescribeExtentRespError { .. }
            | VariableHeader::SeekRespError { .. }
            | VariableHeader::SeekTimestampRespError { .. }
            | VariableHeader::DescribeNodeRespError { .. }
            | VariableHeader::IsolateNodeRespError { .. }
            | VariableHeader::UnisolateNodeRespError { .. }
            | VariableHeader::HealReplicaRespError { .. }
            | VariableHeader::DeleteStreamRespError { .. }
            | VariableHeader::DescribeTransitionsRespError { .. }
            | VariableHeader::RepairStreamRespError { .. }
            | VariableHeader::FenceWalWriterRespError { .. }
            | VariableHeader::CloseTopicCreatesRespError { .. }
            | VariableHeader::FlushExtentRespError { .. }
            | VariableHeader::UpdateExtentError { .. } => FLAG_RESPONSE_ERROR,
            // ── Success responses: FLAG_RESPONSE (0x01) ──
            VariableHeader::AppendAck { .. }
            | VariableHeader::AppendBatchAck { .. }
            | VariableHeader::ReadResp { .. }
            | VariableHeader::SealStreamManagerResp { .. }
            | VariableHeader::SealExtentNodeResp { .. }
            | VariableHeader::CreateStreamResp { .. }
            | VariableHeader::QueryOffsetResp { .. }
            | VariableHeader::LookupTimestampResp { .. }
            | VariableHeader::ConnectAck { .. }
            | VariableHeader::DisconnectAck { .. }
            | VariableHeader::HeartbeatAck { .. }
            | VariableHeader::RegisterExtentAck { .. }
            | VariableHeader::ReportExtentsResp { .. }
            | VariableHeader::DescribeStreamResp { .. }
            | VariableHeader::DescribeExtentResp { .. }
            | VariableHeader::SeekResp { .. }
            | VariableHeader::SeekTimestampResp { .. }
            | VariableHeader::DescribeNodeResp { .. }
            | VariableHeader::IsolateNodeResp { .. }
            | VariableHeader::UnisolateNodeResp { .. }
            | VariableHeader::HealReplicaResp { .. }
            | VariableHeader::DeleteStreamResp { .. }
            | VariableHeader::DescribeTransitionsResp { .. }
            | VariableHeader::RepairStreamResp { .. }
            | VariableHeader::FenceWalWriterResp { .. }
            | VariableHeader::CloseTopicCreatesResp { .. }
            | VariableHeader::FlushExtentResp { .. }
            | VariableHeader::UpdateExtentAck { .. } => FLAG_RESPONSE,
            // ── Per-opcode request-side flags ──
            VariableHeader::UpdateExtentImmutable { .. } => FLAG_EXTENT_SEALED,
            VariableHeader::UpdateExtentProgress { .. }
            | VariableHeader::UpdateExtentProgressBatch { .. } => FLAG_EXTENT_PROGRESS,
            VariableHeader::UpdateExtentFlushed { .. } => FLAG_EXTENT_FLUSHED,
            VariableHeader::Forward { .. } | VariableHeader::ForwardBatch { .. } => {
                FLAG_FORWARD_APPEND
            }
            VariableHeader::ForwardInitExtent { .. } => FLAG_FORWARD_INIT_EXTENT,
            VariableHeader::ForwardChecksum { .. } => FLAG_FORWARD_CHECKSUM,
            VariableHeader::ForwardFlushed { .. } => FLAG_FORWARD_FLUSHED,
            VariableHeader::ForwardFlushedAck { .. } => FLAG_FORWARD_FLUSHED_ACK,
            VariableHeader::DescribeStream {
                stream_name: Some(_),
                ..
            } => FLAG_DESCRIBE_STREAM_BY_NAME,
            VariableHeader::SealExtentNodeCommit { .. } => FLAG_SEAL_COMMIT,
            VariableHeader::SealExtentNodeCommitResp { .. } => FLAG_SEAL_COMMIT_RESP,
            // ── Requests and fire-and-forget: 0x00 ──
            _ => 0,
        };
        // Only Append supports the caller-set FLAG_SYSTEM_TICK bit. All other
        // variants derive their wire flags strictly from VariableHeader so
        // callers cannot emit invalid combinations (e.g. success + error flag).
        match &self.variable_header {
            VariableHeader::Append { .. } => computed | (self.header.flags & FLAG_SYSTEM_TICK),
            _ => computed,
        }
    }
}
