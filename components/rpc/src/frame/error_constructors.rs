use common::types::{Epoch, ErrorCode, ExtentId, Offset, StreamId};

use super::{Frame, VariableHeader};

impl Frame {
    pub fn append_ack_error(
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Self::append_ack_error_with_trim(
            request_id, stream_id, epoch, extent_id, error_code, 0, message,
        )
    }

    pub fn append_ack_error_with_trim(
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        error_code: ErrorCode,
        trim_offset: u64,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::AppendAckError {
                request_id,
                stream_id,
                epoch,
                extent_id,
                error_code,
                trim_offset,
            },
            message,
        )
    }

    pub fn read_resp_error(
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::ReadRespError {
                request_id,
                stream_id,
                extent_id,
                offset,
                error_code,
            },
            message,
        )
    }

    pub fn seal_stream_manager_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::SealStreamManagerRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn seal_extent_node_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::SealExtentNodeRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn create_stream_resp_error(
        request_id: u32,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::CreateStreamRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn query_offset_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::QueryOffsetRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn lookup_timestamp_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::LookupTimestampRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn connect_ack_error(request_id: u32, error_code: ErrorCode, message: &str) -> Frame {
        Frame::with_error_message(
            VariableHeader::ConnectAckError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn disconnect_ack_error(request_id: u32, error_code: ErrorCode, message: &str) -> Frame {
        Frame::with_error_message(
            VariableHeader::DisconnectAckError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn heartbeat_error(request_id: u32, error_code: ErrorCode, message: &str) -> Frame {
        Frame::with_error_message(
            VariableHeader::HeartbeatError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn register_extent_ack_error(
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::RegisterExtentAckError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            },
            message,
        )
    }

    pub fn report_extents_resp_error(
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::ReportExtentsRespError {
                request_id,
                stream_id,
                epoch,
                error_code,
            },
            message,
        )
    }

    pub fn describe_stream_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::DescribeStreamRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn describe_extent_resp_error(
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::DescribeExtentRespError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            },
            message,
        )
    }

    pub fn seek_resp_error(
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::SeekRespError {
                request_id,
                stream_id,
                offset,
                error_code,
            },
            message,
        )
    }

    pub fn seek_timestamp_resp_error(
        request_id: u32,
        stream_id: StreamId,
        timestamp_ms: u64,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::SeekTimestampRespError {
                request_id,
                stream_id,
                timestamp_ms,
                error_code,
            },
            message,
        )
    }

    pub fn describe_node_resp_error(
        request_id: u32,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::DescribeNodeRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn describe_transitions_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::DescribeTransitionsRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn repair_stream_resp_error(
        request_id: u32,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::RepairStreamRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn isolate_node_resp_error(request_id: u32, error_code: ErrorCode, message: &str) -> Frame {
        Frame::with_error_message(
            VariableHeader::IsolateNodeRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn unisolate_node_resp_error(
        request_id: u32,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::UnisolateNodeRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn heal_replica_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::HealReplicaRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn delete_stream_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::DeleteStreamRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn flush_extent_resp_error(
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::FlushExtentRespError {
                request_id,
                stream_id,
                extent_id,
                error_code,
            },
            message,
        )
    }

    pub fn update_extent_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::UpdateExtentError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn fence_wal_writer_resp_error(
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::FenceWalWriterRespError {
                request_id,
                stream_id,
                error_code,
            },
            message,
        )
    }

    pub fn close_topic_creates_resp_error(
        request_id: u32,
        error_code: ErrorCode,
        message: &str,
    ) -> Frame {
        Frame::with_error_message(
            VariableHeader::CloseTopicCreatesRespError {
                request_id,
                error_code,
            },
            message,
        )
    }

    pub fn error_from_request(
        request: &Frame,
        error_code: ErrorCode,
        message: &str,
        extent_id: ExtentId,
    ) -> Frame {
        let effective_extent_id = if extent_id != ExtentId(0) {
            extent_id
        } else {
            request.extent_id()
        };
        match &request.variable_header {
            VariableHeader::Append {
                request_id,
                stream_id,
                epoch,
                ..
            }
            | VariableHeader::AppendBatch {
                request_id,
                stream_id,
                epoch,
                ..
            } => Self::append_ack_error(
                *request_id,
                *stream_id,
                *epoch,
                effective_extent_id,
                error_code,
                message,
            ),
            VariableHeader::Read {
                request_id,
                stream_id,
                extent_id,
                offset,
                ..
            } => Self::read_resp_error(
                *request_id,
                *stream_id,
                if effective_extent_id != ExtentId(0) {
                    effective_extent_id
                } else {
                    *extent_id
                },
                *offset,
                error_code,
                message,
            ),
            VariableHeader::SealStreamManagerRequest {
                request_id,
                stream_id,
                ..
            } => Self::seal_stream_manager_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::SealExtentNodePrepare {
                request_id,
                stream_id,
                ..
            } => Self::seal_extent_node_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::CreateStream { request_id, .. } => {
                Self::create_stream_resp_error(*request_id, error_code, message)
            }
            VariableHeader::QueryOffset {
                request_id,
                stream_id,
                ..
            } => Self::query_offset_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::LookupTimestamp {
                request_id,
                stream_id,
                ..
            } => Self::lookup_timestamp_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::Connect { request_id, .. } => {
                Self::connect_ack_error(*request_id, error_code, message)
            }
            VariableHeader::Disconnect { request_id, .. } => {
                Self::disconnect_ack_error(*request_id, error_code, message)
            }
            VariableHeader::Heartbeat { request_id, .. } => {
                Self::heartbeat_error(*request_id, error_code, message)
            }
            VariableHeader::RegisterExtent {
                request_id,
                extent_id,
                config,
                ..
            } => Self::register_extent_ack_error(
                *request_id,
                config.stream_id,
                if effective_extent_id != ExtentId(0) {
                    effective_extent_id
                } else {
                    *extent_id
                },
                error_code,
                message,
            ),
            VariableHeader::ReportExtents {
                request_id,
                stream_id,
                epoch,
            } => Self::report_extents_resp_error(
                *request_id,
                *stream_id,
                *epoch,
                error_code,
                message,
            ),
            VariableHeader::DescribeStream {
                request_id,
                stream_id,
                ..
            } => Self::describe_stream_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::DescribeExtent {
                request_id,
                stream_id,
                extent_id,
            } => Self::describe_extent_resp_error(
                *request_id,
                *stream_id,
                if effective_extent_id != ExtentId(0) {
                    effective_extent_id
                } else {
                    *extent_id
                },
                error_code,
                message,
            ),
            VariableHeader::Seek {
                request_id,
                stream_id,
                offset,
            } => Self::seek_resp_error(*request_id, *stream_id, *offset, error_code, message),
            VariableHeader::SeekTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
            } => Self::seek_timestamp_resp_error(
                *request_id,
                *stream_id,
                *timestamp_ms,
                error_code,
                message,
            ),
            VariableHeader::DescribeNode { request_id, .. } => {
                Self::describe_node_resp_error(*request_id, error_code, message)
            }
            VariableHeader::DescribeTransitions {
                request_id,
                stream_id,
                ..
            } => {
                Self::describe_transitions_resp_error(*request_id, *stream_id, error_code, message)
            }
            VariableHeader::RepairStream { request_id, .. } => {
                Self::repair_stream_resp_error(*request_id, error_code, message)
            }
            VariableHeader::IsolateNode { request_id, .. } => {
                Self::isolate_node_resp_error(*request_id, error_code, message)
            }
            VariableHeader::UnisolateNode { request_id, .. } => {
                Self::unisolate_node_resp_error(*request_id, error_code, message)
            }
            VariableHeader::HealReplica {
                request_id,
                stream_id,
                ..
            } => Self::heal_replica_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::DeleteStream {
                request_id,
                stream_id,
                ..
            } => Self::delete_stream_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::FenceWalWriterRequest {
                request_id,
                stream_id,
                ..
            } => Self::fence_wal_writer_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::CloseTopicCreatesRequest { request_id, .. } => {
                Self::close_topic_creates_resp_error(*request_id, error_code, message)
            }
            VariableHeader::FlushExtent {
                request_id,
                stream_id,
                extent_id,
                ..
            } => Self::flush_extent_resp_error(
                *request_id,
                *stream_id,
                *extent_id,
                error_code,
                message,
            ),
            VariableHeader::SealExtentNodeCommit {
                request_id,
                stream_id,
                ..
            } => Self::seal_extent_node_resp_error(*request_id, *stream_id, error_code, message),
            VariableHeader::UpdateExtentImmutable {
                request_id,
                stream_id,
                ..
            }
            | VariableHeader::UpdateExtentProgress {
                request_id,
                stream_id,
                ..
            }
            | VariableHeader::UpdateExtentFlushed {
                request_id,
                stream_id,
                ..
            } => Self::update_extent_error(*request_id, *stream_id, error_code, message),
            VariableHeader::UpdateExtentProgressBatch { request_id, .. } => {
                Self::update_extent_error(*request_id, StreamId(0), error_code, message)
            }
            // Never panic on unexpected/non-request frames received from a remote peer.
            _ => Self::connect_ack_error(request.request_id(), error_code, message),
        }
    }
}
