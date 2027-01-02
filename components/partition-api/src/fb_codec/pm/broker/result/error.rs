//! FlatBuffers encoder/decoder for `BrokerError`.

use flatbuffers::{FlatBufferBuilder, WIPOffset};

use super::super::primitives::{decode_topic_state, encode_topic_state};
use crate::broker::BrokerError;
use crate::fb::lake_stream::partition as fb;
use crate::fb_codec::{decode_uuid, encode_uuid};
use crate::{Result, invalid};

pub(in super::super) fn encode_error<'a>(
    fbb: &mut FlatBufferBuilder<'a>,
    err: &BrokerError,
) -> WIPOffset<fb::BrokerErrorFb<'a>> {
    match err {
        BrokerError::Busy => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Busy,
                ..Default::default()
            },
        ),
        BrokerError::Fenced => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Fenced,
                ..Default::default()
            },
        ),
        BrokerError::NotCoordinator => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::NotCoordinator,
                ..Default::default()
            },
        ),
        BrokerError::Conflict { current_version } => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Conflict,
                current_version: *current_version,
                ..Default::default()
            },
        ),
        BrokerError::StaleCursor => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::StaleCursor,
                ..Default::default()
            },
        ),
        BrokerError::Exists => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Exists,
                ..Default::default()
            },
        ),
        BrokerError::TopicAlreadyActive { topic_id } => {
            let topic_id = encode_uuid(fbb, topic_id);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::TopicAlreadyActive,
                    topic_id: Some(topic_id),
                    ..Default::default()
                },
            )
        }
        BrokerError::TopicInProgress {
            state,
            topic_id,
            op_id,
        } => {
            let topic_id = encode_uuid(fbb, topic_id);
            let op_id = encode_uuid(fbb, op_id);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::TopicInProgress,
                    topic_id: Some(topic_id),
                    op_id: Some(op_id),
                    topic_state: encode_topic_state(*state),
                    ..Default::default()
                },
            )
        }
        BrokerError::NotFound => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::NotFound,
                ..Default::default()
            },
        ),
        BrokerError::Invalid { message } => {
            let message = fbb.create_string(message);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::Invalid,
                    message: Some(message),
                    ..Default::default()
                },
            )
        }
        BrokerError::Capacity { message } => {
            let message = fbb.create_string(message);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::Capacity,
                    message: Some(message),
                    ..Default::default()
                },
            )
        }
        BrokerError::RequestMismatch => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::RequestMismatch,
                ..Default::default()
            },
        ),
        BrokerError::Expired => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::Expired,
                ..Default::default()
            },
        ),
        BrokerError::InvalidGroupId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::InvalidGroupId,
                ..Default::default()
            },
        ),
        BrokerError::UnknownMemberId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::UnknownMemberId,
                ..Default::default()
            },
        ),
        BrokerError::FencedInstanceId => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::FencedInstanceId,
                ..Default::default()
            },
        ),
        BrokerError::IllegalGeneration => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::IllegalGeneration,
                ..Default::default()
            },
        ),
        BrokerError::RebalanceInProgress => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::RebalanceInProgress,
                ..Default::default()
            },
        ),
        BrokerError::UnknownTopicOrPartition => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::UnknownTopicOrPartition,
                ..Default::default()
            },
        ),
        BrokerError::GroupVersionConflict {
            current_group_version,
        } => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::GroupVersionConflict,
                current_version: *current_group_version,
                ..Default::default()
            },
        ),
        BrokerError::PersistSeqConflict {
            highest_persist_seq,
        } => fb::BrokerErrorFb::create(
            fbb,
            &fb::BrokerErrorFbArgs {
                kind: fb::BrokerErrorKind::PersistSeqConflict,
                current_version: *highest_persist_seq,
                ..Default::default()
            },
        ),
        BrokerError::UploadSuperseded { upload_id } => {
            let upload_id = encode_uuid(fbb, upload_id);
            fb::BrokerErrorFb::create(
                fbb,
                &fb::BrokerErrorFbArgs {
                    kind: fb::BrokerErrorKind::UploadSuperseded,
                    upload_id: Some(upload_id),
                    ..Default::default()
                },
            )
        }
    }
}

pub(in super::super) fn decode_error(e: fb::BrokerErrorFb<'_>) -> Result<BrokerError> {
    match e.kind() {
        fb::BrokerErrorKind::Busy => Ok(BrokerError::Busy),
        fb::BrokerErrorKind::Fenced => Ok(BrokerError::Fenced),
        fb::BrokerErrorKind::NotCoordinator => Ok(BrokerError::NotCoordinator),
        fb::BrokerErrorKind::Conflict => Ok(BrokerError::Conflict {
            current_version: e.current_version(),
        }),
        fb::BrokerErrorKind::GroupVersionConflict => Ok(BrokerError::GroupVersionConflict {
            current_group_version: e.current_version(),
        }),
        fb::BrokerErrorKind::PersistSeqConflict => Ok(BrokerError::PersistSeqConflict {
            highest_persist_seq: e.current_version(),
        }),
        fb::BrokerErrorKind::UploadSuperseded => Ok(BrokerError::UploadSuperseded {
            upload_id: decode_uuid(e.upload_id())?,
        }),
        fb::BrokerErrorKind::StaleCursor => Ok(BrokerError::StaleCursor),
        fb::BrokerErrorKind::Exists => Ok(BrokerError::Exists),
        fb::BrokerErrorKind::TopicAlreadyActive => Ok(BrokerError::TopicAlreadyActive {
            topic_id: decode_uuid(e.topic_id())?,
        }),
        fb::BrokerErrorKind::TopicInProgress => Ok(BrokerError::TopicInProgress {
            state: decode_topic_state(e.topic_state())?,
            topic_id: decode_uuid(e.topic_id())?,
            op_id: decode_uuid(e.op_id())?,
        }),
        fb::BrokerErrorKind::NotFound => Ok(BrokerError::NotFound),
        fb::BrokerErrorKind::Invalid => Ok(BrokerError::Invalid {
            message: e.message().unwrap_or_default().to_owned(),
        }),
        fb::BrokerErrorKind::Capacity => Ok(BrokerError::Capacity {
            message: e.message().unwrap_or_default().to_owned(),
        }),
        fb::BrokerErrorKind::RequestMismatch => Ok(BrokerError::RequestMismatch),
        fb::BrokerErrorKind::Expired => Ok(BrokerError::Expired),
        fb::BrokerErrorKind::InvalidGroupId => Ok(BrokerError::InvalidGroupId),
        fb::BrokerErrorKind::UnknownMemberId => Ok(BrokerError::UnknownMemberId),
        fb::BrokerErrorKind::FencedInstanceId => Ok(BrokerError::FencedInstanceId),
        fb::BrokerErrorKind::IllegalGeneration => Ok(BrokerError::IllegalGeneration),
        fb::BrokerErrorKind::RebalanceInProgress => Ok(BrokerError::RebalanceInProgress),
        fb::BrokerErrorKind::UnknownTopicOrPartition => Ok(BrokerError::UnknownTopicOrPartition),
        _ => Err(invalid("unknown BrokerErrorKind")),
    }
}
