use broker_core::errors::BrokerError;
use common::errors::StorageError;

// Standard Apache Kafka protocol error codes.
pub const NONE: i16 = 0;
pub const UNKNOWN_SERVER_ERROR: i16 = -1;
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
pub const CORRUPT_MESSAGE: i16 = 2;
pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const LEADER_NOT_AVAILABLE: i16 = 5;
pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
pub const REQUEST_TIMED_OUT: i16 = 7;
pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
pub const NOT_COORDINATOR: i16 = 16;
pub const INVALID_TOPIC_EXCEPTION: i16 = 17;
pub const MESSAGE_TOO_LARGE: i16 = 10;
pub const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
pub const INVALID_RECORD: i16 = 87;
pub const RECORD_LIST_TOO_LARGE: i16 = 18;
pub const INVALID_REQUIRED_ACKS: i16 = 21;
pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
pub const GROUP_AUTHORIZATION_FAILED: i16 = 30;
pub const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
pub const UNSUPPORTED_VERSION: i16 = 35;
pub const TOPIC_ALREADY_EXISTS: i16 = 36;
pub const INVALID_PARTITIONS: i16 = 37;
pub const INVALID_REPLICATION_FACTOR: i16 = 38;
pub const INVALID_CONFIG: i16 = 40;
pub const INVALID_REQUEST: i16 = 42;
pub const OUT_OF_ORDER_SEQUENCE_NUMBER: i16 = 45;
pub const INVALID_PRODUCER_EPOCH: i16 = 47;
pub const SASL_AUTHENTICATION_FAILED: i16 = 58;
pub const UNKNOWN_PRODUCER_ID: i16 = 59;
pub const PRODUCER_FENCED: i16 = 90;
pub const UNKNOWN_TOPIC_ID: i16 = 100;

/// Extract inline `trim_offset` carried by a sequence-validation [`StorageError`] so
/// `ProduceResponse.log_start_offset` is always populated (`>= 0`) on sequence errors.
pub fn broker_error_trim_offset(err: &BrokerError) -> Option<i64> {
    match err {
        BrokerError::Storage {
            source:
                StorageError::OutOfOrderSequence { trim_offset, .. }
                | StorageError::InvalidProducerEpoch { trim_offset, .. }
                | StorageError::UnknownProducerId { trim_offset, .. },
            ..
        } => Some(*trim_offset as i64),
        _ => None,
    }
}

/// Map a [`BrokerError`] to the corresponding Kafka wire error code (`KBC-005`).
///
/// Transient LakeStream storage errors map to retriable Kafka protocol codes (`3`, `6`, `7`)
/// instead of non-retriable `UNKNOWN_SERVER_ERROR (-1)`.
pub fn broker_error_to_kafka_code(err: &BrokerError) -> i16 {
    match err {
        BrokerError::TopicAlreadyExists { .. } => TOPIC_ALREADY_EXISTS,
        BrokerError::UnknownTopic { .. } | BrokerError::UnknownPartition { .. } => {
            UNKNOWN_TOPIC_OR_PARTITION
        }
        BrokerError::UnknownTopicId { .. } => UNKNOWN_TOPIC_ID,
        BrokerError::InvalidTopic { .. } => INVALID_TOPIC_EXCEPTION,
        BrokerError::InvalidConfig { .. } => INVALID_CONFIG,
        BrokerError::InvalidRecordBatch { .. } => CORRUPT_MESSAGE,
        BrokerError::MessageTooLarge { .. } => MESSAGE_TOO_LARGE,
        BrokerError::InvalidBatchCount { .. } => INVALID_RECORD,
        BrokerError::UnsupportedCompression { .. } => UNSUPPORTED_COMPRESSION_TYPE,
        BrokerError::OffsetOutOfRange { .. } => OFFSET_OUT_OF_RANGE,
        BrokerError::FetchMetadataTimeout { .. } => REQUEST_TIMED_OUT,
        BrokerError::NotCoordinator { .. } => NOT_COORDINATOR,
        BrokerError::CoordinatorLoadInProgress { .. } => 14,
        BrokerError::RouteAdmissionClosed { .. } => NOT_LEADER_OR_FOLLOWER,
        BrokerError::GroupError { code, .. } => *code,
        BrokerError::Storage { source, .. } => match source {
            StorageError::UnknownStream { .. } => UNKNOWN_TOPIC_OR_PARTITION,
            StorageError::StreamAlreadyExists { .. } => TOPIC_ALREADY_EXISTS,
            StorageError::InvalidOffset { .. } => OFFSET_OUT_OF_RANGE,
            StorageError::NotPrimary { .. }
            | StorageError::EpochSealed { .. }
            | StorageError::ExtentImmutable { .. }
            | StorageError::EpochStale { .. }
            | StorageError::NodeShuttingDown { .. }
            | StorageError::SealRequired { .. } => NOT_LEADER_OR_FOLLOWER,
            StorageError::OutOfOrderSequence { .. } => OUT_OF_ORDER_SEQUENCE_NUMBER,
            StorageError::InvalidProducerEpoch { .. } => INVALID_PRODUCER_EPOCH,
            StorageError::UnknownProducerId { .. } => UNKNOWN_PRODUCER_ID,
            StorageError::PayloadTooLarge { .. } => RECORD_LIST_TOO_LARGE,
            StorageError::InvalidRequest { .. }
            | StorageError::InvalidFrame { .. }
            | StorageError::UnknownOpcode { .. } => INVALID_REQUEST,
            StorageError::Network { .. }
            | StorageError::Io { .. }
            | StorageError::StreamReadyTimeout { .. }
            | StorageError::ReplicationTimeout { .. }
            | StorageError::ResourceExhausted { .. } => REQUEST_TIMED_OUT,
            _ => UNKNOWN_SERVER_ERROR,
        },
        BrokerError::Fenced { .. } => NOT_COORDINATOR,
        BrokerError::Partition { .. }
        | BrokerError::Metadata { .. }
        | BrokerError::Io { .. }
        | BrokerError::Internal { .. } => UNKNOWN_SERVER_ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::errors::{
        EpochSealedSnafu, EpochStaleSnafu, InvalidProducerEpochSnafu, NetworkSnafu,
        NotPrimarySnafu, OutOfOrderSequenceSnafu, UnknownProducerIdSnafu, UnknownStreamSnafu,
    };

    use common::types::{Epoch, ExtentId, StreamId};

    #[test]
    fn produce_rejections_have_distinct_wire_codes() {
        assert_eq!(
            broker_error_to_kafka_code(&broker_core::errors::InvalidBatchCountSnafu.build()),
            87
        );
        assert_eq!(
            broker_error_to_kafka_code(&broker_core::errors::UnsupportedCompressionSnafu.build()),
            76
        );
        assert_eq!(
            broker_error_to_kafka_code(
                &broker_core::errors::MessageTooLargeSnafu {
                    actual_bytes: 1025usize,
                    max_bytes: 1024usize
                }
                .build()
            ),
            10
        );
    }

    #[test]
    fn readiness_deadline_but_not_internal_errors_is_retriable() {
        let timeout = common::errors::StreamReadyTimeoutSnafu {
            stream_id: StreamId(17),
            timeout_ms: 2000_u128,
        }
        .build();
        let internal = common::errors::InternalSnafu {
            message: timeout.to_string(),
        }
        .build();
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(timeout)),
            REQUEST_TIMED_OUT
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(internal)),
            UNKNOWN_SERVER_ERROR
        );
    }

    #[test]
    fn maps_transient_storage_errors_to_retriable_kafka_codes() {
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                UnknownStreamSnafu {
                    stream_id: StreamId(1),
                }
                .build()
            )),
            UNKNOWN_TOPIC_OR_PARTITION
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                NotPrimarySnafu {
                    stream_id: StreamId(1),
                    epoch: Epoch(1),
                }
                .build()
            )),
            NOT_LEADER_OR_FOLLOWER
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                EpochSealedSnafu {
                    stream_id: StreamId(1),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                }
                .build()
            )),
            NOT_LEADER_OR_FOLLOWER
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                EpochStaleSnafu {
                    stream_id: StreamId(1),
                    epoch: Epoch(1),
                }
                .build()
            )),
            NOT_LEADER_OR_FOLLOWER
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                NetworkSnafu { message: "timeout" }.build()
            )),
            REQUEST_TIMED_OUT
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::ReplicationTimeoutSnafu {
                    stream_id: StreamId(1),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                }
                .build()
            )),
            REQUEST_TIMED_OUT
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::InternalSnafu {
                    message: "unexpected failure",
                }
                .build()
            )),
            UNKNOWN_SERVER_ERROR
        );
        let ooo = BrokerError::from(
            OutOfOrderSequenceSnafu {
                stream_id: StreamId(1),
                trim_offset: 7u64,
                message: "gap",
            }
            .build(),
        );
        assert_eq!(
            broker_error_to_kafka_code(&ooo),
            OUT_OF_ORDER_SEQUENCE_NUMBER
        );
        assert_eq!(broker_error_trim_offset(&ooo), Some(7));

        let bad_ep = BrokerError::from(
            InvalidProducerEpochSnafu {
                stream_id: StreamId(1),
                trim_offset: 9u64,
                message: "stale",
            }
            .build(),
        );
        assert_eq!(broker_error_to_kafka_code(&bad_ep), INVALID_PRODUCER_EPOCH);
        assert_eq!(broker_error_trim_offset(&bad_ep), Some(9));

        let unk = BrokerError::from(
            UnknownProducerIdSnafu {
                stream_id: StreamId(1),
                trim_offset: 12u64,
                message: "unknown",
            }
            .build(),
        );
        assert_eq!(broker_error_to_kafka_code(&unk), UNKNOWN_PRODUCER_ID);
        assert_eq!(broker_error_trim_offset(&unk), Some(12));

        assert_eq!(
            broker_error_to_kafka_code(
                &broker_core::errors::MessageTooLargeSnafu {
                    actual_bytes: 2_000_000usize,
                    max_bytes: 1_048_576usize,
                }
                .build()
            ),
            MESSAGE_TOO_LARGE
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::PayloadTooLargeSnafu {
                    message: "payload exceeds max_extent_capacity",
                }
                .build()
            )),
            RECORD_LIST_TOO_LARGE
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::InvalidRequestSnafu {
                    message: "bad request",
                }
                .build()
            )),
            INVALID_REQUEST
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::ResourceExhaustedSnafu {
                    message: "memory budget exceeded",
                }
                .build()
            )),
            REQUEST_TIMED_OUT
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::NodeShuttingDownSnafu {
                    message: "shutting down",
                }
                .build()
            )),
            NOT_LEADER_OR_FOLLOWER
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::SealRequiredSnafu {
                    stream_id: StreamId(1),
                    epoch: Epoch(1),
                    extent_id: ExtentId(1),
                    message: "backpressure failover seal required",
                }
                .build()
            )),
            NOT_LEADER_OR_FOLLOWER
        );
        assert_eq!(
            broker_error_to_kafka_code(&BrokerError::from(
                common::errors::StreamAlreadyExistsSnafu {
                    stream_name: "atg/1234",
                }
                .build()
            )),
            TOPIC_ALREADY_EXISTS
        );
    }
}
