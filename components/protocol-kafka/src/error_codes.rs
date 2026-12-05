use broker_core::errors::BrokerError;

// Standard Apache Kafka protocol error codes.
pub const NONE: i16 = 0;
pub const UNKNOWN_SERVER_ERROR: i16 = -1;
pub const OFFSET_OUT_OF_RANGE: i16 = 1;
pub const CORRUPT_MESSAGE: i16 = 2;
pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
pub const RECORD_LIST_TOO_LARGE: i16 = 18;
pub const NOT_COORDINATOR: i16 = 16;
pub const INVALID_TOPIC_EXCEPTION: i16 = 17;
pub const UNSUPPORTED_VERSION: i16 = 35;
pub const TOPIC_ALREADY_EXISTS: i16 = 36;
pub const INVALID_PARTITIONS: i16 = 37;
pub const INVALID_REPLICATION_FACTOR: i16 = 38;
pub const INVALID_CONFIG: i16 = 40;
pub const INVALID_REQUEST: i16 = 42;
pub const UNKNOWN_TOPIC_ID: i16 = 100;

/// Map a [`BrokerError`] to the corresponding Kafka wire error code.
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
        BrokerError::OffsetOutOfRange { .. } => OFFSET_OUT_OF_RANGE,
        BrokerError::NotCoordinator { .. } => NOT_COORDINATOR,
        BrokerError::CoordinatorLoadInProgress { .. } => 14,
        BrokerError::GroupError { code, .. } => *code,
        BrokerError::Storage { .. }
        | BrokerError::Database { .. }
        | BrokerError::Migration { .. }
        | BrokerError::Io { .. }
        | BrokerError::Internal { .. } => UNKNOWN_SERVER_ERROR,
    }
}
