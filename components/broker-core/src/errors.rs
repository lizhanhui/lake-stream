use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;
use uuid::Uuid;

/// Unified broker domain error type with virtual stack trace formatting.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum BrokerError {
    #[snafu(display("topic already exists: {topic}"))]
    TopicAlreadyExists {
        topic: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("unknown topic: {topic}"))]
    UnknownTopic {
        topic: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("unknown topic id: {topic_id}"))]
    UnknownTopicId {
        topic_id: Uuid,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("unknown partition {topic}-{partition}"))]
    UnknownPartition {
        topic: String,
        partition: i32,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid topic: {message}"))]
    InvalidTopic {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid configuration: {message}"))]
    InvalidConfig {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid record batch: {message}"))]
    InvalidRecordBatch {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("expected exactly one RecordBatch per partition"))]
    InvalidBatchCount {},

    #[snafu(display("Zstandard requires Produce version 7 or later"))]
    UnsupportedCompression {},

    #[snafu(display("RecordBatch size {actual_bytes} exceeds max.message.bytes ({max_bytes})"))]
    MessageTooLarge {
        actual_bytes: usize,
        max_bytes: usize,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("offset {offset} out of range [{low}, {high}]"))]
    OffsetOutOfRange {
        offset: i64,
        low: i64,
        high: i64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("timed out locating retained offset {offset} on stream {stream_id}"))]
    FetchMetadataTimeout {
        stream_id: common::types::StreamId,
        offset: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("not coordinator for group {group_id}"))]
    NotCoordinator {
        group_id: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("coordinator load in progress for group {group_id}"))]
    CoordinatorLoadInProgress {
        group_id: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("group error (code={code}): {message}"))]
    GroupError {
        code: i16,
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("storage error: {source}"))]
    Storage {
        #[snafu(source)]
        source: common::errors::StorageError,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition KV error: {source}"))]
    Partition {
        #[snafu(source)]
        source: partition_client::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("broker metadata error: {message}"))]
    Metadata {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("broker incarnation fenced"))]
    Fenced {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("broker MQTT route hydration in progress (not ready for publish/produce)"))]
    RouteAdmissionClosed {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("I/O error: {error}"))]
    Io {
        #[snafu(source)]
        error: std::io::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("internal broker error: {message}"))]
    Internal {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },
}

impl From<common::errors::StorageError> for BrokerError {
    #[track_caller]
    fn from(source: common::errors::StorageError) -> Self {
        BrokerError::Storage {
            source,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<partition_client::Error> for BrokerError {
    #[track_caller]
    fn from(source: partition_client::Error) -> Self {
        BrokerError::Partition {
            source,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<std::io::Error> for BrokerError {
    #[track_caller]
    fn from(error: std::io::Error) -> Self {
        BrokerError::Io {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<partition_client::BrokerClientError> for BrokerError {
    #[track_caller]
    fn from(err: partition_client::BrokerClientError) -> Self {
        match err {
            partition_client::BrokerClientError::Broker(
                partition_client::broker::BrokerError::Fenced,
            ) => BrokerError::Fenced {
                location: snafu::GenerateImplicitData::generate(),
            },
            other => BrokerError::Metadata {
                message: other.to_string(),
                location: snafu::GenerateImplicitData::generate(),
            },
        }
    }
}
