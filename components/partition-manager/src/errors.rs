use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;

/// Partition Manager control-plane errors with SNAFU virtual stack traces.
#[derive(Snafu)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum PartitionManagerError {
    #[snafu(display("invalid partition manager configuration: {message}"))]
    InvalidConfig {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid partition manager frame: {message}"))]
    InvalidFrame {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("invalid partition manager forwarding deadline: {deadline_ms}"))]
    InvalidDeadline {
        deadline_ms: u64,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("not partition manager leader"))]
    NotLeader {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager leadership lease lost"))]
    LeaseLost {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager cluster mismatch: {message}"))]
    ClusterMismatch {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager stopped"))]
    Stopped {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager peer listener overloaded"))]
    Overloaded {
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager Raft error: {message}"))]
    Raft {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition manager storage error: {message}"))]
    Storage {
        message: String,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("partition API error: {source}"))]
    Partition {
        #[snafu(source)]
        source: partition_api::Error,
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

    #[snafu(display("JSON codec error: {error}"))]
    Json {
        #[snafu(source)]
        error: serde_json::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("TOML configuration error: {error}"))]
    Toml {
        #[snafu(source)]
        error: toml::de::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("MySQL error: {error}"))]
    Sql {
        #[snafu(source)]
        error: sqlx::Error,
        #[snafu(implicit)]
        location: Location,
    },

    #[snafu(display("operation timed out: {error}"))]
    Timeout {
        #[snafu(source)]
        error: tokio::time::error::Elapsed,
        #[snafu(implicit)]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, PartitionManagerError>;

#[track_caller]
pub(crate) fn raft_error(err: impl std::fmt::Display) -> PartitionManagerError {
    RaftSnafu {
        message: err.to_string(),
    }
    .build()
}

#[track_caller]
pub(crate) fn storage_error(err: impl std::fmt::Display) -> PartitionManagerError {
    StorageSnafu {
        message: err.to_string(),
    }
    .build()
}

impl From<partition_api::Error> for PartitionManagerError {
    #[track_caller]
    fn from(source: partition_api::Error) -> Self {
        PartitionManagerError::Partition {
            source,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<std::io::Error> for PartitionManagerError {
    #[track_caller]
    fn from(error: std::io::Error) -> Self {
        PartitionManagerError::Io {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<serde_json::Error> for PartitionManagerError {
    #[track_caller]
    fn from(error: serde_json::Error) -> Self {
        PartitionManagerError::Json {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<toml::de::Error> for PartitionManagerError {
    #[track_caller]
    fn from(error: toml::de::Error) -> Self {
        PartitionManagerError::Toml {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<sqlx::Error> for PartitionManagerError {
    #[track_caller]
    fn from(error: sqlx::Error) -> Self {
        PartitionManagerError::Sql {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

impl From<tokio::time::error::Elapsed> for PartitionManagerError {
    #[track_caller]
    fn from(error: tokio::time::error::Elapsed) -> Self {
        PartitionManagerError::Timeout {
            error,
            location: snafu::GenerateImplicitData::generate(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stack_trace_debug_chains_partition_api_error() {
        let inner = partition_api::invalid("bad range");
        let outer: PartitionManagerError = inner.into();
        let debug = format!("{outer:?}");
        assert!(debug.contains("0: partition API error:"));
        assert!(debug.contains("1: invalid KV operation: bad range, at "));
        assert!(debug.contains("errors.rs:"));
    }
}
