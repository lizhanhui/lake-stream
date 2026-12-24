use serde::{Deserialize, Serialize};
use snafu::{Location, Snafu};
use snafu_virtstack::stack_trace_debug;

use crate::PartitionId;

fn remote_location() -> Location {
    std::panic::Location::caller()
}

/// Partition data-plane and routing errors with SNAFU virtual stack traces.
///
/// Each variant records an implicit `location` (`file:line:column`) at the
/// construction site; across PS RPC boundaries `location` is omitted on the wire
/// and defaults to `remote_location()` on deserialization.
#[derive(Snafu, Serialize, Deserialize)]
#[snafu(visibility(pub))]
#[stack_trace_debug]
pub enum Error {
    #[snafu(display("partition owner unavailable"))]
    Unavailable {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("stale partition assignment"))]
    StaleRoute {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("partition request deadline exceeded"))]
    Deadline {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("partition server busy"))]
    Overloaded {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("write outcome unknown; retry with the original request ID"))]
    UnknownOutcome {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("invalid KV operation: {reason}"))]
    Invalid {
        reason: String,
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("key outside partition {partition:?}"))]
    WrongPartition {
        partition: PartitionId,
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("batch spans multiple logical partition keys"))]
    MixedGroups {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("conditional mutation conflicted at index {index}"))]
    Conflict {
        index: usize,
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("request ID already used for different input"))]
    RequestMismatch {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("stale or mismatched scan cursor"))]
    StaleCursor {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("partition is closed or requires recovery"))]
    Closed {
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("invalid persisted KV record: {reason}"))]
    Corrupt {
        reason: String,
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },

    #[snafu(display("KV storage error: {message}"))]
    Storage {
        message: String,
        #[snafu(implicit)]
        #[serde(skip, default = "remote_location")]
        location: Location,
    },
}

pub type Result<T> = std::result::Result<T, Error>;

#[track_caller]
pub fn invalid(reason: &'static str) -> Error {
    InvalidSnafu {
        reason: reason.to_owned(),
    }
    .build()
}
