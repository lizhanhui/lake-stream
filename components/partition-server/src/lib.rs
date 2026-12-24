//! Controlled partition handoff. No automatic takeover.
mod host;
pub use host::{GRANT, HostConfig, HostedRange, Loaded, PartitionServer, Retiring};
mod codec;
mod storage;
mod store;
#[cfg(test)]
mod tests;

use partition_api::*;
pub use storage::{LocalConfig, OpenMode};
pub use store::PartitionStore;

fn storage_error(error: impl std::fmt::Display) -> Error {
    Error::Storage {
        message: error.to_string(),
    }
}
