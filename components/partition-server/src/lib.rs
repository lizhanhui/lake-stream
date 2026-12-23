//! Fixed, externally isolated range owners. No automatic takeover.
mod host;
pub use host::{HostConfig, HostedRange, PartitionServer};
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
