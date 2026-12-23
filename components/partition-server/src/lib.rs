//! One externally isolated range per store. Multi-range hosting and leases follow in M2–M3.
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
