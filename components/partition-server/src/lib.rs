//! Range hosting, serving grants and fenced storage recovery.
mod host;
pub use host::{GRANT, HostConfig, Loaded, PartitionServer, Retiring, ServerMetricsSnapshot};
mod codec;
mod storage;
mod store;
#[cfg(test)]
mod tests;

use partition_api::*;
pub use storage::{
    DEFAULT_RECEIPT_TTL_MS, LocalConfig, MIN_RECEIPT_TTL_MS, ManagedOpen, OpenMode, WalStorageClass,
};
pub use store::{PartitionStore, ShardMetricsSnapshot};

#[track_caller]
fn storage_error(error: impl std::fmt::Display) -> Error {
    StorageSnafu {
        message: error.to_string(),
    }
    .build()
}
