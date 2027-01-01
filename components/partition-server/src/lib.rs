//! Range hosting, serving grants and fenced storage recovery.
mod cache;
mod host;
pub use host::{GRANT, HostConfig, Loaded, PartitionServer, Retiring, ServerMetricsSnapshot};
mod codec;
mod dead_gaps;
mod group_commit;
mod storage;
mod store;
#[cfg(test)]
mod tests;

use partition_api::*;
pub use storage::{
    DEFAULT_RECEIPT_TTL_MS, MIN_RECEIPT_TTL_MS, ManagedOpen, OpenMode, RangeConfig, SlateDbConfig,
    WalStorageClass,
};
pub use store::{PartitionStore, ShardMetricsSnapshot};

#[track_caller]
fn storage_error(error: impl std::fmt::Display) -> Error {
    StorageSnafu {
        message: error.to_string(),
    }
    .build()
}
