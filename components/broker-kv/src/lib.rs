//! Internal client. M1.5 injects a single local partition dispatcher, not an owner lease.
pub use partition_api::*;
use std::sync::Arc;

#[derive(Clone)]
pub struct PartitionClient {
    local: Arc<dyn Partition>,
}

impl PartitionClient {
    pub fn local(dispatcher: Arc<dyn Partition>) -> Self {
        Self { local: dispatcher }
    }
}

impl std::ops::Deref for PartitionClient {
    type Target = dyn Partition;
    fn deref(&self) -> &Self::Target {
        self.local.as_ref()
    }
}
