//! Internal broker client. Local engines and routed dispatchers share the operation contract.
mod managers;
mod router;
pub use managers::Managers;
pub use partition_api::*;
use std::sync::Arc;

#[derive(Clone)]
pub struct PartitionClient {
    dispatcher: Arc<dyn Partition>,
}

impl PartitionClient {
    pub fn local(dispatcher: Arc<dyn Partition>) -> Self {
        Self { dispatcher }
    }
}

impl std::ops::Deref for PartitionClient {
    type Target = dyn Partition;
    fn deref(&self) -> &Self::Target {
        self.dispatcher.as_ref()
    }
}
