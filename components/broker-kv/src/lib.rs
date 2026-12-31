//! Internal broker client. Routed dispatchers and direct in-process test engines share the operation contract.
mod managers;
mod router;
pub use managers::Managers;
pub use partition_api::*;
pub use router::RouterMetricsSnapshot;
use std::sync::Arc;

#[derive(Clone)]
pub struct PartitionClient {
    dispatcher: Arc<dyn Partition>,
    router_metrics: Option<Arc<router::RouterMetrics>>,
}

impl PartitionClient {
    /// Wrap a single in-process [`Partition`] directly for unit tests and low-level storage probes.
    pub fn direct(dispatcher: Arc<dyn Partition>) -> Self {
        Self {
            dispatcher,
            router_metrics: None,
        }
    }

    pub(crate) fn with_metrics(
        dispatcher: Arc<dyn Partition>,
        router_metrics: Arc<router::RouterMetrics>,
    ) -> Self {
        Self {
            dispatcher,
            router_metrics: Some(router_metrics),
        }
    }

    /// Snapshot lock-free client routing metrics (available in routed mode).
    pub fn router_metrics(&self) -> Option<RouterMetricsSnapshot> {
        self.router_metrics.as_ref().map(|m| m.snapshot())
    }
}

impl std::ops::Deref for PartitionClient {
    type Target = dyn Partition;
    fn deref(&self) -> &Self::Target {
        self.dispatcher.as_ref()
    }
}
