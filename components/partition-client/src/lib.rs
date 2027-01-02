//! Internal broker client. Routed dispatchers and direct in-process test engines share the operation contract.
pub mod broker;
mod managers;
mod pool;
mod router;
pub use broker::{BrokerClientError, BrokerMetadataClient};
pub use managers::Managers;
pub use partition_api::*;
pub use router::{RouteOwner, RouterMetricsSnapshot};
use std::sync::Arc;

#[derive(Clone)]
pub struct PartitionClient {
    dispatcher: Arc<dyn Partition>,
    router_metrics: Option<Arc<router::RouterMetrics>>,
    router: Option<Arc<router::Router>>,
}

impl PartitionClient {
    /// Wrap a single in-process [`Partition`] directly for unit tests and low-level storage probes.
    pub fn direct(dispatcher: Arc<dyn Partition>) -> Self {
        Self {
            dispatcher,
            router_metrics: None,
            router: None,
        }
    }

    pub(crate) fn with_router(
        router: Arc<router::Router>,
        router_metrics: Arc<router::RouterMetrics>,
    ) -> Self {
        Self {
            dispatcher: router.clone(),
            router_metrics: Some(router_metrics),
            router: Some(router),
        }
    }

    /// Snapshot lock-free client routing metrics (available in routed mode).
    pub fn router_metrics(&self) -> Option<RouterMetricsSnapshot> {
        self.router_metrics.as_ref().map(|m| m.snapshot())
    }

    /// Resolve the current cached PartitionServer owner for `(table, partition)` without network I/O.
    pub fn route_owner(&self, table: TableId, partition: &PartitionKey) -> Option<RouteOwner> {
        self.router.as_ref()?.route_owner(table, partition)
    }
}

impl std::ops::Deref for PartitionClient {
    type Target = dyn Partition;
    fn deref(&self) -> &Self::Target {
        self.dispatcher.as_ref()
    }
}
