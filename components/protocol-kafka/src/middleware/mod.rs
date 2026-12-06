//! Composable zero-allocation hot-path `tower` middleware stack for `protocol-kafka`.

pub mod audit;
mod auth_deny;
pub mod authn;
pub mod authz;
pub mod group_forward;
pub mod metrics;
pub mod trace;

use std::sync::Arc;

use broker_core::BrokerContext;
use tower::ServiceBuilder;

use crate::dispatch::KafkaRouterService;

pub use audit::{AuditLayer, AuditService};
pub use authn::{AuthnLayer, AuthnService};
pub use authz::{AuthzLayer, AuthzService};
pub use group_forward::{GroupForwardLayer, GroupForwardService};
pub use metrics::{MetricsLayer, MetricsService};
pub use trace::{TraceLayer, TraceService};

/// Concrete unboxed (`Clone + Send + Sync`) Kafka middleware stack.
///
/// Avoiding `BoxCloneSyncService` eliminates `clone_box()` and outer future boxing on every
/// incoming request while keeping the stack trivially cloneable via `Arc` refcounts.
pub type KafkaService = TraceService<
    MetricsService<
        AuthnService<AuditService<AuthzService<GroupForwardService<KafkaRouterService>>>>,
    >,
>;

/// Build the full `protocol-kafka` `tower` pipeline:
///
/// `Trace -> Metrics -> Authn -> Audit -> Authz -> GroupForward -> KafkaRouterService`
pub fn build_kafka_service(ctx: Arc<BrokerContext>) -> KafkaService {
    ServiceBuilder::new()
        .layer(TraceLayer::new())
        .layer(MetricsLayer::new(ctx.metrics.clone()))
        .layer(AuthnLayer::new(
            ctx.security.authenticator.clone(),
            ctx.security.audit.clone(),
        ))
        .layer(AuditLayer::new(ctx.security.audit.clone()))
        .layer(AuthzLayer::new(ctx.clone()))
        .layer(GroupForwardLayer::new(ctx.clone()))
        .service(KafkaRouterService::new(ctx))
}

#[cfg(test)]
mod tests;
