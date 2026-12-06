//! Composable `tower` middleware stack for `protocol-kafka`.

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
use tower::util::BoxCloneSyncService;

use crate::dispatch::KafkaRouterService;
use crate::envelope::{KafkaRequest, KafkaResponse};

pub use audit::AuditLayer;
pub use authn::AuthnLayer;
pub use authz::AuthzLayer;
pub use group_forward::GroupForwardLayer;
pub use metrics::MetricsLayer;
pub use trace::TraceLayer;

/// Type-erased, cheaply cloneable (`Send + Sync + Clone`) Kafka request service built from
/// composable `tower` layers.
pub type KafkaService = BoxCloneSyncService<KafkaRequest, KafkaResponse, anyhow::Error>;

/// Build the full `protocol-kafka` `tower` pipeline:
///
/// `Trace -> Metrics -> Authn -> Audit -> Authz -> GroupForward -> KafkaRouterService`
pub fn build_kafka_service(ctx: Arc<BrokerContext>) -> KafkaService {
    let svc = ServiceBuilder::new()
        .layer(TraceLayer::new())
        .layer(MetricsLayer::new(ctx.metrics.clone()))
        .layer(AuthnLayer::new(
            ctx.security.authenticator.clone(),
            ctx.security.audit.clone(),
        ))
        .layer(AuditLayer::new(ctx.security.audit.clone()))
        .layer(AuthzLayer::new(ctx.clone()))
        .layer(GroupForwardLayer::new(ctx.clone()))
        .service(KafkaRouterService::new(ctx));
    BoxCloneSyncService::new(svc)
}

#[cfg(test)]
mod tests;
