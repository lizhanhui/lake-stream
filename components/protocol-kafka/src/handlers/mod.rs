use broker_core::BrokerContext;
use broker_core::cluster::{BrokerNodeInfo, KafkaBrokers};

pub mod admin;
pub mod api_versions;
pub mod fetch;
pub mod groups;
pub mod init_producer_id;
pub mod list_offsets;
pub mod metadata;
pub mod produce;

/// Metadata and FindCoordinator must see the same endpoint policy, including on refresh failure.
async fn discovery_nodes(ctx: &BrokerContext) -> Vec<BrokerNodeInfo> {
    let live = ctx
        .registry
        .refresh_now()
        .await
        .unwrap_or_else(|_| ctx.registry.live_brokers());
    let Some(host) = ctx
        .config
        .advertise_vip
        .as_deref()
        .filter(|s| !s.is_empty())
    else {
        return live;
    };

    // Collapse the client view only. Forwarding still needs the real Kafka owners.
    if KafkaBrokers::new(&live).iter().next().is_none() {
        return Vec::new();
    }
    let local = ctx.registry.local();
    let vip = BrokerNodeInfo {
        broker_id: 1,
        host: host.to_owned(),
        kafka_port: ctx.config.advertise_vip_port.unwrap_or(local.kafka_port),
        ..local.clone()
    };
    vec![vip]
}
