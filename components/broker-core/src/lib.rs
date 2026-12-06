//! Protocol-agnostic unified streaming broker core built on top of LakeStream.

pub mod catalog;
pub mod cluster;
pub mod config;
pub mod coordinator;
pub mod errors;
pub mod metadata;
pub mod metrics;
pub mod producer;
pub mod record_batch;
pub mod routing;
pub mod storage;

use std::sync::Arc;
use std::time::Duration;

use client::ClusterClient;

use crate::catalog::TopicCatalog;
use crate::cluster::BrokerRegistry;
use crate::config::BrokerConfig;
use crate::coordinator::GroupCoordinator;
use crate::errors::BrokerError;
use crate::metadata::BrokerMetadataStore;
use crate::metrics::BrokerMetrics;
use crate::producer::ProducerIdAllocator;
use crate::routing::BindingStore;
use crate::storage::PartitionLogManager;

/// Shared protocol-agnostic runtime context for a stateless `lake-broker` node.
///
/// Protocol adapters (`protocol-kafka`, and future MQTT / AMQP 0-9-1 / NATS adapters)
/// hold `Arc<BrokerContext>` to share topic catalog, routing bindings, LakeStream
/// partition log management, consumer group coordination, and cluster membership.
pub struct BrokerContext {
    pub config: BrokerConfig,
    pub store: BrokerMetadataStore,
    pub registry: Arc<BrokerRegistry>,
    pub catalog: Arc<TopicCatalog>,
    pub bindings: Arc<BindingStore>,
    pub log_manager: Arc<PartitionLogManager>,
    pub coordinator: Arc<GroupCoordinator>,
    pub producer_ids: Arc<ProducerIdAllocator>,
    pub metrics: Arc<BrokerMetrics>,
}

impl BrokerContext {
    /// Connect to MySQL, apply isolated broker schema migrations, connect to
    /// LakeStream StreamManagers, register this broker node, and start background services.
    ///
    /// `bound_kafka_port` is the actual TCP port bound by the Kafka listener (used when
    /// `config.advertise_kafka_port` is `None`, e.g., ephemeral `port = 0` in tests).
    pub async fn start(
        config: BrokerConfig,
        bound_kafka_port: u16,
    ) -> Result<Arc<Self>, BrokerError> {
        let store =
            BrokerMetadataStore::connect(&config.mysql_url(), config.mysql_max_connections).await?;
        store.migrate().await?;

        let cluster_client = Arc::new(ClusterClient::new(config.stream_manager_addrs.clone()));
        let metrics = Arc::new(BrokerMetrics::default());

        let advertise_host = config.resolved_advertise_host();
        let advertise_port = config.advertise_kafka_port.unwrap_or(bound_kafka_port);

        let registry = BrokerRegistry::start(
            store.clone(),
            config.cluster_id.clone(),
            config.broker_id,
            advertise_host,
            advertise_port,
            config.rack.clone(),
            Duration::from_millis(config.heartbeat_interval_ms.max(200)),
            Duration::from_millis(config.broker_ttl_ms.max(1_000)),
        )
        .await?;

        let bindings = Arc::new(BindingStore::new(store.clone()));
        let _ = bindings.reload().await;

        let catalog = Arc::new(TopicCatalog::new(
            store.clone(),
            cluster_client.clone(),
            bindings.clone(),
            config.clone(),
        ));

        let log_manager = Arc::new(PartitionLogManager::new(cluster_client, metrics.clone()));
        let coordinator = GroupCoordinator::start(
            store.clone(),
            registry.clone(),
            catalog.clone(),
            config.clone(),
        );
        let producer_ids = Arc::new(ProducerIdAllocator::new(store.clone()));

        Ok(Arc::new(Self {
            config,
            store,
            registry,
            catalog,
            bindings,
            log_manager,
            coordinator,
            producer_ids,
            metrics,
        }))
    }

    /// Gracefully stop coordinator sweepers and deregister this broker from MySQL.
    pub async fn stop(&self) {
        self.coordinator.stop().await;
        self.registry.stop().await;
    }
}
