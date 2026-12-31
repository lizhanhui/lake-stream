use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    ApiKey, BrokerId, FindCoordinatorRequest, FindCoordinatorResponse, MetadataRequest,
    MetadataResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use protocol_kafka::KafkaServer;
use serial_test::serial;

use crate::helpers::{RawKafkaClient, TestCluster};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn kafka_discovery_skips_a_live_lower_id_peer_without_a_listener() {
    let cluster = TestCluster::start(0, 0).await;
    let config = cluster.broker_config(1, 2);
    let peer = BrokerContext::start(config.clone(), BoundBrokerPorts::default())
        .await
        .unwrap();
    let kafka_config = BrokerConfig {
        broker_id: 2,
        ..config
    };
    let kafka = KafkaServer::start(kafka_config).await.unwrap();
    let directory = kafka
        .context()
        .partition_managers()
        .directory()
        .await
        .unwrap();
    assert_eq!(directory.map.enrolled.len(), 2);
    assert_ne!(
        peer.partition_identity().id,
        kafka.context().partition_identity().id
    );
    for ctx in [peer.as_ref(), kafka.context().as_ref()] {
        let server = ctx.partition_identity();
        assert_eq!(directory.map.servers.get(&server.id), Some(server));
        assert!(directory.map.enrolled.contains_key(&server.id));
        assert!(ctx.hosted_status().is_empty());
    }

    let live = kafka.context().registry.refresh_now().await.unwrap();
    assert!(
        live.iter()
            .any(|node| node.broker_id == 1 && node.kafka_port == 0)
    );
    let mut client = RawKafkaClient::connect(&kafka.addr().to_string()).await;
    let topic = MetadataRequestTopic::default()
        .with_name(Some(TopicName(StrBytes::from_static_str("membership"))));
    let request = MetadataRequest::default()
        .with_topics(Some(vec![topic]))
        .with_allow_auto_topic_creation(true);
    let metadata: MetadataResponse = client.call(ApiKey::Metadata, 12, &request).await;
    assert_eq!(metadata.brokers.len(), 1);
    assert_eq!(metadata.brokers[0].node_id, BrokerId(2));
    assert_eq!(metadata.brokers[0].port, i32::from(kafka.addr().port()));
    assert_eq!(metadata.controller_id, BrokerId(2));
    assert_eq!(metadata.topics[0].error_code, 0);
    let partition = &metadata.topics[0].partitions[0];
    assert_eq!(partition.leader_id, BrokerId(2));
    assert_eq!(partition.replica_nodes, [BrokerId(2)]);
    assert_eq!(partition.isr_nodes, [BrokerId(2)]);

    let keys = (0..32)
        .map(|i| StrBytes::from_string(format!("mixed-{i}")))
        .collect();
    let request = FindCoordinatorRequest::default()
        .with_key_type(0)
        .with_coordinator_keys(keys);
    let response: FindCoordinatorResponse = client.call(ApiKey::FindCoordinator, 4, &request).await;
    assert_eq!(response.coordinators.len(), 32);
    for coordinator in response.coordinators {
        assert_eq!(coordinator.error_code, 0);
        assert_eq!(coordinator.node_id, BrokerId(2));
        assert_eq!(coordinator.port, i32::from(kafka.addr().port()));
    }
    kafka.stop().await;
    peer.stop().await;
    cluster.stop().await;
}
