//! Backend parity tests for PM MQTT route-cleanup tracking (`ListPendingRouteCleanups`,
//! `RecordRoutesCleared`, `ever_served_mqtt` persistence across departure, and death-GC gating).

use std::sync::Arc;

use partition_api::broker::{
    BrokerAdvertisement, BrokerCaller, BrokerError, BrokerMutation, BrokerQuery, BrokerResult, Peer,
};
use partition_client::{BrokerClientError, BrokerMetadataClient, Managers};
use partition_manager::{PartitionManager, serve_dual};
use tokio::net::TcpListener;
use uuid::Uuid;

use super::leader;

#[derive(Debug, PartialEq, Eq)]
pub struct RoutesSummary {
    pub ever_served_mqtt_initial: bool,
    pub ever_served_mqtt_after_kafka_only: bool,
    pub ever_served_mqtt_after_mqtt_join: bool,
    pub ever_served_mqtt_after_mqtt_stop: bool,
    pub pending_peers_after_deaths: Vec<(i32, u64)>,
    pub pending_peers_after_ack: Vec<(i32, u64)>,
    pub wrong_died_at_rejected: bool,
    pub idempotent_ack_ok: bool,
}

fn adv(host: &str, mqtt_port: u16) -> BrokerAdvertisement {
    BrokerAdvertisement {
        host: host.into(),
        kafka_port: 9092,
        mqtt_port,
        mesh_port: 9093,
        ps_endpoint: format!("{host}:7921"),
        sqs_enabled: false,
        rack: String::new(),
    }
}

pub async fn exercise_mqtt_routes(
    cluster: &str,
    mut nodes: Vec<PartitionManager>,
) -> RoutesSummary {
    let leader_idx = leader(&nodes).await;
    let follower_idx = (leader_idx + 1) % nodes.len();
    let follower_pm = Arc::new(nodes.remove(follower_idx));
    let general_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let general_addr = general_listener.local_addr().unwrap().to_string();
    let lifecycle_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let lifecycle_addr = lifecycle_listener.local_addr().unwrap().to_string();
    let serve_task = tokio::spawn(serve_dual(
        general_listener,
        lifecycle_listener,
        Arc::clone(&follower_pm),
    ));

    let client = BrokerMetadataClient::new(Managers {
        cluster: cluster.into(),
        endpoints: vec![general_addr],
        lifecycle_endpoints: vec![lifecycle_addr],
    });

    // 1. Fresh cluster: ever_served_mqtt == false.
    let p0 = client.get_policy().await.unwrap();
    let ever_served_mqtt_initial = p0.ever_served_mqtt;
    let vu = client.next_valid_until_ms().await.unwrap();

    // 2. Register Kafka-only peer (broker 1, mqtt_port = 0): ever_served_mqtt stays false.
    let (k1, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(1),
            None,
            10,
            adv("10.0.0.1", 0),
        )
        .await
        .unwrap();
    let live_after_kafka = client.list_live(None).await.unwrap();
    let ever_served_mqtt_after_kafka_only = live_after_kafka.ever_served_mqtt;

    // 3. Register MQTT-capable peer (broker 2, mqtt_port = 1883): ever_served_mqtt flips true.
    let (m2, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(2),
            None,
            20,
            adv("10.0.0.2", 1883),
        )
        .await
        .unwrap();
    let live_after_mqtt = client.list_live(None).await.unwrap();
    let ever_served_mqtt_after_mqtt_join = live_after_mqtt.ever_served_mqtt;

    // Register peer 3 (live worker to call cleanup queries/mutations).
    let (w3, _) = client
        .register(
            Uuid::new_v4(),
            vu,
            Uuid::new_v4(),
            Some(3),
            None,
            30,
            adv("10.0.0.3", 0),
        )
        .await
        .unwrap();
    let caller3 = BrokerCaller::Registered(w3.peer);

    // 4. Stop both Kafka-only peer 1 and MQTT peer 2.
    //    - Peer 1 must be NotApplicable (not in ListPendingRouteCleanups).
    //    - Peer 2 must be Pending (in ListPendingRouteCleanups) and ever_served_mqtt stays true!
    client.stop_peer(k1.peer).await.unwrap();
    client.stop_peer(m2.peer).await.unwrap();

    let live_after_stop = client.list_live(None).await.unwrap();
    let ever_served_mqtt_after_mqtt_stop = live_after_stop.ever_served_mqtt;
    assert_eq!(
        client.get_policy().await.unwrap().ever_served_mqtt,
        ever_served_mqtt_after_mqtt_stop
    );

    let BrokerResult::PendingRouteCleanups(pending_page) = client
        .query(BrokerQuery::ListPendingRouteCleanups { cursor: None }, None)
        .await
        .unwrap()
    else {
        panic!("expected PendingRouteCleanups");
    };
    let pending_peers_after_deaths: Vec<(i32, u64)> = pending_page
        .entries
        .iter()
        .map(|e| (e.peer.broker_id, e.peer.incarnation_id))
        .collect();
    assert_eq!(pending_page.entries.len(), 1);
    let m2_died_at = pending_page.entries[0].died_at_ms;
    assert_eq!(pending_page.entries[0].peer, m2.peer);

    // 5. RecordRoutesCleared with wrong died_at_ms must conflict; exact tuple succeeds and is idempotent.
    let wrong_err = client
        .mutate(
            caller3,
            BrokerMutation::RecordRoutesCleared {
                target: m2.peer,
                died_at_ms: m2_died_at.saturating_add(1),
            },
            None,
        )
        .await
        .unwrap_err();
    let wrong_died_at_rejected = matches!(
        wrong_err,
        BrokerClientError::Broker(BrokerError::Conflict { .. })
    );

    client
        .mutate(
            caller3,
            BrokerMutation::RecordRoutesCleared {
                target: m2.peer,
                died_at_ms: m2_died_at,
            },
            None,
        )
        .await
        .unwrap();
    let idempotent_ack_ok = client
        .mutate(
            caller3,
            BrokerMutation::RecordRoutesCleared {
                target: m2.peer,
                died_at_ms: m2_died_at,
            },
            None,
        )
        .await
        .is_ok();

    let BrokerResult::PendingRouteCleanups(after_ack) = client
        .query(BrokerQuery::ListPendingRouteCleanups { cursor: None }, None)
        .await
        .unwrap()
    else {
        panic!("expected PendingRouteCleanups");
    };
    let pending_peers_after_ack: Vec<(i32, u64)> = after_ack
        .entries
        .iter()
        .map(|e| (e.peer.broker_id, e.peer.incarnation_id))
        .collect();

    // Non-existent death target returns NotFound.
    let missing_err = client
        .mutate(
            caller3,
            BrokerMutation::RecordRoutesCleared {
                target: Peer {
                    broker_id: 999,
                    incarnation_id: 1,
                },
                died_at_ms: m2_died_at,
            },
            None,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        missing_err,
        BrokerClientError::Broker(BrokerError::NotFound)
    ));

    serve_task.abort();
    follower_pm.stop().await.unwrap();
    for n in nodes {
        n.stop().await.unwrap();
    }

    RoutesSummary {
        ever_served_mqtt_initial,
        ever_served_mqtt_after_kafka_only,
        ever_served_mqtt_after_mqtt_join,
        ever_served_mqtt_after_mqtt_stop,
        pending_peers_after_deaths,
        pending_peers_after_ack,
        wrong_died_at_rejected,
        idempotent_ack_ok,
    }
}
