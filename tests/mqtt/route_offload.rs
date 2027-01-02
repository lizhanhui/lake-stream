//! Stage 2 (M5) E2E tests for PS-KV MQTT route offload:
//! - Unified `route_seq` across ordinary & `$share` routes,
//! - PS-KV checkpoint persistence & `RouteNeedsResync` / chunked snapshot recovery,
//! - New broker startup hydration via nonce-bound `RouteProof` -> PS-KV / owner snapshot,
//! - Dead-peer PS-KV route purge -> PM `RecordRoutesCleared` clearing `ListPendingRouteCleanups`.

use std::time::Duration;

use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::mesh::MeshMsg;
use broker_core::metrics::check_readiness;
use broker_core::{BrokerContext, BrokerStartOptions};
use protocol_mqtt::codec::{
    ConnectPacket, Packet, ProtocolVersion, QoS, SubscribeFilter, SubscribePacket,
};
use serial_test::serial;
use tokio::net::TcpListener;

use crate::helpers::{RawMqttClient, TEST_CLUSTER_ID, UnifiedTestCluster};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn pskv_route_offload_hydration_resync_and_dead_peer_cleanup() {
    let mut cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_peer = cluster.broker(0).ctx.registry.local_peer();
    let b2_peer = cluster.broker(1).ctx.registry.local_peer();

    // 1. Subscribe to both an ordinary filter and a `$share` filter on Broker 2.
    let mut sub =
        RawMqttClient::connect_tcp(cluster.broker(1).mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "stage2-sub".into(),
        clean_start: true,
        keep_alive: 30,
        ..Default::default()
    }))
    .await;
    let _ = sub.recv(Duration::from_secs(3)).await;
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![
            SubscribeFilter {
                filter: "stage2/ordinary/+".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
            SubscribeFilter {
                filter: "$share/workers/stage2/jobs/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
        ],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));

    // Flush Broker 2's routes to PS-KV and verify both ordinary & shared routes are stored.
    cluster
        .broker(1)
        .mqtt
        .local_subs()
        .flush_route_deltas()
        .await;
    let snap = cluster
        .broker(1)
        .ctx
        .route_store
        .read_routes(b2_peer)
        .await
        .unwrap()
        .expect("PS-KV route checkpoint must exist");
    assert!(snap.checkpoint_seq >= 2);
    assert!(snap.ordinary.iter().any(|f| f == "stage2/ordinary/+"));
    assert!(
        snap.shared
            .iter()
            .any(|(g, f, m)| g == "workers" && f == "stage2/jobs/#" && *m == 1)
    );

    // 2. Simulate a sequenced gap / `RouteNeedsResync` on Broker 1 and verify chunked snapshot repair
    //    restores BOTH ordinary and shared routes atomically.
    cluster.broker(0).ctx.sub_router.replace_broker_all_routes(
        b2_peer.broker_id,
        b2_peer.incarnation_id,
        &[],
        &[],
    );
    assert!(
        cluster
            .broker(0)
            .ctx
            .sub_router
            .match_brokers("stage2/ordinary/a")
            .is_empty()
    );
    assert!(
        cluster
            .broker(0)
            .ctx
            .sub_router
            .match_shared_targets("stage2/jobs/42")
            .is_empty()
    );
    cluster
        .broker(0)
        .ctx
        .mesh
        .dispatch_local(MeshMsg::RouteNeedsResync {
            broker_id: b2_peer.broker_id,
            incarnation_id: b2_peer.incarnation_id,
            highest_seq: snap.checkpoint_seq + 5,
        });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while (cluster
        .broker(0)
        .ctx
        .sub_router
        .match_brokers("stage2/ordinary/a")
        .is_empty()
        || cluster
            .broker(0)
            .ctx
            .sub_router
            .match_shared_targets("stage2/jobs/42")
            .is_empty())
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        cluster
            .broker(0)
            .ctx
            .sub_router
            .match_brokers("stage2/ordinary/a")
            .as_slice(),
        &[b2_peer.broker_id]
    );
    assert!(
        cluster
            .broker(0)
            .ctx
            .sub_router
            .match_shared_targets("stage2/jobs/42")
            .iter()
            .any(|(g, f, bid)| g == "workers" && f == "stage2/jobs/#" && *bid == b2_peer.broker_id)
    );

    // 3. Start a 3rd broker joining the live MQTT cluster; verify async hydration completes via
    //    nonce-bound proof + PS-KV / owner snapshot, opens admission, passes `/readyz`, and has
    //    both ordinary and `$share` routes for Broker 2.
    let ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kafka_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ports = BoundBrokerPorts {
        kafka_port: kafka_listener.local_addr().unwrap().port(),
        mqtt_port: 0,
        mesh_port: 0,
    };
    let cfg = BrokerConfig {
        broker_id: 3,
        cluster_id: TEST_CLUSTER_ID.into(),
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: ports.kafka_port,
        mqtt_port: 0,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        default_replication_factor: 2,
        partition: cluster.partition_config(),
        ..Default::default()
    };
    let b3 = BrokerContext::start_with_options(
        cfg,
        ports,
        BrokerStartOptions {
            security: None,
            ps_listener: Some(ps_listener),
        },
    )
    .await
    .expect("start broker 3");
    assert!(
        b3.wait_route_admission(Duration::from_secs(10)).await,
        "broker 3 must open MQTT route admission after hydrating live MQTT peers"
    );
    assert!(
        check_readiness(&b3).await.is_ok(),
        "broker 3 /readyz must succeed once route admission is open"
    );
    assert_eq!(
        b3.sub_router.match_brokers("stage2/ordinary/a").as_slice(),
        &[b2_peer.broker_id]
    );
    assert!(
        b3.sub_router
            .match_shared_targets("stage2/jobs/42")
            .iter()
            .any(|(g, f, bid)| g == "workers" && f == "stage2/jobs/#" && *bid == b2_peer.broker_id)
    );
    assert_eq!(b1_peer.broker_id, 1);
    b3.stop().await;

    // 4. Stop Broker 2 gracefully -> PM records Pending route cleanup -> controller Broker 1
    //    purges Broker 2's PS-KV routes and commits RecordRoutesCleared in PM!
    drop(sub);
    if let Some(b2) = cluster.brokers[1].take() {
        b2.stop().await;
    }
    let cleanup_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let pending = cluster
            .broker(0)
            .ctx
            .store
            .list_pending_route_cleanups()
            .await
            .unwrap();
        let b2_pending = pending.iter().any(|p| p.peer == b2_peer);
        let b2_routes = cluster.broker(0).ctx.route_store.read_routes(b2_peer).await;
        if !b2_pending && matches!(b2_routes, Ok(None)) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < cleanup_deadline,
            "timed out waiting for dead-peer PS-KV route purge and PM RecordRoutesCleared (pending={b2_pending}, routes={b2_routes:?})",
        );
        tokio::time::sleep(Duration::from_millis(150)).await;
    }

    cluster.stop().await;
}
