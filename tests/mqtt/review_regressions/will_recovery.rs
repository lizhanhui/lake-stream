use super::*;

/// A reconnect may be the first observer of an unswept dead session. Measure
/// both the Will delay and the session lifetime from the confirmed death.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn takeover_after_owner_death_honors_original_deadline_before_recovery_sweep() {
    use broker_core::record_batch::MqttRecordMetadata;
    use protocol_mqtt::store::NewWill;
    use uuid::Uuid;

    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;
    let broker = cluster.broker(0);
    let store = broker.mqtt.state_store();
    // Block only the orphan-close transaction. The wire CONNECT and normal
    // dispatch/cleanup paths run unchanged while the old lease is still Armed.
    store.arm_fail_orphan_recoveries(usize::MAX);
    let pm_broker = cluster.pm.broker_metadata();
    let owner_adv = || partition_api::broker::BrokerAdvertisement {
        host: "127.0.0.1".into(),
        kafka_port: 0,
        mqtt_port: 0,
        mesh_port: 0,
        ps_endpoint: String::new(),
        sqs_enabled: false,
        rack: String::new(),
    };
    for (owner, client_id, expiry, delay, present) in [
        (997, "delay-passed", 60, 1, true),
        (998, "session-ended", 1, 60, false),
    ] {
        let id = Uuid::new_v4();
        let topic = format!("will/{client_id}");
        let t0 = pm_broker.cluster_now().await.unwrap();
        pm_broker
            .register(
                Uuid::new_v4(),
                t0 + 30_000,
                Uuid::new_v4(),
                Some(owner),
                None,
                1,
                owner_adv(),
            )
            .await
            .unwrap();
        store.reserve_will(client_id, id, delay).await.unwrap();
        broker
            .mqtt
            .will_store()
            .stage(
                client_id,
                id,
                &NewWill {
                    delay_secs: delay,
                    message_expiry_secs: None,
                    topic: topic.clone(),
                    metadata: MqttRecordMetadata {
                        qos: 1,
                        retain: true,
                        publisher_client_id: Some(client_id.into()),
                        ..Default::default()
                    },
                    payload: Bytes::from_static(b"old-generation"),
                },
            )
            .await
            .unwrap();
        store
            .acquire_session_lease(SessionLeaseRequest {
                client_id,
                broker_id: owner,
                incarnation_id: 1,
                conn_id: 1,
                clean_start: true,
                session_expiry_secs: expiry,
                staged_will_id: Some(id),
            })
            .await
            .unwrap();
        // Replace incarnation 1 with incarnation 2 via public PM Register so PM records
        // (owner, 1) death, then let the 1s delay / session expiry elapse before reconnecting.
        let t1 = pm_broker.cluster_now().await.unwrap();
        pm_broker
            .register(
                Uuid::new_v4(),
                t1 + 30_000,
                Uuid::new_v4(),
                Some(owner),
                Some(partition_api::broker::Peer {
                    broker_id: owner,
                    incarnation_id: 1,
                }),
                2,
                owner_adv(),
            )
            .await
            .unwrap();
        let death = broker
            .ctx
            .registry
            .confirm_dead(owner, 1)
            .await
            .unwrap()
            .expect("replaced incarnation must be recorded in PM death log");
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(broker.armed_will(client_id).await, id);
        let mut replacement =
            RawMqttClient::connect_tcp(broker.mqtt_addr(), ProtocolVersion::V5).await;
        replacement.send(&connect_v5(client_id, false, 60)).await;
        match replacement.recv(Duration::from_secs(5)).await {
            Some(Packet::ConnAck(a)) => {
                assert_eq!(a.reason_code, 0);
                assert_eq!(a.session_present, present);
            }
            other => panic!("expected successful takeover, got {other:?}"),
        }
        broker.wait_will_removed(client_id, id).await;
        let value = broker
            .mqtt
            .retained_store()
            .get(&topic)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(value.payload.as_ref(), b"old-generation");
        broker.ctx.registry.refresh_now().await.unwrap();
        assert_eq!(
            broker.ctx.registry.confirm_dead(owner, 1).await.unwrap(),
            Some(death)
        );
        replacement
            .send(&Packet::Disconnect(Default::default()))
            .await;
    }
    store.arm_fail_orphan_recoveries(0);
    cluster.stop().await;
}

/// Race the durable parts of two CONNECTs without relying on socket scheduling.
/// Deliberately lose both fast-path hints, then race the dispatchers and sweeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn concurrent_will_activations_and_dispatchers_preserve_each_generation() {
    use crate::helpers::{TestKv, UnifiedBrokerNode};
    use broker_core::record_batch::MqttRecordMetadata;
    use protocol_mqtt::store::NewWill;
    use uuid::Uuid;

    const CLIENT: &str = "a-racing-client";
    const TOPIC: &str = "will/competing";
    async fn stage(broker: &UnifiedBrokerNode, payload: &'static [u8]) -> Uuid {
        let id = Uuid::new_v4();
        broker
            .mqtt
            .state_store()
            .reserve_will(CLIENT, id, 0)
            .await
            .unwrap();
        let will = NewWill {
            delay_secs: 0,
            message_expiry_secs: None,
            topic: TOPIC.into(),
            metadata: MqttRecordMetadata {
                qos: 1,
                publisher_client_id: Some(CLIENT.into()),
                ..Default::default()
            },
            payload: Bytes::from_static(payload),
        };
        broker
            .mqtt
            .will_store()
            .stage(CLIENT, id, &will)
            .await
            .unwrap();
        id
    }

    let cluster =
        UnifiedTestCluster::start_with_kv(2, vec![100, 10], None, TestKv::SplitWills).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let s1 = b1.mqtt.state_store();
    let s2 = b2.mqtt.state_store();
    let inc1 = b1.ctx.registry.local().incarnation_id;
    let inc2 = b2.ctx.registry.local().incarnation_id;
    let sid = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("will.competing")
        .await
        .unwrap()
        .stream_id_for_partition(0)
        .unwrap();
    b2.ctx.bindings.reload().await.unwrap();
    let mut sub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("competing-observer", true, 0)).await;
    assert!(
        matches!(sub.recv(Duration::from_secs(3)).await, Some(Packet::ConnAck(a)) if a.reason_code == 0)
    );
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: TOPIC.into(),
            max_qos: QoS::AtMostOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(
        matches!(sub.recv(Duration::from_secs(3)).await, Some(Packet::SubAck(a)) if a.reason_codes == [0])
    );
    b1.mqtt.local_subs().flush_route_deltas().await;

    // Reservation with no KV write, and a completed KV stage whose activation
    // never committed. Neither timeout may publish or steal a later lease.
    let empty = Uuid::new_v4();
    s1.reserve_will(CLIENT, empty, 0).await.unwrap();
    let abandoned = stage(b2, b"abandoned").await;
    let now_exp = s1.will_now_ms().await.unwrap();
    assert_eq!(
        s1.index_store()
            .expire_staging_wills_for_client(CLIENT, now_exp)
            .await
            .unwrap(),
        2
    );
    b1.wait_will_removed(CLIENT, empty).await;
    b1.wait_will_removed(CLIENT, abandoned).await;

    let (a, b) = tokio::join!(stage(b1, b"one"), stage(b2, b"two"));
    let (one, two) = tokio::join!(
        s1.acquire_session_lease(SessionLeaseRequest {
            client_id: CLIENT,
            broker_id: 1,
            incarnation_id: inc1,
            conn_id: 101,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: Some(a),
        }),
        s2.acquire_session_lease(SessionLeaseRequest {
            client_id: CLIENT,
            broker_id: 2,
            incarnation_id: inc2,
            conn_id: 102,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: Some(b),
        }),
    );
    let winner = if one.unwrap().session_epoch > two.unwrap().session_epoch {
        a
    } else {
        b
    };
    assert_eq!(b1.armed_will(CLIENT).await, winner);
    assert!(
        !s2.abort_will(CLIENT, winner).await.unwrap(),
        "an ambiguous activation is not an abort"
    );
    s1.acquire_session_lease(SessionLeaseRequest {
        client_id: CLIENT,
        broker_id: 1,
        incarnation_id: inc1,
        conn_id: 103,
        clean_start: true,
        session_expiry_secs: 60,
        staged_will_id: None,
    })
    .await
    .unwrap();
    let c1 = b1.mqtt.will_coordinator();
    let c2 = b2.mqtt.will_coordinator();
    let _ = tokio::join!(
        c1.dispatch(CLIENT, a),
        c2.dispatch(CLIENT, a),
        c1.dispatch(CLIENT, b),
        c2.dispatch(CLIENT, b),
        c1.sweep_due_wills(),
        c2.sweep_due_wills(),
    );
    let mut seen = Vec::new();
    for _ in 0..2 {
        match sub.recv(Duration::from_secs(10)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, TOPIC);
                seen.push(p.payload);
            }
            other => panic!("missing competing Will delivery: {other:?}"),
        }
    }
    seen.sort();
    assert_eq!(
        seen,
        [Bytes::from_static(b"one"), Bytes::from_static(b"two")]
    );
    b2.wait_will_removed(CLIENT, a).await;
    b2.wait_will_removed(CLIENT, b).await;
    assert_eq!(b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 2);
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn non_controller_mqtt_broker_recovers_delayed_will_and_multiple_pages() {
    let mut cluster = UnifiedTestCluster::start_with_kv(
        2,
        vec![100, 10],
        None,
        crate::helpers::TestKv::RetainDisabledPeer,
    )
    .await;
    let controller = cluster.brokers[0].take().unwrap();
    let broker = cluster.broker(1);
    assert!(!broker.ctx.registry.is_controller());
    assert!(!broker.ctx.config.mqtt_retain_available);
    let store = broker.mqtt.state_store();
    // Expire more than a full page of reservations at exactly the same wake
    // time. The second page must drain even without a controller MQTT task.
    for chunk in (0..257).collect::<Vec<_>>().chunks(4) {
        futures_util::future::try_join_all(
            chunk
                .iter()
                .map(|_| store.reserve_will("staging", uuid::Uuid::new_v4(), 0)),
        )
        .await
        .unwrap();
    }
    // The controller accepts a retained Will; only the retain-disabled peer
    // will be serving MQTT when it comes due. Both need all three namespaces.
    let mut client = RawMqttClient::connect_tcp(controller.mqtt_addr(), ProtocolVersion::V5).await;
    client
        .send(&Packet::Connect(ConnectPacket {
            client_id: "delayed".into(),
            session_expiry_interval: 60,
            will: Some(WillMessage {
                qos: QoS::AtMostOnce,
                retain: true,
                delay_interval_secs: 2,
                ..crate::helpers::test_will("will/delayed", b"recovered")
            }),
            ..Default::default()
        }))
        .await;
    assert!(
        matches!(client.recv(Duration::from_secs(5)).await, Some(Packet::ConnAck(a)) if a.reason_code == 0)
    );
    let id = broker.armed_will("delayed").await;
    drop(client);
    tokio::time::timeout(Duration::from_secs(5), async {
        while store
            .load_session("delayed")
            .await
            .unwrap()
            .unwrap()
            .connected
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    // Leave Kafka, the registry heartbeat and both partition servers running.
    controller.mqtt.stop().await;
    let expired = store
        .index_store()
        .expire_staging_wills_for_client("staging", store.will_now_ms().await.unwrap())
        .await
        .unwrap();
    assert_eq!(expired, 257);
    broker.wait_will_removed("delayed", id).await;
    let value = broker
        .mqtt
        .retained_store()
        .get("will/delayed")
        .await
        .unwrap()
        .unwrap();
    let session = store.load_session("delayed").await.unwrap().unwrap();
    assert_eq!(value.payload.as_ref(), b"recovered");
    assert!(value.timestamp_ms >= session.disconnected_at_ms + 2000);
    assert_eq!(
        broker
            .ctx
            .metrics
            .mqtt_wills_fired_total
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let count = store.index_store().count_will_work().await.unwrap();
            if count == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("non-controller work sweep did not drain backlog");
    assert!(controller.ctx.registry.is_controller());
    controller.kafka.stop().await;
    controller.ctx.stop().await;
    cluster.stop().await;
}
