use super::*;

/// Covers MQTT-011 (disconnect & orphan sweep retry on transient SQL failure), MQTT-012 (plain
/// INSERT QoS 2 reserve never zeroes existing marker + commit_qos2_in reconciles missing rows),
/// MQTT-013 (session_epoch fencing across all child-table writes + GREATEST filter floors),
/// MQTT-014 (0->1->0->1 route churn reconciled from authoritative refcounts before flush), and
/// MQTT-015 (overlong client_id / topic / filter rejected with MQTT reason codes before SQL).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_metadata_review_regressions_011_through_015() {
    use common::types::StreamId;
    use protocol_mqtt::store::{
        DurableSub, InflightIn, InflightOut, InflightStep, NewWill, Qos2DeleteOutcome,
        Qos2ReserveOutcome, Qos2Stage,
    };

    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let store = b1.mqtt.state_store();

    // --- 1. MQTT-011: transient disconnect failure retries & still fires Will ---
    let mut will_sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    will_sub.send(&connect_v5("will-observer", true, 0)).await;
    let _ = will_sub.recv(Duration::from_secs(3)).await;
    will_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "m11/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        will_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    let mut drop_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    drop_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "m11-disconnect".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "m11/disconnect".into(),
                payload: Bytes::from_static(b"gone-after-retry"),
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 0,
                message_expiry_interval_secs: None,
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            session_expiry_interval: 60,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
            ..Default::default()
        }))
        .await;
    assert!(matches!(
        drop_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    store.arm_fail_disconnects(2);
    drop(drop_cli);
    match will_sub.recv(Duration::from_secs(4)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "m11/disconnect");
            assert_eq!(p.payload.as_ref(), b"gone-after-retry");
        }
        other => panic!("expected disconnect Will after retry, got {other:?}"),
    }
    let sess = store.load_session("m11-disconnect").await.unwrap().unwrap();
    assert!(!sess.connected, "session must be marked connected = 0");

    // MQTT-011b: orphan recovery sweep retries past transient failures and fires Will.
    let dead_broker_id = 999;
    let dead_inc = 7777;
    let pm_broker = cluster.pm.broker_metadata();
    let now_ms = pm_broker.cluster_now().await.unwrap();
    let dead_adv = partition_api::broker::BrokerAdvertisement {
        host: "127.0.0.1".into(),
        kafka_port: 0,
        mqtt_port: 0,
        mesh_port: 0,
        ps_endpoint: String::new(),
        sqs_enabled: false,
        rack: String::new(),
    };
    pm_broker
        .register(
            uuid::Uuid::new_v4(),
            now_ms + 30_000,
            uuid::Uuid::new_v4(),
            Some(dead_broker_id),
            None,
            dead_inc,
            dead_adv,
        )
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4();
    store.reserve_will("m11-orphan", id, 0).await.unwrap();
    b1.mqtt
        .will_store()
        .stage(
            "m11-orphan",
            id,
            &NewWill {
                delay_secs: 0,
                message_expiry_secs: None,
                topic: "m11/orphan".into(),
                metadata: broker_core::record_batch::MqttRecordMetadata {
                    qos: 1,
                    publisher_client_id: Some("m11-orphan".into()),
                    ..Default::default()
                },
                payload: Bytes::from_static(b"orphan-recovered"),
            },
        )
        .await
        .unwrap();
    store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: "m11-orphan",
            broker_id: dead_broker_id,
            incarnation_id: dead_inc,
            conn_id: 1,
            clean_start: true,
            session_expiry_secs: 60,
            staged_will_id: Some(id),
        })
        .await
        .unwrap();
    store.arm_fail_orphan_recoveries(2);
    let dead_peer = partition_api::broker::Peer {
        broker_id: dead_broker_id,
        incarnation_id: dead_inc,
    };
    pm_broker.stop_peer(dead_peer).await.unwrap();
    b1.mqtt
        .will_coordinator()
        .sweep_dead_broker(dead_broker_id, dead_inc)
        .await;
    match will_sub.recv(Duration::from_secs(15)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "m11/orphan");
            assert_eq!(p.payload.as_ref(), b"orphan-recovered");
        }
        other => panic!("expected orphan Will after sweep retry, got {other:?}"),
    }
    let orphan_sess = store.load_session("m11-orphan").await.unwrap().unwrap();
    assert!(!orphan_sess.connected);
    let died_at = b1
        .ctx
        .registry
        .confirm_dead(dead_broker_id, dead_inc)
        .await
        .unwrap()
        .expect("dead incarnation must be recorded in PM death log");
    assert_eq!(orphan_sess.disconnected_at_ms, died_at);
    b2.wait_will_removed("m11-orphan", id).await;

    // --- 2. MQTT-012 & MQTT-013: plain INSERT QoS 2 reserve + epoch fencing ---
    let lease1 = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: "m12-client",
            broker_id: 1,
            incarnation_id: b1.ctx.registry.local().incarnation_id,
            conn_id: 1,
            clean_start: true,
            session_expiry_secs: 3600,
            staged_will_id: None,
        })
        .await
        .unwrap();
    let (gen1, rev1, ep1) = (
        lease1.generation,
        lease1.root_revision,
        lease1.session_epoch,
    );
    assert!(matches!(
        store
            .reserve_qos2_in("m12-client", gen1, rev1, ep1, 7)
            .await
            .unwrap(),
        Qos2ReserveOutcome::Reserved(_)
    ));
    let committed_marker = InflightIn {
        stream_id: StreamId(42),
        offset: 99,
        session_epoch: ep1,
        stage: Qos2Stage::Completed,
        retain_intent: None,
    };
    let committed_rev = store
        .commit_qos2_in(
            "m12-client",
            gen1,
            rev1,
            Qos2InCommit {
                session_epoch: ep1,
                packet_id: 7,
                stream_id: StreamId(42),
                offset: 99,
                stage: Qos2Stage::Completed,
                retain_intent: None,
            },
        )
        .await
        .unwrap()
        .expect("commit_qos2_in should succeed");
    // Duplicate reserve returns AlreadyExists and does NOT zero (42, 99).
    assert_eq!(
        store
            .reserve_qos2_in("m12-client", gen1, rev1, ep1, 7)
            .await
            .unwrap(),
        Qos2ReserveOutcome::AlreadyExists(committed_marker, committed_rev)
    );
    assert_eq!(
        store.get_qos2_in("m12-client", gen1, 7).await.unwrap(),
        Some(committed_marker)
    );
    // If marker vanished while still at (gen1, rev1), commit_qos2_in reconciles it.
    assert_eq!(
        store
            .delete_qos2_in("m12-client", gen1, rev1, 7, Some(committed_rev))
            .await
            .unwrap(),
        Qos2DeleteOutcome::Deleted
    );
    assert!(
        store
            .commit_qos2_in(
                "m12-client",
                gen1,
                rev1,
                Qos2InCommit {
                    session_epoch: ep1,
                    packet_id: 7,
                    stream_id: StreamId(42),
                    offset: 99,
                    stage: Qos2Stage::Completed,
                    retain_intent: None,
                },
            )
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        store.get_qos2_in("m12-client", gen1, 7).await.unwrap(),
        Some(committed_marker)
    );

    // Seed cursor=10 and filter_floor=10 at (gen1, rev1), then take over to ep2.
    assert!(
        store
            .persist_subscribe_batch(
                "m12-client",
                gen1,
                rev1,
                &SubscribeBatch {
                    subs: &[(
                        "f/a".into(),
                        DurableSub {
                            max_qos: 1,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                            sub_id: None,
                            subscribed_at_ms: 1_000,
                        },
                    )],
                    cursors: &[(StreamId(9), 10)],
                    filter_floors: &[("f/a".into(), StreamId(9), 10)],
                    now_ms: 1_000,
                },
            )
            .await
            .unwrap()
    );
    // Filter floor is monotonic: writing 5 must not rewind 10.
    assert!(
        store
            .persist_subscribe_batch(
                "m12-client",
                gen1,
                rev1,
                &SubscribeBatch {
                    subs: &[],
                    cursors: &[],
                    filter_floors: &[("f/a".into(), StreamId(9), 5)],
                    now_ms: 1_001,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .get_filter_floor("m12-client", gen1, "f/a", StreamId(9))
            .await
            .unwrap(),
        Some(10)
    );

    let lease2 = store
        .acquire_session_lease(SessionLeaseRequest {
            client_id: "m12-client",
            broker_id: 2,
            incarnation_id: b2.ctx.registry.local().incarnation_id,
            conn_id: 2,
            clean_start: false,
            session_expiry_secs: 3600,
            staged_will_id: None,
        })
        .await
        .unwrap();
    let (gen2, ep2) = (lease2.generation, lease2.session_epoch);
    assert_eq!(ep2, ep1 + 1);
    assert_eq!(gen2, gen1);

    // Every stale rev1 write MUST be rejected by KV Check(b"s") / SQL index fence and leave ep2 intact!
    assert!(
        !store
            .upsert_cursors_monotonic("m12-client", gen1, rev1, &[(StreamId(9), 999)], 2_001)
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .list_cursors("m12-client", gen2)
            .await
            .unwrap()
            .get(&StreamId(9))
            .copied(),
        Some(10)
    );
    assert!(
        !store
            .persist_subscribe_batch(
                "m12-client",
                gen1,
                rev1,
                &SubscribeBatch {
                    subs: &[(
                        "stale/sub".into(),
                        DurableSub {
                            max_qos: 1,
                            no_local: false,
                            retain_as_published: false,
                            retain_handling: 0,
                            sub_id: None,
                            subscribed_at_ms: 2_001,
                        },
                    )],
                    cursors: &[],
                    filter_floors: &[],
                    now_ms: 2_001,
                },
            )
            .await
            .unwrap()
    );
    assert!(
        !store
            .delete_subscriptions("m12-client", gen1, rev1, &["f/a".into()])
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .list_subscriptions("m12-client", gen2)
            .await
            .unwrap()
            .len(),
        1
    );
    let stale_inf = InflightOut {
        step: InflightStep::PublishSent,
        qos: 1,
        retain: false,
        stream_id: None,
        offset: 0,
        topic: "t".into(),
        metadata: Default::default(),
        sub_ids: Vec::new(),
        payload: Bytes::from_static(b"x"),
    };
    let stale_write = protocol_mqtt::store::InflightOutWrite {
        packet_id: 1,
        inflight: &stale_inf,
        record_ref: None,
        known_chunks: None,
    };
    assert!(
        store
            .upsert_inflight_out("m12-client", gen1, rev1, &stale_write)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        !store
            .delete_inflight_out("m12-client", gen1, rev1, 1, None)
            .await
            .unwrap()
    );
    assert!(
        !store
            .upsert_share_cursor(
                "m12-client",
                gen1,
                rev1,
                &ShareCursorUpdate {
                    session_epoch: ep1,
                    share_group: "g",
                    filter: "f/#",
                    stream_id: StreamId(9),
                    ack_offset: 999,
                    updated_at_ms: 2_001,
                },
            )
            .await
            .unwrap()
    );
    assert_eq!(
        store
            .reserve_qos2_in("m12-client", gen1, rev1, ep1, 8)
            .await
            .unwrap(),
        Qos2ReserveOutcome::EpochMismatch
    );
    assert_eq!(
        store
            .delete_qos2_in("m12-client", gen1, rev1, 7, None)
            .await
            .unwrap(),
        Qos2DeleteOutcome::EpochMismatch
    );
    // ep2's marker for packet 7 is still present!
    assert_eq!(
        store.get_qos2_in("m12-client", gen2, 7).await.unwrap(),
        Some(committed_marker)
    );

    // --- 3. MQTT-014: 0->1->0->1 route churn before flush keeps route in PS-KV ---
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    let make_sub = |cid: &str| protocol_mqtt::sub_trie::LocalSubscriber {
        client_id: cid.into(),
        session_epoch: 1,
        max_qos: QoS::AtLeastOnce,
        no_local: false,
        retain_as_published: false,
        sub_id: None,
        tx: tx.clone(),
    };
    b1.mqtt
        .local_subs()
        .subscribe("m14/churn", make_sub("c1"))
        .unwrap();
    b1.mqtt.local_subs().unsubscribe("c1", "m14/churn");
    b1.mqtt
        .local_subs()
        .subscribe("m14/churn", make_sub("c2"))
        .unwrap();
    // Poll the first flush until it yields on PS-KV, then race an explicit flush
    // against it without relying on the background timer firing at the right time.
    let subs = b1.mqtt.local_subs();
    tokio::select! {
        biased;
        () = subs.flush_route_deltas() => {}
        () = subs.flush_route_deltas() => panic!("second flush overtook an in-flight route write"),
    }

    let persisted = b1
        .ctx
        .route_store
        .read_routes(b1.ctx.registry.local_peer())
        .await
        .unwrap()
        .expect("route checkpoint must exist after churn flush");
    assert!(
        persisted.ordinary.iter().any(|f| f == "m14/churn"),
        "0->1->0->1 churn within one flush window must persist the active filter in PS-KV"
    );
    b1.mqtt.local_subs().unsubscribe("c2", "m14/churn");
    b1.mqtt.local_subs().flush_route_deltas().await;

    // --- 4. MQTT-015: overlong client_id, Will topic, publish topic, and filter ---
    let long_cid = "c".repeat(256);
    for (ver, expected_rc) in [
        (ProtocolVersion::V5, reason::CLIENT_IDENTIFIER_NOT_VALID),
        (ProtocolVersion::V311, 0x02u8),
    ] {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ver).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ver,
            client_id: long_cid.clone(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            session_expiry_interval: 0,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => assert_eq!(ca.reason_code, expected_rc),
            other => {
                panic!("expected ConnAck({expected_rc:#x}) for overlong client_id, got {other:?}")
            }
        }
    }

    let long_topic = "a/".repeat(260); // 520 bytes > 512
    let mut will_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    will_c
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "m15-long-will".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: long_topic.clone(),
                payload: Bytes::from_static(b"x"),
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 0,
                message_expiry_interval_secs: None,
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            session_expiry_interval: 0,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
            ..Default::default()
        }))
        .await;
    match will_c.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => assert_eq!(ca.reason_code, reason::TOPIC_NAME_INVALID),
        other => panic!("expected TOPIC_NAME_INVALID for overlong Will topic, got {other:?}"),
    }

    let mut c15 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    c15.send(&connect_v5("m15-client", true, 0)).await;
    let _ = c15.recv(Duration::from_secs(3)).await;
    c15.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: long_topic.clone(),
        packet_id: Some(1),
        payload: Bytes::from_static(b"hi"),
        properties: PublishProperties::default(),
    }))
    .await;
    match c15.recv(Duration::from_secs(3)).await {
        Some(Packet::PubAck(a)) => assert_eq!(a.reason_code, reason::TOPIC_NAME_INVALID),
        other => panic!("expected TOPIC_NAME_INVALID PUBACK, got {other:?}"),
    }
    c15.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: long_topic,
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c15.recv(Duration::from_secs(3)).await {
        Some(Packet::SubAck(sa)) => assert_eq!(sa.reason_codes, vec![reason::TOPIC_FILTER_INVALID]),
        other => panic!("expected TOPIC_FILTER_INVALID SUBACK, got {other:?}"),
    }

    cluster.stop().await;
}
