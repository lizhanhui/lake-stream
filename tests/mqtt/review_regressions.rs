use std::time::Duration;

use broker_core::mesh::MeshMsg;
use bytes::Bytes;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{ApiKey, ProduceRequest, ProduceResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, WillMessage, reason,
};
use protocol_mqtt::store::{Qos2InCommit, SessionLeaseRequest, ShareCursorUpdate, SubscribeBatch};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, RawMqttClient, UnifiedTestCluster, encode_kafka_batch};

fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: expiry,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    })
}

/// Covers MQTT-002 (stale incarnation rejection) and MQTT-003 (failed SQL route checkpoint retry
/// + verified anti-entropy snapshot resync without installing stale checkpoints as truth).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn stale_incarnation_and_route_checkpoint_failure_resync() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let b2_local = b2.ctx.registry.local().clone();

    // Inject 1 MySQL route checkpoint write failure for Broker 2.
    b2.ctx.store.arm_fail_route_writes(1);

    // Subscribe on Broker 2 (`resync/topic`).
    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("resync-sub", true, 0)).await;
    let _ = sub.recv(Duration::from_secs(3)).await;
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "resync/topic".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    // 1. MQTT-002: Inject a late stale-incarnation delta & digest for Broker 2 onto Broker 1.
    // Even with a different incarnation ID, Broker 1 must ignore it and preserve live routes!
    let stale_inc = b2_local.incarnation_id.wrapping_add(12345).max(1);
    b1.ctx.mesh.dispatch_local(MeshMsg::SubRouteDelta {
        broker_id: b2_local.broker_id,
        incarnation_id: stale_inc,
        seq: 999,
        added: vec!["bogus/#".into()],
        removed: vec!["resync/topic".into()],
    });
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        b1.ctx.sub_router.match_brokers("resync/topic").as_slice(),
        &[b2_local.broker_id]
    );
    assert!(b1.ctx.sub_router.match_brokers("bogus/x").is_empty());

    // 2. MQTT-003: Simulate that Broker 1 missed the delta AND Broker 2's SQL checkpoint failed once.
    // Wipe Broker 1's view of Broker 2's live routes, then fire Broker 2's SubRouteDigest.
    // Because MySQL is missing the route (CRC mismatch), Broker 1 requests SubRouteSnapshot directly
    // from Broker 2 and converges to `resync/topic`!
    assert!(
        b2.ctx.store.route_write_failures_injected() >= 1,
        "expected injected route SQL checkpoint failure"
    );
    b1.ctx
        .sub_router
        .replace_broker_routes(b2_local.broker_id, b2_local.incarnation_id, &[]);
    assert!(b1.ctx.sub_router.match_brokers("resync/topic").is_empty());

    b2.mqtt.local_subs().broadcast_route_digest();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while b1.ctx.sub_router.match_brokers("resync/topic").is_empty()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        b1.ctx.sub_router.match_brokers("resync/topic").as_slice(),
        &[b2_local.broker_id],
        "peer must recover routes via SubRouteSnapshot even when SQL checkpoints lagged/failed"
    );

    // And the re-queued SQL checkpoint succeeds on retry.
    b2.mqtt.local_subs().flush_route_deltas().await;
    let stored = b2
        .ctx
        .store
        .list_broker_routes(b2_local.broker_id, b2_local.incarnation_id)
        .await
        .unwrap();
    assert!(
        stored.iter().any(|f| f == "resync/topic"),
        "re-queued route checkpoint must be persisted to MySQL after retry"
    );

    cluster.stop().await;
}

/// Covers MQTT-005 (credential rejection before lease) and MQTT-006 (v5 `no_local` + client
/// `receive_maximum = 1` outbound flow control).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn auth_rejection_no_local_and_receive_maximum_flow_control() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();

    // 1. MQTT-005: Credentials supplied on anonymous broker -> rejected with Not Authorized (0x05 / 0x87)
    // and NO session lease created in MySQL!
    for (ver, expected_rc) in [
        (ProtocolVersion::V311, 0x05u8),
        (ProtocolVersion::V5, reason::NOT_AUTHORIZED),
    ] {
        let mut c = RawMqttClient::connect_tcp(b1_mqtt, ver).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ver,
            client_id: "unauth-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"secret")),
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
            other => panic!("expected Not Authorized CONNACK ({expected_rc:#x}), got {other:?}"),
        }
        assert!(
            cluster
                .broker(0)
                .mqtt
                .state_store()
                .load_session("unauth-client")
                .await
                .unwrap()
                .is_none(),
            "rejected CONNECT must not write a session lease"
        );
    }

    // 2. MQTT-006: v5 client with `receive_maximum = 1` and `no_local = true`.
    let mut c_sub = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    c_sub
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "v5-flow-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: None,
            session_expiry_interval: 0,
            receive_maximum: Some(1),
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
            ..Default::default()
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(_))
    ));
    c_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "room/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Publish from `v5-flow-client` itself at QoS 1 -> `no_local = true` must suppress echo!
    c_sub
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "room/self".into(),
            packet_id: Some(10),
            payload: Bytes::from_static(b"my-own-msg"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        c_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::PubAck(AckPacket { packet_id: 10, .. }))
    ));
    assert!(
        c_sub.recv(Duration::from_millis(200)).await.is_none(),
        "no_local = true must suppress self-published messages"
    );

    // Publish 3 QoS 1 messages from a different client on Broker 1 -> `receive_maximum = 1`
    // guarantees `c_sub` receives strictly 1 unacked PUBLISH at a time!
    let mut c_pub = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    c_pub.send(&connect_v5("other-pub", true, 0)).await;
    let _ = c_pub.recv(Duration::from_secs(3)).await;
    for i in 1u16..=3 {
        c_pub
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "room/alert".into(),
                packet_id: Some(i),
                payload: Bytes::from(format!("msg-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
        assert!(matches!(
            c_pub.recv(Duration::from_secs(3)).await,
            Some(Packet::PubAck(_))
        ));
    }

    // Receive #1, verify #2 is NOT sent while #1 is unacked!
    let mut received_payloads = Vec::new();
    for expected in 1..=3 {
        let p = match c_sub.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => p,
            other => panic!("expected PUBLISH #{expected}, got {other:?}"),
        };
        received_payloads.push(p.payload.clone());
        if expected < 3 {
            assert!(
                c_sub.recv(Duration::from_millis(120)).await.is_none(),
                "broker violated receive_maximum = 1 before PUBACK #{expected}"
            );
        }
        c_sub
            .send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
    }
    assert_eq!(received_payloads.len(), 3);

    cluster.stop().await;
}

/// Covers MQTT-007 (Kafka Produce `UnknownStream` retry after topic delete/recreate wakes MQTT
/// on `fresh_sid`, not the deleted stream id).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn kafka_produce_stream_recreate_retry_wakes_mqtt() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. Create `recreate.events`, prime Broker 2's catalog cache with a Produce, and subscribe MQTT.
    let mut sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    sub.send(&connect_v5("recreate-sub", true, 0)).await;
    let _ = sub.recv(Duration::from_secs(3)).await;
    sub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "recreate/events".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    assert!(matches!(
        sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut kafka_b2 = RawKafkaClient::connect(b2.kafka_addr()).await;
    let make_produce = |val: &str| {
        let batch = encode_kafka_batch(&[(1_700_000_000_001, "k", val)], Compression::None);
        ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("recreate.events")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ])
    };
    let resp1: ProduceResponse = kafka_b2.call(ApiKey::Produce, 9, &make_produce("v1")).await;
    assert_eq!(resp1.responses[0].partition_responses[0].error_code, 0);
    match sub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.payload.as_ref(), b"v1");
            sub.send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
        }
        other => panic!("expected initial v1 publish, got {other:?}"),
    }

    // 2. Delete & recreate `recreate.events` on Broker 1 while Broker 2 still caches the old stream_id!
    b1.ctx
        .catalog
        .delete_topic_by_name("recreate.events")
        .await
        .unwrap();
    let _ = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("recreate.events")
        .await
        .unwrap();

    // 3. Produce on Broker 2 -> hits UnknownStream, retries on `fresh_sid`, and MUST wake MQTT on `fresh_sid`!
    let resp2: ProduceResponse = kafka_b2
        .call(ApiKey::Produce, 9, &make_produce("v2-fresh"))
        .await;
    assert_eq!(resp2.responses[0].partition_responses[0].error_code, 0);
    match sub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "recreate/events");
            assert_eq!(p.payload.as_ref(), b"v2-fresh");
        }
        other => panic!("expected recreated v2-fresh publish on MQTT, got {other:?}"),
    }

    cluster.stop().await;
}

/// Covers MQTT-008 (large Will cleanup on lease replace), MQTT-009 (QoS 2 dedup marker insert
/// failure does not double-append and retain is not stored on failed publish), and MQTT-010
/// (two persistent filters sharing one generalized ATG stream do not rewind the shared cursor).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn will_cleanup_qos2_marker_failure_and_shared_atg_cursors() {
    // Threshold [100, 0]: depth 1 generalizes immediately so `shared/dev-1/t` and `shared/dev-2/t`
    // share ONE generalized ATG stream!
    let cluster = UnifiedTestCluster::start(2, vec![100, 0]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. MQTT-008: Resume an unexpired session before its Will Delay elapses.
    let large_will: Bytes = (0..50_000).map(|i| (i % 251) as u8).collect();
    let mut w_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    w_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "will-chunk-client".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "will/large".into(),
                payload: large_will.clone(),
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 60,
                message_expiry_interval_secs: None,
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            session_expiry_interval: 120,
            receive_maximum: None,
            maximum_packet_size: None,
            topic_alias_maximum: 0,
            request_problem_information: true,
            user_properties: Vec::new(),
            ..Default::default()
        }))
        .await;
    assert!(
        matches!(w_cli.recv(Duration::from_secs(3)).await, Some(Packet::ConnAck(a)) if a.reason_code == 0)
    );
    let id = b1.armed_will("will-chunk-client").await;
    let pair = b2
        .mqtt
        .will_store()
        .load("will-chunk-client", id)
        .await
        .unwrap()
        .expect("both KV rows must be visible before CONNACK");
    assert_eq!(pair.body.payload, large_will);
    assert_eq!(pair.body_revision, pair.progress_revision);

    let mut w_cli2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    w_cli2
        .send(&connect_v5("will-chunk-client", false, 120))
        .await;
    assert!(
        matches!(w_cli2.recv(Duration::from_secs(3)).await, Some(Packet::ConnAck(a)) if a.reason_code == 0 && a.session_present)
    );
    b2.wait_will_removed("will-chunk-client", id).await;
    drop(w_cli);
    drop(w_cli2);

    // 2. MQTT-009: Fail QoS 2 dedup marker insert once -> returns error PUBREC, 0 appends, 0 retained!
    let q2_topic = b1
        .ctx
        .catalog
        .get_or_auto_create_topic("qos2.fault")
        .await
        .unwrap();
    b1.mqtt.state_store().arm_fail_qos2_in_inserts(1);

    let mut q2_cli = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    q2_cli.send(&connect_v5("q2-fault-cli", false, 3600)).await;
    let _ = q2_cli.recv(Duration::from_secs(3)).await;
    let q2_pub = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: true,
        topic: "qos2/fault".into(),
        packet_id: Some(42),
        payload: Bytes::from_static(b"strict-once"),
        properties: PublishProperties::default(),
    });
    q2_cli.send(&q2_pub).await;
    match q2_cli.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::UNSPECIFIED_ERROR),
        other => panic!("expected error PUBREC on marker insert failure, got {other:?}"),
    }
    let sid = q2_topic.stream_id_for_partition(0).unwrap();
    assert_eq!(
        b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1,
        0,
        "failed QoS 2 marker insert must not append record"
    );
    assert!(
        b1.mqtt
            .retained_store()
            .get("qos2/fault")
            .await
            .unwrap()
            .is_none(),
        "failed QoS 2 publish must not store retained message"
    );

    // Retry QoS 2 PUBLISH -> succeeds with EXACTLY 1 record in LakeStream + retained stored!
    q2_cli.send(&q2_pub).await;
    match q2_cli.recv(Duration::from_secs(3)).await {
        Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::SUCCESS),
        other => panic!("expected success PUBREC on retry, got {other:?}"),
    }
    q2_cli
        .send(&Packet::PubRel(AckPacket {
            packet_id: 42,
            reason_code: 0,
            reason_string: None,
        }))
        .await;
    assert!(matches!(
        q2_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(_))
    ));
    assert_eq!(b1.ctx.log_manager.partition_bounds(sid).await.unwrap().1, 1);
    assert!(
        b1.mqtt
            .retained_store()
            .get("qos2/fault")
            .await
            .unwrap()
            .is_some()
    );

    // 3. MQTT-010: Two persistent filters sharing ONE generalized ATG stream must not rewind cursor!
    let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("atg-cursor-pub", true, 0)).await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    // Pre-create the shared ATG stream with one historical message before subscribe.
    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "shared/dev-0/t".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(b"pre"),
            properties: PublishProperties::default(),
        }))
        .await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    let mut psub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    psub.send(&connect_v5("atg-persist-sub", false, 3600)).await;
    let _ = psub.recv(Duration::from_secs(3)).await;
    psub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "shared/dev-1/t".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = psub.recv(Duration::from_secs(3)).await;

    // Publish & ACK a live message on dev-1 (offset 1 -> cursor advances to 2).
    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "shared/dev-1/t".into(),
            packet_id: Some(2),
            payload: Bytes::from_static(b"dev1-online"),
            properties: PublishProperties::default(),
        }))
        .await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;
    match psub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.payload.as_ref(), b"dev1-online");
            psub.send(&Packet::PubAck(AckPacket {
                packet_id: p.packet_id.unwrap(),
                reason_code: 0,
                reason_string: None,
            }))
            .await;
        }
        other => panic!("expected dev1-online, got {other:?}"),
    }
    tokio::time::sleep(Duration::from_millis(150)).await;

    // Subscribe to a second filter `shared/dev-2/t` on the SAME generalized ATG stream!
    psub.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "shared/dev-2/t".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = psub.recv(Duration::from_secs(3)).await;

    // Disconnect cleanly, publish one offline message on each filter, reconnect on Broker 2!
    psub.send(&Packet::Disconnect(Default::default())).await;
    drop(psub);
    tokio::time::sleep(Duration::from_millis(80)).await;

    for (pid, topic, body) in [
        (3u16, "shared/dev-1/t", b"dev1-offline".as_slice()),
        (4u16, "shared/dev-2/t", b"dev2-offline".as_slice()),
    ] {
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: topic.into(),
                packet_id: Some(pid),
                payload: Bytes::copy_from_slice(body),
                properties: PublishProperties::default(),
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;
    }

    let mut psub2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    psub2
        .send(&connect_v5("atg-persist-sub", false, 3600))
        .await;
    match psub2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => assert!(ca.session_present),
        other => panic!("expected CONNACK(session_present=true), got {other:?}"),
    }

    let mut replayed = Vec::new();
    while let Some(Packet::Publish(p)) = psub2.recv(Duration::from_millis(400)).await {
        if let Some(pid) = p.packet_id {
            psub2
                .send(&Packet::PubAck(AckPacket {
                    packet_id: pid,
                    reason_code: 0,
                    reason_string: None,
                }))
                .await;
        }
        replayed.push((p.topic, p.payload));
    }
    assert_eq!(
        replayed.len(),
        2,
        "must replay only offline messages, got {replayed:?}"
    );
    assert!(replayed.contains(&("shared/dev-1/t".into(), Bytes::from_static(b"dev1-offline"))));
    assert!(replayed.contains(&("shared/dev-2/t".into(), Bytes::from_static(b"dev2-offline"))));

    cluster.stop().await;
}

/// Covers MQTT-004: a full subscriber delivery channel applies backpressure on QoS 1/2 instead
/// of silently dropping after marking the offset seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn full_delivery_channel_applies_qos1_backpressure_without_drop() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;
    let b1 = cluster.broker(0);

    // Register a local subscriber with a tiny 2-slot delivery channel.
    let (tx, mut rx) = tokio::sync::mpsc::channel(2);
    b1.mqtt
        .local_subs()
        .subscribe(
            "bp/topic",
            protocol_mqtt::sub_trie::LocalSubscriber {
                client_id: "slow-sub".into(),
                session_epoch: 1,
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                sub_id: None,
                tx,
            },
        )
        .unwrap();

    // Publish 5 QoS 1 messages (> channel capacity 2) from a publisher client.
    let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("bp-pub", true, 0)).await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    for i in 1u16..=5 {
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "bp/topic".into(),
                packet_id: Some(i),
                payload: Bytes::from(format!("bp-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
        assert!(matches!(
            pub_c.recv(Duration::from_secs(3)).await,
            Some(Packet::PubAck(_))
        ));
    }

    // Hold consumer paused briefly so channel stays full at 2/2 while messages 3..5 backpressure.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Now drain all 5 QoS 1 deliveries — zero drops!
    let mut got = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while got.len() < 5 {
            if let Some(d) = rx.recv().await {
                got.push(d.publication.payload.clone());
            }
        }
    })
    .await
    .expect("all 5 QoS 1 deliveries must arrive after channel drains");
    assert_eq!(got.len(), 5);

    b1.mqtt.local_subs().unsubscribe_all("slow-sub");
    cluster.stop().await;
}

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

    // --- 3. MQTT-014: 0->1->0->1 route churn before flush keeps route in MySQL ---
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
    // Poll the first flush until it yields on SQL, then race an explicit flush
    // against it without relying on the background timer firing at the right time.
    let subs = b1.mqtt.local_subs();
    tokio::select! {
        biased;
        () = subs.flush_route_deltas() => {}
        () = subs.flush_route_deltas() => panic!("second flush overtook an in-flight route write"),
    }

    let b1_local = b1.ctx.registry.local();
    let persisted = b1
        .ctx
        .store
        .list_broker_routes(b1_local.broker_id, b1_local.incarnation_id)
        .await
        .unwrap();
    assert!(
        persisted.iter().any(|f| f == "m14/churn"),
        "0->1->0->1 churn within one flush window must persist the active filter in MySQL"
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
