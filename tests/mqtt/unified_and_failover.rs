use std::time::Duration;

use broker_core::record_batch::decode_record_batch_to_canonical;
use broker_core::routing::DestinationType;
use bytes::Bytes;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, FetchRequest, FetchResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket, WillMessage, reason,
};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, RawMqttClient, UnifiedTestCluster, encode_kafka_batch};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn kafka_produce_to_mqtt_live_and_wildcard_cross_broker() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_kafka = cluster.broker(0).kafka_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();

    // 1. Real rumqttc v3.1.1 subscriber on Broker 2 (`devices/+/cmd`).
    let mut opts3 = rumqttc::MqttOptions::new("sub-v3", "127.0.0.1", b2_mqtt.port());
    opts3.set_keep_alive(Duration::from_secs(10));
    let (cli3, mut ev3) = rumqttc::AsyncClient::new(opts3, 32);
    cli3.subscribe("devices/+/cmd", rumqttc::QoS::AtLeastOnce)
        .await
        .unwrap();

    // 2. Real rumqttc v5 subscriber on Broker 2 (`devices/#`).
    let mut opts5 = rumqttc::v5::MqttOptions::new("sub-v5", "127.0.0.1", b2_mqtt.port());
    opts5.set_keep_alive(Duration::from_secs(10));
    let (cli5, mut ev5) = rumqttc::v5::AsyncClient::new(opts5, 32);
    cli5.subscribe("devices/#", rumqttc::v5::mqttbytes::QoS::AtLeastOnce)
        .await
        .unwrap();

    // Wait for both SUBACKs so ClusterSubRouter on Broker 1 has Broker 2's filters via BrokerMesh.
    let wait_sub3 = async {
        loop {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::SubAck(_))) = ev3.poll().await {
                break;
            }
        }
    };
    let wait_sub5 = async {
        loop {
            if let Ok(rumqttc::v5::Event::Incoming(rumqttc::v5::Incoming::SubAck(_))) =
                ev5.poll().await
            {
                break;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(wait_sub3, wait_sub5)
    })
    .await
    .expect("SUBACK timeout");
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 3. Kafka Producer sends an LZ4-compressed 2-record batch to `devices.v42.cmd` on Broker 1!
    let mut kafka = RawKafkaClient::connect(b1_kafka).await;
    let batch = encode_kafka_batch(
        &[
            (1_700_000_000_001, "k1", "reboot"),
            (1_700_000_000_002, "k2", "upgrade"),
        ],
        Compression::Lz4,
    );
    let produce_req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("devices.v42.cmd")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch)),
                ]),
        ]);
    let prod_resp: ProduceResponse = kafka.call(ApiKey::Produce, 9, &produce_req).await;
    assert_eq!(prod_resp.responses[0].partition_responses[0].error_code, 0);

    // 4. Verify BOTH MQTT v3.1.1 and MQTT v5.0 clients on Broker 2 receive both records directly!
    let mut got3 = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while got3.len() < 2 {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::Publish(p))) = ev3.poll().await {
                got3.push((p.topic, p.payload));
            }
        }
    })
    .await
    .expect("v3.1.1 MQTT receive timeout");
    assert_eq!(got3[0].0, "devices/v42/cmd");
    assert_eq!(got3[0].1.as_ref(), b"reboot");
    assert_eq!(got3[1].0, "devices/v42/cmd");
    assert_eq!(got3[1].1.as_ref(), b"upgrade");

    let mut got5 = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while got5.len() < 2 {
            if let Ok(rumqttc::v5::Event::Incoming(rumqttc::v5::Incoming::Publish(p))) =
                ev5.poll().await
            {
                let props = p
                    .properties
                    .map(|pr| pr.user_properties)
                    .unwrap_or_default();
                got5.push((
                    String::from_utf8_lossy(&p.topic).into_owned(),
                    p.payload,
                    props,
                ));
            }
        }
    })
    .await
    .expect("v5.0 MQTT receive timeout");
    assert_eq!(got5[0].0, "devices/v42/cmd");
    assert_eq!(got5[0].1.as_ref(), b"reboot");
    assert!(got5[0].2.contains(&("kafka.key".into(), "k1".into())));
    assert_eq!(got5[1].1.as_ref(), b"upgrade");
    assert!(got5[1].2.contains(&("kafka.key".into(), "k2".into())));

    let _ = cli3.disconnect().await;
    let _ = cli5.disconnect().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_publish_to_kafka_fetch_and_wildcard_binding() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_kafka = cluster.broker(1).kafka_addr();

    // Create Kafka topic `orders.created` (default binding `orders/created`) and
    // `sensor.telemetry` with an extra wildcard binding `sensors/#`.
    let orders_topic = cluster
        .broker(0)
        .ctx
        .catalog
        .get_or_auto_create_topic("orders.created")
        .await
        .unwrap();
    let sensor_topic = cluster
        .broker(0)
        .ctx
        .catalog
        .get_or_auto_create_topic("sensor.telemetry")
        .await
        .unwrap();
    cluster
        .broker(0)
        .ctx
        .bindings
        .add_binding("sensors/#", DestinationType::Stream, sensor_topic.topic_id)
        .await
        .unwrap();
    let _ = cluster.broker(1).ctx.bindings.reload().await;
    let _ = orders_topic;

    // Publish from real rumqttc v3.1.1 client on Broker 1.
    let mut opts = rumqttc::MqttOptions::new("mqtt-pub-1", "127.0.0.1", b1_mqtt.port());
    opts.set_keep_alive(Duration::from_secs(10));
    let (cli, mut ev) = rumqttc::AsyncClient::new(opts, 32);
    cli.publish(
        "orders/created",
        rumqttc::QoS::AtLeastOnce,
        false,
        b"order-1001".to_vec(),
    )
    .await
    .unwrap();
    cli.publish(
        "sensors/f1/temp",
        rumqttc::QoS::AtLeastOnce,
        false,
        b"24.5C".to_vec(),
    )
    .await
    .unwrap();

    let mut acks = 0;
    tokio::time::timeout(Duration::from_secs(5), async {
        while acks < 2 {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::PubAck(_))) = ev.poll().await {
                acks += 1;
            }
        }
    })
    .await
    .expect("PUBACK timeout");

    // Fetch BOTH Kafka topics from Broker 2!
    let mut kafka = RawKafkaClient::connect(b2_kafka).await;
    for (topic_name, expected_val) in [
        ("orders.created", b"order-1001".as_slice()),
        ("sensor.telemetry", b"24.5C".as_slice()),
    ] {
        let fetch_req = FetchRequest::default()
            .with_max_wait_ms(1000)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_string(topic_name.to_string())))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let resp: FetchResponse = kafka.call(ApiKey::Fetch, 11, &fetch_req).await;
        let part = &resp.responses[0].partitions[0];
        assert_eq!(part.error_code, 0);
        let raw = part.records.clone().expect("records present");
        let decoded = decode_record_batch_to_canonical(raw).unwrap();
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].1.value.as_deref(), Some(expected_val));
    }

    let _ = cli.disconnect().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn atg_generalization_bounds_streams_across_two_brokers() {
    // Threshold [100, 3]: depth 1 generalizes after 3 distinct devices -> max 4 streams total!
    let cluster = UnifiedTestCluster::start(2, vec![100, 3]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();

    // Wildcard subscriber on Broker 2.
    let mut sub_opts = rumqttc::MqttOptions::new("atg-sub", "127.0.0.1", b2_mqtt.port());
    sub_opts.set_keep_alive(Duration::from_secs(10));
    let (sub_cli, mut sub_ev) = rumqttc::AsyncClient::new(sub_opts, 128);
    sub_cli
        .subscribe("telemetry/+/cpu", rumqttc::QoS::AtLeastOnce)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::SubAck(_))) = sub_ev.poll().await
            {
                break;
            }
        }
    })
    .await
    .unwrap();
    // Wait deterministically until Broker 1's ClusterSubRouter receives Broker 2's SubRouteDelta.
    let b2_id = cluster.broker(1).ctx.registry.local().broker_id;
    let route_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cluster
        .broker(0)
        .ctx
        .sub_router
        .match_brokers("telemetry/dev-0/cpu")
        .contains(&b2_id)
    {
        assert!(
            tokio::time::Instant::now() < route_deadline,
            "Broker 1 did not receive Broker 2 SubRouteDelta for telemetry/+/cpu"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Publish 30 distinct device topics alternating across Broker 1 and Broker 2.
    let mut p1_opts = rumqttc::MqttOptions::new("atg-p1", "127.0.0.1", b1_mqtt.port());
    p1_opts.set_keep_alive(Duration::from_secs(10));
    let (p1, mut p1_ev) = rumqttc::AsyncClient::new(p1_opts, 64);
    let mut p2_opts = rumqttc::MqttOptions::new("atg-p2", "127.0.0.1", b2_mqtt.port());
    p2_opts.set_keep_alive(Duration::from_secs(10));
    let (p2, mut p2_ev) = rumqttc::AsyncClient::new(p2_opts, 64);

    let p1_drain = tokio::spawn(async move {
        let mut acks = 0;
        while acks < 15 {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::PubAck(_))) = p1_ev.poll().await {
                acks += 1;
            }
        }
    });
    let p2_drain = tokio::spawn(async move {
        let mut acks = 0;
        while acks < 15 {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::PubAck(_))) = p2_ev.poll().await {
                acks += 1;
            }
        }
    });

    for i in 0..30 {
        let topic = format!("telemetry/dev-{i}/cpu");
        let payload = format!("cpu-{i}").into_bytes();
        if i % 2 == 0 {
            p1.publish(topic, rumqttc::QoS::AtLeastOnce, false, payload)
                .await
                .unwrap();
        } else {
            p2.publish(topic, rumqttc::QoS::AtLeastOnce, false, payload)
                .await
                .unwrap();
        }
    }

    tokio::time::timeout(Duration::from_secs(10), async {
        p1_drain.await.unwrap();
        p2_drain.await.unwrap();
    })
    .await
    .expect("publishers timed out");

    // Verify wildcard subscriber received all 30 messages.
    let mut received = 0usize;
    tokio::time::timeout(Duration::from_secs(10), async {
        while received < 30 {
            if let Ok(rumqttc::Event::Incoming(rumqttc::Incoming::Publish(_))) = sub_ev.poll().await
            {
                received += 1;
            }
        }
    })
    .await
    .expect("wildcard subscriber did not receive all 30 messages");
    assert_eq!(received, 30);

    // Verify ATG bounded LakeStream streams in PM to exactly 4 (3 exact + 1 generalized '+')!
    let atg_page = match cluster
        .pm
        .broker_metadata()
        .query(
            partition_api::broker::BrokerQuery::ReadAtgPage { cursor: None },
            None,
        )
        .await
        .unwrap()
    {
        partition_api::broker::BrokerResult::AtgPage(p) => p,
        other => panic!("unexpected ATG query reply: {other:?}"),
    };
    let stream_count = atg_page
        .entries
        .iter()
        .filter(|e| e.terminal_stream_id.is_some())
        .count();
    assert_eq!(
        stream_count, 4,
        "expected 3 exact + 1 generalized ATG stream for 30 devices, got {stream_count}"
    );

    let _ = sub_cli.disconnect().await;
    let _ = p1.disconnect().await;
    let _ = p2.disconnect().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn persistent_session_offline_kafka_and_mqtt_replay_cross_broker() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();
    let b2_kafka = cluster.broker(1).kafka_addr();

    // Ensure Kafka topic `devices.v99.cmd` exists before subscribe.
    let _ = cluster
        .broker(0)
        .ctx
        .catalog
        .get_or_auto_create_topic("devices.v99.cmd")
        .await
        .unwrap();
    let _ = cluster.broker(1).ctx.bindings.reload().await;

    // 1. Connect persistent MQTT v5 client on Broker 1, subscribe, then disconnect cleanly.
    let mut c1 = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    c1.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "persist-client-1".into(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 3600,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    }))
    .await;
    match c1.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.reason_code, 0);
            assert!(!ca.session_present);
        }
        other => panic!("expected CONNACK, got {other:?}"),
    }
    c1.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: None,
        filters: vec![
            SubscribeFilter {
                filter: "alerts/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
            SubscribeFilter {
                filter: "devices/v99/cmd".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
        ],
    }))
    .await;
    assert!(matches!(
        c1.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    c1.send(&Packet::Disconnect(Default::default())).await;
    drop(c1);
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 2. While offline, publish an MQTT QoS 1 message AND a Kafka Produce record on Broker 2!
    let mut pub_cli = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    pub_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "offline-pub".into(),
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
    let _ = pub_cli.recv(Duration::from_secs(3)).await;
    pub_cli
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "alerts/fire".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(b"smoke-detected"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::PubAck(_))
    ));

    let mut kafka = RawKafkaClient::connect(b2_kafka).await;
    let batch = encode_kafka_batch(&[(1_700_000_000_010, "cmd", "shutdown")], Compression::None);
    let prod_req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("devices.v99.cmd")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch)),
                ]),
        ]);
    let prod_resp: ProduceResponse = kafka.call(ApiKey::Produce, 9, &prod_req).await;
    assert_eq!(prod_resp.responses[0].partition_responses[0].error_code, 0);

    // 3. Reconnect `persist-client-1` to Broker 2 (different pod!) with clean_start = false.
    let mut c2 = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    c2.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "persist-client-1".into(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 3600,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.reason_code, 0);
            assert!(ca.session_present, "persistent session must be restored");
        }
        other => panic!("expected CONNACK(session_present=true), got {other:?}"),
    }

    let mut replayed = Vec::new();
    for _ in 0..2 {
        match c2.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                if let Some(pid) = p.packet_id {
                    c2.send(&Packet::PubAck(AckPacket {
                        packet_id: pid,
                        reason_code: 0,
                        reason_string: None,
                    }))
                    .await;
                }
                replayed.push((p.topic, p.payload));
            }
            other => panic!("expected replayed PUBLISH, got {other:?}"),
        }
    }
    assert!(replayed.contains(&("alerts/fire".into(), Bytes::from_static(b"smoke-detected"))));
    assert!(replayed.contains(&("devices/v99/cmd".into(), Bytes::from_static(b"shutdown"))));

    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cross_node_takeover_retained_wildcards_qos2_dedup_wills_and_shared_subs() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1_mqtt = cluster.broker(0).mqtt_addr();
    let b2_mqtt = cluster.broker(1).mqtt_addr();

    // --- A. Cross-node Clean Start releases the old zero-delay Will, even with a new Will ---
    let mut watcher = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    watcher
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "will-watcher".into(),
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
    let _ = watcher.recv(Duration::from_secs(3)).await;
    watcher
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "will/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        watcher.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(ack)) if ack.reason_codes == [1]
    ));
    cluster
        .broker(1)
        .mqtt
        .local_subs()
        .flush_route_deltas()
        .await;

    let mut old_cli = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    old_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "shared-cid".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "will/takeover".into(),
                payload: Bytes::from_static(b"taken-over"),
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
    assert!(matches!(
        old_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(ack)) if ack.reason_code == reason::SUCCESS
    ));

    // Session Taken Over is sent by the server; it is not a client cancellation.
    let mut new_cli = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    new_cli
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "shared-cid".into(),
            clean_start: true,
            keep_alive: 30,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "will/abrupt".into(),
                payload: Bytes::from_static(b"abrupt-gone"),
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
    assert!(matches!(
        new_cli.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(ack)) if ack.reason_code == reason::SUCCESS && !ack.session_present
    ));

    match old_cli.recv(Duration::from_secs(3)).await {
        Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::SESSION_TAKEN_OVER),
        other => panic!("expected DISCONNECT(SESSION_TAKEN_OVER) on old socket, got {other:?}"),
    }
    drop(old_cli);
    match watcher.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "will/takeover");
            assert_eq!(p.payload.as_ref(), b"taken-over");
            assert_eq!(p.qos, QoS::AtLeastOnce);
            watcher
                .send(&Packet::PubAck(AckPacket {
                    packet_id: p.packet_id.unwrap(),
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                }))
                .await;
        }
        other => panic!("expected displaced Will PUBLISH, got {other:?}"),
    }

    // --- B. Abrupt disconnect fires active Will ---
    drop(new_cli);
    match watcher.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "will/abrupt");
            assert_eq!(p.payload.as_ref(), b"abrupt-gone");
        }
        other => panic!("expected abrupt Will PUBLISH, got {other:?}"),
    }

    // --- C. Dead-broker orphan sweep fires orphaned Will ---
    let _orphan = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    let mut orphan = _orphan;
    orphan
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "orphan-client".into(),
            clean_start: true,
            keep_alive: 60,
            username: None,
            password: None,
            will: Some(WillMessage {
                topic: "will/crash".into(),
                payload: Bytes::from_static(b"broker-crashed"),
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
    assert!(matches!(
        orphan.recv(Duration::from_secs(3)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == 0
    ));
    let b1 = cluster.broker(0);
    let id = b1.armed_will("orphan-client").await;
    let b2_local = cluster.broker(1).ctx.registry.local().clone();
    // A spurious death notification cannot release a live incarnation.
    b1.mqtt
        .will_coordinator()
        .sweep_dead_broker(b2_local.broker_id, b2_local.incarnation_id)
        .await;
    assert_eq!(b1.armed_will("orphan-client").await, id);

    // Simulate a session left by a previous incarnation, without broadcasting
    // its death. Periodic owner reconciliation must discover the stale lease.
    let old_inc = b2_local.incarnation_id.wrapping_add(1).max(1);
    let ss = b1.mqtt.state_store().session_store();
    let (mut kv_root, kv_rev) = ss.get_root("orphan-client").await.unwrap().unwrap();
    kv_root.incarnation_id = old_inc;
    let new_rev = ss
        .write_once(
            uuid::Uuid::new_v4(),
            &[partition_client::Mutation::put(
                protocol_mqtt::session_store::root_key(ss.table(), "orphan-client"),
                kv_root.encode().unwrap(),
            )
            .when(partition_client::Condition::Revision(kv_rev))],
        )
        .await
        .unwrap();
    assert!(
        b1.mqtt
            .state_store()
            .index_store()
            .sync_session_index("orphan-client", &kv_root, new_rev)
            .await
            .unwrap()
    );
    match watcher.recv(Duration::from_secs(15)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "will/crash");
            assert_eq!(p.payload.as_ref(), b"broker-crashed");
        }
        other => panic!("expected broker-crash Will PUBLISH, got {other:?}"),
    }
    drop(orphan);
    b1.wait_will_removed("orphan-client", id).await;

    // --- D. Wildcard Retained (150 KiB multi-chunk + `$SYS` isolation) ---
    let mut ret_pub = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    ret_pub
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "ret-pub".into(),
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
    let _ = ret_pub.recv(Duration::from_secs(3)).await;

    let large_retained: Bytes = (0..150_000).map(|i| (i % 251) as u8).collect();
    for (topic, payload) in [
        ("ret/room-1/temp", Bytes::from_static(b"21C")),
        ("ret/room-2/temp", large_retained.clone()),
        ("$SYS/broker/version", Bytes::from_static(b"0.19")),
    ] {
        ret_pub
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: true,
                topic: topic.into(),
                packet_id: Some(1),
                payload,
                properties: PublishProperties::default(),
            }))
            .await;
        assert!(matches!(
            ret_pub.recv(Duration::from_secs(3)).await,
            Some(Packet::PubAck(_))
        ));
    }

    let mut ret_sub = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    ret_sub
        .send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "ret-sub".into(),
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
    let _ = ret_sub.recv(Duration::from_secs(3)).await;
    ret_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 2,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "ret/+/temp".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        ret_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    let mut got_ret = Vec::new();
    for _ in 0..2 {
        match ret_sub.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert!(p.retain);
                got_ret.push((p.topic, p.payload));
            }
            other => panic!("expected retained PUBLISH, got {other:?}"),
        }
    }
    assert!(got_ret.contains(&("ret/room-1/temp".into(), Bytes::from_static(b"21C"))));
    assert!(got_ret.contains(&("ret/room-2/temp".into(), large_retained)));

    // Subscribe to `#` on Broker 2 must NOT receive `$SYS/broker/version`!
    ret_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 3,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "#".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        ret_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    let mut hash_topics = Vec::new();
    while let Some(Packet::Publish(p)) = ret_sub.recv(Duration::from_millis(150)).await {
        hash_topics.push(p.topic);
    }
    assert!(
        !hash_topics.iter().any(|t| t.starts_with('$')),
        "root '#' must never deliver $SYS retained topics: {hash_topics:?}"
    );

    // --- E. QoS 2 failover deduplication across Broker 1 -> Broker 2 ---
    let q2_topic = cluster
        .broker(0)
        .ctx
        .catalog
        .get_or_auto_create_topic("qos2.dedup")
        .await
        .unwrap();
    let _ = cluster.broker(1).ctx.bindings.reload().await;

    let mut q2_a = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    q2_a.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "qos2-client".into(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 3600,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    }))
    .await;
    let _ = q2_a.recv(Duration::from_secs(3)).await;
    q2_a.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "qos2/dedup".into(),
        packet_id: Some(17),
        payload: Bytes::from_static(b"once-only"),
        properties: PublishProperties::default(),
    }))
    .await;
    assert!(matches!(
        q2_a.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(AckPacket { packet_id: 17, .. }))
    ));
    // Drop TCP before PUBREL, reconnect to Broker 2, resend PUBLISH(dup=true, pid=17) + PUBREL!
    drop(q2_a);
    let mut q2_b = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    q2_b.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "qos2-client".into(),
        clean_start: false,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 3600,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    }))
    .await;
    let _ = q2_b.recv(Duration::from_secs(3)).await;
    q2_b.send(&Packet::Publish(PublishPacket {
        dup: true,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "qos2/dedup".into(),
        packet_id: Some(17),
        payload: Bytes::from_static(b"once-only"),
        properties: PublishProperties::default(),
    }))
    .await;
    assert!(matches!(
        q2_b.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(AckPacket { packet_id: 17, .. }))
    ));
    q2_b.send(&Packet::PubRel(AckPacket {
        packet_id: 17,
        reason_code: 0,
        reason_string: None,
    }))
    .await;
    assert!(matches!(
        q2_b.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(AckPacket { packet_id: 17, .. }))
    ));

    // Verify LakeStream partition has EXACTLY 1 record (`hwm == 1`).
    let sid = q2_topic.stream_id_for_partition(0).unwrap();
    let (_, hwm) = cluster
        .broker(0)
        .ctx
        .log_manager
        .partition_bounds(sid)
        .await
        .unwrap();
    assert_eq!(hwm, 1, "QoS 2 failover retry must not duplicate record");

    // --- F. Shared subscription (`$share/pool/jobs/+`) across Broker 1 and Broker 2 ---
    let mut w1 = RawMqttClient::connect_tcp(b1_mqtt, ProtocolVersion::V5).await;
    let mut w2 = RawMqttClient::connect_tcp(b2_mqtt, ProtocolVersion::V5).await;
    for (w, cid) in [(&mut w1, "worker-1"), (&mut w2, "worker-2")] {
        w.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: cid.into(),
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
        let _ = w.recv(Duration::from_secs(3)).await;
        w.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "$share/pool/jobs/+".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let _ = w.recv(Duration::from_secs(3)).await;
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    for i in 0..20 {
        ret_pub
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "jobs/encode".into(),
                packet_id: None,
                payload: Bytes::from(format!("job-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
    }

    let mut c1_cnt = 0usize;
    let mut c2_cnt = 0usize;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while c1_cnt + c2_cnt < 20 && tokio::time::Instant::now() < deadline {
        tokio::select! {
            Some(Packet::Publish(_)) = w1.recv(Duration::from_millis(50)) => c1_cnt += 1,
            Some(Packet::Publish(_)) = w2.recv(Duration::from_millis(50)) => c2_cnt += 1,
        }
    }
    assert_eq!(
        c1_cnt + c2_cnt,
        20,
        "shared sub must deliver every job once"
    );
    assert!(
        c1_cnt > 0 && c2_cnt > 0,
        "both brokers must receive shared jobs (got {c1_cnt}/{c2_cnt})"
    );

    cluster.stop().await;
}
