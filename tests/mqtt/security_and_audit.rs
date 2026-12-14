//! Cross-protocol AuthN, AuthZ, and Audit integration tests verifying `broker-core::security`
//! across `protocol-kafka` (`tower` middleware) and `protocol-mqtt` (`SessionActor` boundaries).

use std::sync::Arc;
use std::time::Duration;

use broker_core::security::{
    AclOperation, AclResource, AclRule, AllowAllAuthorizer, AuditOutcome, MemoryAuditSink,
    ProtocolKind, SecurityServices, StaticAclAuthorizer, StaticUserAuthenticator,
};
use bytes::Bytes;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, FetchRequest, FetchResponse, ProduceRequest,
    ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use protocol_kafka::error_codes;
use protocol_mqtt::codec::{
    ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubscribeFilter,
    SubscribePacket, reason,
};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, RawMqttClient, UnifiedTestCluster, encode_kafka_batch};

fn connect_v5_creds(client_id: &str, username: Option<&str>, password: Option<&[u8]>) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start: true,
        keep_alive: 30,
        username: username.map(str::to_string),
        password: password.map(Bytes::copy_from_slice),
        will: None,
        session_expiry_interval: 0,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    })
}

/// Verifies `StaticUserAuthenticator` at MQTT `CONNECT`:
/// - Valid credentials succeed and obtain a live session.
/// - Invalid credentials and disallowed anonymous connections receive `0x87 NOT_AUTHORIZED`
///   BEFORE kicking the existing live session, and emit `AuditOutcome::Denied` audit events.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_static_user_auth_allows_valid_and_preserves_live_session_on_bad_creds() {
    let audit = Arc::new(MemoryAuditSink::new());
    let authn =
        Arc::new(StaticUserAuthenticator::new(false).with_user("device-a", b"good-token".to_vec()));
    let security = SecurityServices::new(authn, Arc::new(AllowAllAuthorizer), audit.clone());
    let cluster = UnifiedTestCluster::start_with_security(1, vec![100, 10], security).await;

    let mqtt_addr = cluster.broker(0).mqtt.addr();

    // 1. Valid credentials connect cleanly.
    let mut good = RawMqttClient::connect_tcp(mqtt_addr, ProtocolVersion::V5).await;
    good.send(&connect_v5_creds(
        "dev-1",
        Some("device-a"),
        Some(b"good-token"),
    ))
    .await;
    match good.recv(Duration::from_secs(5)).await {
        Some(Packet::ConnAck(ack)) => assert_eq!(ack.reason_code, reason::SUCCESS),
        other => panic!("expected CONNACK success, got {other:?}"),
    }

    // 2. Bad password with SAME client_id must be rejected with NOT_AUTHORIZED without kicking `good`.
    let mut bad = RawMqttClient::connect_tcp(mqtt_addr, ProtocolVersion::V5).await;
    bad.send(&connect_v5_creds(
        "dev-1",
        Some("device-a"),
        Some(b"wrong-token"),
    ))
    .await;
    match bad.recv(Duration::from_secs(5)).await {
        Some(Packet::ConnAck(ack)) => assert_eq!(ack.reason_code, reason::NOT_AUTHORIZED),
        other => panic!("expected CONNACK NOT_AUTHORIZED, got {other:?}"),
    }

    // 3. Anonymous connect is also rejected when allow_anonymous = false.
    let mut anon = RawMqttClient::connect_tcp(mqtt_addr, ProtocolVersion::V5).await;
    anon.send(&connect_v5_creds("dev-2", None, None)).await;
    match anon.recv(Duration::from_secs(5)).await {
        Some(Packet::ConnAck(ack)) => assert_eq!(ack.reason_code, reason::NOT_AUTHORIZED),
        other => panic!("expected CONNACK NOT_AUTHORIZED for anonymous, got {other:?}"),
    }

    // 4. Original authenticated session must still be alive (PINGREQ -> PINGRESP).
    good.send(&Packet::PingReq).await;
    assert!(matches!(
        good.recv(Duration::from_secs(3)).await,
        Some(Packet::PingResp)
    ));

    // 5. Audit sink recorded both CONNECT denials.
    let denials: Vec<_> = audit
        .snapshot()
        .into_iter()
        .filter(|e| {
            e.protocol == ProtocolKind::Mqtt
                && e.action == "CONNECT"
                && e.outcome == AuditOutcome::Denied
        })
        .collect();
    assert_eq!(denials.len(), 2);

    cluster.stop().await;
}

/// Verifies unified cross-protocol ACL enforcement (`StaticAclAuthorizer`) and `AuditSink`
/// across both `protocol-kafka` (`tower` `AuthzLayer` + `AuditLayer`) and `protocol-mqtt`:
/// - One ACL denying `Write` / `Read` on `home/room/23` blocks BOTH MQTT `PUBLISH`/`SUBSCRIBE`
///   and Kafka `Produce`/`Fetch` on `home.room.23`.
/// - Multi-topic Kafka `Produce` & `Fetch` return `TOPIC_AUTHORIZATION_FAILED (29)` for the
///   denied topic while succeeding on `home.room.24` in the exact same request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cross_protocol_acl_and_partial_kafka_authz_with_audit_events() {
    let audit = Arc::new(MemoryAuditSink::new());
    let authn =
        Arc::new(StaticUserAuthenticator::new(true).with_user("sensor-1", b"tok-1".to_vec()));
    let authz = Arc::new(StaticAclAuthorizer::new(
        true,
        vec![
            AclRule::deny(
                None::<String>,
                AclOperation::Write,
                AclResource::mqtt_topic("home/room/23"),
            ),
            AclRule::deny(
                None::<String>,
                AclOperation::Read,
                AclResource::mqtt_topic("home/room/23"),
            ),
        ],
    ));
    let security = SecurityServices::new(authn, authz, audit.clone());
    let cluster = UnifiedTestCluster::start_with_security(1, vec![100, 10], security).await;

    let mut kafka = RawKafkaClient::connect(cluster.broker(0).kafka.addr()).await;

    // 1. Create both Kafka topics (`CreateTopics` is allowed & audited as an admin mutation).
    let create_req = CreateTopicsRequest::default()
        .with_timeout_ms(5_000)
        .with_topics(vec![
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("home.room.23")))
                .with_num_partitions(1)
                .with_replication_factor(2),
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("home.room.24")))
                .with_num_partitions(1)
                .with_replication_factor(2),
        ]);
    let create_resp: CreateTopicsResponse = kafka.call(ApiKey::CreateTopics, 5, &create_req).await;
    assert!(create_resp.topics.iter().all(|t| t.error_code == 0));

    // 2. Kafka multi-topic Produce: `home.room.23` denied (29), `home.room.24` succeeds (offset 0).
    let batch = encode_kafka_batch(&[(1_700_000_000_000, "k", "hello-24")], Compression::None);
    let prod_req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("home.room.23")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch.clone())),
                ]),
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("home.room.24")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch)),
                ]),
        ]);
    let prod_resp: ProduceResponse = kafka.call(ApiKey::Produce, 9, &prod_req).await;
    assert_eq!(prod_resp.responses.len(), 2);
    assert_eq!(prod_resp.responses[0].name.0.as_str(), "home.room.23");
    assert_eq!(
        prod_resp.responses[0].partition_responses[0].error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );
    assert_eq!(prod_resp.responses[1].name.0.as_str(), "home.room.24");
    assert_eq!(prod_resp.responses[1].partition_responses[0].error_code, 0);
    assert_eq!(prod_resp.responses[1].partition_responses[0].base_offset, 0);

    // 3. Kafka multi-topic Fetch: `home.room.24` returns record, `home.room.23` returns 29.
    let fetch_req = FetchRequest::default()
        .with_max_wait_ms(200)
        .with_min_bytes(1)
        .with_max_bytes(1024 * 1024)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("home.room.24")))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1024 * 1024),
                ]),
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("home.room.23")))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1024 * 1024),
                ]),
        ]);
    let fetch_resp: FetchResponse = kafka.call(ApiKey::Fetch, 12, &fetch_req).await;
    assert_eq!(fetch_resp.responses.len(), 2);
    assert_eq!(fetch_resp.responses[0].partitions[0].error_code, 0);
    assert!(
        fetch_resp.responses[0].partitions[0]
            .records
            .as_ref()
            .is_some_and(|r| !r.is_empty())
    );
    assert_eq!(
        fetch_resp.responses[1].partitions[0].error_code,
        error_codes::TOPIC_AUTHORIZATION_FAILED
    );

    // 4. MQTT v5 PUBLISH & SUBSCRIBE hit the exact same ACL rule (`home/room/23` denied, `home/room/24` allowed).
    let mut mqtt =
        RawMqttClient::connect_tcp(cluster.broker(0).mqtt.addr(), ProtocolVersion::V5).await;
    mqtt.send(&connect_v5_creds(
        "mqtt-acl-1",
        Some("sensor-1"),
        Some(b"tok-1"),
    ))
    .await;
    assert!(matches!(
        mqtt.recv(Duration::from_secs(5)).await,
        Some(Packet::ConnAck(a)) if a.reason_code == reason::SUCCESS
    ));

    // Denied QoS 1 PUBLISH -> PUBACK(0x87 NOT_AUTHORIZED).
    mqtt.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "home/room/23".into(),
        packet_id: Some(1),
        payload: Bytes::from_static(b"blocked"),
        properties: PublishProperties::default(),
    }))
    .await;
    match mqtt.recv(Duration::from_secs(5)).await {
        Some(Packet::PubAck(ack)) => {
            assert_eq!(ack.packet_id, 1);
            assert_eq!(ack.reason_code, reason::NOT_AUTHORIZED);
        }
        other => panic!("expected PUBACK NOT_AUTHORIZED, got {other:?}"),
    }

    // Allowed QoS 1 PUBLISH -> PUBACK(0x00 SUCCESS).
    mqtt.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "home/room/24".into(),
        packet_id: Some(2),
        payload: Bytes::from_static(b"allowed"),
        properties: PublishProperties::default(),
    }))
    .await;
    match mqtt.recv(Duration::from_secs(5)).await {
        Some(Packet::PubAck(ack)) => {
            assert_eq!(ack.packet_id, 2);
            assert_eq!(ack.reason_code, reason::SUCCESS);
        }
        other => panic!("expected PUBACK SUCCESS, got {other:?}"),
    }

    // Mixed SUBSCRIBE: `home/room/23` -> 0x87, `home/room/24` -> QoS 1 granted.
    mqtt.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 3,
        subscription_identifier: None,
        filters: vec![
            SubscribeFilter {
                filter: "home/room/23".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
            SubscribeFilter {
                filter: "home/room/24".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            },
        ],
    }))
    .await;
    match mqtt.recv(Duration::from_secs(5)).await {
        Some(Packet::SubAck(ack)) => {
            assert_eq!(ack.reason_codes, vec![reason::NOT_AUTHORIZED, 0x01]);
        }
        other => panic!("expected SUBACK, got {other:?}"),
    }

    // 5. Verify unified audit trail across both Kafka and MQTT.
    let events = audit.snapshot();
    assert!(
        events.iter().any(|e| e.protocol == ProtocolKind::Kafka
            && e.action == "CreateTopics"
            && e.outcome == AuditOutcome::Allowed),
        "expected Kafka CreateTopics audit event: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.protocol == ProtocolKind::Kafka
            && e.action == "Produce"
            && e.outcome == AuditOutcome::Denied
            && e.error_code == error_codes::TOPIC_AUTHORIZATION_FAILED),
        "expected Kafka Produce denial audit event: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.protocol == ProtocolKind::Kafka
            && e.action == "Fetch"
            && e.outcome == AuditOutcome::Denied
            && e.error_code == error_codes::TOPIC_AUTHORIZATION_FAILED),
        "expected Kafka Fetch denial audit event: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.protocol == ProtocolKind::Mqtt
            && e.action == "PUBLISH"
            && e.outcome == AuditOutcome::Denied
            && e.principal.name == "sensor-1"),
        "expected MQTT PUBLISH denial audit event: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.protocol == ProtocolKind::Mqtt
            && e.action == "SUBSCRIBE"
            && e.outcome == AuditOutcome::Denied
            && e.principal.name == "sensor-1"),
        "expected MQTT SUBSCRIBE denial audit event: {events:?}"
    );

    cluster.stop().await;
}
