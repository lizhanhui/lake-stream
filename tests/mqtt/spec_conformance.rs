//! Comprehensive OASIS MQTT v3.1.1 & v5.0 specification conformance integration tests.
//!
//! Covers normative error handling, flow control (`Receive Maximum`, `Maximum Packet Size`),
//! `PUBREC >= 0x80`, Will `Message Expiry Interval` at publish time, Persistent Session inflight
//! v5 property preservation, offline `no_local` replay, SCRAM-SHA-256 Enhanced Auth & re-auth
//! (`AUTH` §4.12), outbound Topic Aliases, capability/policy controls, Server Redirection,
//! `$share` cluster hydration, `$SYS/broker/*` telemetry, TLS/mTLS, and WebSockets (`ws`/`wss`).

use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::digest;
use base64::Engine;
use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::security::{
    AclOperation, AclResource, AclRule, AllowAllAuthorizer, AllowAnonymousAuthenticator,
    NoopAuditSink, ScramSha256Authenticator, SecurityServices, StaticAclAuthorizer,
};
use bytes::{BufMut, Bytes, BytesMut};
use common::types::StorageClass;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    AckPacket, AuthPacket, ConnectPacket, DisconnectPacket, MqttFrameReader, Packet,
    ProtocolVersion, PublishPacket, PublishProperties, QoS, SubscribeFilter, SubscribePacket,
    WillMessage, encode::encode_packet, reason, write_packet,
};
use protocol_mqtt::server::MqttExtraListeners;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::helpers::{RawMqttClient, UnifiedTestCluster, test_will};

fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        session_expiry_interval: expiry,
        ..Default::default()
    })
}

fn scram_client_final(
    password: &[u8],
    client_first_bare: &str,
    server_first: &str,
) -> (String, String) {
    let mut nonce = "";
    let mut salt_b64 = "";
    let mut iter: u32 = 4096;
    for part in server_first.split(',') {
        if let Some(r) = part.strip_prefix("r=") {
            nonce = r;
        } else if let Some(s) = part.strip_prefix("s=") {
            salt_b64 = s;
        } else if let Some(i) = part.strip_prefix("i=") {
            iter = i.parse().unwrap();
        }
    }
    let salt = base64::engine::general_purpose::STANDARD
        .decode(salt_b64)
        .unwrap();
    let without_proof = format!("c=biws,r={nonce}");
    let auth_msg = format!("{client_first_bare},{server_first},{without_proof}");
    let salted = ScramSha256Authenticator::pbkdf2_hmac_sha256(password, &salt, iter);
    let client_key = ScramSha256Authenticator::hmac_sha256(&salted, b"Client Key");
    let stored_key: [u8; 32] = digest::digest(&digest::SHA256, &client_key)
        .as_ref()
        .try_into()
        .unwrap();
    let client_sig = ScramSha256Authenticator::hmac_sha256(&stored_key, auth_msg.as_bytes());
    let mut proof = [0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_sig[i];
    }
    let server_key = ScramSha256Authenticator::hmac_sha256(&salted, b"Server Key");
    let server_sig = ScramSha256Authenticator::hmac_sha256(&server_key, auth_msg.as_bytes());
    let expected_v = format!(
        "v={}",
        base64::engine::general_purpose::STANDARD.encode(server_sig)
    );
    let client_final = format!(
        "{without_proof},p={}",
        base64::engine::general_purpose::STANDARD.encode(proof)
    );
    (client_final, expected_v)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn rejected_wills_do_not_displace_owner_or_leave_staged_data() {
    let security = SecurityServices::new(
        Arc::new(AllowAnonymousAuthenticator::new(true)),
        Arc::new(StaticAclAuthorizer::new(
            true,
            vec![AclRule::deny(
                None::<String>,
                AclOperation::Write,
                AclResource::mqtt_topic("will/denied"),
            )],
        )),
        Arc::new(NoopAuditSink),
    );
    let cluster = UnifiedTestCluster::start_with_security(2, vec![100, 10], security).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);
    let client_id = "will-rejection";
    let mut owner = RawMqttClient::connect_will(
        b1.mqtt_addr(),
        client_id,
        test_will("will/allowed", b"original"),
    )
    .await;
    let id = b1.armed_will(client_id).await;
    // A valid MQTT packet below the configured 16 MiB packet limit can still
    // exceed the partition WAL budget when the properties are encoded.
    let oversized = WillMessage {
        retain: true,
        user_properties: vec![("large".into(), "x".repeat(60_000)); 18],
        ..test_will("will/allowed", b"rejected")
    };
    for (version, will, expected) in [
        (
            ProtocolVersion::V311,
            test_will("will/denied", b"bad"),
            0x05,
        ),
        (
            ProtocolVersion::V5,
            test_will("will/denied", b"bad"),
            reason::NOT_AUTHORIZED,
        ),
        (ProtocolVersion::V5, oversized, reason::PACKET_TOO_LARGE),
    ] {
        let mut candidate = RawMqttClient::connect_tcp(b2.mqtt_addr(), version).await;
        candidate
            .send(&Packet::Connect(ConnectPacket {
                version,
                client_id: client_id.into(),
                will: Some(will),
                ..Default::default()
            }))
            .await;
        match candidate.recv(Duration::from_secs(5)).await {
            Some(Packet::ConnAck(ack)) => assert_eq!(ack.reason_code, expected),
            other => panic!("expected CONNECT rejection {expected:#x}, got {other:?}"),
        }
        owner.send(&Packet::PingReq).await;
        assert!(matches!(
            owner.recv(Duration::from_secs(3)).await,
            Some(Packet::PingResp)
        ));
        assert_eq!(b2.armed_will(client_id).await, id);
    }
    owner.send(&Packet::Disconnect(Default::default())).await;
    b2.wait_will_removed(client_id, id).await;
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM broker_mqtt_will_work")
        .fetch_one(b1.ctx.store.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
    let remaining = b1
        .ctx
        .kv
        .as_ref()
        .unwrap()
        .scan(
            partition_api::Query {
                table: partition_api::TableId(b1.ctx.config.mqtt_retained_table_id),
                scan: partition_api::Scan::Rows {
                    partition: partition_api::PartitionKey::new(
                        protocol_mqtt::will_store::NS_WILL,
                        client_id,
                    ),
                    prefix: Bytes::new(),
                },
            },
            Default::default(),
            None,
        )
        .await
        .unwrap();
    assert!(remaining.rows.is_empty() && remaining.next.is_none());
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn v311_and_v5_normative_errors_flow_control_will_expiry_inflight_and_nolocal() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    // 1. [MQTT-3.1.2-2]: Unsupported protocol version 3 -> server sends CONNACK(0x01) before close.
    {
        let mut s = TcpStream::connect(b1.mqtt_addr()).await.unwrap();
        let bad_ver_connect = [
            0x10u8, 0x0E, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x03, // level 3 (unsupported)
            0x02, 0x00, 0x1E, 0x00, 0x02, b'c', b'1',
        ];
        s.write_all(&bad_ver_connect).await.unwrap();
        let mut resp = [0u8; 4];
        s.read_exact(&mut resp).await.unwrap();
        assert_eq!(resp, [0x20, 0x02, 0x00, 0x01]);
    }

    // 2. [MQTT-3.3.4-6]: Client PUBLISH containing Subscription Identifier -> DISCONNECT(0x82).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&connect_v5("bad-subid-pub", true, 0)).await;
        assert!(matches!(
            c.recv(Duration::from_secs(3)).await,
            Some(Packet::ConnAck(_))
        ));
        c.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "a/b".into(),
            packet_id: None,
            payload: Bytes::from_static(b"x"),
            properties: PublishProperties {
                subscription_identifiers: vec![1],
                ..Default::default()
            },
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::PROTOCOL_ERROR),
            other => panic!("expected DISCONNECT(0x82), got {other:?}"),
        }
    }

    // 3. [MQTT-3.3.2-9]: Inbound Topic Alias > topic_alias_maximum (64) -> DISCONNECT(0x94).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&connect_v5("bad-alias-pub", true, 0)).await;
        assert!(matches!(
            c.recv(Duration::from_secs(3)).await,
            Some(Packet::ConnAck(_))
        ));
        c.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "a/b".into(),
            packet_id: None,
            payload: Bytes::from_static(b"x"),
            properties: PublishProperties {
                topic_alias: Some(65),
                ..Default::default()
            },
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::TOPIC_ALIAS_INVALID),
            other => panic!("expected DISCONNECT(0x94), got {other:?}"),
        }
    }

    // 4. [MQTT-3.8.3-4]: No Local = 1 on Shared Subscription -> DISCONNECT(0x82).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&connect_v5("bad-share-nolocal", true, 0)).await;
        assert!(matches!(
            c.recv(Duration::from_secs(3)).await,
            Some(Packet::ConnAck(_))
        ));
        c.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "$share/g/t/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::PROTOCOL_ERROR),
            other => panic!("expected DISCONNECT(0x82), got {other:?}"),
        }
    }

    // 5. [MQTT-3.1.0-2]: Second CONNECT on active connection -> DISCONNECT(0x82).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&connect_v5("second-connect", true, 0)).await;
        assert!(matches!(
            c.recv(Duration::from_secs(3)).await,
            Some(Packet::ConnAck(_))
        ));
        c.send(&connect_v5("second-connect", true, 0)).await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::PROTOCOL_ERROR),
            other => panic!("expected DISCONNECT(0x82) on second CONNECT, got {other:?}"),
        }
    }

    // 6. §3.14.2.2.2: DISCONNECT setting non-zero session expiry after CONNECT set 0 -> DISCONNECT(0x82) + Will fires!
    let mut observer = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    observer.send(&connect_v5("spec-obs", true, 0)).await;
    let _ = observer.recv(Duration::from_secs(3)).await;
    observer
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "spec/will/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        observer.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "disc-proto-err".into(),
            clean_start: true,
            session_expiry_interval: 0,
            will: Some(WillMessage {
                topic: "spec/will/proto".into(),
                payload: Bytes::from_static(b"preserved-will"),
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
            ..Default::default()
        }))
        .await;
        let _ = c.recv(Duration::from_secs(3)).await;
        c.send(&Packet::Disconnect(DisconnectPacket {
            reason_code: reason::NORMAL_DISCONNECTION,
            session_expiry_interval: Some(60),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) => assert_eq!(d.reason_code, reason::PROTOCOL_ERROR),
            other => panic!("expected DISCONNECT(0x82), got {other:?}"),
        }
        match observer.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "spec/will/proto");
                assert_eq!(p.payload.as_ref(), b"preserved-will");
            }
            other => panic!("expected Will after invalid DISCONNECT, got {other:?}"),
        }
    }

    // 7. §3.1.3.2.4: Will Message Expiry Interval measured from Will publish time, NOT CONNECT time!
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "will-exp-pubtime".into(),
            clean_start: true,
            session_expiry_interval: 0,
            will: Some(WillMessage {
                topic: "spec/will/exp".into(),
                payload: Bytes::from_static(b"still-fresh"),
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 0,
                message_expiry_interval_secs: Some(1), // 1s lifetime
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            ..Default::default()
        }))
        .await;
        let _ = c.recv(Duration::from_secs(3)).await;
        // Stay connected LONGER than the 1s Will expiry interval, then drop abruptly!
        tokio::time::sleep(Duration::from_millis(1200)).await;
        drop(c);
        match observer.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "spec/will/exp");
                assert_eq!(p.payload.as_ref(), b"still-fresh");
                assert!(p.properties.message_expiry_interval.is_some());
            }
            other => panic!("Will must not expire before publish time, got {other:?}"),
        }
    }

    // 8. 0x10 NO_MATCHING_SUBSCRIBERS + 0x91 PACKET_IDENTIFIER_IN_USE on QoS 2 dup=0.
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&connect_v5("nomatch-q2", true, 0)).await;
        let _ = c.recv(Duration::from_secs(3)).await;
        c.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "nobody/listens/here".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(b"echo"),
            properties: PublishProperties::default(),
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::PubAck(a)) => assert_eq!(a.reason_code, reason::NO_MATCHING_SUBSCRIBERS),
            other => panic!("expected PubAck(0x10), got {other:?}"),
        }
        // QoS 2 first publish -> 0x10; duplicate with dup=0 before PUBREL -> 0x91!
        let q2_pkt = Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "nobody/listens/q2".into(),
            packet_id: Some(77),
            payload: Bytes::from_static(b"once"),
            properties: PublishProperties::default(),
        });
        c.send(&q2_pkt).await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::NO_MATCHING_SUBSCRIBERS),
            other => panic!("expected PubRec(0x10), got {other:?}"),
        }
        c.send(&q2_pkt).await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::PubRec(a)) => assert_eq!(a.reason_code, reason::PACKET_IDENTIFIER_IN_USE),
            other => panic!("expected PubRec(0x91), got {other:?}"),
        }
    }

    // 9. [MQTT-3.1.2-24..25] Outbound Maximum Packet Size discards oversized PUBLISH & delivers next,
    //    AND PUBREC >= 0x80 releases Receive Maximum quota without sending PUBREL!
    {
        let mut sub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        sub.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "max-pkt-and-pubrec".into(),
            clean_start: true,
            receive_maximum: Some(1),
            maximum_packet_size: Some(48),
            ..Default::default()
        }))
        .await;
        let _ = sub.recv(Duration::from_secs(3)).await;
        sub.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "sized/#".into(),
                max_qos: QoS::ExactlyOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let _ = sub.recv(Duration::from_secs(3)).await;

        let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        pub_c.send(&connect_v5("sized-pub", true, 0)).await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;

        // First publish is 120 bytes (> 48 max_packet_size) -> MUST be discarded!
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "sized/big".into(),
                packet_id: Some(1),
                payload: Bytes::from(vec![b'X'; 120]),
                properties: PublishProperties::default(),
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;

        // Second publish is small QoS 2 -> arrives; sub rejects with PUBREC(0x80) -> NO PUBREL, quota freed!
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "sized/ok1".into(),
                packet_id: Some(2),
                payload: Bytes::from_static(b"m1"),
                properties: PublishProperties::default(),
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;
        pub_c
            .send(&Packet::PubRel(AckPacket {
                packet_id: 2,
                ..Default::default()
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;

        let pid1 = match sub.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "sized/ok1");
                assert_eq!(p.payload.as_ref(), b"m1");
                p.packet_id.unwrap()
            }
            other => panic!("expected small sized/ok1 after oversized discard, got {other:?}"),
        };
        // Reject with PUBREC(0x80 Unspecified error): broker MUST NOT send PUBREL and MUST free quota!
        sub.send(&Packet::PubRec(AckPacket {
            packet_id: pid1,
            reason_code: reason::UNSPECIFIED_ERROR,
            reason_string: None,
        }))
        .await;

        // Third publish arrives immediately (proving receive_maximum=1 quota was freed & no PUBREL sent!)
        pub_c
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "sized/ok2".into(),
                packet_id: Some(3),
                payload: Bytes::from_static(b"m2"),
                properties: PublishProperties::default(),
            }))
            .await;
        let _ = pub_c.recv(Duration::from_secs(3)).await;
        match sub.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "sized/ok2");
                assert_eq!(p.payload.as_ref(), b"m2");
            }
            other => panic!("expected sized/ok2 (not PUBREL!), got {other:?}"),
        }
    }

    // 10. Persistent session inflight retransmission preserves MQTT 5.0 PublishProperties + sub_id,
    //     AND offline replay honors no_local = true ([MQTT-3.8.3-3]).
    {
        let mut s1 = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        s1.send(&connect_v5("inflight-props-cli", false, 3600))
            .await;
        let _ = s1.recv(Duration::from_secs(3)).await;
        s1.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: Some(77),
            filters: vec![SubscribeFilter {
                filter: "props/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: true,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let _ = s1.recv(Duration::from_secs(3)).await;

        let mut p_other = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        p_other.send(&connect_v5("props-other", true, 0)).await;
        let _ = p_other.recv(Duration::from_secs(3)).await;
        p_other
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtLeastOnce,
                retain: false,
                topic: "props/req".into(),
                packet_id: Some(1),
                payload: Bytes::from_static(b"payload"),
                properties: PublishProperties {
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(120),
                    response_topic: Some("reply/here".into()),
                    correlation_data: Some(Bytes::from_static(b"corr-9")),
                    content_type: Some("text/plain".into()),
                    user_properties: vec![("k1".into(), "v1".into())],
                    ..Default::default()
                },
            }))
            .await;
        let _ = p_other.recv(Duration::from_secs(3)).await;

        // Receive first delivery on s1, do NOT send PUBACK, drop connection abruptly!
        let _ = s1.recv(Duration::from_secs(3)).await;
        drop(s1);
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Reconnect on Broker 2 -> retransmitted DUP=1 PUBLISH MUST preserve all v5 properties!
        let mut s2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
        s2.send(&connect_v5("inflight-props-cli", false, 3600))
            .await;
        match s2.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => assert!(ca.session_present),
            other => panic!("expected session_present=true ConnAck, got {other:?}"),
        }
        match s2.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert!(p.dup);
                assert_eq!(p.topic, "props/req");
                assert_eq!(p.properties.payload_format_indicator, Some(1));
                assert_eq!(p.properties.response_topic.as_deref(), Some("reply/here"));
                assert_eq!(
                    p.properties.correlation_data.as_deref(),
                    Some(b"corr-9".as_slice())
                );
                assert_eq!(p.properties.content_type.as_deref(), Some("text/plain"));
                assert_eq!(
                    p.properties.user_properties,
                    vec![("k1".to_string(), "v1".to_string())]
                );
                assert_eq!(p.properties.subscription_identifiers, vec![77]);
                assert!(p.properties.message_expiry_interval.is_some());
                s2.send(&Packet::PubAck(AckPacket {
                    packet_id: p.packet_id.unwrap(),
                    ..Default::default()
                }))
                .await;
            }
            other => panic!("expected retransmitted PUBLISH with v5 props, got {other:?}"),
        }
        // Now publish from `inflight-props-cli` itself, disconnect cleanly, reconnect -> no_local
        // MUST suppress offline replay of its own message!
        s2.send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "props/self".into(),
            packet_id: Some(99),
            payload: Bytes::from_static(b"mine"),
            properties: PublishProperties::default(),
        }))
        .await;
        let _ = s2.recv(Duration::from_secs(3)).await;
        s2.send(&Packet::Disconnect(DisconnectPacket::default()))
            .await;
        drop(s2);
        tokio::time::sleep(Duration::from_millis(80)).await;

        let mut s3 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
        s3.send(&connect_v5("inflight-props-cli", false, 3600))
            .await;
        let _ = s3.recv(Duration::from_secs(3)).await;
        assert!(
            s3.recv(Duration::from_millis(250)).await.is_none(),
            "no_local=true must suppress self-published message on offline replay"
        );
    }

    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn v5_enhanced_auth_scram_reauth_outbound_aliases_policy_redirection_sys_and_shared_hydration()
 {
    let scram = Arc::new(
        ScramSha256Authenticator::new()
            .with_iterations(64)
            .with_user("alice", b"s3cr3t".to_vec()),
    );
    let security = SecurityServices::with_enhanced_authenticator(
        Arc::new(AllowAnonymousAuthenticator::new(true)),
        scram,
        Arc::new(AllowAllAuthorizer),
        Arc::new(NoopAuditSink),
    );
    let cluster = UnifiedTestCluster::start_with_security(1, vec![100, 10], security).await;
    let b1 = cluster.broker(0);

    // 1. Unsupported Authentication Method -> CONNACK(0x8C BAD_AUTHENTICATION_METHOD).
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "bad-auth-method".into(),
            auth_method: Some("GSSAPI".into()),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.reason_code, reason::BAD_AUTHENTICATION_METHOD);
            }
            other => panic!("expected CONNACK(0x8C), got {other:?}"),
        }
    }

    // 2. Full SCRAM-SHA-256 Enhanced Auth + §4.12.1 Re-authentication + Outbound Topic Aliases!
    {
        let mut c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
        let client_first_bare = "n=alice,r=clientnonce123";
        let client_first = format!("n,,{client_first_bare}");
        c.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: "scram-alice".into(),
            topic_alias_maximum: 2,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(client_first.into_bytes())),
            ..Default::default()
        }))
        .await;

        let server_first = match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::CONTINUE_AUTHENTICATION);
                assert_eq!(a.auth_method.as_deref(), Some("SCRAM-SHA-256"));
                String::from_utf8(a.auth_data.unwrap().to_vec()).unwrap()
            }
            other => panic!("expected AUTH(0x18), got {other:?}"),
        };
        let (client_final, expected_v) =
            scram_client_final(b"s3cr3t", client_first_bare, &server_first);
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::CONTINUE_AUTHENTICATION,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(client_final.into_bytes())),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.reason_code, reason::SUCCESS);
                assert_eq!(ca.auth_method.as_deref(), Some("SCRAM-SHA-256"));
                assert_eq!(
                    ca.auth_data.as_deref(),
                    Some(expected_v.as_bytes()),
                    "server-final SCRAM signature must match"
                );
            }
            other => panic!("expected CONNACK(0x00), got {other:?}"),
        }

        // Re-authentication (§4.12.1) with AUTH(0x19).
        let re_bare = "n=alice,r=reauthnonce999";
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::RE_AUTHENTICATE,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(format!("n,,{re_bare}").into_bytes())),
            ..Default::default()
        }))
        .await;
        let re_server_first = match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::CONTINUE_AUTHENTICATION);
                String::from_utf8(a.auth_data.unwrap().to_vec()).unwrap()
            }
            other => panic!("expected re-auth AUTH(0x18), got {other:?}"),
        };
        let (re_final, re_expected_v) = scram_client_final(b"s3cr3t", re_bare, &re_server_first);
        c.send(&Packet::Auth(AuthPacket {
            reason_code: reason::CONTINUE_AUTHENTICATION,
            auth_method: Some("SCRAM-SHA-256".into()),
            auth_data: Some(Bytes::from(re_final.into_bytes())),
            ..Default::default()
        }))
        .await;
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Auth(a)) => {
                assert_eq!(a.reason_code, reason::SUCCESS);
                assert_eq!(a.auth_data.as_deref(), Some(re_expected_v.as_bytes()));
            }
            other => panic!("expected re-auth AUTH(0x00), got {other:?}"),
        }

        // Outbound Server-to-Client Topic Aliases (§3.3.2.3.4):
        c.send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "alias/#".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
        let _ = c.recv(Duration::from_secs(3)).await;

        for payload in [&b"first"[..], &b"second"[..]] {
            c.send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "alias/one".into(),
                packet_id: None,
                payload: Bytes::copy_from_slice(payload),
                properties: PublishProperties::default(),
            }))
            .await;
        }
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(p.topic, "alias/one");
                assert_eq!(p.properties.topic_alias, Some(1));
            }
            other => panic!("expected first aliased PUBLISH, got {other:?}"),
        }
        match c.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) => {
                assert_eq!(
                    p.topic, "",
                    "second delivery should omit topic name via alias"
                );
                assert_eq!(p.properties.topic_alias, Some(1));
            }
            other => panic!("expected second aliased PUBLISH, got {other:?}"),
        }
    }

    // 3. Policy/Capability Controls + Server Receive Maximum + $SYS telemetry + $share hydration:
    //    Subscribe `$share/pool/jobs/#` on b1 and flush to MySQL, then spin up a restricted Broker 2
    //    that hydrates `$share` from MySQL AND enforces policy caps + $SYS!
    let mut sh_sub = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    sh_sub.send(&connect_v5("share-worker-1", true, 0)).await;
    let _ = sh_sub.recv(Duration::from_secs(3)).await;
    sh_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "$share/pool/jobs/#".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    let _ = sh_sub.recv(Duration::from_secs(3)).await;
    b1.mqtt.local_subs().flush_route_deltas().await;

    // Spin up Broker 2 with strict policy caps + $SYS interval = 1s.
    let b2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b2_port = b2_listener.local_addr().unwrap().port();
    let b2_cfg = BrokerConfig {
        broker_id: 2,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: b2_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        heartbeat_interval_ms: 400,
        broker_ttl_ms: 2_500,
        default_replication_factor: 2,
        default_storage_class: StorageClass::Memory.as_u8(),
        mqtt_default_receive_maximum: 1,
        mqtt_server_keep_alive_secs: Some(45),
        mqtt_max_session_expiry_secs: Some(120),
        mqtt_max_qos: 1,
        mqtt_retain_available: false,
        partition: Some(cluster.client_partition_config()),
        mqtt_wildcard_sub_available: true,
        mqtt_sub_id_available: false,
        mqtt_shared_sub_available: false,
        mqtt_response_information: Some("reply/".into()),
        mqtt_validate_utf8_payload: true,
        mqtt_sys_topic_interval_secs: 1,
        ..Default::default()
    };
    let b2_ctx = BrokerContext::start(
        b2_cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: b2_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let b2_mqtt = MqttServer::start_with_context(b2_listener, b2_ctx.clone())
        .await
        .unwrap();

    // Retain availability does not opt a serving broker out of Will storage.
    let mut c = RawMqttClient::connect_will(
        b2_mqtt.addr(),
        "no-retain-will",
        test_will("policy/allowed", b"ok"),
    )
    .await;
    let id = b1.armed_will("no-retain-will").await;
    for (qos, retain, expected) in [
        (QoS::ExactlyOnce, false, reason::QOS_NOT_SUPPORTED),
        (QoS::AtLeastOnce, true, reason::RETAIN_NOT_SUPPORTED),
    ] {
        let mut denied = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
        denied
            .send(&Packet::Connect(ConnectPacket {
                client_id: "no-retain-will".into(),
                will: Some(WillMessage {
                    qos,
                    retain,
                    ..test_will("policy/denied", b"no")
                }),
                ..Default::default()
            }))
            .await;
        assert!(
            matches!(denied.recv(Duration::from_secs(3)).await, Some(Packet::ConnAck(a)) if a.reason_code == expected)
        );
        assert_eq!(b1.armed_will("no-retain-will").await, id);
    }
    c.send(&Packet::Disconnect(Default::default())).await;
    b1.wait_will_removed("no-retain-will", id).await;

    // Verify Broker 2 hydrated `$share/pool/jobs/#` from MySQL on startup!
    assert!(
        !b2_ctx
            .sub_router
            .match_shared_targets("jobs/task-1")
            .is_empty(),
        "newly started broker must hydrate $share weights from broker_shared_sub_route"
    );

    // Verify Broker 2 CONNACK policy caps, Response Info, capability rejections, UTF-8 check, & $SYS!
    let mut c2 = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
    c2.send(&Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "policy-client".into(),
        keep_alive: 120,
        session_expiry_interval: 9999,
        request_response_information: true,
        ..Default::default()
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.server_keep_alive, Some(45));
            assert_eq!(ca.session_expiry_interval, Some(120));
            assert_eq!(ca.maximum_qos, Some(1));
            assert_eq!(ca.response_information.as_deref(), Some("reply/"));
            assert!(!ca.retain_available);
            assert!(!ca.subscription_identifiers_available);
            assert!(!ca.shared_subscription_available);
        }
        other => panic!("expected policy CONNACK, got {other:?}"),
    }
    // Verify a client requesting a shorter Keep Alive (10s <= 45s cap) is NOT overridden upward.
    {
        let mut short_ka = RawMqttClient::connect_tcp(b2_mqtt.addr(), ProtocolVersion::V5).await;
        short_ka
            .send(&Packet::Connect(ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: "short-keepalive-client".into(),
                keep_alive: 10,
                ..Default::default()
            }))
            .await;
        match short_ka.recv(Duration::from_secs(3)).await {
            Some(Packet::ConnAck(ca)) => {
                assert_eq!(ca.server_keep_alive, None);
            }
            other => panic!("expected short-keepalive CONNACK, got {other:?}"),
        }
    }
    // Subscription Identifier rejected with 0xA1.
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 1,
        subscription_identifier: Some(5),
        filters: vec![SubscribeFilter {
            filter: "x/y".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::SubAck(sa)) => {
            assert_eq!(
                sa.reason_codes,
                vec![reason::SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED]
            );
        }
        other => panic!("expected SubAck(0xA1), got {other:?}"),
    }
    // Shared subscription rejected with 0x9E.
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 2,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "$share/g/x".into(),
            max_qos: QoS::AtLeastOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::SubAck(sa)) => {
            assert_eq!(
                sa.reason_codes,
                vec![reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED]
            );
        }
        other => panic!("expected SubAck(0x9E), got {other:?}"),
    }
    // Invalid UTF-8 payload with PFI=1 rejected with 0x99.
    c2.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "utf8/test".into(),
        packet_id: Some(3),
        payload: Bytes::from_static(&[0xFF, 0xFE]),
        properties: PublishProperties {
            payload_format_indicator: Some(1),
            ..Default::default()
        },
    }))
    .await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::PubAck(a)) => assert_eq!(a.reason_code, reason::PAYLOAD_FORMAT_INVALID),
        other => panic!("expected PubAck(0x99), got {other:?}"),
    }
    // Subscribe to $SYS/broker/# and receive periodic telemetry!
    c2.send(&Packet::Subscribe(SubscribePacket {
        packet_id: 4,
        subscription_identifier: None,
        filters: vec![SubscribeFilter {
            filter: "$SYS/broker/#".into(),
            max_qos: QoS::AtMostOnce,
            no_local: false,
            retain_as_published: false,
            retain_handling: 0,
        }],
    }))
    .await;
    let _ = c2.recv(Duration::from_secs(3)).await;
    match c2.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => assert!(p.topic.starts_with("$SYS/broker/")),
        other => panic!("expected $SYS/broker/* telemetry publish, got {other:?}"),
    }
    // PUBLISH QoS 2 when max_qos=1 -> DISCONNECT(0x9B) (drain any remaining queued $SYS publishes).
    c2.send(&Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::ExactlyOnce,
        retain: false,
        topic: "too/high".into(),
        packet_id: Some(5),
        payload: Bytes::from_static(b"q2"),
        properties: PublishProperties::default(),
    }))
    .await;
    loop {
        match c2.recv(Duration::from_secs(3)).await {
            Some(Packet::Publish(p)) if p.topic.starts_with("$SYS/broker/") => continue,
            Some(Packet::Disconnect(d)) => {
                assert_eq!(d.reason_code, reason::QOS_NOT_SUPPORTED);
                break;
            }
            other => panic!("expected DISCONNECT(0x9B), got {other:?}"),
        }
    }

    // 4. Server Redirection (`mqtt_server_reference` -> CONNACK 0x9C Use another server).
    let b3_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b3_port = b3_listener.local_addr().unwrap().port();
    let b3_cfg = BrokerConfig {
        broker_id: 3,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: b3_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        mqtt_server_reference: Some("broker-2.example.com:1883".into()),
        ..Default::default()
    };
    let b3_ctx = BrokerContext::start(
        b3_cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: b3_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let b3_mqtt = MqttServer::start_with_context(b3_listener, b3_ctx.clone())
        .await
        .unwrap();
    let mut redir_c = RawMqttClient::connect_tcp(b3_mqtt.addr(), ProtocolVersion::V5).await;
    redir_c.send(&connect_v5("redir-client", true, 0)).await;
    match redir_c.recv(Duration::from_secs(3)).await {
        Some(Packet::ConnAck(ca)) => {
            assert_eq!(ca.reason_code, reason::USE_ANOTHER_SERVER);
            assert_eq!(
                ca.server_reference.as_deref(),
                Some("broker-2.example.com:1883")
            );
        }
        other => panic!("expected redirect CONNACK(0x9C), got {other:?}"),
    }

    b3_mqtt.stop().await;
    b3_ctx.stop().await;
    // A serving node has no redirect exemption, even with retained disabled.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let no_kv = BrokerContext::start(
        BrokerConfig {
            broker_id: 4,
            mqtt_port: port,
            kafka_port: 0,
            health_port: 0,
            mesh_port: 0,
            mqtt_retain_available: false,
            stream_manager_addrs: vec![cluster.sm_addr.clone()],
            ..Default::default()
        },
        BoundBrokerPorts {
            mqtt_port: port,
            kafka_port: 0,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    assert!(
        MqttServer::start_with_context(listener, no_kv.clone())
            .await
            .is_err()
    );
    no_kv.stop().await;
    b2_mqtt.stop().await;
    b2_ctx.stop().await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mqtt_tls_mtls_websocket_and_wss_transports() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;

    // Generate ephemeral CA + server + client certificates in /tmp using openssl.
    let tmp_dir = std::env::temp_dir().join(format!("ls-mqtt-tls-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let ca_key = tmp_dir.join("ca.key");
    let ca_crt = tmp_dir.join("ca.crt");
    let srv_key = tmp_dir.join("server.key");
    let srv_csr = tmp_dir.join("server.csr");
    let srv_crt = tmp_dir.join("server.crt");
    let srv_ext = tmp_dir.join("server.ext");
    let cli_key = tmp_dir.join("client.key");
    let cli_csr = tmp_dir.join("client.csr");
    let cli_crt = tmp_dir.join("client.crt");

    let cli_ext = tmp_dir.join("client.ext");
    std::fs::write(
        &srv_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();
    std::fs::write(
        &cli_ext,
        "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature\nextendedKeyUsage=clientAuth\n",
    )
    .unwrap();

    let run_openssl = |args: &[&str]| {
        let out = std::process::Command::new("openssl")
            .args(args)
            .output()
            .expect("run openssl");
        assert!(
            out.status.success(),
            "openssl {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_openssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_crt.to_str().unwrap(),
        "-days",
        "1",
        "-subj",
        "/CN=LakeStreamTestCA",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        srv_key.to_str().unwrap(),
        "-out",
        srv_csr.to_str().unwrap(),
        "-subj",
        "/CN=localhost",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        srv_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        srv_crt.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        srv_ext.to_str().unwrap(),
    ]);
    run_openssl(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-keyout",
        cli_key.to_str().unwrap(),
        "-out",
        cli_csr.to_str().unwrap(),
        "-subj",
        "/CN=iot-device-7",
    ]);
    run_openssl(&[
        "x509",
        "-req",
        "-in",
        cli_csr.to_str().unwrap(),
        "-CA",
        ca_crt.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-out",
        cli_crt.to_str().unwrap(),
        "-days",
        "1",
        "-extfile",
        cli_ext.to_str().unwrap(),
    ]);

    // Verify BrokerConfig transport default logic:
    // WS defaults to port 80 disabled; WSS defaults to port 443 auto-enabled when certs set.
    let default_cfg = BrokerConfig::default();
    assert_eq!(default_cfg.mqtt_ws_port, 80);
    assert!(!default_cfg.mqtt_ws_active());
    assert_eq!(default_cfg.mqtt_wss_port, 443);
    assert!(!default_cfg.mqtt_wss_active());
    assert!(!default_cfg.mqtt_tls_active());

    let tcp_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ws_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wss_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tcp_port = tcp_l.local_addr().unwrap().port();
    let tls_port = tls_l.local_addr().unwrap().port();
    let ws_port = ws_l.local_addr().unwrap().port();
    let wss_port = wss_l.local_addr().unwrap().port();

    let cfg = BrokerConfig {
        broker_id: 2,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: tcp_port,
        mqtt_tls_port: tls_port,
        mqtt_tls_cert_path: Some(srv_crt.to_str().unwrap().to_string()),
        mqtt_tls_key_path: Some(srv_key.to_str().unwrap().to_string()),
        mqtt_tls_ca_path: Some(ca_crt.to_str().unwrap().to_string()),
        mqtt_tls_require_client_cert: true,
        mqtt_ws_enabled: true,
        mqtt_ws_port: ws_port,
        mqtt_wss_port: wss_port,
        mesh_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![cluster.sm_addr.clone()],
        partition: Some(cluster.client_partition_config()),
        ..Default::default()
    };
    assert!(cfg.mqtt_tls_active());
    assert!(cfg.mqtt_ws_active());
    assert!(cfg.mqtt_wss_active());

    let ctx = BrokerContext::start(
        cfg,
        BoundBrokerPorts {
            kafka_port: 0,
            mqtt_port: tcp_port,
            mesh_port: 0,
        },
    )
    .await
    .unwrap();
    let mqtt = MqttServer::start_with_listeners(
        tcp_l,
        MqttExtraListeners {
            tls: Some(tls_l),
            ws: Some(ws_l),
            wss: Some(wss_l),
        },
        ctx.clone(),
    )
    .await
    .unwrap();

    // Build rustls mTLS client connector.
    let mut roots = rustls::RootCertStore::empty();
    for c in CertificateDer::pem_file_iter(&ca_crt).unwrap() {
        roots.add(c.unwrap()).unwrap();
    }
    let client_certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cli_crt)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let client_key = PrivateKeyDer::from_pem_file(&cli_key).unwrap();
    let client_tls_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_client_auth_cert(client_certs, client_key)
    .unwrap();
    let tls_connector = tokio_rustls::TlsConnector::from(Arc::new(client_tls_cfg));

    // 1. mTLS (`mqtts://`) round-trip.
    {
        let tcp = TcpStream::connect(mqtt.tls_addr().unwrap()).await.unwrap();
        let mut tls = tls_connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        write_packet(
            &mut tls,
            ProtocolVersion::V5,
            &connect_v5("mtls-cli", true, 0),
        )
        .await
        .unwrap();
        let mut fr = MqttFrameReader::new(65536);
        let pkt = loop {
            if let Some(p) = fr.try_decode(Some(ProtocolVersion::V5)).unwrap() {
                break p;
            }
            assert!(fr.read_more(&mut tls).await.unwrap() > 0);
        };
        assert!(matches!(pkt, Packet::ConnAck(ca) if ca.reason_code == reason::SUCCESS));
        write_packet(&mut tls, ProtocolVersion::V5, &Packet::PingReq)
            .await
            .unwrap();
        let pong = loop {
            if let Some(p) = fr.try_decode(Some(ProtocolVersion::V5)).unwrap() {
                break p;
            }
            assert!(fr.read_more(&mut tls).await.unwrap() > 0);
        };
        assert_eq!(pong, Packet::PingResp);
    }

    // 2. WebSocket (`ws://`): reject missing `mqtt` subprotocol ([MQTT-6.0.0-3]).
    {
        let mut s = TcpStream::connect(mqtt.ws_addr().unwrap()).await.unwrap();
        s.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut buf = [0u8; 256];
        let n = s.read(&mut buf).await.unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        assert!(resp.starts_with("HTTP/1.1 400"), "got: {resp}");
    }

    // 3. WebSocket (`ws://`): valid handshake + split MQTT CONNECT across 2 binary frames
    //    ([MQTT-6.0.0-2], [MQTT-6.0.0-4]) + non-binary Text frame triggers close ([MQTT-6.0.0-1]).
    {
        let mut s = TcpStream::connect(mqtt.ws_addr().unwrap()).await.unwrap();
        s.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut hdr = Vec::new();
        let mut byte = [0u8; 1];
        while !hdr.ends_with(b"\r\n\r\n") {
            s.read_exact(&mut byte).await.unwrap();
            hdr.push(byte[0]);
        }
        let hdr_str = std::str::from_utf8(&hdr).unwrap();
        assert!(hdr_str.starts_with("HTTP/1.1 101"), "got: {hdr_str}");
        assert!(hdr_str.contains("Sec-WebSocket-Protocol: mqtt"));

        let mut connect_raw = BytesMut::new();
        encode_packet(
            ProtocolVersion::V5,
            &connect_v5("ws-split-cli", true, 0),
            &mut connect_raw,
        );
        let mid = connect_raw.len() / 2;
        // Send masked client binary frame #1 (first half of CONNECT) & frame #2 (second half).
        for chunk in [&connect_raw[..mid], &connect_raw[mid..]] {
            let mut ws_frame = BytesMut::new();
            ws_frame.put_u8(0x82); // FIN + Binary
            ws_frame.put_u8(0x80 | (chunk.len() as u8)); // MASKED
            let mask = [0x11, 0x22, 0x33, 0x44];
            ws_frame.extend_from_slice(&mask);
            for (i, &b) in chunk.iter().enumerate() {
                ws_frame.put_u8(b ^ mask[i & 3]);
            }
            s.write_all(&ws_frame).await.unwrap();
        }
        // Read server unmasked binary WebSocket frame carrying CONNACK!
        let mut fhdr = [0u8; 2];
        s.read_exact(&mut fhdr).await.unwrap();
        assert_eq!(fhdr[0], 0x82, "server MUST send MQTT over binary WS frame");
        let flen = (fhdr[1] & 0x7F) as usize;
        let mut fpayload = vec![0u8; flen];
        s.read_exact(&mut fpayload).await.unwrap();
        let mut fr = MqttFrameReader::new(65536);
        fr.try_decode(Some(ProtocolVersion::V5)).unwrap();
        let mut fr_check = MqttFrameReader::new(65536);
        let mut cursor = std::io::Cursor::new(fpayload);
        let _ = fr_check.read_more(&mut cursor).await.unwrap();
        assert!(matches!(
            fr_check.try_decode(Some(ProtocolVersion::V5)).unwrap(),
            Some(Packet::ConnAck(ca)) if ca.reason_code == reason::SUCCESS
        ));

        // Send a masked Text frame (opcode 0x01) -> server MUST close connection ([MQTT-6.0.0-1])!
        let text_frame = [
            0x81u8,
            0x82,
            0xAA,
            0xBB,
            0xCC,
            0xDD,
            b'h' ^ 0xAA,
            b'i' ^ 0xBB,
        ];
        s.write_all(&text_frame).await.unwrap();
        let mut probe = [0u8; 16];
        let n = tokio::time::timeout(Duration::from_secs(2), s.read(&mut probe))
            .await
            .expect("server must close promptly on Text WS frame")
            .unwrap_or(0);
        assert_eq!(n, 0, "Text WebSocket frame must cause EOF/close");
    }

    // 4. WebSocket over TLS (`wss://`) handshake + CONNECT/PINGRESP.
    {
        let tcp = TcpStream::connect(mqtt.wss_addr().unwrap()).await.unwrap();
        let mut tls = tls_connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls.write_all(
            b"GET /mqtt HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
              Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Protocol: mqtt\r\nSec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
        let mut hdr = Vec::new();
        let mut byte = [0u8; 1];
        while !hdr.ends_with(b"\r\n\r\n") {
            tls.read_exact(&mut byte).await.unwrap();
            hdr.push(byte[0]);
        }
        assert!(
            std::str::from_utf8(&hdr)
                .unwrap()
                .starts_with("HTTP/1.1 101")
        );

        let mut connect_raw = BytesMut::new();
        encode_packet(
            ProtocolVersion::V5,
            &connect_v5("wss-cli", true, 0),
            &mut connect_raw,
        );
        let mut ws_frame = BytesMut::new();
        ws_frame.put_u8(0x82);
        ws_frame.put_u8(0x80 | (connect_raw.len() as u8));
        let mask = [0x55, 0x66, 0x77, 0x88];
        ws_frame.extend_from_slice(&mask);
        for (i, &b) in connect_raw.iter().enumerate() {
            ws_frame.put_u8(b ^ mask[i & 3]);
        }
        tls.write_all(&ws_frame).await.unwrap();

        let mut fhdr = [0u8; 2];
        tls.read_exact(&mut fhdr).await.unwrap();
        assert_eq!(fhdr[0], 0x82);
        let flen = (fhdr[1] & 0x7F) as usize;
        let mut fpayload = vec![0u8; flen];
        tls.read_exact(&mut fpayload).await.unwrap();
        let mut fr_check = MqttFrameReader::new(65536);
        let mut cursor = std::io::Cursor::new(fpayload);
        let _ = fr_check.read_more(&mut cursor).await.unwrap();
        assert!(matches!(
            fr_check.try_decode(Some(ProtocolVersion::V5)).unwrap(),
            Some(Packet::ConnAck(ca)) if ca.reason_code == reason::SUCCESS
        ));
    }

    mqtt.stop().await;
    ctx.stop().await;
    cluster.stop().await;
    let _ = std::fs::remove_dir_all(&tmp_dir);
}
