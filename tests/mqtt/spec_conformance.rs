//! Comprehensive OASIS MQTT v3.1.1 & v5.0 specification conformance integration tests.
//!
//! Covers normative error handling, flow control (`Receive Maximum`, `Maximum Packet Size`),
//! `PUBREC >= 0x80`, Will `Message Expiry Interval` at publish time, Persistent Session inflight
//! v5 property preservation, offline `no_local` replay, SCRAM-SHA-256 Enhanced Auth & re-auth
//! (`AUTH` §4.12), outbound Topic Aliases, capability/policy controls, Server Redirection,
//! `$share` cluster hydration, `$SYS/broker/*` telemetry, TLS/mTLS, and WebSockets (`ws`/`wss`).

#[path = "spec_conformance/v5_and_transports.rs"]
mod v5_and_transports;

use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::digest;
use base64::Engine;
use broker_core::security::{
    AclOperation, AclResource, AclRule, AllowAnonymousAuthenticator, NoopAuditSink,
    ScramSha256Authenticator, SecurityServices, StaticAclAuthorizer,
};
use bytes::Bytes;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, DisconnectPacket, Packet, ProtocolVersion, PublishPacket,
    PublishProperties, QoS, SubscribeFilter, SubscribePacket, WillMessage, reason,
};
use serial_test::serial;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::helpers::{RawMqttClient, UnifiedTestCluster, test_will};

pub(super) fn connect_v5(client_id: &str, clean_start: bool, expiry: u32) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start,
        session_expiry_interval: expiry,
        ..Default::default()
    })
}

pub(super) fn scram_client_final(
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
    let count = b1
        .mqtt
        .state_store()
        .index_store()
        .count_will_work()
        .await
        .unwrap();
    assert_eq!(count, 0);
    let remaining = b1
        .ctx
        .kv
        .scan(
            partition_api::Query {
                table: partition_api::TableId(b1.ctx.config.mqtt_retained_table_id),
                scan: partition_api::Scan::Rows {
                    partition: partition_api::PartitionKey::new(
                        protocol_mqtt::will::NS_WILL,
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
