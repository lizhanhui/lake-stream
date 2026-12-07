use bytes::{Bytes, BytesMut};

use crate::codec::decode::decode_frame;
use crate::codec::encode::encode_packet;
use crate::codec::{
    AckPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, MqttFrameReader,
    Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket, SubscribeFilter,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, WillMessage, encode_packet_with_policy,
    reason,
};

fn round_trip(ver: ProtocolVersion, pkt: Packet) -> Packet {
    let mut buf = BytesMut::new();
    encode_packet(ver, &pkt, &mut buf);
    let mut reader = MqttFrameReader::new(1024 * 1024);
    reader.buf.extend_from_slice(&buf);
    let hint = if matches!(pkt, Packet::Connect(_)) {
        None
    } else {
        Some(ver)
    };
    reader.try_decode(hint).unwrap().expect("decoded packet")
}

#[test]
fn v311_and_v5_packet_round_trips() {
    for ver in [ProtocolVersion::V311, ProtocolVersion::V5] {
        let connect = Packet::Connect(ConnectPacket {
            version: ver,
            client_id: "device-42".into(),
            clean_start: false,
            keep_alive: 30,
            username: Some("user".into()),
            password: Some(Bytes::from_static(b"pw")),
            will: Some(WillMessage {
                topic: "devices/42/status".into(),
                payload: Bytes::from_static(b"offline"),
                qos: QoS::AtLeastOnce,
                retain: true,
                delay_interval_secs: if ver == ProtocolVersion::V5 { 15 } else { 0 },
                message_expiry_interval_secs: if ver == ProtocolVersion::V5 {
                    Some(60)
                } else {
                    None
                },
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: Vec::new(),
            }),
            session_expiry_interval: if ver == ProtocolVersion::V5 {
                3600
            } else {
                u32::MAX
            },
            receive_maximum: if ver == ProtocolVersion::V5 {
                Some(128)
            } else {
                None
            },
            maximum_packet_size: if ver == ProtocolVersion::V5 {
                Some(65536)
            } else {
                None
            },
            topic_alias_maximum: if ver == ProtocolVersion::V5 { 16 } else { 0 },
            request_problem_information: true,
            user_properties: if ver == ProtocolVersion::V5 {
                vec![("k".into(), "v".into())]
            } else {
                Vec::new()
            },
        });
        assert_eq!(round_trip(ver, connect.clone()), connect);

        let publish = Packet::Publish(PublishPacket {
            dup: true,
            qos: QoS::ExactlyOnce,
            retain: true,
            topic: "sensors/f1/temp".into(),
            packet_id: Some(77),
            payload: Bytes::from_static(b"{\"t\":23.5}"),
            properties: if ver == ProtocolVersion::V5 {
                PublishProperties {
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(120),
                    topic_alias: Some(3),
                    response_topic: Some("reply/f1".into()),
                    correlation_data: Some(Bytes::from_static(b"cid-1")),
                    subscription_identifiers: vec![9],
                    content_type: Some("application/json".into()),
                    user_properties: vec![("env".into(), "prod".into())],
                }
            } else {
                PublishProperties::default()
            },
        });
        assert_eq!(round_trip(ver, publish.clone()), publish);

        let sub = Packet::Subscribe(SubscribePacket {
            packet_id: 9,
            subscription_identifier: if ver == ProtocolVersion::V5 {
                Some(42)
            } else {
                None
            },
            filters: vec![SubscribeFilter {
                filter: "sensors/+/temp".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: ver == ProtocolVersion::V5,
                retain_as_published: ver == ProtocolVersion::V5,
                retain_handling: if ver == ProtocolVersion::V5 { 1 } else { 0 },
            }],
        });
        assert_eq!(round_trip(ver, sub.clone()), sub);

        let suback = Packet::SubAck(SubAckPacket {
            packet_id: 9,
            reason_codes: vec![1],
            reason_string: if ver == ProtocolVersion::V5 {
                Some("suback detail".into())
            } else {
                None
            },
        });
        assert_eq!(round_trip(ver, suback.clone()), suback);

        let unsub = Packet::Unsubscribe(UnsubscribePacket {
            packet_id: 10,
            filters: vec!["sensors/+/temp".into()],
        });
        assert_eq!(round_trip(ver, unsub.clone()), unsub);

        let unsuback = Packet::UnsubAck(UnsubAckPacket {
            packet_id: 10,
            reason_codes: if ver == ProtocolVersion::V5 {
                vec![0]
            } else {
                vec![]
            },
            reason_string: if ver == ProtocolVersion::V5 {
                Some("unsuback detail".into())
            } else {
                None
            },
        });
        assert_eq!(round_trip(ver, unsuback.clone()), unsuback);

        let puback = Packet::PubAck(AckPacket {
            packet_id: 77,
            reason_code: if ver == ProtocolVersion::V5 {
                reason::NO_MATCHING_SUBSCRIBERS
            } else {
                0
            },
            reason_string: if ver == ProtocolVersion::V5 {
                Some("no matching subscribers".into())
            } else {
                None
            },
        });
        assert_eq!(round_trip(ver, puback.clone()), puback);

        let disc = Packet::Disconnect(DisconnectPacket {
            reason_code: if ver == ProtocolVersion::V5 {
                reason::SESSION_TAKEN_OVER
            } else {
                0
            },
            session_expiry_interval: None,
            reason_string: if ver == ProtocolVersion::V5 {
                Some("session taken over".into())
            } else {
                None
            },
        });
        assert_eq!(round_trip(ver, disc.clone()), disc);

        assert_eq!(round_trip(ver, Packet::PingReq), Packet::PingReq);
        assert_eq!(round_trip(ver, Packet::PingResp), Packet::PingResp);

        let connack = Packet::ConnAck(ConnAckPacket {
            session_present: true,
            reason_code: 0,
            assigned_client_id: if ver == ProtocolVersion::V5 {
                Some("auto-1".into())
            } else {
                None
            },
            session_expiry_interval: None,
            receive_maximum: if ver == ProtocolVersion::V5 {
                Some(1024)
            } else {
                None
            },
            maximum_packet_size: None,
            topic_alias_maximum: None,
            reason_string: if ver == ProtocolVersion::V5 {
                Some("connected".into())
            } else {
                None
            },
            retain_available: true,
            wildcard_subscription_available: true,
            subscription_identifiers_available: true,
            shared_subscription_available: true,
        });
        assert_eq!(round_trip(ver, connack.clone()), connack);
    }
}

#[test]
fn malformed_and_truncated_frames_never_panic() {
    // Truncated v5 PUBLISH with bogus properties length
    let bogus = Bytes::from_static(&[0x32, 0x05, 0x00, 0x01, b'a', 0x00, 0x01]);
    assert!(decode_frame(bogus, 2, Some(ProtocolVersion::V5)).is_err());

    // Packet exceeding max_packet_bytes is rejected before buffering full payload
    let mut reader = MqttFrameReader::new(256);
    reader.buf.extend_from_slice(&[0x30, 0xFF, 0x04]); // rem_len = 639 > 256
    let err = reader.try_decode(Some(ProtocolVersion::V5)).unwrap_err();
    assert!(matches!(err, MqttCodecError::PacketTooLarge { .. }));

    // MQTT 3.1.1 [MQTT-3.1.2-22]: password flag set (0x40) with username flag clear (0x00) -> rejected
    let bad_v311_connect = Bytes::from_static(&[
        0x10, 0x0E, // CONNECT, rem_len = 14
        0x00, 0x04, b'M', b'Q', b'T', b'T', // protocol name
        0x04, // level 4 (v3.1.1)
        0x42, // clean_session=1, password=1, username=0 (INVALID!)
        0x00, 0x1E, // keep_alive=30
        0x00, 0x02, b'c', b'1',
    ]);
    assert!(decode_frame(bad_v311_connect, 2, None).is_err());
}

#[test]
fn mqtt_v5_request_problem_information_and_max_packet_size_policy() {
    let decode_v5 = |buf: &[u8]| {
        let mut reader = MqttFrameReader::new(1024 * 1024);
        reader.buf.extend_from_slice(buf);
        reader
            .try_decode(Some(ProtocolVersion::V5))
            .unwrap()
            .expect("decoded packet")
    };

    // 1. CONNECT with request_problem_information = false round-trips cleanly.
    let connect_no_rpi = Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: "rpi-0".into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 0,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: false,
        user_properties: Vec::new(),
    });
    assert_eq!(
        round_trip(ProtocolVersion::V5, connect_no_rpi.clone()),
        connect_no_rpi
    );

    // 2. Request Problem Information = 0 (MQTT 5.0 §3.1.2.11.7):
    //    - MUST strip Reason String from PUBACK, PUBREC, SUBACK, UNSUBACK.
    //    - MAY keep Reason String on CONNACK and DISCONNECT.
    let puback = Packet::PubAck(AckPacket {
        packet_id: 7,
        reason_code: reason::NOT_AUTHORIZED,
        reason_string: Some("not authorized to publish".into()),
    });
    let mut buf = BytesMut::new();
    encode_packet_with_policy(ProtocolVersion::V5, &puback, false, None, &mut buf);
    match decode_v5(&buf) {
        Packet::PubAck(a) => {
            assert_eq!(a.reason_code, reason::NOT_AUTHORIZED);
            assert_eq!(a.reason_string, None);
        }
        other => panic!("expected PubAck, got {other:?}"),
    }

    // With request_problem_information = true, PUBACK preserves Reason String.
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &puback, true, None, &mut buf);
    match decode_v5(&buf) {
        Packet::PubAck(a) => {
            assert_eq!(a.reason_code, reason::NOT_AUTHORIZED);
            assert_eq!(
                a.reason_string.as_deref(),
                Some("not authorized to publish")
            );
        }
        other => panic!("expected PubAck, got {other:?}"),
    }

    // SUBACK strips Reason String when request_problem_information = false.
    let suback = Packet::SubAck(SubAckPacket {
        packet_id: 9,
        reason_codes: vec![reason::NOT_AUTHORIZED],
        reason_string: Some("subscription denied".into()),
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &suback, false, None, &mut buf);
    match decode_v5(&buf) {
        Packet::SubAck(s) => {
            assert_eq!(s.reason_codes, vec![reason::NOT_AUTHORIZED]);
            assert_eq!(s.reason_string, None);
        }
        other => panic!("expected SubAck, got {other:?}"),
    }

    // CONNACK and DISCONNECT retain Reason String even when request_problem_information = false.
    let connack = Packet::ConnAck(ConnAckPacket {
        session_present: false,
        reason_code: reason::NOT_AUTHORIZED,
        reason_string: Some("authentication failed".into()),
        ..Default::default()
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &connack, false, None, &mut buf);
    match decode_v5(&buf) {
        Packet::ConnAck(c) => {
            assert_eq!(c.reason_code, reason::NOT_AUTHORIZED);
            assert_eq!(c.reason_string.as_deref(), Some("authentication failed"));
        }
        other => panic!("expected ConnAck, got {other:?}"),
    }

    let disc = Packet::Disconnect(DisconnectPacket {
        reason_code: reason::SESSION_TAKEN_OVER,
        session_expiry_interval: None,
        reason_string: Some("session taken over".into()),
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &disc, false, None, &mut buf);
    match decode_v5(&buf) {
        Packet::Disconnect(d) => {
            assert_eq!(d.reason_code, reason::SESSION_TAKEN_OVER);
            assert_eq!(d.reason_string.as_deref(), Some("session taken over"));
        }
        other => panic!("expected Disconnect, got {other:?}"),
    }

    // 3. Maximum Packet Size (MQTT 5.0 §3.1.2.11.4): strip Reason String if packet would exceed limit.
    let long_disc = Packet::Disconnect(DisconnectPacket {
        reason_code: reason::SERVER_SHUTTING_DOWN,
        session_expiry_interval: None,
        reason_string: Some("x".repeat(64)),
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &long_disc, true, Some(16), &mut buf);
    assert!(buf.len() <= 16);
    match decode_v5(&buf) {
        Packet::Disconnect(d) => {
            assert_eq!(d.reason_code, reason::SERVER_SHUTTING_DOWN);
            assert_eq!(d.reason_string, None);
        }
        other => panic!("expected Disconnect, got {other:?}"),
    }

    // 4. Invalid Request Problem Information byte (value=2) MUST be rejected as Protocol Error.
    let bad_rpi_connect = Bytes::from_static(&[
        0x10, 0x11, // CONNECT, rem_len = 17
        0x00, 0x04, b'M', b'Q', b'T', b'T', // protocol name
        0x05, // v5.0
        0x02, // clean_start=1
        0x00, 0x1E, // keep_alive=30
        0x02, // props len = 2
        0x17, 0x02, // REQUEST_PROBLEM_INFORMATION = 2 (INVALID!)
        0x00, 0x02, b'c', b'1',
    ]);
    assert!(decode_frame(bad_rpi_connect, 2, None).is_err());
}
