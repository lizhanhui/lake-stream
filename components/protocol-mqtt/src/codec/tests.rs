use bytes::{Bytes, BytesMut};

use crate::codec::decode::{decode_frame, decode_frame_with_options, peek_varint};
use crate::codec::encode::encode_packet;
use crate::codec::{
    AckPacket, AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError,
    MqttFrameReader, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket,
    SubscribeFilter, SubscribePacket, UnsubAckPacket, UnsubscribePacket, WillMessage,
    encode_packet_with_policy, reason,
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
            request_response_information: ver == ProtocolVersion::V5,
            request_problem_information: true,
            auth_method: if ver == ProtocolVersion::V5 {
                Some("SCRAM-SHA-256".into())
            } else {
                None
            },
            auth_data: if ver == ProtocolVersion::V5 {
                Some(Bytes::from_static(b"n,,n=alice,r=abc"))
            } else {
                None
            },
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
            server_reference: if ver == ProtocolVersion::V5 {
                Some("broker-2:1883".into())
            } else {
                None
            },
            user_properties: if ver == ProtocolVersion::V5 {
                vec![("why".into(), "takeover".into())]
            } else {
                Vec::new()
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
            maximum_qos: if ver == ProtocolVersion::V5 {
                Some(1)
            } else {
                None
            },
            maximum_packet_size: None,
            topic_alias_maximum: None,
            server_keep_alive: if ver == ProtocolVersion::V5 {
                Some(45)
            } else {
                None
            },
            response_information: if ver == ProtocolVersion::V5 {
                Some("reply/".into())
            } else {
                None
            },
            server_reference: None,
            auth_method: if ver == ProtocolVersion::V5 {
                Some("SCRAM-SHA-256".into())
            } else {
                None
            },
            auth_data: if ver == ProtocolVersion::V5 {
                Some(Bytes::from_static(b"v=sig"))
            } else {
                None
            },
            reason_string: if ver == ProtocolVersion::V5 {
                Some("connected".into())
            } else {
                None
            },
            user_properties: Vec::new(),
            retain_available: true,
            wildcard_subscription_available: true,
            subscription_identifiers_available: true,
            shared_subscription_available: true,
        });
        assert_eq!(round_trip(ver, connack.clone()), connack);
    }

    // AUTH packet v5 round-trip
    let auth = Packet::Auth(AuthPacket {
        reason_code: reason::CONTINUE_AUTHENTICATION,
        auth_method: Some("SCRAM-SHA-256".into()),
        auth_data: Some(Bytes::from_static(b"r=nonce,s=salt,i=4096")),
        reason_string: Some("step 1".into()),
        user_properties: vec![("k".into(), "v".into())],
    });
    assert_eq!(round_trip(ProtocolVersion::V5, auth.clone()), auth);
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
        0x10, 0x0E, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x42, 0x00, 0x1E, 0x00, 0x02, b'c',
        b'1',
    ]);
    assert!(decode_frame(bad_v311_connect, 2, None).is_err());
}

#[test]
fn strict_v5_varints_duplicates_trailing_bytes_and_unicode_rules() {
    // 1. Non-minimal Variable Byte Integer (0x80 0x00 for 0) MUST be rejected (§1.5.5).
    assert!(matches!(
        peek_varint(&[0x80, 0x00]),
        Err(MqttCodecError::Malformed { .. })
    ));
    assert_eq!(peek_varint(&[0x00]).unwrap(), Some((0, 1)));
    assert_eq!(peek_varint(&[0x80, 0x01]).unwrap(), Some((128, 2)));

    // 2. Duplicate single-value property in CONNECT (two SESSION_EXPIRY_INTERVAL) -> ProtocolError.
    let dup_connect = Bytes::from_static(&[
        0x10, 0x19, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x1E,
        0x0A, // props len = 10
        0x11, 0x00, 0x00, 0x00, 0x0A, // session expiry = 10
        0x11, 0x00, 0x00, 0x00, 0x14, // duplicate session expiry = 20
        0x00, 0x02, b'c', b'1',
    ]);
    assert!(matches!(
        decode_frame(dup_connect, 2, None),
        Err(MqttCodecError::ProtocolError { .. })
    ));

    // 3. Authentication Data without Authentication Method in CONNECT -> ProtocolError (§3.1.2.11.10).
    let auth_data_no_method = Bytes::from_static(&[
        0x10, 0x13, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x1E,
        0x04, // props len = 4
        0x16, 0x00, 0x01, b'x', // AUTHENTICATION_DATA only
        0x00, 0x02, b'c', b'1',
    ]);
    assert!(matches!(
        decode_frame(auth_data_no_method, 2, None),
        Err(MqttCodecError::ProtocolError { .. })
    ));

    // 4. Wildcard in PUBLISH Response Topic ([MQTT-3.3.2-14]) -> ProtocolError.
    let bad_resp_topic = Bytes::from_static(&[
        0x30, 0x0A, 0x00, 0x01, b'a', 0x06, // props len = 6
        0x08, 0x00, 0x03, b'r', b'/', b'#', // RESPONSE_TOPIC = "r/#"
    ]);
    assert!(matches!(
        decode_frame(bad_resp_topic, 2, Some(ProtocolVersion::V5)),
        Err(MqttCodecError::ProtocolError { .. })
    ));

    // 5. Payload Format Indicator = 2 -> Malformed.
    let bad_pfi = Bytes::from_static(&[0x30, 0x06, 0x00, 0x01, b'a', 0x02, 0x01, 0x02]);
    assert!(matches!(
        decode_frame(bad_pfi, 2, Some(ProtocolVersion::V5)),
        Err(MqttCodecError::Malformed { .. })
    ));

    // 6. Trailing bytes in CONNECT -> Malformed.
    let trailing_connect = Bytes::from_static(&[
        0x10, 0x0F, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0x02, 0x00, 0x1E, 0x00, 0x02, b'c',
        b'1', 0xFF,
    ]);
    assert!(matches!(
        decode_frame(trailing_connect, 2, None),
        Err(MqttCodecError::Malformed { .. })
    ));

    // 7. AUTH with non-zero reserved flags ([MQTT-3.15.1-1]) -> Malformed.
    let bad_auth_flags = Bytes::from_static(&[0xF1, 0x00]);
    assert!(matches!(
        decode_frame(bad_auth_flags, 2, Some(ProtocolVersion::V5)),
        Err(MqttCodecError::Malformed { .. })
    ));

    // 8. UNSUBSCRIBE with unknown v5 property ID -> Malformed (not silently skipped).
    let bad_unsub = Bytes::from_static(&[
        0xA2, 0x08, 0x00, 0x01, // pkt_id = 1
        0x02, 0x01, 0x00, // bogus property 0x01 inside UNSUBSCRIBE
        0x00, 0x01, b'a',
    ]);
    assert!(matches!(
        decode_frame(bad_unsub, 2, Some(ProtocolVersion::V5)),
        Err(MqttCodecError::Malformed { .. })
    ));

    // 9. Strict disallowed Unicode control character check (§1.5.4 / §5.4.9).
    let ctrl_pub = Bytes::from_static(&[0x30, 0x04, 0x00, 0x01, 0x07, 0x00]);
    assert!(
        decode_frame_with_options(ctrl_pub.clone(), 2, Some(ProtocolVersion::V5), false).is_ok()
    );
    assert!(matches!(
        decode_frame_with_options(ctrl_pub, 2, Some(ProtocolVersion::V5), true),
        Err(MqttCodecError::Malformed { .. })
    ));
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
        request_problem_information: false,
        ..Default::default()
    });
    assert_eq!(
        round_trip(ProtocolVersion::V5, connect_no_rpi.clone()),
        connect_no_rpi
    );

    // 2. Request Problem Information = 0 (MQTT 5.0 §3.1.2.11.7):
    let puback = Packet::PubAck(AckPacket {
        packet_id: 7,
        reason_code: reason::NOT_AUTHORIZED,
        reason_string: Some("not authorized to publish".into()),
    });
    let mut buf = BytesMut::new();
    encode_packet_with_policy(ProtocolVersion::V5, &puback, false, None, &mut buf).unwrap();
    match decode_v5(&buf) {
        Packet::PubAck(a) => {
            assert_eq!(a.reason_code, reason::NOT_AUTHORIZED);
            assert_eq!(a.reason_string, None);
        }
        other => panic!("expected PubAck, got {other:?}"),
    }

    // With request_problem_information = true, PUBACK preserves Reason String.
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &puback, true, None, &mut buf).unwrap();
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
    encode_packet_with_policy(ProtocolVersion::V5, &suback, false, None, &mut buf).unwrap();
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
    encode_packet_with_policy(ProtocolVersion::V5, &connack, false, None, &mut buf).unwrap();
    match decode_v5(&buf) {
        Packet::ConnAck(c) => {
            assert_eq!(c.reason_code, reason::NOT_AUTHORIZED);
            assert_eq!(c.reason_string.as_deref(), Some("authentication failed"));
        }
        other => panic!("expected ConnAck, got {other:?}"),
    }

    let disc = Packet::Disconnect(DisconnectPacket {
        reason_code: reason::SESSION_TAKEN_OVER,
        reason_string: Some("session taken over".into()),
        ..Default::default()
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &disc, false, None, &mut buf).unwrap();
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
        reason_string: Some("x".repeat(64)),
        ..Default::default()
    });
    buf.clear();
    encode_packet_with_policy(ProtocolVersion::V5, &long_disc, true, Some(16), &mut buf).unwrap();
    assert!(buf.len() <= 16);
    match decode_v5(&buf) {
        Packet::Disconnect(d) => {
            assert_eq!(d.reason_code, reason::SERVER_SHUTTING_DOWN);
            assert_eq!(d.reason_string, None);
        }
        other => panic!("expected Disconnect, got {other:?}"),
    }

    // 4. Oversized PUBLISH returns Err(PacketExceedsClientMax) and leaves buffer untouched ([MQTT-3.1.2-24]).
    let huge_pub = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "t".into(),
        packet_id: Some(1),
        payload: Bytes::from(vec![b'z'; 100]),
        properties: PublishProperties::default(),
    });
    buf.clear();
    let err = encode_packet_with_policy(ProtocolVersion::V5, &huge_pub, true, Some(32), &mut buf)
        .unwrap_err();
    assert!(err.encoded_bytes > 32);
    assert!(buf.is_empty());

    // 5. Invalid Request Problem Information byte (value=2) MUST be rejected as Protocol Error.
    let bad_rpi_connect = Bytes::from_static(&[
        0x10, 0x11, 0x00, 0x04, b'M', b'Q', b'T', b'T', 0x05, 0x02, 0x00, 0x1E, 0x02, 0x17, 0x02,
        0x00, 0x02, b'c', b'1',
    ]);
    assert!(decode_frame(bad_rpi_connect, 2, None).is_err());
}
