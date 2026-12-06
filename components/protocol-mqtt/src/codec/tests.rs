use bytes::{Bytes, BytesMut};

use crate::codec::decode::decode_frame;
use crate::codec::encode::encode_packet;
use crate::codec::{
    AckPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, MqttFrameReader,
    Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket, SubscribeFilter,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, WillMessage, reason,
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
        });
        assert_eq!(round_trip(ver, unsuback.clone()), unsuback);

        let puback = Packet::PubAck(AckPacket {
            packet_id: 77,
            reason_code: if ver == ProtocolVersion::V5 {
                reason::NO_MATCHING_SUBSCRIBERS
            } else {
                0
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
