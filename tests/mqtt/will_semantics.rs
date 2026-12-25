//! Wire-level Will decisions. Each generation has a unique payload, so an unexpected Will
//! cannot satisfy a later expectation, even when the ClientID is reused.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use protocol_mqtt::codec::{
    ConnectPacket, DisconnectPacket, Packet, ProtocolVersion, PublishPacket, QoS, SubscribeFilter,
    SubscribePacket, WillMessage, reason,
};
use serial_test::serial;
use tokio::time::{Instant, timeout};

use crate::helpers::{RawMqttClient, UnifiedTestCluster};

const TOPIC: &str = "semantics/will";
const TIMEOUT: Duration = Duration::from_secs(4);

fn publisher(id: &str, expiry: u32, delay: u32) -> ConnectPacket {
    ConnectPacket {
        client_id: id.into(),
        session_expiry_interval: expiry,
        will: Some(WillMessage {
            topic: TOPIC.into(),
            payload: Bytes::copy_from_slice(id.as_bytes()),
            qos: QoS::AtMostOnce,
            retain: false,
            delay_interval_secs: delay,
            message_expiry_interval_secs: None,
            payload_format_indicator: None,
            content_type: None,
            response_topic: None,
            correlation_data: None,
            user_properties: Vec::new(),
        }),
        ..Default::default()
    }
}

async fn connect(addr: SocketAddr, packet: ConnectPacket, present: bool) -> RawMqttClient {
    let mut client = RawMqttClient::connect_tcp(addr, packet.version).await;
    client.send(&Packet::Connect(packet)).await;
    match client.recv(TIMEOUT).await {
        Some(Packet::ConnAck(ack)) => {
            assert_eq!(ack.reason_code, reason::SUCCESS);
            assert_eq!(ack.session_present, present);
        }
        other => panic!("expected CONNACK, got {other:?}"),
    }
    client
}

async fn observer(addr: SocketAddr) -> RawMqttClient {
    let mut client = connect(
        addr,
        ConnectPacket {
            client_id: "will-observer".into(),
            ..Default::default()
        },
        false,
    )
    .await;
    client
        .send(&Packet::Subscribe(SubscribePacket {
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
    assert!(matches!(
        client.recv(TIMEOUT).await,
        Some(Packet::SubAck(ack)) if ack.reason_codes == [0]
    ));
    client
}

async fn expect_will(observer: &mut RawMqttClient, generation: &str) -> PublishPacket {
    match observer.recv(TIMEOUT).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, TOPIC);
            assert_eq!(p.payload.as_ref(), generation.as_bytes());
            p
        }
        other => panic!("expected Will for {generation}, got {other:?}"),
    }
}

async fn expect_quiet(observer: &mut RawMqttClient, interval: Duration) {
    if let Some(packet) = observer.recv(interval).await {
        panic!("unexpected packet during quiet interval: {packet:?}");
    }
    // A dead observer is not evidence of cancellation.
    observer.send(&Packet::PingReq).await;
    assert_eq!(observer.recv(TIMEOUT).await, Some(Packet::PingResp));
}

async fn expect_closed(client: &mut RawMqttClient) {
    // `recv` also returns None on timeout. Bound it separately so silence cannot pass for EOF.
    let response = timeout(TIMEOUT, client.recv(Duration::from_secs(30)))
        .await
        .expect("broker left the connection open");
    assert_eq!(response, None, "unexpected packet before close");
}

async fn disconnect(client: &mut RawMqttClient, reason_code: u8, expiry: Option<u32>) {
    client
        .send(&Packet::Disconnect(DisconnectPacket {
            reason_code,
            session_expiry_interval: expiry,
            ..Default::default()
        }))
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn only_valid_normal_client_disconnect_cancels_the_will() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;
    let addr = cluster.broker(0).mqtt_addr();
    let mut watcher = observer(addr).await;

    // The encoder omits a normal reason without properties. An override forces explicit 0x00.
    for (id, version, expiry) in [
        ("normal311", ProtocolVersion::V311, None),
        ("omitted", ProtocolVersion::V5, None),
        ("explicit", ProtocolVersion::V5, Some(0)),
    ] {
        let mut packet = publisher(id, 60, 0);
        packet.version = version;
        let mut client = connect(addr, packet, false).await;
        disconnect(&mut client, reason::NORMAL_DISCONNECTION, expiry).await;
        expect_closed(&mut client).await;
    }
    expect_quiet(&mut watcher, Duration::from_millis(500)).await;

    // MQTT 5 Table 3-10: every nonzero reason allowed from a client triggers the Will.
    for code in [
        0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99,
    ] {
        let id = format!("reason-{code:02x}");
        let mut client = connect(addr, publisher(&id, 0, 0), false).await;
        disconnect(&mut client, code, None).await;
        expect_closed(&mut client).await;
        expect_will(&mut watcher, &id).await;
    }

    // Invalid packets cannot cancel or extend the original zero-expiry session.
    for (id, code, expiry, expected) in [
        (
            "server-only",
            reason::SESSION_TAKEN_OVER,
            None,
            reason::PROTOCOL_ERROR,
        ),
        ("malformed", 0xff, None, reason::MALFORMED_PACKET),
        (
            "zero-to-positive",
            reason::NORMAL_DISCONNECTION,
            Some(60),
            reason::PROTOCOL_ERROR,
        ),
    ] {
        let mut client = connect(addr, publisher(id, 0, 60), false).await;
        disconnect(&mut client, code, expiry).await;
        assert!(
            matches!(
                client.recv(TIMEOUT).await,
                Some(Packet::Disconnect(d)) if d.reason_code == expected
            ),
            "{id}: expected DISCONNECT({expected:#x})"
        );
        expect_will(&mut watcher, id).await;
    }

    let mut idle = publisher("idle", 0, 60);
    idle.keep_alive = 1;
    let mut client = connect(addr, idle, false).await;
    assert!(matches!(
        client.recv(TIMEOUT).await,
        Some(Packet::Disconnect(d)) if d.reason_code == reason::KEEP_ALIVE_TIMEOUT
    ));
    expect_will(&mut watcher, "idle").await;

    let mut abrupt = publisher("abrupt311", 0, 0);
    abrupt.version = ProtocolVersion::V311;
    drop(connect(addr, abrupt, false).await);
    expect_will(&mut watcher, "abrupt311").await;
    expect_quiet(&mut watcher, Duration::from_millis(500)).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn will_delay_is_capped_by_effective_session_expiry_not_message_expiry() {
    let cluster = UnifiedTestCluster::start(1, vec![100, 10]).await;
    let addr = cluster.broker(0).mqtt_addr();
    let mut watcher = observer(addr).await;

    // M=1 expires before D=2 if incorrectly measured from CONNECT or close.
    let mut delayed = publisher("delay", u32::MAX, 2);
    delayed.will.as_mut().unwrap().message_expiry_interval_secs = Some(1);
    let mut client = connect(addr, delayed, false).await;
    let start = Instant::now();
    disconnect(&mut client, reason::DISCONNECT_WITH_WILL, None).await;
    let p = expect_will(&mut watcher, "delay").await;
    assert!(
        start.elapsed() >= Duration::from_millis(1990),
        "0x04 bypassed Will Delay"
    );
    assert_eq!(p.properties.message_expiry_interval, Some(1));

    for expiry in [0, 1] {
        let id = format!("override-{expiry}");
        let mut client = connect(addr, publisher(&id, 60, 30), false).await;
        let start = Instant::now();
        disconnect(&mut client, reason::DISCONNECT_WITH_WILL, Some(expiry)).await;
        let p = expect_will(&mut watcher, &id).await;
        assert!(start.elapsed() + Duration::from_millis(10) >= Duration::from_secs(expiry.into()));
        assert_eq!(p.properties.message_expiry_interval, None);
        let resumed = ConnectPacket {
            client_id: id,
            clean_start: false,
            ..Default::default()
        };
        drop(connect(addr, resumed, false).await);
    }

    // Zero is distinct from an absent Message Expiry Interval: no onward delivery may start.
    let mut expired = publisher("expired", 0, 0);
    expired.will.as_mut().unwrap().message_expiry_interval_secs = Some(0);
    drop(connect(addr, expired, false).await);
    expect_quiet(&mut watcher, Duration::from_secs(1)).await;
    cluster.stop().await;
}
