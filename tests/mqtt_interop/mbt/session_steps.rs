//! Connection lifecycle, takeover, offline replay, ping, and negative protocol-error probe steps.

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use protocol_mqtt::codec::{
    ConnectPacket, DisconnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties,
    QoS, SubscribeFilter, SubscribePacket, WillMessage, reason,
};

use super::MbtHarness;
use super::fanout::ExpectedPublish;
use super::model::{ModelSession, ModelWill, TOPICS};
use super::will::ClosedSession;
use super::wire::{LiveClient, WireClient, recv_until_control};

impl MbtHarness {
    pub(super) async fn step_connect(&mut self, step: usize, idx: usize) {
        let version = self.random_version();
        let broker_idx = self.random_broker_idx();
        let clean_start = self.rng.bool();
        let session_expiry = match version {
            ProtocolVersion::V311 => {
                if clean_start {
                    0
                } else {
                    u32::MAX
                }
            }
            ProtocolVersion::V5 => {
                if self.rng.bool() {
                    3600
                } else {
                    0
                }
            }
        };
        let has_will = self.rng.bool();
        let will = if has_will {
            let w_topic = (*self.rng.choose(TOPICS)).to_string();
            let w_seq = self.next_seq();
            let w_payload = Bytes::from(format!("will:{w_seq}"));
            let w_qos = self.random_qos();
            let w_retain = self.rng.bool();
            let w_uprops = if version == ProtocolVersion::V5 {
                vec![
                    ("kind".into(), "will".into()),
                    ("seq".into(), w_seq.to_string()),
                ]
            } else {
                Vec::new()
            };
            Some(ModelWill {
                topic: w_topic,
                payload: w_payload,
                qos: w_qos,
                retain: w_retain,
                // Keep positive deadlines beyond a seeded run. Reconnect steps resolve
                // them; short timers and exact boundaries are tested separately.
                delay_secs: if version == ProtocolVersion::V5 && self.rng.bool() {
                    600
                } else {
                    0
                },
                user_properties: w_uprops,
            })
        } else {
            None
        };

        let is_takeover = self.slots[idx].live.is_some();
        let cid = self.slots[idx].client_id.clone();

        self.log_step(
            step,
            format!(
                "Connect({cid}, broker={broker_idx}, ver={version:?}, clean={clean_start}, \
                 exp={session_expiry}, will_delay={:?}, takeover={is_takeover})",
                will.as_ref().map(|w| w.delay_secs)
            ),
        );

        let mut wire = WireClient::connect(self.broker_addrs[broker_idx], version).await;
        let connect_will = will.as_ref().map(|w| WillMessage {
            topic: w.topic.clone(),
            payload: w.payload.clone(),
            qos: w.qos,
            retain: w.retain,
            delay_interval_secs: w.delay_secs,
            message_expiry_interval_secs: None,
            payload_format_indicator: None,
            content_type: None,
            response_topic: None,
            correlation_data: None,
            user_properties: w.user_properties.clone(),
        });

        wire.send(&Packet::Connect(ConnectPacket {
            version,
            client_id: cid.clone(),
            clean_start,
            keep_alive: 60,
            session_expiry_interval: session_expiry,
            will: connect_will,
            ..Default::default()
        }))
        .await;

        let connack = match wire.recv(Duration::from_secs(4)).await {
            Some(Packet::ConnAck(ca)) => ca,
            other => self.fail(format!("Connect({cid}) expected CONNACK, got {other:?}")),
        };
        if connack.reason_code != reason::SUCCESS {
            self.fail(format!(
                "Connect({cid}) expected CONNACK 0x00, got {:#x}",
                connack.reason_code
            ));
        }
        let now = self.started.elapsed().as_millis() as u64;
        let slot = &mut self.slots[idx];
        let previous = if let Some(live) = &mut slot.live {
            Some(ClosedSession::new(
                now,
                live.session_expiry,
                None,
                live.will.take().map(|w| (w.delay_secs, w)),
            ))
        } else {
            slot.session.as_mut().map(|s| {
                s.closed
                    .take()
                    .expect("offline session has a close decision")
            })
        };
        let had_session = previous.is_some();
        let (expected_session_present, released) = previous
            .map(|old| old.reconnect(now, clean_start))
            .unwrap_or_default();
        if connack.session_present != expected_session_present {
            self.fail(format!(
                "Connect({cid}) session_present mismatch: expected {expected_session_present}, got {}",
                connack.session_present
            ));
        }

        // Socket eviction and Will publication are independent obligations.
        if let Some(mut old_live) = self.slots[idx].live.take() {
            let packet = tokio::time::timeout(
                Duration::from_secs(3),
                old_live.wire.recv(Duration::from_secs(30)),
            )
            .await;
            match (old_live.wire.version, packet) {
                (ProtocolVersion::V5, Ok(Some(Packet::Disconnect(d))))
                    if d.reason_code == reason::SESSION_TAKEN_OVER => {}
                (ProtocolVersion::V311, Ok(None)) => {}
                other => self.fail(format!("unexpected takeover outcome for {cid}: {other:?}")),
            }
        }

        if !expected_session_present {
            self.slots[idx].session = Some(ModelSession::default());
        }

        let mut new_live = LiveClient {
            wire,
            session_expiry,
            will,
            inbound_aliases: HashMap::new(),
        };

        // If persistent session resumed, verify offline durable QoS 1/2 replay!
        if expected_session_present {
            let expected_offline =
                std::mem::take(&mut self.slots[idx].session.as_mut().unwrap().offline_expected);
            if !expected_offline.is_empty() {
                let mut got = Vec::new();
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                while got.len() < expected_offline.len() {
                    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    match new_live.wire.recv(rem).await {
                        Some(Packet::Publish(p)) => {
                            new_live.wire.ack_inbound_publish(&p).await;
                            got.push(p);
                        }
                        None => break,
                        other => self.fail(format!(
                            "Connect({cid}) unexpected packet during offline replay: {other:?}"
                        )),
                    }
                }
                for exp in &expected_offline {
                    let found = got.iter().position(|p| {
                        p.topic == exp.topic
                            && p.payload == exp.payload
                            && (p.qos as u8) <= (exp.max_expected_qos as u8)
                    });
                    let Some(pos) = found else {
                        self.fail(format!(
                            "Connect({cid}) missed expected offline replay {exp:?}; received={got:?}"
                        ));
                    };
                    let pkt = got.remove(pos);
                    if version == ProtocolVersion::V5 {
                        if pkt.properties.user_properties != exp.user_properties {
                            self.fail(format!(
                                "Connect({cid}) offline replay user_properties mismatch: expected {:?}, got {:?}",
                                exp.user_properties, pkt.properties.user_properties
                            ));
                        }
                        if pkt.properties.payload_format_indicator != exp.payload_format_indicator
                            || pkt.properties.content_type != exp.content_type
                        {
                            self.fail(format!(
                                "Connect({cid}) offline replay PFI/content_type mismatch: expected ({:?}, {:?}), got ({:?}, {:?})",
                                exp.payload_format_indicator,
                                exp.content_type,
                                pkt.properties.payload_format_indicator,
                                pkt.properties.content_type
                            ));
                        }
                    }
                }
                if !got.is_empty() {
                    self.fail(format!(
                        "Connect({cid}) received unexpected extra offline replay packets: {got:?}"
                    ));
                }
            }
        }

        // Wait briefly for broker mesh/local subscriptions to settle in multi-broker mode.
        if self.broker_addrs.len() > 1 {
            tokio::time::sleep(Duration::from_millis(60)).await;
        }
        self.slots[idx].live = Some(new_live);
        if had_session {
            self.verify_will(&cid, released).await;
        }
    }

    pub(super) async fn step_disconnect(&mut self, step: usize, idx: usize, abnormal: bool) {
        let cid = self.slots[idx].client_id.clone();
        let mut live = self.slots[idx].live.take().unwrap();
        let version = live.wire.version;
        let code = if !abnormal {
            Some(reason::NORMAL_DISCONNECTION)
        } else if version == ProtocolVersion::V5 && self.rng.bool() {
            Some(*self.rng.choose(&[
                reason::DISCONNECT_WITH_WILL,
                reason::UNSPECIFIED_ERROR,
                reason::PROTOCOL_ERROR,
            ]))
        } else {
            None // abrupt TCP drop
        };
        let expiry_override = (code.is_some()
            && version == ProtocolVersion::V5
            && live.session_expiry > 0
            && self.rng.bool())
        .then_some(0);
        let effective_expiry = expiry_override.unwrap_or(live.session_expiry);
        self.log_step(
            step,
            format!(
                "Disconnect({cid}, reason={code:#x?}, override={expiry_override:?}, effective_exp={effective_expiry}, will={})",
                live.will.is_some()
            ),
        );
        if let Some(reason_code) = code {
            live.wire
                .send(&Packet::Disconnect(DisconnectPacket {
                    reason_code,
                    session_expiry_interval: expiry_override,
                    ..Default::default()
                }))
                .await;
            // Wait for server-side TCP EOF, which `serve_mqtt_stream` emits only after
            // `cleanup_disconnect` (and any inline Will dispatch) completes.
            let eof_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let rem = eof_deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() || live.wire.recv(rem).await.is_none() {
                    break;
                }
            }
        }
        let now = self.started.elapsed().as_millis() as u64;
        let mut closed = ClosedSession::new(
            now,
            effective_expiry,
            code,
            live.will.take().map(|w| (w.delay_secs, w)),
        );
        drop(live);
        let released = closed.take_due(now);
        if closed.expired(now) {
            self.slots[idx].session = None;
        } else {
            self.slots[idx].session.as_mut().unwrap().closed = Some(closed);
        }

        // Wait until disconnect teardown commits (and any released Ready Will finishes publishing)
        // so slow CI runners cannot leak a Will into a subsequent step's newly added subscription.
        self.wait_disconnect_settled(&cid, code.is_none(), released.is_some())
            .await;
        self.verify_will(&cid, released).await;
    }

    async fn wait_disconnect_settled(&self, cid: &str, abrupt: bool, expect_will_fired: bool) {
        let Some(store) = self.stores.first() else {
            tokio::time::sleep(Duration::from_millis(120)).await;
            return;
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while tokio::time::Instant::now() < deadline {
            let disconnected = !abrupt
                || store
                    .load_session(cid)
                    .await
                    .ok()
                    .flatten()
                    .is_none_or(|l| !l.connected);
            let wills_done = !expect_will_fired
                || store
                    .index_store()
                    .sample_will_backlog(0)
                    .await
                    .is_ok_and(|(counts, _)| {
                        counts[protocol_mqtt::will::WorkState::Ready as usize] == 0
                    });
            if disconnected && wills_done {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn verify_will(&mut self, cid: &str, released: Option<ModelWill>) {
        if let Some(w) = released {
            // Ensure any async takeover Will dispatch has reached `Done -> Cleanup` even when
            // no live subscriber matches `w.topic` yet.
            self.wait_disconnect_settled(cid, false, true).await;
            self.verify_publish_fanout(
                ExpectedPublish {
                    publisher_id: cid,
                    topic: &w.topic,
                    payload: &w.payload,
                    pub_qos: w.qos,
                    pub_retain: w.retain,
                    user_properties: &w.user_properties,
                    pfi: None,
                    content_type: None,
                },
                HashMap::new(),
            )
            .await;
        } else {
            // A cancelled or not-yet-due Will must not leak to any connected client.
            let mut leaked = None;
            for slot in &mut self.slots {
                if let Some(ref mut other) = slot.live
                    && let Some(pkt) = other.wire.recv(Duration::from_millis(80)).await
                {
                    leaked = Some((slot.client_id.clone(), pkt));
                    break;
                }
            }
            if let Some((target_cid, pkt)) = leaked {
                self.fail(format!(
                    "no Will due for {cid}, unexpected packet to {target_cid}: {pkt:?}"
                ));
            }
        }
    }

    pub(super) async fn step_ping(&mut self, step: usize, idx: usize) {
        let cid = self.slots[idx].client_id.clone();
        self.log_step(step, format!("Ping({cid})"));
        let live = self.slots[idx].live.as_mut().unwrap();
        live.wire.send(&Packet::PingReq).await;
        if let Err(e) = recv_until_control(live, Duration::from_secs(3), |p| {
            matches!(p, Packet::PingResp)
        })
        .await
        {
            self.fail(format!("Ping({cid}) failed: {e}"));
        }
    }

    /// Exercise normative MQTT 5.0 protocol-error disconnects on a dedicated ephemeral client,
    /// asserting the exact server `DISCONNECT` reason code AND that the client's Will fires!
    pub(super) async fn step_negative_probe(&mut self, step: usize) {
        let broker_idx = self.random_broker_idx();
        let kind = self.rng.usize(3);
        let seq = self.next_seq();
        let probe_cid = format!("mbt-probe-{seq}");
        let will_topic = (*self.rng.choose(TOPICS)).to_string();
        let will_payload = Bytes::from(format!("probe-will:{seq}"));
        let will_uprops = vec![("probe".into(), seq.to_string())];

        self.log_step(
            step,
            format!(
                "NegativeProbe({probe_cid}, broker={broker_idx}, kind={kind}, will_topic='{will_topic}')"
            ),
        );

        let mut wire =
            WireClient::connect(self.broker_addrs[broker_idx], ProtocolVersion::V5).await;
        wire.send(&Packet::Connect(ConnectPacket {
            version: ProtocolVersion::V5,
            client_id: probe_cid.clone(),
            clean_start: true,
            keep_alive: 30,
            session_expiry_interval: 0,
            will: Some(WillMessage {
                topic: will_topic.clone(),
                payload: will_payload.clone(),
                qos: QoS::AtLeastOnce,
                retain: false,
                delay_interval_secs: 0,
                message_expiry_interval_secs: None,
                payload_format_indicator: None,
                content_type: None,
                response_topic: None,
                correlation_data: None,
                user_properties: will_uprops.clone(),
            }),
            ..Default::default()
        }))
        .await;
        assert!(matches!(
            wire.recv(Duration::from_secs(3)).await,
            Some(Packet::ConnAck(ca)) if ca.reason_code == reason::SUCCESS
        ));

        let expected_rc = match kind {
            0 => {
                // Topic Alias 0 -> 0x94 TOPIC_ALIAS_INVALID
                wire.send(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "mbt/a".into(),
                    packet_id: None,
                    payload: Bytes::from_static(b"bad-alias"),
                    properties: PublishProperties {
                        topic_alias: Some(0),
                        ..Default::default()
                    },
                }))
                .await;
                reason::TOPIC_ALIAS_INVALID
            }
            1 => {
                // Client PUBLISH with Subscription Identifier -> 0x82 PROTOCOL_ERROR
                wire.send(&Packet::Publish(PublishPacket {
                    dup: false,
                    qos: QoS::AtMostOnce,
                    retain: false,
                    topic: "mbt/a".into(),
                    packet_id: None,
                    payload: Bytes::from_static(b"bad-subid"),
                    properties: PublishProperties {
                        subscription_identifiers: vec![7],
                        ..Default::default()
                    },
                }))
                .await;
                reason::PROTOCOL_ERROR
            }
            _ => {
                // Duplicate CONNECT -> 0x82 PROTOCOL_ERROR
                wire.send(&Packet::Connect(ConnectPacket {
                    version: ProtocolVersion::V5,
                    client_id: probe_cid.clone(),
                    clean_start: true,
                    ..Default::default()
                }))
                .await;
                reason::PROTOCOL_ERROR
            }
        };

        match wire.recv(Duration::from_secs(3)).await {
            Some(Packet::Disconnect(d)) if d.reason_code == expected_rc => {}
            other => self.fail(format!(
                "NegativeProbe({probe_cid}, kind={kind}) expected DISCONNECT({expected_rc:#x}), got {other:?}"
            )),
        }
        // Wait for server TCP EOF (emitted after `cleanup_disconnect` + inline Will dispatch),
        // then confirm any `Ready` Will (including cross-broker sweeper claims) has finished.
        let _ = wire.recv(Duration::from_secs(5)).await;
        drop(wire);
        self.wait_disconnect_settled(&probe_cid, false, true).await;

        // Server-initiated error disconnect MUST fire the Will message!
        self.verify_publish_fanout(
            ExpectedPublish {
                publisher_id: &probe_cid,
                topic: &will_topic,
                payload: &will_payload,
                pub_qos: QoS::AtLeastOnce,
                pub_retain: false,
                user_properties: &will_uprops,
                pfi: None,
                content_type: None,
            },
            HashMap::new(),
        )
        .await;
    }
}

/// The protocol error check uses the client's CONNECT value, not the negotiated cap.
/// The Will deadline, in contrast, uses the capped DISCONNECT override.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
#[ignore = "runs the MQTT interop cluster with a zero session expiry cap"]
async fn will_disconnect_override_after_server_caps_positive_expiry_to_zero() {
    let cluster =
        crate::InteropCluster::start(1, |cfg| cfg.mqtt_max_session_expiry_secs = Some(0), None)
            .await;
    let addr = cluster.broker(0).mqtt_addr();
    let timeout = Duration::from_secs(4);
    let mut observer = WireClient::connect(addr, ProtocolVersion::V5).await;
    observer
        .send(&Packet::Connect(ConnectPacket {
            client_id: "cap-observer".into(),
            ..Default::default()
        }))
        .await;
    assert!(
        matches!(observer.recv(timeout).await, Some(Packet::ConnAck(c)) if c.reason_code == reason::SUCCESS)
    );
    observer
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "will/cap".into(),
                max_qos: QoS::AtMostOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(
        matches!(observer.recv(timeout).await, Some(Packet::SubAck(s)) if s.reason_codes == [0])
    );

    for code in [reason::NORMAL_DISCONNECTION, reason::DISCONNECT_WITH_WILL] {
        let mut publisher = WireClient::connect(addr, ProtocolVersion::V5).await;
        publisher
            .send(&Packet::Connect(ConnectPacket {
                client_id: format!("cap-{code}"),
                session_expiry_interval: 60,
                will: Some(WillMessage {
                    topic: "will/cap".into(),
                    payload: Bytes::from(vec![code]),
                    qos: QoS::AtMostOnce,
                    retain: false,
                    delay_interval_secs: 30,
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
        assert!(matches!(publisher.recv(timeout).await,
            Some(Packet::ConnAck(c)) if c.reason_code == reason::SUCCESS && c.session_expiry_interval == Some(0)
        ));
        publisher
            .send(&Packet::Disconnect(DisconnectPacket {
                reason_code: code,
                session_expiry_interval: Some(45),
                ..Default::default()
            }))
            .await;
        assert_eq!(
            tokio::time::timeout(timeout, publisher.recv(Duration::from_secs(30)))
                .await
                .unwrap(),
            None,
            "valid override must close without a protocol error"
        );
    }
    assert!(matches!(observer.recv(timeout).await,
        Some(Packet::Publish(p)) if p.topic == "will/cap" && p.payload.as_ref() == [reason::DISCONNECT_WITH_WILL]
    ));
    assert_eq!(observer.recv(Duration::from_millis(500)).await, None);
    cluster.stop().await;
}
