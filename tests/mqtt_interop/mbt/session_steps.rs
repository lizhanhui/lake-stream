//! Connection lifecycle, takeover, offline replay, ping, and negative protocol-error probe steps.

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use protocol_mqtt::codec::{
    ConnectPacket, DisconnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties,
    QoS, WillMessage, reason,
};

use super::MbtHarness;
use super::model::{ModelSession, ModelWill, TOPICS};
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
                    120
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
                user_properties: w_uprops,
            })
        } else {
            None
        };

        let is_takeover = self.slots[idx].live.is_some();
        let old_persisted = match &self.slots[idx].live {
            Some(old_live) => old_live.session_expiry > 0,
            None => self.slots[idx].session.is_some(),
        };
        let expected_session_present = !clean_start && old_persisted;
        let cid = self.slots[idx].client_id.clone();

        self.log_step(
            step,
            format!(
                "Connect({cid}, broker={broker_idx}, ver={version:?}, clean={clean_start}, \
                 exp={session_expiry}, will={}, takeover={is_takeover})",
                will.is_some()
            ),
        );

        let mut wire = WireClient::connect(self.broker_addrs[broker_idx], version).await;
        let connect_will = will.as_ref().map(|w| WillMessage {
            topic: w.topic.clone(),
            payload: w.payload.clone(),
            qos: w.qos,
            retain: w.retain,
            delay_interval_secs: 0,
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
        if connack.session_present != expected_session_present {
            self.fail(format!(
                "Connect({cid}) session_present mismatch: expected {expected_session_present}, got {}",
                connack.session_present
            ));
        }

        // If this was a takeover, verify old connection was kicked (`0x8E` in v5 / EOF in v3.1.1)
        // and its Will was suppressed!
        if let Some(mut old_live) = self.slots[idx].live.take() {
            if old_live.wire.version == ProtocolVersion::V5 {
                let mut got_taken_over = false;
                for _ in 0..8 {
                    match old_live.wire.recv(Duration::from_secs(3)).await {
                        Some(Packet::Disconnect(d)) => {
                            if d.reason_code != reason::SESSION_TAKEN_OVER {
                                self.fail(format!(
                                    "takeover old conn expected DISCONNECT(0x8E), got {:#x}",
                                    d.reason_code
                                ));
                            }
                            got_taken_over = true;
                            break;
                        }
                        Some(Packet::Publish(_)) => continue,
                        None => break,
                        other => {
                            self.fail(format!("takeover old conn unexpected packet: {other:?}"))
                        }
                    }
                }
                if !got_taken_over {
                    self.fail(format!(
                        "takeover old conn for {cid} did not receive DISCONNECT(0x8E)"
                    ));
                }
            } else {
                // v3.1.1 closes the old socket without DISCONNECT.
                while let Some(Packet::Publish(_)) =
                    old_live.wire.recv(Duration::from_millis(400)).await
                {}
            }
            drop(old_live);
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
    }

    pub(super) async fn step_disconnect(&mut self, step: usize, idx: usize, fire_will_mode: bool) {
        let cid = self.slots[idx].client_id.clone();
        let mut live = self.slots[idx].live.take().unwrap();
        let version = live.wire.version;
        let mut effective_expiry = live.session_expiry;

        let mode_desc = if !fire_will_mode {
            // Clean DISCONNECT(0x00), occasionally overriding v5 Session Expiry Interval to 0.
            let expiry_override =
                if version == ProtocolVersion::V5 && effective_expiry > 0 && self.rng.bool() {
                    effective_expiry = 0;
                    Some(0)
                } else {
                    None
                };
            live.wire
                .send(&Packet::Disconnect(DisconnectPacket {
                    reason_code: reason::NORMAL_DISCONNECTION,
                    session_expiry_interval: expiry_override,
                    ..Default::default()
                }))
                .await;
            format!("DisconnectClean(exp_override={expiry_override:?})")
        } else if version == ProtocolVersion::V5 && self.rng.bool() {
            live.wire
                .send(&Packet::Disconnect(DisconnectPacket {
                    reason_code: reason::DISCONNECT_WITH_WILL,
                    ..Default::default()
                }))
                .await;
            "DisconnectWithWill(0x04)".to_string()
        } else {
            "AbruptTcpDrop".to_string()
        };

        self.log_step(
            step,
            format!(
                "{mode_desc}({cid}, effective_exp={effective_expiry}, will={})",
                live.will.is_some()
            ),
        );

        let will = live.will.take();
        drop(live);

        if effective_expiry == 0 {
            self.slots[idx].session = None;
        }

        // Wait briefly for broker disconnect teardown / Will publication.
        tokio::time::sleep(Duration::from_millis(120)).await;

        if fire_will_mode {
            if let Some(w) = will {
                self.verify_publish_fanout(
                    &cid,
                    &w.topic,
                    &w.payload,
                    w.qos,
                    w.retain,
                    &w.user_properties,
                    None,
                    None,
                    HashMap::new(),
                )
                .await;
            }
        } else {
            // Clean disconnect MUST suppress Will — assert no connected client receives anything.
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
                    "clean disconnect of {cid} leaked unexpected packet to {target_cid}: {pkt:?}"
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
        drop(wire);
        tokio::time::sleep(Duration::from_millis(120)).await;

        // Server-initiated error disconnect MUST fire the Will message!
        self.verify_publish_fanout(
            &probe_cid,
            &will_topic,
            &will_payload,
            QoS::AtLeastOnce,
            false,
            &will_uprops,
            None,
            None,
            HashMap::new(),
        )
        .await;
    }
}
