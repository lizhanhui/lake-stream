//! Inbound packet handlers (PUBLISH, QoS 1/2 ACKs, SUBSCRIBE, UNSUBSCRIBE, AUTH) and outbound delivery.

use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use broker_core::routing::{TopicFilter, parse_shared_subscription, validate_concrete_topic};
use broker_core::security::{
    AclOperation, AclResource, AuditEvent, AuditOutcome, AuthExchangeStep, ProtocolKind,
};
use bytes::Bytes;
use common::types::StreamId;
use log::warn;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, AuthPacket, DisconnectPacket, Packet, ProtocolVersion, PublishPacket,
    PublishProperties, QoS, SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket,
    reason, write_packet_with_policy,
};
use crate::retained::{ApplyIntentOutcome, RetainedIntent};
use crate::store::{
    CloseDecision, DurableSub, InflightOut, InflightStep, MAX_SHARE_GROUP_BYTES, MAX_TOPIC_BYTES,
    Qos2DeleteOutcome, Qos2InCommit, Qos2ReserveOutcome, Qos2Stage, ShareCursorUpdate,
    SubscribeBatch,
};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};

use super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::{MqttRuntime, Qos0ForwardJob, RetainedStreamJob, SessionState, retained_delivery};

pub(super) enum InboundAction {
    Continue,
    ClientDisconnect(CloseDecision),
    DisconnectWithError {
        reason_code: u8,
        reason_string: Option<String>,
    },
    CloseAbrupt,
}

/// A reservation alone cannot distinguish a lost append reply from no append.
/// Neither a positive PUBREC nor a second append is safe without that evidence.
fn unresolved_qos2(stage: Qos2Stage, pid: u16) -> Option<InboundAction> {
    if stage != Qos2Stage::Reserved {
        return None;
    }
    let message = format!(
        "QoS 2 packet {pid}: publish outcome unknown; reconcile delivery before resetting the session with Clean Start"
    );
    warn!("{message}");
    Some(InboundAction::DisconnectWithError {
        reason_code: reason::UNSPECIFIED_ERROR,
        reason_string: Some(message),
    })
}

/// MQTT 5 Table 3-10 and §3.14.2.2.2. The codec accepts packets from
/// either direction, but only a valid *client* normal close cancels a Will.
fn client_disconnect(
    packet: &DisconnectPacket,
    connect_expiry: u32,
    cap: Option<u32>,
) -> Result<(CloseDecision, Option<u32>), &'static str> {
    if !matches!(packet.reason_code, 0x00 | 0x04 | 0x80..=0x83 | 0x90 | 0x93..=0x99)
        || packet.server_reference.is_some()
    {
        return Err("server-only DISCONNECT reason or property");
    }
    if connect_expiry == 0 && packet.session_expiry_interval.is_some_and(|v| v > 0) {
        return Err("cannot set non-zero session expiry interval after CONNECT set 0");
    }
    let expiry = packet
        .session_expiry_interval
        .map(|v| v.min(cap.unwrap_or(u32::MAX)));
    let decision = if packet.reason_code == reason::NORMAL_DISCONNECTION {
        CloseDecision::Cancel
    } else {
        CloseDecision::Trigger
    };
    Ok((decision, expiry))
}

async fn send_session_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    state: &SessionState,
    packet: &Packet,
) -> std::io::Result<bool> {
    write_packet_with_policy(
        writer,
        state.version,
        packet,
        state.request_problem_information,
        state.peer_max_packet_size,
    )
    .await
}

pub(super) async fn handle_inbound_packet<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    pkt: Packet,
) -> InboundAction {
    match pkt {
        Packet::PingReq => {
            if send_session_packet(writer, state, &Packet::PingResp)
                .await
                .is_err()
            {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::Disconnect(d) => {
            match client_disconnect(
                &d,
                state.connect_expiry_secs,
                rt.ctx.config.mqtt_max_session_expiry_secs,
            ) {
                Ok((decision, expiry)) => {
                    if let Some(expiry) = expiry {
                        state.session_expiry_secs = expiry;
                    }
                    InboundAction::ClientDisconnect(decision)
                }
                Err(message) => InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some(message.into()),
                },
            }
        }
        Packet::Auth(a) => handle_reauth(rt, state, writer, a).await,
        Packet::Publish(mut p) => {
            // [MQTT-3.3.4-6]: Client-to-Server PUBLISH MUST NOT contain Subscription Identifiers.
            if state.version == ProtocolVersion::V5
                && !p.properties.subscription_identifiers.is_empty()
            {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some(
                        "client PUBLISH must not include Subscription Identifier".into(),
                    ),
                };
            }

            // [MQTT-3.2.2-11] / [MQTT-3.2.2-14]: Enforce advertised Maximum QoS and Retain Available.
            let max_qos_cfg = rt.ctx.config.mqtt_max_qos.min(2);
            if (p.qos as u8) > max_qos_cfg {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::QOS_NOT_SUPPORTED,
                    reason_string: Some(format!(
                        "PUBLISH QoS {} exceeds maximum supported QoS {max_qos_cfg}",
                        p.qos as u8
                    )),
                };
            }
            if p.retain && !rt.ctx.config.mqtt_retain_available {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::RETAIN_NOT_SUPPORTED,
                    reason_string: Some("retained messages are not supported".into()),
                };
            }

            // [MQTT-3.3.2-8..12]: Topic Alias bounds and mapping resolution.
            if state.version == ProtocolVersion::V5 {
                if let Some(alias) = p.properties.topic_alias {
                    if alias == 0 || alias > state.server_topic_alias_maximum {
                        return InboundAction::DisconnectWithError {
                            reason_code: reason::TOPIC_ALIAS_INVALID,
                            reason_string: Some(format!(
                                "topic alias {alias} out of allowed range 1..={}",
                                state.server_topic_alias_maximum
                            )),
                        };
                    }
                    if !p.topic.is_empty() {
                        state.inbound_topic_aliases.insert(alias, p.topic.clone());
                    } else if let Some(mapped) = state.inbound_topic_aliases.get(&alias) {
                        p.topic = mapped.clone();
                    } else {
                        return InboundAction::DisconnectWithError {
                            reason_code: reason::PROTOCOL_ERROR,
                            reason_string: Some(format!(
                                "unmapped topic alias {alias} with empty topic name"
                            )),
                        };
                    }
                } else if p.topic.is_empty() {
                    return InboundAction::DisconnectWithError {
                        reason_code: reason::PROTOCOL_ERROR,
                        reason_string: Some("empty topic name without topic alias".into()),
                    };
                }
            }

            if p.topic.len() > MAX_TOPIC_BYTES || validate_concrete_topic(&p.topic).is_err() {
                if let Some(pid) = p.packet_id {
                    let ack = AckPacket {
                        packet_id: pid,
                        reason_code: reason::TOPIC_NAME_INVALID,
                        reason_string: Some(format!(
                            "invalid or overlong topic name (max {MAX_TOPIC_BYTES} bytes)"
                        )),
                    };
                    let resp = if p.qos == QoS::AtLeastOnce {
                        Packet::PubAck(ack)
                    } else {
                        Packet::PubRec(ack)
                    };
                    let _ = send_session_packet(writer, state, &resp).await;
                }
                return InboundAction::Continue;
            }

            // Optional UTF-8 payload validation when Payload Format Indicator = 1 ([MQTT-3.3.2-4]).
            if rt.ctx.config.mqtt_validate_utf8_payload
                && p.properties.payload_format_indicator == Some(1)
                && std::str::from_utf8(&p.payload).is_err()
            {
                if let Some(pid) = p.packet_id {
                    let ack = AckPacket {
                        packet_id: pid,
                        reason_code: reason::PAYLOAD_FORMAT_INVALID,
                        reason_string: Some("payload is not valid UTF-8".into()),
                    };
                    let resp = if p.qos == QoS::AtLeastOnce {
                        Packet::PubAck(ack)
                    } else {
                        Packet::PubRec(ack)
                    };
                    let _ = send_session_packet(writer, state, &resp).await;
                    return InboundAction::Continue;
                }
                return InboundAction::DisconnectWithError {
                    reason_code: reason::PAYLOAD_FORMAT_INVALID,
                    reason_string: Some("QoS 0 payload is not valid UTF-8".into()),
                };
            }

            if !rt.ctx.security.authorizer.is_allow_all()
                && !rt
                    .ctx
                    .security
                    .authorizer
                    .authorize(
                        &state.principal,
                        AclOperation::Write,
                        &AclResource::mqtt_topic(&p.topic),
                    )
                    .await
                    .is_allowed()
            {
                rt.ctx.security.audit.record(AuditEvent {
                    timestamp_ms: AuditEvent::now_ms(),
                    protocol: ProtocolKind::Mqtt,
                    principal: state.principal.clone(),
                    client_host: state.peer_host.clone(),
                    client_id: state.client_id.clone(),
                    action: "PUBLISH".into(),
                    resource: format!("topic:{}", p.topic),
                    outcome: AuditOutcome::Denied,
                    error_code: reason::NOT_AUTHORIZED as i16,
                });
                if let Some(pid) = p.packet_id {
                    if state.version == ProtocolVersion::V5 {
                        let ack = AckPacket {
                            packet_id: pid,
                            reason_code: reason::NOT_AUTHORIZED,
                            reason_string: Some(format!(
                                "not authorized to publish to topic '{}'",
                                p.topic
                            )),
                        };
                        let resp = if p.qos == QoS::AtLeastOnce {
                            Packet::PubAck(ack)
                        } else {
                            Packet::PubRec(ack)
                        };
                        let _ = send_session_packet(writer, state, &resp).await;
                    } else {
                        // MQTT 3.1.1 PUBACK/PUBREC has no reason code; disconnect unauthorized publisher.
                        return InboundAction::CloseAbrupt;
                    }
                }
                return InboundAction::Continue;
            }

            rt.ctx
                .metrics
                .mqtt_publishes_in_total
                .fetch_add(1, Ordering::Relaxed);
            let now_ms = unix_now_ms();
            let meta =
                p.properties
                    .to_record_meta(p.qos, p.retain, now_ms, Some(state.client_id.clone()));

            match p.qos {
                QoS::AtMostOnce => {
                    if p.retain {
                        // Execute retained QoS 0 publishes inline so per-connection ordering is
                        // strictly preserved across QoS 0 and subsequent QoS 0/1/2 retained writes.
                        let topic_for_ret = p.topic.clone();
                        let payload_for_ret = p.payload.clone();
                        let meta_for_ret = meta.clone();
                        match rt
                            .ctx
                            .publish_router
                            .publish_mqtt(MqttPublishInput {
                                topic: p.topic,
                                payload: p.payload,
                                meta,
                            })
                            .await
                        {
                            Ok(_) => {
                                // The route may finish after registration expired.
                                if !rt.ctx.registry.is_registered_alive() {
                                    return InboundAction::CloseAbrupt;
                                }
                                if let Err(e) = rt
                                    .retained
                                    .put_or_delete(&topic_for_ret, payload_for_ret, meta_for_ret)
                                    .await
                                {
                                    warn!(
                                        "mqtt QoS 0 retained put failed on '{topic_for_ret}': {e}"
                                    );
                                }
                            }
                            Err(e) => warn!("mqtt QoS 0 retained publish failed: {e}"),
                        }
                    } else if state
                        .ensure_qos0_tx(rt)
                        .send(Qos0ForwardJob {
                            topic: p.topic,
                            payload: p.payload,
                            meta,
                        })
                        .await
                        .is_err()
                    {
                        return InboundAction::CloseAbrupt;
                    }
                }
                QoS::AtLeastOnce => {
                    let pid = p.packet_id.unwrap_or(1);
                    let topic_for_ret = p.topic.clone();
                    let payload_for_ret = p.payload.clone();
                    let meta_for_ret = meta.clone();
                    let (rc, reason_str) = match rt
                        .ctx
                        .publish_router
                        .publish_mqtt(MqttPublishInput {
                            topic: p.topic,
                            payload: p.payload,
                            meta,
                        })
                        .await
                    {
                        Ok(outcome) => {
                            if !rt.ctx.registry.is_registered_alive() {
                                return InboundAction::CloseAbrupt;
                            }
                            if p.retain
                                && let Err(e) = rt
                                    .retained
                                    .put_or_delete(&topic_for_ret, payload_for_ret, meta_for_ret)
                                    .await
                            {
                                warn!("mqtt retained put failed on '{topic_for_ret}': {e}");
                                (
                                    retained_error_reason_code(&e),
                                    Some(format!("failed to persist retained message: {e}")),
                                )
                            } else if state.version == ProtocolVersion::V5
                                && !outcome.matched_any_subscriber
                            {
                                (reason::NO_MATCHING_SUBSCRIBERS, None)
                            } else {
                                (reason::SUCCESS, None)
                            }
                        }
                        Err(e) => {
                            warn!("mqtt QoS 1 publish failed: {e}");
                            (
                                reason::UNSPECIFIED_ERROR,
                                Some(format!("publish failed: {e}")),
                            )
                        }
                    };
                    // MQTT 3.1.1 PUBACK has no reason code: close on storage failure rather than
                    // falsely acknowledging an unpersisted publish.
                    if state.version == ProtocolVersion::V311 && rc >= 0x80 {
                        return InboundAction::CloseAbrupt;
                    }
                    if send_session_packet(
                        writer,
                        state,
                        &Packet::PubAck(AckPacket {
                            packet_id: pid,
                            reason_code: rc,
                            reason_string: reason_str,
                        }),
                    )
                    .await
                    .is_err()
                    {
                        return InboundAction::CloseAbrupt;
                    }
                }
                QoS::ExactlyOnce => {
                    let pid = p.packet_id.unwrap_or(1);
                    // [MQTT-3.3.4-7]: Enforce server-side Receive Maximum on concurrent unacked QoS 2.
                    if state.version == ProtocolVersion::V5
                        && !state.inbound_qos2_inflight.contains(&pid)
                        && state.inbound_qos2_inflight.len() >= state.server_receive_maximum
                    {
                        return InboundAction::DisconnectWithError {
                            reason_code: reason::RECEIVE_MAXIMUM_EXCEEDED,
                            reason_string: Some(format!(
                                "inbound QoS 2 inflight count exceeded Receive Maximum ({})",
                                state.server_receive_maximum
                            )),
                        };
                    }

                    // MQTT-009 / MQTT-012 / MQTT-013 + M4 durable retained intent:
                    // Reserve the dedup marker BEFORE appending, record `Published` + durable
                    // `RetainedIntent` BEFORE mutating KV, and only transition to `Completed` and
                    // send success `PUBREC` once both stream and retained effects are durable.
                    let (rc, reason_str) = match rt
                        .store
                        .reserve_qos2_in(
                            &state.client_id,
                            state.generation,
                            state.lease_rev,
                            state.session_epoch,
                            pid,
                        )
                        .await
                    {
                        Err(e) => {
                            warn!("mqtt QoS 2 dedup marker reserve failed: {e}");
                            (
                                reason::UNSPECIFIED_ERROR,
                                Some(format!("QoS 2 deduplication write failed: {e}")),
                            )
                        }
                        Ok(Qos2ReserveOutcome::EpochMismatch) => {
                            return InboundAction::CloseAbrupt;
                        }
                        Ok(Qos2ReserveOutcome::AlreadyExists(existing)) => {
                            // If `dup == 0` on an already-active packet ID in v5, report 0x91
                            // (Packet Identifier in use); if `dup == 1` (retransmission), resume
                            // any incomplete retained step before replying PUBREC(0x00).
                            if state.version == ProtocolVersion::V5 && !p.dup {
                                (
                                    reason::PACKET_IDENTIFIER_IN_USE,
                                    Some(format!("packet identifier {pid} is already in use")),
                                )
                            } else if let Some(action) = unresolved_qos2(existing.stage, pid) {
                                return action;
                            } else if existing.stage == Qos2Stage::Completed {
                                state.inbound_qos2_inflight.insert(pid);
                                (reason::SUCCESS, None)
                            } else if p.retain {
                                match complete_qos2_retained(
                                    rt,
                                    state,
                                    Qos2RetainedRequest {
                                        pid,
                                        topic: &p.topic,
                                        payload: p.payload,
                                        props: &p.properties,
                                        existing_intent: existing.retain_intent,
                                        now_ms,
                                        is_retry: true,
                                    },
                                )
                                .await
                                {
                                    Qos2RetainedResult::Completed => {
                                        state.inbound_qos2_inflight.insert(pid);
                                        (reason::SUCCESS, None)
                                    }
                                    Qos2RetainedResult::EpochMismatch => {
                                        return InboundAction::CloseAbrupt;
                                    }
                                    Qos2RetainedResult::Failed(code, msg) => {
                                        warn!(
                                            "mqtt QoS 2 retained retry failed on '{}': {msg}",
                                            p.topic
                                        );
                                        (code, Some(msg))
                                    }
                                }
                            } else {
                                match rt
                                    .store
                                    .complete_qos2_in(
                                        &state.client_id,
                                        state.generation,
                                        state.lease_rev,
                                        pid,
                                    )
                                    .await
                                {
                                    Ok(true) => {
                                        state.inbound_qos2_inflight.insert(pid);
                                        (reason::SUCCESS, None)
                                    }
                                    Ok(false) => return InboundAction::CloseAbrupt,
                                    Err(e) => {
                                        warn!("mqtt QoS 2 completion update failed: {e}");
                                        (
                                            reason::UNSPECIFIED_ERROR,
                                            Some(format!("QoS 2 completion write failed: {e}")),
                                        )
                                    }
                                }
                            }
                        }
                        Ok(Qos2ReserveOutcome::Reserved) => {
                            if !rt.ctx.registry.is_registered_alive() {
                                return InboundAction::CloseAbrupt;
                            }
                            let topic_for_ret = p.topic.clone();
                            let payload_for_ret = p.payload.clone();
                            let props_for_ret = p.properties.clone();
                            match rt
                                .ctx
                                .publish_router
                                .publish_mqtt(MqttPublishInput {
                                    topic: p.topic,
                                    payload: p.payload,
                                    meta,
                                })
                                .await
                            {
                                Ok(outcome) => {
                                    let stream_id =
                                        outcome.canonical_stream_id.unwrap_or(StreamId(0));
                                    let offset = outcome.canonical_offset.unwrap_or(0);
                                    if !p.retain {
                                        match rt
                                            .store
                                            .commit_qos2_in(
                                                &state.client_id,
                                                state.generation,
                                                state.lease_rev,
                                                Qos2InCommit {
                                                    session_epoch: state.session_epoch,
                                                    packet_id: pid,
                                                    stream_id,
                                                    offset,
                                                    stage: Qos2Stage::Completed,
                                                    retain_intent: None,
                                                },
                                            )
                                            .await
                                        {
                                            Ok(false) => return InboundAction::CloseAbrupt,
                                            Err(e) => {
                                                warn!("mqtt QoS 2 dedup commit failed: {e}");
                                                (
                                                    reason::UNSPECIFIED_ERROR,
                                                    Some(format!("QoS 2 dedup commit failed: {e}")),
                                                )
                                            }
                                            Ok(true) => {
                                                state.inbound_qos2_inflight.insert(pid);
                                                if state.version == ProtocolVersion::V5
                                                    && !outcome.matched_any_subscriber
                                                {
                                                    (reason::NO_MATCHING_SUBSCRIBERS, None)
                                                } else {
                                                    (reason::SUCCESS, None)
                                                }
                                            }
                                        }
                                    } else {
                                        // Prepare durable retained intent BEFORE mutating KV,
                                        // recording `Qos2Stage::Published` in SQL so retries never
                                        // double-append to LakeStream even if KV fails here.
                                        let prepared = rt
                                            .retained
                                            .prepare_intent(&topic_for_ret, now_ms)
                                            .await;
                                        let (prepared_intent, prepare_err) = match prepared {
                                            Ok(i) => (Some(i), None),
                                            Err(e) => (None, Some(e)),
                                        };
                                        match rt
                                            .store
                                            .commit_qos2_in(
                                                &state.client_id,
                                                state.generation,
                                                state.lease_rev,
                                                Qos2InCommit {
                                                    session_epoch: state.session_epoch,
                                                    packet_id: pid,
                                                    stream_id,
                                                    offset,
                                                    stage: Qos2Stage::Published,
                                                    retain_intent: prepared_intent,
                                                },
                                            )
                                            .await
                                        {
                                            Ok(false) => return InboundAction::CloseAbrupt,
                                            Err(e) => {
                                                warn!(
                                                    "mqtt QoS 2 published marker commit failed: {e}"
                                                );
                                                (
                                                    reason::UNSPECIFIED_ERROR,
                                                    Some(format!(
                                                        "QoS 2 retained intent persist failed: {e}"
                                                    )),
                                                )
                                            }
                                            Ok(true) => {
                                                if let Some(e) = prepare_err {
                                                    warn!(
                                                        "mqtt QoS 2 retained intent prepare failed on '{topic_for_ret}': {e}"
                                                    );
                                                    (
                                                        retained_error_reason_code(&e),
                                                        Some(format!(
                                                            "failed to prepare retained message: {e}"
                                                        )),
                                                    )
                                                } else {
                                                    match complete_qos2_retained(
                                                        rt,
                                                        state,
                                                        Qos2RetainedRequest {
                                                            pid,
                                                            topic: &topic_for_ret,
                                                            payload: payload_for_ret,
                                                            props: &props_for_ret,
                                                            existing_intent: prepared_intent,
                                                            now_ms,
                                                            is_retry: false,
                                                        },
                                                    )
                                                    .await
                                                    {
                                                        Qos2RetainedResult::Completed => {
                                                            state.inbound_qos2_inflight.insert(pid);
                                                            if state.version == ProtocolVersion::V5
                                                                && !outcome.matched_any_subscriber
                                                            {
                                                                (
                                                                    reason::NO_MATCHING_SUBSCRIBERS,
                                                                    None,
                                                                )
                                                            } else {
                                                                (reason::SUCCESS, None)
                                                            }
                                                        }
                                                        Qos2RetainedResult::EpochMismatch => {
                                                            return InboundAction::CloseAbrupt;
                                                        }
                                                        Qos2RetainedResult::Failed(code, msg) => {
                                                            warn!(
                                                                "mqtt QoS 2 retained put failed on '{topic_for_ret}': {msg}"
                                                            );
                                                            (code, Some(msg))
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                Err(e) => {
                                    // Roll back pending dedup marker because append did not succeed.
                                    let _ = rt
                                        .store
                                        .delete_qos2_in(
                                            &state.client_id,
                                            state.generation,
                                            state.lease_rev,
                                            pid,
                                        )
                                        .await;
                                    warn!("mqtt QoS 2 publish failed: {e}");
                                    (
                                        reason::UNSPECIFIED_ERROR,
                                        Some(format!("publish failed: {e}")),
                                    )
                                }
                            }
                        }
                    };
                    if state.version == ProtocolVersion::V311 && rc >= 0x80 {
                        return InboundAction::CloseAbrupt;
                    }
                    if send_session_packet(
                        writer,
                        state,
                        &Packet::PubRec(AckPacket {
                            packet_id: pid,
                            reason_code: rc,
                            reason_string: reason_str,
                        }),
                    )
                    .await
                    .is_err()
                    {
                        return InboundAction::CloseAbrupt;
                    }
                }
            }
            InboundAction::Continue
        }
        Packet::PubAck(a) => {
            if !complete_outbound_ack(rt, state, a.packet_id).await {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::PubRec(a) => {
            // MQTT 5.0 §3.5.4, §4.9, [MQTT-4.8.2-6]: On PUBREC Reason Code >= 0x80, do NOT send
            // PUBREL; immediately release inflight packet ID & send quota and discard the message.
            if state.version == ProtocolVersion::V5 && a.reason_code >= 0x80 {
                if !complete_outbound_ack(rt, state, a.packet_id).await {
                    return InboundAction::CloseAbrupt;
                }
                return InboundAction::Continue;
            }
            if let Some(inf) = state.inflight_out.get_mut(&a.packet_id) {
                inf.step = InflightStep::PubrelSent;
                if matches!(
                    rt.store
                        .upsert_inflight_out(
                            &state.client_id,
                            state.generation,
                            state.lease_rev,
                            a.packet_id,
                            inf,
                        )
                        .await,
                    Ok(false)
                ) {
                    return InboundAction::CloseAbrupt;
                }
            }
            if send_session_packet(
                writer,
                state,
                &Packet::PubRel(AckPacket {
                    packet_id: a.packet_id,
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                }),
            )
            .await
            .is_err()
            {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::PubRel(a) => {
            state.inbound_qos2_inflight.remove(&a.packet_id);
            let existed = match rt
                .store
                .delete_qos2_in(
                    &state.client_id,
                    state.generation,
                    state.lease_rev,
                    a.packet_id,
                )
                .await
            {
                Ok(Qos2DeleteOutcome::Deleted) => true,
                Ok(Qos2DeleteOutcome::NotFound) | Err(_) => false,
                Ok(Qos2DeleteOutcome::EpochMismatch) => {
                    return InboundAction::CloseAbrupt;
                }
            };
            let (rc, reason_str) = if existed || state.version == ProtocolVersion::V311 {
                (reason::SUCCESS, None)
            } else {
                (
                    reason::PACKET_IDENTIFIER_NOT_FOUND,
                    Some(format!("packet identifier {} not found", a.packet_id)),
                )
            };
            if send_session_packet(
                writer,
                state,
                &Packet::PubComp(AckPacket {
                    packet_id: a.packet_id,
                    reason_code: rc,
                    reason_string: reason_str,
                }),
            )
            .await
            .is_err()
            {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::PubComp(a) => {
            if !complete_outbound_ack(rt, state, a.packet_id).await {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::Subscribe(sub_pkt) => {
            match handle_subscribe(rt, state, writer, delivery_tx, sub_pkt).await {
                Ok(action) => action,
                Err(_) => InboundAction::CloseAbrupt,
            }
        }
        Packet::Unsubscribe(unsub_pkt) => {
            match handle_unsubscribe(rt, state, writer, unsub_pkt).await {
                Ok(action) => action,
                Err(_) => InboundAction::CloseAbrupt,
            }
        }
        // [MQTT-3.1.0-2] & §4.13.1: Second CONNECT or server-only packets from client -> Protocol Error.
        _ => InboundAction::DisconnectWithError {
            reason_code: reason::PROTOCOL_ERROR,
            reason_string: Some("unexpected MQTT control packet on active session".into()),
        },
    }
}

/// Handle post-CONNECT MQTT 5.0 §4.12.1 Re-authentication (`AUTH` `0x19` / `0x18`).
async fn handle_reauth<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    pkt: AuthPacket,
) -> InboundAction {
    let Some(ref expected_method) = state.auth_method else {
        // [MQTT-4.12.0-7]: Client MUST NOT send AUTH if CONNECT had no Authentication Method.
        return InboundAction::DisconnectWithError {
            reason_code: reason::PROTOCOL_ERROR,
            reason_string: Some("AUTH received on connection without Authentication Method".into()),
        };
    };
    if pkt.auth_method.as_deref() != Some(expected_method.as_str()) {
        return InboundAction::DisconnectWithError {
            reason_code: reason::BAD_AUTHENTICATION_METHOD,
            reason_string: Some("AUTH method does not match original Authentication Method".into()),
        };
    }

    let step_res = match pkt.reason_code {
        reason::RE_AUTHENTICATE => {
            let Some(ref enh) = rt.ctx.security.enhanced_authenticator else {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::BAD_AUTHENTICATION_METHOD,
                    reason_string: Some("enhanced authenticator unavailable".into()),
                };
            };
            match enh
                .start(expected_method, pkt.auth_data.as_deref(), &state.peer_host)
                .await
            {
                Ok((sess, step)) => {
                    state.reauth_session = Some(sess);
                    Ok(step)
                }
                Err(e) => Err(e.to_string()),
            }
        }
        reason::CONTINUE_AUTHENTICATION => {
            let Some(ref mut sess) = state.reauth_session else {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some("unexpected AUTH(0x18) with no active re-auth".into()),
                };
            };
            sess.step(pkt.auth_data.as_deref())
                .await
                .map_err(|e| e.to_string())
        }
        _ => {
            return InboundAction::DisconnectWithError {
                reason_code: reason::PROTOCOL_ERROR,
                reason_string: Some("invalid client AUTH reason code".into()),
            };
        }
    };

    match step_res {
        Ok(AuthExchangeStep::Continue { data }) => {
            let resp = Packet::Auth(AuthPacket {
                reason_code: reason::CONTINUE_AUTHENTICATION,
                auth_method: Some(expected_method.clone()),
                auth_data: Some(Bytes::from(data)),
                reason_string: None,
                user_properties: Vec::new(),
            });
            if send_session_packet(writer, state, &resp).await.is_err() {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Ok(AuthExchangeStep::Success {
            principal,
            final_data,
        }) => {
            state.principal = principal;
            state.reauth_session = None;
            let resp = Packet::Auth(AuthPacket {
                reason_code: reason::SUCCESS,
                auth_method: Some(expected_method.clone()),
                auth_data: final_data.map(Bytes::from),
                reason_string: None,
                user_properties: Vec::new(),
            });
            if send_session_packet(writer, state, &resp).await.is_err() {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Ok(AuthExchangeStep::Fail { reason: msg }) | Err(msg) => {
            state.reauth_session = None;
            InboundAction::DisconnectWithError {
                reason_code: reason::NOT_AUTHORIZED,
                reason_string: Some(msg),
            }
        }
    }
}

/// Returns `false` if KV `delete_inflight_out` detected session supersession (`EpochMismatch`).
/// Layer 1 (KV `delete_inflight_out`) ALWAYS executes BEFORE Layer 2 (SQL `upsert_share_cursor`).
async fn complete_outbound_ack(rt: &MqttRuntime, state: &mut SessionState, packet_id: u16) -> bool {
    let was_shared = state.inflight_share_meta.remove(&packet_id);
    let is_shared = was_shared.is_some();
    let Some(inf) = state.inflight_out.remove(&packet_id) else {
        return true;
    };
    if state.session_expiry_secs > 0 || is_shared {
        match rt
            .store
            .delete_inflight_out(
                &state.client_id,
                state.generation,
                state.lease_rev,
                packet_id,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                warn!(
                    "failed to delete MQTT inflight {packet_id} for '{}': {e}",
                    state.client_id
                );
                return true;
            }
        }
    }
    if let Some((group, filter, sid, off)) = was_shared {
        let now_ms = unix_now_ms();
        match rt
            .store
            .upsert_share_cursor(
                &state.client_id,
                state.generation,
                state.lease_rev,
                &ShareCursorUpdate {
                    session_epoch: state.session_epoch,
                    share_group: &group,
                    filter: &filter,
                    stream_id: sid,
                    ack_offset: off + 1,
                    updated_at_ms: now_ms,
                },
            )
            .await
        {
            Ok(false) => return false,
            Ok(true) => {}
            Err(e) => warn!(
                "failed to advance MQTT share cursor for '{}': {e}",
                state.client_id
            ),
        }
    } else if let Some(sid) = inf.stream_id {
        record_cursor_advance(rt, state, sid, inf.offset + 1).await;
    }
    true
}

async fn handle_subscribe<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    pkt: SubscribePacket,
) -> Result<InboundAction, std::io::Error> {
    rt.ctx
        .metrics
        .mqtt_subscribes_total
        .fetch_add(pkt.filters.len() as u64, Ordering::Relaxed);

    // [MQTT-3.8.3-4]: It is a Protocol Error to set No Local = 1 on a Shared Subscription.
    if state.version == ProtocolVersion::V5 {
        for f in &pkt.filters {
            if f.no_local
                && parse_shared_subscription(&f.filter)
                    .ok()
                    .flatten()
                    .is_some()
            {
                return Ok(InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some(
                        "No Local option must not be set on a Shared Subscription".into(),
                    ),
                });
            }
        }
    }

    // [MQTT-3.2.2-10] & capability enforcement (`0xA1`, `0x9E`, `0xA2`).
    let max_qos_cap = QoS::from_u8(rt.ctx.config.mqtt_max_qos.min(2)).unwrap_or(QoS::ExactlyOnce);
    if state.version == ProtocolVersion::V5
        && pkt.subscription_identifier.is_some()
        && !rt.ctx.config.mqtt_sub_id_available
    {
        let reason_codes = vec![reason::SUBSCRIPTION_IDENTIFIERS_NOT_SUPPORTED; pkt.filters.len()];
        send_session_packet(
            writer,
            state,
            &Packet::SubAck(SubAckPacket {
                packet_id: pkt.packet_id,
                reason_codes,
                reason_string: Some("subscription identifiers are not supported".into()),
            }),
        )
        .await?;
        return Ok(InboundAction::Continue);
    }

    let now_ms = unix_now_ms();
    let mut reason_codes = Vec::with_capacity(pkt.filters.len());
    let mut immediate_retained = Vec::new();
    let mut retained_stream_jobs: Vec<RetainedStreamJob> = Vec::new();
    let mut persist_subs: Vec<(String, DurableSub)> = Vec::new();
    let mut persist_cursors: Vec<(StreamId, u64)> = Vec::new();
    let mut persist_filter_floors: Vec<(String, StreamId, u64)> = Vec::new();

    for f in pkt.filters {
        // MQTT-015: Reject overlong topic filter or share group before touching SQL.
        if f.filter.len() > MAX_TOPIC_BYTES {
            reason_codes.push(if state.version == ProtocolVersion::V5 {
                reason::TOPIC_FILTER_INVALID
            } else {
                0x80
            });
            continue;
        }
        let is_shared = match parse_shared_subscription(&f.filter) {
            Ok(Some((group, inner))) => {
                if !rt.ctx.config.mqtt_shared_sub_available {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::SHARED_SUBSCRIPTIONS_NOT_SUPPORTED
                    } else {
                        0x80
                    });
                    continue;
                }
                if group.len() > MAX_SHARE_GROUP_BYTES || inner.len() > MAX_TOPIC_BYTES {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::TOPIC_FILTER_INVALID
                    } else {
                        0x80
                    });
                    continue;
                }
                if !rt.ctx.config.mqtt_wildcard_sub_available
                    && (inner.contains('+') || inner.contains('#'))
                {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED
                    } else {
                        0x80
                    });
                    continue;
                }
                true
            }
            Ok(None) => {
                let Ok(parsed) = TopicFilter::parse(&f.filter) else {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::TOPIC_FILTER_INVALID
                    } else {
                        0x80
                    });
                    continue;
                };
                if !rt.ctx.config.mqtt_wildcard_sub_available && !parsed.is_exact() {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::WILDCARD_SUBSCRIPTIONS_NOT_SUPPORTED
                    } else {
                        0x80
                    });
                    continue;
                }
                false
            }
            Err(_) => {
                reason_codes.push(if state.version == ProtocolVersion::V5 {
                    reason::TOPIC_FILTER_INVALID
                } else {
                    0x80
                });
                continue;
            }
        };

        if !rt.ctx.security.authorizer.is_allow_all()
            && !rt
                .ctx
                .security
                .authorizer
                .authorize(
                    &state.principal,
                    AclOperation::Read,
                    &AclResource::mqtt_filter(&f.filter),
                )
                .await
                .is_allowed()
        {
            let rc = if state.version == ProtocolVersion::V5 {
                reason::NOT_AUTHORIZED
            } else {
                0x80
            };
            rt.ctx.security.audit.record(AuditEvent {
                timestamp_ms: AuditEvent::now_ms(),
                protocol: ProtocolKind::Mqtt,
                principal: state.principal.clone(),
                client_host: state.peer_host.clone(),
                client_id: state.client_id.clone(),
                action: "SUBSCRIBE".into(),
                resource: format!("filter:{}", f.filter),
                outcome: AuditOutcome::Denied,
                error_code: rc as i16,
            });
            reason_codes.push(rc);
            continue;
        }

        let granted_qos = f.max_qos.min_qos(max_qos_cap);
        let existing_sub = state.known_filters.get(&f.filter).copied();
        let dsub = DurableSub {
            max_qos: granted_qos as u8,
            no_local: f.no_local,
            retain_as_published: f.retain_as_published,
            retain_handling: f.retain_handling,
            sub_id: pkt.subscription_identifier,
            subscribed_at_ms: existing_sub.map(|e| e.subscribed_at_ms).unwrap_or(now_ms),
        };
        let existed = state.known_filters.insert(f.filter.clone(), dsub).is_some();

        let local_sub = LocalSubscriber {
            client_id: state.client_id.clone(),
            session_epoch: state.session_epoch,
            max_qos: granted_qos,
            no_local: f.no_local,
            retain_as_published: f.retain_as_published,
            sub_id: pkt.subscription_identifier,
            tx: delivery_tx.clone(),
        };
        let Some(subscribed) =
            rt.active_sessions
                .if_current(&state.client_id, state.socket, || {
                    rt.local_subs.subscribe(&f.filter, local_sub)
                })
        else {
            return Ok(InboundAction::CloseAbrupt);
        };
        if subscribed.is_err() {
            reason_codes.push(0x80);
            continue;
        }

        if state.session_expiry_secs > 0 {
            persist_subs.push((f.filter.clone(), dsub));
            if !existed
                && !is_shared
                && let Ok(parsed) = TopicFilter::parse(&f.filter)
                && let Ok(streams) = rt
                    .ctx
                    .publish_router
                    .resolve_streams_for_filter(&parsed)
                    .await
            {
                for (sid, _) in streams {
                    let already_tracked = state.known_cursors.contains_key(&sid)
                        || rt
                            .store
                            .has_cursor(&state.client_id, state.generation, sid)
                            .await
                            .unwrap_or(false);
                    if let Ok((_, hwm)) = rt.ctx.log_manager.partition_bounds(sid).await {
                        let initial_off = hwm.max(0) as u64;
                        if already_tracked {
                            persist_filter_floors.push((f.filter.clone(), sid, initial_off));
                        } else {
                            state.known_cursors.insert(sid, initial_off);
                            state
                                .delivered_offsets
                                .entry(sid)
                                .or_default()
                                .set_floor(initial_off);
                            persist_cursors.push((sid, initial_off));
                        }
                    }
                }
            }
        }

        reason_codes.push(granted_qos as u8);

        let send_retained = !is_shared
            && rt.ctx.config.mqtt_retain_available
            && match f.retain_handling {
                0 => true,
                1 => !existed,
                _ => false,
            };
        if send_retained && let Ok(parsed) = TopicFilter::parse(&f.filter) {
            match rt.retained.open_query_stream(&parsed).await {
                Ok(mut stream) => {
                    let sub_ids: Vec<u32> = pkt.subscription_identifier.into_iter().collect();
                    match stream.take_single_item_if_done() {
                        Some(None) => {}
                        Some(Some(item)) => {
                            if let Some(delivery) = retained_delivery(
                                item,
                                granted_qos,
                                &sub_ids,
                                f.no_local.then_some(&state.client_id),
                            ) {
                                immediate_retained.push(delivery);
                            }
                        }
                        None => {
                            retained_stream_jobs.push(RetainedStreamJob {
                                stream,
                                granted_qos,
                                sub_ids,
                                no_local_client: f.no_local.then(|| state.client_id.clone()),
                            });
                        }
                    }
                }
                Err(e) => {
                    warn!("mqtt retained query failed on filter '{}': {e}", f.filter);
                    if !existed {
                        rt.active_sessions
                            .if_current(&state.client_id, state.socket, || {
                                rt.local_subs.unsubscribe(&state.client_id, &f.filter)
                            });
                        state.known_filters.remove(&f.filter);
                        if persist_subs.last().is_some_and(|(pf, _)| pf == &f.filter) {
                            persist_subs.pop();
                        }
                    } else if let Some(prev) = existing_sub {
                        state.known_filters.insert(f.filter.clone(), prev);
                    }
                    reason_codes.pop();
                    reason_codes.push(reason::UNSPECIFIED_ERROR);
                    continue;
                }
            }
        }
    }

    if !persist_subs.is_empty() || !persist_cursors.is_empty() || !persist_filter_floors.is_empty()
    {
        match rt
            .store
            .persist_subscribe_batch(
                &state.client_id,
                state.generation,
                state.lease_rev,
                &SubscribeBatch {
                    subs: &persist_subs,
                    cursors: &persist_cursors,
                    filter_floors: &persist_filter_floors,
                    now_ms,
                },
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(InboundAction::CloseAbrupt),
            Err(e) => {
                warn!(
                    "failed to persist MQTT subscribe batch for '{}': {e}",
                    state.client_id
                );
                for (filter, _) in &persist_subs {
                    rt.active_sessions
                        .if_current(&state.client_id, state.socket, || {
                            rt.local_subs.unsubscribe(&state.client_id, filter)
                        });
                    state.known_filters.remove(filter);
                }
                for rc in &mut reason_codes {
                    if *rc < 0x80 {
                        *rc = reason::UNSPECIFIED_ERROR;
                    }
                }
                immediate_retained.clear();
                retained_stream_jobs.clear();
            }
        }
    }

    let suback_reason_string = if reason_codes.iter().any(|&rc| rc >= 0x80) {
        Some("one or more subscription filters were rejected".to_string())
    } else {
        None
    };

    send_session_packet(
        writer,
        state,
        &Packet::SubAck(SubAckPacket {
            packet_id: pkt.packet_id,
            reason_codes,
            reason_string: suback_reason_string,
        }),
    )
    .await?;

    // Fast path: single-item retained responses (exact topics) deliver right after SUBACK.
    for delivery in immediate_retained {
        if delivery.granted_qos != QoS::AtMostOnce && !state.can_send_outbound_qos() {
            state.deferred_outbound.push_back(delivery);
        } else {
            send_outbound_delivery(rt, state, writer, delivery).await?;
        }
    }

    // Stream multi-item / multi-page wildcard retained scans through the bounded per-connection
    // retained worker with end-to-end backpressure.
    for job in retained_stream_jobs {
        if state.ensure_retained_jobs_tx().send(job).await.is_err() {
            return Ok(InboundAction::CloseAbrupt);
        }
    }

    Ok(InboundAction::Continue)
}

async fn handle_unsubscribe<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    pkt: UnsubscribePacket,
) -> Result<InboundAction, std::io::Error> {
    let mut reason_codes = Vec::with_capacity(pkt.filters.len());
    let mut deleted_filters = Vec::new();
    for f in pkt.filters {
        if f.len() > MAX_TOPIC_BYTES {
            reason_codes.push(if state.version == ProtocolVersion::V5 {
                reason::TOPIC_FILTER_INVALID
            } else {
                reason::NO_SUBSCRIPTION_EXISTED
            });
            continue;
        }
        let existed_local = rt
            .active_sessions
            .if_current(&state.client_id, state.socket, || {
                rt.local_subs.unsubscribe(&state.client_id, &f)
            })
            .unwrap_or(false);
        let existed_known = state.known_filters.remove(&f).is_some();
        if existed_local || existed_known {
            deleted_filters.push(f);
            reason_codes.push(reason::SUCCESS);
        } else {
            reason_codes.push(reason::NO_SUBSCRIPTION_EXISTED);
        }
    }
    if !deleted_filters.is_empty() && state.session_expiry_secs > 0 {
        match rt
            .store
            .delete_subscriptions(
                &state.client_id,
                state.generation,
                state.lease_rev,
                &deleted_filters,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => return Ok(InboundAction::CloseAbrupt),
            Err(e) => {
                warn!(
                    "failed to persist MQTT unsubscribe for '{}': {e}",
                    state.client_id
                );
            }
        }
    }
    send_session_packet(
        writer,
        state,
        &Packet::UnsubAck(UnsubAckPacket {
            packet_id: pkt.packet_id,
            reason_codes,
            reason_string: None,
        }),
    )
    .await?;
    Ok(InboundAction::Continue)
}

pub(super) async fn send_outbound_delivery<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery: SessionDelivery,
) -> Result<(), std::io::Error> {
    let is_shared = delivery.share_group.is_some();
    // MQTT 5.0 §4.8.2: Non-shared and Shared subscriptions matching the same message are
    // independent deliveries. Only deduplicate non-shared deliveries against the client's
    // non-shared `delivered_offsets` window so a shared delivery is never suppressed by (or
    // pollutes) an overlapping non-shared subscription on the same stream.
    if !is_shared
        && let Some((sid, off)) = delivery.stream_origin
        && !state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .mark_delivered(off)
    {
        return Ok(());
    }

    let retain_flag = delivery.retain_as_published && delivery.meta.retain;

    // Fast path for high-fanout QoS 0 broadcasts: write the shared pre-encoded MQTT v5 PUBLISH
    // frame directly with zero per-subscriber encoding or BytesMut allocation.
    if let Some(raw) = delivery.preencoded_v5_qos0.as_ref()
        && state.version == ProtocolVersion::V5
        && delivery.granted_qos == QoS::AtMostOnce
        && !retain_flag
        && delivery.sub_ids.is_empty()
        && state.outbound_topic_aliases.is_none()
        && state.request_problem_information
    {
        if state
            .peer_max_packet_size
            .is_some_and(|max| raw.len() > max as usize)
        {
            if !is_shared && let Some((sid, off)) = delivery.stream_origin {
                record_cursor_advance(rt, state, sid, off + 1).await;
            }
            return Ok(());
        }
        use tokio::io::AsyncWriteExt;
        writer.write_all(raw).await?;
        writer.flush().await?;
        if !is_shared && let Some((sid, off)) = delivery.stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }

    let now_ms = unix_now_ms();
    let Some(mut props) = PublishProperties::from_record_metadata(&delivery.meta, now_ms) else {
        return Ok(());
    };
    props.subscription_identifiers = delivery.sub_ids.clone();

    // Outbound Server-to-Client Topic Alias resolution (§3.3.2.3.4): prepare before send and
    // commit ONLY if the packet is actually sent (not discarded by Maximum Packet Size).
    let (wire_topic, wire_alias, alias_is_new) =
        if let Some(ref aliases) = state.outbound_topic_aliases {
            aliases.prepare(&delivery.topic)
        } else {
            (delivery.topic.clone(), None, false)
        };
    props.topic_alias = wire_alias;

    let candidate_pkt_id = if delivery.granted_qos != QoS::AtMostOnce {
        Some(state.alloc_packet_id())
    } else {
        None
    };

    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: delivery.granted_qos,
        retain: retain_flag,
        topic: wire_topic,
        packet_id: candidate_pkt_id,
        payload: delivery.payload.clone(),
        properties: props,
    });

    // [MQTT-3.1.2-24] / [MQTT-3.1.2-25]: Check Maximum Packet Size BEFORE persisting inflight.
    // If oversized, discard without sending and treat delivery as completed (advance cursor).
    let sent = send_session_packet(writer, state, &pkt).await?;
    if !sent {
        if !is_shared && let Some((sid, off)) = delivery.stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }
    if let (Some(aliases), Some(alias)) = (&mut state.outbound_topic_aliases, wire_alias) {
        aliases.commit(&delivery.topic, alias, alias_is_new);
    }

    if let Some(pid) = candidate_pkt_id {
        let inf = InflightOut {
            step: InflightStep::PublishSent,
            qos: delivery.granted_qos as u8,
            retain: retain_flag,
            stream_id: (!is_shared)
                .then(|| delivery.stream_origin.map(|(s, _)| s))
                .flatten(),
            offset: delivery.stream_origin.map(|(_, o)| o).unwrap_or(0),
            topic: delivery.topic,
            metadata: delivery.meta,
            sub_ids: delivery.sub_ids,
            payload: delivery.payload,
        };
        if state.session_expiry_secs > 0 || delivery.share_group.is_some() {
            match rt
                .store
                .upsert_inflight_out(
                    &state.client_id,
                    state.generation,
                    state.lease_rev,
                    pid,
                    &inf,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::BrokenPipe,
                        "MQTT session superseded during inflight persist",
                    ));
                }
                Err(e) => {
                    warn!(
                        "failed to persist MQTT inflight {pid} for '{}': {e}",
                        state.client_id
                    );
                }
            }
        }
        if let (Some((group, filter)), Some((sid, off))) =
            (delivery.share_group, delivery.stream_origin)
        {
            state
                .inflight_share_meta
                .insert(pid, (group, filter, sid, off));
        }
        state.inflight_out.insert(pid, inf);
    } else if !is_shared && let Some((sid, off)) = delivery.stream_origin {
        record_cursor_advance(rt, state, sid, off + 1).await;
    }

    rt.ctx
        .metrics
        .mqtt_publishes_out_total
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
}

fn retained_error_reason_code(err: &BrokerError) -> u8 {
    match err {
        BrokerError::MessageTooLarge { .. } => reason::PACKET_TOO_LARGE,
        _ => reason::UNSPECIFIED_ERROR,
    }
}

enum Qos2RetainedResult {
    Completed,
    EpochMismatch,
    Failed(u8, String),
}

struct Qos2RetainedRequest<'a> {
    pid: u16,
    topic: &'a str,
    payload: Bytes,
    props: &'a PublishProperties,
    existing_intent: Option<RetainedIntent>,
    now_ms: u64,
    is_retry: bool,
}

async fn complete_qos2_retained(
    rt: &MqttRuntime,
    state: &SessionState,
    req: Qos2RetainedRequest<'_>,
) -> Qos2RetainedResult {
    let Qos2RetainedRequest {
        pid,
        topic,
        payload,
        props,
        existing_intent,
        now_ms,
        is_retry,
    } = req;
    let mut intent = match existing_intent {
        Some(i) => i,
        None => {
            let fresh = match rt.retained.prepare_intent(topic, now_ms).await {
                Ok(i) => i,
                Err(e) => {
                    return Qos2RetainedResult::Failed(
                        retained_error_reason_code(&e),
                        format!("failed to prepare retained intent: {e}"),
                    );
                }
            };
            match rt
                .store
                .update_qos2_retain_intent(
                    &state.client_id,
                    state.generation,
                    state.lease_rev,
                    pid,
                    fresh,
                )
                .await
            {
                Ok(true) => fresh,
                Ok(false) => return Qos2RetainedResult::EpochMismatch,
                Err(e) => {
                    return Qos2RetainedResult::Failed(
                        reason::UNSPECIFIED_ERROR,
                        format!("failed to persist retained intent: {e}"),
                    );
                }
            }
        }
    };

    for attempt in 0..8 {
        if !rt.ctx.registry.is_registered_alive() {
            return Qos2RetainedResult::EpochMismatch;
        }
        let meta = props.to_record_meta(
            QoS::ExactlyOnce,
            true,
            intent.timestamp_ms,
            Some(state.client_id.clone()),
        );
        match rt
            .retained
            .apply_intent(topic, payload.clone(), meta, &intent)
            .await
        {
            Ok(ApplyIntentOutcome::Applied(_)) => break,
            Ok(ApplyIntentOutcome::Superseded) if is_retry || attempt == 7 => break,
            Ok(ApplyIntentOutcome::Superseded) => {
                let next = match rt.retained.prepare_intent(topic, intent.timestamp_ms).await {
                    Ok(i) => i,
                    Err(e) => {
                        return Qos2RetainedResult::Failed(
                            retained_error_reason_code(&e),
                            format!("failed to refresh retained intent: {e}"),
                        );
                    }
                };
                match rt
                    .store
                    .update_qos2_retain_intent(
                        &state.client_id,
                        state.generation,
                        state.lease_rev,
                        pid,
                        next,
                    )
                    .await
                {
                    Ok(true) => intent = next,
                    Ok(false) => return Qos2RetainedResult::EpochMismatch,
                    Err(e) => {
                        return Qos2RetainedResult::Failed(
                            reason::UNSPECIFIED_ERROR,
                            format!("failed to update retained intent: {e}"),
                        );
                    }
                }
            }
            Err(e) => {
                return Qos2RetainedResult::Failed(
                    retained_error_reason_code(&e),
                    format!("failed to persist retained message: {e}"),
                );
            }
        }
    }

    match rt
        .store
        .complete_qos2_in(&state.client_id, state.generation, state.lease_rev, pid)
        .await
    {
        Ok(true) => Qos2RetainedResult::Completed,
        Ok(false) => Qos2RetainedResult::EpochMismatch,
        Err(e) => Qos2RetainedResult::Failed(
            reason::UNSPECIFIED_ERROR,
            format!("failed to finalize QoS 2 completion marker: {e}"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dup_never_turns_a_reservation_into_an_ack_or_retained_update() {
        let Some(InboundAction::DisconnectWithError {
            reason_code: reason::UNSPECIFIED_ERROR,
            reason_string: Some(message),
        }) = unresolved_qos2(Qos2Stage::Reserved, 17)
        else {
            panic!("ambiguous retransmission must disconnect without PUBREC");
        };
        assert!(message.contains("17") && message.contains("Clean Start"));
        assert!(unresolved_qos2(Qos2Stage::Published, 17).is_none());
        assert!(unresolved_qos2(Qos2Stage::Completed, 17).is_none());
    }

    #[test]
    fn only_valid_normal_client_disconnect_cancels() {
        let mut packet = DisconnectPacket::default();
        assert_eq!(
            client_disconnect(&packet, 0, None),
            Ok((CloseDecision::Cancel, None))
        );
        for code in [0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x99] {
            packet.reason_code = code;
            assert_eq!(
                client_disconnect(&packet, 0, None),
                Ok((CloseDecision::Trigger, None))
            );
        }
        packet.reason_code = reason::SESSION_TAKEN_OVER;
        assert!(client_disconnect(&packet, 0, None).is_err());
        packet.reason_code = reason::NORMAL_DISCONNECTION;
        packet.server_reference = Some("server".into());
        assert!(client_disconnect(&packet, 0, None).is_err());
    }

    #[test]
    fn expiry_override_validates_original_connect_before_capping() {
        let packet = DisconnectPacket {
            session_expiry_interval: Some(30),
            ..Default::default()
        };
        assert!(client_disconnect(&packet, 0, Some(0)).is_err());
        assert_eq!(
            client_disconnect(&packet, 1, Some(0)),
            Ok((CloseDecision::Cancel, Some(0)))
        );
        assert_eq!(
            client_disconnect(&packet, 1, Some(10)),
            Ok((CloseDecision::Cancel, Some(10)))
        );
    }
}
