//! Inbound `PUBLISH` handling for QoS 0, QoS 1, and QoS 2 (persistent and transient paths).

use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use broker_core::publish::MqttPublishInput;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::validate_concrete_topic;
use broker_core::security::{AclOperation, AclResource, AuditEvent, AuditOutcome, ProtocolKind};
use bytes::Bytes;
use common::types::StreamId;
use log::warn;
use tokio::io::AsyncWrite;

use crate::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, reason,
};
use crate::retained::ApplyIntentOutcome;
use crate::store::{
    InflightIn, MAX_TOPIC_BYTES, Qos2InCommit, Qos2ReserveOutcome, Qos2Stage, Qos2UpdateOutcome,
};

use super::super::lifecycle::unix_now_ms;
use super::super::{MqttRuntime, Qos0ForwardJob, SessionState};
use super::{InboundAction, send_session_packet};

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

pub(super) async fn handle_inbound_publish<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    mut p: PublishPacket,
) -> InboundAction {
    // [MQTT-3.3.4-6]: Client-to-Server PUBLISH MUST NOT contain Subscription Identifiers.
    if state.version == ProtocolVersion::V5 && !p.properties.subscription_identifiers.is_empty() {
        return InboundAction::DisconnectWithError {
            reason_code: reason::PROTOCOL_ERROR,
            reason_string: Some("client PUBLISH must not include Subscription Identifier".into()),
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
        && !Box::pin(rt.ctx.security.authorizer.authorize(
            &state.principal,
            AclOperation::Write,
            &AclResource::mqtt_topic(&p.topic),
        ))
        .await
        .is_allowed()
    {
        let event = AuditEvent {
            timestamp_ms: AuditEvent::now_ms(),
            protocol: ProtocolKind::Mqtt,
            principal: state.principal.clone(),
            client_host: state.peer_host.clone(),
            client_id: state.client_id.clone(),
            action: "PUBLISH".into(),
            resource: format!("topic:{}", p.topic),
            outcome: AuditOutcome::Denied,
            error_code: reason::NOT_AUTHORIZED as i16,
        };
        rt.ctx.security.audit.record(event);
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
    let meta = p
        .properties
        .to_record_meta(p.qos, p.retain, now_ms, Some(state.client_id.clone()));

    match p.qos {
        QoS::AtMostOnce => handle_qos0_publish(rt, state, p, meta).await,
        QoS::AtLeastOnce => Box::pin(handle_qos1_publish(rt, state, writer, p, meta)).await,
        QoS::ExactlyOnce => Box::pin(handle_qos2_publish(rt, state, writer, p, meta, now_ms)).await,
    }
}

async fn handle_qos0_publish(
    rt: &MqttRuntime,
    state: &mut SessionState,
    p: PublishPacket,
    meta: MqttRecordMetadata,
) -> InboundAction {
    if p.retain {
        return Box::pin(handle_qos0_retained_publish(rt, p, meta)).await;
    }
    let job = Qos0ForwardJob {
        topic: p.topic,
        payload: p.payload,
        meta,
    };
    if !state.enqueue_qos0(rt, job).await {
        return InboundAction::CloseAbrupt;
    }
    InboundAction::Continue
}

async fn handle_qos0_retained_publish(
    rt: &MqttRuntime,
    p: PublishPacket,
    meta: MqttRecordMetadata,
) -> InboundAction {
    // Execute retained QoS 0 publishes inline so per-connection ordering is
    // strictly preserved across QoS 0 and subsequent QoS 0/1/2 retained writes.
    let topic_for_ret = p.topic.clone();
    let payload_for_ret = p.payload.clone();
    let meta_for_ret = meta.clone();
    let input = MqttPublishInput {
        topic: p.topic,
        payload: p.payload,
        meta,
    };
    match rt.ctx.publish_router.publish_mqtt(input).await {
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
                warn!("mqtt QoS 0 retained put failed on '{topic_for_ret}': {e}");
            }
        }
        Err(e) => warn!("mqtt QoS 0 retained publish failed: {e}"),
    }
    InboundAction::Continue
}

async fn handle_qos1_publish<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &SessionState,
    writer: &mut W,
    p: PublishPacket,
    meta: MqttRecordMetadata,
) -> InboundAction {
    let pid = p.packet_id.unwrap_or(1);
    let retain_data = p
        .retain
        .then(|| (p.topic.clone(), p.payload.clone(), meta.clone()));
    let input = MqttPublishInput {
        topic: p.topic,
        payload: p.payload,
        meta,
    };
    let (rc, reason_str) = match rt.ctx.publish_router.publish_mqtt(input).await {
        Ok(outcome) => {
            if !rt.ctx.registry.is_registered_alive() {
                return InboundAction::CloseAbrupt;
            }
            if let Some((topic_for_ret, payload_for_ret, meta_for_ret)) = retain_data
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
            } else if state.version == ProtocolVersion::V5 && !outcome.matched_any_subscriber {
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
    let puback = Packet::PubAck(AckPacket {
        packet_id: pid,
        reason_code: rc,
        reason_string: reason_str,
    });
    if send_session_packet(writer, state, &puback).await.is_err() {
        return InboundAction::CloseAbrupt;
    }
    InboundAction::Continue
}

async fn handle_qos2_publish<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    p: PublishPacket,
    meta: MqttRecordMetadata,
    now_ms: u64,
) -> InboundAction {
    let pid = p.packet_id.unwrap_or(1);
    // [MQTT-3.3.4-7] & §4.9: Enforce server-side Receive Maximum on concurrent unacked QoS 2
    // packets received on the current Network Connection.
    if state.version == ProtocolVersion::V5
        && !state.inbound_qos2_counts_for_quota(pid)
        && state.conn_inbound_qos2_count >= state.server_receive_maximum
    {
        return InboundAction::DisconnectWithError {
            reason_code: reason::RECEIVE_MAXIMUM_EXCEEDED,
            reason_string: Some(format!(
                "inbound QoS 2 inflight count exceeded Receive Maximum ({})",
                state.server_receive_maximum
            )),
        };
    }

    let (rc, reason_str) = if state.session_expiry_secs == 0 {
        match handle_qos2_transient(rt, state, pid, p, meta).await {
            Qos2PublishStep::Ack(rc, reason_str) => (rc, reason_str),
            Qos2PublishStep::Action(action) => return action,
        }
    } else {
        match handle_qos2_persistent(rt, state, pid, p, meta, now_ms).await {
            Qos2PublishStep::Ack(rc, reason_str) => (rc, reason_str),
            Qos2PublishStep::Action(action) => return action,
        }
    };

    if state.version == ProtocolVersion::V311 && rc >= 0x80 {
        return InboundAction::CloseAbrupt;
    }
    let pubrec = Packet::PubRec(AckPacket {
        packet_id: pid,
        reason_code: rc,
        reason_string: reason_str,
    });
    if send_session_packet(writer, state, &pubrec).await.is_err() {
        return InboundAction::CloseAbrupt;
    }
    InboundAction::Continue
}

enum Qos2PublishStep {
    Ack(u8, Option<String>),
    Action(InboundAction),
}

/// Fast path for non-persistent sessions (`session_expiry_secs == 0`): session state cannot
/// survive disconnect, so deduplication stays strictly in memory with zero `NS_SESSION` KV ops.
async fn handle_qos2_transient(
    rt: &MqttRuntime,
    state: &mut SessionState,
    pid: u16,
    p: PublishPacket,
    meta: MqttRecordMetadata,
) -> Qos2PublishStep {
    if state.inbound_qos2_inflight.contains_key(&pid) {
        if state.version == ProtocolVersion::V5 && !p.dup {
            return Qos2PublishStep::Ack(
                reason::PACKET_IDENTIFIER_IN_USE,
                Some(format!("packet identifier {pid} is already in use")),
            );
        }
        return Qos2PublishStep::Ack(reason::SUCCESS, None);
    }
    if !rt.ctx.registry.is_registered_alive() {
        return Qos2PublishStep::Action(InboundAction::CloseAbrupt);
    }
    let retain_data = p
        .retain
        .then(|| (p.topic.clone(), p.payload.clone(), meta.clone()));
    let input = MqttPublishInput {
        topic: p.topic,
        payload: p.payload,
        meta,
    };
    match rt.ctx.publish_router.publish_mqtt(input).await {
        Ok(outcome) => {
            if !rt.ctx.registry.is_registered_alive() {
                return Qos2PublishStep::Action(InboundAction::CloseAbrupt);
            }
            if let Some((topic_for_ret, payload_for_ret, meta_for_ret)) = retain_data
                && let Err(e) = rt
                    .retained
                    .put_or_delete(&topic_for_ret, payload_for_ret, meta_for_ret)
                    .await
            {
                warn!("mqtt QoS 2 transient retained put failed on '{topic_for_ret}': {e}");
                return Qos2PublishStep::Ack(
                    retained_error_reason_code(&e),
                    Some(format!("failed to persist retained message: {e}")),
                );
            }
            state.insert_inbound_qos2(pid, None, true);
            if state.version == ProtocolVersion::V5 && !outcome.matched_any_subscriber {
                Qos2PublishStep::Ack(reason::NO_MATCHING_SUBSCRIBERS, None)
            } else {
                Qos2PublishStep::Ack(reason::SUCCESS, None)
            }
        }
        Err(e) => {
            warn!("mqtt QoS 2 transient publish failed: {e}");
            Qos2PublishStep::Ack(
                reason::UNSPECIFIED_ERROR,
                Some(format!("publish failed: {e}")),
            )
        }
    }
}

/// Durable QoS 2 path for persistent sessions (`session_expiry_secs > 0`):
/// Reserve the dedup marker BEFORE appending, record `Published` + durable `RetainedIntent`
/// BEFORE mutating retained KV, and cache the `NS_SESSION` `Q` revision so subsequent
/// `complete_qos2_in` / `delete_qos2_in` skip KV GET probes.
async fn handle_qos2_persistent(
    rt: &MqttRuntime,
    state: &mut SessionState,
    pid: u16,
    p: PublishPacket,
    meta: MqttRecordMetadata,
    now_ms: u64,
) -> Qos2PublishStep {
    match rt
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
            Qos2PublishStep::Ack(
                reason::UNSPECIFIED_ERROR,
                Some(format!("QoS 2 deduplication write failed: {e}")),
            )
        }
        Ok(Qos2ReserveOutcome::EpochMismatch) => {
            Qos2PublishStep::Action(InboundAction::CloseAbrupt)
        }
        Ok(Qos2ReserveOutcome::AlreadyExists(existing, existing_rev)) => {
            // If `dup == 0` on an already-active packet ID in v5, report 0x91
            // (Packet Identifier in use); if `dup == 1` (retransmission), resume
            // any incomplete retained step before replying PUBREC(0x00).
            if state.version == ProtocolVersion::V5 && !p.dup {
                return Qos2PublishStep::Ack(
                    reason::PACKET_IDENTIFIER_IN_USE,
                    Some(format!("packet identifier {pid} is already in use")),
                );
            }
            if let Some(action) = unresolved_qos2(existing.stage, pid) {
                return Qos2PublishStep::Action(action);
            }
            if existing.stage == Qos2Stage::Completed {
                state.insert_inbound_qos2(pid, Some(existing_rev), true);
                return Qos2PublishStep::Ack(reason::SUCCESS, None);
            }
            if p.retain {
                let retained_req = Qos2RetainedRequest {
                    pid,
                    topic: &p.topic,
                    payload: p.payload,
                    props: &p.properties,
                    marker: existing,
                    marker_rev: existing_rev,
                    now_ms,
                    is_retry: true,
                };
                match complete_qos2_retained(rt, state, retained_req).await {
                    Qos2RetainedResult::Completed { kv_rev } => {
                        state.insert_inbound_qos2(pid, kv_rev, true);
                        Qos2PublishStep::Ack(reason::SUCCESS, None)
                    }
                    Qos2RetainedResult::EpochMismatch => {
                        Qos2PublishStep::Action(InboundAction::CloseAbrupt)
                    }
                    Qos2RetainedResult::Failed(code, msg) => {
                        warn!("mqtt QoS 2 retained retry failed on '{}': {msg}", p.topic);
                        Qos2PublishStep::Ack(code, Some(msg))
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
                        Some((existing, existing_rev)),
                    )
                    .await
                {
                    Ok(Qos2UpdateOutcome::Updated(new_rev)) => {
                        state.insert_inbound_qos2(pid, Some(new_rev), true);
                        Qos2PublishStep::Ack(reason::SUCCESS, None)
                    }
                    Ok(Qos2UpdateOutcome::NotFoundLive) => {
                        state.insert_inbound_qos2(pid, None, true);
                        Qos2PublishStep::Ack(reason::SUCCESS, None)
                    }
                    Ok(Qos2UpdateOutcome::EpochMismatch) => {
                        Qos2PublishStep::Action(InboundAction::CloseAbrupt)
                    }
                    Err(e) => {
                        warn!("mqtt QoS 2 completion update failed: {e}");
                        Qos2PublishStep::Ack(
                            reason::UNSPECIFIED_ERROR,
                            Some(format!("QoS 2 completion write failed: {e}")),
                        )
                    }
                }
            }
        }
        Ok(Qos2ReserveOutcome::Reserved(reserved_rev)) => {
            if !rt.ctx.registry.is_registered_alive() {
                return Qos2PublishStep::Action(InboundAction::CloseAbrupt);
            }
            let retain_data = p.retain.then(|| (p.topic.clone(), p.payload.clone()));
            let input = MqttPublishInput {
                topic: p.topic,
                payload: p.payload,
                meta,
            };
            if let Some((topic_for_ret, payload_for_ret)) = retain_data {
                // Overlap the `NS_NORMAL` retained generation read with the LakeStream append.
                let (publish_res, prepared) = tokio::join!(
                    rt.ctx.publish_router.publish_mqtt(input),
                    rt.retained.prepare_intent(&topic_for_ret, now_ms),
                );
                let outcome = match publish_res {
                    Ok(o) => o,
                    Err(e) => {
                        rollback_reserved_qos2(rt, state, pid, reserved_rev).await;
                        warn!("mqtt QoS 2 publish failed: {e}");
                        return Qos2PublishStep::Ack(
                            reason::UNSPECIFIED_ERROR,
                            Some(format!("publish failed: {e}")),
                        );
                    }
                };
                let stream_id = outcome.canonical_stream_id.unwrap_or(StreamId(0));
                let offset = outcome.canonical_offset.unwrap_or(0);
                let (prepared_intent, prepare_err) = match prepared {
                    Ok(i) => (Some(i), None),
                    Err(e) => (None, Some(e)),
                };
                let commit = Qos2InCommit {
                    session_epoch: state.session_epoch,
                    packet_id: pid,
                    stream_id,
                    offset,
                    stage: Qos2Stage::Published,
                    retain_intent: prepared_intent,
                };
                let published_rev = match rt
                    .store
                    .commit_qos2_in(&state.client_id, state.generation, state.lease_rev, commit)
                    .await
                {
                    Ok(Some(rev)) => rev,
                    Ok(None) => return Qos2PublishStep::Action(InboundAction::CloseAbrupt),
                    Err(e) => {
                        warn!("mqtt QoS 2 published marker commit failed: {e}");
                        return Qos2PublishStep::Ack(
                            reason::UNSPECIFIED_ERROR,
                            Some(format!("QoS 2 retained intent persist failed: {e}")),
                        );
                    }
                };
                if let Some(e) = prepare_err {
                    warn!("mqtt QoS 2 retained intent prepare failed on '{topic_for_ret}': {e}");
                    return Qos2PublishStep::Ack(
                        retained_error_reason_code(&e),
                        Some(format!("failed to prepare retained message: {e}")),
                    );
                }
                let published_marker = InflightIn {
                    stream_id,
                    offset,
                    session_epoch: state.session_epoch,
                    stage: Qos2Stage::Published,
                    retain_intent: prepared_intent,
                };
                let retained_req = Qos2RetainedRequest {
                    pid,
                    topic: &topic_for_ret,
                    payload: payload_for_ret,
                    props: &p.properties,
                    marker: published_marker,
                    marker_rev: published_rev,
                    now_ms,
                    is_retry: false,
                };
                match complete_qos2_retained(rt, state, retained_req).await {
                    Qos2RetainedResult::Completed { kv_rev } => {
                        state.insert_inbound_qos2(pid, kv_rev, true);
                        if state.version == ProtocolVersion::V5 && !outcome.matched_any_subscriber {
                            Qos2PublishStep::Ack(reason::NO_MATCHING_SUBSCRIBERS, None)
                        } else {
                            Qos2PublishStep::Ack(reason::SUCCESS, None)
                        }
                    }
                    Qos2RetainedResult::EpochMismatch => {
                        Qos2PublishStep::Action(InboundAction::CloseAbrupt)
                    }
                    Qos2RetainedResult::Failed(code, msg) => {
                        warn!("mqtt QoS 2 retained put failed on '{topic_for_ret}': {msg}");
                        Qos2PublishStep::Ack(code, Some(msg))
                    }
                }
            } else {
                let outcome = match rt.ctx.publish_router.publish_mqtt(input).await {
                    Ok(o) => o,
                    Err(e) => {
                        rollback_reserved_qos2(rt, state, pid, reserved_rev).await;
                        warn!("mqtt QoS 2 publish failed: {e}");
                        return Qos2PublishStep::Ack(
                            reason::UNSPECIFIED_ERROR,
                            Some(format!("publish failed: {e}")),
                        );
                    }
                };
                let stream_id = outcome.canonical_stream_id.unwrap_or(StreamId(0));
                let offset = outcome.canonical_offset.unwrap_or(0);
                let commit = Qos2InCommit {
                    session_epoch: state.session_epoch,
                    packet_id: pid,
                    stream_id,
                    offset,
                    stage: Qos2Stage::Completed,
                    retain_intent: None,
                };
                match rt
                    .store
                    .commit_qos2_in(&state.client_id, state.generation, state.lease_rev, commit)
                    .await
                {
                    Ok(None) => Qos2PublishStep::Action(InboundAction::CloseAbrupt),
                    Err(e) => {
                        warn!("mqtt QoS 2 dedup commit failed: {e}");
                        Qos2PublishStep::Ack(
                            reason::UNSPECIFIED_ERROR,
                            Some(format!("QoS 2 dedup commit failed: {e}")),
                        )
                    }
                    Ok(Some(completed_rev)) => {
                        state.insert_inbound_qos2(pid, Some(completed_rev), true);
                        if state.version == ProtocolVersion::V5 && !outcome.matched_any_subscriber {
                            Qos2PublishStep::Ack(reason::NO_MATCHING_SUBSCRIBERS, None)
                        } else {
                            Qos2PublishStep::Ack(reason::SUCCESS, None)
                        }
                    }
                }
            }
        }
    }
}

async fn rollback_reserved_qos2(
    rt: &MqttRuntime,
    state: &SessionState,
    pid: u16,
    reserved_rev: u64,
) {
    // Roll back pending dedup marker because append did not succeed.
    let _ = rt
        .store
        .delete_qos2_in(
            &state.client_id,
            state.generation,
            state.lease_rev,
            pid,
            Some(reserved_rev),
        )
        .await;
}

fn retained_error_reason_code(err: &BrokerError) -> u8 {
    match err {
        BrokerError::MessageTooLarge { .. } => reason::PACKET_TOO_LARGE,
        _ => reason::UNSPECIFIED_ERROR,
    }
}

enum Qos2RetainedResult {
    Completed { kv_rev: Option<u64> },
    EpochMismatch,
    Failed(u8, String),
}

struct Qos2RetainedRequest<'a> {
    pid: u16,
    topic: &'a str,
    payload: Bytes,
    props: &'a PublishProperties,
    marker: InflightIn,
    marker_rev: u64,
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
        mut marker,
        mut marker_rev,
        now_ms,
        is_retry,
    } = req;
    let mut known_rev = Some(marker_rev);
    let mut intent = match marker.retain_intent {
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
                    known_rev.map(|rev| (marker, rev)),
                )
                .await
            {
                Ok(Qos2UpdateOutcome::Updated(new_rev)) => {
                    marker.retain_intent = Some(fresh);
                    marker_rev = new_rev;
                    known_rev = Some(marker_rev);
                    fresh
                }
                Ok(Qos2UpdateOutcome::NotFoundLive) => {
                    marker.retain_intent = Some(fresh);
                    known_rev = None;
                    fresh
                }
                Ok(Qos2UpdateOutcome::EpochMismatch) => return Qos2RetainedResult::EpochMismatch,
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
                        known_rev.map(|rev| (marker, rev)),
                    )
                    .await
                {
                    Ok(Qos2UpdateOutcome::Updated(new_rev)) => {
                        marker.retain_intent = Some(next);
                        marker_rev = new_rev;
                        known_rev = Some(marker_rev);
                        intent = next;
                    }
                    Ok(Qos2UpdateOutcome::NotFoundLive) => {
                        marker.retain_intent = Some(next);
                        known_rev = None;
                        intent = next;
                    }
                    Ok(Qos2UpdateOutcome::EpochMismatch) => {
                        return Qos2RetainedResult::EpochMismatch;
                    }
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
        .complete_qos2_in(
            &state.client_id,
            state.generation,
            state.lease_rev,
            pid,
            known_rev.map(|rev| (marker, rev)),
        )
        .await
    {
        Ok(Qos2UpdateOutcome::Updated(new_rev)) => Qos2RetainedResult::Completed {
            kv_rev: Some(new_rev),
        },
        Ok(Qos2UpdateOutcome::NotFoundLive) => Qos2RetainedResult::Completed { kv_rev: None },
        Ok(Qos2UpdateOutcome::EpochMismatch) => Qos2RetainedResult::EpochMismatch,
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
}
