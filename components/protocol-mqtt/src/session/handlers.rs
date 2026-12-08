//! Inbound packet handlers (PUBLISH, QoS 1/2 ACKs, SUBSCRIBE, UNSUBSCRIBE) and outbound delivery.

use std::sync::atomic::Ordering;

use broker_core::publish::MqttPublishInput;
use broker_core::routing::{TopicFilter, parse_shared_subscription, validate_concrete_topic};
use broker_core::security::{AclOperation, AclResource, AuditEvent, AuditOutcome, ProtocolKind};
use common::types::StreamId;
use log::warn;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, reason, write_packet_with_policy,
};
use crate::store::{
    DurableSub, InflightIn, InflightOut, InflightStep, MAX_SHARE_GROUP_BYTES, MAX_TOPIC_BYTES,
    Qos2DeleteOutcome, Qos2ReserveOutcome,
};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};

use super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::{MqttRuntime, Qos0ForwardJob, SessionState};

pub(super) enum InboundAction {
    Continue,
    GracefulDisconnect { fire_will: bool },
    CloseAbrupt,
}

async fn send_session_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    state: &SessionState,
    packet: &Packet,
) -> std::io::Result<()> {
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
            if let Some(new_exp) = d.session_expiry_interval
                && !(state.session_expiry_secs == 0 && new_exp > 0)
            {
                state.session_expiry_secs = new_exp;
            }
            InboundAction::GracefulDisconnect {
                fire_will: d.reason_code == reason::DISCONNECT_WITH_WILL,
            }
        }
        Packet::Publish(mut p) => {
            if state.version == ProtocolVersion::V5
                && let Some(alias) = p.properties.topic_alias
            {
                if alias == 0 {
                    return InboundAction::CloseAbrupt;
                }
                if !p.topic.is_empty() {
                    state.inbound_topic_aliases.insert(alias, p.topic.clone());
                } else if let Some(mapped) = state.inbound_topic_aliases.get(&alias) {
                    p.topic = mapped.clone();
                } else {
                    return InboundAction::CloseAbrupt;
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
                rt.ctx.security.audit.record(AuditEvent::now(
                    ProtocolKind::Mqtt,
                    state.principal.clone(),
                    state.peer_host.clone(),
                    state.client_id.clone(),
                    "PUBLISH",
                    format!("topic:{}", p.topic),
                    AuditOutcome::Denied,
                    reason::NOT_AUTHORIZED as i16,
                ));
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
                    // Enqueue onto the per-session ordered QoS 0 pipeline (bounded backpressure).
                    if state
                        .qos0_tx
                        .send(Qos0ForwardJob {
                            topic: p.topic,
                            payload: p.payload,
                            meta,
                            retain: p.retain,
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
                        Ok(_) => {
                            if p.retain
                                && let Err(e) = rt
                                    .retained
                                    .put_or_delete(&topic_for_ret, payload_for_ret, meta_for_ret)
                                    .await
                            {
                                warn!("mqtt retained put failed on '{topic_for_ret}': {e}");
                                (
                                    reason::UNSPECIFIED_ERROR,
                                    Some(format!("failed to persist retained message: {e}")),
                                )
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
                    // MQTT-009 / MQTT-012 / MQTT-013: Atomically fence on `session_epoch` and
                    // reserve the dedup marker with a plain `INSERT` BEFORE appending so a failed
                    // SQL write, duplicate packet ID (`1062`), or kicked zombie session can never
                    // clobber an existing marker or cause a duplicate LakeStream append.
                    let (rc, reason_str) = match rt
                        .store
                        .reserve_qos2_in(&state.client_id, state.session_epoch, pid)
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
                        Ok(Qos2ReserveOutcome::AlreadyExists) => (reason::SUCCESS, None),
                        Ok(Qos2ReserveOutcome::Reserved) => {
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
                                Ok(outcome) => {
                                    let final_marker = InflightIn {
                                        stream_id: outcome
                                            .canonical_stream_id
                                            .unwrap_or(StreamId(0)),
                                        offset: outcome.canonical_offset.unwrap_or(0),
                                        session_epoch: state.session_epoch,
                                    };
                                    match rt
                                        .store
                                        .commit_qos2_in(
                                            &state.client_id,
                                            state.session_epoch,
                                            pid,
                                            final_marker,
                                        )
                                        .await
                                    {
                                        Ok(false) => {
                                            return InboundAction::CloseAbrupt;
                                        }
                                        Err(e) => {
                                            warn!("mqtt QoS 2 dedup commit failed: {e}");
                                        }
                                        Ok(true) => {}
                                    }
                                    if p.retain
                                        && let Err(e) = rt
                                            .retained
                                            .put_or_delete(
                                                &topic_for_ret,
                                                payload_for_ret,
                                                meta_for_ret,
                                            )
                                            .await
                                    {
                                        warn!(
                                            "mqtt QoS 2 retained put failed on '{topic_for_ret}': {e}"
                                        );
                                    }
                                    (reason::SUCCESS, None)
                                }
                                Err(e) => {
                                    // Roll back pending dedup marker because append did not succeed.
                                    let _ = rt
                                        .store
                                        .delete_qos2_in(&state.client_id, state.session_epoch, pid)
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
            complete_outbound_ack(rt, state, a.packet_id).await;
            InboundAction::Continue
        }
        Packet::PubRec(a) => {
            if let Some(inf) = state.inflight_out.get_mut(&a.packet_id) {
                inf.step = InflightStep::PubrelSent;
                if matches!(
                    rt.store
                        .upsert_inflight_out(
                            &state.client_id,
                            state.session_epoch,
                            a.packet_id,
                            inf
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
            let existed = match rt
                .store
                .delete_qos2_in(&state.client_id, state.session_epoch, a.packet_id)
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
            complete_outbound_ack(rt, state, a.packet_id).await;
            InboundAction::Continue
        }
        Packet::Subscribe(sub_pkt) => {
            if handle_subscribe(rt, state, writer, delivery_tx, sub_pkt)
                .await
                .is_err()
            {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::Unsubscribe(unsub_pkt) => {
            if handle_unsubscribe(rt, state, writer, unsub_pkt)
                .await
                .is_err()
            {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        _ => InboundAction::CloseAbrupt,
    }
}

async fn complete_outbound_ack(rt: &MqttRuntime, state: &mut SessionState, packet_id: u16) {
    if let Some((group, filter, sid, off)) = state.inflight_share_meta.remove(&packet_id) {
        let now_ms = unix_now_ms();
        let _ = rt
            .store
            .upsert_share_cursor(
                &state.client_id,
                state.session_epoch,
                &group,
                &filter,
                sid,
                off + 1,
                now_ms,
            )
            .await;
    }
    if let Some(inf) = state.inflight_out.remove(&packet_id) {
        let still_owner = rt
            .store
            .delete_inflight_out(&state.client_id, state.session_epoch, packet_id)
            .await
            .unwrap_or(true);
        if still_owner && let Some(sid) = inf.stream_id {
            record_cursor_advance(rt, state, sid, inf.offset + 1).await;
        }
    }
}

async fn handle_subscribe<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    pkt: SubscribePacket,
) -> Result<(), std::io::Error> {
    rt.ctx
        .metrics
        .mqtt_subscribes_total
        .fetch_add(pkt.filters.len() as u64, Ordering::Relaxed);

    let now_ms = unix_now_ms();
    let mut reason_codes = Vec::with_capacity(pkt.filters.len());
    let mut retained_to_send = Vec::new();
    let mut persist_subs: Vec<(String, DurableSub)> = Vec::new();
    let mut persist_cursors: Vec<(StreamId, u64, u64)> = Vec::new();
    let mut persist_filter_floors: Vec<(String, StreamId, u64, u64)> = Vec::new();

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
                if group.len() > MAX_SHARE_GROUP_BYTES || inner.len() > MAX_TOPIC_BYTES {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::TOPIC_FILTER_INVALID
                    } else {
                        0x80
                    });
                    continue;
                }
                true
            }
            Ok(None) => {
                if TopicFilter::parse(&f.filter).is_err() {
                    reason_codes.push(if state.version == ProtocolVersion::V5 {
                        reason::TOPIC_FILTER_INVALID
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
            rt.ctx.security.audit.record(AuditEvent::now(
                ProtocolKind::Mqtt,
                state.principal.clone(),
                state.peer_host.clone(),
                state.client_id.clone(),
                "SUBSCRIBE",
                format!("filter:{}", f.filter),
                AuditOutcome::Denied,
                rc as i16,
            ));
            reason_codes.push(rc);
            continue;
        }

        let existing_sub = state.known_filters.get(&f.filter).copied();
        let dsub = DurableSub {
            max_qos: f.max_qos as u8,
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
            max_qos: f.max_qos,
            no_local: f.no_local,
            retain_as_published: f.retain_as_published,
            sub_id: pkt.subscription_identifier,
            tx: delivery_tx.clone(),
        };
        if rt.local_subs.subscribe(&f.filter, local_sub).is_err() {
            reason_codes.push(0x80);
            continue;
        }

        if state.session_expiry_secs > 0 {
            persist_subs.push((f.filter.clone(), dsub));
            // MQTT-010: Seed current HWM ONLY for streams that do NOT already have a cursor for
            // this client, so adding a second filter on a shared ATG stream NEVER overwrites or
            // rewinds an older filter's ack frontier!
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
                            .has_cursor(&state.client_id, sid)
                            .await
                            .unwrap_or(false);
                    if let Ok((_, hwm)) = rt.ctx.log_manager.partition_bounds(sid).await {
                        let initial_off = hwm.max(0) as u64;
                        if already_tracked {
                            // Stream is shared with an existing filter: leave shared cursor intact
                            // and record an exact offset floor for this new filter only!
                            persist_filter_floors.push((
                                f.filter.clone(),
                                sid,
                                initial_off,
                                now_ms,
                            ));
                        } else {
                            state.known_cursors.insert(sid, initial_off);
                            state
                                .delivered_offsets
                                .entry(sid)
                                .or_default()
                                .set_floor(initial_off);
                            persist_cursors.push((sid, initial_off, now_ms));
                        }
                    }
                }
            }
        }

        reason_codes.push(f.max_qos as u8);

        let send_retained = !is_shared
            && match f.retain_handling {
                0 => true,
                1 => !existed,
                _ => false,
            };
        if send_retained
            && let Ok(parsed) = TopicFilter::parse(&f.filter)
            && let Ok(items) = rt.retained.query(&parsed).await
        {
            for item in items {
                let msg_qos = QoS::from_u8(item.meta.qos).unwrap_or(QoS::AtMostOnce);
                retained_to_send.push((
                    item,
                    f.max_qos.min_qos(msg_qos),
                    pkt.subscription_identifier
                        .into_iter()
                        .collect::<Vec<u32>>(),
                ));
            }
        }
    }

    if !persist_subs.is_empty() || !persist_cursors.is_empty() || !persist_filter_floors.is_empty()
    {
        let _ = rt
            .store
            .persist_subscribe_batch(
                &state.client_id,
                state.session_epoch,
                &persist_subs,
                &persist_cursors,
                &persist_filter_floors,
            )
            .await;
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

    // Deliver retained messages immediately while respecting peer_receive_maximum; defer any
    // excess QoS 1/2 retained messages onto `state.deferred_outbound` until PUBACK/PUBCOMP arrives.
    for (item, granted_qos, sub_ids) in retained_to_send {
        let mut meta = item.meta;
        meta.retain = true;
        let delivery = SessionDelivery {
            topic: item.topic,
            payload: item.payload,
            meta,
            granted_qos,
            retain_as_published: true,
            sub_ids,
            stream_origin: None,
            share_group: None,
            publisher_client_id: None,
        };
        if granted_qos != QoS::AtMostOnce && !state.can_send_outbound_qos() {
            state.deferred_outbound.push_back(delivery);
        } else {
            send_outbound_delivery(rt, state, writer, delivery).await?;
        }
    }

    Ok(())
}

async fn handle_unsubscribe<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    pkt: UnsubscribePacket,
) -> Result<(), std::io::Error> {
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
        let existed_local = rt.local_subs.unsubscribe(&state.client_id, &f);
        let existed_known = state.known_filters.remove(&f).is_some();
        if existed_local || existed_known {
            deleted_filters.push(f);
            reason_codes.push(reason::SUCCESS);
        } else {
            reason_codes.push(reason::NO_SUBSCRIPTION_EXISTED);
        }
    }
    if !deleted_filters.is_empty() {
        let _ = rt
            .store
            .delete_subscriptions(&state.client_id, state.session_epoch, &deleted_filters)
            .await;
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
    .await
}

pub(super) async fn send_outbound_delivery<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery: SessionDelivery,
) -> Result<(), std::io::Error> {
    if let Some((sid, off)) = delivery.stream_origin
        && !state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .mark_delivered(off)
    {
        return Ok(());
    }

    let now_ms = unix_now_ms();
    let Some(mut props) = PublishProperties::from_record_meta(&delivery.meta, now_ms) else {
        return Ok(());
    };
    props.subscription_identifiers = delivery.sub_ids;

    let retain_flag = delivery.retain_as_published && delivery.meta.retain;
    let pkt_id = if delivery.granted_qos != QoS::AtMostOnce {
        let pid = state.alloc_packet_id();
        let inf = InflightOut {
            step: InflightStep::PublishSent,
            qos: delivery.granted_qos as u8,
            retain: retain_flag,
            stream_id: delivery.stream_origin.map(|(s, _)| s),
            offset: delivery.stream_origin.map(|(_, o)| o).unwrap_or(0),
            topic: delivery.topic.clone(),
            payload: delivery.payload.clone(),
        };
        if state.session_expiry_secs > 0 || delivery.share_group.is_some() {
            let _ = rt
                .store
                .upsert_inflight_out(&state.client_id, state.session_epoch, pid, &inf)
                .await;
        }
        if let (Some((group, filter)), Some((sid, off))) =
            (delivery.share_group, delivery.stream_origin)
        {
            state
                .inflight_share_meta
                .insert(pid, (group, filter, sid, off));
        }
        state.inflight_out.insert(pid, inf);
        Some(pid)
    } else {
        if let Some((sid, off)) = delivery.stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        None
    };

    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: delivery.granted_qos,
        retain: retain_flag,
        topic: delivery.topic,
        packet_id: pkt_id,
        payload: delivery.payload,
        properties: props,
    });
    send_session_packet(writer, state, &pkt).await?;
    rt.ctx
        .metrics
        .mqtt_publishes_out_total
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
}
