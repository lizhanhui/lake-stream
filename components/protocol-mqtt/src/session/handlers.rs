//! Inbound packet handlers (PUBLISH, QoS 1/2 ACKs, SUBSCRIBE, UNSUBSCRIBE) and outbound delivery.

use std::io::Result;
use std::sync::atomic::Ordering;

use broker_core::publish::MqttPublishInput;
use broker_core::routing::{TopicFilter, parse_shared_subscription, validate_concrete_topic};
use broker_core::security::{AclOperation, AclResource, AuditEvent, AuditOutcome, ProtocolKind};
use common::types::StreamId;
use kv_store::KvWriteOp;
use log::warn;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, SubAckPacket,
    SubscribePacket, UnsubAckPacket, UnsubscribePacket, reason, write_packet_with_policy,
};
use crate::keys::{CursorState, DurableSub, InflightIn, InflightOut, InflightStep};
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
) -> Result<()> {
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
            if validate_concrete_topic(&p.topic).is_err() {
                if let Some(pid) = p.packet_id {
                    let ack = AckPacket {
                        packet_id: pid,
                        reason_code: reason::TOPIC_NAME_INVALID,
                        reason_string: Some(format!("invalid topic name '{}'", p.topic)),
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
                    let q2_key = rt.ks.session_qos2_in(&state.client_id, pid);
                    // MQTT-009: Check dedup marker with explicit error propagation, and reserve
                    // the dedup marker BEFORE appending so a failed KV write never causes a
                    // duplicate LakeStream append on retry.
                    let (rc, reason_str) = match rt.ctx.kv.get(&q2_key).await {
                        Err(e) => {
                            warn!("mqtt QoS 2 dedup get failed for '{}': {e}", state.client_id);
                            (
                                reason::UNSPECIFIED_ERROR,
                                Some(format!("QoS 2 deduplication lookup failed: {e}")),
                            )
                        }
                        Ok(Some(_)) => (reason::SUCCESS, None),
                        Ok(None) => {
                            let pending_marker = InflightIn {
                                stream_id: StreamId(0),
                                offset: 0,
                                session_epoch: state.session_epoch,
                            };
                            if let Err(e) =
                                rt.ctx.kv.put(q2_key.clone(), pending_marker.encode()).await
                            {
                                warn!("mqtt QoS 2 dedup marker put failed: {e}");
                                (
                                    reason::UNSPECIFIED_ERROR,
                                    Some(format!("QoS 2 deduplication write failed: {e}")),
                                )
                            } else {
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
                                        let _ = rt.ctx.kv.put(q2_key, final_marker.encode()).await;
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
                                        let _ = rt.ctx.kv.delete(&q2_key).await;
                                        warn!("mqtt QoS 2 publish failed: {e}");
                                        (
                                            reason::UNSPECIFIED_ERROR,
                                            Some(format!("publish failed: {e}")),
                                        )
                                    }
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
                let _ = rt
                    .ctx
                    .kv
                    .put(
                        rt.ks.session_inflight(&state.client_id, a.packet_id),
                        inf.encode(),
                    )
                    .await;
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
            let q2_key = rt.ks.session_qos2_in(&state.client_id, a.packet_id);
            let existed = rt.ctx.kv.get(&q2_key).await.ok().flatten().is_some();
            if existed {
                let _ = rt.ctx.kv.delete(&q2_key).await;
            }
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
        let share_key = rt.ks.share_cursor(&group, &filter, sid);
        let _ = rt
            .ctx
            .kv
            .put(
                share_key,
                CursorState {
                    ack_offset: off + 1,
                    updated_at_ms: now_ms,
                }
                .encode(),
            )
            .await;
    }
    if let Some(inf) = state.inflight_out.remove(&packet_id) {
        let _ = rt
            .ctx
            .kv
            .delete(&rt.ks.session_inflight(&state.client_id, packet_id))
            .await;
        if let Some(sid) = inf.stream_id {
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
    let mut kv_ops = Vec::new();

    for f in pkt.filters {
        let is_shared = match parse_shared_subscription(&f.filter) {
            Ok(Some(_)) => true,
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
            kv_ops.push(KvWriteOp::Put {
                key: rt.ks.session_sub(&state.client_id, &f.filter),
                value: dsub.encode(),
            });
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
                    let cur_key = rt.ks.session_cursor(&state.client_id, sid);
                    let already_tracked = state.known_cursors.contains_key(&sid)
                        || rt.ctx.kv.get(&cur_key).await.ok().flatten().is_some();
                    if let Ok((_, hwm)) = rt.ctx.log_manager.partition_bounds(sid).await {
                        let initial_off = hwm.max(0) as u64;
                        if already_tracked {
                            // Stream is shared with an existing filter: leave shared cursor intact
                            // and record an exact offset floor for this new filter only!
                            kv_ops.push(KvWriteOp::Put {
                                key: rt.ks.session_filter_floor(&state.client_id, &f.filter, sid),
                                value: CursorState {
                                    ack_offset: initial_off,
                                    updated_at_ms: now_ms,
                                }
                                .encode(),
                            });
                        } else {
                            state.known_cursors.insert(sid, initial_off);
                            state
                                .delivered_offsets
                                .entry(sid)
                                .or_default()
                                .set_floor(initial_off);
                            kv_ops.push(KvWriteOp::Put {
                                key: cur_key,
                                value: CursorState {
                                    ack_offset: initial_off,
                                    updated_at_ms: now_ms,
                                }
                                .encode(),
                            });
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

    if !kv_ops.is_empty() {
        let _ = rt.ctx.kv.write_batch(kv_ops).await;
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
    let mut kv_ops = Vec::new();
    for f in pkt.filters {
        let existed_local = rt.local_subs.unsubscribe(&state.client_id, &f);
        let existed_known = state.known_filters.remove(&f).is_some();
        if existed_local || existed_known {
            kv_ops.push(KvWriteOp::Delete {
                key: rt.ks.session_sub(&state.client_id, &f),
            });
            reason_codes.push(reason::SUCCESS);
        } else {
            reason_codes.push(reason::NO_SUBSCRIPTION_EXISTED);
        }
    }
    if !kv_ops.is_empty() {
        let _ = rt.ctx.kv.write_batch(kv_ops).await;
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
                .ctx
                .kv
                .put(rt.ks.session_inflight(&state.client_id, pid), inf.encode())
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
