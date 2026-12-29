//! Inbound `SUBSCRIBE` and `UNSUBSCRIBE` packet handlers.

use std::sync::atomic::Ordering;

use broker_core::routing::{TopicFilter, parse_shared_subscription};
use broker_core::security::{AclOperation, AclResource, AuditEvent, AuditOutcome, ProtocolKind};
use common::types::StreamId;
use log::warn;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::codec::{
    Packet, ProtocolVersion, QoS, SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket,
    reason,
};
use crate::store::{DurableSub, MAX_SHARE_GROUP_BYTES, MAX_TOPIC_BYTES, SubscribeBatch};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};

use super::super::lifecycle::unix_now_ms;
use super::super::{MqttRuntime, RetainedStreamJob, SessionState, retained_delivery};
use super::{InboundAction, send_outbound_delivery, send_session_packet};

pub(super) async fn handle_subscribe<W: AsyncWrite + Unpin>(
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
        let suback = Packet::SubAck(SubAckPacket {
            packet_id: pkt.packet_id,
            reason_codes,
            reason_string: Some("subscription identifiers are not supported".into()),
        });
        send_session_packet(writer, state, &suback).await?;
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
        // MQTT-015: Reject overlong topic filter or share group before touching KV.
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
            let event = AuditEvent {
                timestamp_ms: AuditEvent::now_ms(),
                protocol: ProtocolKind::Mqtt,
                principal: state.principal.clone(),
                client_host: state.peer_host.clone(),
                client_id: state.client_id.clone(),
                action: "SUBSCRIBE".into(),
                resource: format!("filter:{}", f.filter),
                outcome: AuditOutcome::Denied,
                error_code: rc as i16,
            };
            rt.ctx.security.audit.record(event);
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
        let batch = SubscribeBatch {
            subs: &persist_subs,
            cursors: &persist_cursors,
            filter_floors: &persist_filter_floors,
            now_ms,
        };
        match rt
            .store
            .persist_subscribe_batch(&state.client_id, state.generation, state.lease_rev, &batch)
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

    let suback = Packet::SubAck(SubAckPacket {
        packet_id: pkt.packet_id,
        reason_codes,
        reason_string: suback_reason_string,
    });
    send_session_packet(writer, state, &suback).await?;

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

pub(super) async fn handle_unsubscribe<W: AsyncWrite + Unpin>(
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
    let unsuback = Packet::UnsubAck(UnsubAckPacket {
        packet_id: pkt.packet_id,
        reason_codes,
        reason_string: None,
    });
    send_session_packet(writer, state, &unsuback).await?;
    Ok(InboundAction::Continue)
}
