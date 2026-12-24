//! Session lease acquisition, persistent session restore, monotonic cursor flush, and disconnect teardown.

use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::{TopicFilter, parse_shared_subscription};
use common::types::StreamId;
use log::warn;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, ConnectPacket, Packet, PublishPacket, PublishProperties, QoS, reason,
};
use crate::store::{DisconnectOutcome, InflightStep, LeaseAcquireOutcome, NewWill};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};
use crate::tailer::replay_stream_for_session;

use super::{CURSOR_FLUSH_BATCH_COUNT, MqttRuntime, SessionState};

const MAX_DISCONNECT_RETRIES: usize = 8;

pub(super) async fn acquire_session_lease(
    rt: &MqttRuntime,
    client_id: &str,
    conn_id: u64,
    connect: &ConnectPacket,
    effective_session_expiry_secs: u32,
) -> Result<LeaseAcquireOutcome, BrokerError> {
    let local = rt.ctx.registry.local();
    let now_ms = unix_now_ms();

    let will = connect.will.as_ref().map(|w| {
        // MQTT 5.0 §3.1.3.2.4: Keep `expiry_at_ms = None` here and persist relative
        // `message_expiry_secs` so expiry is measured from Will publish time, not CONNECT time!
        let meta = MqttRecordMetadata {
            qos: w.qos as u8,
            retain: w.retain,
            payload_format_indicator: w.payload_format_indicator,
            expiry_at_ms: None,
            content_type: w.content_type.clone(),
            response_topic: w.response_topic.clone(),
            correlation_data: w.correlation_data.clone(),
            user_properties: w.user_properties.clone(),
            publisher_client_id: Some(client_id.to_string()),
        };
        NewWill {
            delay_secs: w.delay_interval_secs,
            message_expiry_secs: w.message_expiry_interval_secs,
            topic: w.topic.clone(),
            meta,
            payload: w.payload.clone(),
        }
    });

    rt.store
        .acquire_session_lease(
            client_id,
            local.broker_id,
            local.incarnation_id,
            conn_id,
            connect.clean_start,
            effective_session_expiry_secs,
            now_ms,
            will.as_ref(),
        )
        .await
}

pub(super) async fn restore_persistent_session<W: tokio::io::AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    disconnected_at_ms: u64,
) -> Result<(), BrokerError> {
    let mut saved_cursors: HashMap<StreamId, u64> = HashMap::new();
    for (sid, ack_offset) in rt.store.list_cursors(&state.client_id).await? {
        saved_cursors.insert(sid, ack_offset);
        state.known_cursors.insert(sid, ack_offset);
        state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .set_floor(ack_offset);
    }

    let now_ms = unix_now_ms();
    for (pkt_id, inf) in rt.store.list_inflight_out(&state.client_id).await? {
        let pkt = match inf.step {
            InflightStep::PublishSent => {
                // Reconstruct full MQTT 5.0 PublishProperties (with decremented Message Expiry
                // Interval) and Subscription Identifiers (`[MQTT-3.3.2-4..20]`, `[MQTT-3.3.4-3]`).
                let Some(mut props) = PublishProperties::from_record_meta(&inf.meta, now_ms) else {
                    // Message expired while client was offline -> delete inflight row & skip.
                    let _ = rt
                        .store
                        .delete_inflight_out(&state.client_id, state.session_epoch, pkt_id)
                        .await;
                    continue;
                };
                props.subscription_identifiers = inf.sub_ids.clone();
                Packet::Publish(PublishPacket {
                    dup: true,
                    qos: QoS::from_u8(inf.qos).unwrap_or(QoS::AtLeastOnce),
                    retain: inf.retain,
                    topic: inf.topic.clone(),
                    packet_id: Some(pkt_id),
                    payload: inf.payload.clone(),
                    properties: props,
                })
            }
            InflightStep::PubrelSent => Packet::PubRel(AckPacket {
                packet_id: pkt_id,
                reason_code: reason::SUCCESS,
                reason_string: None,
            }),
        };
        let sent = crate::codec::write_packet_with_policy(
            writer,
            state.version,
            &pkt,
            state.request_problem_information,
            state.peer_max_packet_size,
        )
        .await
        .unwrap_or(false);
        if !sent {
            // [MQTT-3.1.2-25]: Exceeded peer Maximum Packet Size -> discard and advance cursor.
            let _ = rt
                .store
                .delete_inflight_out(&state.client_id, state.session_epoch, pkt_id)
                .await;
            if let Some(sid) = inf.stream_id {
                record_cursor_advance(rt, state, sid, inf.offset + 1).await;
            }
            continue;
        }
        if let Some(sid) = inf.stream_id {
            state
                .delivered_offsets
                .entry(sid)
                .or_default()
                .mark_delivered(inf.offset);
        }
        state.inflight_out.insert(pkt_id, inf);
        if pkt_id >= state.next_packet_id {
            state.next_packet_id = if pkt_id == u16::MAX { 1 } else { pkt_id + 1 };
        }
    }

    let subs = rt.store.list_subscriptions(&state.client_id).await?;
    let mut catchup_tasks = Vec::new();
    for (filter_str, dsub) in subs {
        state.known_filters.insert(filter_str.clone(), dsub);
        let sub = LocalSubscriber {
            client_id: state.client_id.clone(),
            session_epoch: state.session_epoch,
            max_qos: QoS::from_u8(dsub.max_qos).unwrap_or(QoS::AtLeastOnce),
            no_local: dsub.no_local,
            retain_as_published: dsub.retain_as_published,
            sub_id: dsub.sub_id,
            tx: delivery_tx.clone(),
        };
        let _ = rt.local_subs.subscribe(&filter_str, sub);

        if parse_shared_subscription(&filter_str)
            .ok()
            .flatten()
            .is_none()
            && let Ok(parsed) = TopicFilter::parse(&filter_str)
        {
            catchup_tasks.push((parsed, dsub));
        }
    }

    let _ = rt.ctx.bindings.reload().await;
    let _ = rt.ctx.atg.reload().await;

    for (filter, dsub) in catchup_tasks {
        let streams = rt
            .ctx
            .publish_router
            .resolve_streams_for_filter(&filter)
            .await?;
        let max_qos = QoS::from_u8(dsub.max_qos).unwrap_or(QoS::AtLeastOnce);
        let sub_ids: Vec<u32> = dsub.sub_id.into_iter().collect();
        for (sid, fallback_topic) in streams {
            let filter_floor = rt
                .store
                .get_filter_floor(&state.client_id, filter.as_str(), sid)
                .await
                .ok()
                .flatten()
                .unwrap_or(0);
            let base_offset = if let Some(&cur) = saved_cursors.get(&sid) {
                cur
            } else if disconnected_at_ms > 0 {
                match rt
                    .ctx
                    .log_manager
                    .lookup_offset(sid, disconnected_at_ms as i64)
                    .await
                {
                    Ok((off, _)) if off >= 0 => off as u64,
                    _ => 0,
                }
            } else {
                0
            };
            let from_offset = base_offset.max(filter_floor);

            let _ = replay_stream_for_session(
                &rt.ctx,
                &state.client_id,
                sid,
                fallback_topic.as_deref(),
                from_offset,
                &filter,
                max_qos,
                dsub.no_local,
                dsub.retain_as_published,
                &sub_ids,
                delivery_tx,
            )
            .await;
        }
    }

    Ok(())
}

/// Record a monotonic per-stream cursor advance (never rewinding below `known_cursors[sid]`).
pub(super) async fn record_cursor_advance(
    rt: &MqttRuntime,
    state: &mut SessionState,
    stream_id: StreamId,
    next_offset: u64,
) {
    if state.session_expiry_secs == 0 {
        return;
    }
    let known = state.known_cursors.get(&stream_id).copied().unwrap_or(0);
    if next_offset <= known {
        return;
    }
    let entry = state.pending_cursors.entry(stream_id).or_insert(known);
    if next_offset > *entry {
        *entry = next_offset;
        state.pending_cursor_acks += 1;
    }
    if state.pending_cursor_acks >= CURSOR_FLUSH_BATCH_COUNT {
        flush_pending_cursors(rt, state).await;
    }
}

pub(super) async fn flush_pending_cursors(rt: &MqttRuntime, state: &mut SessionState) {
    if state.pending_cursors.is_empty() {
        return;
    }
    let drained: Vec<(StreamId, u64)> = state.pending_cursors.drain().collect();
    state.pending_cursor_acks = 0;

    let now_ms = unix_now_ms();
    let mut batch = Vec::with_capacity(drained.len());
    for (sid, ack_offset) in drained {
        let known = state.known_cursors.get(&sid).copied().unwrap_or(0);
        if ack_offset <= known {
            continue;
        }
        batch.push((sid, ack_offset));
    }
    if batch.is_empty() {
        return;
    }

    // MQTT-013: Lock `broker_mqtt_session` and verify `session_epoch` inside the cursor upsert
    // transaction; on epoch mismatch, drop pending cursors without mutating the newer session.
    match rt
        .store
        .upsert_cursors_monotonic(&state.client_id, state.session_epoch, &batch, now_ms)
        .await
    {
        Ok(true) => {
            for (sid, ack_offset) in batch {
                state.known_cursors.insert(sid, ack_offset);
            }
        }
        Ok(false) => {
            // Session was taken over; discard pending cursors.
        }
        Err(e) => {
            warn!(
                "failed to flush {} MQTT cursor(s) for '{}' (will retry): {e}",
                batch.len(),
                state.client_id
            );
            for (sid, ack_offset) in batch {
                let entry = state.pending_cursors.entry(sid).or_insert(0);
                if ack_offset > *entry {
                    *entry = ack_offset;
                }
            }
        }
    }
}

/// Transition the session to disconnected in MySQL, retrying transient failures so the session
/// is never left `connected = 1` with an unscheduled Will (`MQTT-011`).
pub(super) async fn cleanup_disconnect(
    rt: &MqttRuntime,
    client_id: &str,
    session_epoch: u64,
    session_expiry_secs: u32,
    clean_disconnect: bool,
) {
    let mut fire_will_immediately = false;
    let mut committed = false;

    for attempt in 0..MAX_DISCONNECT_RETRIES {
        let now_ms = unix_now_ms();
        match rt
            .store
            .disconnect_session(
                client_id,
                session_epoch,
                session_expiry_secs,
                clean_disconnect,
                now_ms,
            )
            .await
        {
            Ok(DisconnectOutcome::Updated {
                fire_will_immediately: immediate,
            }) => {
                fire_will_immediately = immediate;
                committed = true;
                break;
            }
            Ok(DisconnectOutcome::EpochMismatch) => {
                // Another connection legitimately took over this ClientID.
                return;
            }
            Err(e) => {
                warn!(
                    "disconnect_session failed for '{client_id}' (attempt {}/{}): {e}",
                    attempt + 1,
                    MAX_DISCONNECT_RETRIES
                );
                if attempt + 1 < MAX_DISCONNECT_RETRIES {
                    let backoff_ms = 50u64 * (1u64 << attempt.min(3));
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                }
            }
        }
    }

    if !committed {
        warn!(
            "disconnect_session exhausted retries for '{client_id}' (epoch={session_epoch}); \
             orphan recovery will reconcile when broker restarts or expires"
        );
        return;
    }

    let mut will_pending = false;
    if fire_will_immediately
        && rt
            .will_coord
            .fire_will_if_epoch_matches(client_id, session_epoch)
            .await
            .is_err()
    {
        // Leave `broker_mqtt_will` with `fire_at_ms` intact for controller sweeper retry!
        will_pending = true;
    }

    if session_expiry_secs == 0 && !will_pending {
        let _ = rt
            .store
            .delete_disconnected_session_if_epoch(client_id, session_epoch)
            .await;
    }
}

pub(super) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
