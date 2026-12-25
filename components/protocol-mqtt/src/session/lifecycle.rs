//! Session lease acquisition, persistent session restore, monotonic cursor flush, and disconnect teardown.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::{TopicFilter, parse_shared_subscription};
use common::types::StreamId;
use log::warn;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::codec::{
    AckPacket, ConnectPacket, Packet, PublishPacket, PublishProperties, QoS, reason,
};
use crate::store::{
    CloseDecision, DisconnectOutcome, InflightStep, LeaseAcquireOutcome, NewWill, PendingClose,
    SessionLease, SocketId,
};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};
use crate::tailer::replay_stream_for_session;

use super::{CURSOR_FLUSH_BATCH_COUNT, MqttRuntime, SessionState};

pub(super) async fn acquire_session_lease(
    rt: &MqttRuntime,
    client_id: &str,
    socket: SocketId,
    connect: &ConnectPacket,
    effective_session_expiry_secs: u32,
) -> Result<LeaseAcquireOutcome, BrokerError> {
    let started = Instant::now();
    let staged = if let Some(w) = &connect.will {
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
        let will = NewWill {
            delay_secs: w.delay_interval_secs,
            message_expiry_secs: w.message_expiry_interval_secs,
            topic: w.topic.clone(),
            meta,
            payload: w.payload.clone(),
        };
        let id = Uuid::new_v4();
        rt.wills.validate(client_id, id, &will)?;
        rt.store
            .reserve_will(client_id, id, will.delay_secs)
            .await?;
        if let Err(e) = rt.wills.stage(client_id, id, &will).await {
            abort_staging(rt, id).await;
            return Err(e);
        }
        Some(id)
    } else {
        None
    };

    let (outcome, commit) = match rt
        .store
        .acquire_connection(
            client_id,
            socket,
            connect.clean_start,
            effective_session_expiry_secs,
            staged,
        )
        .await
    {
        Ok(result) => result,
        Err(e) => {
            if let Some(id) = staged {
                abort_staging(rt, id).await;
            }
            return Err(e);
        }
    };
    if let Err(e) = commit {
        // A lost COMMIT response is not a rollback. Reconcile in the same
        // exact-owner + active UUID transaction used on failed CONNACK. A
        // reservation that never activated remains for the staging reaper.
        cleanup_disconnect(
            rt,
            client_id,
            outcome.lease,
            effective_session_expiry_secs,
            CloseDecision::Trigger,
            vec![],
        )
        .await;
        return Err(e);
    }
    if staged.is_some() {
        rt.ctx
            .metrics
            .record_mqtt_will_activation_latency(started.elapsed());
    }
    Ok(outcome)
}

async fn abort_staging(rt: &MqttRuntime, id: Uuid) {
    if let Err(e) = rt.store.abort_will(id).await {
        warn!("failed to abort Will reservation {id}; reaper will retry: {e}");
    }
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
        rt.active_sessions
            .if_current(&state.client_id, state.socket, || {
                let _ = rt.local_subs.subscribe(&filter_str, sub);
            });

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

/// Commit the decision before draining any workers. Failed closes stay on the
/// local supervised queue with their original time, expiry and final cursors.
pub(super) async fn cleanup_disconnect(
    rt: &MqttRuntime,
    client_id: &str,
    lease: SessionLease,
    expiry_secs: u32,
    decision: CloseDecision,
    cursors: Vec<(StreamId, u64)>,
) {
    let mut close = PendingClose {
        observed: Instant::now(),
        client_id: client_id.to_owned(),
        lease,
        expiry_secs,
        decision,
        cursors,
    };
    rt.active_sessions
        .unregister(client_id, close.lease.socket(), &rt.local_subs);
    loop {
        match rt.store.disconnect_session(&close).await {
            Ok(DisconnectOutcome::Updated {
                ready_will_id: Some(id),
            }) => {
                if let Err(e) = rt.will_coord.dispatch(client_id, id).await {
                    warn!("Will {id} dispatch deferred to sweeper: {e}");
                }
                return;
            }
            Ok(_) => return,
            Err(e) => {
                warn!("MQTT close failed; scheduling retry: {e}");
                match rt.will_coord.retry_close(close).await {
                    Ok(()) => return,
                    // The background worker has stopped for shutdown. Keep
                    // ownership of the decision while this socket drains.
                    Err(pending) => close = pending,
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                rt.ctx
                    .metrics
                    .mqtt_will_close_retries_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub(super) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
