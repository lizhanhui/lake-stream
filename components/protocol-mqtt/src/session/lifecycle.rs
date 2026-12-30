//! Session lease acquisition, persistent session restore, monotonic cursor flush, and disconnect teardown.

use std::collections::HashMap;
use std::ops::Range;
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
    CloseDecision, DisconnectOutcome, DurableSub, InflightOut, InflightStep, LeaseAcquireOutcome,
    NewWill, PendingClose, SessionLease, SocketId, StoredInflightOut,
};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};
use crate::tailer::{SessionReplayTarget, read_payload_at_offset, replay_stream_for_session};

use super::{
    CURSOR_FLUSH_BATCH_COUNT, MqttRuntime, OutboundInflightEntry, PendingInflightResend,
    SessionState,
};

pub(super) async fn acquire_session_lease(
    rt: &MqttRuntime,
    client_id: &str,
    socket: SocketId,
    connect: &ConnectPacket,
    effective_session_expiry_secs: u32,
) -> Result<LeaseAcquireOutcome, BrokerError> {
    let started = Instant::now();
    let (staged, staging_deadline) = if let Some(w) = &connect.will {
        // MQTT 5.0 §3.1.3.2.4: Keep `expiry_at_ms = None` here and persist relative
        // `message_expiry_secs` so expiry is measured from Will publish time, not CONNECT time!
        let metadata = MqttRecordMetadata {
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
            metadata,
            payload: w.payload.clone(),
        };
        let id = Uuid::new_v4();
        rt.wills.validate(client_id, id, &will)?;
        let deadline = Instant::now() + Duration::from_secs(25);
        rt.store
            .reserve_will(client_id, id, will.delay_secs)
            .await?;
        if let Err(e) = rt.wills.stage(client_id, id, &will).await {
            abort_staging(rt, client_id, id).await;
            return Err(e);
        }
        (Some((id, will.delay_secs)), Some(deadline))
    } else {
        (None, None)
    };

    let (outcome, commit) = match rt
        .store
        .acquire_connection(
            client_id,
            socket,
            connect.clean_start,
            effective_session_expiry_secs,
            staged,
            staging_deadline,
        )
        .await
    {
        Ok(result) => result,
        Err(e) => {
            if let Some((id, _)) = staged {
                abort_staging(rt, client_id, id).await;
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
            Instant::now(),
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

async fn abort_staging(rt: &MqttRuntime, client_id: &str, id: Uuid) {
    match rt.store.abort_will(client_id, id).await {
        Ok(true) => rt.will_coord.notify_cleanup(client_id),
        Ok(false) => {}
        Err(e) => warn!("failed to abort Will reservation {id}; reaper will retry: {e}"),
    }
}

/// Inflight retransmissions come first. Then drain this bounded queue before
/// live deliveries, while the connection loop continues reading ACKs and EOF.
pub(super) struct OfflineReplay {
    rx: mpsc::Receiver<SessionDelivery>,
    worker: tokio::task::JoinHandle<()>,
}

struct ReplayStream {
    id: StreamId,
    fallback_topic: Option<String>,
    offsets: Range<u64>,
}

struct ReplayFilter {
    filter: TopicFilter,
    sub: DurableSub,
    streams: Vec<ReplayStream>,
}

impl OfflineReplay {
    fn start<F>(produce: impl FnOnce(mpsc::Sender<SessionDelivery>) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (tx, rx) = mpsc::channel(16);
        let worker = tokio::spawn(produce(tx));
        Self { rx, worker }
    }
}

impl Drop for OfflineReplay {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

pub(super) async fn next_delivery(
    replay: &mut Option<OfflineReplay>,
    live: &mut Option<mpsc::Receiver<SessionDelivery>>,
) -> Option<SessionDelivery> {
    if let Some(active) = replay {
        if let Some(delivery) = active.rx.recv().await {
            return Some(delivery);
        }
        *replay = None;
    }
    match live.as_mut() {
        Some(rx) => rx.recv().await,
        None => std::future::pending().await,
    }
}

pub(super) fn try_next_delivery(
    replay: &mut Option<OfflineReplay>,
    live: &mut Option<mpsc::Receiver<SessionDelivery>>,
) -> Option<SessionDelivery> {
    if let Some(active) = replay {
        match active.rx.try_recv() {
            Ok(delivery) => return Some(delivery),
            Err(mpsc::error::TryRecvError::Disconnected) => *replay = None,
            Err(mpsc::error::TryRecvError::Empty) => return None,
        }
    }
    live.as_mut().and_then(|rx| rx.try_recv().ok())
}

pub(super) async fn restore_persistent_session<W: tokio::io::AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    disconnected_at_ms: u64,
) -> Result<Option<OfflineReplay>, BrokerError> {
    for (sid, ack_offset) in rt
        .store
        .list_cursors(&state.client_id, state.generation)
        .await?
    {
        state.known_cursors.insert(sid, ack_offset);
        state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .set_floor(ack_offset);
    }

    let now_ms = unix_now_ms();
    for StoredInflightOut {
        packet_id: pkt_id,
        inflight: mut inf,
        chunk_count,
        record_ref,
    } in rt
        .store
        .list_inflight_out(&state.client_id, state.generation)
        .await?
    {
        match inf.step {
            InflightStep::PublishSent => {
                // `RecordRef` is strictly QoS 1-only (enforced by `InflightOutManifest`), so a
                // retention-trimmed offset can be discarded cleanly (`[MQTT-4.3.2-5]`); QoS 2
                // rows are always self-contained in `NS_SESSION` (`[MQTT-4.3.3-7]`, `[MQTT-4.4.0-1]`).
                if let Some(sr) = record_ref {
                    match read_payload_at_offset(&rt.ctx, sr.stream_id, sr.offset, sr.payload_len)
                        .await
                    {
                        Ok(Some(bytes)) => inf.payload = bytes,
                        Ok(None) | Err(BrokerError::OffsetOutOfRange { .. }) => {
                            warn!(
                                "MQTT inflight stream ref ({}, {}) unavailable for '{}'; discarding pkt {pkt_id}",
                                sr.stream_id.0, sr.offset, state.client_id
                            );
                            let _ = rt
                                .store
                                .delete_inflight_out(
                                    &state.client_id,
                                    state.generation,
                                    state.lease_rev,
                                    pkt_id,
                                    Some(chunk_count),
                                )
                                .await;
                            if let Some(sid) = inf.stream_id {
                                record_cursor_advance(rt, state, sid, inf.offset + 1).await;
                            }
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                }
                if let Some(sid) = inf.stream_id {
                    state
                        .delivered_offsets
                        .entry(sid)
                        .or_default()
                        .mark_delivered(inf.offset);
                }
                if pkt_id >= state.next_packet_id {
                    state.next_packet_id = if pkt_id == u16::MAX { 1 } else { pkt_id + 1 };
                }
                if state.can_send_outbound_qos() {
                    let _ =
                        send_restored_publish(rt, state, writer, pkt_id, inf, chunk_count, now_ms)
                            .await;
                } else {
                    // Client reconnected with a smaller Receive Maximum (`[MQTT-4.9.0-2]`):
                    // preserve original Packet ID and resend as soon as quota is replenished.
                    state
                        .deferred_inflight_resends
                        .push_back(PendingInflightResend {
                            packet_id: pkt_id,
                            inflight: inf,
                            chunk_count,
                        });
                }
            }
            InflightStep::PubrelSent => {
                // §4.9: Retransmitting PUBREL on a new connection does NOT consume send quota.
                let pkt = Packet::PubRel(AckPacket {
                    packet_id: pkt_id,
                    reason_code: reason::SUCCESS,
                    reason_string: None,
                });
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
                    let _ = rt
                        .store
                        .delete_inflight_out(
                            &state.client_id,
                            state.generation,
                            state.lease_rev,
                            pkt_id,
                            Some(chunk_count),
                        )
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
                state.inflight_out.insert(
                    pkt_id,
                    OutboundInflightEntry {
                        inflight: inf,
                        persisted_chunks: Some(chunk_count),
                    },
                );
                if pkt_id >= state.next_packet_id {
                    state.next_packet_id = if pkt_id == u16::MAX { 1 } else { pkt_id + 1 };
                }
            }
        }
    }

    // Restore inbound QoS 2 markers + KV revisions so post-reconnect PUBREL skips the
    // GET probe. Per §4.9, Receive Maximum resets on each new Network Connection, so
    // restored rows do NOT consume the new connection's `server_receive_maximum` quota.
    for (pkt_id, _marker, kv_rev) in rt
        .store
        .list_qos2_in(&state.client_id, state.generation)
        .await?
    {
        state.insert_inbound_qos2(pkt_id, Some(kv_rev), false);
    }

    let subs = rt
        .store
        .list_subscriptions(&state.client_id, state.generation)
        .await?;
    let mut catchup_tasks = Vec::new();
    let delivery_tx = (!subs.is_empty()).then(|| state.ensure_delivery_tx());
    for (filter_str, dsub) in subs {
        state.known_filters.insert(filter_str.clone(), dsub);
        let sub = LocalSubscriber {
            client_id: state.client_id.clone(),
            session_epoch: state.session_epoch,
            max_qos: QoS::from_u8(dsub.max_qos).unwrap_or(QoS::AtLeastOnce),
            no_local: dsub.no_local,
            retain_as_published: dsub.retain_as_published,
            sub_id: dsub.sub_id,
            tx: delivery_tx
                .as_ref()
                .expect("delivery_tx initialized for non-empty subs")
                .clone(),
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

    if catchup_tasks.is_empty() {
        return Ok(None);
    }
    // Live subscriptions are installed. Snapshot both ends of every replay
    // range before accepting SUBSCRIBE/UNSUBSCRIBE; a blocked worker must not
    // follow a growing stream with the old subscription after UNSUBACK.
    let _ = rt.ctx.bindings.reload().await;
    let _ = rt.ctx.atg.reload().await;
    let mut cutoffs = HashMap::new();
    let mut snapshot = Vec::new();
    for (filter, dsub) in catchup_tasks {
        let streams = rt
            .ctx
            .publish_router
            .resolve_streams_for_filter(&filter)
            .await?;
        let mut ranges = Vec::new();
        for (sid, fallback_topic) in streams {
            let end = if let Some(&end) = cutoffs.get(&sid) {
                end
            } else {
                let (_, high) = rt.ctx.log_manager.partition_bounds(sid).await?;
                let end = high.max(0) as u64;
                cutoffs.insert(sid, end);
                end
            };
            let filter_floor = rt
                .store
                .get_filter_floor(&state.client_id, state.generation, filter.as_str(), sid)
                .await?
                .unwrap_or(0);
            let base_offset = if let Some(&cur) = state.known_cursors.get(&sid) {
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
            if from_offset < end {
                ranges.push(ReplayStream {
                    id: sid,
                    fallback_topic,
                    offsets: from_offset..end,
                });
            }
        }
        if !ranges.is_empty() {
            snapshot.push(ReplayFilter {
                filter,
                sub: dsub,
                streams: ranges,
            });
        }
    }

    if snapshot.is_empty() {
        return Ok(None);
    }
    let ctx = rt.ctx.clone();
    let client_id = state.client_id.clone();
    Ok(Some(OfflineReplay::start(|tx| async move {
        for ReplayFilter {
            filter,
            sub,
            streams,
        } in snapshot
        {
            let max_qos = QoS::from_u8(sub.max_qos).unwrap_or(QoS::AtLeastOnce);
            let sub_ids: Vec<u32> = sub.sub_id.into_iter().collect();
            for stream in streams {
                let target = SessionReplayTarget {
                    client_id: &client_id,
                    stream_id: stream.id,
                    fallback_routing_topic: stream.fallback_topic.as_deref(),
                    offsets: stream.offsets,
                    filter: &filter,
                    max_qos,
                    no_local: sub.no_local,
                    retain_as_published: sub.retain_as_published,
                    sub_ids: &sub_ids,
                };
                replay_stream_for_session(&ctx, target, &tx).await;
            }
        }
    })))
}

/// Retransmit one restored `PublishSent` packet (`[MQTT-4.3.3-7]`, `[MQTT-4.4.0-1]`).
/// Message expiry MUST NOT discard an already-sent packet; remaining interval saturates at `0`.
async fn send_restored_publish<W: tokio::io::AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    pkt_id: u16,
    inf: InflightOut,
    chunk_count: u32,
    now_ms: u64,
) -> Result<(), std::io::Error> {
    let mut props = PublishProperties::from_record_metadata_for_retry(&inf.metadata, now_ms);
    props.subscription_identifiers = inf.sub_ids.clone();
    let pkt = Packet::Publish(PublishPacket {
        dup: true,
        qos: QoS::from_u8(inf.qos).unwrap_or(QoS::AtLeastOnce),
        retain: inf.retain,
        topic: inf.topic.clone(),
        packet_id: Some(pkt_id),
        payload: inf.payload.clone(),
        properties: props,
    });
    let sent = crate::codec::write_packet_with_policy(
        writer,
        state.version,
        &pkt,
        state.request_problem_information,
        state.peer_max_packet_size,
    )
    .await?;
    if !sent {
        // [MQTT-3.1.2-25]: Exceeded peer Maximum Packet Size -> discard and advance cursor.
        let _ = rt
            .store
            .delete_inflight_out(
                &state.client_id,
                state.generation,
                state.lease_rev,
                pkt_id,
                Some(chunk_count),
            )
            .await;
        if let Some(sid) = inf.stream_id {
            record_cursor_advance(rt, state, sid, inf.offset + 1).await;
        }
        return Ok(());
    }
    state.consume_outbound_quota(1);
    state.inflight_out.insert(
        pkt_id,
        OutboundInflightEntry {
            inflight: inf,
            persisted_chunks: Some(chunk_count),
        },
    );
    Ok(())
}

/// Drain restored `PublishSent` packets that were deferred behind a smaller reconnect
/// `Receive Maximum` (`[MQTT-4.4.0-1]`, `[MQTT-4.9.0-2]`).
pub(super) async fn drain_deferred_inflight_resends<W: tokio::io::AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
) -> Result<(), std::io::Error> {
    while state.can_send_outbound_qos()
        && let Some(pending) = state.deferred_inflight_resends.pop_front()
    {
        let now_ms = unix_now_ms();
        send_restored_publish(
            rt,
            state,
            writer,
            pending.packet_id,
            pending.inflight,
            pending.chunk_count,
            now_ms,
        )
        .await?;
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
    match Box::pin(rt.store.upsert_cursors_monotonic(
        &state.client_id,
        state.generation,
        state.lease_rev,
        &batch,
        now_ms,
    ))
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
    observed: Instant,
    cursors: Vec<(StreamId, u64)>,
) {
    let close = PendingClose {
        observed,
        client_id: client_id.to_owned(),
        lease,
        expiry_secs,
        decision,
        cursors,
    };
    // Unregister locally BEFORE acquiring a close semaphore permit so live deliveries stop
    // immediately even when thousands of sockets drop simultaneously.
    rt.active_sessions
        .unregister(client_id, close.lease.socket(), &rt.local_subs);
    loop {
        let close_result = {
            let _permit = rt.close_semaphore.acquire().await;
            rt.store.disconnect_session(&close).await
        };
        match close_result {
            Ok(DisconnectOutcome::Updated {
                ready_will_id,
                purge_enqueued,
                cleanup_will,
                waiting_due_at_ms,
                session_expires_at_ms,
            }) => {
                rt.will_coord.record_disconnect_hints(
                    client_id,
                    purge_enqueued,
                    cleanup_will,
                    waiting_due_at_ms,
                    session_expires_at_ms,
                );
                if let Some(id) = ready_will_id
                    && let Err(e) = Box::pin(rt.will_coord.dispatch(client_id, id)).await
                {
                    warn!("Will {id} dispatch deferred to sweeper: {e}");
                    rt.will_coord.notify_ready(client_id);
                }
                return;
            }
            Ok(DisconnectOutcome::Superseded) => return,
            Err(e) => {
                warn!("MQTT close failed; scheduling retry: {e}");
                if rt.will_coord.retry_close(&close).await {
                    return;
                }
                // The worker stopped. Retry locally while this socket drains.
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::session::DELIVERY_CHANNEL_CAP;
    use crate::sub_trie::SharedPublication;

    fn message(offset: u64) -> SessionDelivery {
        let shared = Arc::new(SharedPublication {
            topic: "offline".into(),
            payload: Default::default(),
            meta: Default::default(),
            stream_origin: Some((StreamId(1), offset)),
            share_group: None,
            publisher_client_id: None,
            preencoded_v5_qos0: None,
        });
        SessionDelivery::from_sub_id(shared, QoS::AtLeastOnce, false, None)
    }

    #[tokio::test]
    async fn replay_exceeding_channel_capacity_precedes_live_delivery() {
        let count = DELIVERY_CHANNEL_CAP as u64 + 1;
        let (live_tx, live_rx) = mpsc::channel(1);
        let mut live_rx = Some(live_rx);
        live_tx.send(message(count)).await.unwrap();
        let mut replay = Some(OfflineReplay::start(|tx| async move {
            for off in 0..count {
                tx.send(message(off)).await.unwrap();
            }
        }));
        tokio::time::timeout(Duration::from_secs(2), async {
            for off in 0..=count {
                let next = next_delivery(&mut replay, &mut live_rx).await.unwrap();
                assert_eq!(next.publication.stream_origin, Some((StreamId(1), off)));
            }
        })
        .await
        .unwrap();
        assert!(replay.is_none());
    }

    #[tokio::test]
    async fn socket_exit_cancels_replay_even_during_a_blocked_read() {
        let (started, pending) = tokio::sync::oneshot::channel();
        let (guard, stopped) = tokio::sync::oneshot::channel::<()>();
        let replay = OfflineReplay::start(|_tx| async move {
            let _guard = guard;
            started.send(()).unwrap();
            std::future::pending().await
        });
        pending.await.unwrap();
        drop(replay);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), stopped)
                .await
                .unwrap()
                .is_err()
        );
    }
}
