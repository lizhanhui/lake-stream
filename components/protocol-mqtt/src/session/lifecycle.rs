//! Session lease acquisition, persistent session restore, coalesced cursor flush, and disconnect teardown.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMeta;
use broker_core::routing::{TopicFilter, parse_shared_subscription};
use bytes::Bytes;
use common::types::StreamId;
use kv_store::KvWriteOp;
use kv_store::chunk::put_chunked_payload;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, ConnectPacket, Packet, PublishPacket, PublishProperties, QoS, reason, write_packet,
};
use crate::keys::{
    CursorState, DurableSub, InflightOut, InflightStep, MqttKeyspace, SessionLease, WillRecord,
};
use crate::sub_trie::{LocalSubscriber, SessionDelivery};
use crate::tailer::replay_stream_for_session;
use crate::will::purge_session_keys;

use super::{CURSOR_FLUSH_BATCH_COUNT, MqttRuntime, SessionState};

pub(super) struct LeaseAcquireResult {
    pub(super) session_epoch: u64,
    pub(super) session_present: bool,
    pub(super) previous_live_owner: Option<(i32, u64)>,
    pub(super) previous_disconnected_at_ms: u64,
}

pub(super) async fn acquire_session_lease(
    rt: &MqttRuntime,
    client_id: &str,
    conn_id: u64,
    connect: &ConnectPacket,
) -> Result<LeaseAcquireResult, BrokerError> {
    let local = rt.ctx.registry.local();
    let now_ms = unix_now_ms();

    let prepared_will = if let Some(ref w) = connect.will {
        let payload_ref = put_chunked_payload(
            rt.ctx.kv.as_ref(),
            &rt.ks.will_chunk_prefix(),
            w.payload.clone(),
        )
        .await?;
        let expiry_at_ms = w
            .message_expiry_interval_secs
            .map(|s| now_ms.saturating_add((s as u64) * 1000));
        let meta = MqttRecordMeta {
            qos: w.qos as u8,
            retain: w.retain,
            payload_format_indicator: w.payload_format_indicator,
            expiry_at_ms,
            content_type: w.content_type.clone(),
            response_topic: w.response_topic.clone(),
            correlation_data: w.correlation_data.clone(),
            user_properties: w.user_properties.clone(),
        };
        Some((w.delay_interval_secs, w.topic.clone(), meta, payload_ref))
    } else {
        None
    };

    for _attempt in 0..8 {
        let mut txn = rt.ctx.kv.begin_txn().await?;
        let lease_key = rt.ks.session_lease(client_id);
        let old_lease = txn
            .get(&lease_key)
            .await?
            .and_then(|raw| SessionLease::decode(&raw));

        let (new_epoch, previous_live_owner, prev_disconnected_at, session_present) =
            match old_lease {
                Some(old) => {
                    let old_idx =
                        rt.ks
                            .session_by_broker(old.broker_id, old.incarnation_id, client_id);
                    txn.delete(&old_idx).await?;
                    let live_owner = old.connected.then_some((old.broker_id, old.session_epoch));
                    let expired = !old.connected
                        && old.expiry_secs < u32::MAX
                        && old.disconnected_at_ms > 0
                        && now_ms.saturating_sub(old.disconnected_at_ms)
                            >= (old.expiry_secs as u64) * 1000;
                    let present =
                        !connect.clean_start && !expired && (old.connected || old.expiry_secs > 0);
                    (
                        old.session_epoch + 1,
                        live_owner,
                        old.disconnected_at_ms,
                        present,
                    )
                }
                None => (1, None, now_ms, false),
            };

        let new_lease = SessionLease {
            session_epoch: new_epoch,
            broker_id: local.broker_id,
            incarnation_id: local.incarnation_id,
            conn_id,
            connected: true,
            expiry_secs: connect.session_expiry_interval,
            disconnected_at_ms: 0,
        };
        txn.put(lease_key, new_lease.encode()).await?;
        txn.put(
            rt.ks
                .session_by_broker(local.broker_id, local.incarnation_id, client_id),
            Bytes::new(),
        )
        .await?;

        let will_key = rt.ks.will_data(client_id);
        if let Some((delay_secs, ref topic, ref meta, ref payload_ref)) = prepared_will {
            let will_rec = WillRecord {
                session_epoch: new_epoch,
                delay_secs,
                topic: topic.clone(),
                meta: meta.clone(),
                payload_ref: payload_ref.clone(),
            };
            txn.put(will_key, will_rec.encode()).await?;
        } else {
            txn.delete(&will_key).await?;
        }

        match txn.commit().await {
            Ok(()) => {
                if !session_present {
                    purge_non_will_session_state(&rt.ctx, &rt.ks, client_id).await?;
                }
                return Ok(LeaseAcquireResult {
                    session_epoch: new_epoch,
                    session_present,
                    previous_live_owner,
                    previous_disconnected_at_ms: prev_disconnected_at,
                });
            }
            Err(e) if e.is_conflict() => continue,
            Err(e) => return Err(e.into()),
        }
    }

    broker_core::errors::InternalSnafu {
        message: format!("session lease conflict retries exhausted for '{client_id}'"),
    }
    .fail()
}

async fn purge_non_will_session_state(
    ctx: &BrokerContext,
    ks: &MqttKeyspace,
    client_id: &str,
) -> Result<(), BrokerError> {
    let mut ops = Vec::new();
    for prefix in [
        ks.session_sub_prefix(client_id),
        ks.session_cursor_prefix(client_id),
        ks.session_inflight_prefix(client_id),
        ks.session_qos2_in_prefix(client_id),
    ] {
        let pairs = ctx.kv.scan_prefix(&prefix, 65_536).await?;
        for (k, _) in pairs {
            ops.push(KvWriteOp::Delete { key: k.to_vec() });
        }
    }
    if !ops.is_empty() {
        ctx.kv.write_batch(ops).await?;
    }
    Ok(())
}

pub(super) async fn restore_persistent_session<W: tokio::io::AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    disconnected_at_ms: u64,
) -> Result<(), BrokerError> {
    let cur_prefix = rt.ks.session_cursor_prefix(&state.client_id);
    let mut saved_cursors: HashMap<StreamId, u64> = HashMap::new();
    for (k, v) in rt.ctx.kv.scan_prefix(&cur_prefix, 65_536).await? {
        if let Some(rest) = k.strip_prefix(cur_prefix.as_slice())
            && rest.len() == 4
            && let Some(cs) = CursorState::decode(&v)
        {
            let sid = StreamId(u32::from_be_bytes(rest.try_into().unwrap()));
            saved_cursors.insert(sid, cs.ack_offset);
            state
                .delivered_offsets
                .entry(sid)
                .or_default()
                .set_floor(cs.ack_offset);
        }
    }

    let inf_prefix = rt.ks.session_inflight_prefix(&state.client_id);
    for (k, v) in rt.ctx.kv.scan_prefix(&inf_prefix, 65_536).await? {
        if let Some(rest) = k.strip_prefix(inf_prefix.as_slice())
            && rest.len() == 2
            && let Some(inf) = InflightOut::decode(&v)
        {
            let pkt_id = u16::from_be_bytes(rest.try_into().unwrap());
            let pkt = match inf.step {
                InflightStep::PublishSent => Packet::Publish(PublishPacket {
                    dup: true,
                    qos: QoS::from_u8(inf.qos).unwrap_or(QoS::AtLeastOnce),
                    retain: inf.retain,
                    topic: inf.topic.clone(),
                    packet_id: Some(pkt_id),
                    payload: inf.payload.clone(),
                    properties: PublishProperties::default(),
                }),
                InflightStep::PubrelSent => Packet::PubRel(AckPacket {
                    packet_id: pkt_id,
                    reason_code: reason::SUCCESS,
                }),
            };
            let _ = write_packet(writer, state.version, &pkt).await;
            if let Some(sid) = inf.stream_id {
                state
                    .delivered_offsets
                    .entry(sid)
                    .or_default()
                    .mark_if_unseen(inf.offset);
            }
            state.inflight_out.insert(pkt_id, inf);
            if pkt_id >= state.next_packet_id {
                state.next_packet_id = if pkt_id == u16::MAX { 1 } else { pkt_id + 1 };
            }
        }
    }

    let sub_prefix = rt.ks.session_sub_prefix(&state.client_id);
    let sub_pairs = rt.ctx.kv.scan_prefix(&sub_prefix, 65_536).await?;
    let mut catchup_tasks = Vec::new();
    for (k, v) in sub_pairs {
        let Some(rest) = k.strip_prefix(sub_prefix.as_slice()) else {
            continue;
        };
        let Ok(filter_str) = std::str::from_utf8(rest) else {
            continue;
        };
        let Some(dsub) = DurableSub::decode(&v) else {
            continue;
        };
        state.known_filters.insert(filter_str.to_string(), dsub);
        let sub = LocalSubscriber {
            client_id: state.client_id.clone(),
            session_epoch: state.session_epoch,
            max_qos: QoS::from_u8(dsub.max_qos).unwrap_or(QoS::AtLeastOnce),
            no_local: dsub.no_local,
            retain_as_published: dsub.retain_as_published,
            sub_id: dsub.sub_id,
            tx: delivery_tx.clone(),
        };
        let _ = rt.local_subs.subscribe(filter_str, sub);

        if parse_shared_subscription(filter_str)
            .ok()
            .flatten()
            .is_none()
            && let Ok(parsed) = TopicFilter::parse(filter_str)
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
            let from_offset = if let Some(&cur) = saved_cursors.get(&sid) {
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

            let end_cursor = replay_stream_for_session(
                &rt.ctx,
                sid,
                fallback_topic.as_deref(),
                from_offset,
                &filter,
                max_qos,
                dsub.retain_as_published,
                &sub_ids,
                delivery_tx,
            )
            .await;
            if end_cursor > from_offset {
                saved_cursors.insert(sid, end_cursor);
            }
        }
    }

    Ok(())
}

pub(super) async fn record_cursor_advance(
    rt: &MqttRuntime,
    state: &mut SessionState,
    stream_id: StreamId,
    next_offset: u64,
) {
    if state.session_expiry_secs == 0 {
        return;
    }
    let entry = state.pending_cursors.entry(stream_id).or_insert(0);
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

    if let Ok(Some(raw)) = rt.ctx.kv.get(&rt.ks.session_lease(&state.client_id)).await
        && let Some(lease) = SessionLease::decode(&raw)
        && lease.session_epoch != state.session_epoch
    {
        return;
    }

    let now_ms = unix_now_ms();
    let ops: Vec<KvWriteOp> = drained
        .into_iter()
        .map(|(sid, ack_offset)| KvWriteOp::Put {
            key: rt.ks.session_cursor(&state.client_id, sid),
            value: CursorState {
                ack_offset,
                updated_at_ms: now_ms,
            }
            .encode(),
        })
        .collect();
    let _ = rt.ctx.kv.write_batch(ops).await;
}

pub(super) async fn cleanup_disconnect(
    rt: &MqttRuntime,
    client_id: &str,
    session_epoch: u64,
    session_expiry_secs: u32,
    clean_disconnect: bool,
) {
    let local = rt.ctx.registry.local();
    let now_ms = unix_now_ms();
    let mut should_fire_will_now = false;

    for _attempt in 0..5 {
        let Ok(mut txn) = rt.ctx.kv.begin_txn().await else {
            return;
        };
        let lease_key = rt.ks.session_lease(client_id);
        let Ok(Some(raw)) = txn.get(&lease_key).await else {
            let _ = txn.rollback().await;
            return;
        };
        let Some(mut lease) = SessionLease::decode(&raw) else {
            let _ = txn.rollback().await;
            return;
        };
        if lease.session_epoch != session_epoch {
            let _ = txn.rollback().await;
            return;
        }

        let idx_key = rt
            .ks
            .session_by_broker(local.broker_id, local.incarnation_id, client_id);
        let _ = txn.delete(&idx_key).await;

        let will_key = rt.ks.will_data(client_id);
        if clean_disconnect {
            let _ = txn.delete(&will_key).await;
        } else if let Ok(Some(will_raw)) = txn.get(&will_key).await
            && let Some(will) = WillRecord::decode(&will_raw)
            && will.session_epoch == session_epoch
        {
            let effective_delay = will.delay_secs.min(session_expiry_secs);
            if effective_delay == 0 {
                should_fire_will_now = true;
            } else {
                let fire_at = now_ms.saturating_add((effective_delay as u64) * 1000);
                let _ = txn
                    .put(
                        rt.ks.will_due(fire_at, client_id),
                        Bytes::copy_from_slice(&session_epoch.to_be_bytes()),
                    )
                    .await;
            }
        }

        lease.connected = false;
        lease.expiry_secs = session_expiry_secs;
        lease.disconnected_at_ms = now_ms;
        let _ = txn.put(lease_key, lease.encode()).await;

        if session_expiry_secs > 0 && session_expiry_secs < u32::MAX {
            let exp_at = now_ms.saturating_add((session_expiry_secs as u64) * 1000);
            let _ = txn
                .put(
                    rt.ks.session_exp(exp_at, client_id),
                    Bytes::copy_from_slice(&session_epoch.to_be_bytes()),
                )
                .await;
        }

        match txn.commit().await {
            Ok(()) => break,
            Err(e) if e.is_conflict() => continue,
            Err(_) => return,
        }
    }

    if should_fire_will_now {
        let _ = rt
            .will_coord
            .fire_will_if_epoch_matches(client_id, session_epoch)
            .await;
    }

    if session_expiry_secs == 0 {
        let _ = purge_session_keys(&rt.ctx, &rt.ks, client_id).await;
    }
}

pub(super) fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
