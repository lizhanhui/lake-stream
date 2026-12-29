//! Intra-connection packet batching & pipelining (Phase 2 / P2.2).
//!
//! When a client pipelines multiple packets within a single TCP read buffer (e.g., bursts of
//! QoS 2 `PUBLISH`es, `PUBREL`s, `PUBREL`+`PUBLISH` transitions, or outbound `PUBACK`/`PUBREC`/
//! `PUBCOMP` ACKs), this module coalesces their `NS_SESSION` mutations into shared fenced
//! `write_batch`es while preserving:
//! - MQTT §4.6 strict per-topic publish ordering,
//! - per-connection retained publish ordering (retained publishes stay sequential),
//! - sequential `inbound_topic_aliases` resolution,
//! - `Receive Maximum` (`[MQTT-3.3.4-7]`) and `0x91 PACKET_IDENTIFIER_IN_USE` semantics,
//! - immediate stop on `DisconnectWithError`, `ClientDisconnect`, or session takeover.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use broker_core::publish::{MqttPublishInput, MqttPublishOutcome};
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::validate_concrete_topic;
use broker_core::security::{AclOperation, AclResource};
use bytes::{Bytes, BytesMut};
use common::types::StreamId;
use log::warn;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::codec::{
    AckPacket, Packet, ProtocolVersion, PublishPacket, QoS, encode_packet_with_policy, reason,
};
use crate::store::{
    InflightOutWrite, InflightStep, MAX_TOPIC_BYTES, Qos2BatchOutcome, Qos2InBatch, Qos2InCommit,
    Qos2Stage,
};
use crate::sub_trie::SessionDelivery;

use super::super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::super::{MqttRuntime, SessionState};
use super::{InboundAction, handle_inbound_packet};

/// Maximum number of packets drained from `frame_reader` per batching pass.
pub(in crate::session) const MAX_INBOUND_DECODE_BATCH: usize = 64;

/// Execute a queue of already-decoded inbound packets in strict arrival order, opportunistically
/// coalescing eligible persistent `NS_SESSION` KV writes when 2+ packets are buffered.
pub(in crate::session) async fn handle_inbound_batch<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    packets: &mut VecDeque<Packet>,
) -> InboundAction {
    while !packets.is_empty() {
        if !rt.ctx.registry.is_registered_alive() {
            return InboundAction::CloseAbrupt;
        }
        if state.session_expiry_secs > 0 && packets.len() >= 2 {
            if let Some(action) =
                try_handle_qos2_in_batch(rt, state, writer, delivery_tx, packets).await
            {
                if !matches!(action, InboundAction::Continue) {
                    return action;
                }
                continue;
            }
            if let Some(action) = try_handle_outbound_ack_batch(rt, state, packets).await {
                if !matches!(action, InboundAction::Continue) {
                    return action;
                }
                continue;
            }
            if let Some(action) = try_handle_outbound_pubrec_batch(rt, state, writer, packets).await
            {
                if !matches!(action, InboundAction::Continue) {
                    return action;
                }
                continue;
            }
        }
        let Some(pkt) = packets.pop_front() else {
            break;
        };
        let action = handle_inbound_packet(rt, state, writer, delivery_tx, pkt).await;
        if !matches!(action, InboundAction::Continue) {
            return action;
        }
    }
    InboundAction::Continue
}

struct PreparedQos2Publish {
    packet: PublishPacket,
    pid: u16,
    topic: String,
    payload: Bytes,
    meta: MqttRecordMetadata,
}

/// Coalesce a leading run of cached persistent `PUBREL`s and/or fresh non-retained persistent
/// QoS 2 `PUBLISH`es into at most 2 `NS_SESSION` `write_batch`es (1 combined delete+reserve,
/// then 1 commit+rollback) and per-topic-ordered stream appends.
async fn try_handle_qos2_in_batch<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    packets: &mut VecDeque<Packet>,
) -> Option<InboundAction> {
    if !is_qos2_batch_head(state, packets) {
        return None;
    }

    let mut pubrels: Vec<(AckPacket, u64)> = Vec::new();
    let mut deleted_pids: HashSet<u16> = HashSet::new();
    let mut deleted_quota_count = 0usize;
    while let Some(Packet::PubRel(a)) = packets.front() {
        let pid = a.packet_id;
        if deleted_pids.contains(&pid) {
            break;
        }
        let Some(slot) = state.inbound_qos2_inflight.get(&pid) else {
            break;
        };
        let Some(q_rev) = slot.kv_rev else {
            break;
        };
        let counts_for_quota = slot.counts_for_receive_max;
        let Some(Packet::PubRel(pkt)) = packets.pop_front() else {
            break;
        };
        deleted_pids.insert(pid);
        if counts_for_quota {
            deleted_quota_count += 1;
        }
        pubrels.push((pkt, q_rev));
    }

    let now_ms = unix_now_ms();
    let max_qos_cfg = rt.ctx.config.mqtt_max_qos.min(2);
    let mut publishes: Vec<PreparedQos2Publish> = Vec::new();
    let mut reserved_pids: HashSet<u16> = HashSet::new();

    if max_qos_cfg >= 2 {
        while let Some(Packet::Publish(p)) = packets.front() {
            if p.qos != QoS::ExactlyOnce || p.retain {
                break;
            }
            let pid = p.packet_id.unwrap_or(1);
            // Distinct packet IDs required across deletes & reserves in one atomic batch.
            if deleted_pids.contains(&pid)
                || reserved_pids.contains(&pid)
                || state.inbound_qos2_inflight.contains_key(&pid)
            {
                break;
            }
            let projected_inflight = state
                .conn_inbound_qos2_count
                .saturating_sub(deleted_quota_count)
                + publishes.len();
            if state.version == ProtocolVersion::V5
                && projected_inflight >= state.server_receive_maximum
            {
                break;
            }
            if !can_batch_qos2_publish(rt, state, p).await {
                break;
            }
            let Some(Packet::Publish(mut pkt)) = packets.pop_front() else {
                break;
            };
            // Resolve and commit Topic Alias sequentially in arrival order.
            if state.version == ProtocolVersion::V5
                && let Some(alias) = pkt.properties.topic_alias
            {
                if !pkt.topic.is_empty() {
                    state.inbound_topic_aliases.insert(alias, pkt.topic.clone());
                } else if let Some(mapped) = state.inbound_topic_aliases.get(&alias) {
                    pkt.topic = mapped.clone();
                }
            }
            let meta = pkt.properties.to_record_meta(
                pkt.qos,
                false,
                now_ms,
                Some(state.client_id.clone()),
            );
            let topic = pkt.topic.clone();
            let payload = pkt.payload.clone();
            reserved_pids.insert(pid);
            publishes.push(PreparedQos2Publish {
                packet: pkt,
                pid,
                topic,
                payload,
                meta,
            });
        }
    }

    let total = pubrels.len() + publishes.len();
    if total == 0 {
        return None;
    }
    if total == 1 {
        // Put the single popped packet back at the front and let the normal handler run it.
        if let Some((a, _)) = pubrels.pop() {
            packets.push_front(Packet::PubRel(a));
        } else if let Some(prep) = publishes.pop() {
            packets.push_front(Packet::Publish(prep.packet));
        }
        return None;
    }

    let deletes: Vec<(u16, u64)> = pubrels.iter().map(|(a, rev)| (a.packet_id, *rev)).collect();
    let reserves: Vec<u16> = publishes.iter().map(|p| p.pid).collect();
    let phase1_batch = Qos2InBatch {
        session_epoch: state.session_epoch,
        deletes: &deletes,
        reserves: &reserves,
        commits: &[],
    };
    let batch_rev = match rt
        .store
        .apply_qos2_in_batch(
            &state.client_id,
            state.generation,
            state.lease_rev,
            &phase1_batch,
        )
        .await
    {
        Ok(Qos2BatchOutcome::Committed(rev)) => rev,
        Ok(Qos2BatchOutcome::EpochMismatch) => return Some(InboundAction::CloseAbrupt),
        Ok(Qos2BatchOutcome::ConditionConflict) => {
            return Some(
                fallback_sequential(rt, state, writer, delivery_tx, pubrels, publishes).await,
            );
        }
        Err(e) => {
            warn!("mqtt batched QoS 2 delete/reserve failed (falling back): {e}");
            if !pubrels.is_empty() {
                return Some(
                    fallback_sequential(rt, state, writer, delivery_tx, pubrels, publishes).await,
                );
            }
            if state.version == ProtocolVersion::V311 {
                return Some(InboundAction::CloseAbrupt);
            }
            let mut out = BytesMut::with_capacity(publishes.len() * 16);
            for prep in publishes {
                let pkt = Packet::PubRec(AckPacket {
                    packet_id: prep.pid,
                    reason_code: reason::UNSPECIFIED_ERROR,
                    reason_string: Some(format!("QoS 2 deduplication write failed: {e}")),
                });
                let _ = encode_packet_with_policy(
                    state.version,
                    &pkt,
                    state.request_problem_information,
                    state.peer_max_packet_size,
                    &mut out,
                );
            }
            if write_and_flush(writer, &out).await.is_err() {
                return Some(InboundAction::CloseAbrupt);
            }
            return Some(InboundAction::Continue);
        }
    };

    // Phase 1 committed: remove deleted PUBRELs and flush their PUBCOMPs immediately.
    if !pubrels.is_empty() {
        let mut comp_buf = BytesMut::with_capacity(pubrels.len() * 8);
        for (a, _) in &pubrels {
            state.remove_inbound_qos2(a.packet_id);
            let pkt = Packet::PubComp(AckPacket {
                packet_id: a.packet_id,
                reason_code: reason::SUCCESS,
                reason_string: None,
            });
            let _ = encode_packet_with_policy(
                state.version,
                &pkt,
                state.request_problem_information,
                state.peer_max_packet_size,
                &mut comp_buf,
            );
        }
        if write_and_flush(writer, &comp_buf).await.is_err() {
            return Some(InboundAction::CloseAbrupt);
        }
    }

    if publishes.is_empty() {
        return Some(InboundAction::Continue);
    }

    if !rt.ctx.registry.is_registered_alive() {
        return Some(InboundAction::CloseAbrupt);
    }
    rt.ctx
        .metrics
        .mqtt_publishes_in_total
        .fetch_add(publishes.len() as u64, Ordering::Relaxed);

    // Phase 2: Stream appends preserving strict MQTT §4.6 per-topic ordering while running
    // distinct topics concurrently.
    let append_results = append_ordered_by_topic(rt, &publishes).await;

    let mut commits: Vec<Qos2InCommit> = Vec::with_capacity(publishes.len());
    let mut rollbacks: Vec<(u16, u64)> = Vec::new();
    for (prep, res) in publishes.iter().zip(append_results.iter()) {
        match res {
            Ok(outcome) => {
                commits.push(Qos2InCommit {
                    session_epoch: state.session_epoch,
                    packet_id: prep.pid,
                    stream_id: outcome.canonical_stream_id.unwrap_or(StreamId(0)),
                    offset: outcome.canonical_offset.unwrap_or(0),
                    stage: Qos2Stage::Completed,
                    retain_intent: None,
                });
            }
            Err(_) => {
                rollbacks.push((prep.pid, batch_rev));
            }
        }
    }

    // Phase 3: Commit all succeeded QoS 2 markers and roll back any failed appends in ONE batch.
    let phase3_batch = Qos2InBatch {
        session_epoch: state.session_epoch,
        deletes: &rollbacks,
        reserves: &[],
        commits: &commits,
    };
    let commit_rev = match rt
        .store
        .apply_qos2_in_batch(
            &state.client_id,
            state.generation,
            state.lease_rev,
            &phase3_batch,
        )
        .await
    {
        Ok(Qos2BatchOutcome::Committed(rev)) => Some(rev),
        Ok(Qos2BatchOutcome::EpochMismatch) => return Some(InboundAction::CloseAbrupt),
        Ok(Qos2BatchOutcome::ConditionConflict) => {
            // Only rollback deletes carry Revision conditions; retry commits alone if needed.
            if commits.is_empty() {
                Some(batch_rev)
            } else {
                let commit_only = Qos2InBatch {
                    session_epoch: state.session_epoch,
                    deletes: &[],
                    reserves: &[],
                    commits: &commits,
                };
                match rt
                    .store
                    .apply_qos2_in_batch(
                        &state.client_id,
                        state.generation,
                        state.lease_rev,
                        &commit_only,
                    )
                    .await
                {
                    Ok(Qos2BatchOutcome::Committed(rev)) => Some(rev),
                    Ok(Qos2BatchOutcome::EpochMismatch) => {
                        return Some(InboundAction::CloseAbrupt);
                    }
                    _ => None,
                }
            }
        }
        Err(e) => {
            warn!("mqtt batched QoS 2 commit failed: {e}");
            None
        }
    };

    let mut rec_buf = BytesMut::with_capacity(publishes.len() * 12);
    for (prep, res) in publishes.iter().zip(append_results.iter()) {
        let (rc, reason_str) = match (res, commit_rev) {
            (Ok(outcome), Some(rev)) => {
                state.insert_inbound_qos2(prep.pid, Some(rev), true);
                if state.version == ProtocolVersion::V5 && !outcome.matched_any_subscriber {
                    (reason::NO_MATCHING_SUBSCRIBERS, None)
                } else {
                    (reason::SUCCESS, None)
                }
            }
            (Ok(_), None) => (
                reason::UNSPECIFIED_ERROR,
                Some("QoS 2 dedup commit failed".to_string()),
            ),
            (Err(e), _) => {
                warn!("mqtt QoS 2 publish failed: {e}");
                (
                    reason::UNSPECIFIED_ERROR,
                    Some(format!("publish failed: {e}")),
                )
            }
        };
        if state.version == ProtocolVersion::V311 && rc >= 0x80 {
            if !rec_buf.is_empty() {
                let _ = write_and_flush(writer, &rec_buf).await;
            }
            return Some(InboundAction::CloseAbrupt);
        }
        let pkt = Packet::PubRec(AckPacket {
            packet_id: prep.pid,
            reason_code: rc,
            reason_string: reason_str,
        });
        let _ = encode_packet_with_policy(
            state.version,
            &pkt,
            state.request_problem_information,
            state.peer_max_packet_size,
            &mut rec_buf,
        );
    }
    if write_and_flush(writer, &rec_buf).await.is_err() {
        return Some(InboundAction::CloseAbrupt);
    }
    Some(InboundAction::Continue)
}

fn is_qos2_batch_head(state: &SessionState, packets: &VecDeque<Packet>) -> bool {
    let Some(first) = packets.front() else {
        return false;
    };
    let Some(second) = packets.get(1) else {
        return false;
    };
    let first_is_pubrel = matches!(
        first,
        Packet::PubRel(a) if state.inbound_qos2_inflight.get(&a.packet_id).and_then(|s| s.kv_rev).is_some()
    );
    let first_is_pub = matches!(
        first,
        Packet::Publish(p) if p.qos == QoS::ExactlyOnce && !p.retain
    );
    let second_is_pubrel = matches!(
        second,
        Packet::PubRel(a) if state.inbound_qos2_inflight.get(&a.packet_id).and_then(|s| s.kv_rev).is_some()
    );
    let second_is_pub = matches!(
        second,
        Packet::Publish(p) if p.qos == QoS::ExactlyOnce && !p.retain
    );
    (first_is_pubrel && (second_is_pubrel || second_is_pub)) || (first_is_pub && second_is_pub)
}

async fn can_batch_qos2_publish(rt: &MqttRuntime, state: &SessionState, p: &PublishPacket) -> bool {
    if state.version == ProtocolVersion::V5 && !p.properties.subscription_identifiers.is_empty() {
        return false;
    }
    let resolved_topic: &str = if state.version == ProtocolVersion::V5 {
        if let Some(alias) = p.properties.topic_alias {
            if alias == 0 || alias > state.server_topic_alias_maximum {
                return false;
            }
            if !p.topic.is_empty() {
                &p.topic
            } else if let Some(mapped) = state.inbound_topic_aliases.get(&alias) {
                mapped.as_str()
            } else {
                return false;
            }
        } else if p.topic.is_empty() {
            return false;
        } else {
            &p.topic
        }
    } else {
        &p.topic
    };
    if resolved_topic.len() > MAX_TOPIC_BYTES || validate_concrete_topic(resolved_topic).is_err() {
        return false;
    }
    if rt.ctx.config.mqtt_validate_utf8_payload
        && p.properties.payload_format_indicator == Some(1)
        && std::str::from_utf8(&p.payload).is_err()
    {
        return false;
    }
    if !rt.ctx.security.authorizer.is_allow_all()
        && !rt
            .ctx
            .security
            .authorizer
            .authorize(
                &state.principal,
                AclOperation::Write,
                &AclResource::mqtt_topic(resolved_topic),
            )
            .await
            .is_allowed()
    {
        return false;
    }
    true
}

/// Append a batch of `PreparedQos2Publish` items to LakeStream while guaranteeing strict
/// MQTT §4.6 arrival order per topic and running distinct topics concurrently.
async fn append_ordered_by_topic(
    rt: &MqttRuntime,
    publishes: &[PreparedQos2Publish],
) -> Vec<Result<MqttPublishOutcome, BrokerError>> {
    let mut topic_groups: HashMap<&str, Vec<usize>> = HashMap::new();
    for (idx, prep) in publishes.iter().enumerate() {
        topic_groups
            .entry(prep.topic.as_str())
            .or_default()
            .push(idx);
    }

    if topic_groups.len() <= 1 {
        let mut out = Vec::with_capacity(publishes.len());
        for prep in publishes {
            let input = MqttPublishInput {
                topic: prep.topic.clone(),
                payload: prep.payload.clone(),
                meta: prep.meta.clone(),
            };
            out.push(rt.ctx.publish_router.publish_mqtt(input).await);
        }
        return out;
    }

    let mut set = JoinSet::new();
    for indices in topic_groups.into_values() {
        let router = rt.ctx.publish_router.clone();
        let inputs: Vec<(usize, MqttPublishInput)> = indices
            .into_iter()
            .map(|idx| {
                let prep = &publishes[idx];
                (
                    idx,
                    MqttPublishInput {
                        topic: prep.topic.clone(),
                        payload: prep.payload.clone(),
                        meta: prep.meta.clone(),
                    },
                )
            })
            .collect();
        set.spawn(async move {
            let mut results = Vec::with_capacity(inputs.len());
            for (idx, input) in inputs {
                results.push((idx, router.publish_mqtt(input).await));
            }
            results
        });
    }

    let mut slots: Vec<Option<Result<MqttPublishOutcome, BrokerError>>> =
        (0..publishes.len()).map(|_| None).collect();
    while let Some(joined) = set.join_next().await {
        if let Ok(results) = joined {
            for (idx, res) in results {
                slots[idx] = Some(res);
            }
        }
    }
    slots
        .into_iter()
        .map(|s| {
            s.unwrap_or_else(|| {
                Err(broker_core::errors::InternalSnafu {
                    message: "batched QoS 2 publish task aborted",
                }
                .build())
            })
        })
        .collect()
}

async fn fallback_sequential<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery_tx: &mpsc::Sender<SessionDelivery>,
    pubrels: Vec<(AckPacket, u64)>,
    publishes: Vec<PreparedQos2Publish>,
) -> InboundAction {
    for (a, _) in pubrels {
        let action = handle_inbound_packet(rt, state, writer, delivery_tx, Packet::PubRel(a)).await;
        if !matches!(action, InboundAction::Continue) {
            return action;
        }
    }
    for prep in publishes {
        let action =
            handle_inbound_packet(rt, state, writer, delivery_tx, Packet::Publish(prep.packet))
                .await;
        if !matches!(action, InboundAction::Continue) {
            return action;
        }
    }
    InboundAction::Continue
}

/// Coalesce 2+ consecutive non-shared persistent `PUBACK` / `PUBCOMP` packets into one
/// `delete_inflight_out_batch` `write_batch`.
async fn try_handle_outbound_ack_batch(
    rt: &MqttRuntime,
    state: &mut SessionState,
    packets: &mut VecDeque<Packet>,
) -> Option<InboundAction> {
    let eligible = |pkt: &Packet, st: &SessionState| -> Option<u16> {
        let pid = match pkt {
            Packet::PubAck(a) | Packet::PubComp(a) => a.packet_id,
            _ => return None,
        };
        if st.inflight_share_meta.contains_key(&pid) {
            return None;
        }
        st.inflight_out
            .get(&pid)
            .and_then(|e| e.persisted_chunks)
            .map(|_| pid)
    };

    if packets.len() < 2
        || eligible(packets.front()?, state).is_none()
        || eligible(packets.get(1)?, state).is_none()
    {
        return None;
    }

    let mut delete_items: Vec<(u16, u32)> = Vec::new();
    let mut cursor_advances: Vec<(StreamId, u64)> = Vec::new();
    while let Some(pkt) = packets.front() {
        let Some(pid) = eligible(pkt, state) else {
            break;
        };
        let _ = packets.pop_front();
        if let Some(entry) = state.inflight_out.remove(&pid) {
            let chunks = entry.persisted_chunks.unwrap_or(0);
            delete_items.push((pid, chunks));
            if let Some(sid) = entry.inflight.stream_id {
                cursor_advances.push((sid, entry.inflight.offset + 1));
            }
        }
    }

    if !delete_items.is_empty() {
        state.replenish_outbound_quota(delete_items.len());
        match rt
            .store
            .delete_inflight_out_batch(
                &state.client_id,
                state.generation,
                state.lease_rev,
                &delete_items,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => return Some(InboundAction::CloseAbrupt),
            Err(e) => {
                warn!(
                    "failed to batch-delete {} MQTT inflight row(s) for '{}': {e}",
                    delete_items.len(),
                    state.client_id
                );
                return Some(InboundAction::Continue);
            }
        }
    }
    for (sid, next_off) in cursor_advances {
        record_cursor_advance(rt, state, sid, next_off).await;
    }
    Some(InboundAction::Continue)
}

/// Coalesce 2+ consecutive successful persistent `PUBREC` packets into one
/// `upsert_inflight_out_batch` (`PubrelSent`) `write_batch` and a single flushed `PUBREL` write.
async fn try_handle_outbound_pubrec_batch<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    packets: &mut VecDeque<Packet>,
) -> Option<InboundAction> {
    let eligible = |pkt: &Packet, st: &SessionState| -> Option<u16> {
        let Packet::PubRec(a) = pkt else {
            return None;
        };
        if st.version == ProtocolVersion::V5 && a.reason_code >= 0x80 {
            return None;
        }
        st.inflight_out
            .get(&a.packet_id)
            .and_then(|e| e.persisted_chunks)
            .map(|_| a.packet_id)
    };

    if packets.len() < 2
        || eligible(packets.front()?, state).is_none()
        || eligible(packets.get(1)?, state).is_none()
    {
        return None;
    }

    let mut pids: Vec<u16> = Vec::new();
    let mut seen: HashSet<u16> = HashSet::new();
    while let Some(pkt) = packets.front() {
        let Some(pid) = eligible(pkt, state) else {
            break;
        };
        if !seen.insert(pid) {
            break;
        }
        let _ = packets.pop_front();
        pids.push(pid);
    }

    for &pid in &pids {
        if let Some(entry) = state.inflight_out.get_mut(&pid) {
            entry.inflight.step = InflightStep::PubrelSent;
            entry.inflight.topic.clear();
            entry.inflight.metadata = MqttRecordMetadata::default();
            entry.inflight.sub_ids.clear();
            entry.inflight.payload = Bytes::new();
        }
    }

    let batch_items: Vec<InflightOutWrite<'_>> = pids
        .iter()
        .filter_map(|&pid| {
            let entry = state.inflight_out.get(&pid)?;
            Some(InflightOutWrite {
                packet_id: pid,
                inflight: &entry.inflight,
                stream_ref: None,
                known_chunks: entry.persisted_chunks,
            })
        })
        .collect();

    match rt
        .store
        .upsert_inflight_out_batch(
            &state.client_id,
            state.generation,
            state.lease_rev,
            &batch_items,
        )
        .await
    {
        Ok(Some(new_chunks)) => {
            for (&pid, chunks) in pids.iter().zip(new_chunks) {
                if let Some(entry) = state.inflight_out.get_mut(&pid) {
                    entry.persisted_chunks = Some(chunks);
                }
            }
        }
        Ok(None) => return Some(InboundAction::CloseAbrupt),
        Err(e) => {
            warn!(
                "failed to batch-persist {} MQTT PubrelSent row(s) for '{}': {e}",
                pids.len(),
                state.client_id
            );
            for &pid in &pids {
                if let Some(entry) = state.inflight_out.get_mut(&pid) {
                    entry.persisted_chunks = None;
                }
            }
        }
    }

    let mut out = BytesMut::with_capacity(pids.len() * 8);
    for pid in pids {
        let pkt = Packet::PubRel(AckPacket {
            packet_id: pid,
            reason_code: reason::SUCCESS,
            reason_string: None,
        });
        let _ = encode_packet_with_policy(
            state.version,
            &pkt,
            state.request_problem_information,
            state.peer_max_packet_size,
            &mut out,
        );
    }
    if write_and_flush(writer, &out).await.is_err() {
        return Some(InboundAction::CloseAbrupt);
    }
    Some(InboundAction::Continue)
}

async fn write_and_flush<W: AsyncWrite + Unpin>(writer: &mut W, buf: &[u8]) -> std::io::Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    writer.write_all(buf).await?;
    writer.flush().await
}
