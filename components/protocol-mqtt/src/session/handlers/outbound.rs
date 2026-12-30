//! Outbound delivery emission, Topic Alias resolution, and durable inflight persistence.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::BytesMut;
use common::types::StreamId;
use log::warn;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::codec::{
    Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, encode_packet_with_policy,
};
use crate::store::{InflightOut, InflightOutWrite, InflightRecordRef, InflightStep};
use crate::sub_trie::{SessionDelivery, SharedPublication};

use super::super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::super::{MqttRuntime, OutboundInflightEntry, SessionState};

/// Maximum queued outbound deliveries coalesced into a single TCP flush + `NS_SESSION` batch.
pub(in crate::session) const MAX_OUTBOUND_DELIVERY_BATCH: usize = 16;

/// Minimum payload size eligible for `InflightPayloadStorage::RecordRef` (17 B on disk vs.
/// `5 + len` inline). Tiny payloads stay inline; anything larger avoids duplicating bytes
/// already durable in LakeStream into `NS_SESSION`.
pub(super) const INFLIGHT_RECORD_REF_MIN_BYTES: usize = 256;

/// Build a durable LakeStream payload reference for **QoS 1** deliveries carrying a
/// `stream_origin` and exceeding `INFLIGHT_RECORD_REF_MIN_BYTES`.
///
/// QoS 2 deliveries MUST NOT use `RecordRef` (`[MQTT-4.3.3-7]`, `[MQTT-4.4.0-1]`): once
/// `PUBLISH(QoS 2, pid=P)` is transmitted, the server must be able to complete the 4-way
/// handshake even if LakeStream log retention trims the backing stream before reconnect.
/// QoS 1 receivers retain no Packet ID state after `PUBACK` (`[MQTT-4.3.2-5]`), so a
/// retention-trimmed QoS 1 offset can be discarded cleanly on restore.
#[inline]
pub(super) fn resolve_inflight_record_ref(
    qos: QoS,
    payload_len: usize,
    stream_origin: Option<(StreamId, u64)>,
) -> Option<InflightRecordRef> {
    if qos != QoS::AtLeastOnce || payload_len < INFLIGHT_RECORD_REF_MIN_BYTES {
        return None;
    }
    let (stream_id, offset) = stream_origin?;
    let payload_len = u32::try_from(payload_len).ok()?;
    Some(InflightRecordRef {
        stream_id,
        offset,
        payload_len,
    })
}

fn unwrap_or_clone_publication(publication: Arc<SharedPublication>) -> SharedPublication {
    match Arc::try_unwrap(publication) {
        Ok(p) => p,
        Err(arc) => (*arc).clone(),
    }
}

pub(in crate::session) async fn send_outbound_delivery<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    mut delivery: SessionDelivery,
) -> Result<(), std::io::Error> {
    let pub_ref = &delivery.publication;
    let is_shared = pub_ref.share_group.is_some();
    let stream_origin = pub_ref.stream_origin;
    // MQTT 5.0 §4.8.2: Non-shared and Shared subscriptions matching the same message are
    // independent deliveries. Only deduplicate non-shared deliveries against the client's
    // non-shared `delivered_offsets` window so a shared delivery is never suppressed by (or
    // pollutes) an overlapping non-shared subscription on the same stream.
    if !is_shared
        && let Some((sid, off)) = stream_origin
        && !state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .mark_delivered(off)
    {
        return Ok(());
    }

    let retain_flag = delivery.retain_as_published && pub_ref.meta.retain;

    // Fast path for high-fanout QoS 0 broadcasts: write the shared pre-encoded MQTT v5 PUBLISH
    // frame directly with zero per-subscriber encoding or BytesMut allocation.
    if let Some(raw) = pub_ref.preencoded_v5_qos0.as_ref()
        && state.version == ProtocolVersion::V5
        && delivery.granted_qos == QoS::AtMostOnce
        && !retain_flag
        && !delivery.has_sub_ids()
        && state.outbound_topic_aliases.is_none()
        && state.request_problem_information
    {
        if state
            .peer_max_packet_size
            .is_some_and(|max| raw.len() > max as usize)
        {
            if !is_shared && let Some((sid, off)) = stream_origin {
                record_cursor_advance(rt, state, sid, off + 1).await;
            }
            return Ok(());
        }
        writer.write_all(raw).await?;
        writer.flush().await?;
        if !is_shared && let Some((sid, off)) = stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }

    let now_ms = unix_now_ms();
    let Some(mut props) = PublishProperties::from_record_metadata(&pub_ref.meta, now_ms) else {
        return Ok(());
    };
    let sub_ids = delivery.take_sub_ids();
    props.subscription_identifiers = sub_ids.clone();
    let pub_ref = &delivery.publication;

    // Outbound Server-to-Client Topic Alias resolution (§3.3.2.3.4): prepare before send and
    // commit ONLY if the packet is actually sent (not discarded by Maximum Packet Size).
    let (wire_topic, wire_alias, alias_is_new) =
        if let Some(ref aliases) = state.outbound_topic_aliases {
            aliases.prepare(&pub_ref.topic)
        } else {
            (pub_ref.topic.clone(), None, false)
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
        payload: pub_ref.payload.clone(),
        properties: props,
    });

    // [MQTT-3.1.2-24] / [MQTT-3.1.2-25]: Check Maximum Packet Size BEFORE persisting inflight.
    // If oversized, discard without sending and treat delivery as completed (advance cursor).
    let mut wire = BytesMut::with_capacity(pub_ref.topic.len() + pub_ref.payload.len() + 32);
    if encode_packet_with_policy(
        state.version,
        &pkt,
        state.request_problem_information,
        state.peer_max_packet_size,
        &mut wire,
    )
    .is_err()
    {
        if !is_shared && let Some((sid, off)) = stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }

    // MQTT 5.0 Figure 4.2 / 4.3 ("Store message -> Send PUBLISH"): persist durable inflight
    // BEFORE flushing PUBLISH to TCP so a fast disconnect/failover after receipt never loses
    // the original Packet Identifier or sends on a superseded session lease.
    if let Some(pid) = candidate_pkt_id {
        let owned = unwrap_or_clone_publication(delivery.publication);
        let inf = InflightOut {
            step: InflightStep::PublishSent,
            qos: delivery.granted_qos as u8,
            retain: retain_flag,
            stream_id: (!is_shared)
                .then(|| stream_origin.map(|(s, _)| s))
                .flatten(),
            offset: stream_origin.map(|(_, o)| o).unwrap_or(0),
            topic: owned.topic,
            metadata: owned.meta,
            sub_ids,
            payload: owned.payload,
        };
        let persisted_chunks = if state.session_expiry_secs > 0 || owned.share_group.is_some() {
            let record_ref =
                resolve_inflight_record_ref(delivery.granted_qos, inf.payload.len(), stream_origin);
            let write = InflightOutWrite {
                packet_id: pid,
                inflight: &inf,
                record_ref,
                known_chunks: None,
            };
            match Box::pin(rt.store.upsert_inflight_out(
                &state.client_id,
                state.generation,
                state.lease_rev,
                &write,
            ))
            .await
            {
                Ok(Some(chunks)) => Some(chunks),
                Ok(None) => {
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
                    None
                }
            }
        } else {
            Some(0)
        };
        writer.write_all(&wire).await?;
        writer.flush().await?;
        if let (Some(aliases), Some(alias)) = (&mut state.outbound_topic_aliases, wire_alias) {
            aliases.commit(&inf.topic, alias, alias_is_new);
        }
        if let (Some((group, filter)), Some((sid, off))) = (owned.share_group, stream_origin) {
            state
                .inflight_share_meta
                .insert(pid, (group, filter, sid, off));
        }
        state.consume_outbound_quota(1);
        state.inflight_out.insert(
            pid,
            OutboundInflightEntry {
                inflight: inf,
                persisted_chunks,
            },
        );
    } else {
        writer.write_all(&wire).await?;
        writer.flush().await?;
        if let (Some(aliases), Some(alias)) = (&mut state.outbound_topic_aliases, wire_alias) {
            aliases.commit(&delivery.publication.topic, alias, alias_is_new);
        }
        if !is_shared && let Some((sid, off)) = stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
    }

    rt.ctx
        .metrics
        .mqtt_publishes_out_total
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
}

/// Emit a burst of queued outbound deliveries in one TCP write+flush and coalesce their
/// persistent `InflightOut` writes into a single `upsert_inflight_out_batch` call.
pub(in crate::session) async fn send_outbound_deliveries<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    mut deliveries: Vec<SessionDelivery>,
) -> Result<(), std::io::Error> {
    if deliveries.is_empty() {
        return Ok(());
    }
    if deliveries.len() == 1 {
        let one = deliveries.pop().expect("non-empty deliveries");
        return send_outbound_delivery(rt, state, writer, one).await;
    }

    struct PendingInflight {
        pid: u16,
        inflight: InflightOut,
        record_ref: Option<InflightRecordRef>,
        share_meta: Option<(String, String, StreamId, u64)>,
        persist: bool,
    }

    let now_ms = unix_now_ms();
    let mut wire = BytesMut::with_capacity(deliveries.len() * 256);
    let mut pending_inflight: Vec<PendingInflight> = Vec::new();
    let mut cursor_advances: Vec<(StreamId, u64)> = Vec::new();
    let mut sent_count = 0u64;

    for mut delivery in deliveries {
        let pub_ref = &delivery.publication;
        let is_shared = pub_ref.share_group.is_some();
        let stream_origin = pub_ref.stream_origin;
        if !is_shared
            && let Some((sid, off)) = stream_origin
            && !state
                .delivered_offsets
                .entry(sid)
                .or_default()
                .mark_delivered(off)
        {
            continue;
        }

        let retain_flag = delivery.retain_as_published && pub_ref.meta.retain;

        if let Some(raw) = pub_ref.preencoded_v5_qos0.as_ref()
            && state.version == ProtocolVersion::V5
            && delivery.granted_qos == QoS::AtMostOnce
            && !retain_flag
            && !delivery.has_sub_ids()
            && state.outbound_topic_aliases.is_none()
            && state.request_problem_information
        {
            if state
                .peer_max_packet_size
                .is_none_or(|max| raw.len() <= max as usize)
            {
                wire.extend_from_slice(raw);
            }
            if !is_shared && let Some((sid, off)) = stream_origin {
                cursor_advances.push((sid, off + 1));
            }
            continue;
        }

        let Some(mut props) = PublishProperties::from_record_metadata(&pub_ref.meta, now_ms) else {
            continue;
        };
        let sub_ids = delivery.take_sub_ids();
        props.subscription_identifiers = sub_ids.clone();
        let pub_ref = &delivery.publication;

        let (wire_topic, wire_alias, alias_is_new) =
            if let Some(ref aliases) = state.outbound_topic_aliases {
                aliases.prepare(&pub_ref.topic)
            } else {
                (pub_ref.topic.clone(), None, false)
            };
        props.topic_alias = wire_alias;

        let candidate_pkt_id = if delivery.granted_qos != QoS::AtMostOnce {
            let mut pid = state.alloc_packet_id();
            for _ in 0..pending_inflight.len() {
                if !pending_inflight.iter().any(|p| p.pid == pid) {
                    break;
                }
                pid = state.alloc_packet_id();
            }
            Some(pid)
        } else {
            None
        };

        let pkt = Packet::Publish(PublishPacket {
            dup: false,
            qos: delivery.granted_qos,
            retain: retain_flag,
            topic: wire_topic,
            packet_id: candidate_pkt_id,
            payload: pub_ref.payload.clone(),
            properties: props,
        });

        if encode_packet_with_policy(
            state.version,
            &pkt,
            state.request_problem_information,
            state.peer_max_packet_size,
            &mut wire,
        )
        .is_err()
        {
            if !is_shared && let Some((sid, off)) = stream_origin {
                cursor_advances.push((sid, off + 1));
            }
            continue;
        }

        if let (Some(aliases), Some(alias)) = (&mut state.outbound_topic_aliases, wire_alias) {
            aliases.commit(&pub_ref.topic, alias, alias_is_new);
        }

        sent_count += 1;
        if let Some(pid) = candidate_pkt_id {
            let owned = unwrap_or_clone_publication(delivery.publication);
            let inf = InflightOut {
                step: InflightStep::PublishSent,
                qos: delivery.granted_qos as u8,
                retain: retain_flag,
                stream_id: (!is_shared)
                    .then(|| stream_origin.map(|(s, _)| s))
                    .flatten(),
                offset: stream_origin.map(|(_, o)| o).unwrap_or(0),
                topic: owned.topic,
                metadata: owned.meta,
                sub_ids,
                payload: owned.payload,
            };
            let persist = state.session_expiry_secs > 0 || is_shared;
            let record_ref = persist
                .then(|| {
                    resolve_inflight_record_ref(
                        delivery.granted_qos,
                        inf.payload.len(),
                        stream_origin,
                    )
                })
                .flatten();
            let share_meta = match (owned.share_group, stream_origin) {
                (Some((group, filter)), Some((sid, off))) => Some((group, filter, sid, off)),
                _ => None,
            };
            // Reserve pid in inflight_out temporarily? `alloc_packet_id` advances `next_packet_id`
            // strictly monotonically across the <= 16-item batch, so pids are already unique.
            pending_inflight.push(PendingInflight {
                pid,
                inflight: inf,
                record_ref,
                share_meta,
                persist,
            });
        } else if !is_shared && let Some((sid, off)) = stream_origin {
            cursor_advances.push((sid, off + 1));
        }
    }

    let to_persist: Vec<InflightOutWrite<'_>> = pending_inflight
        .iter()
        .filter(|p| p.persist)
        .map(|p| InflightOutWrite {
            packet_id: p.pid,
            inflight: &p.inflight,
            record_ref: p.record_ref,
            known_chunks: None,
        })
        .collect();

    // Persist durable inflight batch BEFORE flushing PUBLISH frames to TCP (Figure 4.2 / 4.3).
    let persisted_results: Option<Vec<u32>> = if !to_persist.is_empty() {
        match Box::pin(rt.store.upsert_inflight_out_batch(
            &state.client_id,
            state.generation,
            state.lease_rev,
            &to_persist,
        ))
        .await
        {
            Ok(Some(chunks)) => Some(chunks),
            Ok(None) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "MQTT session superseded during batched inflight persist",
                ));
            }
            Err(e) => {
                warn!(
                    "failed to batch-persist {} MQTT inflight row(s) for '{}': {e}",
                    to_persist.len(),
                    state.client_id
                );
                None
            }
        }
    } else {
        Some(Vec::new())
    };

    if !wire.is_empty() {
        writer.write_all(&wire).await?;
        writer.flush().await?;
    }

    let mut persist_idx = 0usize;
    let qos_sent_count = pending_inflight.len();
    for item in pending_inflight {
        let persisted_chunks = if item.persist {
            let chunks = persisted_results
                .as_ref()
                .and_then(|v| v.get(persist_idx).copied());
            persist_idx += 1;
            chunks
        } else {
            Some(0)
        };
        if let Some(meta) = item.share_meta {
            state.inflight_share_meta.insert(item.pid, meta);
        }
        state.inflight_out.insert(
            item.pid,
            OutboundInflightEntry {
                inflight: item.inflight,
                persisted_chunks,
            },
        );
    }
    state.consume_outbound_quota(qos_sent_count);

    for (sid, next_off) in cursor_advances {
        record_cursor_advance(rt, state, sid, next_off).await;
    }

    if sent_count > 0 {
        rt.ctx
            .metrics
            .mqtt_publishes_out_total
            .fetch_add(sent_count, Ordering::Relaxed);
    }
    Ok(())
}
