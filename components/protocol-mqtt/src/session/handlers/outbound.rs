//! Outbound delivery emission, Topic Alias resolution, and durable inflight persistence.

use std::sync::atomic::Ordering;

use log::warn;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::codec::{Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS};
use crate::store::{InflightOut, InflightStep};
use crate::sub_trie::SessionDelivery;

use super::super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::super::{MqttRuntime, OutboundInflightEntry, SessionState};
use super::send_session_packet;

pub(in crate::session) async fn send_outbound_delivery<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    delivery: SessionDelivery,
) -> Result<(), std::io::Error> {
    let is_shared = delivery.share_group.is_some();
    // MQTT 5.0 §4.8.2: Non-shared and Shared subscriptions matching the same message are
    // independent deliveries. Only deduplicate non-shared deliveries against the client's
    // non-shared `delivered_offsets` window so a shared delivery is never suppressed by (or
    // pollutes) an overlapping non-shared subscription on the same stream.
    if !is_shared
        && let Some((sid, off)) = delivery.stream_origin
        && !state
            .delivered_offsets
            .entry(sid)
            .or_default()
            .mark_delivered(off)
    {
        return Ok(());
    }

    let retain_flag = delivery.retain_as_published && delivery.meta.retain;

    // Fast path for high-fanout QoS 0 broadcasts: write the shared pre-encoded MQTT v5 PUBLISH
    // frame directly with zero per-subscriber encoding or BytesMut allocation.
    if let Some(raw) = delivery.preencoded_v5_qos0.as_ref()
        && state.version == ProtocolVersion::V5
        && delivery.granted_qos == QoS::AtMostOnce
        && !retain_flag
        && delivery.sub_ids.is_empty()
        && state.outbound_topic_aliases.is_none()
        && state.request_problem_information
    {
        if state
            .peer_max_packet_size
            .is_some_and(|max| raw.len() > max as usize)
        {
            if !is_shared && let Some((sid, off)) = delivery.stream_origin {
                record_cursor_advance(rt, state, sid, off + 1).await;
            }
            return Ok(());
        }
        writer.write_all(raw).await?;
        writer.flush().await?;
        if !is_shared && let Some((sid, off)) = delivery.stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }

    let now_ms = unix_now_ms();
    let Some(mut props) = PublishProperties::from_record_metadata(&delivery.meta, now_ms) else {
        return Ok(());
    };
    props.subscription_identifiers = delivery.sub_ids.clone();

    // Outbound Server-to-Client Topic Alias resolution (§3.3.2.3.4): prepare before send and
    // commit ONLY if the packet is actually sent (not discarded by Maximum Packet Size).
    let (wire_topic, wire_alias, alias_is_new) =
        if let Some(ref aliases) = state.outbound_topic_aliases {
            aliases.prepare(&delivery.topic)
        } else {
            (delivery.topic.clone(), None, false)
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
        payload: delivery.payload.clone(),
        properties: props,
    });

    // [MQTT-3.1.2-24] / [MQTT-3.1.2-25]: Check Maximum Packet Size BEFORE persisting inflight.
    // If oversized, discard without sending and treat delivery as completed (advance cursor).
    let sent = send_session_packet(writer, state, &pkt).await?;
    if !sent {
        if !is_shared && let Some((sid, off)) = delivery.stream_origin {
            record_cursor_advance(rt, state, sid, off + 1).await;
        }
        return Ok(());
    }
    if let (Some(aliases), Some(alias)) = (&mut state.outbound_topic_aliases, wire_alias) {
        aliases.commit(&delivery.topic, alias, alias_is_new);
    }

    if let Some(pid) = candidate_pkt_id {
        let inf = InflightOut {
            step: InflightStep::PublishSent,
            qos: delivery.granted_qos as u8,
            retain: retain_flag,
            stream_id: (!is_shared)
                .then(|| delivery.stream_origin.map(|(s, _)| s))
                .flatten(),
            offset: delivery.stream_origin.map(|(_, o)| o).unwrap_or(0),
            topic: delivery.topic,
            metadata: delivery.meta,
            sub_ids: delivery.sub_ids,
            payload: delivery.payload,
        };
        let persisted_chunks = if state.session_expiry_secs > 0 || delivery.share_group.is_some() {
            match rt
                .store
                .upsert_inflight_out(
                    &state.client_id,
                    state.generation,
                    state.lease_rev,
                    pid,
                    &inf,
                    None,
                )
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
        if let (Some((group, filter)), Some((sid, off))) =
            (delivery.share_group, delivery.stream_origin)
        {
            state
                .inflight_share_meta
                .insert(pid, (group, filter, sid, off));
        }
        state.inflight_out.insert(
            pid,
            OutboundInflightEntry {
                inflight: inf,
                persisted_chunks,
            },
        );
    } else if !is_shared && let Some((sid, off)) = delivery.stream_origin {
        record_cursor_advance(rt, state, sid, off + 1).await;
    }

    rt.ctx
        .metrics
        .mqtt_publishes_out_total
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
}
