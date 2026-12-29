//! Inbound packet dispatch (`PUBLISH`, QoS 1/2 ACKs, `SUBSCRIBE`, `UNSUBSCRIBE`, `AUTH`)
//! and outbound delivery coordination.

mod batch;
mod outbound;
mod publish;
mod subscribe;

use broker_core::record_batch::MqttRecordMetadata;
use broker_core::security::AuthExchangeStep;
use bytes::Bytes;
use log::warn;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;

use crate::codec::{
    AckPacket, AuthPacket, DisconnectPacket, Packet, ProtocolVersion, reason,
    write_packet_with_policy,
};
use crate::store::{
    CloseDecision, InflightOutWrite, InflightStep, Qos2DeleteOutcome, ShareCursorUpdate,
};
use crate::sub_trie::SessionDelivery;

use super::lifecycle::{record_cursor_advance, unix_now_ms};
use super::{MqttRuntime, SessionState};

pub(super) use self::batch::{MAX_INBOUND_DECODE_BATCH, handle_inbound_batch};
pub(super) use self::outbound::{
    MAX_OUTBOUND_DELIVERY_BATCH, send_outbound_deliveries, send_outbound_delivery,
};
use self::publish::handle_inbound_publish;
use self::subscribe::{handle_subscribe, handle_unsubscribe};

pub(super) enum InboundAction {
    Continue,
    ClientDisconnect(CloseDecision),
    DisconnectWithError {
        reason_code: u8,
        reason_string: Option<String>,
    },
    CloseAbrupt,
}

/// MQTT 5 Table 3-10 and §3.14.2.2.2. The codec accepts packets from
/// either direction, but only a valid *client* normal close cancels a Will.
fn client_disconnect(
    packet: &DisconnectPacket,
    connect_expiry: u32,
    cap: Option<u32>,
) -> Result<(CloseDecision, Option<u32>), &'static str> {
    if !matches!(packet.reason_code, 0x00 | 0x04 | 0x80..=0x83 | 0x90 | 0x93..=0x99)
        || packet.server_reference.is_some()
    {
        return Err("server-only DISCONNECT reason or property");
    }
    if connect_expiry == 0 && packet.session_expiry_interval.is_some_and(|v| v > 0) {
        return Err("cannot set non-zero session expiry interval after CONNECT set 0");
    }
    let expiry = packet
        .session_expiry_interval
        .map(|v| v.min(cap.unwrap_or(u32::MAX)));
    let decision = if packet.reason_code == reason::NORMAL_DISCONNECTION {
        CloseDecision::Cancel
    } else {
        CloseDecision::Trigger
    };
    Ok((decision, expiry))
}

pub(super) async fn send_session_packet<W: AsyncWrite + Unpin>(
    writer: &mut W,
    state: &SessionState,
    packet: &Packet,
) -> std::io::Result<bool> {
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
            match client_disconnect(
                &d,
                state.connect_expiry_secs,
                rt.ctx.config.mqtt_max_session_expiry_secs,
            ) {
                Ok((decision, expiry)) => {
                    if let Some(expiry) = expiry {
                        state.session_expiry_secs = expiry;
                    }
                    InboundAction::ClientDisconnect(decision)
                }
                Err(message) => InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some(message.into()),
                },
            }
        }
        Packet::Auth(a) => handle_reauth(rt, state, writer, a).await,
        Packet::Publish(p) => handle_inbound_publish(rt, state, writer, p).await,
        Packet::PubAck(a) => {
            if !complete_outbound_ack(rt, state, a.packet_id).await {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::PubRec(a) => handle_pubrec(rt, state, writer, a).await,
        Packet::PubRel(a) => handle_pubrel(rt, state, writer, a).await,
        Packet::PubComp(a) => {
            if !complete_outbound_ack(rt, state, a.packet_id).await {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Packet::Subscribe(sub_pkt) => {
            match handle_subscribe(rt, state, writer, delivery_tx, sub_pkt).await {
                Ok(action) => action,
                Err(_) => InboundAction::CloseAbrupt,
            }
        }
        Packet::Unsubscribe(unsub_pkt) => {
            match handle_unsubscribe(rt, state, writer, unsub_pkt).await {
                Ok(action) => action,
                Err(_) => InboundAction::CloseAbrupt,
            }
        }
        // [MQTT-3.1.0-2] & §4.13.1: Second CONNECT or server-only packets from client -> Protocol Error.
        _ => InboundAction::DisconnectWithError {
            reason_code: reason::PROTOCOL_ERROR,
            reason_string: Some("unexpected MQTT control packet on active session".into()),
        },
    }
}

async fn handle_pubrec<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    a: AckPacket,
) -> InboundAction {
    // MQTT 5.0 §3.5.4, §4.9, [MQTT-4.8.2-6]: On PUBREC Reason Code >= 0x80, do NOT send
    // PUBREL; immediately release inflight packet ID & send quota and discard the message.
    if state.version == ProtocolVersion::V5 && a.reason_code >= 0x80 {
        if !complete_outbound_ack(rt, state, a.packet_id).await {
            return InboundAction::CloseAbrupt;
        }
        return InboundAction::Continue;
    }
    let is_shared = state.inflight_share_meta.contains_key(&a.packet_id);
    if let Some(entry) = state.inflight_out.get_mut(&a.packet_id) {
        entry.inflight.step = InflightStep::PubrelSent;
        entry.inflight.topic.clear();
        entry.inflight.metadata = MqttRecordMetadata::default();
        entry.inflight.sub_ids.clear();
        entry.inflight.payload = Bytes::new();
        if state.session_expiry_secs > 0 || is_shared {
            let write = InflightOutWrite {
                packet_id: a.packet_id,
                inflight: &entry.inflight,
                stream_ref: None,
                known_chunks: entry.persisted_chunks,
            };
            match rt
                .store
                .upsert_inflight_out(&state.client_id, state.generation, state.lease_rev, &write)
                .await
            {
                Ok(Some(chunks)) => entry.persisted_chunks = Some(chunks),
                Ok(None) => return InboundAction::CloseAbrupt,
                Err(e) => {
                    warn!(
                        "failed to persist MQTT PubrelSent {} for '{}': {e}",
                        a.packet_id, state.client_id
                    );
                    entry.persisted_chunks = None;
                }
            }
        }
    }
    let pubrel = Packet::PubRel(AckPacket {
        packet_id: a.packet_id,
        reason_code: reason::SUCCESS,
        reason_string: None,
    });
    if send_session_packet(writer, state, &pubrel).await.is_err() {
        return InboundAction::CloseAbrupt;
    }
    InboundAction::Continue
}

async fn handle_pubrel<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    a: AckPacket,
) -> InboundAction {
    let removed = state.remove_inbound_qos2(a.packet_id);
    let existed = if state.session_expiry_secs == 0 {
        removed.is_some()
    } else {
        let expected_rev = removed.and_then(|slot| slot.kv_rev);
        match rt
            .store
            .delete_qos2_in(
                &state.client_id,
                state.generation,
                state.lease_rev,
                a.packet_id,
                expected_rev,
            )
            .await
        {
            Ok(Qos2DeleteOutcome::Deleted) => true,
            Ok(Qos2DeleteOutcome::NotFound) | Err(_) => false,
            Ok(Qos2DeleteOutcome::EpochMismatch) => {
                return InboundAction::CloseAbrupt;
            }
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
    let pubcomp = Packet::PubComp(AckPacket {
        packet_id: a.packet_id,
        reason_code: rc,
        reason_string: reason_str,
    });
    if send_session_packet(writer, state, &pubcomp).await.is_err() {
        return InboundAction::CloseAbrupt;
    }
    InboundAction::Continue
}

/// Handle post-CONNECT MQTT 5.0 §4.12.1 Re-authentication (`AUTH` `0x19` / `0x18`).
async fn handle_reauth<W: AsyncWrite + Unpin>(
    rt: &MqttRuntime,
    state: &mut SessionState,
    writer: &mut W,
    pkt: AuthPacket,
) -> InboundAction {
    let Some(ref expected_method) = state.auth_method else {
        // [MQTT-4.12.0-7]: Client MUST NOT send AUTH if CONNECT had no Authentication Method.
        return InboundAction::DisconnectWithError {
            reason_code: reason::PROTOCOL_ERROR,
            reason_string: Some("AUTH received on connection without Authentication Method".into()),
        };
    };
    if pkt.auth_method.as_deref() != Some(expected_method.as_str()) {
        return InboundAction::DisconnectWithError {
            reason_code: reason::BAD_AUTHENTICATION_METHOD,
            reason_string: Some("AUTH method does not match original Authentication Method".into()),
        };
    }

    let step_res = match pkt.reason_code {
        reason::RE_AUTHENTICATE => {
            let Some(ref enh) = rt.ctx.security.enhanced_authenticator else {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::BAD_AUTHENTICATION_METHOD,
                    reason_string: Some("enhanced authenticator unavailable".into()),
                };
            };
            match enh
                .start(expected_method, pkt.auth_data.as_deref(), &state.peer_host)
                .await
            {
                Ok((sess, step)) => {
                    state.reauth_session = Some(sess);
                    Ok(step)
                }
                Err(e) => Err(e.to_string()),
            }
        }
        reason::CONTINUE_AUTHENTICATION => {
            let Some(ref mut sess) = state.reauth_session else {
                return InboundAction::DisconnectWithError {
                    reason_code: reason::PROTOCOL_ERROR,
                    reason_string: Some("unexpected AUTH(0x18) with no active re-auth".into()),
                };
            };
            sess.step(pkt.auth_data.as_deref())
                .await
                .map_err(|e| e.to_string())
        }
        _ => {
            return InboundAction::DisconnectWithError {
                reason_code: reason::PROTOCOL_ERROR,
                reason_string: Some("invalid client AUTH reason code".into()),
            };
        }
    };

    match step_res {
        Ok(AuthExchangeStep::Continue { data }) => {
            let resp = Packet::Auth(AuthPacket {
                reason_code: reason::CONTINUE_AUTHENTICATION,
                auth_method: Some(expected_method.clone()),
                auth_data: Some(Bytes::from(data)),
                reason_string: None,
                user_properties: Vec::new(),
            });
            if send_session_packet(writer, state, &resp).await.is_err() {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Ok(AuthExchangeStep::Success {
            principal,
            final_data,
        }) => {
            state.principal = principal;
            state.reauth_session = None;
            let resp = Packet::Auth(AuthPacket {
                reason_code: reason::SUCCESS,
                auth_method: Some(expected_method.clone()),
                auth_data: final_data.map(Bytes::from),
                reason_string: None,
                user_properties: Vec::new(),
            });
            if send_session_packet(writer, state, &resp).await.is_err() {
                return InboundAction::CloseAbrupt;
            }
            InboundAction::Continue
        }
        Ok(AuthExchangeStep::Fail { reason: msg }) | Err(msg) => {
            state.reauth_session = None;
            InboundAction::DisconnectWithError {
                reason_code: reason::NOT_AUTHORIZED,
                reason_string: Some(msg),
            }
        }
    }
}

/// Returns `false` if KV `delete_inflight_out` detected session supersession (`EpochMismatch`).
/// Layer 1 (KV `delete_inflight_out`) ALWAYS executes BEFORE Layer 2 (`upsert_share_cursor`).
async fn complete_outbound_ack(rt: &MqttRuntime, state: &mut SessionState, packet_id: u16) -> bool {
    let was_shared = state.inflight_share_meta.remove(&packet_id);
    let is_shared = was_shared.is_some();
    let Some(entry) = state.inflight_out.remove(&packet_id) else {
        return true;
    };
    state.replenish_outbound_quota(1);
    if state.session_expiry_secs > 0 || is_shared {
        match rt
            .store
            .delete_inflight_out(
                &state.client_id,
                state.generation,
                state.lease_rev,
                packet_id,
                entry.persisted_chunks,
            )
            .await
        {
            Ok(true) => {}
            Ok(false) => return false,
            Err(e) => {
                warn!(
                    "failed to delete MQTT inflight {packet_id} for '{}': {e}",
                    state.client_id
                );
                return true;
            }
        }
    }
    if let Some((group, filter, sid, off)) = was_shared {
        let now_ms = unix_now_ms();
        let update = ShareCursorUpdate {
            session_epoch: state.session_epoch,
            share_group: &group,
            filter: &filter,
            stream_id: sid,
            ack_offset: off + 1,
            updated_at_ms: now_ms,
        };
        match rt
            .store
            .upsert_share_cursor(&state.client_id, state.generation, state.lease_rev, &update)
            .await
        {
            Ok(false) => return false,
            Ok(true) => {}
            Err(e) => warn!(
                "failed to advance MQTT share cursor for '{}': {e}",
                state.client_id
            ),
        }
    } else if let Some(sid) = entry.inflight.stream_id {
        record_cursor_advance(rt, state, sid, entry.inflight.offset + 1).await;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_valid_normal_client_disconnect_cancels() {
        let mut packet = DisconnectPacket::default();
        assert_eq!(
            client_disconnect(&packet, 0, None),
            Ok((CloseDecision::Cancel, None))
        );
        for code in [0x04, 0x80, 0x81, 0x82, 0x83, 0x90, 0x93, 0x99] {
            packet.reason_code = code;
            assert_eq!(
                client_disconnect(&packet, 0, None),
                Ok((CloseDecision::Trigger, None))
            );
        }
        packet.reason_code = reason::SESSION_TAKEN_OVER;
        assert!(client_disconnect(&packet, 0, None).is_err());
        packet.reason_code = reason::NORMAL_DISCONNECTION;
        packet.server_reference = Some("server".into());
        assert!(client_disconnect(&packet, 0, None).is_err());
    }

    #[test]
    fn expiry_override_validates_original_connect_before_capping() {
        let packet = DisconnectPacket {
            session_expiry_interval: Some(30),
            ..Default::default()
        };
        assert!(client_disconnect(&packet, 0, Some(0)).is_err());
        assert_eq!(
            client_disconnect(&packet, 1, Some(0)),
            Ok((CloseDecision::Cancel, Some(0)))
        );
        assert_eq!(
            client_disconnect(&packet, 1, Some(10)),
            Ok((CloseDecision::Cancel, Some(10)))
        );
    }
}
