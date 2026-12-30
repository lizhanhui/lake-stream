//! MQTT `CONNECT` handshake, Enhanced Auth (`AUTH` §4.12), Will validation, lease acquisition,
//! local registration, and `CONNACK` emission.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::errors::BrokerError;
use broker_core::mesh::MeshMsg;
use broker_core::routing::validate_concrete_topic;
use broker_core::security::{
    AclOperation, AclResource, AuditEvent, AuditOutcome, AuthCredentials, AuthExchangeStep,
    Principal, ProtocolKind,
};
use bytes::Bytes;
use log::{debug, warn};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::codec::{
    AuthPacket, ConnAckPacket, ConnectPacket, MqttCodecError, MqttFrameReader, Packet,
    ProtocolVersion, reason, write_packet_with_policy,
};
use crate::store::{
    CloseDecision, LeaseAcquireOutcome, MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES, SocketId,
};

use super::lifecycle::{acquire_session_lease, cleanup_disconnect};
use super::{
    CONNECT_HANDSHAKE_TIMEOUT, MqttRuntime, NEXT_CONN_ID, OutboundTopicAliases, SessionState,
};

pub(super) struct EstablishedConnection {
    pub(super) state: SessionState,
    pub(super) lease_res: LeaseAcquireOutcome,
    pub(super) kick_rx: oneshot::Receiver<u8>,
    pub(super) takeover_dispatch: Option<JoinHandle<()>>,
}

pub(super) async fn establish_connection<R, W>(
    rt: &mut Arc<MqttRuntime>,
    peer_addr: SocketAddr,
    tls_peer_cn: Option<String>,
    max_packet_bytes: usize,
    reader: &mut R,
    writer: &mut W,
    frame_reader: &mut MqttFrameReader,
) -> Option<EstablishedConnection>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let connect = match read_initial_connect(reader, frame_reader).await {
        Ok(c) => c,
        Err(MqttCodecError::UnsupportedProtocolVersion { version: level, .. }) => {
            // [MQTT-3.1.2-2]: v3.1.1 MUST send CONNACK(0x01) before closing; v5 sends CONNACK(0x84).
            let (resp_ver, rc) = if level > 5 {
                (ProtocolVersion::V5, reason::UNSUPPORTED_PROTOCOL_VERSION)
            } else {
                (ProtocolVersion::V311, 0x01u8)
            };
            let pkt = Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: rc,
                reason_string: Some(format!("unsupported MQTT protocol level {level}")),
                ..Default::default()
            });
            let _ = write_packet_with_policy(writer, resp_ver, &pkt, true, None).await;
            return None;
        }
        Err(e) => {
            debug!("mqtt {peer_addr} handshake failed: {e}");
            return None;
        }
    };

    let version = connect.version;

    // MQTT 5.0 §4.11 Server Redirection (`0x9C Use another server` / `0x9D Server moved`).
    if let Some(ref target) = rt.ctx.config.mqtt_server_reference
        && !target.is_empty()
    {
        if version == ProtocolVersion::V5 {
            let rc = if rt.ctx.config.mqtt_redirect_permanent {
                reason::SERVER_MOVED
            } else {
                reason::USE_ANOTHER_SERVER
            };
            let pkt = Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: rc,
                server_reference: Some(target.clone()),
                reason_string: Some(format!("redirecting to {target}")),
                ..Default::default()
            });
            let _ = write_packet_with_policy(
                writer,
                version,
                &pkt,
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
        } else {
            let pkt = Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: 0x03, // Server Unavailable
                ..Default::default()
            });
            let _ = write_packet_with_policy(writer, version, &pkt, true, None).await;
        }
        return None;
    }

    // Authenticate via Enhanced Auth (`AUTH` §4.12) OR standard username/password/anonymous AuthN
    // BEFORE acquiring any session lease or kicking any existing client with the same ClientID.
    let peer_host = peer_addr.ip().to_string();
    let (principal, connack_auth_method, connack_auth_data) =
        if let Some(ref method) = connect.auth_method {
            match run_enhanced_auth_handshake(
                rt,
                &connect,
                method,
                &peer_host,
                reader,
                writer,
                frame_reader,
            )
            .await
            {
                Ok((p, final_data)) => (p, Some(method.clone()), final_data),
                Err((rc, msg)) => {
                    let event = AuditEvent {
                        timestamp_ms: AuditEvent::now_ms(),
                        protocol: ProtocolKind::Mqtt,
                        principal: Principal::anonymous(),
                        client_host: peer_host,
                        client_id: connect.client_id.clone(),
                        action: "CONNECT".into(),
                        resource: "cluster".into(),
                        outcome: AuditOutcome::Denied,
                        error_code: rc as i16,
                    };
                    rt.ctx.security.audit.record(event);
                    let pkt = Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: rc,
                        reason_string: Some(msg),
                        ..Default::default()
                    });
                    let _ = write_packet_with_policy(
                        writer,
                        version,
                        &pkt,
                        connect.request_problem_information,
                        connect.maximum_packet_size,
                    )
                    .await;
                    return None;
                }
            }
        } else if let Some(cn) = tls_peer_cn
            && connect.username.is_none()
            && connect.password.is_none()
        {
            // mTLS client certificate identity when no explicit MQTT username/password was provided.
            (Principal::user(cn), None, None)
        } else {
            let creds = if connect.username.is_some() || connect.password.is_some() {
                AuthCredentials::UserPassword {
                    username: connect.username.clone().unwrap_or_default(),
                    password: connect
                        .password
                        .as_ref()
                        .map(|b| b.to_vec())
                        .unwrap_or_default(),
                }
            } else {
                AuthCredentials::Anonymous
            };
            match rt
                .ctx
                .security
                .authenticator
                .authenticate(ProtocolKind::Mqtt, &creds, &peer_host)
                .await
            {
                Ok(p) => (p, None, None),
                Err(_) => {
                    let rc = if version == ProtocolVersion::V5 {
                        reason::NOT_AUTHORIZED
                    } else {
                        0x05 // MQTT 3.1.1: Connection Refused, not authorized
                    };
                    let event = AuditEvent {
                        timestamp_ms: AuditEvent::now_ms(),
                        protocol: ProtocolKind::Mqtt,
                        principal: Principal::anonymous(),
                        client_host: peer_host,
                        client_id: connect.client_id.clone(),
                        action: "CONNECT".into(),
                        resource: "cluster".into(),
                        outcome: AuditOutcome::Denied,
                        error_code: rc as i16,
                    };
                    rt.ctx.security.audit.record(event);
                    let pkt = Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: rc,
                        reason_string: Some("authentication failed".to_string()),
                        ..Default::default()
                    });
                    let _ = write_packet_with_policy(
                        writer,
                        version,
                        &pkt,
                        connect.request_problem_information,
                        connect.maximum_packet_size,
                    )
                    .await;
                    return None;
                }
            }
        };

    let assigned_client_id = if connect.client_id.is_empty() {
        if version == ProtocolVersion::V311 && !connect.clean_start {
            let pkt = Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: 0x02,
                ..Default::default()
            });
            let _ = write_packet_with_policy(
                writer,
                version,
                &pkt,
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
            return None;
        }
        Some(format!("ls-{}", Uuid::new_v4().simple()))
    } else {
        None
    };
    let client_id = assigned_client_id
        .clone()
        .unwrap_or_else(|| connect.client_id.clone());

    // MQTT-015: Reject overlong client_id with protocol-specific CONNACK before touching KV.
    if client_id.len() > MAX_CLIENT_ID_BYTES {
        let rc = if version == ProtocolVersion::V5 {
            reason::CLIENT_IDENTIFIER_NOT_VALID
        } else {
            0x02 // MQTT 3.1.1: Identifier Rejected
        };
        let pkt = Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: rc,
            reason_string: Some(format!(
                "client identifier exceeds maximum length of {MAX_CLIENT_ID_BYTES} bytes"
            )),
            ..Default::default()
        });
        let _ = write_packet_with_policy(
            writer,
            version,
            &pkt,
            connect.request_problem_information,
            connect.maximum_packet_size,
        )
        .await;
        return None;
    }

    // Validate Will topic, capability limits (`[MQTT-3.2.2-12]`, `[MQTT-3.2.2-13]`), and UTF-8 PFI.
    let max_qos_cfg = rt.ctx.config.mqtt_max_qos.min(2);
    if let Some(ref w) = connect.will {
        if w.topic.len() > MAX_TOPIC_BYTES || validate_concrete_topic(&w.topic).is_err() {
            if version == ProtocolVersion::V5 {
                let pkt = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: reason::TOPIC_NAME_INVALID,
                    reason_string: Some(format!(
                        "will topic invalid or exceeds maximum length of {MAX_TOPIC_BYTES} bytes"
                    )),
                    ..Default::default()
                });
                let _ = write_packet_with_policy(
                    writer,
                    version,
                    &pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await;
            }
            return None;
        }
        if (w.qos as u8) > max_qos_cfg {
            if version == ProtocolVersion::V5 {
                let pkt = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: reason::QOS_NOT_SUPPORTED,
                    reason_string: Some(format!(
                        "will QoS {} exceeds maximum supported QoS {max_qos_cfg}",
                        w.qos as u8
                    )),
                    ..Default::default()
                });
                let _ = write_packet_with_policy(
                    writer,
                    version,
                    &pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await;
            }
            return None;
        }
        if w.retain && !rt.ctx.config.mqtt_retain_available {
            if version == ProtocolVersion::V5 {
                let pkt = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: reason::RETAIN_NOT_SUPPORTED,
                    reason_string: Some("retained messages are disabled".to_string()),
                    ..Default::default()
                });
                let _ = write_packet_with_policy(
                    writer,
                    version,
                    &pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await;
            }
            return None;
        }
        if rt.ctx.config.mqtt_validate_utf8_payload
            && w.payload_format_indicator == Some(1)
            && std::str::from_utf8(&w.payload).is_err()
        {
            if version == ProtocolVersion::V5 {
                let pkt = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: reason::PAYLOAD_FORMAT_INVALID,
                    reason_string: Some("will payload is not valid UTF-8".to_string()),
                    ..Default::default()
                });
                let _ = write_packet_with_policy(
                    writer,
                    version,
                    &pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await;
            }
            return None;
        }
        let authorizer = &rt.ctx.security.authorizer;
        if !authorizer.is_allow_all()
            && !authorizer
                .authorize(
                    &principal,
                    AclOperation::Write,
                    &AclResource::mqtt_topic(&w.topic),
                )
                .await
                .is_allowed()
        {
            let rc = if version == ProtocolVersion::V5 {
                reason::NOT_AUTHORIZED
            } else {
                0x05
            };
            let event = AuditEvent {
                timestamp_ms: AuditEvent::now_ms(),
                protocol: ProtocolKind::Mqtt,
                principal,
                client_host: peer_host,
                client_id,
                action: "CONNECT".into(),
                resource: format!("topic:{}", w.topic),
                outcome: AuditOutcome::Denied,
                error_code: rc as i16,
            };
            rt.ctx.security.audit.record(event);
            let pkt = Packet::ConnAck(ConnAckPacket {
                reason_code: rc,
                reason_string: Some("not authorized to publish Will".into()),
                ..Default::default()
            });
            let _ = write_packet_with_policy(
                writer,
                version,
                &pkt,
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
            return None;
        }
    }

    // Apply server-side Session Expiry cap and Server Keep Alive upper cap (MQTT 5.0 §3.2.2.3).
    let (effective_session_expiry, connack_session_expiry) = if version == ProtocolVersion::V5
        && let Some(cap) = rt.ctx.config.mqtt_max_session_expiry_secs
        && connect.session_expiry_interval > cap
    {
        (cap, Some(cap))
    } else {
        (connect.session_expiry_interval, None)
    };
    let (effective_keep_alive, connack_server_keep_alive) = if version == ProtocolVersion::V5
        && let Some(cap) = rt.ctx.config.mqtt_server_keep_alive_secs
        && (connect.keep_alive == 0 || connect.keep_alive > cap)
    {
        (cap, Some(cap))
    } else {
        (connect.keep_alive, None)
    };

    if !rt.ctx.registry.is_registered_alive() {
        return None;
    }
    let local = rt.ctx.registry.local();
    let socket = SocketId {
        broker_id: local.broker_id,
        incarnation_id: local.incarnation_id,
        conn_id: NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed),
    };
    // Child-table writes use this connection's owner fence, not just a
    // potentially recycled epoch. The server and recovery store stay unbound.
    Arc::make_mut(rt).store.socket = Some(socket);
    let lease_res =
        match acquire_session_lease(rt, &client_id, socket, &connect, effective_session_expiry)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("mqtt {peer_addr} session lease txn failed for '{client_id}': {e}");
                let rc = if version == ProtocolVersion::V5 {
                    match e {
                        BrokerError::MessageTooLarge { .. } => reason::PACKET_TOO_LARGE,
                        _ => reason::SERVER_UNAVAILABLE,
                    }
                } else {
                    0x03
                };
                let pkt = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: rc,
                    reason_string: None,
                    ..Default::default()
                });
                let _ = write_packet_with_policy(
                    writer,
                    version,
                    &pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await;
                return None;
            }
        };

    let session_epoch = lease_res.session_epoch;
    if let Some(old) = &lease_res.previous_live_owner {
        rt.ctx
            .metrics
            .mqtt_session_takeovers_total
            .fetch_add(1, Ordering::Relaxed);
        if old.broker_id != socket.broker_id {
            let msg = MeshMsg::KickSession {
                client_id: client_id.clone(),
                target_incarnation_id: old.incarnation_id,
                target_conn_id: old.conn_id,
                new_kv_revision: lease_res.root_revision,
                reason_code: reason::SESSION_TAKEN_OVER,
            };
            rt.ctx.mesh.send_to_broker(old.broker_id, &msg);
        } else {
            rt.active_sessions.kick(
                &client_id,
                old.socket(),
                reason::SESSION_TAKEN_OVER,
                &rt.local_subs,
            );
        }
    }

    // Lock-free linearizable local registration: register (kv_revision, socket) locally,
    // then confirm KV `b"s"` is still at `lease_res.root_revision` (zero SQL!).
    let local_rx = rt
        .active_sessions
        .register(client_id.clone(), lease_res.root_revision, socket);
    let confirmed = if local_rx.is_some() && rt.ctx.registry.is_registered_alive() {
        rt.store
            .confirm_lease_current(&client_id, &lease_res.lease)
            .await
    } else {
        Ok(false)
    };
    let kick_rx = match (local_rx, confirmed) {
        (Some(rx), Ok(true)) if rt.ctx.registry.is_registered_alive() => rx,
        (_, result) => {
            if let Err(e) = result {
                warn!("MQTT socket ownership KV recheck failed: {e}");
            }
            cleanup_disconnect(
                rt,
                &client_id,
                lease_res.lease,
                effective_session_expiry,
                CloseDecision::Trigger,
                std::time::Instant::now(),
                vec![],
            )
            .await;
            return None;
        }
    };
    if lease_res.purge_generation.is_some() {
        rt.will_coord.notify_purge(&client_id);
    }
    if lease_res.cancelled_will {
        rt.will_coord.notify_cleanup(&client_id);
    }
    // Also remove any local zombie left by a missed remote kick.
    rt.active_sessions.if_current(&client_id, socket, || {
        rt.local_subs.unsubscribe_all(&client_id)
    });

    let server_receive_maximum = rt.ctx.config.mqtt_default_receive_maximum.max(1);
    let server_topic_alias_maximum = rt.ctx.config.mqtt_topic_alias_maximum;
    // [MQTT-3.1.2-28]: Return Response Information ONLY when client set Request Response Info = 1.
    let connack_response_info =
        if version == ProtocolVersion::V5 && connect.request_response_information {
            rt.ctx.config.mqtt_response_information.clone()
        } else {
            None
        };

    let connack = ConnAckPacket {
        session_present: lease_res.session_present,
        reason_code: reason::SUCCESS,
        assigned_client_id,
        session_expiry_interval: connack_session_expiry,
        receive_maximum: Some(server_receive_maximum),
        maximum_qos: (max_qos_cfg < 2).then_some(max_qos_cfg),
        maximum_packet_size: Some(max_packet_bytes.min(u32::MAX as usize) as u32),
        topic_alias_maximum: (server_topic_alias_maximum > 0).then_some(server_topic_alias_maximum),
        server_keep_alive: connack_server_keep_alive,
        response_information: connack_response_info,
        server_reference: None,
        auth_method: connack_auth_method.clone(),
        auth_data: connack_auth_data,
        reason_string: None,
        user_properties: Vec::new(),
        retain_available: rt.ctx.config.mqtt_retain_available,
        wildcard_subscription_available: rt.ctx.config.mqtt_wildcard_sub_available,
        subscription_identifiers_available: rt.ctx.config.mqtt_sub_id_available,
        shared_subscription_available: rt.ctx.config.mqtt_shared_sub_available,
    };
    let connack_pkt = Packet::ConnAck(connack);
    if !matches!(
        write_packet_with_policy(
            writer,
            version,
            &connack_pkt,
            connect.request_problem_information,
            connect.maximum_packet_size,
        )
        .await,
        Ok(true)
    ) {
        cleanup_disconnect(
            rt,
            &client_id,
            lease_res.lease,
            effective_session_expiry,
            CloseDecision::Trigger,
            std::time::Instant::now(),
            vec![],
        )
        .await;
        return None;
    }

    // The displaced owner's route must not block the replacement's
    // DISCONNECT or eviction. At most one hint per connection, joined after
    // its own close decision so ordinary teardown cannot interrupt a route.
    let takeover_dispatch = lease_res.ready_will_id.map(|id| {
        let coord = rt.will_coord.clone();
        let client_id = client_id.clone();
        tokio::spawn(async move {
            if let Err(e) = coord.dispatch(&client_id, id).await {
                warn!("takeover Will {id} deferred to sweeper: {e}");
            }
        })
    });

    let peer_receive_maximum = connect.receive_maximum.unwrap_or(65_535).max(1) as usize;
    let outbound_topic_aliases = if version == ProtocolVersion::V5 {
        OutboundTopicAliases::new(connect.topic_alias_maximum)
    } else {
        None
    };
    let state = SessionState {
        client_id,
        principal,
        peer_host,
        version,
        generation: lease_res.generation,
        lease_rev: lease_res.root_revision,
        session_epoch,
        socket,
        connect_expiry_secs: connect.session_expiry_interval,
        session_expiry_secs: effective_session_expiry,
        keep_alive_secs: effective_keep_alive,
        peer_receive_maximum,
        outbound_send_quota: peer_receive_maximum,
        server_receive_maximum: server_receive_maximum as usize,
        conn_inbound_qos2_count: 0,
        server_topic_alias_maximum,
        request_problem_information: connect.request_problem_information,
        peer_max_packet_size: connect.maximum_packet_size,
        auth_method: connack_auth_method,
        reauth_session: None,
        next_packet_id: 1,
        inflight_out: HashMap::new(),
        deferred_inflight_resends: VecDeque::new(),
        inbound_qos2_inflight: HashMap::new(),
        inflight_share_meta: HashMap::new(),
        known_cursors: HashMap::new(),
        pending_cursors: HashMap::new(),
        pending_cursor_acks: 0,
        delivered_offsets: HashMap::new(),
        inbound_topic_aliases: HashMap::new(),
        outbound_topic_aliases,
        known_filters: HashMap::new(),
        deferred_outbound: VecDeque::new(),
        delivery_tx: None,
        delivery_rx: None,
        qos0_tx: None,
        qos0_worker: None,
        retained_jobs_tx: None,
        retained_rx: None,
        retained_worker: None,
    };

    Some(EstablishedConnection {
        state,
        lease_res,
        kick_rx,
        takeover_dispatch,
    })
}

/// Drive the MQTT 5.0 §4.12 Enhanced Authentication `CONNECT -> AUTH(0x18)* -> CONNACK` exchange.
async fn run_enhanced_auth_handshake<R, W>(
    rt: &MqttRuntime,
    connect: &ConnectPacket,
    method: &str,
    peer_host: &str,
    reader: &mut R,
    writer: &mut W,
    frame_reader: &mut MqttFrameReader,
) -> Result<(Principal, Option<Bytes>), (u8, String)>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let Some(ref enh) = rt.ctx.security.enhanced_authenticator else {
        return Err((
            reason::BAD_AUTHENTICATION_METHOD,
            format!("enhanced authentication method '{method}' is not supported"),
        ));
    };
    if !enh.supports_method(method) {
        return Err((
            reason::BAD_AUTHENTICATION_METHOD,
            format!("unsupported authentication method '{method}'"),
        ));
    }

    let (mut auth_sess, mut step) = enh
        .start(method, connect.auth_data.as_deref(), peer_host)
        .await
        .map_err(|e| (reason::NOT_AUTHORIZED, e.to_string()))?;

    let deadline = tokio::time::Instant::now() + CONNECT_HANDSHAKE_TIMEOUT;
    for _round in 0..8 {
        match step {
            AuthExchangeStep::Success {
                principal,
                final_data,
            } => {
                return Ok((principal, final_data.map(Bytes::from)));
            }
            AuthExchangeStep::Fail { reason: msg } => {
                return Err((reason::NOT_AUTHORIZED, msg));
            }
            AuthExchangeStep::Continue { data } => {
                let auth_pkt = Packet::Auth(AuthPacket {
                    reason_code: reason::CONTINUE_AUTHENTICATION,
                    auth_method: Some(method.to_string()),
                    auth_data: Some(Bytes::from(data)),
                    reason_string: None,
                    user_properties: Vec::new(),
                });
                write_packet_with_policy(
                    writer,
                    ProtocolVersion::V5,
                    &auth_pkt,
                    connect.request_problem_information,
                    connect.maximum_packet_size,
                )
                .await
                .map_err(|e| (reason::UNSPECIFIED_ERROR, e.to_string()))?;

                // Await client AUTH(0x18) response ([MQTT-3.1.2-30]: only AUTH or DISCONNECT allowed).
                let next_pkt = read_next_handshake_packet(reader, frame_reader, deadline)
                    .await
                    .map_err(|e| (e.v5_reason_code(), e.to_string()))?;
                match next_pkt {
                    Packet::Auth(a) => {
                        if a.reason_code != reason::CONTINUE_AUTHENTICATION {
                            return Err((
                                reason::PROTOCOL_ERROR,
                                "expected AUTH with reason code 0x18 (Continue authentication)"
                                    .into(),
                            ));
                        }
                        if a.auth_method.as_deref() != Some(method) {
                            return Err((
                                reason::BAD_AUTHENTICATION_METHOD,
                                "AUTH method mismatch during handshake".into(),
                            ));
                        }
                        step = auth_sess
                            .step(a.auth_data.as_deref())
                            .await
                            .map_err(|e| (reason::NOT_AUTHORIZED, e.to_string()))?;
                    }
                    Packet::Disconnect(_) => {
                        return Err((reason::NORMAL_DISCONNECTION, "client disconnected".into()));
                    }
                    _ => {
                        return Err((
                            reason::PROTOCOL_ERROR,
                            "only AUTH or DISCONNECT allowed during enhanced auth handshake".into(),
                        ));
                    }
                }
            }
        }
    }
    Err((
        reason::NOT_AUTHORIZED,
        "enhanced authentication exceeded maximum rounds".into(),
    ))
}

async fn read_next_handshake_packet<R: AsyncRead + Unpin>(
    reader: &mut R,
    frame_reader: &mut MqttFrameReader,
    deadline: tokio::time::Instant,
) -> Result<Packet, MqttCodecError> {
    loop {
        if let Some(pkt) = frame_reader.try_decode(Some(ProtocolVersion::V5))? {
            return Ok(pkt);
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(MqttCodecError::io("AUTH handshake timeout"));
        }
        let n = tokio::time::timeout(rem, frame_reader.read_more(reader))
            .await
            .map_err(|_| MqttCodecError::io("AUTH handshake timeout"))?
            .map_err(|e| MqttCodecError::io(e.to_string()))?;
        if n == 0 {
            return Err(MqttCodecError::io("EOF during AUTH handshake"));
        }
    }
}

async fn read_initial_connect<R: AsyncRead + Unpin>(
    reader: &mut R,
    frame_reader: &mut MqttFrameReader,
) -> Result<ConnectPacket, MqttCodecError> {
    let deadline = tokio::time::Instant::now() + CONNECT_HANDSHAKE_TIMEOUT;
    loop {
        if let Some(pkt) = frame_reader.try_decode(None)? {
            return match pkt {
                Packet::Connect(c) => Ok(c),
                _ => Err(MqttCodecError::protocol_error(
                    "first packet must be CONNECT",
                )),
            };
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(MqttCodecError::io("CONNECT handshake timeout"));
        }
        let n = tokio::time::timeout(rem, frame_reader.read_more(reader))
            .await
            .map_err(|_| MqttCodecError::io("CONNECT handshake timeout"))?
            .map_err(|e| MqttCodecError::io(e.to_string()))?;
        if n == 0 {
            return Err(MqttCodecError::io("EOF before CONNECT"));
        }
    }
}
