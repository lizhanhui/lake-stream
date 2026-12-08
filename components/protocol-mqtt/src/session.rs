//! Stateless per-connection MQTT `SessionActor` and cross-node takeover registry (`ActiveSessions`).

mod handlers;
mod lifecycle;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::mesh::MeshMsg;
use broker_core::publish::MqttPublishInput;
use broker_core::record_batch::MqttRecordMeta;
use broker_core::security::{AuditEvent, AuditOutcome, AuthCredentials, Principal, ProtocolKind};
use bytes::Bytes;
use common::types::StreamId;
use log::{debug, warn};
use parking_lot::Mutex;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use uuid::Uuid;

use crate::codec::{
    ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, MqttFrameReader, Packet,
    ProtocolVersion, reason, write_packet_with_policy,
};
use crate::retained::RetainedStore;
use crate::store::{DurableSub, InflightOut, MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES, MqttStateStore};
use crate::sub_trie::{LocalSubTrie, SessionDelivery};
use crate::tailer::StreamOffsetWindow;
use crate::will::WillCoordinator;

use self::handlers::{InboundAction, handle_inbound_packet, send_outbound_delivery};
use self::lifecycle::{
    acquire_session_lease, cleanup_disconnect, flush_pending_cursors, restore_persistent_session,
};

pub const DELIVERY_CHANNEL_CAP: usize = 2048;
const CURSOR_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
pub(super) const CURSOR_FLUSH_BATCH_COUNT: usize = 64;
const CONNECT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);

/// Monotonic connection ID generator local to this broker process.
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Local active connection registry enabling immediate `KickSession` on ClientID collision.
#[derive(Default)]
pub struct ActiveSessions {
    entries: Mutex<HashMap<String, (u64 /* session_epoch */, oneshot::Sender<u8>)>>,
}

impl ActiveSessions {
    pub fn register(&self, client_id: String, session_epoch: u64) -> oneshot::Receiver<u8> {
        let (tx, rx) = oneshot::channel();
        let old = self.entries.lock().insert(client_id, (session_epoch, tx));
        if let Some((old_epoch, old_tx)) = old
            && old_epoch < session_epoch
        {
            let _ = old_tx.send(reason::SESSION_TAKEN_OVER);
        }
        rx
    }

    pub fn unregister(&self, client_id: &str, session_epoch: u64) {
        let mut guard = self.entries.lock();
        if guard
            .get(client_id)
            .is_some_and(|(ep, _)| *ep == session_epoch)
        {
            guard.remove(client_id);
        }
    }

    pub fn kick_if_older(&self, client_id: &str, new_epoch: u64, reason_code: u8) {
        let mut guard = self.entries.lock();
        if guard.get(client_id).is_some_and(|(ep, _)| *ep < new_epoch)
            && let Some((_, tx)) = guard.remove(client_id)
        {
            let _ = tx.send(reason_code);
        }
    }
}

/// Shared runtime services passed into each connection handler.
pub struct MqttRuntime {
    pub ctx: Arc<BrokerContext>,
    pub store: MqttStateStore,
    pub local_subs: Arc<LocalSubTrie>,
    pub retained: Arc<RetainedStore>,
    pub will_coord: Arc<WillCoordinator>,
    pub active_sessions: Arc<ActiveSessions>,
}

pub(super) struct Qos0ForwardJob {
    pub(super) topic: String,
    pub(super) payload: Bytes,
    pub(super) meta: MqttRecordMeta,
    pub(super) retain: bool,
}

pub(super) struct SessionState {
    pub(super) client_id: String,
    pub(super) principal: Principal,
    pub(super) peer_host: String,
    pub(super) version: ProtocolVersion,
    pub(super) session_epoch: u64,
    pub(super) session_expiry_secs: u32,
    pub(super) keep_alive_secs: u16,
    /// Client-advertised MQTT v5 `Receive Maximum` (max unacked QoS 1/2 outbound packets).
    pub(super) peer_receive_maximum: usize,
    /// Client-advertised MQTT v5 §3.1.2.11.7 `Request Problem Information` (`0x17`).
    pub(super) request_problem_information: bool,
    /// Client-advertised MQTT v5 §3.1.2.11.4 `Maximum Packet Size` (`0x27`).
    pub(super) peer_max_packet_size: Option<u32>,
    pub(super) next_packet_id: u16,
    pub(super) inflight_out: HashMap<u16, InflightOut>,
    /// Shared-subscription group metadata for currently inflight outbound packet IDs.
    pub(super) inflight_share_meta: HashMap<u16, (String, String, StreamId, u64)>,
    /// Highest monotonically persisted or seeded cursor per stream (prevents rewinding).
    pub(super) known_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursor_acks: usize,
    pub(super) delivered_offsets: HashMap<StreamId, StreamOffsetWindow>,
    pub(super) inbound_topic_aliases: HashMap<u16, String>,
    pub(super) known_filters: HashMap<String, DurableSub>,
    /// Queued retained or deferred deliveries waiting for `inflight_out.len() < peer_receive_maximum`.
    pub(super) deferred_outbound: VecDeque<SessionDelivery>,
    /// Ordered per-session QoS 0 forward queue so QoS 0 Kafka/Mesh publishes pipeline cleanly
    /// without stalling the TCP read loop on per-packet quorum RTTs.
    pub(super) qos0_tx: mpsc::Sender<Qos0ForwardJob>,
}

impl SessionState {
    pub(super) fn alloc_packet_id(&mut self) -> u16 {
        for _ in 0..u16::MAX {
            let pid = self.next_packet_id;
            self.next_packet_id = if pid == u16::MAX { 1 } else { pid + 1 };
            if !self.inflight_out.contains_key(&pid) {
                return pid;
            }
        }
        1
    }

    #[inline]
    pub(super) fn can_send_outbound_qos(&self) -> bool {
        self.inflight_out.len() < self.peer_receive_maximum
    }
}

/// Serve one MQTT TCP connection from `CONNECT` handshake through graceful/abrupt disconnect.
pub async fn serve_mqtt_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    rt: Arc<MqttRuntime>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    rt.ctx
        .metrics
        .mqtt_active_connections
        .fetch_add(1, Ordering::AcqRel);

    let max_packet_bytes = rt.ctx.config.mqtt_max_packet_bytes.max(1024);
    let (mut reader, mut writer) = stream.into_split();
    let mut frame_reader = MqttFrameReader::new(max_packet_bytes);

    let connect = match read_initial_connect(&mut reader, &mut frame_reader).await {
        Ok(c) => c,
        Err(e) => {
            debug!("mqtt {peer_addr} handshake failed: {e}");
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
    };

    let version = connect.version;

    // Authenticate via shared `broker-core` SecurityServices BEFORE acquiring any session lease
    // or kicking any existing client with the same ClientID.
    let peer_host = peer_addr.ip().to_string();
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
    let principal = match rt
        .ctx
        .security
        .authenticator
        .authenticate(ProtocolKind::Mqtt, &creds, &peer_host)
        .await
    {
        Ok(p) => p,
        Err(_) => {
            let rc = if version == ProtocolVersion::V5 {
                reason::NOT_AUTHORIZED
            } else {
                0x05 // MQTT 3.1.1: Connection Refused, not authorized
            };
            rt.ctx.security.audit.record(AuditEvent::now(
                ProtocolKind::Mqtt,
                Principal::anonymous(),
                peer_host,
                connect.client_id.clone(),
                "CONNECT",
                "cluster",
                AuditOutcome::Denied,
                rc as i16,
            ));
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: rc,
                    reason_string: Some("authentication failed".to_string()),
                    ..Default::default()
                }),
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
    };

    let assigned_client_id = if connect.client_id.is_empty() {
        if version == ProtocolVersion::V311 && !connect.clean_start {
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: 0x02,
                    ..Default::default()
                }),
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
        Some(format!("ls-{}", Uuid::new_v4().simple()))
    } else {
        None
    };
    let client_id = assigned_client_id
        .clone()
        .unwrap_or_else(|| connect.client_id.clone());

    // MQTT-015: Reject overlong client_id (> VARBINARY(255)) with protocol-specific CONNACK
    // before touching SQL so MySQL strict mode does not surface a generic error.
    if client_id.len() > MAX_CLIENT_ID_BYTES {
        let rc = if version == ProtocolVersion::V5 {
            reason::CLIENT_IDENTIFIER_NOT_VALID
        } else {
            0x02 // MQTT 3.1.1: Identifier Rejected
        };
        let _ = write_packet_with_policy(
            &mut writer,
            version,
            &Packet::ConnAck(ConnAckPacket {
                session_present: false,
                reason_code: rc,
                reason_string: Some(format!(
                    "client identifier exceeds maximum length of {MAX_CLIENT_ID_BYTES} bytes"
                )),
                ..Default::default()
            }),
            connect.request_problem_information,
            connect.maximum_packet_size,
        )
        .await;
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    }

    // MQTT-015: Reject invalid or overlong Will topic (> VARBINARY(512)) before lease acquire.
    if let Some(ref w) = connect.will
        && (w.topic.len() > MAX_TOPIC_BYTES
            || broker_core::routing::validate_concrete_topic(&w.topic).is_err())
    {
        if version == ProtocolVersion::V5 {
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: reason::TOPIC_NAME_INVALID,
                    reason_string: Some(format!(
                        "will topic invalid or exceeds maximum length of {MAX_TOPIC_BYTES} bytes"
                    )),
                    ..Default::default()
                }),
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
        }
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    }

    let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
    let lease_res = match acquire_session_lease(&rt, &client_id, conn_id, &connect).await {
        Ok(r) => r,
        Err(e) => {
            warn!("mqtt {peer_addr} session lease txn failed for '{client_id}': {e}");
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: if version == ProtocolVersion::V5 {
                        reason::UNSPECIFIED_ERROR
                    } else {
                        0x03
                    },
                    reason_string: Some(format!("failed to acquire session lease: {e}")),
                    ..Default::default()
                }),
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
    };

    let session_epoch = lease_res.session_epoch;
    let mut kick_rx = rt
        .active_sessions
        .register(client_id.clone(), session_epoch);

    if let Some((old_broker_id, _old_epoch)) = lease_res.previous_live_owner {
        rt.ctx
            .metrics
            .mqtt_session_takeovers_total
            .fetch_add(1, Ordering::Relaxed);
        if old_broker_id != rt.ctx.registry.local().broker_id {
            rt.ctx.mesh.send_to_broker(
                old_broker_id,
                &MeshMsg::KickSession {
                    client_id: client_id.clone(),
                    new_epoch: session_epoch,
                    new_broker_id: rt.ctx.registry.local().broker_id,
                    reason_code: reason::SESSION_TAKEN_OVER,
                },
            );
        }
    }

    let connack = ConnAckPacket {
        session_present: lease_res.session_present,
        reason_code: reason::SUCCESS,
        assigned_client_id,
        session_expiry_interval: None,
        receive_maximum: Some(rt.ctx.config.mqtt_default_receive_maximum),
        maximum_packet_size: Some(max_packet_bytes.min(u32::MAX as usize) as u32),
        topic_alias_maximum: Some(64),
        reason_string: None,
        retain_available: true,
        wildcard_subscription_available: true,
        subscription_identifiers_available: true,
        shared_subscription_available: true,
    };
    if write_packet_with_policy(
        &mut writer,
        version,
        &Packet::ConnAck(connack),
        connect.request_problem_information,
        connect.maximum_packet_size,
    )
    .await
    .is_err()
    {
        cleanup_disconnect(
            &rt,
            &client_id,
            session_epoch,
            connect.session_expiry_interval,
            false,
        )
        .await;
        rt.active_sessions.unregister(&client_id, session_epoch);
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    }

    let (delivery_tx, mut delivery_rx) = mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP);
    let qos0_cap = rt.ctx.config.mqtt_qos0_max_in_flight.max(16);
    let (qos0_tx, mut qos0_rx) = mpsc::channel::<Qos0ForwardJob>(qos0_cap);
    let qos0_rt = rt.clone();
    let qos0_worker = tokio::spawn(async move {
        while let Some(job) = qos0_rx.recv().await {
            let topic_for_ret = job.topic.clone();
            let payload_for_ret = job.payload.clone();
            let meta_for_ret = job.meta.clone();
            match qos0_rt
                .ctx
                .publish_router
                .publish_mqtt(MqttPublishInput {
                    topic: job.topic,
                    payload: job.payload,
                    meta: job.meta,
                })
                .await
            {
                Ok(_) => {
                    if job.retain
                        && let Err(e) = qos0_rt
                            .retained
                            .put_or_delete(&topic_for_ret, payload_for_ret, meta_for_ret)
                            .await
                    {
                        warn!("mqtt QoS 0 retained put failed on '{topic_for_ret}': {e}");
                    }
                }
                Err(e) => warn!("mqtt QoS 0 pipelined publish failed: {e}"),
            }
        }
    });

    let peer_receive_maximum = connect.receive_maximum.unwrap_or(65_535).max(1) as usize;
    let mut state = SessionState {
        client_id: client_id.clone(),
        principal,
        peer_host,
        version,
        session_epoch,
        session_expiry_secs: connect.session_expiry_interval,
        keep_alive_secs: connect.keep_alive,
        peer_receive_maximum,
        request_problem_information: connect.request_problem_information,
        peer_max_packet_size: connect.maximum_packet_size,
        next_packet_id: 1,
        inflight_out: HashMap::new(),
        inflight_share_meta: HashMap::new(),
        known_cursors: HashMap::new(),
        pending_cursors: HashMap::new(),
        pending_cursor_acks: 0,
        delivered_offsets: HashMap::new(),
        inbound_topic_aliases: HashMap::new(),
        known_filters: HashMap::new(),
        deferred_outbound: VecDeque::new(),
        qos0_tx,
    };

    if lease_res.session_present
        && let Err(e) = restore_persistent_session(
            &rt,
            &mut state,
            &mut writer,
            &delivery_tx,
            lease_res.previous_disconnected_at_ms,
        )
        .await
    {
        debug!("mqtt restore session '{client_id}' failed: {e}");
    }

    let keep_alive_timeout = if state.keep_alive_secs > 0 {
        Some(Duration::from_millis((state.keep_alive_secs as u64) * 1500))
    } else {
        None
    };
    let mut last_rx = tokio::time::Instant::now();
    let mut cursor_tick = tokio::time::interval(CURSOR_FLUSH_INTERVAL);
    cursor_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let mut clean_disconnect = false;
    let mut taken_over = false;

    'conn: loop {
        // Drain deferred deliveries (e.g. retained QoS 1/2) while within peer_receive_maximum.
        while state.can_send_outbound_qos()
            && let Some(delivery) = state.deferred_outbound.pop_front()
        {
            if send_outbound_delivery(&rt, &mut state, &mut writer, delivery)
                .await
                .is_err()
            {
                break 'conn;
            }
        }

        while let Some(pkt) = match frame_reader.try_decode(Some(version)) {
            Ok(p) => p,
            Err(e) => {
                debug!("mqtt {peer_addr} decode error: {e}");
                break 'conn;
            }
        } {
            last_rx = tokio::time::Instant::now();
            match handle_inbound_packet(&rt, &mut state, &mut writer, &delivery_tx, pkt).await {
                InboundAction::Continue => {}
                InboundAction::GracefulDisconnect { fire_will } => {
                    clean_disconnect = !fire_will;
                    break 'conn;
                }
                InboundAction::CloseAbrupt => break 'conn,
            }
            // Re-drain deferred deliveries immediately after PUBACK/PUBCOMP freed quota.
            while state.can_send_outbound_qos()
                && let Some(delivery) = state.deferred_outbound.pop_front()
            {
                if send_outbound_delivery(&rt, &mut state, &mut writer, delivery)
                    .await
                    .is_err()
                {
                    break 'conn;
                }
            }
        }

        let ka_sleep = async {
            if let Some(ka) = keep_alive_timeout {
                tokio::time::sleep_until(last_rx + ka).await;
            } else {
                std::future::pending::<()>().await;
            }
        };

        let can_recv_delivery = state.can_send_outbound_qos() && state.deferred_outbound.is_empty();

        tokio::select! {
            read_res = frame_reader.read_more(&mut reader) => {
                match read_res {
                    Ok(0) => break 'conn,
                    Ok(_) => {}
                    Err(e) => {
                        debug!("mqtt {peer_addr} read error: {e}");
                        break 'conn;
                    }
                }
            }
            Some(delivery) = delivery_rx.recv(), if can_recv_delivery => {
                if send_outbound_delivery(&rt, &mut state, &mut writer, delivery).await.is_err() {
                    break 'conn;
                }
            }
            _ = cursor_tick.tick() => {
                flush_pending_cursors(&rt, &mut state).await;
            }
            _ = ka_sleep => {
                debug!("mqtt {peer_addr} client '{}' keep-alive expired", state.client_id);
                if version == ProtocolVersion::V5 {
                    let _ = write_packet_with_policy(
                        &mut writer,
                        version,
                        &Packet::Disconnect(DisconnectPacket {
                            reason_code: reason::KEEP_ALIVE_TIMEOUT,
                            session_expiry_interval: None,
                            reason_string: Some("keep-alive timeout expired".to_string()),
                        }),
                        state.request_problem_information,
                        state.peer_max_packet_size,
                    )
                    .await;
                }
                break 'conn;
            }
            kick_res = &mut kick_rx => {
                taken_over = true;
                let rc = kick_res.unwrap_or(reason::SESSION_TAKEN_OVER);
                if version == ProtocolVersion::V5 {
                    let _ = write_packet_with_policy(
                        &mut writer,
                        version,
                        &Packet::Disconnect(DisconnectPacket {
                            reason_code: rc,
                            session_expiry_interval: None,
                            reason_string: Some("session taken over by another connection".to_string()),
                        }),
                        state.request_problem_information,
                        state.peer_max_packet_size,
                    )
                    .await;
                }
                break 'conn;
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    if version == ProtocolVersion::V5 {
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::SERVER_SHUTTING_DOWN,
                                session_expiry_interval: None,
                                reason_string: Some("server shutting down".to_string()),
                            }),
                            state.request_problem_information,
                            state.peer_max_packet_size,
                        )
                        .await;
                    }
                    break 'conn;
                }
            }
        }
    }

    // Drain already-queued pipelined QoS 0 publishes cleanly (bounded 2s) before finishing teardown.
    let client_id_owned = state.client_id.clone();
    let session_epoch_val = state.session_epoch;
    let session_expiry_val = state.session_expiry_secs;
    if !taken_over {
        flush_pending_cursors(&rt, &mut state).await;
    }
    drop(state);
    let _ = tokio::time::timeout(Duration::from_secs(2), qos0_worker).await;

    rt.local_subs.unsubscribe_all(&client_id_owned);
    rt.active_sessions
        .unregister(&client_id_owned, session_epoch_val);
    if !taken_over {
        cleanup_disconnect(
            &rt,
            &client_id_owned,
            session_epoch_val,
            session_expiry_val,
            clean_disconnect,
        )
        .await;
    }
    rt.ctx
        .metrics
        .mqtt_active_connections
        .fetch_sub(1, Ordering::AcqRel);
}

async fn read_initial_connect<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    frame_reader: &mut MqttFrameReader,
) -> Result<ConnectPacket, MqttCodecError> {
    let deadline = tokio::time::Instant::now() + CONNECT_HANDSHAKE_TIMEOUT;
    loop {
        if let Some(pkt) = frame_reader.try_decode(None)? {
            return match pkt {
                Packet::Connect(c) => Ok(c),
                _ => Err(MqttCodecError::Malformed("first packet must be CONNECT")),
            };
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(MqttCodecError::Io("CONNECT handshake timeout".into()));
        }
        let n = tokio::time::timeout(rem, frame_reader.read_more(reader))
            .await
            .map_err(|_| MqttCodecError::Io("CONNECT handshake timeout".into()))?
            .map_err(|e| MqttCodecError::Io(e.to_string()))?;
        if n == 0 {
            return Err(MqttCodecError::Io("EOF before CONNECT".into()));
        }
    }
}
