//! Stateless per-connection MQTT `SessionActor`, cross-node takeover registry (`ActiveSessions`),
//! outbound Server-to-Client Topic Aliases, Enhanced Auth (`AUTH` §4.12), and transport-agnostic
//! stream serving (`serve_mqtt_stream<S>` for TCP, TLS/mTLS, WS, and WSS).

mod handlers;
mod lifecycle;

use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::mesh::MeshMsg;
use broker_core::publish::MqttPublishInput;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::security::{
    AclOperation, AclResource, AuditEvent, AuditOutcome, AuthCredentials, AuthExchangeStep,
    EnhancedAuthSession, Principal, ProtocolKind,
};
use bytes::Bytes;
use common::types::StreamId;
use log::{debug, warn};
use lru::LruCache;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::codec::{
    AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, MqttCodecError, MqttFrameReader,
    Packet, ProtocolVersion, QoS, reason, write_packet_with_policy,
};
use crate::retained::{ResolvedRetained, RetainedScanStream, RetainedStore};
use crate::store::{
    CloseDecision, DurableSub, InflightOut, MAX_CLIENT_ID_BYTES, MAX_TOPIC_BYTES, MqttStateStore,
    SocketId,
};
use crate::sub_trie::{LocalSubTrie, SessionDelivery};
use crate::tailer::StreamOffsetWindow;
use crate::will::{WillCoordinator, WillStore};

use self::handlers::{InboundAction, handle_inbound_packet, send_outbound_delivery};
use self::lifecycle::{
    acquire_session_lease, cleanup_disconnect, flush_pending_cursors, next_delivery,
    restore_persistent_session,
};

pub const DELIVERY_CHANNEL_CAP: usize = 2048;
const RETAINED_STREAM_JOBS_CAP: usize = 32;
const RETAINED_DELIVERY_CAP: usize = 16;
const CURSOR_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
pub(super) const CURSOR_FLUSH_BATCH_COUNT: usize = 64;
const CONNECT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_OUTBOUND_TOPIC_ALIAS_CAP: u16 = 64;

/// Monotonic connection ID generator local to this broker process.
static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Re-read on every deadline: a successful heartbeat may have extended it.
/// This future must run independently of socket and database progress.
#[cfg(test)]
async fn wait_for_fence(deadline: impl Fn() -> Option<tokio::time::Instant>) {
    while let Some(until) = deadline() {
        if until <= tokio::time::Instant::now() {
            return;
        }
        tokio::time::sleep_until(until).await;
    }
}

/// Wait on the broker-wide shared incarnation fence channel (1 timer per broker instead of
/// 1 timer per connection, eliminating tens of thousands of timer-wheel entries at scale).
async fn wait_for_broker_fence(mut fenced_rx: watch::Receiver<bool>) {
    if *fenced_rx.borrow() {
        return;
    }
    while fenced_rx.changed().await.is_ok() {
        if *fenced_rx.borrow() {
            return;
        }
    }
}

async fn next_retained_delivery(
    rx: &mut Option<mpsc::Receiver<Result<SessionDelivery, BrokerError>>>,
) -> Option<Result<SessionDelivery, BrokerError>> {
    match rx.as_mut() {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Never drain a handler across the fence: a blocked route may otherwise
/// start a fresh retained write after the next owner takes over. A stranded
/// QoS 2 reservation is not proof of an append and cannot produce PUBREC.
async fn serve_until_fenced(
    serve: impl Future<Output = CloseDecision>,
    fence: impl Future<Output = ()>,
) -> Option<CloseDecision> {
    tokio::select! {
        biased;
        _ = fence => None,
        decision = serve => Some(decision),
    }
}

struct ActiveEntry {
    kv_revision: u64,
    socket: SocketId,
    kick_tx: oneshot::Sender<u8>,
}

/// Local active connection registry enabling immediate `KickSession` on ClientID collision
/// and lock-free monotonic `(kv_revision, socket)` registration.
#[derive(Default)]
pub struct ActiveSessions {
    entries: Mutex<HashMap<String, ActiveEntry>>,
}

impl ActiveSessions {
    /// Register `(kv_revision, socket)` if no strictly newer KV revision is already registered
    /// locally. Evicts any strictly older revision on the same broker immediately.
    fn register(
        &self,
        client_id: String,
        kv_revision: u64,
        socket: SocketId,
    ) -> Option<oneshot::Receiver<u8>> {
        let mut entries = self.entries.lock();
        if let Some(existing) = entries.get(&client_id)
            && existing.kv_revision > kv_revision
        {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        if let Some(old) = entries.insert(
            client_id,
            ActiveEntry {
                kv_revision,
                socket,
                kick_tx: tx,
            },
        ) {
            let _ = old.kick_tx.send(reason::SESSION_TAKEN_OVER);
        }
        Some(rx)
    }

    // Serialize local subscription changes with replacement and teardown.
    // Epoch alone is not unique after a physical session deletion.
    fn if_current<T>(&self, client_id: &str, socket: SocketId, f: impl FnOnce() -> T) -> Option<T> {
        let entries = self.entries.lock();
        entries
            .get(client_id)
            .is_some_and(|e| e.socket == socket)
            .then(f)
    }

    fn remove(
        &self,
        client_id: &str,
        socket: SocketId,
        cleanup: impl FnOnce(),
    ) -> Option<oneshot::Sender<u8>> {
        let mut entries = self.entries.lock();
        if entries.get(client_id)?.socket != socket {
            return None;
        }
        cleanup();
        entries.remove(client_id).map(|e| e.kick_tx)
    }

    fn unregister(&self, client_id: &str, socket: SocketId, subs: &LocalSubTrie) {
        self.remove(client_id, socket, || subs.unsubscribe_all(client_id));
    }

    pub(crate) fn kick(
        &self,
        client_id: &str,
        target: SocketId,
        reason_code: u8,
        subs: &LocalSubTrie,
    ) {
        if let Some(tx) = self.remove(client_id, target, || subs.unsubscribe_all(client_id)) {
            let _ = tx.send(reason_code);
        }
    }
}

/// Shared runtime services passed into each connection handler.
#[derive(Clone)]
pub struct MqttRuntime {
    pub ctx: Arc<BrokerContext>,
    pub store: MqttStateStore,
    pub local_subs: Arc<LocalSubTrie>,
    pub retained: Arc<RetainedStore>,
    pub(crate) wills: Arc<WillStore>,
    pub will_coord: Arc<WillCoordinator>,
    pub active_sessions: Arc<ActiveSessions>,
}

pub(super) struct Qos0ForwardJob {
    pub(super) topic: String,
    pub(super) payload: Bytes,
    pub(super) meta: MqttRecordMetadata,
}

pub(super) struct RetainedStreamJob {
    pub(super) stream: RetainedScanStream,
    pub(super) granted_qos: QoS,
    pub(super) sub_ids: Vec<u32>,
    pub(super) no_local_client: Option<String>,
}

/// MQTT-3.8.3-3 compares ClientIDs, including when replaying a retained
/// publication from an earlier connection. Apply before queuing either path.
fn retained_delivery(
    item: ResolvedRetained,
    granted_qos: QoS,
    sub_ids: &[u32],
    no_local_client: Option<&str>,
) -> Option<SessionDelivery> {
    let mut metadata = item.meta;
    if no_local_client.is_some() && metadata.publisher_client_id.as_deref() == no_local_client {
        return None;
    }
    let msg_qos = QoS::from_u8(metadata.qos).unwrap_or(QoS::AtMostOnce);
    metadata.retain = true;
    Some(SessionDelivery {
        topic: item.topic,
        payload: item.payload,
        publisher_client_id: metadata.publisher_client_id.clone(),
        meta: metadata,
        granted_qos: granted_qos.min_qos(msg_qos),
        retain_as_published: true,
        sub_ids: sub_ids.to_vec(),
        stream_origin: None,
        share_group: None,
        preencoded_v5_qos0: None,
    })
}

/// Per-connection bounded LRU allocator for Server-to-Client Topic Aliases (§3.3.2.3.4).
pub(super) struct OutboundTopicAliases {
    max_aliases: u16,
    next_alias: u16,
    /// `topic -> alias` ordered by recency.
    lru: LruCache<String, u16>,
}

impl OutboundTopicAliases {
    pub(super) fn new(client_max: u16) -> Option<Self> {
        let cap = client_max.min(MAX_OUTBOUND_TOPIC_ALIAS_CAP);
        let nz = NonZeroUsize::new(cap as usize)?;
        Some(Self {
            max_aliases: cap,
            next_alias: 1,
            lru: LruCache::new(nz),
        })
    }

    /// Peek the `(wire_topic, alias, is_new_mapping)` that would be used without mutating state,
    /// so callers only commit the mapping after confirming the packet fits `Maximum Packet Size`.
    pub(super) fn prepare(&self, topic: &str) -> (String, Option<u16>, bool) {
        if topic.is_empty() {
            return (String::new(), None, false);
        }
        if let Some(&alias) = self.lru.peek(topic) {
            return (String::new(), Some(alias), false);
        }
        let alias = if self.next_alias <= self.max_aliases {
            self.next_alias
        } else if let Some((_, &evicted_alias)) = self.lru.peek_lru() {
            evicted_alias
        } else {
            return (topic.to_string(), None, false);
        };
        (topic.to_string(), Some(alias), true)
    }

    /// Commit a mapping previously prepared by [`Self::prepare`] after the packet was sent.
    pub(super) fn commit(&mut self, topic: &str, alias: u16, is_new: bool) {
        if is_new {
            if alias == self.next_alias && self.next_alias <= self.max_aliases {
                self.next_alias += 1;
            } else {
                let _ = self.lru.pop_lru();
            }
            self.lru.put(topic.to_string(), alias);
        } else {
            let _ = self.lru.get(topic);
        }
    }
}

pub(super) struct SessionState {
    pub(super) client_id: String,
    pub(super) principal: Principal,
    pub(super) peer_host: String,
    pub(super) version: ProtocolVersion,
    pub(super) generation: uuid::Uuid,
    pub(super) lease_rev: u64,
    pub(super) session_epoch: u64,
    pub(super) socket: SocketId,
    pub(super) connect_expiry_secs: u32,
    pub(super) session_expiry_secs: u32,
    pub(super) keep_alive_secs: u16,
    /// Client-advertised MQTT v5 `Receive Maximum` (max unacked outbound QoS 1/2 packets).
    pub(super) peer_receive_maximum: usize,
    /// Server-advertised MQTT v5 `Receive Maximum` (max unacked inbound QoS 2 packets).
    pub(super) server_receive_maximum: usize,
    /// Server-advertised MQTT v5 `Topic Alias Maximum` (inbound alias upper bound).
    pub(super) server_topic_alias_maximum: u16,
    /// Client-advertised MQTT v5 §3.1.2.11.7 `Request Problem Information` (`0x17`).
    pub(super) request_problem_information: bool,
    /// Client-advertised MQTT v5 §3.1.2.11.4 `Maximum Packet Size` (`0x27`).
    pub(super) peer_max_packet_size: Option<u32>,
    /// Negotiated MQTT v5 Enhanced Authentication method (enables §4.12.1 re-authentication).
    pub(super) auth_method: Option<String>,
    /// Active in-progress §4.12.1 re-authentication session, if any.
    pub(super) reauth_session: Option<Box<dyn EnhancedAuthSession>>,
    pub(super) next_packet_id: u16,
    pub(super) inflight_out: HashMap<u16, InflightOut>,
    /// Active inbound QoS 2 packet IDs awaiting `PUBREL` on this connection (`[MQTT-3.3.4-7]`).
    pub(super) inbound_qos2_inflight: HashSet<u16>,
    /// Shared-subscription group metadata for currently inflight outbound packet IDs.
    pub(super) inflight_share_meta: HashMap<u16, (String, String, StreamId, u64)>,
    /// Highest monotonically persisted or seeded cursor per stream (prevents rewinding).
    pub(super) known_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursors: HashMap<StreamId, u64>,
    pub(super) pending_cursor_acks: usize,
    pub(super) delivered_offsets: HashMap<StreamId, StreamOffsetWindow>,
    pub(super) inbound_topic_aliases: HashMap<u16, String>,
    pub(super) outbound_topic_aliases: Option<OutboundTopicAliases>,
    pub(super) known_filters: HashMap<String, DurableSub>,
    /// Queued retained or deferred deliveries waiting for `inflight_out.len() < peer_receive_maximum`.
    pub(super) deferred_outbound: VecDeque<SessionDelivery>,
    /// Ordered per-session QoS 0 forward queue (lazily spawned on first QoS 0 publish so idle
    /// connections pay zero background task/channel memory).
    pub(super) qos0_tx: Option<mpsc::Sender<Qos0ForwardJob>>,
    pub(super) qos0_worker: Option<JoinHandle<()>>,
    /// Bounded queue feeding the per-connection paginated retained-message streamer (lazily
    /// spawned on first wildcard retained subscribe).
    pub(super) retained_jobs_tx: Option<mpsc::Sender<RetainedStreamJob>>,
    pub(super) retained_rx: Option<mpsc::Receiver<Result<SessionDelivery, BrokerError>>>,
    pub(super) retained_worker: Option<JoinHandle<()>>,
}

impl SessionState {
    pub(super) fn ensure_qos0_tx(&mut self, rt: &MqttRuntime) -> &mpsc::Sender<Qos0ForwardJob> {
        if self.qos0_tx.is_none() {
            let qos0_cap = rt.ctx.config.mqtt_qos0_max_in_flight.max(16);
            let (qos0_tx, mut qos0_rx) = mpsc::channel::<Qos0ForwardJob>(qos0_cap);
            let qos0_rt = rt.clone();
            let handle = tokio::spawn(async move {
                while let Some(job) = qos0_rx.recv().await {
                    if !qos0_rt.ctx.registry.is_registered_alive() {
                        break;
                    }
                    if let Err(e) = qos0_rt
                        .ctx
                        .publish_router
                        .publish_mqtt(MqttPublishInput {
                            topic: job.topic,
                            payload: job.payload,
                            meta: job.meta,
                        })
                        .await
                    {
                        warn!("mqtt QoS 0 pipelined publish failed: {e}");
                    }
                }
            });
            self.qos0_tx = Some(qos0_tx);
            self.qos0_worker = Some(handle);
        }
        self.qos0_tx.as_ref().expect("qos0_tx initialized")
    }

    pub(super) fn ensure_retained_jobs_tx(&mut self) -> &mpsc::Sender<RetainedStreamJob> {
        if self.retained_jobs_tx.is_none() {
            let (retained_jobs_tx, mut retained_jobs_rx) =
                mpsc::channel::<RetainedStreamJob>(RETAINED_STREAM_JOBS_CAP);
            let (retained_tx, retained_rx) =
                mpsc::channel::<Result<SessionDelivery, BrokerError>>(RETAINED_DELIVERY_CAP);
            let handle = tokio::spawn(async move {
                while let Some(mut job) = retained_jobs_rx.recv().await {
                    loop {
                        match job.stream.next_page().await {
                            Ok(Some(items)) => {
                                for item in items {
                                    let Some(delivery) = retained_delivery(
                                        item,
                                        job.granted_qos,
                                        &job.sub_ids,
                                        job.no_local_client.as_deref(),
                                    ) else {
                                        continue;
                                    };
                                    if retained_tx.send(Ok(delivery)).await.is_err() {
                                        return;
                                    }
                                }
                            }
                            Ok(None) => break,
                            Err(e) => {
                                let _ = retained_tx.send(Err(e)).await;
                                return;
                            }
                        }
                    }
                }
            });
            self.retained_jobs_tx = Some(retained_jobs_tx);
            self.retained_rx = Some(retained_rx);
            self.retained_worker = Some(handle);
        }
        self.retained_jobs_tx
            .as_ref()
            .expect("retained_jobs_tx initialized")
    }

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

/// Serve one plaintext MQTT TCP connection.
pub async fn serve_mqtt_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    rt: Arc<MqttRuntime>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    serve_mqtt_stream(stream, peer_addr, None, rt, shutdown_rx).await;
}

/// Serve one MQTT connection over any ordered lossless byte stream (`TcpStream`, `TlsStream`,
/// or RFC 6455 WebSocket binary adapter) from `CONNECT` handshake through teardown.
pub async fn serve_mqtt_stream<S>(
    stream: S,
    peer_addr: SocketAddr,
    tls_peer_cn: Option<String>,
    mut rt: Arc<MqttRuntime>,
    mut shutdown_rx: watch::Receiver<bool>,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    rt.ctx
        .metrics
        .mqtt_active_connections
        .fetch_add(1, Ordering::AcqRel);

    let max_packet_bytes = rt.ctx.config.mqtt_max_packet_bytes.max(1024);
    let (mut reader, mut writer) = tokio::io::split(stream);
    let mut frame_reader = MqttFrameReader::with_strict_unicode(
        max_packet_bytes,
        rt.ctx.config.mqtt_reject_disallowed_unicode,
    );

    let connect = match read_initial_connect(&mut reader, &mut frame_reader).await {
        Ok(c) => c,
        Err(MqttCodecError::UnsupportedProtocolVersion { version: level, .. }) => {
            // [MQTT-3.1.2-2]: v3.1.1 MUST send CONNACK(0x01) before closing; v5 sends CONNACK(0x84).
            let (resp_ver, rc) = if level > 5 {
                (ProtocolVersion::V5, reason::UNSUPPORTED_PROTOCOL_VERSION)
            } else {
                (ProtocolVersion::V311, 0x01u8)
            };
            let _ = write_packet_with_policy(
                &mut writer,
                resp_ver,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: rc,
                    reason_string: Some(format!("unsupported MQTT protocol level {level}")),
                    ..Default::default()
                }),
                true,
                None,
            )
            .await;
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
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
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: rc,
                    server_reference: Some(target.clone()),
                    reason_string: Some(format!("redirecting to {target}")),
                    ..Default::default()
                }),
                connect.request_problem_information,
                connect.maximum_packet_size,
            )
            .await;
        } else {
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: 0x03, // Server Unavailable
                    ..Default::default()
                }),
                true,
                None,
            )
            .await;
        }
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    }

    // Authenticate via Enhanced Auth (`AUTH` §4.12) OR standard username/password/anonymous AuthN
    // BEFORE acquiring any session lease or kicking any existing client with the same ClientID.
    let peer_host = peer_addr.ip().to_string();
    let (principal, connack_auth_method, connack_auth_data) =
        if let Some(ref method) = connect.auth_method {
            match run_enhanced_auth_handshake(
                &rt,
                &connect,
                method,
                &peer_host,
                &mut reader,
                &mut writer,
                &mut frame_reader,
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
                    let _ = write_packet_with_policy(
                        &mut writer,
                        version,
                        &Packet::ConnAck(ConnAckPacket {
                            session_present: false,
                            reason_code: rc,
                            reason_string: Some(msg),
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

    // Validate Will topic, capability limits (`[MQTT-3.2.2-12]`, `[MQTT-3.2.2-13]`), and UTF-8 PFI.
    let max_qos_cfg = rt.ctx.config.mqtt_max_qos.min(2);
    if let Some(ref w) = connect.will {
        if w.topic.len() > MAX_TOPIC_BYTES
            || broker_core::routing::validate_concrete_topic(&w.topic).is_err()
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
        if (w.qos as u8) > max_qos_cfg {
            if version == ProtocolVersion::V5 {
                let _ = write_packet_with_policy(
                    &mut writer,
                    version,
                    &Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: reason::QOS_NOT_SUPPORTED,
                        reason_string: Some(format!(
                            "will QoS {} exceeds maximum supported QoS {max_qos_cfg}",
                            w.qos as u8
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
        if w.retain && !rt.ctx.config.mqtt_retain_available {
            if version == ProtocolVersion::V5 {
                let _ = write_packet_with_policy(
                    &mut writer,
                    version,
                    &Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: reason::RETAIN_NOT_SUPPORTED,
                        reason_string: Some("retained messages are disabled".to_string()),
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
        if rt.ctx.config.mqtt_validate_utf8_payload
            && w.payload_format_indicator == Some(1)
            && std::str::from_utf8(&w.payload).is_err()
        {
            if version == ProtocolVersion::V5 {
                let _ = write_packet_with_policy(
                    &mut writer,
                    version,
                    &Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: reason::PAYLOAD_FORMAT_INVALID,
                        reason_string: Some("will payload is not valid UTF-8".to_string()),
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
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::ConnAck(ConnAckPacket {
                    reason_code: rc,
                    reason_string: Some("not authorized to publish Will".into()),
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
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    }
    let local = rt.ctx.registry.local();
    let socket = SocketId {
        broker_id: local.broker_id,
        incarnation_id: local.incarnation_id,
        conn_id: NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed),
    };
    // Child-table writes use this connection's owner fence, not just a
    // potentially recycled epoch. The server and recovery store stay unbound.
    Arc::make_mut(&mut rt).store.socket = Some(socket);
    let lease_res =
        match acquire_session_lease(&rt, &client_id, socket, &connect, effective_session_expiry)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("mqtt {peer_addr} session lease txn failed for '{client_id}': {e}");
                let _ = write_packet_with_policy(
                    &mut writer,
                    version,
                    &Packet::ConnAck(ConnAckPacket {
                        session_present: false,
                        reason_code: if version == ProtocolVersion::V5 {
                            match e {
                                BrokerError::MessageTooLarge { .. } => reason::PACKET_TOO_LARGE,
                                _ => reason::SERVER_UNAVAILABLE,
                            }
                        } else {
                            0x03
                        },
                        reason_string: None,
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
    if let Some(old) = &lease_res.previous_live_owner {
        rt.ctx
            .metrics
            .mqtt_session_takeovers_total
            .fetch_add(1, Ordering::Relaxed);
        if old.broker_id != socket.broker_id {
            rt.ctx.mesh.send_to_broker(
                old.broker_id,
                &MeshMsg::KickSession {
                    client_id: client_id.clone(),
                    target_incarnation_id: old.incarnation_id,
                    target_conn_id: old.conn_id,
                    new_kv_revision: lease_res.root_revision,
                    reason_code: reason::SESSION_TAKEN_OVER,
                },
            );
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
    let mut kick_rx = match (local_rx, confirmed) {
        (Some(rx), Ok(true)) if rt.ctx.registry.is_registered_alive() => rx,
        (_, result) => {
            if let Err(e) = result {
                warn!("MQTT socket ownership KV recheck failed: {e}");
            }
            cleanup_disconnect(
                &rt,
                &client_id,
                lease_res.lease,
                effective_session_expiry,
                CloseDecision::Trigger,
                std::time::Instant::now(),
                vec![],
            )
            .await;
            rt.ctx
                .metrics
                .mqtt_active_connections
                .fetch_sub(1, Ordering::AcqRel);
            return;
        }
    };
    if lease_res.purge_generation.is_some() {
        rt.will_coord.notify_purge();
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
    if !matches!(
        write_packet_with_policy(
            &mut writer,
            version,
            &Packet::ConnAck(connack),
            connect.request_problem_information,
            connect.maximum_packet_size,
        )
        .await,
        Ok(true)
    ) {
        cleanup_disconnect(
            &rt,
            &client_id,
            lease_res.lease,
            effective_session_expiry,
            CloseDecision::Trigger,
            std::time::Instant::now(),
            vec![],
        )
        .await;
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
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

    let (delivery_tx, mut delivery_rx) = mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP);

    let peer_receive_maximum = connect.receive_maximum.unwrap_or(65_535).max(1) as usize;
    let outbound_topic_aliases = if version == ProtocolVersion::V5 {
        OutboundTopicAliases::new(connect.topic_alias_maximum)
    } else {
        None
    };
    let mut state = SessionState {
        client_id: client_id.clone(),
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
        server_receive_maximum: server_receive_maximum as usize,
        server_topic_alias_maximum,
        request_problem_information: connect.request_problem_information,
        peer_max_packet_size: connect.maximum_packet_size,
        auth_method: connack_auth_method,
        reauth_session: None,
        next_packet_id: 1,
        inflight_out: HashMap::new(),
        inbound_qos2_inflight: HashSet::new(),
        inflight_share_meta: HashMap::new(),
        known_cursors: HashMap::new(),
        pending_cursors: HashMap::new(),
        pending_cursor_acks: 0,
        delivered_offsets: HashMap::new(),
        inbound_topic_aliases: HashMap::new(),
        outbound_topic_aliases,
        known_filters: HashMap::new(),
        deferred_outbound: VecDeque::new(),
        qos0_tx: None,
        qos0_worker: None,
        retained_jobs_tx: None,
        retained_rx: None,
        retained_worker: None,
    };

    let serve = async {
        let mut replay = if lease_res.session_present {
            match restore_persistent_session(
                &rt,
                &mut state,
                &mut writer,
                &delivery_tx,
                lease_res.previous_disconnected_at_ms,
            )
            .await
            {
                Ok(replay) => replay,
                Err(e) => {
                    debug!("mqtt restore session '{client_id}' failed: {e}");
                    return CloseDecision::Trigger;
                }
            }
        } else {
            None
        };

        let keep_alive_timeout = if state.keep_alive_secs > 0 {
            Some(Duration::from_millis((state.keep_alive_secs as u64) * 1500))
        } else {
            None
        };
        let frame_read_timeout =
            Duration::from_millis(rt.ctx.config.frame_read_timeout_ms.max(100));
        let mut last_rx = tokio::time::Instant::now();
        let mut cursor_tick = tokio::time::interval(CURSOR_FLUSH_INTERVAL);
        cursor_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut decision = CloseDecision::Trigger;
        let mut takeover = None;
        // Mesh eviction is a hint. Recheck KV periodically (30s + per-conn jitter) so a lost kick
        // cannot leave an old owner serving indefinitely after a partition without burning idle CPU.
        let owner_check_period = Duration::from_secs(30 + (socket.conn_id % 10));
        let mut next_owner_check = tokio::time::Instant::now() + owner_check_period;

        'conn: loop {
            if !rt.ctx.registry.is_registered_alive() {
                break 'conn;
            }
            if tokio::time::Instant::now() >= next_owner_check {
                next_owner_check = tokio::time::Instant::now() + owner_check_period;
                if let Ok(current) = rt.store.load_session(&client_id).await
                    && current.as_ref() != Some(&lease_res.lease)
                {
                    takeover = Some(reason::SESSION_TAKEN_OVER);
                    break 'conn;
                }
            }
            if let Ok(rc) = kick_rx.try_recv() {
                takeover = Some(rc);
                break 'conn;
            }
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
                    // [MQTT-4.13.1-1]: Send v5 DISCONNECT with specific error code before closing.
                    if version == ProtocolVersion::V5 {
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &Packet::Disconnect(DisconnectPacket {
                                reason_code: e.v5_reason_code(),
                                reason_string: Some(e.to_string()),
                                ..Default::default()
                            }),
                            state.request_problem_information,
                            state.peer_max_packet_size,
                        )
                        .await;
                    }
                    break 'conn;
                }
            } {
                if let Ok(rc) = kick_rx.try_recv() {
                    takeover = Some(rc);
                    break 'conn;
                }
                if !rt.ctx.registry.is_registered_alive() {
                    break 'conn;
                }
                last_rx = tokio::time::Instant::now();
                match handle_inbound_packet(&rt, &mut state, &mut writer, &delivery_tx, pkt).await {
                    InboundAction::Continue => {}
                    InboundAction::ClientDisconnect(action) => {
                        decision = action;
                        break 'conn;
                    }
                    InboundAction::DisconnectWithError {
                        reason_code,
                        reason_string,
                    } => {
                        if version == ProtocolVersion::V5 {
                            let _ = write_packet_with_policy(
                                &mut writer,
                                version,
                                &Packet::Disconnect(DisconnectPacket {
                                    reason_code,
                                    reason_string,
                                    ..Default::default()
                                }),
                                state.request_problem_information,
                                state.peer_max_packet_size,
                            )
                            .await;
                        }
                        break 'conn;
                    }
                    InboundAction::CloseAbrupt => break 'conn,
                }
                // Re-drain deferred deliveries immediately after PUBACK/PUBCOMP/PUBREC freed quota.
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

            let partial_dl = frame_reader.partial_deadline(frame_read_timeout);
            let partial_sleep = async move {
                if let Some(dl) = partial_dl {
                    tokio::time::sleep_until(dl).await;
                } else {
                    std::future::pending::<()>().await;
                }
            };

            let can_recv_delivery =
                state.can_send_outbound_qos() && state.deferred_outbound.is_empty();
            let has_retained_rx = state.retained_rx.is_some();
            let has_pending_cursors = !state.pending_cursors.is_empty();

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
                Some(ret_res) = next_retained_delivery(&mut state.retained_rx), if can_recv_delivery && has_retained_rx => {
                    match ret_res {
                        Ok(delivery) => {
                            if send_outbound_delivery(&rt, &mut state, &mut writer, delivery).await.is_err() {
                                break 'conn;
                            }
                        }
                        Err(e) => {
                            warn!("mqtt retained scan stream failed for '{}': {e}", state.client_id);
                            if version == ProtocolVersion::V5 {
                                let _ = write_packet_with_policy(
                                    &mut writer,
                                    version,
                                    &Packet::Disconnect(DisconnectPacket {
                                        reason_code: reason::UNSPECIFIED_ERROR,
                                        reason_string: Some(format!("retained scan failed: {e}")),
                                        ..Default::default()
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
                Some(delivery) = next_delivery(&mut replay, &mut delivery_rx), if can_recv_delivery => {
                    if send_outbound_delivery(&rt, &mut state, &mut writer, delivery).await.is_err() {
                        break 'conn;
                    }
                }
                _ = cursor_tick.tick(), if has_pending_cursors => {
                    flush_pending_cursors(&rt, &mut state).await;
                }
                _ = tokio::time::sleep_until(next_owner_check) => {}
                _ = partial_sleep => {
                    debug!("mqtt {peer_addr} client '{}' partial frame read timed out", state.client_id);
                    if version == ProtocolVersion::V5 {
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::MALFORMED_PACKET,
                                reason_string: Some("partial frame read timeout".to_string()),
                                ..Default::default()
                            }),
                            state.request_problem_information,
                            state.peer_max_packet_size,
                        )
                        .await;
                    }
                    break 'conn;
                }
                _ = ka_sleep => {
                    debug!("mqtt {peer_addr} client '{}' keep-alive expired", state.client_id);
                    if version == ProtocolVersion::V5 {
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::KEEP_ALIVE_TIMEOUT,
                                reason_string: Some("keep-alive timeout expired".to_string()),
                                ..Default::default()
                            }),
                            state.request_problem_information,
                            state.peer_max_packet_size,
                        )
                        .await;
                    }
                    break 'conn;
                }
                kick_res = &mut kick_rx => {
                    takeover = Some(kick_res.unwrap_or(reason::SESSION_TAKEN_OVER));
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
                                    reason_string: Some("server shutting down".to_string()),
                                    server_reference: rt.ctx.config.mqtt_server_reference.clone(),
                                    ..Default::default()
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

        if let Some(rc) = takeover
            && version == ProtocolVersion::V5
        {
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &Packet::Disconnect(DisconnectPacket {
                    reason_code: rc,
                    reason_string: Some("session taken over by another connection".to_string()),
                    ..Default::default()
                }),
                state.request_problem_information,
                state.peer_max_packet_size,
            )
            .await;
        }
        decision
    };
    // A blocked KV operation must not let the broker continue serving past
    // the last heartbeat lease. Close the transport before any disconnect retries.
    let decision = serve_until_fenced(
        serve,
        wait_for_broker_fence(rt.ctx.registry.subscribe_fenced()),
    )
    .await;
    let observed = std::time::Instant::now();
    let qos0_worker = state.qos0_worker.take();
    let retained_worker = state.retained_worker.take();
    let transport = if decision.is_some() && rt.ctx.registry.is_registered_alive() {
        Some((reader, writer))
    } else {
        drop(reader);
        drop(writer);
        if let Some(ref w) = qos0_worker {
            w.abort();
        }
        if let Some(ref w) = retained_worker {
            w.abort();
        }
        None
    };
    // Only the locked KV decision can establish supersession. Include final
    // monotonic cursor writes in the close before draining pipelined QoS 0.
    cleanup_disconnect(
        &rt,
        &client_id,
        lease_res.lease,
        state.session_expiry_secs,
        decision.unwrap_or(CloseDecision::Trigger),
        observed,
        state.pending_cursors.drain().collect(),
    )
    .await;
    drop(state);
    drop(transport);
    if let Some(w) = retained_worker {
        w.abort();
    }
    if let Some(w) = qos0_worker {
        let _ = tokio::time::timeout(Duration::from_secs(2), w).await;
    }
    if let Some(task) = takeover_dispatch {
        let _ = task.await;
    }

    rt.ctx
        .metrics
        .mqtt_active_connections
        .fetch_sub(1, Ordering::AcqRel);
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

async fn read_initial_connect<R: tokio::io::AsyncRead + Unpin>(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fencing_drops_stalled_handler_before_it_can_start_a_retained_write() {
        let (started, fence) = oneshot::channel();
        let (resume, stalled) = oneshot::channel();
        let handler = async {
            started.send(()).unwrap();
            stalled.await.unwrap();
            panic!("handler resumed after fencing");
        };
        let decision = tokio::time::timeout(
            Duration::from_secs(1),
            serve_until_fenced(handler, async { fence.await.unwrap() }),
        )
        .await
        .expect("fence must not wait for the blocked handler");
        assert_eq!(decision, None);
        assert!(resume.send(()).is_err());
    }

    #[tokio::test]
    async fn serving_deadline_refreshes_then_fences_blocked_io() {
        let calls = AtomicU64::new(0);
        let wait = wait_for_fence(|| match calls.fetch_add(1, Ordering::Relaxed) {
            0 | 1 => Some(tokio::time::Instant::now() + Duration::from_millis(5)),
            _ => None,
        });
        tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        wait_for_fence(|| Some(tokio::time::Instant::now())).await;
    }

    #[test]
    fn retained_replay_only_filters_matching_no_local_client() {
        let item = ResolvedRetained {
            topic: "status/client".into(),
            timestamp_ms: 123,
            revision: 5,
            payload: Bytes::from_static(b"offline"),
            meta: MqttRecordMetadata {
                publisher_client_id: Some("owner".into()),
                qos: 2,
                ..Default::default()
            },
        };
        assert!(retained_delivery(item.clone(), QoS::AtLeastOnce, &[], Some("owner")).is_none());
        for excluded in [None, Some("another")] {
            let result = retained_delivery(item.clone(), QoS::AtLeastOnce, &[7], excluded).unwrap();
            assert_eq!(result.publisher_client_id.as_deref(), Some("owner"));
            assert_eq!(result.granted_qos, QoS::AtLeastOnce);
            assert_eq!(result.sub_ids, vec![7]);
            assert!(result.meta.retain);
        }
    }

    #[test]
    fn delayed_kick_and_teardown_cannot_remove_a_recreated_socket() {
        let active = ActiveSessions::default();
        let old = SocketId {
            broker_id: 1,
            incarnation_id: 1,
            conn_id: 2,
        };
        let mut displaced = active.register("client".into(), 10, old).unwrap();
        let current = SocketId { conn_id: 3, ..old };
        let mut registered = active.register("client".into(), 11, current).unwrap();
        assert_eq!(displaced.try_recv().unwrap(), reason::SESSION_TAKEN_OVER);
        // Delayed registration with lower KV revision is refused without displacing current!
        assert!(active.register("client".into(), 10, old).is_none());
        for stale in [
            old,
            SocketId {
                incarnation_id: 2,
                ..current
            },
        ] {
            assert!(
                active
                    .remove("client", stale, || panic!("stale cleanup"))
                    .is_none()
            );
            assert!(
                active
                    .if_current("client", stale, || panic!("stale subscribe"))
                    .is_none()
            );
        }
        assert_eq!(active.if_current("client", current, || 1), Some(1));
        active
            .remove("client", current, || ())
            .unwrap()
            .send(reason::SESSION_TAKEN_OVER)
            .unwrap();
        assert_eq!(registered.try_recv().unwrap(), reason::SESSION_TAKEN_OVER);
    }
}
