//! Stateless per-connection MQTT `SessionActor`, cross-node takeover registry (`ActiveSessions`),
//! outbound Server-to-Client Topic Aliases, Enhanced Auth (`AUTH` §4.12), and transport-agnostic
//! stream serving (`serve_mqtt_stream<S>` for TCP, TLS/mTLS, WS, and WSS).

mod handlers;
mod handshake;
mod lifecycle;
mod state;

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use log::{debug, warn};
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, mpsc, oneshot, watch};

use crate::codec::{
    DisconnectPacket, MqttFrameReader, Packet, ProtocolVersion, reason, write_packet_with_policy,
};
use crate::retained::RetainedStore;
use crate::store::{CloseDecision, MqttStateStore, SocketId};
use crate::sub_trie::{LocalSubTrie, SessionDelivery};
use crate::will::{WillCoordinator, WillStore};

use self::handlers::{
    InboundAction, MAX_INBOUND_DECODE_BATCH, MAX_OUTBOUND_DELIVERY_BATCH, handle_inbound_batch,
    send_outbound_deliveries, send_outbound_delivery,
};
use self::handshake::establish_connection;
use self::lifecycle::{
    cleanup_disconnect, drain_deferred_inflight_resends, flush_pending_cursors, next_delivery,
    restore_persistent_session, try_next_delivery,
};
use self::state::{
    OutboundInflightEntry, OutboundTopicAliases, PendingInflightResend, Qos0ForwardJob,
    RetainedStreamJob, SessionState, retained_delivery,
};

#[cfg(test)]
mod tests;

pub const DELIVERY_CHANNEL_CAP: usize = 2048;
pub(super) const RETAINED_STREAM_JOBS_CAP: usize = 32;
pub(super) const RETAINED_DELIVERY_CAP: usize = 16;
const CURSOR_FLUSH_INTERVAL: Duration = Duration::from_millis(100);
pub(super) const CURSOR_FLUSH_BATCH_COUNT: usize = 64;
const CONNECT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
pub(super) const MAX_OUTBOUND_TOPIC_ALIAS_CAP: u16 = 64;

/// Monotonic connection ID generator local to this broker process.
pub(super) static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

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
    pub(super) fn register(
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
    pub(super) fn if_current<T>(
        &self,
        client_id: &str,
        socket: SocketId,
        f: impl FnOnce() -> T,
    ) -> Option<T> {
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

    pub(super) fn unregister(&self, client_id: &str, socket: SocketId, subs: &LocalSubTrie) {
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

/// Per-broker admission cap on concurrent `cleanup_disconnect` KV transactions so synchronized
/// socket drop storms (e.g. 10k B11 wave) cannot flood PartitionServers while keeping local
/// session unregistration immediate.
pub const DEFAULT_CLOSE_CONCURRENCY: usize = 128;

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
    pub close_semaphore: Arc<Semaphore>,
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

    let Some(established) = establish_connection(
        &mut rt,
        peer_addr,
        tls_peer_cn,
        max_packet_bytes,
        &mut reader,
        &mut writer,
        &mut frame_reader,
    )
    .await
    else {
        rt.ctx
            .metrics
            .mqtt_active_connections
            .fetch_sub(1, Ordering::AcqRel);
        return;
    };

    let (delivery_tx, mut delivery_rx) = mpsc::channel::<SessionDelivery>(DELIVERY_CHANNEL_CAP);
    let version = established.state.version;
    let client_id = established.state.client_id.clone();
    let socket = established.state.socket;
    let lease_res = established.lease_res;
    let mut kick_rx = established.kick_rx;
    let takeover_dispatch = established.takeover_dispatch;
    let mut state = established.state;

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
            // Drain restored PublishSent resends first (`[MQTT-4.4.0-1]`, `[MQTT-4.9.0-2]`),
            // then deferred deliveries (e.g. retained QoS 1/2), while outbound send quota permits.
            if drain_deferred_inflight_resends(&rt, &mut state, &mut writer)
                .await
                .is_err()
            {
                break 'conn;
            }
            while state.can_send_outbound_qos()
                && state.deferred_inflight_resends.is_empty()
                && !state.deferred_outbound.is_empty()
            {
                let max_batch = state
                    .outbound_send_quota
                    .clamp(1, MAX_OUTBOUND_DELIVERY_BATCH);
                let mut batch = Vec::with_capacity(max_batch.min(state.deferred_outbound.len()));
                while batch.len() < max_batch
                    && let Some(delivery) = state.deferred_outbound.pop_front()
                {
                    batch.push(delivery);
                }
                if send_outbound_deliveries(&rt, &mut state, &mut writer, batch)
                    .await
                    .is_err()
                {
                    break 'conn;
                }
            }

            let mut decoded_batch = VecDeque::new();
            let mut decode_failed = false;
            while decoded_batch.len() < MAX_INBOUND_DECODE_BATCH {
                match frame_reader.try_decode(Some(version)) {
                    Ok(Some(p)) => decoded_batch.push_back(p),
                    Ok(None) => break,
                    Err(e) => {
                        debug!("mqtt {peer_addr} decode error: {e}");
                        // Process any already-decoded valid packets before emitting the error DISCONNECT.
                        if !decoded_batch.is_empty() {
                            last_rx = tokio::time::Instant::now();
                            let _ = handle_inbound_batch(
                                &rt,
                                &mut state,
                                &mut writer,
                                &delivery_tx,
                                &mut decoded_batch,
                            )
                            .await;
                        }
                        // [MQTT-4.13.1-1]: Send v5 DISCONNECT with specific error code before closing.
                        if version == ProtocolVersion::V5 {
                            let disc = Packet::Disconnect(DisconnectPacket {
                                reason_code: e.v5_reason_code(),
                                reason_string: Some(e.to_string()),
                                ..Default::default()
                            });
                            let _ = write_packet_with_policy(
                                &mut writer,
                                version,
                                &disc,
                                state.request_problem_information,
                                state.peer_max_packet_size,
                            )
                            .await;
                        }
                        decode_failed = true;
                        break;
                    }
                }
            }
            if decode_failed {
                break 'conn;
            }
            if !decoded_batch.is_empty() {
                if let Ok(rc) = kick_rx.try_recv() {
                    takeover = Some(rc);
                    break 'conn;
                }
                if !rt.ctx.registry.is_registered_alive() {
                    break 'conn;
                }
                last_rx = tokio::time::Instant::now();
                match handle_inbound_batch(
                    &rt,
                    &mut state,
                    &mut writer,
                    &delivery_tx,
                    &mut decoded_batch,
                )
                .await
                {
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
                            let disc = Packet::Disconnect(DisconnectPacket {
                                reason_code,
                                reason_string,
                                ..Default::default()
                            });
                            let _ = write_packet_with_policy(
                                &mut writer,
                                version,
                                &disc,
                                state.request_problem_information,
                                state.peer_max_packet_size,
                            )
                            .await;
                        }
                        break 'conn;
                    }
                    InboundAction::CloseAbrupt => break 'conn,
                }
                // Re-drain restored resends and deferred deliveries after ACKs replenished quota.
                if drain_deferred_inflight_resends(&rt, &mut state, &mut writer)
                    .await
                    .is_err()
                {
                    break 'conn;
                }
                while state.can_send_outbound_qos()
                    && state.deferred_inflight_resends.is_empty()
                    && !state.deferred_outbound.is_empty()
                {
                    let max_batch = state
                        .outbound_send_quota
                        .clamp(1, MAX_OUTBOUND_DELIVERY_BATCH);
                    let mut batch =
                        Vec::with_capacity(max_batch.min(state.deferred_outbound.len()));
                    while batch.len() < max_batch
                        && let Some(delivery) = state.deferred_outbound.pop_front()
                    {
                        batch.push(delivery);
                    }
                    if send_outbound_deliveries(&rt, &mut state, &mut writer, batch)
                        .await
                        .is_err()
                    {
                        break 'conn;
                    }
                }
                // If more packets remain buffered in `frame_reader`, loop immediately without select.
                continue 'conn;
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

            let can_recv_delivery = state.can_send_outbound_qos()
                && state.deferred_inflight_resends.is_empty()
                && state.deferred_outbound.is_empty();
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
                                let disc = Packet::Disconnect(DisconnectPacket {
                                    reason_code: reason::UNSPECIFIED_ERROR,
                                    reason_string: Some(format!("retained scan failed: {e}")),
                                    ..Default::default()
                                });
                                let _ = write_packet_with_policy(
                                    &mut writer,
                                    version,
                                    &disc,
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
                    let max_batch = state
                        .outbound_send_quota
                        .clamp(1, MAX_OUTBOUND_DELIVERY_BATCH);
                    let mut batch = Vec::with_capacity(max_batch);
                    batch.push(delivery);
                    while batch.len() < max_batch
                        && let Some(more) = try_next_delivery(&mut replay, &mut delivery_rx)
                    {
                        batch.push(more);
                    }
                    if send_outbound_deliveries(&rt, &mut state, &mut writer, batch).await.is_err() {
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
                        let disc = Packet::Disconnect(DisconnectPacket {
                            reason_code: reason::MALFORMED_PACKET,
                            reason_string: Some("partial frame read timeout".to_string()),
                            ..Default::default()
                        });
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &disc,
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
                        let disc = Packet::Disconnect(DisconnectPacket {
                            reason_code: reason::KEEP_ALIVE_TIMEOUT,
                            reason_string: Some("keep-alive timeout expired".to_string()),
                            ..Default::default()
                        });
                        let _ = write_packet_with_policy(
                            &mut writer,
                            version,
                            &disc,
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
                            let disc = Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::SERVER_SHUTTING_DOWN,
                                reason_string: Some("server shutting down".to_string()),
                                server_reference: rt.ctx.config.mqtt_server_reference.clone(),
                                ..Default::default()
                            });
                            let _ = write_packet_with_policy(
                                &mut writer,
                                version,
                                &disc,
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
            let disc = Packet::Disconnect(DisconnectPacket {
                reason_code: rc,
                reason_string: Some("session taken over by another connection".to_string()),
                ..Default::default()
            });
            let _ = write_packet_with_policy(
                &mut writer,
                version,
                &disc,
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
