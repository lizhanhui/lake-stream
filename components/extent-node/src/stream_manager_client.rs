//! Single-connection multiplexed RAII client for the StreamManager control plane.
//!
//! [`StreamManagerClient`] maintains **one** `request_id`-multiplexed
//! [`client::StreamClient`] TCP session to a single `StreamManager` node (failing
//! over across `stream_manager_addrs` only on connection loss). Because
//! `StreamManager` serves connections with concurrent multiplexed dispatch,
//! `Heartbeat`, `UpdateExtentImmutable`, `UpdateExtentFlushed`,
//! `UpdateExtentProgressBatch`, `IsolateNode`, and `HealReplica` share one
//! socket with zero head-of-line blocking:
//!
//! - `Connect` is sent once when the session opens.
//! - `Disconnect` is sent once during graceful shutdown (without tearing down
//!   the socket until final `UpdateExtentFlushed` ACKs drain).

mod heartbeat;
mod schedule;
mod updates;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use client::StreamClient;
use common::errors::{InternalSnafu, NetworkSnafu, StorageError};
use common::types::{Epoch, ErrorCode, IsolateMode, NodeDetail, Opcode, StreamId};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::store::{ExtentNodeStore, ExtentUpdate};

/// Static registration metadata sent by an ExtentNode in `Connect`.
#[derive(Debug)]
pub(super) struct NodeRegistration {
    pub(super) node_id: String,
    pub(super) advertise_addr: String,
    pub(super) availability_zone: String,
    pub(super) placement_group: String,
    pub(super) incarnation_id: u64,
    pub(super) journal_enabled: AtomicBool,
}

struct SessionState {
    client: Option<Arc<StreamClient>>,
    connected_addr: Option<String>,
    addr_index: usize,
}

/// Shared single-connection multiplexed session from an `ExtentNode` to one
/// `StreamManager` peer.
pub struct StreamManagerSession {
    registration: NodeRegistration,
    stream_manager_addrs: Vec<String>,
    heartbeat_interval_ms: u32,
    connect_timeout: Duration,
    request_timeout: Duration,
    shutting_down: AtomicBool,
    next_request_id: AtomicU32,
    state: Mutex<SessionState>,
}

impl StreamManagerSession {
    pub(super) fn alloc_request_id(&self) -> u32 {
        loop {
            let id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
            if id != 0 {
                return id;
            }
        }
    }

    pub(super) fn update_journal_enabled(&self, enabled: bool) -> bool {
        self.registration
            .journal_enabled
            .swap(enabled, Ordering::AcqRel)
            != enabled
    }

    /// Re-send `Connect` over the active session (or reconnect) to advertise a
    /// live capability change such as withdrawing `journal_enabled` after a fatal
    /// disk error.
    pub(super) async fn resync_capabilities(&self) {
        let connect_frame = Frame::new(
            VariableHeader::Connect {
                request_id: self.alloc_request_id(),
                node_id: self.registration.node_id.clone(),
                addr: self.registration.advertise_addr.clone(),
                heartbeat_interval_ms: self.heartbeat_interval_ms,
                availability_zone: self.registration.availability_zone.clone(),
                placement_group: self.registration.placement_group.clone(),
                incarnation_id: self.registration.incarnation_id,
                journal_enabled: self.registration.journal_enabled.load(Ordering::Acquire),
            },
            None,
        );
        let timeout = self.request_timeout.max(Duration::from_secs(5));
        if let Err(e) = self
            .send_request_with_timeout(connect_frame, timeout, true)
            .await
        {
            warn!("failed to resync node capabilities via Connect: {e}");
        }
    }

    pub(super) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    pub(super) fn has_addrs(&self) -> bool {
        !self.stream_manager_addrs.is_empty()
    }

    /// Return the active multiplexed `StreamClient` session, establishing a new
    /// connection (with `Connect` handshake unless `shutting_down`) on demand.
    pub(super) async fn get_or_connect(&self) -> Result<(Arc<StreamClient>, String), StorageError> {
        if self.stream_manager_addrs.is_empty() {
            return NetworkSnafu {
                message: "no StreamManager addresses configured",
            }
            .fail();
        }

        let mut state = self.state.lock().await;
        if let Some(existing) = state.client.as_ref() {
            if !existing.is_closed() {
                let addr = state.connected_addr.clone().unwrap_or_default();
                return Ok((Arc::clone(existing), addr));
            }
            state.client = None;
            state.connected_addr = None;
            state.addr_index = state.addr_index.wrapping_add(1);
        }

        let count = self.stream_manager_addrs.len();
        let mut last_err: Option<StorageError> = None;

        for attempt in 0..count {
            let idx = state.addr_index.wrapping_add(attempt) % count;
            let addr = &self.stream_manager_addrs[idx];

            let client =
                match StreamClient::connect(addr, self.connect_timeout, self.request_timeout).await
                {
                    Ok(c) => Arc::new(c),
                    Err(e) => {
                        warn!("failed to connect to StreamManager at {addr}: {e}");
                        last_err = Some(e);
                        continue;
                    }
                };

            if !self.shutting_down.load(Ordering::Acquire) {
                let connect_frame = Frame::new(
                    VariableHeader::Connect {
                        request_id: self.alloc_request_id(),
                        node_id: self.registration.node_id.clone(),
                        addr: self.registration.advertise_addr.clone(),
                        heartbeat_interval_ms: self.heartbeat_interval_ms,
                        availability_zone: self.registration.availability_zone.clone(),
                        placement_group: self.registration.placement_group.clone(),
                        incarnation_id: self.registration.incarnation_id,
                        journal_enabled: self.registration.journal_enabled.load(Ordering::Acquire),
                    },
                    None,
                );
                let connect_rpc_timeout = self.request_timeout.max(Duration::from_secs(5));
                match client.send_frame(connect_frame, connect_rpc_timeout).await {
                    Ok(resp) if resp.opcode() == Opcode::Connect && !resp.is_error_response() => {
                        info!(
                            "registered with StreamManager at {addr} (single multiplexed session)"
                        );
                    }
                    Ok(resp) => {
                        let msg = format!(
                            "unexpected Connect response from {addr}: {:?} ({})",
                            resp.opcode(),
                            resp.error_message()
                        );
                        error!("{msg}");
                        last_err = Some(InternalSnafu { message: msg }.build());
                        continue;
                    }
                    Err(e) => {
                        warn!("Connect handshake to StreamManager at {addr} failed: {e}");
                        last_err = Some(e);
                        continue;
                    }
                }
            }

            state.addr_index = idx;
            state.connected_addr = Some(addr.clone());
            state.client = Some(Arc::clone(&client));
            return Ok((client, addr.clone()));
        }

        state.addr_index = state.addr_index.wrapping_add(1);
        Err(last_err.unwrap_or_else(|| {
            NetworkSnafu {
                message: "all StreamManager addresses unreachable",
            }
            .build()
        }))
    }

    /// Evict a broken session handle and advance round-robin failover index.
    pub(super) async fn invalidate(&self, failed: &Arc<StreamClient>) {
        let mut state = self.state.lock().await;
        if state
            .client
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(c, failed))
        {
            state.client = None;
            state.connected_addr = None;
            state.addr_index = state.addr_index.wrapping_add(1);
        }
    }

    /// Send a request frame on the shared session with an explicit per-call
    /// timeout (bypassing `StreamClient`'s shorter default `request_timeout`).
    ///
    /// Always invalidates the session if the underlying TCP connection closed;
    /// invalidates on response timeout only when `invalidate_on_timeout` is true
    /// so low-priority slow batches never abort concurrent lifecycle RPCs.
    pub(super) async fn send_request_with_timeout(
        &self,
        frame: Frame,
        timeout: Duration,
        invalidate_on_timeout: bool,
    ) -> Result<(Arc<StreamClient>, Frame, String), StorageError> {
        let (client, addr) = self.get_or_connect().await?;
        match client.send_frame(frame, timeout).await {
            Ok(resp) => Ok((client, resp, addr)),
            Err(e) => {
                if client.is_closed() || invalidate_on_timeout {
                    self.invalidate(&client).await;
                }
                Err(e)
            }
        }
    }

    /// Send `Disconnect` once on the active session (marking `shutting_down`)
    /// while leaving the socket open so trailing `UpdateExtentFlushed` frames
    /// can drain cleanly before [`Self::close`].
    pub(super) async fn send_disconnect(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let client = {
            let state = self.state.lock().await;
            state
                .client
                .as_ref()
                .filter(|c| !c.is_closed())
                .map(Arc::clone)
        };
        let Some(client) = client else {
            return;
        };
        let frame = Frame::new(
            VariableHeader::Disconnect {
                request_id: self.alloc_request_id(),
                node_id: self.registration.node_id.clone(),
            },
            None,
        );
        info!("shutdown signal received; sending Disconnect to StreamManager");
        match tokio::time::timeout(
            Duration::from_millis(500),
            client.send_frame(frame, client.request_timeout()),
        )
        .await
        {
            Ok(Ok(resp)) if resp.opcode() == Opcode::Disconnect => {
                info!("received DisconnectAck from StreamManager");
            }
            Ok(Ok(resp)) => {
                warn!("unexpected response to Disconnect: {:?}", resp.opcode());
            }
            Ok(Err(e)) => {
                warn!("failed to send/receive DisconnectAck: {e}");
            }
            Err(_) => {
                warn!("timed out waiting for DisconnectAck");
            }
        }
    }

    /// Close and drop the active `StreamClient` session.
    pub(super) async fn close(&self) {
        self.shutting_down.store(true, Ordering::Release);
        let mut state = self.state.lock().await;
        state.client = None;
        state.connected_addr = None;
    }

    /// Ask StreamManager to proactively heal stalled/quarantined minority
    /// Secondary replica(s) on an `RF >= 3` stream (`HealReplica`, `0x1D`) over
    /// the shared multiplexed session.
    pub async fn heal_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        stalled_addrs: Vec<String>,
        timeout: Duration,
    ) -> Option<(Epoch, common::types::HealReplicaAction)> {
        if !self.has_addrs() || stalled_addrs.is_empty() || timeout.is_zero() {
            return None;
        }
        let deadline = Instant::now() + timeout;
        let max_attempts = self.stream_manager_addrs.len().max(1);
        for _ in 0..max_attempts {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                warn!("heal_replica({stream_id}, {epoch}) timed out after {timeout:?}");
                return None;
            }
            let req = Frame::new(
                VariableHeader::HealReplica {
                    request_id: self.alloc_request_id(),
                    stream_id,
                    epoch,
                    stalled_addrs: stalled_addrs.clone(),
                },
                None,
            );
            match self.send_request_with_timeout(req, remaining, true).await {
                Ok((client, resp, addr)) => match resp.variable_header {
                    VariableHeader::HealReplicaResp {
                        new_epoch, action, ..
                    } => return Some((new_epoch, action)),
                    VariableHeader::HealReplicaRespError { error_code, .. } => {
                        warn!(
                            "heal_replica({stream_id}, {epoch}) rejected by SM {addr} ({error_code:?}): {}",
                            resp.error_message()
                        );
                        if error_code == ErrorCode::InternalError {
                            self.invalidate(&client).await;
                            continue;
                        }
                        return None;
                    }
                    other => {
                        warn!(
                            "heal_replica({stream_id}, {epoch}): unexpected response from SM {addr}: {:?}",
                            other.opcode()
                        );
                        self.invalidate(&client).await;
                    }
                },
                Err(e) => {
                    warn!("heal_replica({stream_id}, {epoch}): SM request failed: {e}");
                }
            }
        }
        None
    }
}

/// Manages the lifecycle of the single multiplexed StreamManager session and
/// its heartbeat, extent lifecycle, and delta progress background tasks.
pub struct StreamManagerClient {
    session: Arc<StreamManagerSession>,
    /// Dropping these senders signals the background tasks to shut down.
    _heartbeat_shutdown_tx: Option<oneshot::Sender<()>>,
    _update_shutdown_tx: Option<oneshot::Sender<()>>,
    _progress_shutdown_tx: Option<oneshot::Sender<()>>,
    /// Barrier channel to drain queued extent updates (e.g. `UpdateExtentSealed`)
    /// before stopping the S3 flusher during graceful shutdown.
    barrier_tx: mpsc::Sender<oneshot::Sender<()>>,
    /// Handles to the background tasks for explicit join-on-stop.
    heartbeat_handle: Option<JoinHandle<()>>,
    update_handle: Option<JoinHandle<()>>,
    progress_handle: Option<JoinHandle<()>>,
}

/// Generate a unique non-zero per-instance incarnation ID for this ExtentNode.
fn generate_incarnation_id() -> u64 {
    use std::sync::atomic::AtomicU64;
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let pid = std::process::id() as u64;
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mixed = nanos ^ pid.rotate_left(32) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if mixed == 0 { 1 } else { mixed }
}

/// Configuration for spawning [`StreamManagerClient`].
#[derive(Debug, Clone)]
pub struct StreamManagerClientConfig {
    pub node_id: String,
    pub advertise_addr: String,
    pub availability_zone: String,
    pub placement_group: String,
    pub stream_manager_addrs: Vec<String>,
    pub heartbeat_interval_ms: u32,
    pub rpc_connect_timeout: Duration,
    pub rpc_request_timeout: Duration,
}

impl StreamManagerClient {
    /// Spawn background heartbeat, extent lifecycle, and progress tasks sharing
    /// one multiplexed [`StreamManagerSession`] TCP connection.
    pub fn spawn(
        store: Arc<ExtentNodeStore>,
        config: StreamManagerClientConfig,
        update_rx: mpsc::Receiver<ExtentUpdate>,
    ) -> Self {
        let StreamManagerClientConfig {
            node_id,
            advertise_addr,
            availability_zone,
            placement_group,
            stream_manager_addrs,
            heartbeat_interval_ms,
            rpc_connect_timeout,
            rpc_request_timeout,
        } = config;
        let (hb_shutdown_tx, hb_shutdown_rx) = oneshot::channel::<()>();
        let (upd_shutdown_tx, upd_shutdown_rx) = oneshot::channel::<()>();
        let (prog_shutdown_tx, prog_shutdown_rx) = oneshot::channel::<()>();
        let (barrier_tx, barrier_rx) = mpsc::channel::<oneshot::Sender<()>>(8);

        let registration = NodeRegistration {
            node_id,
            advertise_addr,
            availability_zone,
            placement_group,
            incarnation_id: generate_incarnation_id(),
            journal_enabled: AtomicBool::new(store.has_healthy_journal()),
        };

        let session = Arc::new(StreamManagerSession {
            registration,
            stream_manager_addrs,
            heartbeat_interval_ms,
            connect_timeout: rpc_connect_timeout,
            request_timeout: rpc_request_timeout,
            shutting_down: AtomicBool::new(false),
            next_request_id: AtomicU32::new(1),
            state: Mutex::new(SessionState {
                client: None,
                connected_addr: None,
                addr_index: 0,
            }),
        });

        let hb_store = Arc::clone(&store);
        let hb_session = Arc::clone(&session);
        let heartbeat_handle = tokio::spawn(async move {
            Self::heartbeat_loop(
                hb_store,
                hb_session,
                heartbeat_interval_ms,
                hb_shutdown_rx,
                rpc_request_timeout,
            )
            .await;
        });

        let upd_store = Arc::clone(&store);
        let upd_session = Arc::clone(&session);
        let update_handle = tokio::spawn(async move {
            Self::update_loop(
                upd_store,
                upd_session,
                upd_shutdown_rx,
                rpc_request_timeout,
                update_rx,
                barrier_rx,
            )
            .await;
        });

        let prog_store = Arc::clone(&store);
        let prog_session = Arc::clone(&session);
        let progress_handle = tokio::spawn(async move {
            Self::progress_loop(
                prog_store,
                prog_session,
                heartbeat_interval_ms,
                prog_shutdown_rx,
                rpc_request_timeout,
            )
            .await;
        });

        StreamManagerClient {
            session,
            _heartbeat_shutdown_tx: Some(hb_shutdown_tx),
            _update_shutdown_tx: Some(upd_shutdown_tx),
            _progress_shutdown_tx: Some(prog_shutdown_tx),
            barrier_tx,
            heartbeat_handle: Some(heartbeat_handle),
            update_handle: Some(update_handle),
            progress_handle: Some(progress_handle),
        }
    }

    /// Return a cloneable handle to the shared multiplexed SM session (e.g. for
    /// proactive minority Secondary healing).
    pub fn session(&self) -> Arc<StreamManagerSession> {
        Arc::clone(&self.session)
    }

    /// Declaratively mark this node `Draining(Panic)` on StreamManager so
    /// `NodeController` immediately evacuates or `SealedOnly`-seals active streams
    /// while this node's TCP ingress is still open on `SIGTERM`.
    pub async fn isolate_self(&self, timeout: Duration) -> Option<NodeDetail> {
        if !self.session.has_addrs() || timeout.is_zero() {
            return None;
        }
        let node_id = self.session.registration.node_id.clone();
        let deadline = Instant::now() + timeout;
        let max_attempts = self.session.stream_manager_addrs.len().max(1);
        for _ in 0..max_attempts {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                warn!("isolate_self({node_id}) timed out after {timeout:?}");
                return None;
            }
            let req = Frame::new(
                VariableHeader::IsolateNode {
                    request_id: self.session.alloc_request_id(),
                    target: node_id.clone(),
                    mode: IsolateMode::Panic,
                },
                None,
            );
            match self
                .session
                .send_request_with_timeout(req, remaining, true)
                .await
            {
                Ok((client, resp, addr)) => match resp.variable_header {
                    VariableHeader::IsolateNodeResp { node, .. } => {
                        info!(
                            "isolate_self({node_id}) accepted by SM {addr}: state={}, drain_mode={:?}, active_primaries={}, active_secondaries={}, unflushed_s3={}, drain_safe={}",
                            node.state,
                            node.drain_mode,
                            node.active_primary_count,
                            node.active_secondary_count,
                            node.unflushed_immutable_s3_count,
                            node.drain_safe
                        );
                        return Some(node);
                    }
                    VariableHeader::IsolateNodeRespError { error_code, .. } => {
                        warn!(
                            "isolate_self({node_id}) rejected by SM {addr} ({error_code:?}): {}",
                            resp.error_message()
                        );
                        if error_code == ErrorCode::InternalError {
                            self.session.invalidate(&client).await;
                            continue;
                        }
                        return None;
                    }
                    other => {
                        warn!(
                            "isolate_self({node_id}): unexpected response from SM {addr}: {:?}",
                            other.opcode()
                        );
                        self.session.invalidate(&client).await;
                    }
                },
                Err(e) => {
                    warn!("isolate_self({node_id}): SM request failed: {e}");
                }
            }
        }
        None
    }

    /// Fetch this node's current [`NodeDetail`] from StreamManager (`DescribeNode`).
    ///
    /// Distinguishes:
    /// - `Ok(Some(detail))`: authoritative node status from SM.
    /// - `Ok(None)`: node is no longer known (`UnknownNode` / empty response) or SM
    ///   is unconfigured — caller may exit its shutdown drain watch early.
    /// - `Err(e)`: transient timeout or transport error — caller should retry until
    ///   `shutdown_isolate_timeout` rather than closing TCP ingress prematurely while
    ///   `NodeController` may still be sending `SealExtentNodePrepare`.
    pub async fn describe_self(
        &self,
        timeout: Duration,
    ) -> Result<Option<NodeDetail>, StorageError> {
        if !self.session.has_addrs() || timeout.is_zero() {
            return Ok(None);
        }
        let node_id = self.session.registration.node_id.clone();
        let req = Frame::new(
            VariableHeader::DescribeNode {
                request_id: self.session.alloc_request_id(),
                target: Some(node_id.clone()),
            },
            None,
        );
        match self
            .session
            .send_request_with_timeout(req, timeout, true)
            .await
        {
            Ok((_client, resp, _addr)) => match resp.variable_header {
                VariableHeader::DescribeNodeResp { mut nodes, .. } => Ok(nodes.pop()),
                VariableHeader::DescribeNodeRespError {
                    error_code: ErrorCode::UnknownNode,
                    ..
                } => Ok(None),
                VariableHeader::DescribeNodeRespError { error_code, .. } => Err(InternalSnafu {
                    message: format!(
                        "DescribeNode({node_id}) returned {error_code:?}: {}",
                        resp.error_message()
                    ),
                }
                .build()),
                other => Err(InternalSnafu {
                    message: format!(
                        "DescribeNode({node_id}): unexpected response {:?}",
                        other.opcode()
                    ),
                }
                .build()),
            },
            Err(e) => Err(e),
        }
    }

    /// Wait until all currently queued `ExtentUpdate`s have been sent to SM and
    /// acknowledged (up to `timeout`).
    pub async fn flush_pending_updates(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (tx, rx) = oneshot::channel();
        match tokio::time::timeout_at(deadline, self.barrier_tx.send(tx)).await {
            Ok(Ok(())) => match tokio::time::timeout_at(deadline, rx).await {
                Ok(Ok(())) => true,
                Ok(Err(_)) => {
                    warn!("flush_pending_updates: update loop dropped barrier before completion");
                    false
                }
                Err(_) => {
                    warn!("flush_pending_updates: timed out after {timeout:?} waiting for SM ACKs");
                    false
                }
            },
            Ok(Err(_)) => {
                warn!("flush_pending_updates: barrier channel closed");
                false
            }
            Err(_) => {
                warn!("flush_pending_updates: timed out after {timeout:?} enqueueing barrier");
                false
            }
        }
    }

    /// Stop heartbeats and progress reporting, and send `Disconnect` once on
    /// the shared session while keeping the socket open so trailing shutdown
    /// S3 uploads can deliver `UpdateExtentFlushed`.
    pub async fn disconnect_heartbeat(&mut self) {
        self.session.shutting_down.store(true, Ordering::Release);
        drop(self._progress_shutdown_tx.take());
        if let Some(handle) = self.progress_handle.take() {
            let _ = tokio::time::timeout(Duration::from_millis(500), handle).await;
        }
        drop(self._heartbeat_shutdown_tx.take());
        if let Some(handle) = self.heartbeat_handle.take()
            && tokio::time::timeout(Duration::from_secs(2), handle)
                .await
                .is_err()
        {
            warn!("heartbeat task stop timed out");
        }
    }

    /// Drain pending durable extent updates (`UpdateExtentFlushed`) and close
    /// the shared SM session.
    pub async fn stop_updates(&mut self) {
        self.session.shutting_down.store(true, Ordering::Release);
        drop(self._progress_shutdown_tx.take());
        if let Some(handle) = self.progress_handle.take() {
            let _ = tokio::time::timeout(Duration::from_millis(500), handle).await;
        }
        drop(self._update_shutdown_tx.take());
        if let Some(handle) = self.update_handle.take()
            && tokio::time::timeout(Duration::from_secs(3), handle)
                .await
                .is_err()
        {
            warn!("update task stop timed out");
        }
        self.session.close().await;
    }

    /// Explicitly stop and wait for all background tasks to complete.
    pub async fn stop(mut self) {
        self.disconnect_heartbeat().await;
        self.stop_updates().await;
    }

    /// Abort all background tasks immediately without sending Disconnect.
    pub fn abort(mut self) {
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.update_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.progress_handle.take() {
            handle.abort();
        }
    }
}
