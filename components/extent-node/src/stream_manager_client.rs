//! RAII client for the StreamManager connection lifecycle.
//!
//! [`StreamManagerClient`] manages two independent connections to StreamManager:
//!
//! 1. **Heartbeat connection** — dedicated to periodic heartbeats. No extent
//!    updates touch this connection, so heartbeat latency is bounded by metric
//!    collection (microseconds) + network RTT + SM MySQL heartbeat queries.
//!
//! 2. **Update connection** — dedicated to extent updates (Sealed + Progress).
//!    Fire-and-forget sends on a separate TCP stream, so slow SM MySQL queries
//!    cannot cause TCP backpressure on the heartbeat connection.
//!
//! Both connections perform their own Connect handshake and reconnect
//! independently on failure. On shutdown, the heartbeat task sends Disconnect;
//! the update task simply drops its connection.
//!
//! Created via [`StreamManagerClient::spawn`], which starts both background
//! tasks. When the value is dropped, both tasks receive a signal and shut down.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::errors::{InternalSnafu, StorageError};
use common::hasher::IdentityBuildHasher;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentProgressEntry, NodeMetrics, Offset, Opcode, StreamId,
};
use futures_util::{SinkExt, StreamExt};
use log::{error, info, warn};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::codec::Framed;

use crate::ExtentNode;
use crate::store::{ExtentNodeStore, ExtentUpdate};

/// Manages the full lifecycle of two connections to StreamManager:
/// a heartbeat connection and an extent update connection.
///
/// Created via [`StreamManagerClient::spawn`]. When dropped, both background
/// tasks are signaled to shut down.
pub struct StreamManagerClient {
    /// Dropping these senders signals the background tasks to shut down.
    _heartbeat_shutdown_tx: Option<oneshot::Sender<()>>,
    _update_shutdown_tx: Option<oneshot::Sender<()>>,
    _progress_shutdown_tx: Option<oneshot::Sender<()>>,
    /// Set once graceful shutdown begins so any `update_loop` reconnect skips
    /// sending `Connect` (never re-marking a `Disconnected` node `Alive` in SM).
    shutting_down: Arc<AtomicBool>,
    /// Barrier channel to drain queued extent updates (e.g. `UpdateExtentSealed`)
    /// before stopping the S3 flusher during graceful shutdown.
    barrier_tx: mpsc::Sender<oneshot::Sender<()>>,
    /// Handles to the background tasks for explicit join-on-stop.
    heartbeat_handle: Option<JoinHandle<()>>,
    update_handle: Option<JoinHandle<()>>,
    progress_handle: Option<JoinHandle<()>>,
    /// Node identity and SM addresses retained for `SIGTERM` self-isolation.
    node_id: String,
    stream_manager_addrs: Vec<String>,
    rpc_connect_timeout: Duration,
}

/// Static registration metadata sent by an ExtentNode in `Connect`.
#[derive(Debug, Clone)]
struct NodeRegistration {
    node_id: String,
    advertise_addr: String,
    availability_zone: String,
    placement_group: String,
    incarnation_id: u64,
}

/// Generate a unique non-zero per-instance incarnation ID for this ExtentNode.
fn generate_incarnation_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(1);
    let pid = std::process::id() as u64;
    let seq = COUNTER.fetch_add(1, Ordering::Relaxed);
    // Mix timestamp, PID, and monotonic counter; guarantee non-zero.
    let mixed = nanos ^ pid.rotate_left(32) ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    if mixed == 0 { 1 } else { mixed }
}

impl StreamManagerClient {
    /// Spawn both background tasks: heartbeat and extent update.
    ///
    /// The heartbeat task manages the heartbeat connection exclusively.
    /// The update task manages a separate connection for extent updates.
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        store: Arc<ExtentNodeStore>,
        node_id: String,
        advertise_addr: String,
        availability_zone: String,
        placement_group: String,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
        update_rx: mpsc::Receiver<ExtentUpdate>,
    ) -> Self {
        let (hb_shutdown_tx, hb_shutdown_rx) = oneshot::channel::<()>();
        let (upd_shutdown_tx, upd_shutdown_rx) = oneshot::channel::<()>();
        let (prog_shutdown_tx, prog_shutdown_rx) = oneshot::channel::<()>();
        let (barrier_tx, barrier_rx) = mpsc::channel::<oneshot::Sender<()>>(8);
        let shutting_down = Arc::new(AtomicBool::new(false));
        let registration_node_id = node_id.clone();
        let registration = NodeRegistration {
            node_id,
            advertise_addr,
            availability_zone,
            placement_group,
            incarnation_id: generate_incarnation_id(),
        };

        // Heartbeat task — dedicated connection, no extent updates.
        let hb_store = Arc::clone(&store);
        let hb_reg = registration.clone();
        let hb_sm_addrs = stream_manager_addrs.clone();
        let heartbeat_handle = tokio::spawn(async move {
            Self::heartbeat_loop(
                hb_store,
                hb_reg,
                hb_sm_addrs,
                heartbeat_interval_ms,
                hb_shutdown_rx,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await;
        });

        // Update task — dedicated exclusively to critical lifecycle RPCs
        // (`UpdateExtentSealed` & `UpdateExtentFlushed`, zero progress HoL blocking).
        let upd_store = Arc::clone(&store);
        let upd_reg = registration;
        let upd_sm_addrs = stream_manager_addrs.clone();
        let upd_shutting_down = Arc::clone(&shutting_down);
        let update_handle = tokio::spawn(async move {
            Self::update_loop(
                upd_store,
                upd_reg,
                upd_sm_addrs,
                heartbeat_interval_ms,
                upd_shutdown_rx,
                upd_shutting_down,
                rpc_connect_timeout,
                rpc_request_timeout,
                update_rx,
                barrier_rx,
            )
            .await;
        });

        // Progress task — low-priority delta-batched `UpdateExtentProgressBatch`
        // task isolated on its own lazy connection (`CARBON-006`).
        let prog_store = Arc::clone(&store);
        let prog_sm_addrs = stream_manager_addrs.clone();
        let prog_shutting_down = Arc::clone(&shutting_down);
        let progress_handle = tokio::spawn(async move {
            Self::progress_loop(
                prog_store,
                prog_sm_addrs,
                heartbeat_interval_ms,
                prog_shutdown_rx,
                prog_shutting_down,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await;
        });

        StreamManagerClient {
            _heartbeat_shutdown_tx: Some(hb_shutdown_tx),
            _update_shutdown_tx: Some(upd_shutdown_tx),
            _progress_shutdown_tx: Some(prog_shutdown_tx),
            shutting_down,
            barrier_tx,
            heartbeat_handle: Some(heartbeat_handle),
            update_handle: Some(update_handle),
            progress_handle: Some(progress_handle),
            node_id: registration_node_id,
            stream_manager_addrs,
            rpc_connect_timeout,
        }
    }

    /// Ask StreamManager to isolate this node (`Alive -> Draining`) and trigger
    /// scheduled 1-RTT seal-and-new failover of all active streams before this
    /// node closes its TCP accept loop on `SIGTERM`.
    ///
    /// Uses a short-lived plain socket (`connect_framed_only`, no `Connect`
    /// handshake) so it never mutates node incarnation or blocks the heartbeat
    /// connection. Returns `None` if no SM addresses are configured or all SMs
    /// fail/time out within `timeout`.
    pub async fn isolate_self(
        &self,
        timeout: Duration,
    ) -> Option<common::types::IsolateNodeResult> {
        if self.stream_manager_addrs.is_empty() || timeout.is_zero() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        for addr in &self.stream_manager_addrs {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!("isolate_self({}) timed out after {timeout:?}", self.node_id);
                return None;
            }
            let connect_timeout = self.rpc_connect_timeout.min(remaining);
            let mut framed = match Self::connect_framed_only(addr, connect_timeout).await {
                Ok(f) => f,
                Err(e) => {
                    warn!(
                        "isolate_self({}): failed to connect to SM {addr}: {e}",
                        self.node_id
                    );
                    continue;
                }
            };
            let req = Frame::new(
                VariableHeader::IsolateNode {
                    request_id: 1,
                    target: self.node_id.clone(),
                    mode: common::types::IsolateMode::Panic,
                },
                None,
            );
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!("isolate_self({}) timed out before send", self.node_id);
                return None;
            }
            if let Err(e) = tokio::time::timeout(remaining, framed.send(req)).await {
                warn!(
                    "isolate_self({}): send to SM {addr} timed out: {e}",
                    self.node_id
                );
                continue;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, framed.next()).await {
                Ok(Some(Ok(resp))) => match resp.variable_header {
                    VariableHeader::IsolateNodeResp { result, .. } => {
                        info!(
                            "isolate_self({}) succeeded via SM {addr}: sealed={}, failed={}, remaining_active={}, unflushed_s3={}, drain_safe={}",
                            self.node_id,
                            result.streams_sealed,
                            result.streams_failed,
                            result.remaining_active_extents,
                            result.unflushed_sealed_s3_extents,
                            result.drain_safe
                        );
                        return Some(result);
                    }
                    VariableHeader::IsolateNodeRespError { .. } => {
                        warn!(
                            "isolate_self({}) rejected by SM {addr}: {}",
                            self.node_id,
                            resp.error_message()
                        );
                        continue;
                    }
                    other => {
                        warn!(
                            "isolate_self({}): unexpected response from SM {addr}: {:?}",
                            self.node_id,
                            other.opcode()
                        );
                    }
                },
                Ok(Some(Err(e))) => {
                    warn!(
                        "isolate_self({}): read error from SM {addr}: {e}",
                        self.node_id
                    );
                }
                Ok(None) => {
                    warn!(
                        "isolate_self({}): SM {addr} closed connection",
                        self.node_id
                    );
                }
                Err(_) => {
                    warn!(
                        "isolate_self({}): timed out waiting for SM {addr}",
                        self.node_id
                    );
                    return None;
                }
            }
        }
        None
    }

    /// Ask StreamManager to proactively heal stalled/quarantined minority
    /// Secondary replica(s) on an `RF >= 3` stream (`HealReplica`, `0x1D`).
    ///
    /// Uses a short-lived plain socket (`connect_framed_only`, no `Connect`
    /// handshake) with multi-SM failover so it never mutates node incarnation
    /// or interferes with heartbeat/update sessions.
    pub async fn heal_replica_via_addrs(
        stream_manager_addrs: &[String],
        connect_timeout: Duration,
        stream_id: StreamId,
        epoch: Epoch,
        stalled_addrs: Vec<String>,
        timeout: Duration,
    ) -> Option<(Epoch, common::types::HealReplicaAction)> {
        if stream_manager_addrs.is_empty() || stalled_addrs.is_empty() || timeout.is_zero() {
            return None;
        }
        let deadline = tokio::time::Instant::now() + timeout;
        for addr in stream_manager_addrs {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                warn!("heal_replica({stream_id}, {epoch}) timed out after {timeout:?}");
                return None;
            }
            let conn_timeout = connect_timeout.min(remaining);
            let mut framed = match Self::connect_framed_only(addr, conn_timeout).await {
                Ok(f) => f,
                Err(e) => {
                    warn!(
                        "heal_replica({stream_id}, {epoch}): failed to connect to SM {addr}: {e}"
                    );
                    continue;
                }
            };
            let req = Frame::new(
                VariableHeader::HealReplica {
                    request_id: 1,
                    stream_id,
                    epoch,
                    stalled_addrs: stalled_addrs.clone(),
                },
                None,
            );
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            if let Err(e) = tokio::time::timeout(remaining, framed.send(req)).await {
                warn!("heal_replica({stream_id}, {epoch}): send to SM {addr} timed out: {e}");
                continue;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, framed.next()).await {
                Ok(Some(Ok(resp))) => match resp.variable_header {
                    VariableHeader::HealReplicaResp {
                        new_epoch, action, ..
                    } => {
                        return Some((new_epoch, action));
                    }
                    VariableHeader::HealReplicaRespError { .. } => {
                        warn!(
                            "heal_replica({stream_id}, {epoch}) rejected by SM {addr}: {}",
                            resp.error_message()
                        );
                        continue;
                    }
                    other => {
                        warn!(
                            "heal_replica({stream_id}, {epoch}): unexpected response from SM {addr}: {:?}",
                            other.opcode()
                        );
                    }
                },
                Ok(Some(Err(e))) => {
                    warn!("heal_replica({stream_id}, {epoch}): read error from SM {addr}: {e}");
                }
                Ok(None) => {
                    warn!("heal_replica({stream_id}, {epoch}): SM {addr} closed connection");
                }
                Err(_) => {
                    warn!("heal_replica({stream_id}, {epoch}): timed out waiting for SM {addr}");
                    return None;
                }
            }
        }
        None
    }

    /// Wait until all currently queued `ExtentUpdate`s have been sent to SM and
    /// acknowledged (up to `timeout`). Used during graceful shutdown so every
    /// `UpdateExtentSealed` completes and enqueues its S3 `FlushRequest` before
    /// `s3_flusher` drains (R2-3).
    ///
    /// Returns `true` iff the barrier completed and SM acknowledged all queued updates.
    pub async fn flush_pending_updates(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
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

    /// Stop heartbeats and progress reporting, and send `Disconnect` to
    /// StreamManager immediately (`CARBON-004`) while keeping the update
    /// connection open so subsequent shutdown S3 uploads can still deliver
    /// `UpdateExtentFlushed`.
    pub async fn disconnect_heartbeat(&mut self) {
        self.shutting_down.store(true, Ordering::Release);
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
    /// the update connection.
    pub async fn stop_updates(&mut self) {
        self.shutting_down.store(true, Ordering::Release);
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
    }

    /// Explicitly stop and wait for all background tasks to complete.
    pub async fn stop(mut self) {
        self.stop_updates().await;
        self.disconnect_heartbeat().await;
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

    // ── Heartbeat connection ────────────────────────────────────────────

    /// Reconnection loop for the heartbeat connection.
    #[allow(clippy::too_many_arguments)]
    async fn heartbeat_loop(
        store: Arc<ExtentNodeStore>,
        registration: NodeRegistration,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) {
        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }
        let mut addr_index: usize = 0;
        loop {
            let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
            match Self::heartbeat_session(
                &store,
                &registration,
                addr,
                heartbeat_interval_ms,
                &mut shutdown_rx,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await
            {
                Ok(true) => {
                    info!("sent Disconnect to StreamManager; shutting down");
                    return;
                }
                Ok(false) => {
                    info!("StreamManager heartbeat connection to {addr} closed gracefully");
                }
                Err(e) => {
                    warn!("StreamManager heartbeat connection to {addr} failed: {e}");
                }
            }
            addr_index += 1;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = &mut shutdown_rx => {
                    info!("heartbeat loop received shutdown signal during reconnect wait");
                    return;
                }
            }
        }
    }

    /// Single heartbeat session: Connect, heartbeat loop, Disconnect on shutdown.
    #[allow(clippy::too_many_arguments)]
    async fn heartbeat_session(
        store: &Arc<ExtentNodeStore>,
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        shutdown_rx: &mut oneshot::Receiver<()>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) -> Result<bool, StorageError> {
        let node_id = registration.node_id.as_str();
        let mut framed = Self::connect_and_handshake(
            registration,
            stream_manager_addr,
            heartbeat_interval_ms,
            rpc_connect_timeout,
            rpc_request_timeout,
        )
        .await?;
        info!("heartbeat connection established to StreamManager at {stream_manager_addr}");

        let interval_duration = Duration::from_millis(heartbeat_interval_ms as u64);
        let mut heartbeat_interval = tokio::time::interval(interval_duration);
        heartbeat_interval.tick().await; // consume the first immediate tick
        let mut request_id = 1u32;

        loop {
            tokio::select! {
                _ = heartbeat_interval.tick() => {}
                _ = &mut *shutdown_rx => {
                    // Graceful shutdown: send Disconnect before closing.
                    info!("shutdown signal received; sending Disconnect to StreamManager");
                    let disconnect_frame = Frame::new(
                        VariableHeader::Disconnect {
                            request_id,
                            node_id: node_id.to_string(),
                        },
                        None,
                    );
                    if let Err(e) = framed.send(disconnect_frame).await {
                        warn!("failed to send Disconnect to StreamManager: {e}");
                        return Ok(true);
                    }
                    match tokio::time::timeout(Duration::from_millis(500), framed.next()).await {
                        Ok(Some(Ok(resp))) if resp.opcode() == Opcode::Disconnect => {
                            info!("received DisconnectAck from StreamManager");
                        }
                        Ok(Some(Ok(resp))) => {
                            warn!("unexpected response to Disconnect: {:?}", resp.opcode());
                        }
                        Ok(Some(Err(e))) => {
                            warn!("error reading DisconnectAck: {e}");
                        }
                        Ok(None) => {
                            warn!("StreamManager closed connection before DisconnectAck");
                        }
                        Err(_) => {
                            warn!("timed out waiting for DisconnectAck");
                        }
                    }
                    return Ok(true);
                }
            }

            // Snapshot metrics from the store (lock-free: uses atomic swap).
            let (appends, bytes_written, active_count) = store.snapshot_metrics();

            let elapsed_secs = (heartbeat_interval_ms as f64) / 1000.0;
            let appends_per_sec = if elapsed_secs > 0.0 {
                (appends as f64 / elapsed_secs) as u32
            } else {
                0
            };
            let bytes_per_sec = if elapsed_secs > 0.0 {
                (bytes_written as f64 / elapsed_secs) as u64
            } else {
                0
            };

            let (avail_mem, total_mem) = ExtentNode::get_memory_info();

            let metrics = NodeMetrics {
                available_memory_bytes: avail_mem,
                total_memory_bytes: total_mem,
                appends_per_sec,
                active_extent_count: active_count,
                bytes_written_per_sec: bytes_per_sec,
            };

            let hb_frame = Frame::new(
                VariableHeader::Heartbeat {
                    request_id,
                    node_id: node_id.to_string(),
                    metrics,
                },
                None,
            );
            request_id = request_id.wrapping_add(1);

            tokio::time::timeout(rpc_request_timeout, framed.send(hb_frame))
                .await
                .map_err(|_| {
                    InternalSnafu {
                        message: "timeout sending Heartbeat",
                    }
                    .build()
                })??;

            match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
                Ok(Some(Ok(resp)))
                    if matches!(resp.variable_header, VariableHeader::HeartbeatAck { .. }) =>
                {
                    // Heartbeat acknowledged.
                }
                Ok(Some(Ok(resp))) => {
                    warn!("unexpected heartbeat response: {:?}", resp.variable_header);
                }
                Ok(Some(Err(e))) => return Err(e),
                Ok(None) => {
                    return Err(InternalSnafu {
                        message: "StreamManager connection closed",
                    }
                    .build());
                }
                Err(_) => {
                    return Err(InternalSnafu {
                        message: "timeout waiting for Heartbeat response",
                    }
                    .build());
                }
            }
        }
    }

    // ── Update connection ───────────────────────────────────────────────

    /// Reconnection loop for the extent update connection.
    ///
    /// Maintains a bounded retry buffer (`pending_retry`) across reconnects so
    /// critical `Flushed` and `Sealed` notifications are never silently dropped
    /// when a socket write fails or SM fails over (Finding 14).
    #[allow(clippy::too_many_arguments)]
    async fn update_loop(
        store: Arc<ExtentNodeStore>,
        registration: NodeRegistration,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        shutting_down: Arc<AtomicBool>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
        mut update_rx: mpsc::Receiver<ExtentUpdate>,
        mut barrier_rx: mpsc::Receiver<oneshot::Sender<()>>,
    ) {
        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }
        let mut addr_index: usize = 0;
        let mut pending_retry: std::collections::VecDeque<ExtentUpdate> =
            std::collections::VecDeque::new();
        let mut pending_barrier: Option<oneshot::Sender<()>> = None;
        let mut next_request_id: u32 = 1;
        loop {
            let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
            match Self::update_session(
                &store,
                &registration,
                addr,
                heartbeat_interval_ms,
                &mut shutdown_rx,
                &shutting_down,
                rpc_connect_timeout,
                rpc_request_timeout,
                &mut update_rx,
                &mut barrier_rx,
                &mut pending_retry,
                &mut pending_barrier,
                &mut next_request_id,
            )
            .await
            {
                Ok(()) => {
                    // Shutdown signal received.
                    return;
                }
                Err(e) => {
                    warn!("StreamManager update connection to {addr} failed: {e}");
                }
            }
            addr_index += 1;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                _ = &mut shutdown_rx => {
                    info!("update loop received shutdown signal during reconnect wait");
                    return;
                }
            }
        }
    }

    /// Single update session: Connect, replay any pending retries, drain extent updates
    /// awaiting real `UpdateExtentAck` responses, and send periodic progress updates.
    /// Returns `Err` on RPC/transport failure so `update_loop` reconnects / fails over
    /// and retries queued durable notifications.
    #[allow(clippy::too_many_arguments)]
    async fn update_session(
        store: &Arc<ExtentNodeStore>,
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        shutdown_rx: &mut oneshot::Receiver<()>,
        shutting_down: &AtomicBool,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
        update_rx: &mut mpsc::Receiver<ExtentUpdate>,
        barrier_rx: &mut mpsc::Receiver<oneshot::Sender<()>>,
        pending_retry: &mut std::collections::VecDeque<ExtentUpdate>,
        pending_barrier: &mut Option<oneshot::Sender<()>>,
        next_request_id: &mut u32,
    ) -> Result<(), StorageError> {
        const MAX_PENDING_RETRY: usize = 4096;

        let mut framed = if shutting_down.load(Ordering::Acquire) {
            // Node already sent Disconnect (`CARBON-004`): open a plain RPC socket
            // without sending `Connect` so SM never flips `node.state` back to Alive.
            Self::connect_framed_only(stream_manager_addr, rpc_connect_timeout).await?
        } else {
            Self::connect_and_handshake(
                registration,
                stream_manager_addr,
                heartbeat_interval_ms,
                rpc_connect_timeout,
                rpc_request_timeout,
            )
            .await?
        };
        info!("update connection established to StreamManager at {stream_manager_addr}");

        // Replay any critical updates that failed on the previous connection.
        while let Some(update) = pending_retry.pop_front() {
            if let Err(e) = Self::send_extent_update(
                store,
                &mut framed,
                next_request_id,
                &update,
                rpc_request_timeout,
            )
            .await
            {
                pending_retry.push_front(update);
                return Err(e);
            }
        }
        if let Some(reply_tx) = pending_barrier.take() {
            while let Ok(update) = update_rx.try_recv() {
                if matches!(update, ExtentUpdate::Progress { .. }) {
                    continue;
                }
                if let Err(e) = Self::send_extent_update(
                    store,
                    &mut framed,
                    next_request_id,
                    &update,
                    rpc_request_timeout,
                )
                .await
                {
                    if pending_retry.len() < MAX_PENDING_RETRY {
                        pending_retry.push_back(update);
                    }
                    *pending_barrier = Some(reply_tx);
                    return Err(e);
                }
            }
            let _ = reply_tx.send(());
        }

        loop {
            tokio::select! {
                Some(update) = update_rx.recv() => {
                    if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                        if !matches!(update, ExtentUpdate::Progress { .. }) && pending_retry.len() < MAX_PENDING_RETRY {
                            pending_retry.push_back(update);
                        }
                        return Err(e);
                    }
                    // Drain any additional queued updates to batch them.
                    while let Ok(update) = update_rx.try_recv() {
                        if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                            if !matches!(update, ExtentUpdate::Progress { .. }) && pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            return Err(e);
                        }
                    }
                }
                Some(reply_tx) = barrier_rx.recv() => {
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        if let Err(e) = Self::send_extent_update(store, &mut framed, next_request_id, &update, rpc_request_timeout).await {
                            if pending_retry.len() < MAX_PENDING_RETRY {
                                pending_retry.push_back(update);
                            }
                            *pending_barrier = Some(reply_tx);
                            return Err(e);
                        }
                    }
                    let _ = reply_tx.send(());
                }
                _ = &mut *shutdown_rx => {
                    info!("update connection received shutdown signal; draining pending extent updates");
                    let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                    while let Ok(update) = update_rx.try_recv() {
                        if matches!(update, ExtentUpdate::Progress { .. }) {
                            continue;
                        }
                        let remaining =
                            drain_deadline.saturating_duration_since(tokio::time::Instant::now());
                        if remaining.is_zero() {
                            warn!("timed out draining pending extent updates on shutdown");
                            break;
                        }
                        if let Err(e) = Self::send_extent_update(
                            store,
                            &mut framed,
                            next_request_id,
                            &update,
                            remaining.min(rpc_request_timeout),
                        )
                        .await
                        {
                            warn!("failed to deliver pending extent update during shutdown: {e}");
                            break;
                        }
                    }
                    return Ok(());
                }
            }
        }
    }

    // ── Progress connection (delta-batched, isolated from lifecycle RPCs) ─

    /// Dedicated background task that periodically reports **only changed**
    /// Primary quorum-committed offsets in batched `UpdateExtentProgressBatch`
    /// frames (`CARBON-006`).
    ///
    /// Lazily opens its own SM connection only when at least one stream's
    /// offset has advanced, so idle/Secondary nodes open zero extra sockets
    /// and progress errors/stalls never affect `update_loop` or `heartbeat_loop`.
    async fn progress_loop(
        store: Arc<ExtentNodeStore>,
        stream_manager_addrs: Vec<String>,
        heartbeat_interval_ms: u32,
        mut shutdown_rx: oneshot::Receiver<()>,
        shutting_down: Arc<AtomicBool>,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) {
        const PROGRESS_RPC_BATCH_SIZE: usize = 512;

        if stream_manager_addrs.is_empty() {
            let _ = shutdown_rx.await;
            return;
        }

        let interval_duration = Duration::from_millis((heartbeat_interval_ms as u64).max(1));
        let mut ticker = tokio::time::interval(interval_duration);
        ticker.tick().await; // consume first immediate tick

        let mut framed: Option<Framed<TcpStream, FrameCodec>> = None;
        let mut addr_index: usize = 0;
        let mut next_request_id: u32 = 1;
        let mut last_reported: HashMap<StreamId, (Epoch, ExtentId, u64), IdentityBuildHasher> =
            HashMap::with_hasher(IdentityBuildHasher);

        loop {
            tokio::select! {
                _ = &mut shutdown_rx => return,
                _ = ticker.tick() => {}
            }
            if shutting_down.load(Ordering::Acquire) {
                return;
            }

            let snapshot = store.snapshot_active_extents();
            if last_reported.len() > snapshot.len().saturating_mul(2).max(64) {
                last_reported.retain(|sid, _| store.streams.pin().contains_key(sid));
            }

            let mut changed: Vec<ExtentProgressEntry> = Vec::new();
            for (stream_id, extent_id, current_offset, epoch) in snapshot {
                if last_reported.get(&stream_id) == Some(&(epoch, extent_id, current_offset)) {
                    continue;
                }
                changed.push(ExtentProgressEntry {
                    stream_id,
                    epoch,
                    extent_id,
                    current_offset: Offset(current_offset),
                });
            }

            if changed.is_empty() {
                continue;
            }

            if framed.is_none() {
                let addr = &stream_manager_addrs[addr_index % stream_manager_addrs.len()];
                match Self::connect_framed_only(addr, rpc_connect_timeout).await {
                    Ok(conn) => framed = Some(conn),
                    Err(e) => {
                        warn!("progress connection to StreamManager {addr} failed: {e}");
                        addr_index = addr_index.wrapping_add(1);
                        continue;
                    }
                }
            }

            for chunk in changed.chunks(PROGRESS_RPC_BATCH_SIZE) {
                if shutting_down.load(Ordering::Acquire) {
                    return;
                }
                let req_id = next_request_id;
                next_request_id = next_request_id.wrapping_add(1);
                if next_request_id == 0 {
                    next_request_id = 1;
                }
                let frame = Frame::new(
                    VariableHeader::UpdateExtentProgressBatch {
                        request_id: req_id,
                        entries: chunk.to_vec(),
                    },
                    None,
                );

                let conn = framed.as_mut().expect("progress framed checked");
                let send_ok = tokio::time::timeout(rpc_request_timeout, conn.send(frame))
                    .await
                    .is_ok_and(|r| r.is_ok());
                if !send_ok {
                    warn!("failed/timed out sending UpdateExtentProgressBatch");
                    framed = None;
                    addr_index = addr_index.wrapping_add(1);
                    break;
                }

                match tokio::time::timeout(rpc_request_timeout, conn.next()).await {
                    Ok(Some(Ok(resp)))
                        if matches!(
                            resp.variable_header,
                            VariableHeader::UpdateExtentAck { request_id, .. } if request_id == req_id
                        ) =>
                    {
                        for entry in chunk {
                            last_reported.insert(
                                entry.stream_id,
                                (entry.epoch, entry.extent_id, entry.current_offset.0),
                            );
                        }
                    }
                    Ok(Some(Ok(resp))) => {
                        warn!(
                            "StreamManager rejected UpdateExtentProgressBatch: {:?}",
                            resp.error_message()
                        );
                        framed = None;
                        addr_index = addr_index.wrapping_add(1);
                        break;
                    }
                    _ => {
                        warn!("failed/timed out reading UpdateExtentProgressBatch ACK");
                        framed = None;
                        addr_index = addr_index.wrapping_add(1);
                        break;
                    }
                }
            }
        }
    }

    // ── Shared helpers ──────────────────────────────────────────────────

    /// Open a TCP connection to StreamManager with `TCP_NODELAY` (no `Connect` frame).
    async fn connect_framed_only(
        stream_manager_addr: &str,
        rpc_connect_timeout: Duration,
    ) -> Result<Framed<TcpStream, FrameCodec>, StorageError> {
        let stream =
            tokio::time::timeout(rpc_connect_timeout, TcpStream::connect(stream_manager_addr))
                .await
                .map_err(|_| {
                    InternalSnafu {
                        message: format!("connect timeout to {stream_manager_addr}"),
                    }
                    .build()
                })??;
        stream.set_nodelay(true).map_err(|e| {
            InternalSnafu {
                message: format!("set TCP_NODELAY: {e}"),
            }
            .build()
        })?;
        Ok(Framed::new(stream, FrameCodec))
    }

    /// TCP connect + Connect handshake. Shared by both connections.
    async fn connect_and_handshake(
        registration: &NodeRegistration,
        stream_manager_addr: &str,
        heartbeat_interval_ms: u32,
        rpc_connect_timeout: Duration,
        rpc_request_timeout: Duration,
    ) -> Result<Framed<TcpStream, FrameCodec>, StorageError> {
        let mut framed =
            Self::connect_framed_only(stream_manager_addr, rpc_connect_timeout).await?;

        // Send Connect with node identity and AZ / placement-group topology in FlatBuffers metadata.
        let connect_frame = Frame::new(
            VariableHeader::Connect {
                request_id: 0,
                node_id: registration.node_id.clone(),
                addr: registration.advertise_addr.clone(),
                heartbeat_interval_ms,
                availability_zone: registration.availability_zone.clone(),
                placement_group: registration.placement_group.clone(),
                incarnation_id: registration.incarnation_id,
            },
            None,
        );
        tokio::time::timeout(rpc_request_timeout, framed.send(connect_frame))
            .await
            .map_err(|_| {
                InternalSnafu {
                    message: "timeout sending Connect frame",
                }
                .build()
            })??;

        match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
            Ok(Some(Ok(resp))) if resp.opcode() == Opcode::Connect => {
                info!("registered with StreamManager at {stream_manager_addr}");
            }
            Ok(Some(Ok(resp))) => {
                error!("unexpected Connect response: {:?}", resp.opcode());
                return Err(InternalSnafu {
                    message: "unexpected Connect response",
                }
                .build());
            }
            Ok(Some(Err(e))) => return Err(e),
            Ok(None) => {
                return Err(InternalSnafu {
                    message: "StreamManager connection closed after Connect",
                }
                .build());
            }
            Err(_) => {
                return Err(InternalSnafu {
                    message: "timeout waiting for ConnectAck from StreamManager",
                }
                .build());
            }
        }

        Ok(framed)
    }

    /// Send a single `UPDATE_EXTENT` request frame on an SM connection and await
    /// `UpdateExtentAck` / `UpdateExtentError`.
    ///
    /// Returns an error on timeout, transport failure, or retryable SM error so
    /// the caller reconnects / fails over and retries durable notifications.
    /// When `UpdateExtentSealed` is acknowledged, marks `FLAG_SM_SEAL_ACKED` and
    /// enqueues the extent's S3 flush iff `epoch_active == true`.
    async fn send_extent_update(
        store: &Arc<ExtentNodeStore>,
        framed: &mut Framed<TcpStream, FrameCodec>,
        next_request_id: &mut u32,
        update: &ExtentUpdate,
        rpc_request_timeout: Duration,
    ) -> Result<(), StorageError> {
        let req_id = *next_request_id;
        *next_request_id = next_request_id.wrapping_add(1);
        if *next_request_id == 0 {
            *next_request_id = 1;
        }

        let (frame, desc) = match update {
            ExtentUpdate::Sealed {
                stream_id,
                sealed_extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                new_extent_id,
                new_extent_capacity,
                epoch,
                producer_state,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentSealed {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        sealed_extent_id: *sealed_extent_id,
                        start_offset: Offset(*start_offset),
                        end_offset: Offset(*end_offset),
                        new_extent_id: *new_extent_id,
                        new_extent_capacity: *new_extent_capacity,
                        first_timestamp_ms: *first_timestamp_ms,
                        max_timestamp_ms: *max_timestamp_ms,
                        producer_state: producer_state.clone(),
                    },
                    None,
                ),
                format!("UpdateExtentSealed stream={stream_id} extent={sealed_extent_id}"),
            ),
            ExtentUpdate::Progress {
                stream_id,
                extent_id,
                current_offset,
                epoch,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentProgress {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        extent_id: *extent_id,
                        current_offset: Offset(*current_offset),
                    },
                    None,
                ),
                format!("UpdateExtentProgress stream={stream_id}"),
            ),
            ExtentUpdate::Flushed {
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
                s3_key,
                first_timestamp_ms,
                max_timestamp_ms,
            } => (
                Frame::new(
                    VariableHeader::UpdateExtentFlushed {
                        request_id: req_id,
                        stream_id: *stream_id,
                        epoch: *epoch,
                        extent_id: *extent_id,
                        start_offset: Offset(*start_offset),
                        end_offset: Offset(*end_offset),
                        s3_key: (!s3_key.is_empty()).then(|| s3_key.clone()),
                        first_timestamp_ms: *first_timestamp_ms,
                        max_timestamp_ms: *max_timestamp_ms,
                    },
                    None,
                ),
                format!("UpdateExtentFlushed stream={stream_id} extent={extent_id}"),
            ),
        };
        match tokio::time::timeout(rpc_request_timeout, framed.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                warn!("failed to send {desc}: {e}");
                return Err(e);
            }
            Err(_) => {
                warn!("timeout sending {desc}");
                return Err(InternalSnafu {
                    message: format!("timeout sending {desc}"),
                }
                .build());
            }
        }

        match tokio::time::timeout(rpc_request_timeout, framed.next()).await {
            Ok(Some(Ok(resp))) => match resp.variable_header {
                VariableHeader::UpdateExtentAck {
                    request_id,
                    epoch_active,
                    ..
                } if request_id == req_id => {
                    if let ExtentUpdate::Sealed {
                        stream_id,
                        sealed_extent_id,
                        start_offset,
                        end_offset,
                        epoch,
                        ..
                    } = update
                    {
                        store.mark_extent_sm_seal_acked(*stream_id, *sealed_extent_id);
                        if epoch_active {
                            store.enqueue_acked_flush(
                                *stream_id,
                                *sealed_extent_id,
                                *start_offset,
                                *end_offset,
                                *epoch,
                            );
                        }
                    }
                    Ok(())
                }
                VariableHeader::UpdateExtentError {
                    request_id,
                    error_code,
                    ..
                } if request_id == req_id => {
                    let msg = resp.error_message().to_string();
                    if matches!(error_code, ErrorCode::UnknownStream | ErrorCode::EpochStale) {
                        warn!("SM rejected {desc} permanently ({error_code:?}): {msg}");
                        Ok(())
                    } else {
                        warn!("SM returned retryable error for {desc} ({error_code:?}): {msg}");
                        Err(InternalSnafu {
                            message: format!("SM error for {desc}: {msg}"),
                        }
                        .build())
                    }
                }
                other => {
                    warn!("unexpected response for {desc}: {:?}", other.opcode());
                    Err(InternalSnafu {
                        message: format!("unexpected response for {desc}: {:?}", other.opcode()),
                    }
                    .build())
                }
            },
            Ok(Some(Err(e))) => {
                warn!("error reading ACK for {desc}: {e}");
                Err(e)
            }
            Ok(None) => {
                warn!("SM connection closed waiting for ACK for {desc}");
                Err(InternalSnafu {
                    message: format!("SM connection closed waiting for ACK for {desc}"),
                }
                .build())
            }
            Err(_) => {
                warn!("timeout waiting for ACK for {desc}");
                Err(InternalSnafu {
                    message: format!("timeout waiting for ACK for {desc}"),
                }
                .build())
            }
        }
    }
}
