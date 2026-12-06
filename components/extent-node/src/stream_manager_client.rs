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

mod heartbeat;
mod updates;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::types::{Epoch, StreamId};
use futures_util::{SinkExt, StreamExt};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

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
}
