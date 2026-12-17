//! Unified Single-Leader request router for `StreamManager` (both MySQL and Raft backends).
//!
//! Every `StreamManager` node accepts client and `ExtentNode` TCP connections.
//! The active Leader executes requests locally via [`StreamManagerStore`];
//! Follower SMs transparently proxy encoded RPC frames over `raft_port` to the
//! Leader via [`PeerClientPool::forward_frame`], preserving each caller's
//! `request_id` verbatim.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use common::types::{ErrorCode, ExtentId};
use log::warn;
use parking_lot::RwLock;
use rpc::codec::FrameCodec;
use rpc::frame::Frame;
use server::handler::RequestHandler;
use tokio_util::codec::{Decoder, Encoder};

use crate::metadata::LeaderEndpoint;
use crate::metadata::raft::RaftMetadataBackend;
use crate::peer::client::{ForwardFrameOutcome, PeerClientPool};
use crate::peer::server::PeerRpcHandler;
use crate::store::StreamManagerStore;

const MYSQL_LEADER_CACHE_TTL: Duration = Duration::from_millis(250);
const MAX_FORWARD_HOPS: u8 = 2;

/// Tracks this StreamManager's local leadership state with a conservative
/// monotonic deadline for MySQL leases so local execution stops strictly
/// before MySQL's server-side `lease_until` allows another SM to take over.
#[derive(Default)]
pub struct LeaderLeaseState {
    is_leader: AtomicBool,
    mysql_lease_until: RwLock<Option<Instant>>,
}

impl LeaderLeaseState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_leader(&self) -> bool {
        self.is_leader.load(Ordering::Acquire)
    }

    /// Returns `true` iff this node currently holds an unexpired MySQL lease
    /// within its conservative monotonic safety margin.
    pub fn has_valid_mysql_lease(&self) -> bool {
        self.is_leader.load(Ordering::Acquire)
            && self
                .mysql_lease_until
                .read()
                .is_some_and(|until| Instant::now() < until)
    }

    /// Record a freshly acquired or renewed MySQL lease whose SQL statement
    /// started at `attempt_started`. Subtracts a safety margin (`20%` clamped
    /// to `[200ms, 1000ms]`) so local execution stops strictly before MySQL's
    /// `lease_until < NOW(3)` permits a standby SM to acquire leadership.
    pub fn mark_mysql_lease_acquired(&self, attempt_started: Instant, lease_duration_secs: u32) {
        let lease_ms = (lease_duration_secs as u64).saturating_mul(1000);
        let margin_ms = (lease_ms / 5).clamp(200, 1000).min(lease_ms);
        let safe_until =
            attempt_started + Duration::from_millis(lease_ms.saturating_sub(margin_ms));
        *self.mysql_lease_until.write() = Some(safe_until);
        self.is_leader.store(true, Ordering::Release);
    }

    pub fn mark_raft_leader(&self, leader: bool) {
        *self.mysql_lease_until.write() = None;
        self.is_leader.store(leader, Ordering::Release);
    }

    pub fn clear(&self) {
        *self.mysql_lease_until.write() = None;
        self.is_leader.store(false, Ordering::Release);
    }
}

/// Wraps [`StreamManagerStore`] to enforce Single-Leader execution with
/// transparent Follower-to-Leader RPC forwarding across both MySQL and Raft.
pub struct SmRequestRouter {
    sm_store: Arc<StreamManagerStore>,
    node_id: String,
    self_peer_addr: String,
    peer_client: PeerClientPool,
    request_timeout: Duration,
    lease_duration_secs: u32,
    leader_lease: Arc<LeaderLeaseState>,
    cached_mysql_leader: RwLock<Option<(Instant, LeaderEndpoint)>>,
}

impl SmRequestRouter {
    pub fn new(
        sm_store: Arc<StreamManagerStore>,
        node_id: String,
        self_peer_addr: String,
        peer_client: PeerClientPool,
        request_timeout: Duration,
        lease_duration_secs: u32,
        leader_lease: Arc<LeaderLeaseState>,
    ) -> Self {
        Self {
            sm_store,
            node_id,
            self_peer_addr,
            peer_client,
            request_timeout,
            lease_duration_secs,
            leader_lease,
            cached_mysql_leader: RwLock::new(None),
        }
    }

    fn encode_frame(frame: &Frame) -> Result<Bytes, String> {
        let mut buf = BytesMut::with_capacity(256);
        let mut codec = FrameCodec;
        codec
            .encode(frame.clone(), &mut buf)
            .map_err(|e| format!("encode frame for forwarding: {e}"))?;
        Ok(buf.freeze())
    }

    fn decode_frame(raw: Bytes) -> Result<Frame, String> {
        let mut buf = BytesMut::from(raw.as_ref());
        let mut codec = FrameCodec;
        codec
            .decode(&mut buf)
            .map_err(|e| format!("decode forwarded frame: {e}"))?
            .ok_or_else(|| "incomplete forwarded frame".to_string())
    }

    fn invalidate_mysql_leader_cache(&self) {
        *self.cached_mysql_leader.write() = None;
    }

    fn route_mysql_leader_endpoint(&self, ep: &LeaderEndpoint) -> Result<Option<String>, String> {
        if ep.node_id == self.node_id || ep.peer_addr == self.self_peer_addr {
            return Ok(None);
        }
        if ep.peer_addr.is_empty() {
            return Err(format!(
                "MySQL leader '{}' is missing internal peer_addr",
                ep.node_id
            ));
        }
        Ok(Some(ep.peer_addr.clone()))
    }

    /// Verify (or refresh via MySQL CAS) that this SM holds a valid local MySQL lease.
    async fn confirm_local_mysql_lease(&self) -> Result<bool, String> {
        if self.leader_lease.has_valid_mysql_lease() {
            return Ok(true);
        }
        let attempt_started = Instant::now();
        match self
            .sm_store
            .store()
            .try_acquire_leadership(
                &self.node_id,
                &self.self_peer_addr,
                self.lease_duration_secs,
            )
            .await
        {
            Ok(true) => {
                self.leader_lease
                    .mark_mysql_lease_acquired(attempt_started, self.lease_duration_secs);
                self.sm_store.controller_wake().notify_one();
                Ok(true)
            }
            Ok(false) => {
                self.leader_lease.clear();
                Ok(false)
            }
            Err(e) => {
                self.leader_lease.clear();
                Err(format!("verify MySQL leadership lease: {e}"))
            }
        }
    }

    /// Resolve the current MySQL leader's endpoint (with short TTL caching for
    /// remote leaders and strict local lease-deadline fencing for self).
    /// Returns `Ok(None)` iff this node holds a valid unexpired lease.
    async fn resolve_mysql_forward_target(&self) -> Result<Option<String>, String> {
        if self.leader_lease.has_valid_mysql_lease() {
            return Ok(None);
        }
        // Clear any expired local flag immediately so callers observe standby state.
        self.leader_lease.clear();

        if let Some((ts, ep)) = self.cached_mysql_leader.read().clone()
            && ts.elapsed() < MYSQL_LEADER_CACHE_TTL
            && ep.node_id != self.node_id
            && ep.peer_addr != self.self_peer_addr
        {
            return self.route_mysql_leader_endpoint(&ep);
        }

        let store = self.sm_store.store();
        match store.get_leader_endpoint().await {
            Ok(Some(ep)) => {
                *self.cached_mysql_leader.write() = Some((Instant::now(), ep.clone()));
                if ep.node_id == self.node_id || ep.peer_addr == self.self_peer_addr {
                    if self.confirm_local_mysql_lease().await? {
                        return Ok(None);
                    }
                    // Another SM acquired leadership concurrently.
                    if let Ok(Some(fresh)) = store.get_leader_endpoint().await {
                        *self.cached_mysql_leader.write() = Some((Instant::now(), fresh.clone()));
                        if fresh.node_id != self.node_id && fresh.peer_addr != self.self_peer_addr {
                            return self.route_mysql_leader_endpoint(&fresh);
                        }
                    }
                    return Err("MySQL leadership lease lost while verifying".to_string());
                }
                self.route_mysql_leader_endpoint(&ep)
            }
            Ok(None) => {
                // Lease is currently vacant (e.g. startup or immediately after leader stop):
                // acquire immediately so requests don't wait for the next heartbeat tick.
                if self.confirm_local_mysql_lease().await? {
                    return Ok(None);
                }
                match store.get_leader_endpoint().await {
                    Ok(Some(ep)) => {
                        *self.cached_mysql_leader.write() = Some((Instant::now(), ep.clone()));
                        if ep.node_id == self.node_id || ep.peer_addr == self.self_peer_addr {
                            if self.confirm_local_mysql_lease().await? {
                                return Ok(None);
                            }
                            return Err(
                                "MySQL leadership lease is contested/unavailable; retry request"
                                    .to_string(),
                            );
                        }
                        self.route_mysql_leader_endpoint(&ep)
                    }
                    Ok(None) => Err(
                        "MySQL leadership lease is contested/unavailable; retry request"
                            .to_string(),
                    ),
                    Err(e) => Err(format!("re-query MySQL leader endpoint: {e}")),
                }
            }
            Err(e) => Err(format!("lookup MySQL leader endpoint: {e}")),
        }
    }

    async fn forward_to_peer(
        &self,
        frame: &Frame,
        mut target_peer_addr: String,
    ) -> Result<Frame, String> {
        let raw_req = Self::encode_frame(frame)?;
        let min_timeout = match frame.opcode() {
            common::types::Opcode::RepairStream => Duration::from_secs(30),
            common::types::Opcode::DeleteStream => Duration::from_secs(12),
            common::types::Opcode::Connect => Duration::from_secs(5),
            _ => Duration::from_secs(2),
        };
        let timeout = self.request_timeout.max(min_timeout);

        for hop in 1..=MAX_FORWARD_HOPS {
            if target_peer_addr == self.self_peer_addr {
                // Never blindly execute locally on a self LeaderHint without verifying
                // active leadership (ReadIndex in Raft mode or valid lease in MySQL mode).
                if let Some(raft) = self.sm_store.store().raft_backend() {
                    raft.ensure_linearizable()
                        .await
                        .map_err(|e| format!("self LeaderHint rejected (not Raft leader): {e}"))?;
                } else if !self.confirm_local_mysql_lease().await? {
                    return Err("self LeaderHint rejected (not MySQL leader)".to_string());
                }
                return self
                    .sm_store
                    .handle_frame(frame.clone(), None)
                    .await
                    .ok_or_else(|| "leader returned empty response".to_string());
            }

            self.sm_store
                .metrics()
                .forwarded_requests_total
                .fetch_add(1, Ordering::Relaxed);

            match self
                .peer_client
                .forward_frame(&target_peer_addr, hop, &raw_req, timeout)
                .await
            {
                Ok(ForwardFrameOutcome::Frame(resp_bytes)) => {
                    return Self::decode_frame(resp_bytes);
                }
                Ok(ForwardFrameOutcome::LeaderHint(hint)) => {
                    self.invalidate_mysql_leader_cache();
                    target_peer_addr = hint;
                    continue;
                }
                Ok(ForwardFrameOutcome::Error(msg)) => {
                    self.invalidate_mysql_leader_cache();
                    return Err(msg);
                }
                Err(e) => {
                    self.invalidate_mysql_leader_cache();
                    if hop == 1
                        && let Some(raft) = self.sm_store.store().raft_backend()
                        && let Some(ep) = raft
                            .wait_for_leader(timeout.min(Duration::from_millis(1000)))
                            .await
                        && ep.peer_addr != target_peer_addr
                    {
                        target_peer_addr = ep.peer_addr;
                        continue;
                    }
                    return Err(format!("forward frame to leader {target_peer_addr}: {e}"));
                }
            }
        }
        Err("exceeded maximum leader forwarding hops".to_string())
    }
}

impl RequestHandler for SmRequestRouter {
    async fn handle_frame(
        &self,
        frame: Frame,
        response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
    ) -> Option<Frame> {
        // Raft mode: execute locally on Leader, forward on Follower.
        if let Some(raft) = self.sm_store.store().raft_backend() {
            if raft.is_local_leader() {
                return self.sm_store.handle_frame(frame, response_tx).await;
            }
            let wait = self.request_timeout.min(Duration::from_millis(1500));
            let Some(ep) = raft.wait_for_leader(wait).await else {
                warn!(
                    "Follower SM has no elected Raft leader for {:?}",
                    frame.opcode()
                );
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "StreamManager Raft cluster has no elected leader",
                    ExtentId(0),
                ));
            };
            if ep.peer_addr == self.self_peer_addr {
                return self.sm_store.handle_frame(frame, response_tx).await;
            }
            return match self.forward_to_peer(&frame, ep.peer_addr).await {
                Ok(resp) => Some(resp),
                Err(msg) => {
                    warn!("Follower SM forwarding {:?} failed: {msg}", frame.opcode());
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        &msg,
                        ExtentId(0),
                    ))
                }
            };
        }

        // MySQL mode: execute locally on lease Leader, forward on standby SM.
        match self.resolve_mysql_forward_target().await {
            Ok(None) => self.sm_store.handle_frame(frame, response_tx).await,
            Ok(Some(peer_addr)) => match self.forward_to_peer(&frame, peer_addr).await {
                Ok(resp) => Some(resp),
                Err(msg) => {
                    warn!(
                        "Standby SM forwarding {:?} to MySQL leader failed: {msg}",
                        frame.opcode()
                    );
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        &msg,
                        ExtentId(0),
                    ))
                }
            },
            Err(msg) => {
                warn!(
                    "Failed to resolve MySQL leader for {:?}: {msg}",
                    frame.opcode()
                );
                Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &msg,
                    ExtentId(0),
                ))
            }
        }
    }
}

impl PeerRpcHandler for SmRequestRouter {
    async fn handle_forward_frame(
        &self,
        hop_count: u8,
        raw_frame: Bytes,
    ) -> Result<Bytes, Result<String, String>> {
        if hop_count > MAX_FORWARD_HOPS {
            return Err(Err("forward hop limit exceeded".to_string()));
        }

        if let Some(raft) = self.sm_store.store().raft_backend() {
            if !raft.is_local_leader() {
                return match raft.current_leader_endpoint() {
                    Some(ep) if ep.peer_addr != self.self_peer_addr => Err(Ok(ep.peer_addr)),
                    _ => Err(Err("target SM is not Raft leader".to_string())),
                };
            }
        } else if !self.leader_lease.has_valid_mysql_lease() {
            self.leader_lease.clear();
            match self.sm_store.store().get_leader_endpoint().await {
                Ok(Some(ep))
                    if ep.node_id != self.node_id
                        && !ep.peer_addr.is_empty()
                        && ep.peer_addr != self.self_peer_addr =>
                {
                    return Err(Ok(ep.peer_addr));
                }
                Ok(Some(ep)) if ep.node_id == self.node_id => {
                    match self.confirm_local_mysql_lease().await {
                        Ok(true) => {}
                        Ok(false) => return Err(Err("target SM is not MySQL leader".to_string())),
                        Err(e) => return Err(Err(e)),
                    }
                }
                _ => {
                    return Err(Err("target SM is not MySQL leader".to_string()));
                }
            }
        }

        let frame = Self::decode_frame(raw_frame).map_err(Err)?;
        let resp = self
            .sm_store
            .handle_frame(frame, None)
            .await
            .ok_or_else(|| Err("handler produced no response".to_string()))?;
        Self::encode_frame(&resp).map_err(Err)
    }

    fn raft_backend(&self) -> Option<&Arc<RaftMetadataBackend>> {
        self.sm_store.store().raft_backend()
    }

    async fn handle_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<crate::metadata::DrainSafetyStatus, Result<String, String>> {
        if let Some(raft) = self.sm_store.store().raft_backend() {
            if !raft.is_local_leader() {
                return match raft.current_leader_endpoint() {
                    Some(ep) if ep.peer_addr != self.self_peer_addr => Err(Ok(ep.peer_addr)),
                    _ => Err(Err("target SM is not Raft leader".to_string())),
                };
            }
            return raft
                .get_cluster_drain_safety_local(exclude_node_id)
                .await
                .map_err(|e| Err(e.to_string()));
        }
        self.sm_store
            .store()
            .get_cluster_drain_safety(exclude_node_id)
            .await
            .map_err(|e| Err(e.to_string()))
    }
}
