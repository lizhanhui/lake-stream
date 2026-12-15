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

/// Wraps [`StreamManagerStore`] to enforce Single-Leader execution with
/// transparent Follower-to-Leader RPC forwarding across both MySQL and Raft.
pub struct SmRequestRouter {
    sm_store: Arc<StreamManagerStore>,
    node_id: String,
    self_peer_addr: String,
    peer_client: PeerClientPool,
    request_timeout: Duration,
    lease_duration_secs: u32,
    is_mysql_leader: Arc<AtomicBool>,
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
        is_mysql_leader: Arc<AtomicBool>,
    ) -> Self {
        Self {
            sm_store,
            node_id,
            self_peer_addr,
            peer_client,
            request_timeout,
            lease_duration_secs,
            is_mysql_leader,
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

    /// Resolve the current MySQL leader's endpoint (with short TTL caching).
    /// Returns `Ok(None)` when this node should handle the frame locally.
    async fn resolve_mysql_forward_target(&self) -> Result<Option<String>, String> {
        if self.is_mysql_leader.load(Ordering::Acquire) {
            return Ok(None);
        }

        if let Some((ts, ep)) = self.cached_mysql_leader.read().clone()
            && ts.elapsed() < MYSQL_LEADER_CACHE_TTL
        {
            if ep.node_id == self.node_id
                || ep.peer_addr == self.self_peer_addr
                || ep.peer_addr.is_empty()
            {
                return Ok(None);
            }
            return Ok(Some(ep.peer_addr));
        }

        let store = self.sm_store.store();
        match store.get_leader_endpoint().await {
            Ok(Some(ep)) => {
                *self.cached_mysql_leader.write() = Some((Instant::now(), ep.clone()));
                if ep.node_id == self.node_id
                    || ep.peer_addr == self.self_peer_addr
                    || ep.peer_addr.is_empty()
                {
                    Ok(None)
                } else {
                    Ok(Some(ep.peer_addr))
                }
            }
            Ok(None) => {
                // Lease is currently vacant (e.g. startup or immediately after leader stop):
                // acquire immediately so requests don't wait for the next heartbeat tick.
                match store
                    .try_acquire_leadership_with_peer(
                        &self.node_id,
                        &self.self_peer_addr,
                        self.lease_duration_secs,
                    )
                    .await
                {
                    Ok(true) => {
                        self.is_mysql_leader.store(true, Ordering::Release);
                        self.sm_store.heartbeat_wake().notify_one();
                        Ok(None)
                    }
                    Ok(false) => match store.get_leader_endpoint().await {
                        Ok(Some(ep)) => {
                            *self.cached_mysql_leader.write() = Some((Instant::now(), ep.clone()));
                            if ep.node_id == self.node_id
                                || ep.peer_addr == self.self_peer_addr
                                || ep.peer_addr.is_empty()
                            {
                                Ok(None)
                            } else {
                                Ok(Some(ep.peer_addr))
                            }
                        }
                        Ok(None) => Err(
                            "MySQL leadership lease is contested/unavailable; retry request"
                                .to_string(),
                        ),
                        Err(e) => Err(format!("re-query MySQL leader endpoint: {e}")),
                    },
                    Err(e) => Err(format!("acquire MySQL leadership lease: {e}")),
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
            common::types::Opcode::IsolateNode | common::types::Opcode::DeleteStream => {
                Duration::from_secs(12)
            }
            _ => Duration::from_secs(2),
        };
        let timeout = self.request_timeout.max(min_timeout);

        for hop in 1..=MAX_FORWARD_HOPS {
            if target_peer_addr == self.self_peer_addr {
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
        } else if !self.is_mysql_leader.load(Ordering::Acquire) {
            match self.sm_store.store().get_leader_endpoint().await {
                Ok(Some(ep))
                    if ep.node_id != self.node_id
                        && !ep.peer_addr.is_empty()
                        && ep.peer_addr != self.self_peer_addr =>
                {
                    return Err(Ok(ep.peer_addr));
                }
                Ok(Some(ep)) if ep.node_id == self.node_id => {
                    self.is_mysql_leader.store(true, Ordering::Release);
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
