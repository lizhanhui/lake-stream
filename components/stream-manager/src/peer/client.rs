use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use common::errors::{InternalSnafu, NetworkSnafu, StorageError};
use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex as SyncMutex;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::codec::{
    encode_drain_safety_req, encode_forward_frame_req, encode_ping_req, encode_propose_cmd_req,
    encode_raft_rpc_req, encode_snapshot_chunk_req,
};
use crate::metadata::DrainSafetyStatus;
use crate::metadata::raft::fb::lake_stream::sm_raft as fb;
use crate::metadata::raft::types::RaftResponse;

/// Maximum length of a single internal peer RPC frame (64 MiB).
pub const MAX_PEER_FRAME_BYTES: usize = 64 * 1024 * 1024;

pub enum ForwardFrameOutcome {
    Frame(Bytes),
    LeaderHint(String),
    Error(String),
}

pub enum ProposeCmdOutcome {
    Response(RaftResponse),
    LeaderHint(String),
    Error(String),
}

pub enum DrainSafetyOutcome {
    Status(DrainSafetyStatus),
    LeaderHint(String),
    Error(String),
}

struct PeerConnInner {
    write_tx: mpsc::Sender<Bytes>,
    pending: SyncMutex<HashMap<u64, oneshot::Sender<Result<Bytes, StorageError>>>>,
    closed: AtomicBool,
    consecutive_timeouts: AtomicU32,
}

impl PeerConnInner {
    fn fail_all(&self, msg: &str) {
        self.closed.store(true, Ordering::Release);
        let mut map = self.pending.lock();
        for (_, tx) in map.drain() {
            let _ = tx.send(Err(NetworkSnafu {
                message: msg.to_string(),
            }
            .build()));
        }
    }
}

struct PeerConnection {
    inner: Arc<PeerConnInner>,
    reader_handle: tokio::task::JoinHandle<()>,
    writer_handle: tokio::task::JoinHandle<()>,
}

impl Drop for PeerConnection {
    fn drop(&mut self) {
        self.inner.fail_all("peer connection dropped");
        self.reader_handle.abort();
        self.writer_handle.abort();
    }
}

impl PeerConnection {
    async fn connect(addr: &str, connect_timeout: Duration) -> Result<Self, StorageError> {
        let stream = tokio::time::timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| {
                NetworkSnafu {
                    message: format!("peer connect timeout to {addr}"),
                }
                .build()
            })??;
        let _ = stream.set_nodelay(true);
        let (read_half, write_half) = stream.into_split();

        let mut dec = LengthDelimitedCodec::new();
        dec.set_max_frame_length(MAX_PEER_FRAME_BYTES);
        let mut enc = LengthDelimitedCodec::new();
        enc.set_max_frame_length(MAX_PEER_FRAME_BYTES);

        let mut framed_read = FramedRead::new(read_half, dec);
        let mut framed_write = FramedWrite::new(write_half, enc);

        let (write_tx, mut write_rx) = mpsc::channel::<Bytes>(1024);
        let inner = Arc::new(PeerConnInner {
            write_tx,
            pending: SyncMutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            consecutive_timeouts: AtomicU32::new(0),
        });

        let w_inner = Arc::clone(&inner);
        let writer_handle = tokio::spawn(async move {
            while let Some(msg) = write_rx.recv().await {
                if let Err(e) = framed_write.send(msg).await {
                    w_inner.fail_all(&format!("peer write error: {e}"));
                    return;
                }
            }
            w_inner.fail_all("peer writer closed");
        });

        let r_inner = Arc::clone(&inner);
        let reader_handle = tokio::spawn(async move {
            while let Some(item) = framed_read.next().await {
                match item {
                    Ok(buf) => {
                        r_inner.consecutive_timeouts.store(0, Ordering::Relaxed);
                        let bytes = buf.freeze();
                        let req_id = match flatbuffers::root::<fb::PeerEnvelope>(&bytes) {
                            Ok(env) => env.peer_req_id(),
                            Err(_) => continue,
                        };
                        if let Some(tx) = r_inner.pending.lock().remove(&req_id) {
                            let _ = tx.send(Ok(bytes));
                        }
                    }
                    Err(e) => {
                        r_inner.fail_all(&format!("peer read error: {e}"));
                        return;
                    }
                }
            }
            r_inner.fail_all("peer connection closed");
        });

        Ok(Self {
            inner,
            reader_handle,
            writer_handle,
        })
    }

    fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    fn should_evict(&self) -> bool {
        self.is_closed() || self.inner.consecutive_timeouts.load(Ordering::Relaxed) >= 3
    }

    async fn call(
        &self,
        peer_req_id: u64,
        payload: Bytes,
        timeout: Duration,
    ) -> Result<Bytes, StorageError> {
        if self.is_closed() {
            return NetworkSnafu {
                message: "peer connection closed",
            }
            .fail();
        }
        let (tx, rx) = oneshot::channel();
        {
            let mut map = self.inner.pending.lock();
            if self.is_closed() {
                return NetworkSnafu {
                    message: "peer connection closed",
                }
                .fail();
            }
            map.insert(peer_req_id, tx);
        }

        if self.inner.write_tx.send(payload).await.is_err() {
            self.inner.pending.lock().remove(&peer_req_id);
            return NetworkSnafu {
                message: "peer write channel closed",
            }
            .fail();
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => NetworkSnafu {
                message: "peer response channel closed",
            }
            .fail(),
            Err(_) => {
                self.inner.pending.lock().remove(&peer_req_id);
                self.inner
                    .consecutive_timeouts
                    .fetch_add(1, Ordering::Relaxed);
                NetworkSnafu {
                    message: "peer RPC timeout",
                }
                .fail()
            }
        }
    }
}

/// Pooled multiplexed TCP client for internal SM-to-SM RPCs (`raft_port`).
///
/// Connections are partitioned by `(lane, peer_addr)` so Raft heartbeats,
/// replication/forwarding, and snapshot streaming never head-of-line block
/// each other.
type PeerConnMap = HashMap<(&'static str, String), Arc<PeerConnection>>;

#[derive(Clone)]
pub struct PeerClientPool {
    conns: Arc<tokio::sync::Mutex<PeerConnMap>>,
    next_req_id: Arc<AtomicU64>,
    connect_timeout: Duration,
}

impl PeerClientPool {
    pub fn new(connect_timeout: Duration) -> Self {
        Self {
            conns: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            next_req_id: Arc::new(AtomicU64::new(1)),
            connect_timeout,
        }
    }

    fn alloc_id(&self) -> u64 {
        self.next_req_id.fetch_add(1, Ordering::Relaxed)
    }

    async fn get_conn(
        &self,
        lane: &'static str,
        addr: &str,
    ) -> Result<Arc<PeerConnection>, StorageError> {
        let key = (lane, addr.to_string());
        {
            let mut map = self.conns.lock().await;
            if let Some(existing) = map.get(&key) {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                map.remove(&key);
            }
        }
        let fresh = Arc::new(PeerConnection::connect(addr, self.connect_timeout).await?);
        let mut map = self.conns.lock().await;
        match map.get(&key) {
            Some(existing) if !existing.is_closed() => Ok(Arc::clone(existing)),
            _ => {
                map.insert(key, Arc::clone(&fresh));
                Ok(fresh)
            }
        }
    }

    async fn evict(&self, lane: &'static str, addr: &str, failed: &Arc<PeerConnection>) {
        let key = (lane, addr.to_string());
        let mut map = self.conns.lock().await;
        if map.get(&key).is_some_and(|c| Arc::ptr_eq(c, failed)) {
            map.remove(&key);
        }
    }

    async fn call_lane(
        &self,
        lane: &'static str,
        addr: &str,
        make_payload: impl Fn(u64) -> Bytes,
        timeout: Duration,
    ) -> Result<Bytes, StorageError> {
        let conn = self.get_conn(lane, addr).await?;
        let req_id = self.alloc_id();
        match conn.call(req_id, make_payload(req_id), timeout).await {
            Ok(resp) => Ok(resp),
            Err(e) => {
                if conn.should_evict() {
                    self.evict(lane, addr, &conn).await;
                }
                Err(e)
            }
        }
    }

    pub async fn forward_frame(
        &self,
        peer_addr: &str,
        hop_count: u8,
        raw_frame: &[u8],
        timeout: Duration,
    ) -> Result<ForwardFrameOutcome, StorageError> {
        let resp_bytes = self
            .call_lane(
                "forward",
                peer_addr,
                |id| encode_forward_frame_req(id, hop_count, raw_frame),
                timeout,
            )
            .await?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes).map_err(|e| {
            InternalSnafu {
                message: format!("decode ForwardFrameResp envelope: {e}"),
            }
            .build()
        })?;
        let resp = env.msg_as_forward_frame_resp().ok_or_else(|| {
            InternalSnafu {
                message: "unexpected PeerMsg variant for ForwardFrameReq",
            }
            .build()
        })?;
        if let Some(frame) = resp.raw_frame()
            && !frame.bytes().is_empty()
        {
            return Ok(ForwardFrameOutcome::Frame(Bytes::copy_from_slice(
                frame.bytes(),
            )));
        }
        if resp.has_leader_hint()
            && let Some(hint) = resp.leader_peer_addr()
            && !hint.is_empty()
        {
            return Ok(ForwardFrameOutcome::LeaderHint(hint.to_string()));
        }
        Ok(ForwardFrameOutcome::Error(
            resp.error_msg()
                .unwrap_or("forwarded frame failed on leader")
                .to_string(),
        ))
    }

    pub async fn propose_cmd(
        &self,
        peer_addr: &str,
        hop_count: u8,
        stamped_cmd: &[u8],
        timeout: Duration,
    ) -> Result<ProposeCmdOutcome, StorageError> {
        let resp_bytes = self
            .call_lane(
                "forward",
                peer_addr,
                |id| encode_propose_cmd_req(id, hop_count, stamped_cmd),
                timeout,
            )
            .await?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes).map_err(|e| {
            InternalSnafu {
                message: format!("decode ProposeCmdResp envelope: {e}"),
            }
            .build()
        })?;
        let resp = env.msg_as_propose_cmd_resp().ok_or_else(|| {
            InternalSnafu {
                message: "unexpected PeerMsg variant for ProposeCmdReq",
            }
            .build()
        })?;
        if resp.ok() {
            let json = resp.response_json().map(|v| v.bytes()).unwrap_or_default();
            let decoded: RaftResponse = serde_json::from_slice(json).map_err(|e| {
                InternalSnafu {
                    message: format!("decode ProposeCmdResp JSON: {e}"),
                }
                .build()
            })?;
            return Ok(ProposeCmdOutcome::Response(decoded));
        }
        if resp.has_leader_hint()
            && let Some(hint) = resp.leader_peer_addr()
            && !hint.is_empty()
        {
            return Ok(ProposeCmdOutcome::LeaderHint(hint.to_string()));
        }
        Ok(ProposeCmdOutcome::Error(
            resp.error_msg()
                .unwrap_or("forwarded propose failed")
                .to_string(),
        ))
    }

    pub async fn query_drain_safety(
        &self,
        peer_addr: &str,
        exclude_node_id: Option<&str>,
        timeout: Duration,
    ) -> Result<DrainSafetyOutcome, StorageError> {
        let resp_bytes = self
            .call_lane(
                "forward",
                peer_addr,
                |id| encode_drain_safety_req(id, exclude_node_id),
                timeout,
            )
            .await?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes).map_err(|e| {
            InternalSnafu {
                message: format!("decode DrainSafetyResp envelope: {e}"),
            }
            .build()
        })?;
        let resp = env.msg_as_drain_safety_resp().ok_or_else(|| {
            InternalSnafu {
                message: "unexpected PeerMsg variant for DrainSafetyReq",
            }
            .build()
        })?;
        if resp.ok() {
            return Ok(DrainSafetyOutcome::Status(DrainSafetyStatus {
                at_risk_sealed_s3_extents: resp.at_risk_sealed(),
                under_replicated_active_s3_extents: resp.under_replicated_active(),
            }));
        }
        if resp.has_leader_hint()
            && let Some(hint) = resp.leader_peer_addr()
            && !hint.is_empty()
        {
            return Ok(DrainSafetyOutcome::LeaderHint(hint.to_string()));
        }
        Ok(DrainSafetyOutcome::Error(
            resp.error_msg()
                .unwrap_or("forwarded drain-safety failed")
                .to_string(),
        ))
    }

    pub async fn send_raft_rpc(
        &self,
        lane: &'static str,
        peer_addr: &str,
        kind: u8,
        payload_json: &[u8],
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        let resp_bytes = self
            .call_lane(
                lane,
                peer_addr,
                |id| encode_raft_rpc_req(id, kind, payload_json),
                timeout,
            )
            .await
            .map_err(|e| e.to_string())?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes)
            .map_err(|e| format!("decode RaftRpcResp: {e}"))?;
        let resp = env
            .msg_as_raft_rpc_resp()
            .ok_or_else(|| "unexpected PeerMsg variant for RaftRpcReq".to_string())?;
        if resp.ok() {
            Ok(resp
                .payload_json()
                .map(|v| v.bytes().to_vec())
                .unwrap_or_default())
        } else {
            Err(resp
                .error_msg()
                .unwrap_or("remote raft rpc error")
                .to_string())
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_snapshot_chunk(
        &self,
        peer_addr: &str,
        transfer_id: u64,
        vote_json: &[u8],
        meta_json: &[u8],
        offset: u64,
        data: &[u8],
        done: bool,
        total_bytes: u64,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        let resp_bytes = self
            .call_lane(
                "snapshot",
                peer_addr,
                |id| {
                    encode_snapshot_chunk_req(
                        id,
                        transfer_id,
                        vote_json,
                        meta_json,
                        offset,
                        data,
                        done,
                        total_bytes,
                    )
                },
                timeout,
            )
            .await
            .map_err(|e| e.to_string())?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes)
            .map_err(|e| format!("decode SnapshotChunkResp: {e}"))?;
        let resp = env
            .msg_as_snapshot_chunk_resp()
            .ok_or_else(|| "unexpected PeerMsg variant for SnapshotChunkReq".to_string())?;
        if resp.ok() {
            Ok(resp
                .payload_json()
                .map(|v| v.bytes().to_vec())
                .unwrap_or_default())
        } else {
            Err(resp
                .error_msg()
                .unwrap_or("remote snapshot chunk error")
                .to_string())
        }
    }

    pub async fn ping_leader(
        &self,
        peer_addr: &str,
        timeout: Duration,
    ) -> Result<(), StorageError> {
        let resp_bytes = self
            .call_lane("forward", peer_addr, encode_ping_req, timeout)
            .await?;
        let env = flatbuffers::root::<fb::PeerEnvelope>(&resp_bytes).map_err(|e| {
            InternalSnafu {
                message: format!("decode PingResp envelope: {e}"),
            }
            .build()
        })?;
        let resp = env.msg_as_ping_resp().ok_or_else(|| {
            InternalSnafu {
                message: "unexpected PeerMsg variant for PingReq",
            }
            .build()
        })?;
        if resp.ok() {
            Ok(())
        } else {
            InternalSnafu {
                message: resp
                    .error_msg()
                    .unwrap_or("remote Raft leader readiness check failed"),
            }
            .fail()
        }
    }
}
