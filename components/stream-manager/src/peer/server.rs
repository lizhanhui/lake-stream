use std::collections::{HashMap, HashSet};
use std::io::SeekFrom;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use log::{error, info, warn};
use openraft::Snapshot;
use openraft::raft::{
    AppendEntriesRequest, StreamAppendResult, TransferLeaderRequest, VoteRequest,
};
use openraft::type_config::alias::{SnapshotMetaOf, VoteOf};
use parking_lot::Mutex as SyncMutex;
use tokio::fs::{self, File};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, mpsc};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::client::MAX_PEER_FRAME_BYTES;
use super::codec::{
    RAFT_RPC_APPEND_ENTRIES, RAFT_RPC_PRE_VOTE, RAFT_RPC_TRANSFER_LEADER, RAFT_RPC_VOTE,
    encode_drain_safety_resp, encode_forward_frame_resp, encode_ping_resp, encode_propose_cmd_resp,
    encode_raft_rpc_resp, encode_snapshot_chunk_resp,
};
use crate::metadata::raft::RaftMetadataBackend;
use crate::metadata::raft::fb::lake_stream::sm_raft as fb;
use crate::metadata::raft::types::{RaftCommandData, SmRaft, SmRaftTypeConfig};

static NEXT_PEER_CONN_ID: AtomicU64 = AtomicU64::new(1);

/// Handler invoked by [`PeerServer`] for incoming SM-to-SM RPCs.
pub trait PeerRpcHandler: Send + Sync + 'static {
    fn handle_forward_frame(
        &self,
        hop_count: u8,
        raw_frame: Bytes,
    ) -> impl std::future::Future<Output = Result<Bytes, Result<String, String>>> + Send;

    fn raft_backend(&self) -> Option<&Arc<RaftMetadataBackend>>;

    fn handle_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> impl std::future::Future<
        Output = Result<crate::metadata::DrainSafetyStatus, Result<String, String>>,
    > + Send;
}

struct StagingFile {
    path: PathBuf,
    file: File,
    written: u64,
}

/// Per-connection staged snapshot tracker that cleans up any unfinished
/// `.snap.tmp` files and closes file descriptors on disconnect or abort.
struct ConnectionStaging {
    conn_id: u64,
    files: Mutex<HashMap<u64, StagingFile>>,
    active_paths: SyncMutex<HashSet<PathBuf>>,
}

impl ConnectionStaging {
    fn new(conn_id: u64) -> Self {
        Self {
            conn_id,
            files: Mutex::new(HashMap::new()),
            active_paths: SyncMutex::new(HashSet::new()),
        }
    }

    async fn cleanup_remaining(&self) {
        let leftover: Vec<StagingFile> = self.files.lock().await.drain().map(|(_, s)| s).collect();
        let mut tracked = Vec::new();
        {
            let mut active = self.active_paths.lock();
            for st in leftover {
                active.remove(&st.path);
                tracked.push(st.path);
                drop(st.file);
            }
            tracked.extend(active.drain());
        }
        for path in tracked {
            let _ = fs::remove_file(&path).await;
        }
    }
}

impl Drop for ConnectionStaging {
    fn drop(&mut self) {
        let paths: Vec<PathBuf> = self.active_paths.get_mut().drain().collect();
        if paths.is_empty() {
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn_blocking(move || {
                for p in paths {
                    let _ = std::fs::remove_file(p);
                }
            });
        } else {
            for p in paths {
                let _ = std::fs::remove_file(p);
            }
        }
    }
}

/// Internal TCP server listening on `raft_port` serving both Follower-to-Leader
/// frame forwarding and OpenRaft consensus RPCs.
pub struct PeerServer<H: PeerRpcHandler> {
    listener: TcpListener,
    handler: Arc<H>,
    snapshot_staging_dir: PathBuf,
    shutdown_rx: broadcast::Receiver<()>,
}

impl<H: PeerRpcHandler> PeerServer<H> {
    pub fn new(
        listener: TcpListener,
        handler: Arc<H>,
        snapshot_staging_dir: PathBuf,
        shutdown_rx: broadcast::Receiver<()>,
    ) -> Self {
        Self {
            listener,
            handler,
            snapshot_staging_dir,
            shutdown_rx,
        }
    }

    pub async fn run(mut self) {
        let local_addr = self.listener.local_addr().expect("peer listener addr");
        info!("StreamManager internal peer server listening on {local_addr}");
        let _ = fs::create_dir_all(&self.snapshot_staging_dir).await;
        let mut conn_tasks = tokio::task::JoinSet::new();

        loop {
            while conn_tasks.try_join_next().is_some() {}
            tokio::select! {
                res = self.listener.accept() => {
                    match res {
                        Ok((stream, _peer)) => {
                            let _ = stream.set_nodelay(true);
                            let handler = Arc::clone(&self.handler);
                            let staging_dir = self.snapshot_staging_dir.clone();
                            conn_tasks.spawn(async move {
                                serve_peer_connection(stream, handler, staging_dir).await;
                            });
                        }
                        Err(e) => {
                            error!("PeerServer accept error: {e}");
                            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        }
                    }
                }
                _ = self.shutdown_rx.recv() => {
                    info!("StreamManager internal peer server shutting down");
                    break;
                }
            }
        }

        conn_tasks.abort_all();
        while conn_tasks.join_next().await.is_some() {}
    }
}

async fn serve_peer_connection<H: PeerRpcHandler>(
    stream: TcpStream,
    handler: Arc<H>,
    staging_dir: PathBuf,
) {
    let conn_id = NEXT_PEER_CONN_ID.fetch_add(1, Ordering::Relaxed);
    let staging = Arc::new(ConnectionStaging::new(conn_id));
    let (read_half, write_half) = stream.into_split();
    let mut dec = LengthDelimitedCodec::new();
    dec.set_max_frame_length(MAX_PEER_FRAME_BYTES);
    let mut enc = LengthDelimitedCodec::new();
    enc.set_max_frame_length(MAX_PEER_FRAME_BYTES);

    let mut framed_read = FramedRead::new(read_half, dec);
    let mut framed_write = FramedWrite::new(write_half, enc);

    let (tx, mut rx) = mpsc::channel::<Bytes>(1024);
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Err(e) = framed_write.send(msg).await {
                warn!("PeerServer write error: {e}");
                return;
            }
        }
    });

    let sem = Arc::new(tokio::sync::Semaphore::new(256));
    let mut in_flight = tokio::task::JoinSet::new();

    while let Some(item) = framed_read.next().await {
        match item {
            Ok(buf) => {
                while in_flight.try_join_next().is_some() {}
                let Ok(permit) = Arc::clone(&sem).acquire_owned().await else {
                    break;
                };
                let bytes = buf.freeze();
                let handler = Arc::clone(&handler);
                let staging = Arc::clone(&staging);
                let staging_dir = staging_dir.clone();
                let tx = tx.clone();
                in_flight.spawn(async move {
                    let _permit = permit;
                    if let Some(resp) =
                        dispatch_peer_envelope(bytes, &handler, &staging, &staging_dir).await
                    {
                        let _ = tx.send(resp).await;
                    }
                });
            }
            Err(e) => {
                warn!("PeerServer read error: {e}");
                break;
            }
        }
    }

    while in_flight.join_next().await.is_some() {}
    staging.cleanup_remaining().await;
    drop(tx);
    let _ = writer.await;
}

async fn dispatch_peer_envelope<H: PeerRpcHandler>(
    bytes: Bytes,
    handler: &Arc<H>,
    staging: &Arc<ConnectionStaging>,
    staging_dir: &PathBuf,
) -> Option<Bytes> {
    let env = match flatbuffers::root::<fb::PeerEnvelope>(&bytes) {
        Ok(e) => e,
        Err(e) => {
            warn!("PeerServer failed to decode PeerEnvelope: {e}");
            return None;
        }
    };
    let req_id = env.peer_req_id();

    match env.msg_type() {
        fb::PeerMsg::ForwardFrameReq => {
            let req = env.msg_as_forward_frame_req()?;
            let raw =
                Bytes::copy_from_slice(req.raw_frame().map(|v| v.bytes()).unwrap_or_default());
            let resp = match handler.handle_forward_frame(req.hop_count(), raw).await {
                Ok(resp_frame) => encode_forward_frame_resp(req_id, Some(&resp_frame), None, None),
                Err(Ok(hint)) => encode_forward_frame_resp(req_id, None, Some(&hint), None),
                Err(Err(msg)) => encode_forward_frame_resp(req_id, None, None, Some(&msg)),
            };
            Some(resp)
        }
        fb::PeerMsg::ProposeCmdReq => {
            let req = env.msg_as_propose_cmd_req()?;
            let Some(raft_backend) = handler.raft_backend() else {
                return Some(encode_propose_cmd_resp(
                    req_id,
                    false,
                    None,
                    None,
                    0,
                    Some("Raft backend not enabled on target node"),
                ));
            };
            let cmd = RaftCommandData(
                req.stamped_cmd()
                    .map(|v| v.bytes().to_vec())
                    .unwrap_or_default(),
            );
            let resp = match raft_backend.propose_local_only(cmd).await {
                Ok(r) => match serde_json::to_vec(&r) {
                    Ok(json) => encode_propose_cmd_resp(req_id, true, Some(&json), None, 0, None),
                    Err(e) => encode_propose_cmd_resp(
                        req_id,
                        false,
                        None,
                        None,
                        0,
                        Some(&format!("serialize RaftResponse: {e}")),
                    ),
                },
                Err(Ok(hint)) => encode_propose_cmd_resp(req_id, false, None, Some(&hint), 0, None),
                Err(Err(msg)) => encode_propose_cmd_resp(req_id, false, None, None, 0, Some(&msg)),
            };
            Some(resp)
        }
        fb::PeerMsg::DrainSafetyReq => {
            let req = env.msg_as_drain_safety_req()?;
            let exclude = req.exclude_node_id().filter(|s| !s.is_empty());
            let resp = match handler.handle_drain_safety(exclude).await {
                Ok(status) => encode_drain_safety_resp(
                    req_id,
                    true,
                    status.at_risk_sealed_s3_extents,
                    status.under_replicated_active_s3_extents,
                    None,
                    None,
                ),
                Err(Ok(hint)) => encode_drain_safety_resp(req_id, false, 0, 0, Some(&hint), None),
                Err(Err(msg)) => encode_drain_safety_resp(req_id, false, 0, 0, None, Some(&msg)),
            };
            Some(resp)
        }
        fb::PeerMsg::RaftRpcReq => {
            let req = env.msg_as_raft_rpc_req()?;
            let Some(raft_backend) = handler.raft_backend() else {
                return Some(encode_raft_rpc_resp(
                    req_id,
                    false,
                    None,
                    Some("Raft backend not enabled"),
                ));
            };
            let payload = req.payload_json().map(|v| v.bytes()).unwrap_or_default();
            let result = dispatch_raft_rpc(raft_backend.raft(), req.kind(), payload).await;
            let resp = match result {
                Ok(out_json) => encode_raft_rpc_resp(req_id, true, Some(&out_json), None),
                Err(msg) => encode_raft_rpc_resp(req_id, false, None, Some(&msg)),
            };
            Some(resp)
        }
        fb::PeerMsg::SnapshotChunkReq => {
            let req = env.msg_as_snapshot_chunk_req()?;
            let Some(raft_backend) = handler.raft_backend() else {
                return Some(encode_snapshot_chunk_resp(
                    req_id,
                    false,
                    None,
                    Some("Raft backend not enabled"),
                ));
            };
            let transfer_id = req.transfer_id();
            let offset = req.offset();
            let done = req.done();
            let total_bytes = req.total_bytes();
            let data = req.data().map(|v| v.bytes()).unwrap_or_default();
            let vote_json = req.vote_json().map(|v| v.bytes()).unwrap_or_default();
            let meta_json = req.meta_json().map(|v| v.bytes()).unwrap_or_default();

            let chunk = crate::peer::codec::SnapshotChunk {
                transfer_id,
                vote_json,
                meta_json,
                offset,
                data,
                done,
                total_bytes,
            };

            let result =
                handle_snapshot_chunk(raft_backend.raft(), staging, staging_dir, &chunk).await;
            let resp = match result {
                Ok(out_json) => encode_snapshot_chunk_resp(req_id, true, Some(&out_json), None),
                Err(msg) => encode_snapshot_chunk_resp(req_id, false, None, Some(&msg)),
            };
            Some(resp)
        }
        fb::PeerMsg::PingReq => {
            let Some(raft_backend) = handler.raft_backend() else {
                return Some(encode_ping_resp(
                    req_id,
                    false,
                    Some("Raft backend not enabled"),
                ));
            };
            let resp = match raft_backend.ping_local().await {
                Ok(()) => encode_ping_resp(req_id, true, None),
                Err(e) => encode_ping_resp(req_id, false, Some(&e.to_string())),
            };
            Some(resp)
        }
        _ => None,
    }
}

async fn dispatch_raft_rpc(raft: &SmRaft, kind: u8, payload: &[u8]) -> Result<Vec<u8>, String> {
    match kind {
        RAFT_RPC_APPEND_ENTRIES => {
            let rpc: AppendEntriesRequest<SmRaftTypeConfig> = serde_json::from_slice(payload)
                .map_err(|e| format!("decode AppendEntries: {e}"))?;
            let res = raft
                .append_entries(rpc)
                .await
                .map_err(|e| format!("append_entries fatal: {e}"))?;
            let wire: StreamAppendResult<SmRaftTypeConfig> = res.map_err(Into::into);
            serde_json::to_vec(&wire).map_err(|e| format!("encode StreamAppendResult: {e}"))
        }
        RAFT_RPC_VOTE => {
            let rpc: VoteRequest<SmRaftTypeConfig> =
                serde_json::from_slice(payload).map_err(|e| format!("decode Vote: {e}"))?;
            let res = raft
                .vote(rpc)
                .await
                .map_err(|e| format!("vote fatal: {e}"))?;
            serde_json::to_vec(&res).map_err(|e| format!("encode VoteResponse: {e}"))
        }
        RAFT_RPC_PRE_VOTE => {
            let rpc: VoteRequest<SmRaftTypeConfig> =
                serde_json::from_slice(payload).map_err(|e| format!("decode PreVote: {e}"))?;
            let res = raft
                .pre_vote(rpc)
                .await
                .map_err(|e| format!("pre_vote fatal: {e}"))?;
            serde_json::to_vec(&res).map_err(|e| format!("encode PreVoteResponse: {e}"))
        }
        RAFT_RPC_TRANSFER_LEADER => {
            let rpc: TransferLeaderRequest<SmRaftTypeConfig> = serde_json::from_slice(payload)
                .map_err(|e| format!("decode TransferLeader: {e}"))?;
            let resp = raft
                .handle_transfer_leader(rpc)
                .await
                .map_err(|e| format!("handle_transfer_leader fatal: {e}"))?;
            serde_json::to_vec(&resp).map_err(|e| format!("encode TransferLeaderResponse: {e}"))
        }
        other => Err(format!("unknown RaftRpcReq kind {other}")),
    }
}

async fn handle_snapshot_chunk(
    raft: &SmRaft,
    staging: &Arc<ConnectionStaging>,
    staging_dir: &PathBuf,
    chunk: &crate::peer::codec::SnapshotChunk<'_>,
) -> Result<Vec<u8>, String> {
    let crate::peer::codec::SnapshotChunk {
        transfer_id,
        vote_json,
        meta_json,
        offset,
        data,
        done,
        total_bytes,
    } = *chunk;
    let finished_path = {
        let mut map = staging.files.lock().await;
        if offset == 0 {
            if let Some(old) = map.remove(&transfer_id) {
                staging.active_paths.lock().remove(&old.path);
                drop(old.file);
                let _ = fs::remove_file(&old.path).await;
            }
            let _ = fs::create_dir_all(staging_dir).await;
            let path = staging_dir.join(format!("recv-{}-{transfer_id}.snap.tmp", staging.conn_id));
            let file = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&path)
                .await
                .map_err(|e| format!("create staging snapshot file: {e}"))?;
            staging.active_paths.lock().insert(path.clone());
            map.insert(
                transfer_id,
                StagingFile {
                    path,
                    file,
                    written: 0,
                },
            );
        }

        let entry = map
            .get_mut(&transfer_id)
            .ok_or_else(|| format!("unknown snapshot transfer_id {transfer_id}"))?;
        if entry.written != offset {
            let expected = entry.written;
            if let Some(bad) = map.remove(&transfer_id) {
                staging.active_paths.lock().remove(&bad.path);
                drop(bad.file);
                let _ = fs::remove_file(&bad.path).await;
            }
            return Err(format!(
                "snapshot offset mismatch: expected {expected}, got {offset}"
            ));
        }
        if !data.is_empty() {
            entry
                .file
                .write_all(data)
                .await
                .map_err(|e| format!("write snapshot chunk: {e}"))?;
            entry.written += data.len() as u64;
        }

        if done {
            let mut st = map.remove(&transfer_id).unwrap();
            if st.written != total_bytes {
                staging.active_paths.lock().remove(&st.path);
                drop(st.file);
                let _ = fs::remove_file(&st.path).await;
                return Err(format!(
                    "snapshot size mismatch: expected {total_bytes}, got {}",
                    st.written
                ));
            }
            st.file
                .sync_all()
                .await
                .map_err(|e| format!("sync staged snapshot: {e}"))?;
            st.file
                .seek(SeekFrom::Start(0))
                .await
                .map_err(|e| format!("rewind staged snapshot: {e}"))?;
            Some(st.path)
        } else {
            None
        }
    };

    let Some(staged_path) = finished_path else {
        return Ok(Vec::new());
    };

    let vote: VoteOf<SmRaftTypeConfig> =
        serde_json::from_slice(vote_json).map_err(|e| format!("decode snapshot vote: {e}"))?;
    let meta: SnapshotMetaOf<SmRaftTypeConfig> =
        serde_json::from_slice(meta_json).map_err(|e| format!("decode snapshot meta: {e}"))?;
    let file = File::open(&staged_path)
        .await
        .map_err(|e| format!("open staged snapshot: {e}"))?;
    let install_res = raft
        .install_full_snapshot(
            vote,
            Snapshot {
                meta,
                snapshot: file,
            },
        )
        .await;
    staging.active_paths.lock().remove(&staged_path);
    let _ = fs::remove_file(&staged_path).await;

    let resp = install_res.map_err(|e| format!("install_full_snapshot fatal: {e}"))?;
    serde_json::to_vec(&resp).map_err(|e| format!("encode SnapshotResponse: {e}"))
}
