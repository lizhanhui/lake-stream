use std::future::Future;
use std::io::SeekFrom;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use openraft::OptionalSend;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use super::client::PeerClientPool;
use super::codec::{
    RAFT_RPC_APPEND_ENTRIES, RAFT_RPC_PRE_VOTE, RAFT_RPC_TRANSFER_LEADER, RAFT_RPC_VOTE,
};
use crate::metadata::raft::types::{SmPeerNode, SmRaftTypeConfig};

static NEXT_TRANSFER_ID: AtomicU64 = AtomicU64::new(1);

/// OpenRaft `RaftNetworkFactory` backed by [`PeerClientPool`] with dedicated
/// lanes for replication, heartbeats, and snapshot streaming.
#[derive(Clone)]
pub struct SmRaftNetworkFactory {
    pool: PeerClientPool,
}

impl SmRaftNetworkFactory {
    pub fn new(pool: PeerClientPool) -> Self {
        Self { pool }
    }
}

impl RaftNetworkFactory<SmRaftTypeConfig> for SmRaftNetworkFactory {
    type Network = SmRaftNetwork;

    async fn new_client(&mut self, _target: u64, node: &SmPeerNode) -> Self::Network {
        SmRaftNetwork {
            pool: self.pool.clone(),
            lane: "raft_repl",
            target_addr: node.raft_addr.clone(),
        }
    }

    async fn new_heartbeat_client(&mut self, _target: u64, node: &SmPeerNode) -> Self::Network {
        SmRaftNetwork {
            pool: self.pool.clone(),
            lane: "raft_hb",
            target_addr: node.raft_addr.clone(),
        }
    }

    async fn new_snapshot_client(&mut self, _target: u64, node: &SmPeerNode) -> Self::Network {
        SmRaftNetwork {
            pool: self.pool.clone(),
            lane: "snapshot",
            target_addr: node.raft_addr.clone(),
        }
    }
}

pub struct SmRaftNetwork {
    pool: PeerClientPool,
    lane: &'static str,
    target_addr: String,
}

fn unreachable_rpc(msg: impl ToString) -> RPCError<SmRaftTypeConfig> {
    RPCError::Unreachable(Unreachable::from_string(msg.to_string()))
}

impl RaftNetworkV2<SmRaftTypeConfig> for SmRaftNetwork {
    type SnapshotData = tokio::fs::File;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<SmRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<SmRaftTypeConfig>, RPCError<SmRaftTypeConfig>> {
        let req_bytes = serde_json::to_vec(&rpc).map_err(unreachable_rpc)?;
        let timeout = option.soft_ttl().max(Duration::from_millis(200));
        let resp_bytes = self
            .pool
            .send_raft_rpc(
                self.lane,
                &self.target_addr,
                RAFT_RPC_APPEND_ENTRIES,
                &req_bytes,
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        let wire: StreamAppendResult<SmRaftTypeConfig> =
            serde_json::from_slice(&resp_bytes).map_err(unreachable_rpc)?;
        Ok(wire.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<SmRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<SmRaftTypeConfig>, RPCError<SmRaftTypeConfig>> {
        let req_bytes = serde_json::to_vec(&rpc).map_err(unreachable_rpc)?;
        let timeout = option.soft_ttl().max(Duration::from_millis(200));
        let resp_bytes = self
            .pool
            .send_raft_rpc(
                self.lane,
                &self.target_addr,
                RAFT_RPC_VOTE,
                &req_bytes,
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        serde_json::from_slice(&resp_bytes).map_err(unreachable_rpc)
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<SmRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<SmRaftTypeConfig>, RPCError<SmRaftTypeConfig>> {
        let req_bytes = serde_json::to_vec(&rpc).map_err(unreachable_rpc)?;
        let timeout = option.soft_ttl().max(Duration::from_millis(200));
        let resp_bytes = self
            .pool
            .send_raft_rpc(
                self.lane,
                &self.target_addr,
                RAFT_RPC_PRE_VOTE,
                &req_bytes,
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        serde_json::from_slice(&resp_bytes).map_err(unreachable_rpc)
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<SmRaftTypeConfig>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<SmRaftTypeConfig>, RPCError<SmRaftTypeConfig>> {
        let req_bytes = serde_json::to_vec(&req).map_err(unreachable_rpc)?;
        let timeout = option.soft_ttl().max(Duration::from_millis(200));
        let resp_bytes = self
            .pool
            .send_raft_rpc(
                self.lane,
                &self.target_addr,
                RAFT_RPC_TRANSFER_LEADER,
                &req_bytes,
                timeout,
            )
            .await
            .map_err(unreachable_rpc)?;
        serde_json::from_slice(&resp_bytes).map_err(unreachable_rpc)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<SmRaftTypeConfig>,
        mut snapshot: SnapshotOf<SmRaftTypeConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<SmRaftTypeConfig>, StreamingError<SmRaftTypeConfig>> {
        let chunk_size = option
            .snapshot_chunk_size()
            .unwrap_or(1024 * 1024)
            .clamp(64 * 1024, 4 * 1024 * 1024);
        let timeout = option.soft_ttl().max(Duration::from_secs(10));

        let vote_json = serde_json::to_vec(&vote)
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e.to_string())))?;
        let meta_json = serde_json::to_vec(&snapshot.meta)
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e.to_string())))?;

        let total_bytes = snapshot
            .snapshot
            .metadata()
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e.to_string())))?
            .len();
        snapshot
            .snapshot
            .seek(SeekFrom::Start(0))
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e.to_string())))?;

        let transfer_id = NEXT_TRANSFER_ID.fetch_add(1, Ordering::Relaxed);
        let mut cancel = std::pin::pin!(cancel);
        let mut buf = vec![0u8; chunk_size];
        let mut offset = 0u64;

        loop {
            let n = snapshot.snapshot.read(&mut buf).await.map_err(|e| {
                StreamingError::Unreachable(Unreachable::from_string(e.to_string()))
            })?;
            let done = offset + n as u64 >= total_bytes || n == 0;

            let chunk = crate::peer::codec::SnapshotChunk {
                transfer_id,
                vote_json: &vote_json,
                meta_json: &meta_json,
                offset,
                data: &buf[..n],
                done,
                total_bytes,
            };
            let send_fut = self
                .pool
                .send_snapshot_chunk(&self.target_addr, &chunk, timeout);
            let resp_bytes = tokio::select! {
                closed = &mut cancel => {
                    return Err(StreamingError::Closed(closed));
                }
                res = send_fut => {
                    res.map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e)))?
                }
            };

            offset += n as u64;
            if done {
                let snap_resp: SnapshotResponse<SmRaftTypeConfig> =
                    serde_json::from_slice(&resp_bytes).map_err(|e| {
                        StreamingError::Unreachable(Unreachable::from_string(e.to_string()))
                    })?;
                return Ok(snap_resp);
            }
        }
    }
}
