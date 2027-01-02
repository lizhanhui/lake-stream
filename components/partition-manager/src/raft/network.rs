use std::fs::File;
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
    TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::{OptionalSend, Snapshot};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;
use tokio::time::timeout;

use super::snapshot::{SNAPSHOT_CHUNK_BYTES, SnapshotHandle, SnapshotReceiver};
use super::{C, Node, Peer};
use crate::errors::{raft_error, storage_error};
use crate::{ClusterMismatchSnafu, wire};

const LIMIT: usize = 8 * 1024 * 1024;
const NORMAL_RPC_TIMEOUT: Duration = Duration::from_secs(10);
const SNAPSHOT_INSTALL_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<C>),
    Vote(VoteRequest<C>),
    PreVote(VoteRequest<C>),
    Transfer(TransferLeaderRequest<C>),
    SnapshotBegin {
        vote: VoteOf<C>,
        meta: SnapshotMetaOf<C>,
        snapshot_id: String,
        total_bytes: u64,
        sha256: [u8; 32],
    },
    SnapshotChunk {
        snapshot_id: String,
        offset: u64,
    },
    SnapshotFinish {
        vote: VoteOf<C>,
        meta: SnapshotMetaOf<C>,
        snapshot_id: String,
    },
    SnapshotCancel {
        snapshot_id: String,
    },
}

pub struct Network(pub String);

pub struct Remote {
    cluster: String,
    peer: Peer,
}

impl RaftNetworkFactory<C> for Network {
    type Network = Remote;
    async fn new_client(&mut self, _: u64, peer: &Peer) -> Remote {
        Remote {
            cluster: self.0.clone(),
            peer: peer.clone(),
        }
    }
}

impl Remote {
    async fn call<T: DeserializeOwned>(
        &self,
        msg: Rpc,
        budget: Duration,
    ) -> Result<T, RPCError<C>> {
        let attempt = async {
            let mut io = TcpStream::connect(&self.peer.addr).await?;
            let _ = io.set_nodelay(true);
            wire::send(&mut io, &(&self.cluster, self.peer.id, msg), LIMIT).await?;
            wire::receive(&mut io, LIMIT).await
        };
        timeout(budget, attempt)
            .await
            .map_err(unreachable)?
            .map_err(unreachable)
    }

    async fn send_snapshot_chunk(
        &self,
        snapshot_id: String,
        offset: u64,
        data: &[u8],
        budget: Duration,
    ) -> Result<bool, RPCError<C>> {
        let attempt = async {
            let mut io = TcpStream::connect(&self.peer.addr).await?;
            let _ = io.set_nodelay(true);
            let msg = Rpc::SnapshotChunk {
                snapshot_id,
                offset,
            };
            wire::send(&mut io, &(&self.cluster, self.peer.id, msg), LIMIT).await?;
            wire::send_bytes(&mut io, data, LIMIT).await?;
            wire::receive(&mut io, LIMIT).await
        };
        timeout(budget, attempt)
            .await
            .map_err(unreachable)?
            .map_err(unreachable)
    }
}

fn unreachable(e: impl ToString) -> RPCError<C> {
    RPCError::Unreachable(Unreachable::from_string(e.to_string()))
}

fn stream_unreachable(e: impl ToString) -> StreamingError<C> {
    StreamingError::Unreachable(Unreachable::from_string(e.to_string()))
}

impl RaftNetworkV2<C> for Remote {
    type SnapshotData = SnapshotHandle;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        opt: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        // Multi-entry AppendEntries batches with fsync can exceed a short heartbeat hard_ttl
        // during catch-up after snapshot install; give non-empty batches a bounded 2 s floor.
        let budget = if rpc.entries.is_empty() {
            opt.hard_ttl()
        } else {
            opt.hard_ttl().max(Duration::from_secs(2))
        };
        let reply: StreamAppendResult<C> = self.call(Rpc::Append(rpc), budget).await?;
        Ok(reply.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        opt: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call(Rpc::Vote(rpc), opt.hard_ttl()).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<C>,
        opt: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call(Rpc::PreVote(rpc), opt.hard_ttl()).await
    }

    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<C>,
        opt: RPCOption,
    ) -> Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.call(Rpc::Transfer(rpc), opt.hard_ttl()).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, SnapshotHandle>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        opt: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        let handle = snapshot.snapshot;
        let meta = snapshot.meta;
        let snapshot_id = handle.snapshot_id.clone();
        let chunk_budget = opt.hard_ttl().max(Duration::from_secs(5));

        let transfer = async {
            let _: bool = self
                .call(
                    Rpc::SnapshotBegin {
                        vote,
                        meta: meta.clone(),
                        snapshot_id: snapshot_id.clone(),
                        total_bytes: handle.byte_len,
                        sha256: handle.sha256,
                    },
                    chunk_budget,
                )
                .await
                .map_err(stream_unreachable)?;

            let mut file = File::open(&handle.path).map_err(stream_unreachable)?;
            let mut offset = 0u64;
            let mut buf = vec![0u8; SNAPSHOT_CHUNK_BYTES];
            while offset < handle.byte_len {
                let to_read = ((handle.byte_len - offset) as usize).min(buf.len());
                file.read_exact(&mut buf[..to_read])
                    .map_err(stream_unreachable)?;
                let _: bool = self
                    .send_snapshot_chunk(snapshot_id.clone(), offset, &buf[..to_read], chunk_budget)
                    .await
                    .map_err(stream_unreachable)?;
                offset += to_read as u64;
            }

            let resp: SnapshotResponse<C> = self
                .call(
                    Rpc::SnapshotFinish {
                        vote,
                        meta,
                        snapshot_id: snapshot_id.clone(),
                    },
                    SNAPSHOT_INSTALL_TIMEOUT,
                )
                .await
                .map_err(stream_unreachable)?;
            Ok(resp)
        };

        tokio::pin!(transfer);
        tokio::select! {
            closed = cancel => {
                let _ = self
                    .call::<bool>(
                        Rpc::SnapshotCancel {
                            snapshot_id: snapshot_id.clone(),
                        },
                        Duration::from_secs(2),
                    )
                    .await;
                Err(StreamingError::Closed(closed))
            }
            res = &mut transfer => res,
        }
    }
}

pub(crate) async fn handle(
    node: Node,
    receiver: Arc<SnapshotReceiver>,
    mut io: TcpStream,
    cluster: &str,
    id: u64,
    size: usize,
) -> crate::Result<()> {
    let (group, target, rpc): (String, u64, Rpc) =
        timeout(NORMAL_RPC_TIMEOUT, wire::receive_body(&mut io, size, LIMIT)).await??;
    if group != cluster || target != id {
        return ClusterMismatchSnafu {
            message: "wrong PM group or peer",
        }
        .fail();
    }
    match rpc {
        Rpc::Append(req) => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                let res: StreamAppendResult<C> = node
                    .append_entries(req)
                    .await
                    .map_err(raft_error)?
                    .map_err(Into::into);
                wire::send(&mut io, &res, LIMIT).await
            })
            .await?
        }
        Rpc::Vote(req) => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                wire::send(&mut io, &node.vote(req).await.map_err(raft_error)?, LIMIT).await
            })
            .await?
        }
        Rpc::PreVote(req) => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                wire::send(
                    &mut io,
                    &node.pre_vote(req).await.map_err(raft_error)?,
                    LIMIT,
                )
                .await
            })
            .await?
        }
        Rpc::Transfer(req) => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                wire::send(
                    &mut io,
                    &node.handle_transfer_leader(req).await.map_err(raft_error)?,
                    LIMIT,
                )
                .await
            })
            .await?
        }
        Rpc::SnapshotBegin {
            snapshot_id,
            total_bytes,
            sha256,
            ..
        } => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                receiver
                    .begin(snapshot_id, total_bytes, sha256)
                    .map_err(storage_error)?;
                wire::send(&mut io, &true, LIMIT).await
            })
            .await?
        }
        Rpc::SnapshotChunk {
            snapshot_id,
            offset,
        } => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                let data = wire::receive_bytes(&mut io, LIMIT).await?;
                receiver
                    .receive_chunk(&snapshot_id, offset, &data)
                    .map_err(storage_error)?;
                wire::send(&mut io, &true, LIMIT).await
            })
            .await?
        }
        Rpc::SnapshotFinish {
            vote,
            meta,
            snapshot_id,
        } => {
            timeout(SNAPSHOT_INSTALL_TIMEOUT, async {
                let handle = receiver
                    .finish(&snapshot_id, cluster)
                    .map_err(storage_error)?;
                let resp = node
                    .install_full_snapshot(
                        vote,
                        Snapshot {
                            meta,
                            snapshot: handle,
                        },
                    )
                    .await
                    .map_err(raft_error)?;
                wire::send(&mut io, &resp, LIMIT).await
            })
            .await?
        }
        Rpc::SnapshotCancel { snapshot_id } => {
            timeout(NORMAL_RPC_TIMEOUT, async {
                receiver.cancel(&snapshot_id);
                wire::send(&mut io, &true, LIMIT).await
            })
            .await?
        }
    }
}
