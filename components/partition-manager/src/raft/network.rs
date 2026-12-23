use super::{C, Node, Peer, state::Image};
use crate::wire;
use openraft::{
    OptionalSend, Snapshot,
    errors::{RPCError, ReplicationClosed, StreamingError, Unreachable},
    network::{RPCOption, RaftNetworkFactory, v2::RaftNetworkV2},
    raft::{
        AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult,
        TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
    },
    type_config::alias::{SnapshotMetaOf, SnapshotOf, VoteOf},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::timeout,
};

const LIMIT: usize = 8 * 1024 * 1024;
#[derive(Serialize, Deserialize)]
enum Rpc {
    Append(AppendEntriesRequest<C>),
    Vote(VoteRequest<C>),
    PreVote(VoteRequest<C>),
    Transfer(TransferLeaderRequest<C>),
    Snapshot(VoteOf<C>, SnapshotMetaOf<C>, Box<Image>),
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
    async fn call<T: DeserializeOwned>(&self, msg: Rpc, opts: RPCOption) -> Result<T, RPCError<C>> {
        let attempt = async {
            let mut io = TcpStream::connect(&self.peer.addr).await?;
            wire::send(&mut io, &(&self.cluster, self.peer.id, msg), LIMIT).await?;
            wire::receive(&mut io, LIMIT).await
        };
        timeout(opts.hard_ttl(), attempt)
            .await
            .map_err(unreachable)?
            .map_err(unreachable)
    }
}
fn unreachable(e: impl ToString) -> RPCError<C> {
    RPCError::Unreachable(Unreachable::from_string(e.to_string()))
}
impl RaftNetworkV2<C> for Remote {
    type SnapshotData = Image;
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        opt: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        let reply: StreamAppendResult<C> = self.call(Rpc::Append(rpc), opt).await?;
        Ok(reply.map_err(Into::into))
    }
    async fn vote(
        &mut self,
        rpc: VoteRequest<C>,
        opt: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call(Rpc::Vote(rpc), opt).await
    }
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<C>,
        opt: RPCOption,
    ) -> Result<VoteResponse<C>, RPCError<C>> {
        self.call(Rpc::PreVote(rpc), opt).await
    }
    async fn transfer_leader(
        &mut self,
        rpc: TransferLeaderRequest<C>,
        opt: RPCOption,
    ) -> Result<TransferLeaderResponse<C>, RPCError<C>> {
        self.call(Rpc::Transfer(rpc), opt).await
    }
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, Image>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        opt: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        tokio::select! {
            closed=cancel=>Err(StreamingError::Closed(closed)),
            res=self.call(Rpc::Snapshot(vote,snapshot.meta,Box::new(snapshot.snapshot)),opt)=>res.map_err(|e|StreamingError::Unreachable(Unreachable::from_string(e.to_string())))
        }
    }
}
async fn handle(node: Node, mut io: TcpStream, cluster: String, id: u64) -> crate::Result<()> {
    let (group, target, rpc): (String, u64, Rpc) = wire::receive(&mut io, LIMIT).await?;
    if group != cluster || target != id {
        return Err("wrong PM group or peer".into());
    }
    match rpc {
        Rpc::Append(req) => {
            let res: StreamAppendResult<C> = node.append_entries(req).await?.map_err(Into::into);
            wire::send(&mut io, &res, LIMIT).await
        }
        Rpc::Vote(req) => wire::send(&mut io, &node.vote(req).await?, LIMIT).await,
        Rpc::PreVote(req) => wire::send(&mut io, &node.pre_vote(req).await?, LIMIT).await,
        Rpc::Transfer(req) => {
            wire::send(&mut io, &node.handle_transfer_leader(req).await?, LIMIT).await
        }
        Rpc::Snapshot(vote, meta, image) => {
            wire::send(
                &mut io,
                &node
                    .install_full_snapshot(
                        vote,
                        Snapshot {
                            meta,
                            snapshot: *image,
                        },
                    )
                    .await?,
                LIMIT,
            )
            .await
        }
    }
}
pub async fn listen(socket: TcpListener, node: Node, cluster: String, id: u64) {
    let mut jobs = JoinSet::new();
    loop {
        tokio::select! {
            Some(_) = jobs.join_next() => {},
            incoming = socket.accept(), if jobs.len() < 64 => {
                let Ok((io, _)) = incoming else {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                let request = handle(node.clone(), io, cluster.clone(), id);
                jobs.spawn(timeout(Duration::from_secs(10), request));
            }
        }
    }
}
