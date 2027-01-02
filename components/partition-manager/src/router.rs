//! Ingress owns the retry budget. Peer requests execute locally or return a hint;
//! receivers never start another forwarding chain.
use crate::{
    Backend, InvalidDeadlineSnafu, Local, OverloadedSnafu, Peer, Reply, Request, Result,
    StoppedSnafu, raft, wire,
};
use partition_api::control::{PmAnswer, PmForward, PmPeer};
use partition_api::fb_codec::pm as fb_pm;
use std::{
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, Semaphore},
    task::JoinSet,
    time::timeout,
};

// Not a valid length in the consensus protocol. Sent once per persistent connection.
const FORWARD: u32 = 0x504d_4631;
const MAX_HOPS: u8 = 3;
const MAX_MS: u64 = 10_000;
const REQUEST_LIMIT: usize = 1024 * 1024 + 4096;
const REPLY_LIMIT: usize = 4 * 1024 * 1024;
const LIFECYCLE_LANES: usize = 4;
const ORDINARY_LANES: usize = 4;
const BULK_LANES: usize = 2;

fn to_pm_peer(peer: Peer) -> PmPeer {
    PmPeer {
        id: peer.id,
        addr: peer.addr,
    }
}

fn from_pm_peer(peer: PmPeer) -> Peer {
    Peer {
        id: peer.id,
        addr: peer.addr,
    }
}

fn remaining(deadline: u64) -> Result<Duration> {
    let now = partition_api::rpc::now_ms()?;
    let ms = deadline.saturating_sub(now);
    if ms == 0 || ms > MAX_MS {
        return InvalidDeadlineSnafu {
            deadline_ms: deadline,
        }
        .fail();
    }
    Ok(Duration::from_millis(ms))
}

impl Local {
    async fn leader(&self, fresh: bool) -> Result<Option<Peer>> {
        match &self.backend {
            Backend::Mysql(s) => s.leader(fresh).await,
            Backend::Raft(s) => Ok(s.leader()),
        }
    }
    fn invalidate(&self) {
        if let Backend::Mysql(s) = &self.backend {
            s.invalidate();
        }
    }
    async fn forwarded(&self, f: PmForward) -> Result<PmAnswer> {
        if f.cluster != self.cluster || f.target != self.peer.id || !(1..=MAX_HOPS).contains(&f.hop)
        {
            return Ok(PmAnswer::Unavailable);
        }
        let budget = remaining(f.deadline_ms)?;
        timeout(budget, async {
            // The storage operations enforce the SQL lease or Raft authority even
            // if the sender used a stale address or an election just started.
            if let Ok(reply) = self.handle(f.request).await {
                return Ok(PmAnswer::Done(Box::new(reply)));
            }
            match self.leader(true).await? {
                Some(peer) if peer != self.peer => Ok(PmAnswer::Hint(to_pm_peer(peer))),
                _ => Ok(PmAnswer::Unavailable),
            }
        })
        .await?
    }
}

type Lane = Mutex<Option<(Peer, TcpStream)>>;
pub(crate) struct PmRequestRouter {
    lifecycle_lanes: [Lane; LIFECYCLE_LANES],
    ordinary_lanes: [Lane; ORDINARY_LANES],
    bulk_lanes: [Lane; BULK_LANES],
    next: AtomicUsize,
}

impl Default for PmRequestRouter {
    fn default() -> Self {
        Self {
            lifecycle_lanes: std::array::from_fn(|_| Mutex::new(None)),
            ordinary_lanes: std::array::from_fn(|_| Mutex::new(None)),
            bulk_lanes: std::array::from_fn(|_| Mutex::new(None)),
            next: AtomicUsize::new(0),
        }
    }
}

impl PmRequestRouter {
    fn lanes_for(&self, class: partition_api::broker::PmAdmissionClass) -> &[Lane] {
        match class {
            partition_api::broker::PmAdmissionClass::Lifecycle => &self.lifecycle_lanes,
            partition_api::broker::PmAdmissionClass::Ordinary => &self.ordinary_lanes,
            partition_api::broker::PmAdmissionClass::Bulk => &self.bulk_lanes,
        }
    }

    async fn exchange(&self, peer: &Peer, msg: &PmForward) -> Result<PmAnswer> {
        let lanes = self.lanes_for(msg.request.admission_class());
        let start = self.next.fetch_add(1, Ordering::Relaxed) % lanes.len();
        // Prefer a free lane in this admission class with a live connection.
        let mut slot = match lanes.iter().find_map(|lane| {
            lane.try_lock()
                .ok()
                .filter(|g| g.as_ref().is_some_and(|(p, _)| p == peer))
        }) {
            Some(g) => g,
            None => lanes[start].lock().await,
        };
        // Take before awaiting I/O. Cancellation or framing failures must drop the
        // socket rather than let the next request consume a late response.
        let mut io = match slot.take() {
            Some((p, io)) if p == *peer => io,
            _ => {
                let mut io = TcpStream::connect(&peer.addr).await?;
                io.set_nodelay(true)?;
                io.write_u32(FORWARD).await?;
                io
            }
        };
        remaining(msg.deadline_ms)?;
        let encoded = fb_pm::encode_forward(msg);
        wire::send_bytes(&mut io, &encoded, REQUEST_LIMIT).await?;
        let raw = wire::receive_bytes(&mut io, REPLY_LIMIT).await?;
        let answer = fb_pm::decode_answer(&raw)?;
        *slot = Some((peer.clone(), io));
        Ok(answer)
    }

    async fn route(&self, local: &Local, request: Request, deadline_ms: u64) -> Result<Reply> {
        let mut next = local.leader(false).await?;
        for hop in 1..=MAX_HOPS {
            remaining(deadline_ms)?;
            let Some(peer) = next.take() else {
                return Ok(Reply::Unavailable);
            };
            if peer.id == local.peer.id || peer.addr == local.peer.addr {
                if peer != local.peer {
                    return Ok(Reply::Unavailable);
                }
                if let Ok(reply) = local.handle(request.clone()).await {
                    return Ok(reply);
                }
            } else {
                let msg = PmForward {
                    cluster: local.cluster.clone(),
                    target: peer.id,
                    hop,
                    deadline_ms,
                    request: request.clone(),
                };
                match self.exchange(&peer, &msg).await {
                    Ok(PmAnswer::Done(reply)) => return Ok(*reply),
                    Ok(PmAnswer::Hint(hint)) => {
                        let hint = from_pm_peer(hint);
                        if hint != peer {
                            local.invalidate();
                            // A peer may have observed an election before our metrics
                            // caught up. Never dial an address supplied only by a hint.
                            next = match &local.backend {
                                Backend::Raft(store) => store.member(&hint),
                                Backend::Mysql(store) => store.leader(true).await?,
                            };
                            continue;
                        }
                    }
                    _ => {}
                }
            }
            local.invalidate();
            next = local.leader(true).await?;
        }
        Ok(Reply::Unavailable)
    }

    pub(crate) async fn dispatch(
        &self,
        local: &Local,
        request: Request,
        deadline_ms: u64,
    ) -> Reply {
        let Ok(budget) = remaining(deadline_ms) else {
            return Reply::Unavailable;
        };
        match timeout(budget, self.route(local, request, deadline_ms)).await {
            Ok(Ok(reply)) => reply,
            _ => {
                local.invalidate();
                Reply::Unavailable
            }
        }
    }
}

async fn connection(mut io: TcpStream, local: Weak<Local>, slots: Arc<Semaphore>) -> Result<()> {
    let first = timeout(Duration::from_secs(2), io.read_u32()).await??;
    if first != FORWARD {
        let local = local.upgrade().ok_or_else(|| StoppedSnafu.build())?;
        if let Backend::Raft(store) = &local.backend {
            raft::network::handle(
                store.node.clone(),
                Arc::clone(&store.snapshot_receiver),
                io,
                &local.cluster,
                local.peer.id,
                first as usize,
            )
            .await?;
        }
        return Ok(());
    }
    // Idle forwarded sockets must never monopolize the consensus listener.
    let _permit = slots.try_acquire().map_err(|_| OverloadedSnafu.build())?;
    io.set_nodelay(true)?;
    loop {
        let raw = timeout(
            Duration::from_secs(15),
            wire::receive_bytes(&mut io, REQUEST_LIMIT),
        )
        .await??;
        let msg = fb_pm::decode_forward(&raw)?;
        let local = local.upgrade().ok_or_else(|| StoppedSnafu.build())?;
        let reply = local.forwarded(msg).await.unwrap_or(PmAnswer::Unavailable);
        let encoded = fb_pm::encode_answer(&reply);
        timeout(
            Duration::from_secs(2),
            wire::send_bytes(&mut io, &encoded, REPLY_LIMIT),
        )
        .await??;
    }
}

pub(crate) async fn listen(socket: TcpListener, local: Weak<Local>) {
    let slots = Arc::new(Semaphore::new(32));
    let mut jobs = JoinSet::new();
    loop {
        tokio::select! {
            Some(_) = jobs.join_next() => {},
            incoming = socket.accept(), if jobs.len() < 96 => {
                match incoming {
                    Ok((io, _)) => {
                        jobs.spawn(connection(io, local.clone(), slots.clone()));
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MetadataBackendKind, PartitionManager, PartitionManagerConfig, RaftConfig, RaftPeerConfig,
    };
    use partition_api::rpc::now_ms;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn invalid_peer_frames_do_not_execute_or_recurse() {
        let dir = tempfile::tempdir().unwrap();
        let pm = PartitionManager::start(PartitionManagerConfig {
            cluster: "guard".into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: dir.path().to_string_lossy().to_string(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: String::new(),
                }],
                ..RaftConfig::default()
            },
            ..PartitionManagerConfig::default()
        })
        .await
        .unwrap();
        let mut stream = TcpStream::connect(pm.peer_addr()).await.unwrap();
        stream.write_u32(FORWARD).await.unwrap();
        let end = now_ms().unwrap() + 3000;
        for (cluster, target, hop, deadline_ms) in [
            ("other", 1, 1, end),
            ("guard", 2, 1, end),
            ("guard", 1, 0, end),
            ("guard", 1, MAX_HOPS + 1, end),
            ("guard", 1, 1, 0),
        ] {
            let f = PmForward {
                cluster: cluster.into(),
                target,
                hop,
                deadline_ms,
                request: Request::Map,
            };
            let encoded = fb_pm::encode_forward(&f);
            wire::send_bytes(&mut stream, &encoded, REQUEST_LIMIT)
                .await
                .unwrap();
            let raw = wire::receive_bytes(&mut stream, REPLY_LIMIT).await.unwrap();
            let answer = fb_pm::decode_answer(&raw).unwrap();
            assert!(matches!(answer, PmAnswer::Unavailable));
        }
        pm.stop().await.unwrap();
    }

    #[tokio::test]
    async fn pooled_exchange_reuses_stream_and_discards_cancelled_reply() {
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer = Peer {
            id: 2,
            addr: socket.local_addr().unwrap().to_string(),
        };
        let (sent, received) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut io, _) = socket.accept().await.unwrap();
            assert_eq!(io.read_u32().await.unwrap(), FORWARD);
            let raw = wire::receive_bytes(&mut io, REQUEST_LIMIT).await.unwrap();
            let _ = fb_pm::decode_forward(&raw).unwrap();
            let encoded = fb_pm::encode_answer(&PmAnswer::Unavailable);
            wire::send_bytes(&mut io, &encoded, REPLY_LIMIT)
                .await
                .unwrap();
            let raw = wire::receive_bytes(&mut io, REQUEST_LIMIT).await.unwrap();
            let _ = fb_pm::decode_forward(&raw).unwrap();
            sent.send(()).unwrap();
            let (mut fresh, _) = socket.accept().await.unwrap();
            assert_eq!(fresh.read_u32().await.unwrap(), FORWARD);
            let raw = wire::receive_bytes(&mut fresh, REQUEST_LIMIT)
                .await
                .unwrap();
            let _ = fb_pm::decode_forward(&raw).unwrap();
            let encoded = fb_pm::encode_answer(&PmAnswer::Done(Box::new(Reply::Outcome(Ok(3)))));
            wire::send_bytes(&mut fresh, &encoded, REPLY_LIMIT)
                .await
                .unwrap();
        });
        let router = PmRequestRouter::default();
        let msg = PmForward {
            cluster: "test".into(),
            target: 2,
            hop: 1,
            deadline_ms: now_ms().unwrap() + 5000,
            request: Request::Map,
        };
        timeout(Duration::from_secs(5), async {
            assert!(matches!(
                router.exchange(&peer, &msg).await.unwrap(),
                PmAnswer::Unavailable
            ));
            tokio::select! {
                done = received => done.unwrap(),
                _ = router.exchange(&peer, &msg) => panic!("expected pending reply"),
            }
            let PmAnswer::Done(reply) = router.exchange(&peer, &msg).await.unwrap() else {
                panic!("missing reply")
            };
            assert!(matches!(*reply, Reply::Outcome(Ok(3))));
            server.await.unwrap();
        })
        .await
        .unwrap();
    }
}
