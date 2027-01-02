//! Persistent `TCP_NODELAY` peer-to-peer `BrokerMesh` for stateless cluster coordination.
//!
//! Uses a dedicated control channel per peer (isolated from bulk `DirectPublish` traffic) so
//! subscription route deltas, snapshot resyncs, `KickSession`, and `AtgAdvance` frames are never
//! starved by QoS 0 data bursts.

mod codec;
mod peer_queue;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use log::{info, warn};
use parking_lot::Mutex;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;

use crate::cluster::BrokerRegistry;
use crate::errors::BrokerError;
use crate::sqs_peer::{SqsPeerRpc, TAG_SQS_RPC_REQ};

pub use codec::{MeshMsg, SharedRouteWeight};
use peer_queue::PeerSenderPool;

pub const MAX_MESH_FRAME_BYTES: usize = 32 * 1024 * 1024; // 32 MiB

/// Persistent TCP peer mesh owned by [`crate::BrokerContext`].
pub struct BrokerMesh {
    local_addr: SocketAddr,
    registry: Arc<BrokerRegistry>,
    peers: Mutex<HashMap<i32, PeerSenderPool>>,
    inbound_tx: broadcast::Sender<MeshMsg>,
    shutdown_tx: watch::Sender<bool>,
    accept_task: Mutex<Option<JoinHandle<()>>>,
}

impl BrokerMesh {
    pub fn start(
        listener: TcpListener,
        registry: Arc<BrokerRegistry>,
    ) -> Result<Arc<Self>, BrokerError> {
        Self::start_with_sqs_rpc(listener, registry, None)
    }

    pub fn start_with_sqs_rpc(
        listener: TcpListener,
        registry: Arc<BrokerRegistry>,
        sqs_rpc: Option<Arc<SqsPeerRpc>>,
    ) -> Result<Arc<Self>, BrokerError> {
        let local_addr = listener.local_addr()?;
        let (inbound_tx, _) = broadcast::channel(8192);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        info!(
            "broker BrokerMesh listening on {local_addr} (broker_id={})",
            registry.local().broker_id
        );

        let tx_clone = inbound_tx.clone();
        let accept_handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer_addr)) => {
                                let _ = stream.set_nodelay(true);
                                let conn_tx = tx_clone.clone();
                                let conn_sd = shutdown_rx.clone();
                                let rpc = sqs_rpc.clone();
                                tokio::spawn(serve_mesh_inbound(stream, peer_addr, conn_tx, rpc, conn_sd));
                            }
                            Err(e) => {
                                warn!("BrokerMesh accept error: {e}");
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });

        Ok(Arc::new(Self {
            local_addr,
            registry,
            peers: Mutex::new(HashMap::new()),
            inbound_tx,
            shutdown_tx,
            accept_task: Mutex::new(Some(accept_handle)),
        }))
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn subscribe(&self) -> broadcast::Receiver<MeshMsg> {
        self.inbound_tx.subscribe()
    }

    pub fn dispatch_local(&self, msg: MeshMsg) {
        let _ = self.inbound_tx.send(msg);
    }

    pub fn send_to_broker(&self, broker_id: i32, msg: &MeshMsg) {
        if broker_id == self.registry.local().broker_id {
            let _ = self.inbound_tx.send(msg.clone());
            return;
        }
        let Some(node) = self.registry.find_broker(broker_id) else {
            return;
        };
        let Some(addr) = node.mesh_addr() else {
            return;
        };
        let frame = msg.encode_framed();
        self.send_frame_to_addr(broker_id, addr, frame, msg.is_control());
    }

    pub fn broadcast_peers(&self, msg: &MeshMsg) {
        let local_id = self.registry.local().broker_id;
        let peers = self.registry.live_brokers();
        let is_control = msg.is_control();
        let mut encoded: Option<Bytes> = None;
        for peer in peers {
            if peer.broker_id == local_id {
                continue;
            }
            let Some(addr) = peer.mesh_addr() else {
                continue;
            };
            let frame = encoded.get_or_insert_with(|| msg.encode_framed()).clone();
            self.send_frame_to_addr(peer.broker_id, addr, frame, is_control);
        }
    }

    /// Enqueue a sequenced route delta (`SubRouteDelta` or `SharedRouteUpdate`) onto every live
    /// peer's bounded per-peer FIFO. Non-blocking: performs zero socket I/O and never spawns
    /// out-of-order tasks.
    pub fn broadcast_sequenced_route(&self, seq: u64, msg: &MeshMsg) {
        let local_id = self.registry.local().broker_id;
        let peers = self.registry.live_brokers();
        let mut encoded: Option<Bytes> = None;
        for peer in peers {
            if peer.broker_id == local_id {
                continue;
            }
            let Some(addr) = peer.mesh_addr() else {
                continue;
            };
            let frame = encoded.get_or_insert_with(|| msg.encode_framed()).clone();
            let mut guard = self.peers.lock();
            self.ensure_peer_pool_locked(&mut guard, peer.broker_id, addr);
            if let Some(pool) = guard.get(&peer.broker_id) {
                pool.enqueue_sequenced(seq, frame);
            }
        }
    }

    /// Clear stale pre-`snapshot_seq` frames and reset `NeedsResync` on `peer_broker_id`'s
    /// sequenced route FIFO while the owner captures a repair snapshot/proof at `snapshot_seq`.
    pub fn reset_peer_sequenced_for_repair(&self, peer_broker_id: i32, snapshot_seq: u64) {
        let guard = self.peers.lock();
        if let Some(pool) = guard.get(&peer_broker_id) {
            pool.reset_sequenced_for_repair(snapshot_seq);
        }
    }

    pub fn evict_peer(&self, broker_id: i32) {
        self.peers.lock().remove(&broker_id);
    }

    fn ensure_peer_pool_locked(
        &self,
        guard: &mut HashMap<i32, PeerSenderPool>,
        broker_id: i32,
        addr: String,
    ) {
        let needs_replace = guard.get(&broker_id).is_none_or(|p| p.addr != addr);
        if needs_replace {
            let local = self.registry.local();
            let pool = PeerSenderPool::spawn(
                addr,
                local.broker_id,
                local.incarnation_id,
                self.shutdown_tx.subscribe(),
            );
            guard.insert(broker_id, pool);
        }
    }

    fn send_frame_to_addr(&self, broker_id: i32, addr: String, frame: Bytes, is_control: bool) {
        let mut guard = self.peers.lock();
        self.ensure_peer_pool_locked(&mut guard, broker_id, addr);
        if let Some(pool) = guard.get(&broker_id) {
            pool.send(frame, is_control);
        }
    }

    pub async fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
        self.peers.lock().clear();
        let handle = self.accept_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
    }
}

async fn serve_mesh_inbound(
    mut stream: TcpStream,
    peer_addr: SocketAddr,
    inbound_tx: broadcast::Sender<MeshMsg>,
    sqs_rpc: Option<Arc<SqsPeerRpc>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut len_buf = [0u8; 4];
    loop {
        tokio::select! {
            res = stream.read_exact(&mut len_buf) => {
                match res {
                    Ok(_) => {}
                    Err(_) => break,
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
        }
        let body_len = u32::from_be_bytes(len_buf) as usize;
        if body_len == 0 || body_len > MAX_MESH_FRAME_BYTES {
            warn!("BrokerMesh invalid frame length {body_len} from {peer_addr}");
            break;
        }
        let mut body = vec![0u8; body_len];
        if stream.read_exact(&mut body).await.is_err() {
            break;
        }
        if body[0] == TAG_SQS_RPC_REQ {
            if let Some(rpc) = sqs_rpc {
                crate::sqs_peer::serve_connection(stream, body, rpc, shutdown_rx).await;
            }
            return;
        }
        if let Some(msg) = MeshMsg::decode_body(&body) {
            let _ = inbound_tx.send(msg);
        } else {
            warn!("BrokerMesh malformed frame from {peer_addr}");
        }
    }
}
