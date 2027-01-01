//! Persistent `TCP_NODELAY` peer-to-peer `BrokerMesh` for stateless cluster coordination.
//!
//! Uses a dedicated control channel per peer (isolated from bulk `DirectPublish` traffic) so
//! subscription route deltas, snapshot resyncs, `KickSession`, and `AtgAdvance` frames are never
//! starved by QoS 0 data bursts.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::types::StreamId;
use log::{debug, info, warn};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;

use crate::cluster::BrokerRegistry;
use crate::errors::BrokerError;
use crate::record_batch::MqttRecordMetadata;
use crate::sqs_peer::{SqsPeerRpc, TAG_SQS_RPC_REQ};

const MESH_DATA_CONNS_PER_PEER: usize = 2;
const MESH_DATA_QUEUE_CAP: usize = 4096;
const MESH_CONTROL_QUEUE_CAP: usize = 8192;
const MAX_MESH_FRAME_BYTES: usize = 32 * 1024 * 1024; // 32 MiB
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

const TAG_SUB_ROUTE_DELTA: u8 = 0x01;
const TAG_SUB_ROUTE_DIGEST: u8 = 0x02;
const TAG_DIRECT_PUBLISH: u8 = 0x03;
const TAG_STREAM_ADVANCE: u8 = 0x04;
const TAG_KICK_SESSION: u8 = 0x05;
const TAG_ATG_ADVANCE: u8 = 0x06;
const TAG_BINDING_INVALIDATE: u8 = 0x07;
const TAG_SHARED_ROUTE_UPDATE: u8 = 0x09;
const TAG_SHARED_DELIVER: u8 = 0x0A;
const TAG_SUB_ROUTE_SNAPSHOT_REQ: u8 = 0x0B;
const TAG_SUB_ROUTE_SNAPSHOT: u8 = 0x0C;
const TAG_PARTITION_HWM_ADVANCE: u8 = 0x0D;

/// Typed peer-to-peer message exchanged over [`BrokerMesh`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MeshMsg {
    SubRouteDelta {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        added: Vec<String>,
        removed: Vec<String>,
    },
    SubRouteDigest {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        crc32: u32,
    },
    SubRouteSnapshotRequest {
        requester_broker_id: i32,
        target_broker_id: i32,
        target_incarnation_id: u64,
    },
    SubRouteSnapshot {
        broker_id: i32,
        incarnation_id: u64,
        seq: u64,
        filters: Vec<String>,
    },
    DirectPublish {
        topic: String,
        payload: Bytes,
        meta: MqttRecordMetadata,
    },
    StreamAdvance {
        stream_id: StreamId,
        routing_topic: String,
        base_offset: u64,
        next_offset: u64,
        inline_batch: Option<Bytes>,
    },
    KickSession {
        client_id: String,
        target_incarnation_id: u64,
        target_conn_id: u64,
        new_kv_revision: u64,
        reason_code: u8,
    },
    AtgAdvance {
        min_epoch: u64,
    },
    BindingInvalidate,
    SharedRouteUpdate {
        broker_id: i32,
        incarnation_id: u64,
        share_group: String,
        filter: String,
        local_members: u32,
    },
    SharedDeliver {
        share_group: String,
        filter: String,
        topic: String,
        payload: Bytes,
        meta: MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
    },
    /// Lightweight cross-broker wakeup for long-polling Kafka `Fetch` consumers (`< 1 ms`).
    PartitionHwmAdvance {
        stream_id: StreamId,
        new_hwm: u64,
    },
}

impl MeshMsg {
    /// Returns `true` if this message should travel over the dedicated control channel rather
    /// than the bulk data shards.
    #[inline]
    pub fn is_control(&self) -> bool {
        !matches!(
            self,
            MeshMsg::DirectPublish { .. }
                | MeshMsg::StreamAdvance { .. }
                | MeshMsg::SharedDeliver { .. }
                | MeshMsg::PartitionHwmAdvance { .. }
        )
    }

    /// Encode a framed wire message: `[frame_len: u32 BE][msg_type: u8][flags: u8][body...]`.
    pub fn encode_framed(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(64);
        buf.put_u32(0); // placeholder frame_len
        match self {
            MeshMsg::SubRouteDelta {
                broker_id,
                incarnation_id,
                seq,
                added,
                removed,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_DELTA);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                put_string_vec(&mut buf, added);
                put_string_vec(&mut buf, removed);
            }
            MeshMsg::SubRouteDigest {
                broker_id,
                incarnation_id,
                seq,
                crc32,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_DIGEST);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                buf.put_u32(*crc32);
            }
            MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id,
                target_broker_id,
                target_incarnation_id,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_SNAPSHOT_REQ);
                buf.put_u8(0);
                buf.put_i32(*requester_broker_id);
                buf.put_i32(*target_broker_id);
                buf.put_u64(*target_incarnation_id);
            }
            MeshMsg::SubRouteSnapshot {
                broker_id,
                incarnation_id,
                seq,
                filters,
            } => {
                buf.put_u8(TAG_SUB_ROUTE_SNAPSHOT);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                buf.put_u64(*seq);
                put_string_vec(&mut buf, filters);
            }
            MeshMsg::DirectPublish {
                topic,
                payload,
                meta,
            } => {
                buf.put_u8(TAG_DIRECT_PUBLISH);
                buf.put_u8(0);
                put_str_u16(&mut buf, topic);
                put_bytes_u32(&mut buf, payload);
                let meta_bytes = meta.encode();
                put_bytes_u32(&mut buf, &meta_bytes);
            }
            MeshMsg::StreamAdvance {
                stream_id,
                routing_topic,
                base_offset,
                next_offset,
                inline_batch,
            } => {
                buf.put_u8(TAG_STREAM_ADVANCE);
                buf.put_u8(u8::from(inline_batch.is_some()));
                buf.put_u32(stream_id.0);
                put_str_u16(&mut buf, routing_topic);
                buf.put_u64(*base_offset);
                buf.put_u64(*next_offset);
                if let Some(batch) = inline_batch {
                    put_bytes_u32(&mut buf, batch);
                }
            }
            MeshMsg::KickSession {
                client_id,
                target_incarnation_id,
                target_conn_id,
                new_kv_revision,
                reason_code,
            } => {
                buf.put_u8(TAG_KICK_SESSION);
                buf.put_u8(*reason_code);
                put_str_u16(&mut buf, client_id);
                buf.put_u64(*target_incarnation_id);
                buf.put_u64(*target_conn_id);
                buf.put_u64(*new_kv_revision);
            }
            MeshMsg::AtgAdvance { min_epoch } => {
                buf.put_u8(TAG_ATG_ADVANCE);
                buf.put_u8(0);
                buf.put_u64(*min_epoch);
            }
            MeshMsg::BindingInvalidate => {
                buf.put_u8(TAG_BINDING_INVALIDATE);
                buf.put_u8(0);
            }
            MeshMsg::SharedRouteUpdate {
                broker_id,
                incarnation_id,
                share_group,
                filter,
                local_members,
            } => {
                buf.put_u8(TAG_SHARED_ROUTE_UPDATE);
                buf.put_u8(0);
                buf.put_i32(*broker_id);
                buf.put_u64(*incarnation_id);
                put_str_u16(&mut buf, share_group);
                put_str_u16(&mut buf, filter);
                buf.put_u32(*local_members);
            }
            MeshMsg::SharedDeliver {
                share_group,
                filter,
                topic,
                payload,
                meta,
                stream_origin,
            } => {
                buf.put_u8(TAG_SHARED_DELIVER);
                buf.put_u8(u8::from(stream_origin.is_some()));
                put_str_u16(&mut buf, share_group);
                put_str_u16(&mut buf, filter);
                put_str_u16(&mut buf, topic);
                put_bytes_u32(&mut buf, payload);
                let meta_bytes = meta.encode();
                put_bytes_u32(&mut buf, &meta_bytes);
                if let Some((sid, off)) = stream_origin {
                    buf.put_u32(sid.0);
                    buf.put_u64(*off);
                }
            }
            MeshMsg::PartitionHwmAdvance { stream_id, new_hwm } => {
                buf.put_u8(TAG_PARTITION_HWM_ADVANCE);
                buf.put_u8(0);
                buf.put_u32(stream_id.0);
                buf.put_u64(*new_hwm);
            }
        }
        let body_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&body_len.to_be_bytes());
        buf.freeze()
    }

    /// Decode a frame body (excluding the leading 4-byte `frame_len`).
    pub fn decode_body(mut src: &[u8]) -> Option<Self> {
        if src.len() < 2 {
            return None;
        }
        let tag = src[0];
        let flags = src[1];
        src = &src[2..];
        match tag {
            TAG_SUB_ROUTE_DELTA => {
                let broker_id = take_i32(&mut src)?;
                let incarnation_id = take_u64(&mut src)?;
                let seq = take_u64(&mut src)?;
                let added = take_string_vec(&mut src)?;
                let removed = take_string_vec(&mut src)?;
                Some(MeshMsg::SubRouteDelta {
                    broker_id,
                    incarnation_id,
                    seq,
                    added,
                    removed,
                })
            }
            TAG_SUB_ROUTE_DIGEST => Some(MeshMsg::SubRouteDigest {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                crc32: take_u32(&mut src)?,
            }),
            TAG_SUB_ROUTE_SNAPSHOT_REQ => Some(MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id: take_i32(&mut src)?,
                target_broker_id: take_i32(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
            }),
            TAG_SUB_ROUTE_SNAPSHOT => Some(MeshMsg::SubRouteSnapshot {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                seq: take_u64(&mut src)?,
                filters: take_string_vec(&mut src)?,
            }),
            TAG_DIRECT_PUBLISH => {
                let topic = take_str_u16(&mut src)?;
                let payload = take_bytes_u32(&mut src)?;
                let meta_raw = take_bytes_u32(&mut src)?;
                let meta = MqttRecordMetadata::decode(&meta_raw)?;
                Some(MeshMsg::DirectPublish {
                    topic,
                    payload,
                    meta,
                })
            }
            TAG_STREAM_ADVANCE => {
                let stream_id = StreamId(take_u32(&mut src)?);
                let routing_topic = take_str_u16(&mut src)?;
                let base_offset = take_u64(&mut src)?;
                let next_offset = take_u64(&mut src)?;
                let inline_batch = if flags != 0 {
                    Some(take_bytes_u32(&mut src)?)
                } else {
                    None
                };
                Some(MeshMsg::StreamAdvance {
                    stream_id,
                    routing_topic,
                    base_offset,
                    next_offset,
                    inline_batch,
                })
            }
            TAG_KICK_SESSION => Some(MeshMsg::KickSession {
                client_id: take_str_u16(&mut src)?,
                target_incarnation_id: take_u64(&mut src)?,
                target_conn_id: take_u64(&mut src)?,
                new_kv_revision: take_u64(&mut src)?,
                reason_code: flags,
            }),
            TAG_ATG_ADVANCE => Some(MeshMsg::AtgAdvance {
                min_epoch: take_u64(&mut src)?,
            }),
            TAG_BINDING_INVALIDATE => Some(MeshMsg::BindingInvalidate),
            TAG_SHARED_ROUTE_UPDATE => Some(MeshMsg::SharedRouteUpdate {
                broker_id: take_i32(&mut src)?,
                incarnation_id: take_u64(&mut src)?,
                share_group: take_str_u16(&mut src)?,
                filter: take_str_u16(&mut src)?,
                local_members: take_u32(&mut src)?,
            }),
            TAG_SHARED_DELIVER => {
                let share_group = take_str_u16(&mut src)?;
                let filter = take_str_u16(&mut src)?;
                let topic = take_str_u16(&mut src)?;
                let payload = take_bytes_u32(&mut src)?;
                let meta_raw = take_bytes_u32(&mut src)?;
                let meta = MqttRecordMetadata::decode(&meta_raw)?;
                let stream_origin = if flags != 0 {
                    let sid = StreamId(take_u32(&mut src)?);
                    let off = take_u64(&mut src)?;
                    Some((sid, off))
                } else {
                    None
                };
                Some(MeshMsg::SharedDeliver {
                    share_group,
                    filter,
                    topic,
                    payload,
                    meta,
                    stream_origin,
                })
            }
            TAG_PARTITION_HWM_ADVANCE => Some(MeshMsg::PartitionHwmAdvance {
                stream_id: StreamId(take_u32(&mut src)?),
                new_hwm: take_u64(&mut src)?,
            }),
            _ => None,
        }
    }
}

struct PeerSenderPool {
    addr: String,
    control_tx: mpsc::Sender<Bytes>,
    data_shards: Vec<mpsc::Sender<Bytes>>,
    rr: AtomicUsize,
}

impl PeerSenderPool {
    fn spawn(addr: String, shutdown_rx: watch::Receiver<bool>) -> Self {
        let control_tx =
            spawn_peer_writer(addr.clone(), MESH_CONTROL_QUEUE_CAP, shutdown_rx.clone());
        let mut data_shards = Vec::with_capacity(MESH_DATA_CONNS_PER_PEER);
        for _ in 0..MESH_DATA_CONNS_PER_PEER {
            data_shards.push(spawn_peer_writer(
                addr.clone(),
                MESH_DATA_QUEUE_CAP,
                shutdown_rx.clone(),
            ));
        }
        Self {
            addr,
            control_tx,
            data_shards,
            rr: AtomicUsize::new(0),
        }
    }

    fn send(&self, frame: Bytes, is_control: bool) {
        if is_control {
            if let Err(mpsc::error::TrySendError::Full(f)) = self.control_tx.try_send(frame) {
                // Control channel saturated: spawn async send so route deltas / kicks aren't dropped.
                let tx = self.control_tx.clone();
                tokio::spawn(async move {
                    let _ = tx.send(f).await;
                });
            }
        } else {
            let idx = self.rr.fetch_add(1, Ordering::Relaxed) % self.data_shards.len();
            if let Err(mpsc::error::TrySendError::Full(f)) = self.data_shards[idx].try_send(frame) {
                let tx = self.data_shards[idx].clone();
                tokio::spawn(async move {
                    let _ = tokio::time::timeout(Duration::from_secs(2), tx.send(f)).await;
                });
            }
        }
    }
}

fn spawn_peer_writer(
    peer_addr: String,
    cap: usize,
    mut sd: watch::Receiver<bool>,
) -> mpsc::Sender<Bytes> {
    let (tx, mut rx) = mpsc::channel::<Bytes>(cap);
    tokio::spawn(async move {
        let mut stream: Option<TcpStream> = None;
        loop {
            let frame = tokio::select! {
                maybe = rx.recv() => match maybe {
                    Some(f) => f,
                    None => break,
                },
                _ = sd.changed() => {
                    if *sd.borrow() {
                        break;
                    }
                    continue;
                }
            };
            if stream.is_none() {
                match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&peer_addr)).await {
                    Ok(Ok(s)) => {
                        let _ = s.set_nodelay(true);
                        stream = Some(s);
                    }
                    Ok(Err(e)) => {
                        debug!("mesh connect to {peer_addr} failed: {e}");
                        continue;
                    }
                    Err(_) => {
                        debug!("mesh connect to {peer_addr} timed out");
                        continue;
                    }
                }
            }
            if let Some(ref mut s) = stream
                && let Err(e) = s.write_all(&frame).await
            {
                debug!("mesh write to {peer_addr} failed: {e}");
                stream = None;
                if let Ok(Ok(mut fresh)) =
                    tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&peer_addr)).await
                {
                    let _ = fresh.set_nodelay(true);
                    if fresh.write_all(&frame).await.is_ok() {
                        stream = Some(fresh);
                    }
                }
            }
        }
    });
    tx
}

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
            "lake-broker BrokerMesh listening on {local_addr} (broker_id={})",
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

    pub fn evict_peer(&self, broker_id: i32) {
        self.peers.lock().remove(&broker_id);
    }

    fn send_frame_to_addr(&self, broker_id: i32, addr: String, frame: Bytes, is_control: bool) {
        let mut guard = self.peers.lock();
        let needs_replace = guard.get(&broker_id).is_none_or(|p| p.addr != addr);
        if needs_replace {
            let pool = PeerSenderPool::spawn(addr, self.shutdown_tx.subscribe());
            guard.insert(broker_id, pool);
        }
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

fn put_str_u16(buf: &mut BytesMut, s: &str) {
    let len = s.len().min(u16::MAX as usize);
    buf.put_u16(len as u16);
    buf.extend_from_slice(&s.as_bytes()[..len]);
}

fn put_bytes_u32(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32(b.len() as u32);
    buf.extend_from_slice(b);
}

fn put_string_vec(buf: &mut BytesMut, items: &[String]) {
    buf.put_u32(items.len() as u32);
    for s in items {
        put_str_u16(buf, s);
    }
}

fn take_u32(src: &mut &[u8]) -> Option<u32> {
    if src.len() < 4 {
        return None;
    }
    let v = u32::from_be_bytes(src[..4].try_into().ok()?);
    *src = &src[4..];
    Some(v)
}

fn take_i32(src: &mut &[u8]) -> Option<i32> {
    take_u32(src).map(|v| v as i32)
}

fn take_u64(src: &mut &[u8]) -> Option<u64> {
    if src.len() < 8 {
        return None;
    }
    let v = u64::from_be_bytes(src[..8].try_into().ok()?);
    *src = &src[8..];
    Some(v)
}

fn take_str_u16(src: &mut &[u8]) -> Option<String> {
    if src.len() < 2 {
        return None;
    }
    let len = u16::from_be_bytes(src[..2].try_into().ok()?) as usize;
    *src = &src[2..];
    if src.len() < len {
        return None;
    }
    let s = std::str::from_utf8(&src[..len]).ok()?.to_string();
    *src = &src[len..];
    Some(s)
}

fn take_bytes_u32(src: &mut &[u8]) -> Option<Bytes> {
    let len = take_u32(src)? as usize;
    if src.len() < len {
        return None;
    }
    let b = Bytes::copy_from_slice(&src[..len]);
    *src = &src[len..];
    Some(b)
}

fn take_string_vec(src: &mut &[u8]) -> Option<Vec<String>> {
    let count = take_u32(src)? as usize;
    let mut out = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        out.push(take_str_u16(src)?);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mesh_msg_round_trip_all_variants() {
        let msgs = vec![
            MeshMsg::SubRouteDelta {
                broker_id: 2,
                incarnation_id: 99,
                seq: 7,
                added: vec!["sensors/+/temp".into()],
                removed: vec!["old/#".into()],
            },
            MeshMsg::SubRouteDigest {
                broker_id: 2,
                incarnation_id: 99,
                seq: 7,
                crc32: 0xDEAD_BEEF,
            },
            MeshMsg::SubRouteSnapshotRequest {
                requester_broker_id: 1,
                target_broker_id: 2,
                target_incarnation_id: 99,
            },
            MeshMsg::SubRouteSnapshot {
                broker_id: 2,
                incarnation_id: 99,
                seq: 8,
                filters: vec!["a/#".into(), "b/+".into()],
            },
            MeshMsg::DirectPublish {
                topic: "sensors/f1/temp".into(),
                payload: Bytes::from_static(b"22.5"),
                meta: MqttRecordMetadata {
                    qos: 0,
                    retain: false,
                    publisher_client_id: Some("pub-1".into()),
                    ..Default::default()
                },
            },
            MeshMsg::StreamAdvance {
                stream_id: StreamId(42),
                routing_topic: "devices/v42/cmd".into(),
                base_offset: 100,
                next_offset: 105,
                inline_batch: Some(Bytes::from_static(b"batch")),
            },
            MeshMsg::KickSession {
                client_id: "dev-9".into(),
                target_incarnation_id: 5,
                target_conn_id: u64::MAX,
                new_kv_revision: 42,
                reason_code: 0x8E,
            },
            MeshMsg::AtgAdvance { min_epoch: 12 },
            MeshMsg::BindingInvalidate,
            MeshMsg::SharedRouteUpdate {
                broker_id: 1,
                incarnation_id: 11,
                share_group: "workers".into(),
                filter: "jobs/#".into(),
                local_members: 4,
            },
            MeshMsg::SharedDeliver {
                share_group: "workers".into(),
                filter: "jobs/#".into(),
                topic: "jobs/1".into(),
                payload: Bytes::from_static(b"ok"),
                meta: MqttRecordMetadata::default(),
                stream_origin: Some((StreamId(7), 99)),
            },
            MeshMsg::PartitionHwmAdvance {
                stream_id: StreamId(9),
                new_hwm: 420,
            },
        ];

        for msg in msgs {
            let framed = msg.encode_framed();
            let len = u32::from_be_bytes(framed[..4].try_into().unwrap()) as usize;
            assert_eq!(len, framed.len() - 4);
            let decoded = MeshMsg::decode_body(&framed[4..]).expect("decode");
            assert_eq!(decoded, msg);
        }
    }
}
