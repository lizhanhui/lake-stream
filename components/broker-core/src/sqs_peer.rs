//! HMAC-SHA256 authenticated, full-duplex multiplexed peer RPC for SQS owner-broker affinity.
//!
//! Multiplexes over the existing private `BrokerMesh` TCP listener (`mesh_port`) using a
//! dedicated per-peer connection pool (`2` lanes per peer), completely isolated from MQTT
//! `DirectPublish` and control frames. Every request and response frame is authenticated with
//! `LAKE_PS_RPC_KEY` (HMAC-SHA256) and bounded by a 30-second timestamp replay window.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::hmac;
use bytes::{BufMut, Bytes, BytesMut};
use log::debug;
use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::cluster::BrokerRegistry;

pub(crate) const TAG_SQS_RPC_REQ: u8 = 0x0E;
const TAG_SQS_RPC_RESP: u8 = 0x0F;

const RPC_LANES_PER_PEER: usize = 2;
const RPC_WRITE_QUEUE_CAP: usize = 512;
const MAX_RPC_FRAME_BYTES: usize = 32 * 1024 * 1024;
const HEADER_LEN: usize = 1 + 8 + 8 + 32; // tag + exchange_id + timestamp_ms + hmac-sha256
const REPLAY_WINDOW_MS: u64 = 30_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const RPC_TIMEOUT: Duration = Duration::from_secs(15);

pub type SqsRpcFuture = Pin<Box<dyn Future<Output = Bytes> + Send>>;
pub type SqsRpcHandler = Arc<dyn Fn(Bytes) -> SqsRpcFuture + Send + Sync>;

type PendingMap = Mutex<HashMap<u64, oneshot::Sender<Option<Bytes>>>>;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn compute_mac(key: &hmac::Key, tag: u8, exchange_id: u64, ts_ms: u64, payload: &[u8]) -> [u8; 32] {
    let mut ctx = hmac::Context::with_key(key);
    ctx.update(&[tag]);
    ctx.update(&exchange_id.to_be_bytes());
    ctx.update(&ts_ms.to_be_bytes());
    ctx.update(payload);
    let sig = ctx.sign();
    let mut out = [0u8; 32];
    out.copy_from_slice(sig.as_ref());
    out
}

fn verify_frame(key: &hmac::Key, expected_tag: u8, body: &[u8]) -> Option<(u64, Bytes)> {
    if body.len() < HEADER_LEN || body[0] != expected_tag {
        return None;
    }
    let exchange_id = u64::from_be_bytes(body[1..9].try_into().ok()?);
    let ts_ms = u64::from_be_bytes(body[9..17].try_into().ok()?);
    if now_ms().abs_diff(ts_ms) > REPLAY_WINDOW_MS {
        return None;
    }
    let sig = &body[17..49];
    let payload = &body[49..];
    let mut data = Vec::with_capacity(1 + 8 + 8 + payload.len());
    data.push(expected_tag);
    data.extend_from_slice(&exchange_id.to_be_bytes());
    data.extend_from_slice(&ts_ms.to_be_bytes());
    data.extend_from_slice(payload);
    hmac::verify(key, &data, sig).ok()?;
    Some((exchange_id, Bytes::copy_from_slice(payload)))
}

fn encode_frame(key: &hmac::Key, tag: u8, exchange_id: u64, payload: &[u8]) -> Bytes {
    let ts_ms = now_ms();
    let mac = compute_mac(key, tag, exchange_id, ts_ms, payload);
    let body_len = HEADER_LEN + payload.len();
    let mut buf = BytesMut::with_capacity(4 + body_len);
    buf.put_u32(body_len as u32);
    buf.put_u8(tag);
    buf.put_u64(exchange_id);
    buf.put_u64(ts_ms);
    buf.extend_from_slice(&mac);
    buf.extend_from_slice(payload);
    buf.freeze()
}

struct MuxLane {
    write_tx: mpsc::Sender<Bytes>,
    pending: Arc<PendingMap>,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

impl MuxLane {
    async fn connect(addr: &str, key: Arc<hmac::Key>) -> Option<Arc<Self>> {
        let stream = timeout(CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .ok()?
            .ok()?;
        let _ = stream.set_nodelay(true);
        let (mut reader, mut writer) = stream.into_split();
        let (write_tx, mut write_rx) = mpsc::channel::<Bytes>(RPC_WRITE_QUEUE_CAP);
        let pending: Arc<PendingMap> = Arc::new(Mutex::new(HashMap::new()));
        let alive = Arc::new(std::sync::atomic::AtomicBool::new(true));

        let alive_w = Arc::clone(&alive);
        let pending_w = Arc::clone(&pending);
        tokio::spawn(async move {
            while let Some(frame) = write_rx.recv().await {
                if writer.write_all(&frame).await.is_err() {
                    break;
                }
            }
            alive_w.store(false, Ordering::Release);
            let mut map = pending_w.lock();
            for (_, tx) in map.drain() {
                let _ = tx.send(None);
            }
        });

        let alive_r = Arc::clone(&alive);
        let pending_r = Arc::clone(&pending);
        tokio::spawn(async move {
            let mut len_buf = [0u8; 4];
            loop {
                if reader.read_exact(&mut len_buf).await.is_err() {
                    break;
                }
                let body_len = u32::from_be_bytes(len_buf) as usize;
                if !(HEADER_LEN..=MAX_RPC_FRAME_BYTES).contains(&body_len) {
                    break;
                }
                let mut body = vec![0u8; body_len];
                if reader.read_exact(&mut body).await.is_err() {
                    break;
                }
                let Some((exchange_id, payload)) = verify_frame(&key, TAG_SQS_RPC_RESP, &body)
                else {
                    break;
                };
                if let Some(tx) = pending_r.lock().remove(&exchange_id) {
                    let _ = tx.send(Some(payload));
                }
            }
            alive_r.store(false, Ordering::Release);
            let mut map = pending_r.lock();
            for (_, tx) in map.drain() {
                let _ = tx.send(None);
            }
        });

        Some(Arc::new(Self {
            write_tx,
            pending,
            alive,
        }))
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::Acquire) && !self.write_tx.is_closed()
    }
}

struct PeerRpcPool {
    addr: String,
    lanes: [tokio::sync::Mutex<Option<Arc<MuxLane>>>; RPC_LANES_PER_PEER],
    next: AtomicUsize,
}

impl PeerRpcPool {
    fn new(addr: String) -> Self {
        Self {
            addr,
            lanes: std::array::from_fn(|_| tokio::sync::Mutex::new(None)),
            next: AtomicUsize::new(0),
        }
    }

    async fn get_lane(&self, key: &Arc<hmac::Key>) -> Option<Arc<MuxLane>> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % RPC_LANES_PER_PEER;
        let mut slot = self.lanes[idx].lock().await;
        if let Some(lane) = slot.as_ref()
            && lane.is_alive()
        {
            return Some(Arc::clone(lane));
        }
        let fresh = MuxLane::connect(&self.addr, Arc::clone(key)).await?;
        *slot = Some(Arc::clone(&fresh));
        Some(fresh)
    }
}

/// Shared HMAC-authenticated SQS owner-broker peer RPC runtime.
pub struct SqsPeerRpc {
    key: Arc<hmac::Key>,
    registry: Arc<BrokerRegistry>,
    handler: RwLock<Option<SqsRpcHandler>>,
    pools: Mutex<HashMap<String, Arc<PeerRpcPool>>>,
    next_exchange: AtomicU64,
}

impl SqsPeerRpc {
    pub(crate) fn new(secret: &[u8], registry: Arc<BrokerRegistry>) -> Arc<Self> {
        let key = Arc::new(hmac::Key::new(hmac::HMAC_SHA256, secret));
        Arc::new(Self {
            key,
            registry,
            handler: RwLock::new(None),
            pools: Mutex::new(HashMap::new()),
            next_exchange: AtomicU64::new(1),
        })
    }

    /// Register the local SQS handler invoked when peers forward requests to this owner broker.
    pub fn register_handler(&self, handler: SqsRpcHandler) {
        *self.handler.write() = Some(handler);
    }

    /// Clear the local SQS handler on graceful SQS server shutdown.
    pub fn clear_handler(&self) {
        *self.handler.write() = None;
    }

    fn current_handler(&self) -> Option<SqsRpcHandler> {
        self.handler.read().clone()
    }

    /// Forward an authenticated SQS request payload to the peer broker owning `ps_endpoint`.
    ///
    /// Returns `None` when the owner is local, not SQS-enabled, unreachable, or times out —
    /// allowing the caller to fall back seamlessly to local execution.
    pub async fn call_owner(&self, ps_endpoint: &str, payload: Bytes) -> Option<Bytes> {
        let (_, mesh_addr) = self.registry.find_sqs_peer_by_ps_endpoint(ps_endpoint)?;
        self.call_addr(&mesh_addr, payload).await
    }

    async fn call_addr(&self, mesh_addr: &str, payload: Bytes) -> Option<Bytes> {
        let pool = {
            let mut guard = self.pools.lock();
            if let Some(p) = guard.get(mesh_addr) {
                Arc::clone(p)
            } else {
                let p = Arc::new(PeerRpcPool::new(mesh_addr.to_owned()));
                guard.insert(mesh_addr.to_owned(), Arc::clone(&p));
                p
            }
        };
        let lane = pool.get_lane(&self.key).await?;
        let exchange_id = self.next_exchange.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lane.pending.lock().insert(exchange_id, tx);
        let frame = encode_frame(&self.key, TAG_SQS_RPC_REQ, exchange_id, &payload);
        if lane.write_tx.send(frame).await.is_err() {
            lane.pending.lock().remove(&exchange_id);
            return None;
        }
        match timeout(RPC_TIMEOUT, rx).await {
            Ok(Ok(Some(resp))) => Some(resp),
            _ => {
                lane.pending.lock().remove(&exchange_id);
                None
            }
        }
    }

    pub(crate) fn evict_all(&self) {
        self.pools.lock().clear();
    }
}

/// Serve a dedicated full-duplex SQS peer RPC connection accepted on `BrokerMesh::mesh_port`.
pub(crate) async fn serve_connection(
    stream: TcpStream,
    first_body: Vec<u8>,
    rpc: Arc<SqsPeerRpc>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (mut reader, mut writer) = stream.into_split();
    let (resp_tx, mut resp_rx) = mpsc::channel::<Bytes>(RPC_WRITE_QUEUE_CAP);

    let writer_task = tokio::spawn(async move {
        while let Some(frame) = resp_rx.recv().await {
            if writer.write_all(&frame).await.is_err() {
                break;
            }
        }
    });

    if !dispatch_one(&first_body, &rpc, &resp_tx) {
        drop(resp_tx);
        let _ = writer_task.await;
        return;
    }

    let mut len_buf = [0u8; 4];
    loop {
        tokio::select! {
            res = reader.read_exact(&mut len_buf) => {
                if res.is_err() {
                    break;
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
        if !(HEADER_LEN..=MAX_RPC_FRAME_BYTES).contains(&body_len) {
            break;
        }
        let mut body = vec![0u8; body_len];
        if reader.read_exact(&mut body).await.is_err() {
            break;
        }
        if !dispatch_one(&body, &rpc, &resp_tx) {
            break;
        }
    }

    drop(resp_tx);
    let _ = writer_task.await;
}

fn dispatch_one(body: &[u8], rpc: &Arc<SqsPeerRpc>, resp_tx: &mpsc::Sender<Bytes>) -> bool {
    let Some((exchange_id, payload)) = verify_frame(&rpc.key, TAG_SQS_RPC_REQ, body) else {
        debug!("rejected unauthenticated or expired SQS peer RPC frame");
        return false;
    };
    let Some(handler) = rpc.current_handler() else {
        return false;
    };
    let key = Arc::clone(&rpc.key);
    let tx = resp_tx.clone();
    tokio::spawn(async move {
        let resp_payload = handler(payload).await;
        let frame = encode_frame(&key, TAG_SQS_RPC_RESP, exchange_id, &resp_payload);
        let _ = tx.send(frame).await;
    });
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[test]
    fn hmac_verify_rejects_tampered_payload_and_expired_timestamp() {
        let key = hmac::Key::new(
            hmac::HMAC_SHA256,
            b"0123456789abcdef0123456789abcdef0123456789abcdef",
        );
        let frame = encode_frame(&key, TAG_SQS_RPC_REQ, 7, b"hello");
        let body = &frame[4..];
        let (ex, payload) = verify_frame(&key, TAG_SQS_RPC_REQ, body).unwrap();
        assert_eq!(ex, 7);
        assert_eq!(payload.as_ref(), b"hello");

        // Tamper one payload byte -> rejected.
        let mut tampered = body.to_vec();
        *tampered.last_mut().unwrap() ^= 0xFF;
        assert!(verify_frame(&key, TAG_SQS_RPC_REQ, &tampered).is_none());

        // Wrong tag -> rejected.
        assert!(verify_frame(&key, TAG_SQS_RPC_RESP, body).is_none());

        // Expired timestamp (> 30s old) -> rejected even with valid HMAC.
        let stale_ts = now_ms().saturating_sub(REPLAY_WINDOW_MS + 5_000);
        let mac = compute_mac(&key, TAG_SQS_RPC_REQ, 9, stale_ts, b"old");
        let mut stale = Vec::new();
        stale.push(TAG_SQS_RPC_REQ);
        stale.extend_from_slice(&9u64.to_be_bytes());
        stale.extend_from_slice(&stale_ts.to_be_bytes());
        stale.extend_from_slice(&mac);
        stale.extend_from_slice(b"old");
        assert!(verify_frame(&key, TAG_SQS_RPC_REQ, &stale).is_none());
    }

    #[tokio::test]
    async fn authenticated_loopback_multiplexed_rpc_round_trip() {
        let key = Arc::new(hmac::Key::new(
            hmac::HMAC_SHA256,
            b"0123456789abcdef0123456789abcdef0123456789abcdef",
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let key_srv = Arc::clone(&key);
        let (sd_tx, mut sd_rx) = watch::channel(false);
        let srv = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut len_buf = [0u8; 4];
            let mut count = 0usize;
            while count < 16 {
                tokio::select! {
                    r = stream.read_exact(&mut len_buf) => { if r.is_err() { break; } }
                    _ = sd_rx.changed() => break,
                }
                let n = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; n];
                stream.read_exact(&mut body).await.unwrap();
                let (ex, payload) = verify_frame(&key_srv, TAG_SQS_RPC_REQ, &body).unwrap();
                let mut out = b"echo:".to_vec();
                out.extend_from_slice(&payload);
                let resp = encode_frame(&key_srv, TAG_SQS_RPC_RESP, ex, &out);
                stream.write_all(&resp).await.unwrap();
                count += 1;
            }
        });

        let lane = MuxLane::connect(&addr, Arc::clone(&key)).await.unwrap();
        let mut futs = Vec::new();
        for i in 0u64..16 {
            let lane = Arc::clone(&lane);
            let key = Arc::clone(&key);
            futs.push(tokio::spawn(async move {
                let (tx, rx) = oneshot::channel();
                lane.pending.lock().insert(i + 1, tx);
                let payload = format!("req-{i}");
                let frame = encode_frame(&key, TAG_SQS_RPC_REQ, i + 1, payload.as_bytes());
                lane.write_tx.send(frame).await.unwrap();
                let got = rx.await.unwrap().unwrap();
                assert_eq!(got.as_ref(), format!("echo:req-{i}").as_bytes());
            }));
        }
        for f in futs {
            f.await.unwrap();
        }
        let _ = sd_tx.send(true);
        let _ = srv.await;
    }
}
