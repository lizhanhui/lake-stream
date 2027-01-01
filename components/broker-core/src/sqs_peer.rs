//! HMAC-SHA256 authenticated, full-duplex multiplexed peer RPC for SQS owner-broker affinity.
//!
//! Multiplexes over the existing private `BrokerMesh` TCP listener (`mesh_port`) using a
//! dedicated per-peer connection pool (`2` lanes per peer), completely isolated from MQTT
//! `DirectPublish` and control frames. Every request and response frame is authenticated with
//! `LAKE_PS_RPC_KEY` (HMAC-SHA256), bounded by a 30-second timestamp replay window, carries an
//! end-to-end deadline, and enforces strict byte and handler concurrency limits.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_lc_rs::hmac;
use bytes::{BufMut, Bytes, BytesMut};
use log::debug;
use parking_lot::{Mutex, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::time::timeout;

use crate::cluster::BrokerRegistry;

pub(crate) const TAG_SQS_RPC_REQ: u8 = 0x0E;
const TAG_SQS_RPC_RESP: u8 = 0x0F;

const RESP_STATUS_COMPLETED: u8 = 1;
const RESP_STATUS_REJECTED_BEFORE_EXEC: u8 = 2;

const RPC_LANES_PER_PEER: usize = 2;
const RPC_WRITE_QUEUE_CAP: usize = 256;
const MAX_RPC_FRAME_BYTES: usize = 32 * 1024 * 1024;
const MAX_QUEUED_BYTES_PER_CONN: usize = 16 * 1024 * 1024;
const MAX_INBOUND_HANDLERS_PER_CONN: usize = 64;
const MAX_INBOUND_HANDLERS_GLOBAL: usize = 512;
// tag (1) + exchange_id (8) + timestamp_ms (8) + deadline_ms (8) + hmac-sha256 (32)
const HEADER_LEN: usize = 1 + 8 + 8 + 8 + 32;
const REPLAY_WINDOW_MS: u64 = 30_000;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const SOCKET_WRITE_TIMEOUT: Duration = Duration::from_secs(5);

/// Result of a handler invocation on the receiving owner broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqsRpcReply {
    /// Request was executed (or returned a definitive protocol error) and produced `payload`.
    Completed(Bytes),
    /// Owner broker rejected the request BEFORE performing any state mutation
    /// (e.g., not ready, stale range owner, or empty long-poll requiring local park).
    RejectedBeforeExecution,
}

/// Caller-visible outcome of forwarding an SQS request to a peer owner broker.
///
/// Only `NotSent` and `RejectedBeforeExecution` guarantee that the peer executed nothing
/// and therefore permit safe local fallback. `UnknownOutcome` MUST NOT trigger local
/// re-execution because the peer may have already committed the mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerCallOutcome {
    /// Frame was never written to the peer TCP socket (no eligible peer, connect failed,
    /// backpressure cap hit before enqueue, or deadline already expired).
    NotSent,
    /// Peer explicitly rejected the request prior to executing any mutation.
    RejectedBeforeExecution,
    /// Peer completed execution and returned an authenticated payload.
    Completed(Bytes),
    /// Request was written (or may have been written) to the peer TCP socket, and the
    /// reply was lost, timed out, or failed authentication. Caller MUST NOT fall back locally.
    UnknownOutcome,
}

pub type SqsRpcFuture = Pin<Box<dyn Future<Output = SqsRpcReply> + Send>>;
pub type SqsRpcHandler = Arc<dyn Fn(Bytes, u64) -> SqsRpcFuture + Send + Sync>;

struct PendingEntry {
    tx: oneshot::Sender<PeerCallOutcome>,
    dispatched: Arc<AtomicBool>,
}

type PendingMap = Mutex<HashMap<u64, PendingEntry>>;

struct OutboundFrame {
    frame: Bytes,
    dispatched: Arc<AtomicBool>,
    _byte_permit: OwnedSemaphorePermit,
}

struct ServerResponseFrame {
    frame: Bytes,
    _byte_permit: OwnedSemaphorePermit,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn compute_mac(
    key: &hmac::Key,
    tag: u8,
    exchange_id: u64,
    ts_ms: u64,
    deadline_ms: u64,
    payload: &[u8],
) -> [u8; 32] {
    let mut ctx = hmac::Context::with_key(key);
    ctx.update(&[tag]);
    ctx.update(&exchange_id.to_be_bytes());
    ctx.update(&ts_ms.to_be_bytes());
    ctx.update(&deadline_ms.to_be_bytes());
    ctx.update(payload);
    let sig = ctx.sign();
    let mut out = [0u8; 32];
    out.copy_from_slice(sig.as_ref());
    out
}

fn verify_frame(key: &hmac::Key, expected_tag: u8, body: &[u8]) -> Option<(u64, u64, Bytes)> {
    if body.len() < HEADER_LEN || body[0] != expected_tag {
        return None;
    }
    let exchange_id = u64::from_be_bytes(body[1..9].try_into().ok()?);
    let ts_ms = u64::from_be_bytes(body[9..17].try_into().ok()?);
    let deadline_ms = u64::from_be_bytes(body[17..25].try_into().ok()?);
    if now_ms().abs_diff(ts_ms) > REPLAY_WINDOW_MS {
        return None;
    }
    let sig = &body[25..57];
    let payload = &body[57..];
    let mut data = Vec::with_capacity(1 + 8 + 8 + 8 + payload.len());
    data.push(expected_tag);
    data.extend_from_slice(&exchange_id.to_be_bytes());
    data.extend_from_slice(&ts_ms.to_be_bytes());
    data.extend_from_slice(&deadline_ms.to_be_bytes());
    data.extend_from_slice(payload);
    hmac::verify(key, &data, sig).ok()?;
    Some((exchange_id, deadline_ms, Bytes::copy_from_slice(payload)))
}

fn encode_frame(
    key: &hmac::Key,
    tag: u8,
    exchange_id: u64,
    deadline_ms: u64,
    payload: &[u8],
) -> Bytes {
    let ts_ms = now_ms();
    let mac = compute_mac(key, tag, exchange_id, ts_ms, deadline_ms, payload);
    let body_len = HEADER_LEN + payload.len();
    let mut buf = BytesMut::with_capacity(4 + body_len);
    buf.put_u32(body_len as u32);
    buf.put_u8(tag);
    buf.put_u64(exchange_id);
    buf.put_u64(ts_ms);
    buf.put_u64(deadline_ms);
    buf.extend_from_slice(&mac);
    buf.extend_from_slice(payload);
    buf.freeze()
}

fn encode_response_payload(reply: SqsRpcReply) -> Vec<u8> {
    match reply {
        SqsRpcReply::Completed(payload) => {
            let mut out = Vec::with_capacity(1 + payload.len());
            out.push(RESP_STATUS_COMPLETED);
            out.extend_from_slice(&payload);
            out
        }
        SqsRpcReply::RejectedBeforeExecution => vec![RESP_STATUS_REJECTED_BEFORE_EXEC],
    }
}

fn decode_response_payload(payload: Bytes) -> PeerCallOutcome {
    match payload.first().copied() {
        Some(RESP_STATUS_COMPLETED) => PeerCallOutcome::Completed(payload.slice(1..)),
        Some(RESP_STATUS_REJECTED_BEFORE_EXEC) => PeerCallOutcome::RejectedBeforeExecution,
        _ => PeerCallOutcome::UnknownOutcome,
    }
}

fn fail_all_pending(pending: &PendingMap) {
    let mut map = pending.lock();
    for (_, entry) in map.drain() {
        let outcome = if entry.dispatched.load(Ordering::Acquire) {
            PeerCallOutcome::UnknownOutcome
        } else {
            PeerCallOutcome::NotSent
        };
        let _ = entry.tx.send(outcome);
    }
}

/// RAII guard removing a pending exchange entry if the caller future is cancelled/dropped.
struct PendingCleanupGuard {
    pending: Arc<PendingMap>,
    exchange_id: u64,
    active: bool,
}

impl PendingCleanupGuard {
    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for PendingCleanupGuard {
    fn drop(&mut self) {
        if self.active {
            self.pending.lock().remove(&self.exchange_id);
        }
    }
}

struct MuxLane {
    write_tx: mpsc::Sender<OutboundFrame>,
    queued_bytes: Arc<Semaphore>,
    pending: Arc<PendingMap>,
    alive: Arc<AtomicBool>,
}

impl MuxLane {
    async fn connect(
        addr: &str,
        key: Arc<hmac::Key>,
        connect_timeout: Duration,
    ) -> Option<Arc<Self>> {
        let stream = timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .ok()?
            .ok()?;
        let _ = stream.set_nodelay(true);
        let (mut reader, mut writer) = stream.into_split();
        let (write_tx, mut write_rx) = mpsc::channel::<OutboundFrame>(RPC_WRITE_QUEUE_CAP);
        let queued_bytes = Arc::new(Semaphore::new(MAX_QUEUED_BYTES_PER_CONN));
        let pending: Arc<PendingMap> = Arc::new(Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));

        let alive_w = Arc::clone(&alive);
        let pending_w = Arc::clone(&pending);
        tokio::spawn(async move {
            while let Some(item) = write_rx.recv().await {
                // Mark dispatched immediately before writing to TCP: once a single byte
                // may leave the socket, any subsequent transport failure is ambiguous.
                item.dispatched.store(true, Ordering::Release);
                if !matches!(
                    timeout(SOCKET_WRITE_TIMEOUT, writer.write_all(&item.frame)).await,
                    Ok(Ok(()))
                ) {
                    break;
                }
            }
            alive_w.store(false, Ordering::Release);
            fail_all_pending(&pending_w);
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
                let Some((exchange_id, _deadline, payload)) =
                    verify_frame(&key, TAG_SQS_RPC_RESP, &body)
                else {
                    break;
                };
                if let Some(entry) = pending_r.lock().remove(&exchange_id) {
                    let _ = entry.tx.send(decode_response_payload(payload));
                }
            }
            alive_r.store(false, Ordering::Release);
            fail_all_pending(&pending_r);
        });

        Some(Arc::new(Self {
            write_tx,
            queued_bytes,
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

    async fn get_lane(&self, key: &Arc<hmac::Key>, max_wait: Duration) -> Option<Arc<MuxLane>> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % RPC_LANES_PER_PEER;
        let mut slot = self.lanes[idx].lock().await;
        if let Some(lane) = slot.as_ref()
            && lane.is_alive()
        {
            return Some(Arc::clone(lane));
        }
        let fresh =
            MuxLane::connect(&self.addr, Arc::clone(key), CONNECT_TIMEOUT.min(max_wait)).await?;
        *slot = Some(Arc::clone(&fresh));
        Some(fresh)
    }
}

/// Shared HMAC-authenticated SQS owner-broker peer RPC runtime.
pub struct SqsPeerRpc {
    key: Arc<hmac::Key>,
    registry: Arc<BrokerRegistry>,
    handler: RwLock<Option<SqsRpcHandler>>,
    global_handlers: Arc<Semaphore>,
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
            global_handlers: Arc::new(Semaphore::new(MAX_INBOUND_HANDLERS_GLOBAL)),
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

    /// Forward an authenticated SQS request payload to the peer broker owning `ps_endpoint`,
    /// bounded by the caller-propagated Unix-ms `deadline_ms`.
    pub async fn call_owner(
        &self,
        ps_endpoint: &str,
        payload: Bytes,
        deadline_ms: u64,
    ) -> PeerCallOutcome {
        let Some((_, mesh_addr)) = self.registry.find_sqs_peer_by_ps_endpoint(ps_endpoint) else {
            return PeerCallOutcome::NotSent;
        };
        self.call_addr(&mesh_addr, payload, deadline_ms).await
    }

    async fn call_addr(
        &self,
        mesh_addr: &str,
        payload: Bytes,
        deadline_ms: u64,
    ) -> PeerCallOutcome {
        let rem_ms = deadline_ms.saturating_sub(now_ms());
        if rem_ms == 0 {
            return PeerCallOutcome::NotSent;
        }
        let frame_bytes = 4 + HEADER_LEN + payload.len();
        if frame_bytes > MAX_RPC_FRAME_BYTES || frame_bytes > MAX_QUEUED_BYTES_PER_CONN {
            return PeerCallOutcome::NotSent;
        }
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
        let Some(lane) = pool
            .get_lane(&self.key, Duration::from_millis(rem_ms))
            .await
        else {
            return PeerCallOutcome::NotSent;
        };
        let Ok(byte_permit) =
            Arc::clone(&lane.queued_bytes).try_acquire_many_owned(frame_bytes as u32)
        else {
            return PeerCallOutcome::NotSent;
        };

        let exchange_id = self.next_exchange.fetch_add(1, Ordering::Relaxed);
        let dispatched = Arc::new(AtomicBool::new(false));
        let (tx, rx) = oneshot::channel();
        lane.pending.lock().insert(
            exchange_id,
            PendingEntry {
                tx,
                dispatched: Arc::clone(&dispatched),
            },
        );
        let mut cleanup = PendingCleanupGuard {
            pending: Arc::clone(&lane.pending),
            exchange_id,
            active: true,
        };

        let frame = encode_frame(
            &self.key,
            TAG_SQS_RPC_REQ,
            exchange_id,
            deadline_ms,
            &payload,
        );
        let outbound = OutboundFrame {
            frame,
            dispatched: Arc::clone(&dispatched),
            _byte_permit: byte_permit,
        };
        if lane.write_tx.try_send(outbound).is_err() {
            // Queue full or closed before writer ever saw the frame -> guaranteed NotSent.
            return PeerCallOutcome::NotSent;
        }

        let remaining = Duration::from_millis(deadline_ms.saturating_sub(now_ms()).max(1));
        match timeout(remaining, rx).await {
            Ok(Ok(outcome)) => {
                cleanup.disarm();
                outcome
            }
            _ => {
                // On timeout or channel drop: if writer never started writing to TCP,
                // non-execution is still guaranteed; otherwise outcome is ambiguous.
                if dispatched.load(Ordering::Acquire) {
                    PeerCallOutcome::UnknownOutcome
                } else {
                    PeerCallOutcome::NotSent
                }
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
    serve_connection_with_limits(
        stream,
        first_body,
        rpc,
        shutdown_rx.clone(),
        MAX_QUEUED_BYTES_PER_CONN,
        MAX_INBOUND_HANDLERS_PER_CONN,
        SOCKET_WRITE_TIMEOUT,
    )
    .await;
    let _ = &mut shutdown_rx;
}

async fn serve_connection_with_limits(
    stream: TcpStream,
    first_body: Vec<u8>,
    rpc: Arc<SqsPeerRpc>,
    mut shutdown_rx: watch::Receiver<bool>,
    max_queued_bytes: usize,
    max_conn_handlers: usize,
    write_timeout: Duration,
) {
    let (mut reader, mut writer) = stream.into_split();
    let (resp_tx, mut resp_rx) = mpsc::channel::<ServerResponseFrame>(RPC_WRITE_QUEUE_CAP);
    let resp_bytes = Arc::new(Semaphore::new(max_queued_bytes));
    let conn_handlers = Arc::new(Semaphore::new(max_conn_handlers));
    let writer_closed = Arc::new(AtomicBool::new(false));

    let writer_closed_w = Arc::clone(&writer_closed);
    let writer_task = tokio::spawn(async move {
        while let Some(item) = resp_rx.recv().await {
            if !matches!(
                timeout(write_timeout, writer.write_all(&item.frame)).await,
                Ok(Ok(()))
            ) {
                break;
            }
        }
        writer_closed_w.store(true, Ordering::Release);
    });

    if !dispatch_one(
        &first_body,
        &rpc,
        &resp_tx,
        &resp_bytes,
        &conn_handlers,
        &writer_closed,
    ) {
        drop(resp_tx);
        let _ = writer_task.await;
        return;
    }

    let mut len_buf = [0u8; 4];
    loop {
        if writer_closed.load(Ordering::Acquire) {
            break;
        }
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
        if !dispatch_one(
            &body,
            &rpc,
            &resp_tx,
            &resp_bytes,
            &conn_handlers,
            &writer_closed,
        ) {
            break;
        }
    }

    drop(resp_tx);
    let _ = writer_task.await;
}

fn send_rejection_nonblocking(
    key: &hmac::Key,
    exchange_id: u64,
    deadline_ms: u64,
    resp_tx: &mpsc::Sender<ServerResponseFrame>,
    resp_bytes: &Arc<Semaphore>,
) {
    let payload = encode_response_payload(SqsRpcReply::RejectedBeforeExecution);
    let frame = encode_frame(key, TAG_SQS_RPC_RESP, exchange_id, deadline_ms, &payload);
    if let Ok(byte_permit) = Arc::clone(resp_bytes).try_acquire_many_owned(frame.len() as u32) {
        let _ = resp_tx.try_send(ServerResponseFrame {
            frame,
            _byte_permit: byte_permit,
        });
    }
}

fn dispatch_one(
    body: &[u8],
    rpc: &Arc<SqsPeerRpc>,
    resp_tx: &mpsc::Sender<ServerResponseFrame>,
    resp_bytes: &Arc<Semaphore>,
    conn_handlers: &Arc<Semaphore>,
    writer_closed: &Arc<AtomicBool>,
) -> bool {
    if writer_closed.load(Ordering::Acquire) {
        return false;
    }
    let Some((exchange_id, deadline_ms, payload)) = verify_frame(&rpc.key, TAG_SQS_RPC_REQ, body)
    else {
        debug!("rejected unauthenticated or expired SQS peer RPC frame");
        return false;
    };
    if now_ms() >= deadline_ms {
        send_rejection_nonblocking(&rpc.key, exchange_id, deadline_ms, resp_tx, resp_bytes);
        return true;
    }
    let Some(handler) = rpc.current_handler() else {
        send_rejection_nonblocking(&rpc.key, exchange_id, deadline_ms, resp_tx, resp_bytes);
        return true;
    };
    let Ok(conn_permit) = Arc::clone(conn_handlers).try_acquire_owned() else {
        send_rejection_nonblocking(&rpc.key, exchange_id, deadline_ms, resp_tx, resp_bytes);
        return true;
    };
    let Ok(global_permit) = Arc::clone(&rpc.global_handlers).try_acquire_owned() else {
        drop(conn_permit);
        send_rejection_nonblocking(&rpc.key, exchange_id, deadline_ms, resp_tx, resp_bytes);
        return true;
    };

    let key = Arc::clone(&rpc.key);
    let tx = resp_tx.clone();
    let bytes_sem = Arc::clone(resp_bytes);
    let closed_flag = Arc::clone(writer_closed);
    tokio::spawn(async move {
        let _conn_permit = conn_permit;
        let _global_permit = global_permit;
        let rem_ms = deadline_ms.saturating_sub(now_ms());
        if rem_ms == 0 || closed_flag.load(Ordering::Acquire) {
            return;
        }
        let reply =
            match timeout(Duration::from_millis(rem_ms), handler(payload, deadline_ms)).await {
                Ok(reply) => reply,
                Err(_) => return,
            };
        if closed_flag.load(Ordering::Acquire) {
            return;
        }
        let encoded = encode_response_payload(reply);
        let frame = encode_frame(&key, TAG_SQS_RPC_RESP, exchange_id, deadline_ms, &encoded);
        let rem_write = Duration::from_millis(deadline_ms.saturating_sub(now_ms()).max(1));
        let Ok(Ok(byte_permit)) =
            timeout(rem_write, bytes_sem.acquire_many_owned(frame.len() as u32)).await
        else {
            return;
        };
        let _ = timeout(
            rem_write,
            tx.send(ServerResponseFrame {
                frame,
                _byte_permit: byte_permit,
            }),
        )
        .await;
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
        let dl = now_ms() + 10_000;
        let frame = encode_frame(&key, TAG_SQS_RPC_REQ, 7, dl, b"hello");
        let body = &frame[4..];
        let (ex, got_dl, payload) = verify_frame(&key, TAG_SQS_RPC_REQ, body).unwrap();
        assert_eq!(ex, 7);
        assert_eq!(got_dl, dl);
        assert_eq!(payload.as_ref(), b"hello");

        // Tamper one payload byte -> rejected.
        let mut tampered = body.to_vec();
        *tampered.last_mut().unwrap() ^= 0xFF;
        assert!(verify_frame(&key, TAG_SQS_RPC_REQ, &tampered).is_none());

        // Wrong tag -> rejected.
        assert!(verify_frame(&key, TAG_SQS_RPC_RESP, body).is_none());

        // Expired timestamp (> 30s old) -> rejected even with valid HMAC.
        let stale_ts = now_ms().saturating_sub(REPLAY_WINDOW_MS + 5_000);
        let mac = compute_mac(&key, TAG_SQS_RPC_REQ, 9, stale_ts, dl, b"old");
        let mut stale = Vec::new();
        stale.push(TAG_SQS_RPC_REQ);
        stale.extend_from_slice(&9u64.to_be_bytes());
        stale.extend_from_slice(&stale_ts.to_be_bytes());
        stale.extend_from_slice(&dl.to_be_bytes());
        stale.extend_from_slice(&mac);
        stale.extend_from_slice(b"old");
        assert!(verify_frame(&key, TAG_SQS_RPC_REQ, &stale).is_none());
    }

    #[tokio::test]
    async fn authenticated_loopback_multiplexed_rpc_distinguishes_completed_and_rejected() {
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
            for _ in 0..16 {
                tokio::select! {
                    r = stream.read_exact(&mut len_buf) => { if r.is_err() { break; } }
                    _ = sd_rx.changed() => break,
                }
                let n = u32::from_be_bytes(len_buf) as usize;
                let mut body = vec![0u8; n];
                stream.read_exact(&mut body).await.unwrap();
                let (ex, dl, payload) = verify_frame(&key_srv, TAG_SQS_RPC_REQ, &body).unwrap();
                let reply = if payload.as_ref() == b"reject" {
                    SqsRpcReply::RejectedBeforeExecution
                } else {
                    let mut out = b"echo:".to_vec();
                    out.extend_from_slice(&payload);
                    SqsRpcReply::Completed(Bytes::from(out))
                };
                let resp_payload = encode_response_payload(reply);
                let resp = encode_frame(&key_srv, TAG_SQS_RPC_RESP, ex, dl, &resp_payload);
                stream.write_all(&resp).await.unwrap();
            }
        });

        let lane = MuxLane::connect(&addr, Arc::clone(&key), CONNECT_TIMEOUT)
            .await
            .unwrap();
        let mut futs = Vec::new();
        for i in 0u64..16 {
            let lane = Arc::clone(&lane);
            let key = Arc::clone(&key);
            futs.push(tokio::spawn(async move {
                let (tx, rx) = oneshot::channel();
                let dispatched = Arc::new(AtomicBool::new(false));
                lane.pending.lock().insert(
                    i + 1,
                    PendingEntry {
                        tx,
                        dispatched: Arc::clone(&dispatched),
                    },
                );
                let payload = if i % 4 == 0 {
                    "reject".to_string()
                } else {
                    format!("req-{i}")
                };
                let frame = encode_frame(
                    &key,
                    TAG_SQS_RPC_REQ,
                    i + 1,
                    now_ms() + 10_000,
                    payload.as_bytes(),
                );
                let permit = Arc::clone(&lane.queued_bytes)
                    .try_acquire_many_owned(frame.len() as u32)
                    .unwrap();
                lane.write_tx
                    .try_send(OutboundFrame {
                        frame,
                        dispatched,
                        _byte_permit: permit,
                    })
                    .unwrap();
                let got = rx.await.unwrap();
                if i % 4 == 0 {
                    assert_eq!(got, PeerCallOutcome::RejectedBeforeExecution);
                } else {
                    assert_eq!(
                        got,
                        PeerCallOutcome::Completed(Bytes::from(format!("echo:req-{i}")))
                    );
                }
            }));
        }
        for f in futs {
            f.await.unwrap();
        }
        let _ = sd_tx.send(true);
        let _ = srv.await;
    }

    #[tokio::test]
    async fn lost_reply_after_dispatch_returns_unknown_outcome_and_cancel_cleans_pending() {
        let key = Arc::new(hmac::Key::new(
            hmac::HMAC_SHA256,
            b"0123456789abcdef0123456789abcdef0123456789abcdef",
        ));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        // Peer accepts, reads the request (simulating commit), then drops TCP without replying.
        let srv = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await.unwrap();
            let n = u32::from_be_bytes(len_buf) as usize;
            let mut body = vec![0u8; n];
            stream.read_exact(&mut body).await.unwrap();
            drop(stream);
        });

        let lane = MuxLane::connect(&addr, Arc::clone(&key), CONNECT_TIMEOUT)
            .await
            .unwrap();
        let (tx, rx) = oneshot::channel();
        let dispatched = Arc::new(AtomicBool::new(false));
        lane.pending.lock().insert(
            42,
            PendingEntry {
                tx,
                dispatched: Arc::clone(&dispatched),
            },
        );
        let frame = encode_frame(&key, TAG_SQS_RPC_REQ, 42, now_ms() + 10_000, b"commit");
        let permit = Arc::clone(&lane.queued_bytes)
            .try_acquire_many_owned(frame.len() as u32)
            .unwrap();
        lane.write_tx
            .try_send(OutboundFrame {
                frame,
                dispatched,
                _byte_permit: permit,
            })
            .unwrap();

        let outcome = rx.await.unwrap();
        assert_eq!(outcome, PeerCallOutcome::UnknownOutcome);
        let _ = srv.await;

        // Verify PendingCleanupGuard removes cancelled exchange from pending map.
        let pending: Arc<PendingMap> = Arc::new(Mutex::new(HashMap::new()));
        {
            let (tx, _rx) = oneshot::channel();
            pending.lock().insert(
                99,
                PendingEntry {
                    tx,
                    dispatched: Arc::new(AtomicBool::new(false)),
                },
            );
            let _guard = PendingCleanupGuard {
                pending: Arc::clone(&pending),
                exchange_id: 99,
                active: true,
            };
            assert!(pending.lock().contains_key(&99));
        }
        assert!(!pending.lock().contains_key(&99));
    }
}
