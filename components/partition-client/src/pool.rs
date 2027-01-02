//! Bounded per-(endpoint, admission-class) persistent TCP connection pool for PM control RPCs.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use partition_api::broker::PmAdmissionClass;
use partition_api::control::{PmControlRequest, PmReply, PmRequest};
use partition_api::fb_codec::pm;
use partition_api::rpc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const MAX_IDLE_PER_KEY: usize = 4;
const IDLE_TTL: Duration = Duration::from_secs(10);
const MAX_REPLY_BYTES: usize = 4 * 1024 * 1024;
const MAX_REQUEST_BYTES: usize = 1024 * 1024;

type PoolKey = (String, PmAdmissionClass);

struct PooledConn {
    io: TcpStream,
    last_used: Instant,
}

/// Thread-safe, bounded, idle-evicting TCP pool shared across clones of a client.
#[derive(Default)]
pub(crate) struct PmConnPool {
    idle: Mutex<HashMap<PoolKey, VecDeque<PooledConn>>>,
}

impl PmConnPool {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn take(&self, key: &PoolKey) -> Option<TcpStream> {
        let now = Instant::now();
        let mut map = self.idle.lock().unwrap();
        let queue = map.get_mut(key)?;
        while let Some(conn) = queue.pop_front() {
            if now.saturating_duration_since(conn.last_used) >= IDLE_TTL {
                continue;
            }
            // Reject already-closed sockets (e.g., server FIN after idle or 1-req test server)
            // before sending any bytes of the next request.
            let mut probe = [0u8; 1];
            match conn.io.try_read(&mut probe) {
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return Some(conn.io);
                }
                _ => continue,
            }
        }
        None
    }

    fn put(&self, key: PoolKey, io: TcpStream) {
        let now = Instant::now();
        let mut map = self.idle.lock().unwrap();
        let queue = map.entry(key).or_default();
        while queue
            .front()
            .is_some_and(|c| now.saturating_duration_since(c.last_used) >= IDLE_TTL)
        {
            queue.pop_front();
        }
        if queue.len() < MAX_IDLE_PER_KEY {
            queue.push_back(PooledConn { io, last_used: now });
        }
    }

    /// Execute one PM control request against `addr` within `budget`, reusing a pooled
    /// connection when available. Any error or cancellation drops the socket instead of
    /// returning it to the pool.
    pub(crate) async fn exchange(
        &self,
        addr: &str,
        class: PmAdmissionClass,
        request: &PmRequest,
        budget: Duration,
    ) -> Option<PmReply> {
        if budget.is_zero() {
            return None;
        }
        let now_ms = rpc::now_ms().ok()?;
        let deadline_ms = now_ms.saturating_add(budget.as_millis().min(u64::MAX as u128) as u64);
        let data = pm::encode_control_request(&PmControlRequest {
            deadline_ms: Some(deadline_ms),
            request: request.clone(),
        });
        if data.is_empty() || data.len() > MAX_REQUEST_BYTES {
            return None;
        }
        let key = (addr.to_owned(), class);
        let attempt = timeout(budget, async {
            if let Some(mut io) = self.take(&key)
                && let Some(reply) = send_and_recv(&mut io, &data).await
            {
                return Some((io, reply));
            }
            // Pooled socket failed (likely peer closed while idle); fall through to one
            // fresh connect with remaining budget.
            let mut io = TcpStream::connect(addr).await.ok()?;
            let _ = io.set_nodelay(true);
            let reply = send_and_recv(&mut io, &data).await?;
            Some((io, reply))
        })
        .await;

        match attempt {
            Ok(Some((io, reply))) => {
                self.put(key, io);
                Some(reply)
            }
            _ => None,
        }
    }
}

async fn send_and_recv(io: &mut TcpStream, data: &[u8]) -> Option<PmReply> {
    io.write_u32(data.len() as u32).await.ok()?;
    io.write_all(data).await.ok()?;
    let len = io.read_u32().await.ok()? as usize;
    if len == 0 || len > MAX_REPLY_BYTES {
        return None;
    }
    let mut buf = vec![0u8; len];
    io.read_exact(&mut buf).await.ok()?;
    pm::decode_control_reply(&buf).ok()
}
