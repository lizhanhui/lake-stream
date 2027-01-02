//! Per-peer outbound TCP writer pools for [`super::BrokerMesh`].
//!
//! Each peer maintains:
//! - A dedicated control channel (`KickSession`, `AtgAdvance`, `RouteProof*`, chunked snapshots),
//! - Bulk data shards (`DirectPublish`, `SharedDeliver`), and
//! - A bounded per-peer **sequenced route FIFO** (`SubRouteDelta`, `SharedRouteUpdate`) that
//!   strictly preserves sequence order without blocking callers or spawning out-of-order tasks.
//!   On overflow or transport drop, the sequenced FIFO clears stale deltas and enters
//!   `NeedsResync`, emitting a coalesced [`MeshMsg::RouteNeedsResync`] notice until
//!   [`PeerSenderPool::reset_sequenced_for_repair`] resets it at the owner's snapshot sequence `S`.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use log::debug;
use parking_lot::Mutex;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc, watch};

use super::codec::MeshMsg;

const MESH_DATA_CONNS_PER_PEER: usize = 2;
const MESH_DATA_QUEUE_CAP: usize = 4096;
const MESH_CONTROL_QUEUE_CAP: usize = 8192;
const MAX_SEQ_QUEUE_FRAMES: usize = 2048;
const MAX_SEQ_QUEUE_BYTES: usize = 4 * 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

struct SequencedRouteState {
    frames: VecDeque<(u64, Bytes)>,
    queued_bytes: usize,
    needs_resync: bool,
    resync_highest_seq: u64,
    resync_notice_pending: bool,
}

pub(super) struct SequencedRouteQueue {
    local_broker_id: i32,
    local_incarnation_id: u64,
    state: Mutex<SequencedRouteState>,
    notify: Notify,
}

impl SequencedRouteQueue {
    fn new(local_broker_id: i32, local_incarnation_id: u64) -> Self {
        Self {
            local_broker_id,
            local_incarnation_id,
            state: Mutex::new(SequencedRouteState {
                frames: VecDeque::new(),
                queued_bytes: 0,
                needs_resync: false,
                resync_highest_seq: 0,
                resync_notice_pending: false,
            }),
            notify: Notify::new(),
        }
    }

    /// Non-blocking ordered enqueue of one sequenced route delta frame.
    /// Never performs socket I/O and never spawns out-of-order tasks.
    pub(super) fn enqueue(&self, seq: u64, frame: Bytes) {
        let mut st = self.state.lock();
        if st.needs_resync {
            if seq > st.resync_highest_seq {
                st.resync_highest_seq = seq;
                st.resync_notice_pending = true;
                drop(st);
                self.notify.notify_one();
            }
            return;
        }
        if st.frames.len() >= MAX_SEQ_QUEUE_FRAMES
            || st.queued_bytes.saturating_add(frame.len()) > MAX_SEQ_QUEUE_BYTES
        {
            st.frames.clear();
            st.queued_bytes = 0;
            st.needs_resync = true;
            st.resync_highest_seq = st.resync_highest_seq.max(seq);
            st.resync_notice_pending = true;
            drop(st);
            self.notify.notify_one();
            return;
        }
        st.queued_bytes += frame.len();
        st.frames.push_back((seq, frame));
        drop(st);
        self.notify.notify_one();
    }

    /// Atomically clear stale pre-`snapshot_seq` frames and exit `NeedsResync` while the owner
    /// captures a repair snapshot or proof at `snapshot_seq`, so post-snapshot deltas (`S+1, ...`)
    /// stream behind the repair without continuous-churn livelock.
    pub(super) fn reset_for_repair_at(&self, snapshot_seq: u64) {
        let mut st = self.state.lock();
        while let Some((front_seq, _)) = st.frames.front() {
            if *front_seq <= snapshot_seq {
                if let Some((_, removed)) = st.frames.pop_front() {
                    st.queued_bytes = st.queued_bytes.saturating_sub(removed.len());
                }
            } else {
                break;
            }
        }
        st.needs_resync = false;
        st.resync_notice_pending = false;
        if st.resync_highest_seq < snapshot_seq {
            st.resync_highest_seq = snapshot_seq;
        }
        let has_more = !st.frames.is_empty();
        drop(st);
        if has_more {
            self.notify.notify_one();
        }
    }

    fn mark_transport_drop(&self, dropped_seq: u64) {
        let mut st = self.state.lock();
        let highest = st
            .frames
            .back()
            .map(|(s, _)| *s)
            .unwrap_or(0)
            .max(dropped_seq)
            .max(st.resync_highest_seq);
        st.frames.clear();
        st.queued_bytes = 0;
        st.needs_resync = true;
        st.resync_highest_seq = highest;
        st.resync_notice_pending = true;
        drop(st);
        self.notify.notify_one();
    }

    fn pop_next(&self) -> Option<(u64, Bytes, bool)> {
        let mut st = self.state.lock();
        if st.resync_notice_pending {
            st.resync_notice_pending = false;
            let highest = st.resync_highest_seq;
            let notice = MeshMsg::RouteNeedsResync {
                broker_id: self.local_broker_id,
                incarnation_id: self.local_incarnation_id,
                highest_seq: highest,
            }
            .encode_framed();
            return Some((highest, notice, true));
        }
        let (seq, frame) = st.frames.pop_front()?;
        st.queued_bytes = st.queued_bytes.saturating_sub(frame.len());
        Some((seq, frame, false))
    }
}

pub(super) struct PeerSenderPool {
    pub(super) addr: String,
    control_tx: mpsc::Sender<Bytes>,
    data_shards: Vec<mpsc::Sender<Bytes>>,
    sequenced: Arc<SequencedRouteQueue>,
    rr: AtomicUsize,
}

impl PeerSenderPool {
    pub(super) fn spawn(
        addr: String,
        local_broker_id: i32,
        local_incarnation_id: u64,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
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
        let sequenced = Arc::new(SequencedRouteQueue::new(
            local_broker_id,
            local_incarnation_id,
        ));
        spawn_sequenced_writer(addr.clone(), sequenced.clone(), shutdown_rx);
        Self {
            addr,
            control_tx,
            data_shards,
            sequenced,
            rr: AtomicUsize::new(0),
        }
    }

    pub(super) fn send(&self, frame: Bytes, is_control: bool) {
        if is_control {
            if let Err(mpsc::error::TrySendError::Full(f)) = self.control_tx.try_send(frame) {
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

    pub(super) fn enqueue_sequenced(&self, seq: u64, frame: Bytes) {
        self.sequenced.enqueue(seq, frame);
    }

    pub(super) fn reset_sequenced_for_repair(&self, snapshot_seq: u64) {
        self.sequenced.reset_for_repair_at(snapshot_seq);
    }
}

fn spawn_sequenced_writer(
    peer_addr: String,
    queue: Arc<SequencedRouteQueue>,
    mut sd: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let mut stream: Option<TcpStream> = None;
        loop {
            let next = match queue.pop_next() {
                Some(item) => item,
                None => {
                    tokio::select! {
                        _ = queue.notify.notified() => continue,
                        _ = sd.changed() => {
                            if *sd.borrow() {
                                break;
                            }
                            continue;
                        }
                    }
                }
            };
            let (seq, frame, is_notice) = next;
            if stream.is_none() {
                match tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&peer_addr)).await {
                    Ok(Ok(s)) => {
                        let _ = s.set_nodelay(true);
                        stream = Some(s);
                    }
                    Ok(Err(e)) => {
                        debug!("mesh sequenced connect to {peer_addr} failed: {e}");
                        queue.mark_transport_drop(seq);
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                    Err(_) => {
                        debug!("mesh sequenced connect to {peer_addr} timed out");
                        queue.mark_transport_drop(seq);
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        continue;
                    }
                }
            }
            if let Some(ref mut s) = stream
                && let Err(e) = s.write_all(&frame).await
            {
                debug!("mesh sequenced write to {peer_addr} failed: {e}");
                stream = None;
                queue.mark_transport_drop(seq);
                if is_notice {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
    });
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sequenced_queue_overflow_enters_resync_and_resets_at_snapshot() {
        let q = SequencedRouteQueue::new(1, 42);
        for seq in 1..=(MAX_SEQ_QUEUE_FRAMES as u64 + 5) {
            q.enqueue(seq, Bytes::from_static(b"abcd"));
        }
        let (highest, _frame, is_notice) = q.pop_next().expect("resync notice emitted");
        assert!(is_notice);
        assert_eq!(highest, MAX_SEQ_QUEUE_FRAMES as u64 + 5);
        assert!(q.pop_next().is_none());

        q.reset_for_repair_at(highest);
        q.enqueue(highest + 1, Bytes::from_static(b"next"));
        let (seq, frame, is_notice) = q.pop_next().expect("post-snapshot delta streams");
        assert!(!is_notice);
        assert_eq!(seq, highest + 1);
        assert_eq!(frame.as_ref(), b"next");
    }
}
