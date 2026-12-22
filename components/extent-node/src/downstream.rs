//! DownstreamPool: channel-based TCP connection pool for broadcast replication.
//!
//! Each secondary address gets a dedicated writer task that owns the TCP
//! connection. Synchronous fan-out permits reserve slots and bytes before
//! mutation. A short shard-local accounting lock never spans I/O or an await.
//!
//! Channels are created once per address and outlive individual TCP connections.
//! On TCP failure, the writer task reconnects in a loop. Frames still buffered
//! in the channel survive outages; frames already dequeued for a failed write
//! may be lost, so Secondaries enforce contiguous replication frontiers.
//!
//! Streams cache cloned `Sender` handles at RegisterExtent time so
//! the hot append path pushes directly into channels with zero lookup overhead.
//!
//! Each connection also spawns a reader task that processes Watermark ACKs
//! inline, calling `ack_queue.drain_quorum()` directly on the store.

mod admission;
use admission::ShardAccounting;
pub(crate) use admission::{Fanout, charge};
use arc_swap::ArcSwap;
use bytes::BytesMut;
use common::types::{Epoch, ExtentId, StreamId};
use futures_util::{FutureExt, StreamExt};
use log::{error, info, warn};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use rpc::vectored::write_frames_vectored;
use socket2::{SockRef, TcpKeepalive};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::{broadcast, mpsc};
use tokio_util::codec::FramedRead;

use crate::store::ExtentNodeStore;

/// Minimum accounting weight (bytes) for metadata-only frames in the byte-bounded
/// downstream channel so even zero-payload control frames consume byte budget.
const MIN_QUEUED_FRAME_BYTES: usize = 64;

/// Default frame-count cap per sharded downstream channel.
const DEFAULT_DOWNSTREAM_CHANNEL_CAPACITY: usize = 4_096;

/// Default queued payload byte cap per sharded downstream channel (32 MiB).
///
/// With 4 shards per peer, worst-case buffered replication memory per slow
/// secondary is capped at 128 MiB regardless of payload/batch size — preventing
/// RF=3 slow-secondary lag from pinning gigabytes of `BytesMut` slabs outside
/// `ExtentNodeConfig::max_memory_bytes`.
const DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Maximum frames drained per `writev` batch in `downstream_writer_task`.
const MAX_WRITEV_BATCH: usize = 256;

/// Frame stored inside a bounded downstream channel.
///
/// Carries no `Arc` or `Drop` implementation so sending and dequeuing frames
/// perform zero refcount RMWs on the shared shard accounting cache line.
/// Remaining unread items are released in one bulk pass by [`DownstreamReceiver::drop`].
pub(crate) struct QueuedFrame {
    pub(crate) frame: Frame,
    bytes: usize,
}

/// Receiver paired with a [`DownstreamSender`]. Drains and refunds any unread
/// queued frames in one bulk release when dropped.
pub(crate) struct DownstreamReceiver {
    rx: mpsc::Receiver<QueuedFrame>,
    usage: Arc<ShardAccounting>,
}

impl DownstreamReceiver {
    async fn recv_raw(&mut self) -> Option<QueuedFrame> {
        self.rx.recv().await
    }

    pub(crate) fn try_recv_raw(&mut self) -> Result<QueuedFrame, mpsc::error::TryRecvError> {
        self.rx.try_recv()
    }

    fn is_closed(&self) -> bool {
        self.rx.is_closed()
    }

    fn close(&mut self) {
        self.rx.close();
    }

    pub(crate) fn len(&self) -> usize {
        self.rx.len()
    }

    #[cfg(test)]
    pub(crate) fn try_recv(&mut self) -> Result<TestReceivedFrame, mpsc::error::TryRecvError> {
        let item = self.rx.try_recv()?;
        let cur_frames = self.rx.len();
        self.usage.on_frames_drained(cur_frames + 1, cur_frames);
        Ok(TestReceivedFrame {
            frame: Some(item.frame),
            bytes: item.bytes,
            cur_frames,
            usage: Arc::clone(&self.usage),
        })
    }

    #[cfg(test)]
    pub(crate) async fn recv(&mut self) -> Option<TestReceivedFrame> {
        let item = self.rx.recv().await?;
        let cur_frames = self.rx.len();
        self.usage.on_frames_drained(cur_frames + 1, cur_frames);
        Some(TestReceivedFrame {
            frame: Some(item.frame),
            bytes: item.bytes,
            cur_frames,
            usage: Arc::clone(&self.usage),
        })
    }
}

impl Drop for DownstreamReceiver {
    fn drop(&mut self) {
        self.rx.close();
        let mut dropped_bytes = 0usize;
        let mut dropped_frames = 0usize;
        while let Ok(item) = self.rx.try_recv() {
            dropped_bytes += item.bytes;
            dropped_frames += 1;
        }
        if dropped_bytes != 0 || dropped_frames != 0 {
            self.usage
                .release_bytes_with_frames(dropped_bytes, dropped_frames, 0);
        }
    }
}

#[cfg(test)]
pub(crate) struct TestReceivedFrame {
    pub(crate) frame: Option<Frame>,
    bytes: usize,
    cur_frames: usize,
    usage: Arc<ShardAccounting>,
}

#[cfg(test)]
impl TestReceivedFrame {
    pub(crate) fn into_frame(mut self) -> Frame {
        self.frame.take().expect("TestReceivedFrame already taken")
    }
}

#[cfg(test)]
impl Drop for TestReceivedFrame {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.usage.release_bytes(self.bytes, self.cur_frames);
        }
    }
}

/// Holds byte charges accumulated during synchronous collection through
/// completion or cancellation of `write_frames_vectored`.
///
/// Channel slot accounting is already maintained lock-free by Tokio's bounded
/// channel (`tx.capacity()`), so the writer only refunds bytes once per batch.
struct WriteBatchGuard<'a> {
    usage: &'a ShardAccounting,
    bytes: usize,
    cur_frames: usize,
}

impl<'a> WriteBatchGuard<'a> {
    fn new(usage: &'a ShardAccounting) -> Self {
        Self {
            usage,
            bytes: 0,
            cur_frames: 0,
        }
    }

    #[inline]
    fn take(&mut self, item: QueuedFrame) -> Frame {
        self.bytes += item.bytes;
        item.frame
    }

    #[inline]
    fn set_cur_frames(&mut self, cur_frames: usize) {
        self.cur_frames = cur_frames;
    }

    #[inline]
    fn finish(mut self, cur_frames: usize) {
        if self.bytes != 0 {
            let bytes = self.bytes;
            self.bytes = 0;
            self.usage.release_bytes(bytes, cur_frames);
        }
    }
}

impl Drop for WriteBatchGuard<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.usage.release_bytes(self.bytes, self.cur_frames);
        }
    }
}

/// Failure to reserve a complete replication operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DownstreamSendError {
    Full,
    Closed,
}

/// Frame- and byte-bounded sender handle to a dedicated per-(peer, shard) writer task.
#[derive(Debug, Clone)]
pub(crate) struct DownstreamSender {
    tx: mpsc::Sender<QueuedFrame>,
    usage: Arc<ShardAccounting>,
    max_bytes: usize,
}

impl DownstreamSender {
    pub(crate) fn channel(capacity: usize, max_bytes: usize) -> (Self, DownstreamReceiver) {
        let (tx, rx) = mpsc::channel(capacity);
        let usage = Arc::new(ShardAccounting::default());
        (
            Self {
                tx,
                usage: Arc::clone(&usage),
                max_bytes,
            },
            DownstreamReceiver { rx, usage },
        )
    }

    /// Create a test channel with default byte budget and explicit frame capacity.
    #[cfg(test)]
    pub(crate) fn test_channel(capacity: usize) -> (Self, DownstreamReceiver) {
        Self::channel(capacity, DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES)
    }

    #[inline]
    pub(crate) fn occupied_frames(&self) -> usize {
        self.tx.max_capacity().saturating_sub(self.tx.capacity())
    }

    #[cfg(test)]
    pub(crate) fn try_send(&self, frame: Frame) -> Result<(), DownstreamSendError> {
        let size = charge(frame.payload.as_ref().map_or(0, |p| p.len()));
        Fanout::reserve(std::slice::from_ref(self), 1, size, false)?.send(frame);
        Ok(())
    }

    pub(crate) fn record_control_drop(&self) {
        self.usage.record_drop();
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    #[cfg(test)]
    pub(crate) fn same_channel(&self, other: &Self) -> bool {
        self.tx.same_channel(&other.tx)
    }

    #[cfg(test)]
    pub(crate) fn queued_bytes(&self) -> usize {
        self.usage.charged_bytes()
    }

    #[cfg(test)]
    pub(crate) fn denials(&self) -> u64 {
        self.usage.denials()
    }
}

/// Handle to a dedicated per-address writer task.
#[derive(Clone)]
struct WriterHandle {
    /// Bounded sender — the leader reserves capacity without awaiting the writer.
    tx: DownstreamSender,
}

/// Channel-based TCP connection pool for broadcast replication.
///
/// Maintains up to `conns_per_peer` sharded writer tasks per secondary address
/// (`shard = stream_id % conns_per_peer`). Every stream deterministically maps
/// to a single shard so per-stream FIFO ordering (`ForwardInitExtent` ->
/// `ForwardBatch` -> `ForwardChecksum`) is strictly preserved while multiple
/// concurrent streams parallelize across multiple TCP flows.
///
/// Uses `ArcSwap<HashMap<...>>` so `stats()` and steady-state `get_or_create_sender`
/// lookups are wait-free and lock-free.
pub struct DownstreamPool {
    /// Lock-free read-mostly map of `(address, shard) -> WriterHandle`.
    writers: ArcSwap<HashMap<(String, usize), WriterHandle>>,
    /// Cold-path creation guard ensuring each `(address, shard)` spawns at most one writer task.
    create_guard: AtomicBool,
    /// Number of sharded TCP connections per secondary address (>= 1).
    conns_per_peer: usize,
    /// Shutdown signal for all spawned tasks (reader + writer).
    shutdown_tx: broadcast::Sender<()>,
    /// Back-reference to the store for inline watermark processing.
    store: Arc<ExtentNodeStore>,
}

struct ColdSpinGuard<'a>(&'a AtomicBool);

impl<'a> ColdSpinGuard<'a> {
    fn lock(flag: &'a AtomicBool) -> Self {
        while flag
            .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            std::hint::spin_loop();
        }
        Self(flag)
    }
}

impl Drop for ColdSpinGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Reconnect backoff: start at 100ms, double each attempt, cap at 5s.
const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);

/// Aggregated resource snapshot for [`DownstreamPool`].
#[derive(Debug, Clone, Copy, Default)]
pub struct DownstreamPoolStats {
    pub active_shards: usize,
    pub queued_bytes: u64,
    pub max_bytes: u64,
    pub dropped_frames: u64,
    pub denials: u64,
    pub throttled_shards: u64,
    pub max_shard_frames: u64,
    pub max_shard_bytes: u64,
}

impl DownstreamPool {
    /// Create a new pool with the default per-peer connection shard count.
    pub fn new(store: Arc<ExtentNodeStore>) -> Self {
        Self::with_conns_per_peer(store, common::config::DEFAULT_DOWNSTREAM_CONNS_PER_PEER)
    }

    /// Create a new pool with an explicit number of TCP connections per secondary peer.
    pub fn with_conns_per_peer(store: Arc<ExtentNodeStore>, conns_per_peer: usize) -> Self {
        let (shutdown_tx, _) = broadcast::channel(1);
        Self {
            writers: ArcSwap::from_pointee(HashMap::new()),
            create_guard: AtomicBool::new(false),
            conns_per_peer: conns_per_peer.max(1),
            shutdown_tx,
            store,
        }
    }

    /// Snapshot current downstream buffer usage across all active `(peer, shard)` writers.
    pub fn stats(&self) -> DownstreamPoolStats {
        let map = self.writers.load();
        let mut stats = DownstreamPoolStats {
            active_shards: map.len(),
            ..Default::default()
        };
        for handle in map.values() {
            let frames = handle.tx.occupied_frames();
            let (bytes, throttled, denials, dropped) = handle.tx.usage.snapshot(frames);
            stats.queued_bytes += bytes as u64;
            stats.denials += denials;
            stats.throttled_shards += u64::from(throttled);
            stats.max_shard_frames = stats.max_shard_frames.max(frames as u64);
            stats.max_shard_bytes = stats.max_shard_bytes.max(bytes as u64);
            stats.max_bytes = stats.max_bytes.saturating_add(handle.tx.max_bytes as u64);
            stats.dropped_frames += dropped;
        }
        stats
    }

    /// Shut down the pool: signal all tasks and clear writer handles.
    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(());
        let _guard = ColdSpinGuard::lock(&self.create_guard);
        self.writers.store(Arc::new(HashMap::new())); // Drops senders, causing writer tasks to exit on next recv().
    }

    /// Compute the deterministic shard index for a stream.
    #[inline]
    pub fn shard_for_stream(&self, stream_id: StreamId) -> usize {
        (stream_id.0 as usize) % self.conns_per_peer
    }

    /// Get or create a `Sender` for the given secondary address and stream shard.
    ///
    /// Called at `handle_register_extent` time (cold path). Returns a clone
    /// of the sender that can be cached in the Stream struct for zero-lookup
    /// inline pushes on the hot append path.
    ///
    /// All frames for a given `stream_id` always route through the same
    /// `(addr, shard)` TCP connection, preserving strict per-stream FIFO order.
    pub(crate) fn get_or_create_sender(&self, addr: &str, stream_id: StreamId) -> DownstreamSender {
        let shard = self.shard_for_stream(stream_id);
        let key = (addr.to_string(), shard);

        // Lock-free fast path: return existing alive sender.
        {
            let map = self.writers.load();
            if let Some(handle) = map.get(&key)
                && !handle.tx.is_closed()
            {
                return handle.tx.clone();
            }
        }

        // Cold path: serialize first-time creation for this `(addr, shard)` and publish new map.
        let _guard = ColdSpinGuard::lock(&self.create_guard);
        let current = self.writers.load();
        if let Some(handle) = current.get(&key)
            && !handle.tx.is_closed()
        {
            return handle.tx.clone();
        }

        // Create frame- and byte-bounded channel + spawn writer task.
        let (tx, rx) = DownstreamSender::channel(
            DEFAULT_DOWNSTREAM_CHANNEL_CAPACITY,
            DEFAULT_DOWNSTREAM_CHANNEL_MAX_BYTES,
        );

        let usage = Arc::clone(&tx.usage);
        let addr_owned = addr.to_string();
        let shutdown_rx = self.shutdown_tx.subscribe();
        let store = Arc::clone(&self.store);
        tokio::spawn(async move {
            downstream_writer_task(addr_owned, rx, usage, shutdown_rx, store).await;
        });

        let sender = tx.clone();
        let mut next = (**current).clone();
        next.insert(key, WriterHandle { tx });
        self.writers.store(Arc::new(next));
        info!("created downstream channel for secondary at {addr} (shard={shard})");
        sender
    }
}

/// Connect to a secondary with TCP_NODELAY and keepalive.
async fn connect_tcp(addr: &str) -> Result<TcpStream, std::io::Error> {
    let stream = TcpStream::connect(addr).await?;

    // Disable Nagle's algorithm for low-latency small frames.
    if let Err(e) = stream.set_nodelay(true) {
        warn!("set_nodelay failed for {addr}: {e}");
    }

    // Set TCP keepalive to detect half-open connections quickly.
    let sock_ref = SockRef::from(&stream);
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(5))
        .with_interval(Duration::from_secs(2));
    if let Err(e) = sock_ref.set_tcp_keepalive(&keepalive) {
        warn!("set_tcp_keepalive failed for {addr}: {e}");
    }

    Ok(stream)
}

/// Dedicated writer task for a single secondary address.
///
/// Reconnects forever on TCP failure — the bounded channel outlives any
/// individual TCP connection. Frames buffered during outages are drained
/// on reconnect. Only exits when the channel is closed (all senders dropped)
/// or the shutdown signal is received.
///
/// Within each TCP session, batches naturally: blocking `recv()` for the
/// first frame, then `try_recv()` drains all immediately available frames
/// before a single `flush()`.
async fn downstream_writer_task(
    addr: String,
    mut rx: DownstreamReceiver,
    usage: Arc<ShardAccounting>,
    mut shutdown_rx: broadcast::Receiver<()>,
    store: Arc<ExtentNodeStore>,
) {
    let mut backoff = INITIAL_BACKOFF;
    let mut had_connected_session = false;
    let mut notified_failure_this_outage = false;

    'outer: loop {
        // ── Connect phase ──────────────────────────────────────────────
        let stream = loop {
            // Check shutdown / channel closed before attempting connect.
            if rx.is_closed() {
                break 'outer;
            }

            tokio::select! {
                biased;
                _ = shutdown_rx.recv() => break 'outer,
                result = connect_tcp(&addr) => {
                    match result {
                        Ok(s) => {
                            backoff = INITIAL_BACKOFF; // reset on success
                            had_connected_session = true;
                            notified_failure_this_outage = false;
                            info!("connected to secondary ExtentNode at {addr}");
                            break s;
                        }
                        Err(e) => {
                            warn!("failed to connect to secondary {addr}: {e}; retrying in {backoff:?}");
                            if had_connected_session
                                && !notified_failure_this_outage
                                && !rx.is_closed()
                            {
                                notified_failure_this_outage = true;
                                store.notify_downstream_peer_failed(&addr);
                            }
                            tokio::select! {
                                _ = tokio::time::sleep(backoff) => {}
                                _ = shutdown_rx.recv() => break 'outer,
                            }
                            backoff = (backoff * 2).min(MAX_BACKOFF);
                        }
                    }
                }
            }
        };

        let (read_half, mut write_half) = stream.into_split();

        // Spawn reader task for this TCP session (handles Watermark ACKs).
        let reader_store = Arc::clone(&store);
        let reader_addr = addr.clone();
        let reader_shutdown = shutdown_rx.resubscribe();
        let mut reader_handle = tokio::spawn(async move {
            downstream_reader_inline(reader_addr, read_half, reader_store, reader_shutdown).await;
        });

        // ── Drain-and-write phase (zero-copy scatter-gather `writev`) ──
        let mut should_exit = false;
        let mut header_buf = BytesMut::with_capacity(4096);
        let mut pending_frames: Vec<Frame> = Vec::with_capacity(64);
        loop {
            // Wait for the first frame, reader disconnect, or shutdown.
            // Watching `reader_handle` ensures an idle TCP half-close / remote
            // restart triggers prompt reconnection instead of lingering half-open.
            let first = tokio::select! {
                biased;
                _ = shutdown_rx.recv() => { should_exit = true; break; }
                _ = &mut reader_handle => {
                    warn!("reader for secondary {addr} exited; ending writer session to reconnect");
                    break;
                }
                frame = rx.recv_raw() => match frame {
                    Some(f) => f,
                    None => { should_exit = true; break; } // channel closed
                },
            };

            pending_frames.clear();
            let prev_frames = rx.len() + 1;
            let mut batch_guard = WriteBatchGuard::new(&usage);
            pending_frames.push(batch_guard.take(first));
            while pending_frames.len() < MAX_WRITEV_BATCH
                && let Ok(item) = rx.try_recv_raw()
            {
                pending_frames.push(batch_guard.take(item));
            }
            let cur_frames = rx.len();
            usage.on_frames_drained(prev_frames, cur_frames);
            batch_guard.set_cur_frames(cur_frames);

            let write_res =
                write_frames_vectored(&mut write_half, &mut header_buf, &pending_frames).await;
            pending_frames.clear();
            batch_guard.finish(rx.len());
            if let Err(e) = write_res {
                warn!("writer to {addr} writev error: {e}");
                break; // TCP error → reconnect
            }
        }

        // Clean up this TCP session's reader task.
        reader_handle.abort();

        if should_exit {
            break;
        }

        // TCP error — loop back to reconnect.
        warn!("writer to {addr} TCP session ended, reconnecting...");
    }

    info!("writer task for {addr} exiting");
    rx.close();
}

/// Reader task for a single secondary connection.
///
/// Reads cumulative Watermark ACKs and processes them INLINE:
/// directly updates the per-stream AckQueue and drains quorum,
/// eliminating the WatermarkEvent channel hop.
///
/// Each secondary's ordinal index within a stream's replica set is resolved
/// once (via `ExtentNodeStore::secondary_index`) and cached locally in
/// `index_cache`. This avoids per-watermark String allocation and HashMap lookup.
///
/// Exits gracefully when the shutdown signal is received or the connection closes.
async fn downstream_reader_inline(
    addr: String,
    read_half: OwnedReadHalf,
    store: Arc<ExtentNodeStore>,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    let mut framed_read = FramedRead::with_capacity(read_half, FrameCodec, 64 * 1024);

    // Cache: stream_id → (epoch, secondary index). Replica ordering is only
    // immutable within an epoch.
    let mut index_cache: HashMap<StreamId, (Epoch, u8)> = HashMap::new();
    // Coalesced watermark batch: (stream_id, extent_id, epoch) → max acked offset.
    let mut coalesced: smallvec::SmallVec<[(StreamId, ExtentId, Epoch, u64); 8]> =
        smallvec::SmallVec::new();

    let push_watermark = |batch: &mut smallvec::SmallVec<[(StreamId, ExtentId, Epoch, u64); 8]>,
                          sid: StreamId,
                          eid: ExtentId,
                          ep: Epoch,
                          off: u64| {
        if let Some(entry) = batch
            .iter_mut()
            .find(|(s, e, p, _)| *s == sid && *e == eid && *p == ep)
        {
            if off > entry.3 {
                entry.3 = off;
            }
        } else {
            batch.push((sid, eid, ep, off));
        }
    };

    loop {
        let result = tokio::select! {
            frame = framed_read.next() => frame,
            _ = shutdown_rx.recv() => {
                info!("secondary {addr} reader received shutdown signal");
                break;
            }
        };

        coalesced.clear();
        let mut closed = false;
        match result {
            Some(Ok(frame)) => {
                if let VariableHeader::Watermark {
                    stream_id,
                    extent_id,
                    epoch,
                    offset,
                } = &frame.variable_header
                {
                    push_watermark(&mut coalesced, *stream_id, *extent_id, *epoch, offset.0);
                } else {
                    warn!(
                        "unexpected opcode {:?} from secondary {addr}",
                        frame.opcode()
                    );
                }
            }
            Some(Err(e)) => {
                error!("secondary {addr} read error: {e}");
                break;
            }
            None => break, // connection closed
        }

        // Greedily drain any additional buffered Watermarks from the TCP read buffer
        // and coalesce them to the highest cumulative offset per (stream, extent, epoch).
        while let Some(next_res) = framed_read.next().now_or_never() {
            match next_res {
                Some(Ok(frame)) => {
                    if let VariableHeader::Watermark {
                        stream_id,
                        extent_id,
                        epoch,
                        offset,
                    } = &frame.variable_header
                    {
                        push_watermark(&mut coalesced, *stream_id, *extent_id, *epoch, offset.0);
                    } else {
                        warn!(
                            "unexpected opcode {:?} from secondary {addr}",
                            frame.opcode()
                        );
                    }
                }
                Some(Err(e)) => {
                    error!("secondary {addr} read error: {e}");
                    closed = true;
                    break;
                }
                None => {
                    closed = true;
                    break;
                }
            }
        }

        if !coalesced.is_empty() {
            let mut ready_seals: smallvec::SmallVec<[crate::ack_queue::PendingSealBarrier; 4]> =
                smallvec::SmallVec::new();
            {
                let streams_guard = store.streams.pin();
                for &(stream_id, extent_id, epoch, acked_offset) in &coalesced {
                    let Some(stream) = streams_guard.get(&stream_id) else {
                        warn!("received watermark for unknown stream {:?}", stream_id);
                        continue;
                    };
                    let view = stream.view();
                    let Some(replica) = view.primary_replica_at(epoch) else {
                        warn!(
                            "ignoring stale watermark update from {addr}: stream={stream_id}, epoch={epoch}",
                        );
                        continue;
                    };

                    let secondary_index = match index_cache.get(&stream_id) {
                        Some(&(cached_epoch, idx)) if cached_epoch == epoch => idx,
                        _ => match replica
                            .replica_addrs
                            .iter()
                            .position(|a| a == &addr)
                            .map(|i| i as u8)
                        {
                            Some(idx) => {
                                index_cache.insert(stream_id, (epoch, idx));
                                idx
                            }
                            None => {
                                warn!(
                                    "cannot resolve secondary index for addr={addr} stream={stream_id}",
                                );
                                continue;
                            }
                        },
                    };

                    if let Some(ack_queue) = stream.ack_queue() {
                        let (expired, barriers) = ack_queue.update_watermark(
                            epoch,
                            extent_id,
                            secondary_index,
                            acked_offset,
                        );
                        if expired > 0 {
                            store
                                .metrics
                                .ack_timeouts_total
                                .fetch_add(expired as u64, Ordering::Relaxed);
                        }
                        if !barriers.is_empty() {
                            ready_seals.extend(barriers);
                        }
                    } else {
                        warn!(
                            "received watermark for stream {:?} but no ack_queue exists",
                            stream_id
                        );
                    }
                }
            }
            // Complete quorum-satisfied seal barriers after dropping `streams_guard`.
            for barrier in ready_seals {
                store.complete_quorum_seal(barrier);
            }
        }

        if closed {
            break;
        }
    }

    // Secondary is gone — expire stale PendingAcks immediately so clients get
    // timely error responses instead of waiting for SM heartbeat-based recovery.
    store.expire_pending_acks();

    info!("secondary {addr} reader closed");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sharded_pool_maps_streams_deterministically() {
        let store = Arc::new(ExtentNodeStore::new());
        let pool = DownstreamPool::with_conns_per_peer(store, 4);

        let tx1 = pool.get_or_create_sender("127.0.0.1:19999", StreamId(1));
        let tx5 = pool.get_or_create_sender("127.0.0.1:19999", StreamId(5));
        let tx2 = pool.get_or_create_sender("127.0.0.1:19999", StreamId(2));

        // Streams 1 and 5 share shard 1 (same channel); stream 2 uses shard 2.
        assert!(tx1.same_channel(&tx5));
        assert!(!tx1.same_channel(&tx2));
        assert_eq!(pool.writers.load().len(), 2);

        pool.shutdown();
    }

    #[test]
    fn downstream_sender_enforces_byte_budget_and_releases_on_drop() {
        use bytes::Bytes;

        let (tx, mut rx) = DownstreamSender::channel(64, 2048);

        let f1 = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id: StreamId(1),
                extent_id: ExtentId(1),
                epoch: Epoch(0),
                checksum: 1,
                committed_bytes: 1024,
            },
            Some(Bytes::from(vec![0u8; 1024])),
        );
        let f2 = f1.clone();
        let f3 = f1.clone();

        tx.try_send(f1).expect("first 1024B fits in 2048B budget");
        tx.try_send(f2).expect("second 1024B fills 2048B budget");
        assert_eq!(tx.queued_bytes(), 2048);

        // Third frame exceeds 2048B budget — must be rejected without leaking budget.
        assert_eq!(tx.try_send(f3), Err(DownstreamSendError::Full));
        assert_eq!(tx.queued_bytes(), 2048);

        // Receiving and dropping one item frees 1024B for a new frame.
        let item = rx.try_recv().unwrap();
        assert_eq!(tx.queued_bytes(), 2048);
        drop(item);
        assert_eq!(tx.queued_bytes(), 1024);

        let f4 = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id: StreamId(1),
                extent_id: ExtentId(2),
                epoch: Epoch(0),
                checksum: 2,
                committed_bytes: 1024,
            },
            Some(Bytes::from(vec![0u8; 1024])),
        );
        tx.try_send(f4)
            .expect("budget restored after QueuedFrame drop");
        assert_eq!(tx.queued_bytes(), 2048);

        // Dropping receiver releases all remaining queued frames.
        drop(rx);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn downstream_sender_enforces_frame_cap_and_restores_bytes() {
        use bytes::Bytes;

        let (tx, mut rx) = DownstreamSender::channel(2, 1024 * 1024);
        let make_frame = || {
            Frame::new(
                VariableHeader::ForwardChecksum {
                    stream_id: StreamId(1),
                    extent_id: ExtentId(1),
                    epoch: Epoch(0),
                    checksum: 0,
                    committed_bytes: 512,
                },
                Some(Bytes::from(vec![1u8; 512])),
            )
        };

        tx.try_send(make_frame()).unwrap();
        tx.try_send(make_frame()).unwrap();
        assert_eq!(tx.queued_bytes(), 1024);

        // Channel frame capacity (2) hit — byte budget must NOT leak.
        assert_eq!(tx.try_send(make_frame()), Err(DownstreamSendError::Full));
        assert_eq!(tx.queued_bytes(), 1024);

        let mut guard = WriteBatchGuard::new(&tx.usage);
        let frame = guard.take(rx.try_recv_raw().unwrap());
        assert_eq!(guard.bytes, 512);
        assert_eq!(frame.payload.as_ref().unwrap().len(), 512);
        assert_eq!(tx.queued_bytes(), 1024);
        guard.finish(tx.occupied_frames());
        assert_eq!(tx.queued_bytes(), 512);
        drop(rx);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn downstream_writer_early_exit_refunds_only_extracted_work() {
        let (tx, mut rx) = DownstreamSender::test_channel(4);
        for _ in 0..4 {
            tx.try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                .unwrap();
        }
        let mut guard = WriteBatchGuard::new(&tx.usage);
        for _ in 0..3 {
            guard.take(rx.try_recv_raw().unwrap());
        }
        drop(guard);
        assert_eq!(tx.occupied_frames(), 1);
        assert_eq!(tx.queued_bytes(), MIN_QUEUED_FRAME_BYTES);
        assert_eq!(tx.tx.capacity(), 3);
        drop(rx);
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[tokio::test]
    async fn downstream_cancelled_write_releases_bytes_not_reused_slots() {
        let (tx, mut rx) = DownstreamSender::channel(
            MAX_WRITEV_BATCH,
            (MAX_WRITEV_BATCH + 1) * MIN_QUEUED_FRAME_BYTES,
        );
        let tick = || Frame::system_tick(StreamId(1), Epoch(1));
        for _ in 0..MAX_WRITEV_BATCH {
            tx.try_send(tick()).unwrap();
        }
        let mut write = Box::pin(async {
            let mut guard = WriteBatchGuard::new(&tx.usage);
            for _ in 0..MAX_WRITEV_BATCH {
                guard.take(rx.try_recv_raw().unwrap());
            }
            guard.set_cur_frames(rx.len());
            std::future::pending::<()>().await;
        });
        assert!(futures_util::poll!(&mut write).is_pending());
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(tx.tx.capacity(), MAX_WRITEV_BATCH);
        tx.try_send(tick()).unwrap();
        assert_eq!(tx.try_send(tick()), Err(DownstreamSendError::Full));
        drop(write);
        assert_eq!(tx.occupied_frames(), 1);
        assert_eq!(tx.queued_bytes(), MIN_QUEUED_FRAME_BYTES);
        drop(rx);
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn stats_refreshes_throttled_gauge_on_stalled_shard() {
        let store = Arc::new(ExtentNodeStore::new());
        let pool = DownstreamPool::with_conns_per_peer(store, 1);
        let (tx, _rx) = DownstreamSender::test_channel(4096);
        let mut writers = HashMap::new();
        writers.insert(
            ("127.0.0.1:19998".to_string(), 0),
            WriterHandle { tx: tx.clone() },
        );
        pool.writers.store(Arc::new(writers));

        // Occupy above BACKLOG_BYTES (8 MiB) and simulate elapsed grace with no
        // further reserve/release activity.
        let big = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id: StreamId(1),
                extent_id: ExtentId(1),
                epoch: Epoch(1),
                checksum: 0,
                committed_bytes: 8 * 1024 * 1024,
            },
            Some(bytes::Bytes::from(vec![0u8; 8 * 1024 * 1024])),
        );
        tx.try_send(big).unwrap();
        assert_eq!(pool.stats().throttled_shards, 0);

        tx.usage
            .set_high_since_for_test(std::time::Instant::now() - Duration::from_millis(20));
        assert_eq!(pool.stats().throttled_shards, 1);
    }
}
