use std::io::ErrorKind;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[cfg(feature = "tracing")]
use fastrace::Span;
#[cfg(feature = "tracing")]
use fastrace::collector::SpanContext;
#[cfg(feature = "tracing")]
use fastrace::future::FutureExt as FastraceFutureExt;
use futures_util::{FutureExt, SinkExt, StreamExt};
use log::{debug, error, info};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};
use tokio_util::codec::Framed;

use bytes::BytesMut;
use common::types::{Epoch, ExtentId, Opcode, StreamId};
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use rpc::vectored::write_frames_vectored;

/// Buffer capacity for hot-path TCP FramedRead / FramedWrite codecs (128 KiB,
/// large enough to decode 16×4 KiB auto-coalesced `AppendBatch` / `ForwardBatch`
/// frames without `BytesMut::reserve_inner` reallocation while keeping per-connection
/// L2 cache footprint compact).
const CODEC_BUFFER_CAPACITY: usize = 128 * 1024;

/// Sample 1 in every 1024 hot-path data-plane operations (`Append`, `Forward`, `Watermark`)
/// so the fast path incurs only a single counter increment + bitmask while still emitting
/// periodic end-to-end traces when a `fastrace` reporter is configured.
const HOT_PATH_SAMPLE_MASK: u64 = 0x3ff;

/// Await `fut` inside a fastrace span when the `tracing` feature is on, a reporter is
/// installed, and `sampled` is true. The span expression is not compiled otherwise.
macro_rules! maybe_in_span {
    ($sampled:expr, $span:expr, $fut:expr) => {{
        #[cfg(feature = "tracing")]
        {
            if $sampled && common::stats::tracing_active() {
                let span = $span;
                $fut.in_span(span).await
            } else {
                $fut.await
            }
        }
        #[cfg(not(feature = "tracing"))]
        {
            let _ = $sampled;
            $fut.await
        }
    }};
}

fn is_hot_data_plane_opcode(opcode: Opcode) -> bool {
    matches!(
        opcode,
        Opcode::Append | Opcode::Forward | Opcode::Watermark | Opcode::Heartbeat
    )
}

#[inline]
fn same_append_batch(stream_id: StreamId, epoch: Epoch, next: &Frame) -> bool {
    matches!(next.variable_header, VariableHeader::Append { .. })
        && next.stream_id() == stream_id
        && next.epoch() == epoch
}

#[inline]
fn forward_batch_key(frame: &Frame) -> Option<(StreamId, ExtentId, Epoch)> {
    match &frame.variable_header {
        VariableHeader::Forward {
            stream_id,
            extent_id,
            epoch,
            ..
        } => Some((*stream_id, *extent_id, *epoch)),
        _ => None,
    }
}

/// Trait implemented by ExtentNode and StreamManager to handle incoming frames.
///
/// Returns `Some(Frame)` for immediate responses, or `None` when the response
/// is deferred (e.g., Primary ExtentNode waiting for replication watermark before ACKing).
///
/// `response_tx` is an optional per-connection channel for sending deferred responses.
/// When the handler returns `None`, it may later send frames through this channel.
pub trait RequestHandler: Send + Sync + 'static {
    fn handle_frame(
        &self,
        frame: Frame,
        response_tx: Option<&mpsc::Sender<Frame>>,
    ) -> impl std::future::Future<Output = Option<Frame>> + Send;

    /// Handle a batch of Append frames targeting the same stream/extent.
    ///
    /// Default implementation falls back to per-frame `handle_frame()`.
    /// `ExtentNodeStore` overrides this with an optimized path that amortizes
    /// map lookups, leader elections, and ReplicaInfo access across the batch.
    fn handle_append_batch(
        &self,
        frames: &[Frame],
        response_tx: Option<&mpsc::Sender<Frame>>,
    ) -> impl std::future::Future<Output = Vec<Frame>> + Send {
        async move {
            let mut responses = Vec::new();
            for frame in frames {
                if let Some(resp) = self.handle_frame(frame.clone(), response_tx).await {
                    responses.push(resp);
                }
            }
            responses
        }
    }

    /// Handle a batch of `Forward` frames targeting the same `(stream_id, extent_id, epoch)`.
    ///
    /// Returns at most ONE cumulative `Watermark` frame for the entire batch.
    /// Default implementation falls back to per-frame `handle_frame()`, keeping the last response.
    fn handle_forward_batch(
        &self,
        frames: &[Frame],
    ) -> impl std::future::Future<Output = Option<Frame>> + Send {
        async move {
            let mut last_resp = None;
            for frame in frames {
                if let Some(resp) = self.handle_frame(frame.clone(), None).await {
                    last_resp = Some(resp);
                }
            }
            last_resp
        }
    }
}

/// A TCP server identified by a name (e.g., "ExtentNode", "StreamManager").
///
/// The name is included in server lifecycle log messages so that log output
/// clearly identifies this server's role.
///
/// Use [`Server::builder`] to construct a `Server` via the fluent builder API.
pub struct Server<H: RequestHandler> {
    name: String,
    listener: TcpListener,
    handler: Arc<H>,
    deferred: bool,
    multiplexed: bool,
    shutdown_rx: Option<broadcast::Receiver<()>>,
    active_connections: Option<Arc<AtomicU64>>,
}

impl<H: RequestHandler> Server<H> {
    /// Create a new [`ServerBuilder`] with the given name.
    ///
    /// The name identifies this server's role in log output (e.g., "ExtentNode",
    /// "StreamManager-us-west-1").
    pub fn builder(name: impl Into<String>) -> ServerBuilder<H> {
        ServerBuilder {
            name: name.into(),
            listener: None,
            handler: None,
            deferred: false,
            multiplexed: false,
            shutdown_rx: None,
            active_connections: None,
        }
    }

    /// Run the accept loop.
    ///
    /// Returns when the shutdown signal is received (if configured), or runs
    /// forever if no shutdown receiver was provided.
    pub async fn run(mut self) {
        let local_addr = self.listener.local_addr().expect("listener has local addr");
        info!(
            "[server={}] listening on {} (deferred={}, multiplexed={})",
            self.name, local_addr, self.deferred, self.multiplexed,
        );

        let mut conn_tasks = tokio::task::JoinSet::new();
        let mut accept_backoff = Duration::ZERO;
        loop {
            while conn_tasks.try_join_next().is_some() {}
            let accept_result = if let Some(ref mut shutdown) = self.shutdown_rx {
                tokio::select! {
                    result = self.listener.accept() => Some(result),
                    _ = shutdown.recv() => {
                        info!("[server={}] shutdown signal received", self.name);
                        None
                    }
                }
            } else {
                Some(self.listener.accept().await)
            };

            match accept_result {
                Some(Ok((stream, _addr))) => {
                    accept_backoff = Duration::ZERO;
                    // Disable Nagle's algorithm for low-latency RPC.
                    let _ = stream.set_nodelay(true);
                    let handler = Arc::clone(&self.handler);
                    let deferred = self.deferred;
                    let multiplexed = self.multiplexed;
                    let active_conns = self.active_connections.clone();
                    if let Some(ref counter) = active_conns {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    conn_tasks.spawn(async move {
                        struct ConnGuard(Option<Arc<AtomicU64>>);
                        impl Drop for ConnGuard {
                            fn drop(&mut self) {
                                if let Some(ref counter) = self.0 {
                                    counter.fetch_sub(1, Ordering::Relaxed);
                                }
                            }
                        }
                        let _conn_guard = ConnGuard(active_conns);
                        if deferred {
                            serve_connection_with_deferred(stream, handler).await;
                        } else if multiplexed {
                            serve_connection_multiplexed(stream, handler).await;
                        } else {
                            serve_connection(stream, handler).await;
                        }
                    });
                }
                Some(Err(e)) => {
                    if is_transient_connection_accept_error(&e) {
                        debug!("[server={}] transient accept error: {e}", self.name);
                        continue;
                    }
                    // Resource exhaustion (e.g. EMFILE/ENFILE) leaves the queued
                    // connection in the kernel listen backlog; back off instead
                    // of busy-looping and flooding logs.
                    accept_backoff = next_accept_backoff(accept_backoff);
                    error!(
                        "[server={}] accept error (backing off {:?}): {e}",
                        self.name, accept_backoff
                    );
                    if let Some(ref mut shutdown) = self.shutdown_rx {
                        tokio::select! {
                            _ = tokio::time::sleep(accept_backoff) => {}
                            _ = shutdown.recv() => {
                                info!("[server={}] shutdown signal received", self.name);
                                break;
                            }
                        }
                    } else {
                        tokio::time::sleep(accept_backoff).await;
                    }
                }
                None => break, // shutdown
            }
        }

        conn_tasks.abort_all();
        while conn_tasks.join_next().await.is_some() {}
        info!("[server={}] stopped", self.name);
    }
}

/// Builder for constructing a [`Server`].
pub struct ServerBuilder<H: RequestHandler> {
    name: String,
    listener: Option<TcpListener>,
    handler: Option<Arc<H>>,
    deferred: bool,
    multiplexed: bool,
    shutdown_rx: Option<broadcast::Receiver<()>>,
    active_connections: Option<Arc<AtomicU64>>,
}

impl<H: RequestHandler> ServerBuilder<H> {
    /// Set the TCP listener for the server.
    pub fn listener(mut self, listener: TcpListener) -> Self {
        self.listener = Some(listener);
        self
    }

    /// Set the request handler.
    pub fn handler(mut self, handler: Arc<H>) -> Self {
        self.handler = Some(handler);
        self
    }

    /// Enable deferred response mode (used by ExtentNode for quorum replication).
    ///
    /// Default is `false` (immediate response mode).
    pub fn deferred(mut self, deferred: bool) -> Self {
        self.deferred = deferred;
        self
    }

    /// Enable concurrent per-connection `request_id`-multiplexed execution
    /// (used by StreamManager so slow RPCs such as `UpdateExtentProgressBatch`
    /// never head-of-line block `Heartbeat` or `UpdateExtentImmutable` on the
    /// same TCP connection).
    ///
    /// Default is `false`.
    pub fn multiplexed(mut self, multiplexed: bool) -> Self {
        self.multiplexed = multiplexed;
        self
    }

    /// Set a shutdown signal receiver for graceful termination.
    ///
    /// When the corresponding `broadcast::Sender` sends a value, the server
    /// stops accepting new connections and returns from `run()`.
    pub fn shutdown(mut self, shutdown_rx: broadcast::Receiver<()>) -> Self {
        self.shutdown_rx = Some(shutdown_rx);
        self
    }

    /// Optional shared atomic gauge tracking active accepted TCP connections.
    pub fn active_connections(mut self, counter: Arc<AtomicU64>) -> Self {
        self.active_connections = Some(counter);
        self
    }

    /// Build the [`Server`]. Panics if `listener` or `handler` is not set.
    pub fn build(self) -> Server<H> {
        Server {
            name: self.name,
            listener: self.listener.expect("Server requires a listener"),
            handler: self.handler.expect("Server requires a handler"),
            deferred: self.deferred,
            multiplexed: self.multiplexed,
            shutdown_rx: self.shutdown_rx,
            active_connections: self.active_connections,
        }
    }
}

/// Serve a single TCP connection: read frames, dispatch to handler, write responses.
async fn serve_connection<H: RequestHandler>(stream: TcpStream, handler: Arc<H>) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".into());

    info!("[peer={peer}] accepted");

    let mut framed = Framed::new(stream, FrameCodec);
    let mut hot_seq: u64 = 0;

    while let Some(result) = framed.next().await {
        match result {
            Ok(frame) => {
                let opcode = frame.opcode();
                let should_trace = if is_hot_data_plane_opcode(opcode) {
                    hot_seq = hot_seq.wrapping_add(1);
                    (hot_seq & HOT_PATH_SAMPLE_MASK) == 0
                } else {
                    true
                };
                let response = maybe_in_span!(
                    should_trace,
                    Span::root("rpc.handle_frame", SpanContext::random())
                        .with_property(|| ("rpc.opcode", format!("{opcode:?}")))
                        .with_property(|| ("net.peer.addr", peer.clone()))
                        .with_property(|| ("span.kind", "server")),
                    handler.handle_frame(frame, None)
                );
                if let Some(response) = response
                    && let Err(e) = framed.send(response).await
                {
                    error!("[peer={peer}] failed to send response: {e}");
                    return;
                }
            }
            Err(e) => {
                error!("[peer={peer}] frame decode error: {e}");
                return;
            }
        }
    }

    info!("[peer={peer}] closed");
}

/// Serve a single TCP connection with bounded concurrent `request_id`-multiplexed
/// request execution.
///
/// Responses are written back asynchronously as each request completes via
/// vectored `writev` batching, so slow RPCs never head-of-line block faster
/// RPCs sharing the same TCP socket.
async fn serve_connection_multiplexed<H: RequestHandler>(stream: TcpStream, handler: Arc<H>) {
    const MAX_IN_FLIGHT_REQUESTS: usize = 256;

    struct AbortOnDrop(tokio::task::AbortHandle);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".into());

    info!("[peer={peer} mode=multiplexed] accepted");

    let (read_half, mut write_half) = stream.into_split();
    let (response_tx, mut response_rx) = mpsc::channel::<Frame>(4096);

    let writer_peer = peer.clone();
    let write_task = tokio::spawn(async move {
        let mut header_buf = BytesMut::with_capacity(4096);
        let mut pending: Vec<Frame> = Vec::with_capacity(32);
        while let Some(frame) = response_rx.recv().await {
            pending.clear();
            pending.push(frame);
            while let Ok(next) = response_rx.try_recv() {
                pending.push(next);
            }
            if let Err(e) = write_frames_vectored(&mut write_half, &mut header_buf, &pending).await
            {
                error!(
                    "[peer={writer_peer} mode=multiplexed writer] failed to write responses: {e}"
                );
                return;
            }
        }
    });
    let _write_abort = AbortOnDrop(write_task.abort_handle());

    let mut framed_read =
        tokio_util::codec::FramedRead::with_capacity(read_half, FrameCodec, CODEC_BUFFER_CAPACITY);
    let sem = Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_REQUESTS));
    let mut in_flight = tokio::task::JoinSet::new();
    let mut hot_seq: u64 = 0;

    while let Some(result) = framed_read.next().await {
        match result {
            Ok(frame) => {
                while in_flight.try_join_next().is_some() {}
                if response_tx.is_closed() {
                    break;
                }
                let Ok(permit) = Arc::clone(&sem).acquire_owned().await else {
                    break;
                };
                let opcode = frame.opcode();
                let should_trace = if is_hot_data_plane_opcode(opcode) {
                    hot_seq = hot_seq.wrapping_add(1);
                    (hot_seq & HOT_PATH_SAMPLE_MASK) == 0
                } else {
                    true
                };
                let handler = Arc::clone(&handler);
                let tx = response_tx.clone();
                #[cfg(feature = "tracing")]
                let peer_label = peer.clone();
                in_flight.spawn(async move {
                    let _permit = permit;
                    let response = maybe_in_span!(
                        should_trace,
                        Span::root("rpc.handle_frame", SpanContext::random())
                            .with_property(|| ("rpc.opcode", format!("{opcode:?}")))
                            .with_property(|| ("net.peer.addr", peer_label))
                            .with_property(|| ("span.kind", "server")),
                        handler.handle_frame(frame, None)
                    );
                    if let Some(resp) = response {
                        let _ = tx.send(resp).await;
                    }
                });
            }
            Err(e) => {
                error!("[peer={peer} mode=multiplexed] frame decode error: {e}");
                break;
            }
        }
    }

    while in_flight.join_next().await.is_some() {}
    drop(response_tx);
    let _ = write_task.await;
    info!("[peer={peer} mode=multiplexed] closed");
}

/// Serve a connection with deferred response support.
///
/// Splits the TCP connection into a read task and a write task, connected by
/// a per-connection mpsc channel. This enables deferred responses: the handler
/// can return `None` for an Append, and later the WatermarkHandler sends the
/// AppendAck through the channel.
///
/// The read task uses greedy batching: when it receives an Append frame, it
/// peeks ahead for more Appends targeting the same stream/extent (via
/// `now_or_never()`) and dispatches them as a single batch through
/// `handle_append_batch()`. This amortizes map lookups and leader elections.
///
/// The write task uses feed+flush batching: it feeds all immediately-available
/// response frames into the codec buffer, then flushes once per batch to reduce
/// syscalls.
async fn serve_connection_with_deferred<H: RequestHandler>(stream: TcpStream, handler: Arc<H>) {
    let peer = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_else(|_| "unknown".into());

    info!("[peer={peer} mode=deferred] accepted");

    let (read_half, mut write_half) = stream.into_split();
    // Generous per-connection response queue to prevent ACK drops under burst
    // multiplexing across many streams (#10).
    let (response_tx, mut response_rx) = mpsc::channel::<Frame>(16_384);

    // Write task: drain response channel and transmit via zero-copy scatter-gather `writev`.
    let writer_peer = peer.clone();
    let write_task = tokio::spawn(async move {
        let mut header_buf = BytesMut::with_capacity(4096);
        let mut pending: Vec<Frame> = Vec::with_capacity(64);
        while let Some(frame) = response_rx.recv().await {
            pending.clear();
            pending.push(frame);
            while let Ok(next) = response_rx.try_recv() {
                pending.push(next);
            }
            if let Err(e) = write_frames_vectored(&mut write_half, &mut header_buf, &pending).await
            {
                error!("[peer={writer_peer} writer] failed to write responses: {e}");
                return;
            }
        }
        info!("[peer={writer_peer} writer] done");
    });

    // Read task: read client frames, batch consecutive same-extent Appends & Forwards.
    let mut framed_read =
        tokio_util::codec::FramedRead::with_capacity(read_half, FrameCodec, CODEC_BUFFER_CAPACITY);
    let mut look_ahead: Option<Frame> = None;
    let mut batch: Vec<Frame> = Vec::with_capacity(64);
    let mut hot_seq: u64 = 0;

    'outer: loop {
        // Get the next frame: from look_ahead or from the wire.
        let frame = if let Some(f) = look_ahead.take() {
            f
        } else {
            match framed_read.next().await {
                Some(Ok(f)) => f,
                Some(Err(e)) => {
                    error!("[peer={peer}] frame decode error: {e}");
                    break;
                }
                None => break, // connection closed
            }
        };

        if matches!(frame.variable_header, VariableHeader::Append { .. }) {
            // Cap server-side coalesced batch size so downstream ForwardBatch frames
            // stay well below DownstreamSender's 32 MiB byte budget (#9).
            const MAX_COALESCED_BATCH_BYTES: usize = 8 * 1024 * 1024;
            const MAX_COALESCED_BATCH_FRAMES: usize = 1024;

            let batch_stream_id = frame.stream_id();
            let batch_epoch = frame.epoch();
            let mut batch_bytes = frame.payload.as_ref().map_or(0, |p| p.len());
            let mut batch_span = frame.offset_span();
            batch.clear();
            batch.push(frame);

            // Greedily extend: only same-stream, same-client-epoch appends
            // may share one optimized authorization decision, bounded by bytes & count.
            while batch.len() < MAX_COALESCED_BATCH_FRAMES
                && batch_bytes < MAX_COALESCED_BATCH_BYTES
                && let Some(result) = framed_read.next().now_or_never()
            {
                match result {
                    Some(Ok(next)) => {
                        let next_bytes = next.payload.as_ref().map_or(0, |p| p.len());
                        if same_append_batch(batch_stream_id, batch_epoch, &next)
                            && batch_bytes.saturating_add(next_bytes) <= MAX_COALESCED_BATCH_BYTES
                            && let Some(span) = batch_span.checked_add(next.offset_span())
                        {
                            batch_span = span;
                            batch_bytes += next_bytes;
                            batch.push(next);
                        } else {
                            // Save for next iteration — don't process inline.
                            look_ahead = Some(next);
                            break;
                        }
                    }
                    Some(Err(e)) => {
                        error!("[peer={peer}] frame decode error: {e}");
                        break 'outer;
                    }
                    None => break 'outer, // connection closed
                }
            }

            hot_seq = hot_seq.wrapping_add(1);
            let responses = maybe_in_span!(
                (hot_seq & HOT_PATH_SAMPLE_MASK) == 0,
                Span::root("rpc.append_batch", SpanContext::random())
                    .with_property(|| ("rpc.batch_size", batch.len().to_string()))
                    .with_property(|| ("stream.id", batch_stream_id.to_string()))
                    .with_property(|| ("net.peer.addr", peer.clone()))
                    .with_property(|| ("span.kind", "server")),
                handler.handle_append_batch(&batch, Some(&response_tx))
            );
            for response in responses {
                if response_tx.send(response).await.is_err() {
                    error!("[peer={peer}] response channel closed");
                    break 'outer;
                }
            }
        } else if let Some((fwd_stream_id, fwd_extent_id, fwd_epoch)) = forward_batch_key(&frame) {
            // Secondary replication fast path: greedily batch consecutive Forward
            // frames for the same (stream_id, extent_id, epoch) and emit a single
            // cumulative Watermark frame for the entire batch.
            const MAX_COALESCED_FWD_BYTES: usize = 8 * 1024 * 1024;
            const MAX_COALESCED_FWD_FRAMES: usize = 1024;

            let mut fwd_bytes = frame.payload.as_ref().map_or(0, |p| p.len());
            batch.clear();
            batch.push(frame);

            while batch.len() < MAX_COALESCED_FWD_FRAMES
                && fwd_bytes < MAX_COALESCED_FWD_BYTES
                && let Some(result) = framed_read.next().now_or_never()
            {
                match result {
                    Some(Ok(next)) => {
                        let next_bytes = next.payload.as_ref().map_or(0, |p| p.len());
                        if forward_batch_key(&next)
                            == Some((fwd_stream_id, fwd_extent_id, fwd_epoch))
                            && fwd_bytes.saturating_add(next_bytes) <= MAX_COALESCED_FWD_BYTES
                        {
                            fwd_bytes += next_bytes;
                            batch.push(next);
                        } else {
                            look_ahead = Some(next);
                            break;
                        }
                    }
                    Some(Err(e)) => {
                        error!("[peer={peer}] frame decode error: {e}");
                        break 'outer;
                    }
                    None => break 'outer,
                }
            }

            hot_seq = hot_seq.wrapping_add(1);
            let resp = maybe_in_span!(
                (hot_seq & HOT_PATH_SAMPLE_MASK) == 0,
                Span::root("rpc.forward_batch", SpanContext::random())
                    .with_property(|| ("rpc.batch_size", batch.len().to_string()))
                    .with_property(|| ("stream.id", fwd_stream_id.to_string()))
                    .with_property(|| ("extent.id", fwd_extent_id.to_string()))
                    .with_property(|| ("net.peer.addr", peer.clone()))
                    .with_property(|| ("span.kind", "server")),
                handler.handle_forward_batch(&batch)
            );
            if let Some(resp) = resp
                && response_tx.send(resp).await.is_err()
            {
                error!("[peer={peer}] response channel closed");
                break;
            }
        } else {
            // Non-append: process individually; trace control-plane RPCs unconditionally
            // and sample hot data-plane frames (Forward / Watermark / Heartbeat).
            let opcode = frame.opcode();
            let should_trace = if is_hot_data_plane_opcode(opcode) {
                hot_seq = hot_seq.wrapping_add(1);
                (hot_seq & HOT_PATH_SAMPLE_MASK) == 0
            } else {
                true
            };
            let resp = maybe_in_span!(
                should_trace,
                Span::root("rpc.handle_frame", SpanContext::random())
                    .with_property(|| ("rpc.opcode", format!("{opcode:?}")))
                    .with_property(|| ("net.peer.addr", peer.clone()))
                    .with_property(|| ("span.kind", "server")),
                handler.handle_frame(frame, Some(&response_tx))
            );
            if let Some(resp) = resp
                && response_tx.send(resp).await.is_err()
            {
                error!("[peer={peer}] response channel closed");
                break;
            }
        }
    }

    // Drop the sender so the write task finishes.
    drop(response_tx);
    // Abort the write task in case PendingAck clones keep the channel alive
    // after the client disconnects. Without this, the write task blocks forever
    // on response_rx.recv() because the channel never fully closes.
    write_task.abort();
    let _ = write_task.await;
    info!("[peer={peer} mode=deferred] closed");
}

/// Returns `true` for per-connection accept errors where the pending entry has
/// already been removed from the kernel listen queue (so retrying immediately
/// will not spin-loop).
fn is_transient_connection_accept_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::BrokenPipe
            | ErrorKind::Interrupted
    )
}

/// Exponential accept-loop backoff capped at 1 s for resource-exhaustion errors
/// (`EMFILE`, `ENFILE`, `ENOMEM`, etc.).
fn next_accept_backoff(prev: Duration) -> Duration {
    if prev.is_zero() {
        Duration::from_millis(50)
    } else {
        (prev * 2).min(Duration::from_secs(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, StreamId};
    use rpc::frame::VariableHeader;

    #[test]
    fn append_batch_key_includes_epoch() {
        let first = Frame::new(
            VariableHeader::Append {
                request_id: 1,
                stream_id: StreamId(7),
                epoch: Epoch(3),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            None,
        );
        let next = Frame::new(
            VariableHeader::Append {
                request_id: 2,
                stream_id: StreamId(7),
                epoch: Epoch(4),
                offset_span: 1,
                timestamp_ms: 0,
                sequence: common::types::EntrySequence::NONE,
            },
            None,
        );

        assert!(!same_append_batch(first.stream_id(), first.epoch(), &next));
    }

    #[tokio::test]
    async fn multiplexed_server_returns_fast_response_ahead_of_slow_request() {
        struct SlowFirstHandler;
        impl RequestHandler for SlowFirstHandler {
            async fn handle_frame(
                &self,
                frame: Frame,
                _response_tx: Option<&mpsc::Sender<Frame>>,
            ) -> Option<Frame> {
                let req_id = frame.request_id();
                if req_id == 1 {
                    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
                }
                Some(Frame::new(
                    VariableHeader::HeartbeatAck {
                        request_id: req_id,
                        arena_hints: Vec::new(),
                    },
                    None,
                ))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let server_task = tokio::spawn(async move {
            Server::builder("test-mux")
                .listener(listener)
                .handler(Arc::new(SlowFirstHandler))
                .multiplexed(true)
                .shutdown(shutdown_rx)
                .build()
                .run()
                .await;
        });

        let stream = TcpStream::connect(addr).await.unwrap();
        let mut framed = Framed::new(stream, FrameCodec);
        for req_id in [1u32, 2u32] {
            framed
                .send(Frame::new(
                    VariableHeader::Heartbeat {
                        request_id: req_id,
                        node_id: "en-1".to_string(),
                        metrics: common::types::NodeMetrics::default(),
                        arena: common::types::ArenaReport::default(),
                    },
                    None,
                ))
                .await
                .unwrap();
        }

        let first_resp = framed.next().await.unwrap().unwrap();
        let second_resp = framed.next().await.unwrap().unwrap();
        assert_eq!(
            first_resp.request_id(),
            2,
            "fast request 2 must complete ahead of slow request 1 on multiplexed connection"
        );
        assert_eq!(second_resp.request_id(), 1);

        let _ = shutdown_tx.send(());
        let _ = server_task.await;
    }

    #[test]
    fn accept_error_classification_and_backoff_progression() {
        assert!(is_transient_connection_accept_error(&std::io::Error::from(
            ErrorKind::ConnectionReset
        )));
        assert!(is_transient_connection_accept_error(&std::io::Error::from(
            ErrorKind::ConnectionAborted
        )));
        assert!(is_transient_connection_accept_error(&std::io::Error::from(
            ErrorKind::Interrupted
        )));
        assert!(!is_transient_connection_accept_error(
            &std::io::Error::from_raw_os_error(24) // EMFILE
        ));

        let mut d = Duration::ZERO;
        d = next_accept_backoff(d);
        assert_eq!(d, Duration::from_millis(50));
        d = next_accept_backoff(d);
        assert_eq!(d, Duration::from_millis(100));
        for _ in 0..10 {
            d = next_accept_backoff(d);
        }
        assert_eq!(d, Duration::from_secs(1));
    }
}
