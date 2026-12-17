mod admin;
mod data;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{
    EpochSealedSnafu, EpochStaleSnafu, InternalSnafu, InvalidOffsetSnafu,
    InvalidProducerEpochSnafu, InvalidRequestSnafu, NetworkSnafu, NodeShuttingDownSnafu,
    NotPrimarySnafu, OutOfOrderSequenceSnafu, PayloadTooLargeSnafu, ReplicationTimeoutSnafu,
    ResourceExhaustedSnafu, SealRequiredSnafu, StorageError, StreamAlreadyExistsSnafu,
    UnknownNodeSnafu, UnknownProducerIdSnafu, UnknownStreamSnafu,
};
use common::hasher::IdentityBuildHasher;
use common::types::{ENTRY_HEADER_SIZE, ErrorCode, Offset, StreamId, TimestampType};
use futures_util::StreamExt;
use log::warn;
use parking_lot::Mutex as SyncMutex;
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use rpc::vectored::write_frames_vectored;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::codec::FramedRead;

/// Maximum number of queued single `Append` frames auto-coalesced into one `AppendBatch`.
const MAX_COALESCED_RECORDS: usize = 64;
/// Maximum raw byte size of one auto-coalesced `AppendBatch` payload (256 KiB).
const MAX_COALESCED_BYTES: usize = 256 * 1024;

type ResponseTx = oneshot::Sender<Result<Frame, StorageError>>;
/// Per-waiter metadata for auto-coalesced `Append` -> `AppendBatch` requests:
/// `(original_request_id, offset_span, requested_timestamp_ms, response_tx)`.
type CoalescedWaiters = Vec<(u32, u32, u64, ResponseTx)>;

enum PendingWaiter {
    Single(ResponseTx),
    Coalesced(CoalescedWaiters),
}

type PendingMap = HashMap<u32, PendingWaiter, IdentityBuildHasher>;

struct PendingState {
    map: PendingMap,
    closed: bool,
}

struct Inner {
    write_tx: mpsc::Sender<Frame>,
    pending: SyncMutex<PendingState>,
    next_request_id: AtomicU32,
    closed: AtomicBool,
    close_notify: Notify,
}

impl Inner {
    /// Atomically mark this connection closed and fail all pending waiters.
    ///
    /// Serialized under the `pending` lock so `send_request` can never insert
    /// a waiter after `reader_task` or `writer_task` has drained the map.
    fn close_and_fail_pending(&self, msg: &str) {
        let mut state = self.pending.lock();
        state.closed = true;
        self.closed.store(true, Ordering::Release);
        StreamClient::fail_pending_map(&mut state.map, msg);
        self.close_notify.notify_waiters();
    }
}

/// Cancellation-safe RAII guard that removes a pending waiter from
/// `Inner::pending` if a request future is timed out or dropped externally
/// (e.g., outer timeout or losing branch of a hedged read), leaving the live
/// socket untouched.
struct PendingWaiterGuard<'a> {
    inner: &'a Inner,
    request_id: u32,
    armed: bool,
}

impl Drop for PendingWaiterGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self.inner.pending.lock();
        if state.map.remove(&self.request_id).is_none() {
            state.map.retain(|_, waiter| match waiter {
                PendingWaiter::Single(tx) => !tx.is_closed(),
                PendingWaiter::Coalesced(waiters) => {
                    waiters.iter().any(|(_, _, _, tx)| !tx.is_closed())
                }
            });
        }
    }
}

/// A client for communicating with an Extent Node or Stream Manager.
///
/// Supports pipelining: multiple requests can be in-flight simultaneously.
/// All public methods take `&self`, enabling shared ownership via `Arc`.
pub struct StreamClient {
    inner: Arc<Inner>,
    request_timeout: Duration,
    primary_cache: Mutex<HashMap<StreamId, String>>,
    _reader_handle: JoinHandle<()>,
    _writer_handle: JoinHandle<()>,
}

impl Drop for StreamClient {
    fn drop(&mut self) {
        self._reader_handle.abort();
        self._writer_handle.abort();
    }
}

impl StreamClient {
    /// Connect to a storage service endpoint with default timeouts.
    pub async fn connect(addr: &str) -> Result<Self, StorageError> {
        Self::connect_with_timeouts(
            addr,
            Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            Duration::from_millis(DEFAULT_SM_REQUEST_TIMEOUT_MS),
        )
        .await
    }

    /// Connect to a storage service endpoint with custom timeouts.
    pub async fn connect_with_timeouts(
        addr: &str,
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Result<Self, StorageError> {
        let stream = tokio::time::timeout(connect_timeout, TcpStream::connect(addr))
            .await
            .map_err(|_| {
                NetworkSnafu {
                    message: format!("connect timeout to {addr}"),
                }
                .build()
            })??;
        stream.set_nodelay(true).map_err(|e| {
            NetworkSnafu {
                message: format!("set TCP_NODELAY: {e}"),
            }
            .build()
        })?;

        let (read_half, write_half) = stream.into_split();
        let framed_read = FramedRead::with_capacity(read_half, FrameCodec, 64 * 1024);

        // Channel for sending frames to the writer task.
        let (write_tx, write_rx) = mpsc::channel::<Frame>(1024);

        let inner = Arc::new(Inner {
            write_tx,
            pending: SyncMutex::new(PendingState {
                map: HashMap::with_hasher(IdentityBuildHasher),
                closed: false,
            }),
            next_request_id: AtomicU32::new(1),
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
        });

        let writer_handle =
            tokio::spawn(Self::writer_task(write_half, write_rx, Arc::clone(&inner)));
        let reader_handle = tokio::spawn(Self::reader_task(framed_read, Arc::clone(&inner)));

        Ok(Self {
            inner,
            request_timeout,
            primary_cache: Mutex::new(HashMap::new()),
            _reader_handle: reader_handle,
            _writer_handle: writer_handle,
        })
    }

    /// Returns `true` once the underlying TCP connection has closed or errored.
    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.inner.pending.lock().map.len()
    }

    /// Background writer task: drains queued frames, transparently auto-coalesces
    /// consecutive same-`(stream_id, epoch)` `Append` frames into a single
    /// `AppendBatch` (zero linger delay), and transmits via zero-copy `writev`.
    async fn writer_task(
        mut write_half: tokio::net::tcp::OwnedWriteHalf,
        mut write_rx: mpsc::Receiver<Frame>,
        inner: Arc<Inner>,
    ) {
        let mut header_buf = BytesMut::with_capacity(4096);
        let mut drained: Vec<Frame> = Vec::with_capacity(64);
        let mut out_frames: Vec<Frame> = Vec::with_capacity(64);

        loop {
            let first = tokio::select! {
                biased;
                _ = inner.close_notify.notified() => break,
                maybe = write_rx.recv() => match maybe {
                    Some(frame) => frame,
                    None => break,
                },
            };
            if inner.closed.load(Ordering::Acquire) {
                break;
            }
            drained.clear();
            drained.push(first);
            while let Ok(next) = write_rx.try_recv() {
                drained.push(next);
            }

            out_frames.clear();
            let mut idx = 0usize;
            while idx < drained.len() {
                // Check if `drained[idx]` starts a run of >= 2 plain Append frames
                // targeting the same `(stream_id, epoch)`.
                if let VariableHeader::Append {
                    stream_id,
                    epoch,
                    offset_span,
                    sequence,
                    ..
                } = drained[idx].variable_header
                    && drained[idx].flags() == 0
                    && offset_span >= 1
                    && !sequence.is_enabled()
                {
                    let mut end = idx + 1;
                    let mut total_bytes =
                        ENTRY_HEADER_SIZE + drained[idx].payload.as_ref().map_or(0, Bytes::len);
                    let mut total_span = offset_span as u64;
                    while end < drained.len() && (end - idx) < MAX_COALESCED_RECORDS {
                        if let VariableHeader::Append {
                            stream_id: s2,
                            epoch: e2,
                            offset_span: sp2,
                            sequence: seq2,
                            ..
                        } = drained[end].variable_header
                            && drained[end].flags() == 0
                            && s2 == stream_id
                            && e2 == epoch
                            && sp2 >= 1
                            && !seq2.is_enabled()
                        {
                            let entry_bytes = ENTRY_HEADER_SIZE
                                + drained[end].payload.as_ref().map_or(0, Bytes::len);
                            if total_bytes + entry_bytes > MAX_COALESCED_BYTES
                                || total_span + sp2 as u64 > u32::MAX as u64
                            {
                                break;
                            }
                            total_bytes += entry_bytes;
                            total_span += sp2 as u64;
                            end += 1;
                        } else {
                            break;
                        }
                    }

                    if end - idx >= 2 {
                        const {
                            assert!(MAX_COALESCED_RECORDS <= 64);
                        }
                        let batch_req_id = inner.next_request_id.fetch_add(1, Ordering::Relaxed);
                        let mut waiters: CoalescedWaiters = Vec::with_capacity(end - idx);
                        let mut live_mask = 0u64;
                        let mut count = 0u32;

                        // Keep `inner.pending.lock()` hold time minimal: swap waiters in
                        // the map first, then pack payload bytes lock-free below.
                        {
                            let mut state = inner.pending.lock();
                            if state.closed {
                                break;
                            }
                            for (slot, frame) in drained[idx..end].iter().enumerate() {
                                let orig_id = frame.request_id();
                                if let Some(PendingWaiter::Single(tx)) = state.map.remove(&orig_id)
                                {
                                    let (span, req_ts) = match frame.variable_header {
                                        VariableHeader::Append {
                                            offset_span,
                                            timestamp_ms,
                                            ..
                                        } => (offset_span, timestamp_ms),
                                        _ => (1, 0),
                                    };
                                    live_mask |= 1u64 << slot;
                                    waiters.push((orig_id, span, req_ts, tx));
                                    count += 1;
                                }
                            }
                            if count > 0 {
                                state
                                    .map
                                    .insert(batch_req_id, PendingWaiter::Coalesced(waiters));
                            }
                        }

                        if count > 0 {
                            let mut packed = BytesMut::with_capacity(total_bytes);
                            for (slot, frame) in drained[idx..end].iter().enumerate() {
                                if (live_mask >> slot) & 1 == 0 {
                                    continue;
                                }
                                let (span, req_ts) = match frame.variable_header {
                                    VariableHeader::Append {
                                        offset_span,
                                        timestamp_ms,
                                        ..
                                    } => (offset_span, timestamp_ms),
                                    _ => (1, 0),
                                };
                                let bytes = frame.payload.as_deref().unwrap_or(&[]);
                                packed.put_u32(bytes.len() as u32);
                                packed.put_u64(req_ts);
                                packed.put_u32(span);
                                packed.extend_from_slice(bytes);
                            }
                            out_frames.push(Frame::new(
                                VariableHeader::AppendBatch {
                                    request_id: batch_req_id,
                                    stream_id,
                                    epoch,
                                    entry_count: count,
                                    sequences: Vec::new(),
                                },
                                Some(packed.freeze()),
                            ));
                        }
                        idx = end;
                        continue;
                    }
                }

                // Single frame (or non-append): move out via dummy swap? Just clone cheap Arc/Bytes.
                out_frames.push(drained[idx].clone());
                idx += 1;
            }

            if inner.closed.load(Ordering::Acquire) {
                break;
            }

            if let Err(e) =
                write_frames_vectored(&mut write_half, &mut header_buf, &out_frames).await
            {
                warn!("StreamClient writer error: {e}");
                inner.close_and_fail_pending(&format!("connection write error: {e}"));
                return;
            }
        }

        inner.close_and_fail_pending("connection closed");
    }

    fn fail_pending_map(pending: &mut PendingMap, msg: &str) {
        for (_, waiter) in pending.drain() {
            match waiter {
                PendingWaiter::Single(tx) => {
                    let _ = tx.send(Err(NetworkSnafu {
                        message: msg.to_string(),
                    }
                    .build()));
                }
                PendingWaiter::Coalesced(waiters) => {
                    for (_, _, _, tx) in waiters {
                        let _ = tx.send(Err(NetworkSnafu {
                            message: msg.to_string(),
                        }
                        .build()));
                    }
                }
            }
        }
    }

    /// Background reader task: reads response frames and dispatches them to pending callers.
    async fn reader_task(
        mut framed_read: FramedRead<tokio::net::tcp::OwnedReadHalf, FrameCodec>,
        inner: Arc<Inner>,
    ) {
        loop {
            match framed_read.next().await {
                Some(Ok(frame)) => {
                    let request_id = frame.request_id();
                    let waiter = inner.pending.lock().map.remove(&request_id);
                    match waiter {
                        Some(PendingWaiter::Single(tx)) => {
                            // Ignore send error: caller may have timed out and dropped the receiver.
                            let _ = tx.send(Ok(frame));
                        }
                        Some(PendingWaiter::Coalesced(waiters)) => match &frame.variable_header {
                            VariableHeader::AppendBatchAck {
                                stream_id,
                                epoch,
                                extent_id,
                                base_offset,
                                timestamp_ms,
                                timestamp_type,
                                trim_offset,
                                ..
                            } => {
                                let (sid, ep, eid, mut cur_offset, batch_ts, ts_type, trim) = (
                                    *stream_id,
                                    *epoch,
                                    *extent_id,
                                    base_offset.0,
                                    *timestamp_ms,
                                    *timestamp_type,
                                    *trim_offset,
                                );
                                for (orig_req_id, span, req_ts, tx) in waiters {
                                    let effective_ts = match ts_type {
                                        TimestampType::LogAppendTime => batch_ts,
                                        TimestampType::CreateTime => req_ts,
                                    };
                                    let ack = Frame::new(
                                        VariableHeader::AppendAck {
                                            request_id: orig_req_id,
                                            stream_id: sid,
                                            epoch: ep,
                                            extent_id: eid,
                                            offset: Offset(cur_offset),
                                            offset_span: span,
                                            timestamp_ms: effective_ts,
                                            trim_offset: trim,
                                        },
                                        None,
                                    );
                                    cur_offset = cur_offset.saturating_add(span as u64);
                                    let _ = tx.send(Ok(ack));
                                }
                            }
                            _ => {
                                for (orig_req_id, _, _, tx) in waiters {
                                    let mut cloned = frame.clone();
                                    if let VariableHeader::AppendAckError {
                                        ref mut request_id,
                                        ..
                                    } = cloned.variable_header
                                    {
                                        *request_id = orig_req_id;
                                    }
                                    let _ = tx.send(Ok(cloned));
                                }
                            }
                        },
                        None => {}
                    }
                }
                Some(Err(e)) => {
                    warn!("StreamClient reader error: {e}");
                    inner.close_and_fail_pending(&format!("connection read error: {e}"));
                    break;
                }
                None => {
                    inner.close_and_fail_pending("connection closed");
                    break;
                }
            }
        }
    }

    pub(super) fn alloc_request_id(&self) -> u32 {
        self.inner.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Enqueue a request frame onto `write_tx` and register its response waiter without
    /// waiting for the peer's reply yet, allowing callers to release an enqueue ordering
    /// gate before awaiting the network RTT.
    pub(super) async fn enqueue_request(
        &self,
        frame: Frame,
    ) -> Result<(u32, oneshot::Receiver<Result<Frame, StorageError>>), StorageError> {
        self.enqueue_request_with_timeout(frame, self.request_timeout)
            .await
    }

    /// Enqueue a request frame onto `write_tx` bounded by `timeout`, cleaning up
    /// the registered waiter if the enqueue times out or is cancelled externally.
    pub(super) async fn enqueue_request_with_timeout(
        &self,
        frame: Frame,
        timeout: Duration,
    ) -> Result<(u32, oneshot::Receiver<Result<Frame, StorageError>>), StorageError> {
        let request_id = frame.request_id();
        let (tx, rx) = oneshot::channel();

        // Check closed state and insert into pending map under the same lock as
        // `close_and_fail_pending` so a waiter can never be orphaned after EOF/error.
        {
            let mut state = self.inner.pending.lock();
            if state.closed {
                return Err(NetworkSnafu {
                    message: "connection closed",
                }
                .build());
            }
            state.map.insert(request_id, PendingWaiter::Single(tx));
        }

        // Guard removes the waiter if `write_tx.send(frame)` times out, fails, or
        // the outer future is cancelled while waiting for writer-channel capacity.
        let mut guard = PendingWaiterGuard {
            inner: &self.inner,
            request_id,
            armed: true,
        };
        let rx = rx;

        match tokio::time::timeout(timeout, self.inner.write_tx.send(frame)).await {
            Ok(Ok(())) => {
                guard.armed = false;
                Ok((request_id, rx))
            }
            Ok(Err(_)) => Err(NetworkSnafu {
                message: "connection closed",
            }
            .build()),
            Err(_) => Err(NetworkSnafu {
                message: "RPC request timeout",
            }
            .build()),
        }
    }

    pub(super) async fn await_enqueued_response(
        &self,
        request_id: u32,
        rx: oneshot::Receiver<Result<Frame, StorageError>>,
    ) -> Result<Frame, StorageError> {
        self.await_enqueued_response_with_timeout(request_id, rx, self.request_timeout)
            .await
    }

    pub(super) async fn await_enqueued_response_with_timeout(
        &self,
        request_id: u32,
        rx: oneshot::Receiver<Result<Frame, StorageError>>,
        timeout: Duration,
    ) -> Result<Frame, StorageError> {
        // Declare `guard` BEFORE rebinding `rx` so on cancellation or timeout `rx`
        // drops first (closing the oneshot so `tx.is_closed()` is true for both
        // Single and Coalesced batches) and `guard`'s `Drop` cleans `pending.map`.
        let mut guard = PendingWaiterGuard {
            inner: &self.inner,
            request_id,
            armed: true,
        };
        let rx = rx;

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => {
                guard.armed = false;
                result
            }
            Ok(Err(_recv_err)) => {
                guard.armed = false;
                // Sender was dropped (reader/writer task died).
                Err(NetworkSnafu {
                    message: "connection closed",
                }
                .build())
            }
            Err(_timeout) => {
                // `guard` drops on return and cleans up the pending waiter.
                Err(NetworkSnafu {
                    message: "RPC request timeout",
                }
                .build())
            }
        }
    }

    /// Supports pipelining: multiple send_request calls can be in flight concurrently.
    pub(super) async fn send_request(&self, frame: Frame) -> Result<Frame, StorageError> {
        self.send_request_with_timeout(frame, self.request_timeout)
            .await
    }

    /// Send a request frame and await its response under one shared `timeout`
    /// deadline covering both writer-channel enqueue and network RTT.
    pub(super) async fn send_request_with_timeout(
        &self,
        frame: Frame,
        timeout: Duration,
    ) -> Result<Frame, StorageError> {
        let deadline = std::time::Instant::now() + timeout;
        let (request_id, rx) = self.enqueue_request_with_timeout(frame, timeout).await?;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        self.await_enqueued_response_with_timeout(request_id, rx, remaining)
            .await
    }

    /// Send a raw frame and return the response. Used by StreamManager to communicate with ExtentNodes.
    pub async fn send_frame(&self, frame: Frame) -> Result<Frame, StorageError> {
        self.send_request(frame).await
    }

    /// Send a raw frame and wait for the response using a per-call timeout
    /// override instead of the client's default `request_timeout`.
    pub async fn send_frame_with_timeout(
        &self,
        frame: Frame,
        timeout: Duration,
    ) -> Result<Frame, StorageError> {
        self.send_request_with_timeout(frame, timeout).await
    }

    /// Send a raw frame without waiting for a response (fire-and-forget).
    /// Used for async notifications like NOTIFY_SEALED_EXTENT.
    pub async fn send_frame_no_response(&self, frame: Frame) -> Result<(), StorageError> {
        if self.is_closed() {
            return Err(NetworkSnafu {
                message: "connection closed",
            }
            .build());
        }
        self.inner.write_tx.send(frame).await.map_err(|e| {
            NetworkSnafu {
                message: format!("send failed: {e}"),
            }
            .build()
        })?;
        Ok(())
    }

    pub(crate) fn check_error(resp: &Frame) -> Result<(), StorageError> {
        if !resp.is_error_response() {
            return Ok(());
        }

        let msg = resp.error_message().to_string();
        let error_code = ErrorCode::from_u16(resp.error_code());
        Err(match error_code {
            Some(ErrorCode::UnknownStream) => UnknownStreamSnafu {
                stream_id: resp.stream_id(),
            }
            .build(),
            Some(ErrorCode::InvalidOffset) => InvalidOffsetSnafu {
                stream_id: resp.stream_id(),
                requested: resp.offset(),
                max: Offset(0),
            }
            .build(),
            Some(ErrorCode::EpochSealed) => EpochSealedSnafu {
                stream_id: resp.stream_id(),
                epoch: resp.epoch(),
                extent_id: resp.extent_id(),
            }
            .build(),
            Some(ErrorCode::EpochStale) => EpochStaleSnafu {
                stream_id: resp.stream_id(),
                epoch: resp.epoch(),
            }
            .build(),
            Some(ErrorCode::NotPrimary) => NotPrimarySnafu {
                stream_id: resp.stream_id(),
                epoch: resp.epoch(),
            }
            .build(),
            Some(ErrorCode::OutOfOrderSequence) => OutOfOrderSequenceSnafu {
                stream_id: resp.stream_id(),
                trim_offset: resp.trim_offset(),
                message: msg,
            }
            .build(),
            Some(ErrorCode::InvalidProducerEpoch) => InvalidProducerEpochSnafu {
                stream_id: resp.stream_id(),
                trim_offset: resp.trim_offset(),
                message: msg,
            }
            .build(),
            Some(ErrorCode::UnknownProducerId) => UnknownProducerIdSnafu {
                stream_id: resp.stream_id(),
                trim_offset: resp.trim_offset(),
                message: msg,
            }
            .build(),
            Some(ErrorCode::ReplicationTimeout) => ReplicationTimeoutSnafu {
                stream_id: resp.stream_id(),
                epoch: resp.epoch(),
                extent_id: resp.extent_id(),
            }
            .build(),
            Some(ErrorCode::InvalidRequest) => InvalidRequestSnafu { message: msg }.build(),
            Some(ErrorCode::PayloadTooLarge) => PayloadTooLargeSnafu { message: msg }.build(),
            Some(ErrorCode::ResourceExhausted) => ResourceExhaustedSnafu { message: msg }.build(),
            Some(ErrorCode::NodeShuttingDown) => NodeShuttingDownSnafu { message: msg }.build(),
            Some(ErrorCode::UnknownNode) => UnknownNodeSnafu { message: msg }.build(),
            Some(ErrorCode::SealRequired) => SealRequiredSnafu {
                stream_id: resp.stream_id(),
                epoch: resp.epoch(),
                extent_id: resp.extent_id(),
                message: msg,
            }
            .build(),
            Some(ErrorCode::StreamAlreadyExists) => {
                StreamAlreadyExistsSnafu { stream_name: msg }.build()
            }
            _ => InternalSnafu { message: msg }.build(),
        })
    }
}
