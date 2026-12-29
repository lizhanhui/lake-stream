mod admin;
mod data;

pub(crate) use data::CreateStreamSpec;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use bytes::BytesMut;
use common::errors::{
    EpochSealedSnafu, EpochStaleSnafu, InternalSnafu, InvalidOffsetSnafu,
    InvalidProducerEpochSnafu, InvalidRequestSnafu, NetworkSnafu, NodeShuttingDownSnafu,
    NotPrimarySnafu, OutOfOrderSequenceSnafu, PayloadTooLargeSnafu, ReplicationTimeoutSnafu,
    ResourceExhaustedSnafu, SealRequiredSnafu, StorageError, StreamAlreadyExistsSnafu,
    UnknownNodeSnafu, UnknownProducerIdSnafu, UnknownStreamSnafu,
};
use common::hasher::IdentityBuildHasher;
use common::types::{ErrorCode, Offset, StreamId};
use futures_util::StreamExt;
use log::warn;
use parking_lot::Mutex as SyncMutex;
use rpc::codec::FrameCodec;
use rpc::frame::Frame;
use rpc::vectored::write_frames_vectored;
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::codec::FramedRead;

type ResponseTx = oneshot::Sender<Result<Frame, StorageError>>;
type PendingMap = HashMap<u32, ResponseTx, IdentityBuildHasher>;

/// Typed classification for an RPC attempt so `ClusterClient` can distinguish
/// pre-dispatch transport failures (safe to rotate/retry even for non-idempotent
/// mutations) from post-dispatch uncertain outcomes and server rejections,
/// without matching error message strings.
#[derive(Debug)]
pub(crate) enum SmRpcError {
    /// Failed strictly before the request frame entered the writer queue
    /// (closed connection or writer-channel enqueue timeout).
    BeforeDispatch(StorageError),
    /// The request frame entered the writer queue and the connection closed or
    /// timed out before a response arrived; server commit status is unknown.
    Uncertain(StorageError),
    /// Server returned a valid error frame or unexpected protocol response.
    /// The underlying TCP session is healthy and must not be evicted.
    ServerOrProtocol(StorageError),
}

impl SmRpcError {
    pub(crate) fn into_storage_error(self) -> StorageError {
        match self {
            Self::BeforeDispatch(e) | Self::Uncertain(e) | Self::ServerOrProtocol(e) => e,
        }
    }
}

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
    /// Serialized under the `pending` lock so `send_frame` can never insert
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
        self.inner.pending.lock().map.remove(&self.request_id);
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
    /// The per-request budget configured at connection time.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Connect with separate TCP connection and per-request budgets.
    /// For the standard budgets, use [`crate::DEFAULT_CONNECT_TIMEOUT`] and
    /// [`crate::DEFAULT_REQUEST_TIMEOUT`].
    pub async fn connect(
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

    /// Batch socket writes, not independent append requests. Only the EN
    /// knows the stream's extent size and can group entries at safe boundaries.
    async fn writer_task(
        mut write_half: tokio::net::tcp::OwnedWriteHalf,
        mut write_rx: mpsc::Receiver<Frame>,
        inner: Arc<Inner>,
    ) {
        let mut header_buf = BytesMut::with_capacity(4096);
        let mut drained: Vec<Frame> = Vec::with_capacity(64);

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
            drained.push(first);
            while drained.len() < 256
                && let Ok(next) = write_rx.try_recv()
            {
                drained.push(next);
            }

            if let Err(e) = write_frames_vectored(&mut write_half, &mut header_buf, &drained).await
            {
                warn!("StreamClient writer error: {e}");
                inner.close_and_fail_pending(&format!("connection write error: {e}"));
                return;
            }
            drained.clear();
        }

        inner.close_and_fail_pending("connection closed");
    }

    fn fail_pending_map(pending: &mut PendingMap, msg: &str) {
        for (_, tx) in pending.drain() {
            let _ = tx.send(Err(NetworkSnafu {
                message: msg.to_owned(),
            }
            .build()));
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
                    if let Some(tx) = waiter {
                        let _ = tx.send(Ok(frame));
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

    /// Enqueue a request frame onto `write_tx` bounded by `timeout`, cleaning up
    /// the registered waiter if the enqueue times out or is cancelled externally.
    pub(super) async fn enqueue_request(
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
            state.map.insert(request_id, tx);
        }

        // Guard removes the waiter if `write_tx.send(frame)` times out, fails, or
        // the outer future is cancelled while waiting for writer-channel capacity.
        let mut guard = PendingWaiterGuard {
            inner: &self.inner,
            request_id,
            armed: true,
        };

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
        timeout: Duration,
    ) -> Result<Frame, StorageError> {
        let mut guard = PendingWaiterGuard {
            inner: &self.inner,
            request_id,
            armed: true,
        };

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

    /// Send a request frame and await its response under one shared `timeout`
    /// deadline, preserving whether any failure occurred strictly before the
    /// frame entered the writer queue (`BeforeDispatch`), after enqueue
    /// (`Uncertain`), or as a server/protocol error (`ServerOrProtocol`).
    pub(crate) async fn send_frame_classified(
        &self,
        frame: Frame,
        timeout: Duration,
    ) -> Result<Frame, SmRpcError> {
        if timeout.is_zero() {
            return Err(SmRpcError::BeforeDispatch(
                NetworkSnafu {
                    message: "RPC request timeout",
                }
                .build(),
            ));
        }
        let deadline = std::time::Instant::now() + timeout;
        let (request_id, rx) = self
            .enqueue_request(frame, timeout)
            .await
            .map_err(SmRpcError::BeforeDispatch)?;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let resp = self
            .await_enqueued_response(request_id, rx, remaining)
            .await
            .map_err(SmRpcError::Uncertain)?;
        Self::check_error(&resp).map_err(SmRpcError::ServerOrProtocol)?;
        Ok(resp)
    }

    /// Send a request frame and await its response under one shared `timeout`
    /// deadline covering both writer-channel enqueue and network RTT.
    pub async fn send_frame(&self, frame: Frame, timeout: Duration) -> Result<Frame, StorageError> {
        if timeout.is_zero() {
            return Err(NetworkSnafu {
                message: "RPC request timeout",
            }
            .build());
        }
        let deadline = std::time::Instant::now() + timeout;
        let (request_id, rx) = self.enqueue_request(frame, timeout).await?;
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        self.await_enqueued_response(request_id, rx, remaining)
            .await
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
            Some(ErrorCode::WriterFenced) => common::errors::WriterFencedSnafu {
                stream_id: resp.stream_id(),
                message: msg,
            }
            .build(),
            _ => InternalSnafu { message: msg }.build(),
        })
    }
}
