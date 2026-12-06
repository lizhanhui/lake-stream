use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{
    EpochStaleSnafu, ExtentSealedSnafu, InternalSnafu, InvalidFrameSnafu, InvalidOffsetSnafu,
    InvalidProducerEpochSnafu, NetworkSnafu, NotPrimarySnafu, OutOfOrderSequenceSnafu,
    StorageError, UnknownProducerIdSnafu, UnknownStreamSnafu,
};
use common::hasher::IdentityBuildHasher;
use common::types::{
    ENTRY_HEADER_SIZE, EntrySequence, Epoch, ErrorCode, ExtentId, ExtentInfo, ExtentPolicy,
    ExtentState, IsolateMode, IsolateNodeResult, NodeDetail, NodeMetrics, Offset, Opcode,
    StorageClass, StreamId, StreamRecord, TimestampLookupResult, TimestampType,
};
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

/// Result of a successful single-entry append: base logical offset, offset span,
/// stored timestamp (`LogAppendTime` or `CreateTime`), plus extent/epoch diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Base logical offset assigned to this entry.
    pub offset: Offset,
    /// Number of logical offsets spanned by this entry (always 1-based `>= 1`).
    pub offset_span: u32,
    /// Entry timestamp (Unix epoch milliseconds).
    pub timestamp_ms: u64,
    /// The extent the entry was written to (server-assigned, for diagnostics).
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    /// Inline stream `trim_offset` observed on the Primary.
    pub trim_offset: u64,
}

/// Input item for [`StreamClient::append_entries`] and [`ClusterClient::append_entries`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntryInput {
    pub payload: Bytes,
    /// Number of logical offsets spanned by this entry (`>= 1`).
    pub offset_span: u32,
    /// Client-supplied timestamp in Unix epoch milliseconds.
    ///
    /// Interpretation is governed by the stream's [`TimestampType`]:
    /// - [`TimestampType::LogAppendTime`]: ignored/overwritten by the Primary's monotonic clock.
    /// - [`TimestampType::CreateTime`]: stored verbatim (including `0` and out-of-order values).
    pub timestamp_ms: u64,
    /// Optional idempotent producer sequence metadata (`None` for non-idempotent writes).
    pub sequence: Option<EntrySequence>,
}

/// Result of a successful batch append: first assigned logical offset (`base_offset`),
/// `entry_count`, total logical `offset_span`, assigned/max `timestamp_ms`, and
/// extent/epoch diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendBatchResult {
    pub base_offset: Offset,
    pub entry_count: u32,
    pub offset_span: u32,
    pub timestamp_ms: u64,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    /// Inline stream `trim_offset` observed on the Primary.
    pub trim_offset: u64,
}

/// Response from StreamManager `SeekTimestamp` (`0x36`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeekTimestampResolution {
    pub trim_offset: u64,
    pub exact_match: Option<(Offset, Option<u64>)>,
    pub extents: Vec<ExtentInfo>,
}

/// Response from ExtentNode `LookupTimestamp` (`0x0C`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupTimestampOutcome {
    /// Resolved directly by the ExtentNode (in RAM, S3, or live tail).
    Resolved(TimestampLookupResult),
    /// Primary has evicted/prior-epoch history that may contain `timestamp_ms`;
    /// caller should fall back to StreamManager `SeekTimestamp`.
    NeedSmFallback,
}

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

    fn alloc_request_id(&self) -> u32 {
        self.inner.next_request_id.fetch_add(1, Ordering::Relaxed)
    }

    /// Send a request frame and wait for the corresponding response.
    /// Enqueue a request frame onto `write_tx` and register its response waiter without
    /// waiting for the peer's reply yet, allowing callers to release an enqueue ordering
    /// gate before awaiting the network RTT.
    async fn enqueue_request(
        &self,
        frame: Frame,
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

        // Send the frame to the writer task.
        if self.inner.write_tx.send(frame).await.is_err() {
            // Writer task is gone — clean up and report.
            self.inner.pending.lock().map.remove(&request_id);
            return Err(NetworkSnafu {
                message: "connection closed",
            }
            .build());
        }

        Ok((request_id, rx))
    }

    async fn await_enqueued_response(
        &self,
        request_id: u32,
        rx: oneshot::Receiver<Result<Frame, StorageError>>,
    ) -> Result<Frame, StorageError> {
        // Wait for response with timeout.
        match tokio::time::timeout(self.request_timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_recv_err)) => {
                // Sender was dropped (reader/writer task died).
                Err(NetworkSnafu {
                    message: "connection closed",
                }
                .build())
            }
            Err(_timeout) => {
                // Timed out — `timeout` already dropped `rx`, so `tx.is_closed()`
                // reflects our departure. Clean up our single slot or any
                // fully-timed-out `PendingWaiter::Coalesced` batch (`CARBON-014`).
                let mut state = self.inner.pending.lock();
                if state.map.remove(&request_id).is_none() {
                    state.map.retain(|_, waiter| match waiter {
                        PendingWaiter::Single(tx) => !tx.is_closed(),
                        PendingWaiter::Coalesced(waiters) => {
                            waiters.iter().any(|(_, _, _, tx)| !tx.is_closed())
                        }
                    });
                }
                Err(NetworkSnafu {
                    message: "RPC request timeout",
                }
                .build())
            }
        }
    }

    /// Supports pipelining: multiple send_request calls can be in flight concurrently.
    async fn send_request(&self, frame: Frame) -> Result<Frame, StorageError> {
        let (request_id, rx) = self.enqueue_request(frame).await?;
        self.await_enqueued_response(request_id, rx).await
    }

    /// Send a raw frame and return the response. Used by StreamManager to communicate with ExtentNodes.
    pub async fn send_frame(&self, frame: Frame) -> Result<Frame, StorageError> {
        self.send_request(frame).await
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

    fn check_error(resp: &Frame) -> Result<(), StorageError> {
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
            Some(ErrorCode::ExtentSealed) => ExtentSealedSnafu {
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
            _ => InternalSnafu { message: msg }.build(),
        })
    }

    /// Create a new stream on the StreamManager (defaults to [`TimestampType::LogAppendTime`]).
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        self.create_stream_with_timestamp_type(
            name,
            replication_factor,
            storage_class,
            TimestampType::LogAppendTime,
            policy,
        )
        .await
    }

    /// Create a new stream on the StreamManager with an explicit [`TimestampType`]
    /// (`LogAppendTime` or Kafka-style `CreateTime`).
    pub async fn create_stream_with_timestamp_type(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        let req = Frame::new(
            VariableHeader::CreateStream {
                request_id: self.alloc_request_id(),
                stream_name: Bytes::from(name.to_owned()),
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;

        match &resp.variable_header {
            VariableHeader::CreateStreamResp {
                stream_id,
                extent_id,
                epoch,
                primary_addr,
                ..
            } => {
                let addr = String::from_utf8_lossy(primary_addr).to_string();
                self.cache_primary(*stream_id, &addr).await;
                Ok((*stream_id, *extent_id, *epoch, addr))
            }
            other => Err(InvalidFrameSnafu {
                message: format!("expected CreateStreamResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Append a stride-1 message (`offset_span = 1`, `timestamp_ms = 0`) to a stream.
    /// Returns the assigned offset and diagnostics.
    ///
    /// Intended for [`TimestampType::LogAppendTime`] streams (where the Primary stamps
    /// monotonic server time). On [`TimestampType::CreateTime`] streams this persists
    /// Unix epoch `0`; use [`Self::append_entry`] with an explicit timestamp instead.
    ///
    /// The `epoch` parameter identifies which replica set the client is targeting.
    /// If the epoch is stale or this connection targets a non-Primary replica,
    /// the server returns `EpochStale` or `NotPrimary`; the caller should
    /// re-discover via `describe_stream`.
    pub async fn append(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        self.append_entry(stream_id, epoch, payload, 1, 0).await
    }

    /// Append a single entry spanning `offset_span` (`>= 1`) logical offsets.
    ///
    /// Timestamp behavior is governed by the stream's configured [`TimestampType`]:
    /// - [`TimestampType::LogAppendTime`]: Primary stamps monotonic server time (ignoring `timestamp_ms`).
    /// - [`TimestampType::CreateTime`]: Primary stores `timestamp_ms` verbatim (including `0`).
    pub async fn append_entry(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        payload: Bytes,
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }
        let req = Frame::new(
            VariableHeader::Append {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
                offset_span,
                timestamp_ms,
                sequence: EntrySequence::NONE,
            },
            Some(payload),
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;

        match &resp.variable_header {
            VariableHeader::AppendAck {
                extent_id,
                epoch,
                offset,
                offset_span,
                timestamp_ms,
                trim_offset,
                ..
            } => Ok(AppendResult {
                offset: *offset,
                offset_span: *offset_span,
                timestamp_ms: *timestamp_ms,
                extent_id: *extent_id,
                epoch: *epoch,
                trim_offset: *trim_offset,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected AppendAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Append a batch of stride-1 records (`offset_span = 1`, `timestamp_ms = 0`) in a single
    /// universally framed `AppendBatch` RPC.
    ///
    /// Intended for [`TimestampType::LogAppendTime`] streams (where the Primary stamps
    /// monotonic server time on every entry). On [`TimestampType::CreateTime`] streams this
    /// persists Unix epoch `0`; use [`Self::append_entries`] with explicit timestamps instead.
    pub async fn append_batch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        payloads: &[Bytes],
    ) -> Result<AppendBatchResult, StorageError> {
        if payloads.is_empty() {
            return Err(InvalidFrameSnafu {
                message: "append_batch requires at least one payload",
            }
            .build());
        }
        let total_bytes: usize = payloads.iter().map(|p| ENTRY_HEADER_SIZE + p.len()).sum();
        let mut packed = BytesMut::with_capacity(total_bytes);
        for p in payloads {
            packed.put_u32(p.len() as u32);
            packed.put_u64(0); // 0: Primary stamps LogAppendTime (use append_entries for CreateTime)
            packed.put_u32(1); // offset_span = 1
            packed.extend_from_slice(p);
        }
        self.send_packed_append_batch(
            stream_id,
            epoch,
            payloads.len() as u32,
            Vec::new(),
            packed.freeze(),
            None,
        )
        .await
    }

    /// Append a batch of variable-stride entries (with optional `CreateTime` timestamps and
    /// idempotent producer sequences) in a single universally framed `AppendBatch` RPC.
    pub async fn append_entries(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entries: &[AppendEntryInput],
    ) -> Result<AppendBatchResult, StorageError> {
        self.append_entries_with_gate(stream_id, epoch, entries, None)
            .await
    }

    /// Like [`Self::append_entries`], but notifies `on_enqueued` immediately after the
    /// `AppendBatch` frame is pushed onto the FIFO TCP writer channel (before awaiting ACK).
    pub async fn append_entries_with_gate(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entries: &[AppendEntryInput],
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        if entries.is_empty() {
            return Err(InvalidFrameSnafu {
                message: "append_entries requires at least one entry",
            }
            .build());
        }
        let entry_count = u32::try_from(entries.len()).map_err(|_| {
            InvalidFrameSnafu {
                message: "append_entries entry_count exceeds u32::MAX",
            }
            .build()
        })?;
        let mut total_bytes = 0usize;
        let mut total_span = 0u32;
        let mut any_seq = false;
        for (idx, e) in entries.iter().enumerate() {
            if e.offset_span == 0 {
                return Err(InvalidFrameSnafu {
                    message: "append_entries requires offset_span >= 1 for every entry",
                }
                .build());
            }
            if u32::try_from(e.payload.len()).is_err() {
                return Err(InvalidFrameSnafu {
                    message: format!("append_entries entry {idx} payload length exceeds u32::MAX"),
                }
                .build());
            }
            total_span = total_span.checked_add(e.offset_span).ok_or_else(|| {
                InvalidFrameSnafu {
                    message: "append_entries total offset_span exceeds u32::MAX",
                }
                .build()
            })?;
            total_bytes = total_bytes
                .checked_add(ENTRY_HEADER_SIZE)
                .and_then(|n| n.checked_add(e.payload.len()))
                .ok_or_else(|| {
                    InvalidFrameSnafu {
                        message: "append_entries total payload size overflow",
                    }
                    .build()
                })?;
            if e.sequence.is_some_and(EntrySequence::is_enabled) {
                any_seq = true;
            }
        }
        let mut packed = BytesMut::with_capacity(total_bytes);
        let sequences = if any_seq {
            entries
                .iter()
                .map(|e| e.sequence.unwrap_or(EntrySequence::NONE))
                .collect()
        } else {
            Vec::new()
        };
        for e in entries {
            packed.put_u32(e.payload.len() as u32);
            packed.put_u64(e.timestamp_ms);
            packed.put_u32(e.offset_span);
            packed.extend_from_slice(&e.payload);
        }
        self.send_packed_append_batch(
            stream_id,
            epoch,
            entry_count,
            sequences,
            packed.freeze(),
            on_enqueued,
        )
        .await
    }

    async fn send_packed_append_batch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: Vec<EntrySequence>,
        packed_payload: Bytes,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        let req = Frame::new(
            VariableHeader::AppendBatch {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
                entry_count,
                sequences,
            },
            Some(packed_payload),
        );
        let (request_id, rx) = self.enqueue_request(req).await?;
        if let Some(gate) = on_enqueued {
            let _ = gate.send(());
        }
        let resp = self.await_enqueued_response(request_id, rx).await?;
        Self::check_error(&resp)?;

        match &resp.variable_header {
            VariableHeader::AppendBatchAck {
                extent_id,
                epoch,
                base_offset,
                entry_count,
                offset_span,
                timestamp_ms,
                trim_offset,
                ..
            } => Ok(AppendBatchResult {
                base_offset: *base_offset,
                entry_count: *entry_count,
                offset_span: *offset_span,
                timestamp_ms: *timestamp_ms,
                extent_id: *extent_id,
                epoch: *epoch,
                trim_offset: *trim_offset,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected AppendBatchAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Read up to `max_entries` entries (floor-aligned to the entry containing `offset`)
    /// from a stream extent.
    pub async fn read(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u16,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_bounded(stream_id, extent_id, offset, max_entries as u32, 0, 0, None)
            .await
    }

    /// Read up to `max_entries` entries from a stream extent, optionally supplying
    /// an authoritative `s3_key` for stateless cold S3 reads on any live ExtentNode.
    pub async fn read_with_s3_key(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u16,
        s3_key: Option<&str>,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_bounded(
            stream_id,
            extent_id,
            offset,
            max_entries as u32,
            0,
            0,
            s3_key,
        )
        .await
    }

    /// Read up to `max_entries` entries bounded by optional `max_offset` (exclusive; `0` = unbounded)
    /// and `max_bytes` (`0` = server default 32 MiB cap), floor-aligned to the containing entry.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_bounded(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: u32,
        s3_key: Option<&str>,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let (records, _, _) = self
            .read_bounded_with_hwm(
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                s3_key,
            )
            .await?;
        Ok(records)
    }

    /// Read up to `max_entries` entries and return `(records, high_watermark, is_active_primary)` from `ReadResp`.
    #[allow(clippy::too_many_arguments)]
    pub async fn read_bounded_with_hwm(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: u32,
        s3_key: Option<&str>,
    ) -> Result<(Vec<StreamRecord>, Offset, bool), StorageError> {
        let req = Frame::new(
            VariableHeader::Read {
                request_id: self.alloc_request_id(),
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                s3_key: s3_key.map(str::to_string),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;

        let (base_offset, entry_count, high_watermark, is_active_primary) =
            match &resp.variable_header {
                VariableHeader::ReadResp {
                    base_offset,
                    entry_count,
                    high_watermark,
                    is_active_primary,
                    ..
                } => (
                    *base_offset,
                    *entry_count as usize,
                    *high_watermark,
                    *is_active_primary,
                ),
                other => {
                    return Err(InvalidFrameSnafu {
                        message: format!("expected ReadResp, got {:?}", other.opcode()),
                    }
                    .build());
                }
            };

        // Decode universal 16-byte entry framing:
        // `[u32 BE payload_len][u64 BE timestamp_ms][u32 BE offset_span][payload]` repeated.
        let mut records = Vec::with_capacity(entry_count);
        let raw_payload = resp.payload.unwrap_or_default();
        let mut pos = 0usize;
        let mut cur_offset = base_offset.0;
        let total_len = raw_payload.len();

        for idx in 0..entry_count {
            if pos + ENTRY_HEADER_SIZE > total_len {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: expected {entry_count} entries, truncated at entry {idx} header"
                    ),
                }
                .build());
            }
            let len = u32::from_be_bytes(raw_payload[pos..pos + 4].try_into().unwrap()) as usize;
            let timestamp_ms =
                u64::from_be_bytes(raw_payload[pos + 4..pos + 12].try_into().unwrap());
            let offset_span =
                u32::from_be_bytes(raw_payload[pos + 12..pos + 16].try_into().unwrap());
            if offset_span == 0 {
                return Err(InvalidFrameSnafu {
                    message: format!("invalid ReadResp entry {idx}: offset_span=0"),
                }
                .build());
            }
            pos += ENTRY_HEADER_SIZE;
            if pos + len > total_len {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: entry {idx} declares {len} bytes, only {} remaining",
                        total_len - pos
                    ),
                }
                .build());
            }
            records.push(StreamRecord {
                offset: Offset(cur_offset),
                offset_span,
                timestamp_ms,
                payload: raw_payload.slice(pos..pos + len),
            });
            cur_offset = cur_offset.saturating_add(offset_span as u64);
            pos += len;
        }

        if pos != total_len {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "malformed ReadResp payload: {} unexpected trailing byte(s) after {entry_count} entry(s)",
                    total_len - pos
                ),
            }
            .build());
        }

        Ok((records, high_watermark, is_active_primary))
    }

    /// Lookup the smallest offset whose record timestamp >= `timestamp_ms` on an ExtentNode.
    ///
    /// - When `extent_id` is `None`: stream-scoped Primary fast path.
    /// - When `extent_id` is `Some`: extent-scoped hot RAM or stateless S3 cold lookup.
    #[allow(clippy::too_many_arguments)]
    pub async fn lookup_timestamp(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
        extent_id: Option<ExtentId>,
        min_offset: u64,
        max_offset: u64,
        s3_key: Option<&str>,
    ) -> Result<LookupTimestampOutcome, StorageError> {
        let req = Frame::new(
            VariableHeader::LookupTimestamp {
                request_id: self.alloc_request_id(),
                stream_id,
                timestamp_ms,
                extent_id,
                min_offset,
                max_offset,
                s3_key: s3_key.map(str::to_string),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::LookupTimestampResp {
                offset,
                matched_timestamp_ms,
                need_sm_fallback,
                ..
            } => {
                if need_sm_fallback {
                    Ok(LookupTimestampOutcome::NeedSmFallback)
                } else {
                    Ok(LookupTimestampOutcome::Resolved(TimestampLookupResult {
                        offset,
                        matched_timestamp_ms,
                    }))
                }
            }
            other => Err(InvalidFrameSnafu {
                message: format!("expected LookupTimestampResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Query the max offset (exclusive) for a stream.
    pub async fn query_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        self.query_offset_inner(stream_id, false).await
    }

    /// Query the quorum-committed High Watermark from an ExtentNode, failing with
    /// `StorageError::NotPrimary` if the target node is not the current unsealed Primary (`KBC-002`).
    pub async fn query_primary_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        self.query_offset_inner(stream_id, true).await
    }

    async fn query_offset_inner(
        &self,
        stream_id: StreamId,
        require_active_primary: bool,
    ) -> Result<Offset, StorageError> {
        let req = Frame::new(
            VariableHeader::QueryOffset {
                request_id: self.alloc_request_id(),
                stream_id,
                require_active_primary,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::QueryOffsetResp { offset, .. } => Ok(*offset),
            other => Err(InvalidFrameSnafu {
                message: format!("expected QueryOffsetResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    // ── Lifecycle operations (ExtentNode -> StreamManager) ──

    /// Send Connect to StreamManager to register an ExtentNode with optional AZ and placement-group topology.
    pub async fn connect_extent_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
    ) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Connect {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
                addr: addr.to_string(),
                heartbeat_interval_ms,
                availability_zone: availability_zone.to_string(),
                placement_group: placement_group.to_string(),
                incarnation_id: 0,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::ConnectAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected ConnectAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Send Heartbeat to StreamManager with runtime metrics.
    pub async fn heartbeat(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Heartbeat {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
                metrics: *metrics,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::HeartbeatAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected HeartbeatAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Send Disconnect to StreamManager.
    pub async fn disconnect_extent_node(&self, node_id: &str) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::Disconnect {
                request_id: self.alloc_request_id(),
                node_id: node_id.to_string(),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match &resp.variable_header {
            VariableHeader::DisconnectAck { .. } => Ok(()),
            other => Err(InvalidFrameSnafu {
                message: format!("expected DisconnectAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    // ── Control operations (StreamManager) ──

    /// Seal an extent on the StreamManager and allocate a new one.
    ///
    /// - `committed_offset = None` (client seal): StreamManager queries all EN replicas
    ///   to determine the committed offset via quorum algorithm.
    /// - `committed_offset = Some(offset)` (extent-node seal): StreamManager trusts the
    ///   provided offset without querying replicas. Used when the primary ExtentNode has
    ///   already sealed the extent locally (e.g. extent full).
    ///
    /// Returns (new_extent_id, new_primary_addr).
    /// Seal a stream by epoch on the StreamManager.
    ///
    /// The SM looks up the active extent at this epoch, seals it via EN quorum,
    /// bumps epoch, and allocates a new extent on the surviving (or new) replica set.
    ///
    /// Returns `(new_epoch, new_primary_addr)`.
    pub async fn seal(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        let req = Frame::new(
            VariableHeader::SealStreamManagerRequest {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        if resp.opcode() != Opcode::SealStreamManager {
            return Err(InternalSnafu {
                message: format!("expected SealStreamManagerResp, got {:?}", resp.opcode()),
            }
            .build());
        }

        if let VariableHeader::SealStreamManagerResp {
            new_epoch,
            primary_addr,
            ..
        } = &resp.variable_header
        {
            let addr = String::from_utf8_lossy(primary_addr).to_string();
            if !addr.is_empty() {
                self.cache_primary(stream_id, &addr).await;
            }
            Ok((*new_epoch, addr))
        } else {
            Err(InternalSnafu {
                message: "unexpected variable header in SealStreamManagerResp",
            }
            .build())
        }
    }

    // ── Management operations (StreamManager) ──

    /// Describe a stream's extents with replica info and node liveness.
    ///
    /// - `count = 0`: return all extents (latest to earliest).
    /// - `count = 1`: return the latest (active/mutable) extent only.
    /// - `count = N`: return at most N extents from latest to earliest.
    pub async fn describe_stream(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeStream {
                request_id: self.alloc_request_id(),
                stream_id,
                count,
                stream_name: None,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        let extents = match resp.variable_header {
            VariableHeader::DescribeStreamResp { extents, .. } => extents,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        self.cache_primary_from_extents(stream_id, &extents).await;
        Ok(extents)
    }

    /// Delete a stream and its metadata from StreamManager.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let req = Frame::new(
            VariableHeader::DeleteStream {
                request_id: self.alloc_request_id(),
                stream_id,
                s3_keys: Vec::new(),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::DeleteStreamResp { .. } => {
                self.primary_cache.lock().await.remove(&stream_id);
                Ok(())
            }
            other => Err(InvalidFrameSnafu {
                message: format!("expected DeleteStreamResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Describe a single extent with replica info and node liveness.
    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<ExtentInfo, StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeExtent {
                request_id: self.alloc_request_id(),
                stream_id,
                extent_id,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        let extents = match resp.variable_header {
            VariableHeader::DescribeExtentResp { extents, .. } => extents,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected DescribeExtentResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        extents.into_iter().next().ok_or_else(|| {
            InternalSnafu {
                message: "DescribeExtent response returned empty result",
            }
            .build()
        })
    }

    /// Seek: resolve a logical stream offset to the extent that contains it.
    ///
    /// Returns the `ExtentInfo` for the extent covering `offset`, including replica
    /// addresses so the caller knows which extent node(s) to read from.
    pub async fn seek(
        &self,
        stream_id: StreamId,
        offset: Offset,
    ) -> Result<ExtentInfo, StorageError> {
        let req = Frame::new(
            VariableHeader::Seek {
                request_id: self.alloc_request_id(),
                stream_id,
                offset,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        let extents = match resp.variable_header {
            VariableHeader::SeekResp { extents, .. } => extents,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected SeekResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        extents.into_iter().next().ok_or_else(|| {
            InternalSnafu {
                message: "Seek response returned empty result",
            }
            .build()
        })
    }

    /// SeekTimestamp: resolve a target millisecond timestamp against StreamManager metadata.
    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
    ) -> Result<SeekTimestampResolution, StorageError> {
        let req = Frame::new(
            VariableHeader::SeekTimestamp {
                request_id: self.alloc_request_id(),
                stream_id,
                timestamp_ms,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::SeekTimestampResp {
                trim_offset,
                exact_match,
                extents,
                ..
            } => Ok(SeekTimestampResolution {
                trim_offset,
                exact_match,
                extents,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected SeekTimestampResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Describe one ExtentNode (by `node_id` or `addr`) or all registered nodes (`target = None`).
    pub async fn describe_node(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeNode {
                request_id: self.alloc_request_id(),
                target: target.map(str::to_owned),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::DescribeNodeResp { nodes, .. } => Ok(nodes),
            other => Err(InvalidFrameSnafu {
                message: format!("expected DescribeNodeResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Isolate an ExtentNode (`Alive -> Draining`) in `IsolateMode::Planned` mode.
    pub async fn isolate_node(&self, target: &str) -> Result<IsolateNodeResult, StorageError> {
        self.isolate_node_with_mode(target, IsolateMode::Planned)
            .await
    }

    /// Isolate an ExtentNode (`Alive -> Draining`) with an explicit [`IsolateMode`]
    /// (`Planned` for rolling upgrades / maintenance, or `Panic` for Spot reclaim /
    /// emergency drains with `SealedOnly` durability safety nets and peer S3 offload).
    pub async fn isolate_node_with_mode(
        &self,
        target: &str,
        mode: IsolateMode,
    ) -> Result<IsolateNodeResult, StorageError> {
        let req = Frame::new(
            VariableHeader::IsolateNode {
                request_id: self.alloc_request_id(),
                target: target.to_owned(),
                mode,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::IsolateNodeResp { result, .. } => Ok(result),
            other => Err(InvalidFrameSnafu {
                message: format!("expected IsolateNodeResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Return a `Draining` ExtentNode back to `Alive`.
    pub async fn unisolate_node(&self, target: &str) -> Result<NodeDetail, StorageError> {
        let req = Frame::new(
            VariableHeader::UnisolateNode {
                request_id: self.alloc_request_id(),
                target: target.to_owned(),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::UnisolateNodeResp { node, .. } => Ok(node),
            other => Err(InvalidFrameSnafu {
                message: format!("expected UnisolateNodeResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Report stalled/quarantined minority Secondary replica(s) on an `RF >= 3`
    /// stream to StreamManager for proactive epoch healing (`HealReplica`, `0x1D`).
    pub async fn heal_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        stalled_addrs: Vec<String>,
    ) -> Result<(Epoch, common::types::HealReplicaAction), StorageError> {
        let req = Frame::new(
            VariableHeader::HealReplica {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
                stalled_addrs,
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        match resp.variable_header {
            VariableHeader::HealReplicaResp {
                new_epoch, action, ..
            } => Ok((new_epoch, action)),
            other => Err(InvalidFrameSnafu {
                message: format!("expected HealReplicaResp, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    // ── High-level operations ──

    /// Describe a stream by name, returning the resolved StreamId and extent info.
    pub async fn describe_stream_by_name(
        &self,
        name: &str,
        count: u32,
    ) -> Result<(StreamId, Vec<ExtentInfo>), StorageError> {
        let req = Frame::new(
            VariableHeader::DescribeStream {
                request_id: self.alloc_request_id(),
                stream_id: StreamId(0),
                count,
                stream_name: Some(Bytes::from(name.to_owned())),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;
        let (stream_id, extents) = match resp.variable_header {
            VariableHeader::DescribeStreamResp {
                stream_id, extents, ..
            } => (stream_id, extents),
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        self.cache_primary_from_extents(stream_id, &extents).await;
        Ok((stream_id, extents))
    }

    /// Open a stream by name: describe if it exists, create if absent.
    ///
    /// The creation path exposes the same per-stream settings as `create_stream`.
    /// Returns the `StreamId`. The primary address is cached internally and
    /// can be retrieved via `cached_primary`.
    pub async fn open(
        &self,
        stream_name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        match self.describe_stream_by_name(stream_name, 1).await {
            Ok((stream_id, extents)) => {
                // If the latest extent had no replicas, retry with all extents.
                if self.cached_primary(stream_id).await.is_none() && !extents.is_empty() {
                    self.describe_stream(stream_id, 0).await?;
                }
                Ok(stream_id)
            }
            Err(StorageError::UnknownStream { .. }) => {
                let (stream_id, _, _, _) = self
                    .create_stream(stream_name, replication_factor, storage_class, policy)
                    .await?;
                Ok(stream_id)
            }
            Err(e) => Err(e),
        }
    }

    /// Get the cached primary ExtentNode address for a stream.
    pub async fn cached_primary(&self, stream_id: StreamId) -> Option<String> {
        self.primary_cache.lock().await.get(&stream_id).cloned()
    }

    /// Update the primary address cache for a stream.
    async fn cache_primary(&self, stream_id: StreamId, addr: &str) {
        self.primary_cache
            .lock()
            .await
            .insert(stream_id, addr.to_string());
    }

    /// Extract and cache the primary address from extent info.
    ///
    /// Prefers the active extent's primary; falls back to any extent's primary
    /// since all extents within an epoch share the same replica set.
    async fn cache_primary_from_extents(&self, stream_id: StreamId, extents: &[ExtentInfo]) {
        let target = extents
            .iter()
            .find(|e| e.state == ExtentState::Active)
            .or_else(|| extents.first());
        if let Some(ext) = target
            && let Some(primary) = ext.replicas.iter().find(|r| r.role == 0)
        {
            self.cache_primary(stream_id, &primary.node_addr).await;
        }
    }
}

/// Cached routing entry for a stream's active Primary replica.
#[derive(Debug, Clone)]
struct StreamRoute {
    epoch: Epoch,
    primary_addr: String,
}

/// Default hedged-read delay ("The Tail at Scale", Dean & Barroso 2013).
/// If the first live replica hasn't answered within this duration and a second
/// live replica exists, a concurrent hedged read is fired to cut p99 tail latency.
const DEFAULT_HEDGE_DELAY: Duration = Duration::from_millis(10);

/// Pooled, routing client for a Lake Stream cluster (Finding 25).
///
/// Manages:
/// - Failover across one or more Stream Manager addresses
/// - A per-ExtentNode connection pool (`HashMap<String, Arc<StreamClient>>`)
/// - Per-stream `(Epoch, primary_addr)` route caching
/// - Automatic rediscovery / retry on `NotPrimary`, `EpochStale`, `ExtentSealed`,
///   or broken ExtentNode connections
/// - Hedged reads across live replicas for tail-latency tolerance.
pub struct ClusterClient {
    sm_addrs: Vec<String>,
    sm_client: Mutex<Option<Arc<StreamClient>>>,
    en_pool: Mutex<HashMap<String, Arc<StreamClient>>>,
    routes: Mutex<HashMap<StreamId, StreamRoute>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    hedge_delay: Duration,
}

impl ClusterClient {
    /// Create a new cluster client configured with one or more Stream Manager addresses.
    pub fn new(sm_addrs: Vec<String>) -> Self {
        Self {
            sm_addrs,
            sm_client: Mutex::new(None),
            en_pool: Mutex::new(HashMap::new()),
            routes: Mutex::new(HashMap::new()),
            connect_timeout: Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            request_timeout: Duration::from_millis(DEFAULT_SM_REQUEST_TIMEOUT_MS),
            hedge_delay: DEFAULT_HEDGE_DELAY,
        }
    }

    /// Configure the hedged-read delay (`Duration::ZERO` disables hedging).
    pub fn with_hedge_delay(mut self, delay: Duration) -> Self {
        self.hedge_delay = delay;
        self
    }

    /// Connect to a single Stream Manager address.
    pub async fn connect(sm_addr: &str) -> Result<Self, StorageError> {
        let client = Self::new(vec![sm_addr.to_string()]);
        let _ = client.get_sm_client().await?;
        Ok(client)
    }

    async fn get_sm_client(&self) -> Result<Arc<StreamClient>, StorageError> {
        {
            let mut slot = self.sm_client.lock().await;
            if let Some(existing) = slot.as_ref() {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                *slot = None;
            }
        }
        let mut last_err = None;
        for addr in &self.sm_addrs {
            match StreamClient::connect_with_timeouts(
                addr,
                self.connect_timeout,
                self.request_timeout,
            )
            .await
            {
                Ok(c) => {
                    let arc = Arc::new(c);
                    *self.sm_client.lock().await = Some(Arc::clone(&arc));
                    return Ok(arc);
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            NetworkSnafu {
                message: "no StreamManager addresses configured",
            }
            .build()
        }))
    }

    async fn invalidate_sm_client(&self) {
        *self.sm_client.lock().await = None;
    }

    /// Get or create a pooled `StreamClient` for the given ExtentNode address.
    pub async fn get_extent_node_client(
        &self,
        addr: &str,
    ) -> Result<Arc<StreamClient>, StorageError> {
        {
            let mut pool = self.en_pool.lock().await;
            if let Some(existing) = pool.get(addr) {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                pool.remove(addr);
            }
        }
        let client = Arc::new(
            StreamClient::connect_with_timeouts(addr, self.connect_timeout, self.request_timeout)
                .await?,
        );
        self.en_pool
            .lock()
            .await
            .insert(addr.to_string(), Arc::clone(&client));
        Ok(client)
    }

    async fn evict_extent_node_client(&self, addr: &str) {
        self.en_pool.lock().await.remove(addr);
    }

    /// Read from an ExtentNode via the connection pool, transparently reconnecting
    /// once if a previously pooled TCP connection went stale (e.g. same-address EN restart).
    #[allow(clippy::too_many_arguments)]
    async fn read_from_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: u32,
        s3_key: Option<&str>,
    ) -> Result<(Vec<StreamRecord>, Offset, bool), StorageError> {
        let had_pooled = self.en_pool.lock().await.contains_key(addr);
        let en = self.get_extent_node_client(addr).await?;
        match en
            .read_bounded_with_hwm(
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                s3_key,
            )
            .await
        {
            Ok(res) => Ok(res),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client(addr).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .read_bounded_with_hwm(
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        s3_key,
                    )
                    .await
                {
                    Ok(res) => Ok(res),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict_extent_node_client(addr).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                if matches!(e, StorageError::Network { .. }) {
                    self.evict_extent_node_client(addr).await;
                }
                Err(e)
            }
        }
    }

    async fn refresh_route(&self, stream_id: StreamId) -> Result<StreamRoute, StorageError> {
        let sm = self.get_sm_client().await?;
        let extents = match sm.describe_stream(stream_id, 1).await {
            Ok(e) => e,
            Err(StorageError::Network { .. }) => {
                self.invalidate_sm_client().await;
                let sm = self.get_sm_client().await?;
                sm.describe_stream(stream_id, 1).await?
            }
            Err(e) => return Err(e),
        };
        let target = extents
            .iter()
            .find(|e| e.state == ExtentState::Active)
            .or_else(|| extents.first())
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;
        let primary = target
            .replicas
            .iter()
            .find(|r| r.role == 0)
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!("no primary replica for stream {stream_id}"),
                }
                .build()
            })?;
        let route = StreamRoute {
            epoch: target.epoch,
            primary_addr: primary.node_addr.clone(),
        };
        self.routes.lock().await.insert(stream_id, route.clone());
        Ok(route)
    }

    /// Create a stream (default [`TimestampType::LogAppendTime`]) and cache its initial Primary route.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        self.create_stream_with_timestamp_type(
            name,
            replication_factor,
            storage_class,
            TimestampType::LogAppendTime,
            policy,
        )
        .await
    }

    /// Create a stream with an explicit [`TimestampType`] (`LogAppendTime` or `CreateTime`)
    /// and cache its initial Primary route.
    pub async fn create_stream_with_timestamp_type(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        let sm = self.get_sm_client().await?;
        let (stream_id, extent_id, epoch, primary_addr) = sm
            .create_stream_with_timestamp_type(
                name,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
            )
            .await?;
        self.routes.lock().await.insert(
            stream_id,
            StreamRoute {
                epoch,
                primary_addr: primary_addr.clone(),
            },
        );
        Ok((stream_id, extent_id, epoch, primary_addr))
    }

    /// Open a stream by name (describe or create) and cache its Primary route.
    pub async fn open(
        &self,
        stream_name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        let sm = self.get_sm_client().await?;
        let stream_id = sm
            .open(stream_name, replication_factor, storage_class, policy)
            .await?;
        let _ = self.refresh_route(stream_id).await?;
        Ok(stream_id)
    }

    /// Request a seal on `stream_id` at `epoch` from StreamManager and update (or
    /// invalidate) the cached route accordingly. Returns `Ok((route_advanced, err))`
    /// where `route_advanced` is `true` iff SM returned a non-empty successor route
    /// whose `(epoch, primary_addr)` changed from `prev_route`, and `err` carries any
    /// SM rejection (e.g., under-quorum `SealedOnly` stream) so callers can surface
    /// the underlying SM error if retries exhaust.
    async fn seal_and_update_route(
        &self,
        stream_id: StreamId,
        prev_route: &StreamRoute,
    ) -> Result<(bool, Option<StorageError>), StorageError> {
        let sm = self.get_sm_client().await?;
        match sm.seal(stream_id, prev_route.epoch).await {
            Ok((new_epoch, new_primary)) if !new_primary.is_empty() => {
                let advanced =
                    new_epoch != prev_route.epoch || new_primary != prev_route.primary_addr;
                self.routes.lock().await.insert(
                    stream_id,
                    StreamRoute {
                        epoch: new_epoch,
                        primary_addr: new_primary,
                    },
                );
                Ok((advanced, None))
            }
            Ok(_) => {
                self.routes.lock().await.remove(&stream_id);
                Ok((false, None))
            }
            Err(sm_err) => {
                self.routes.lock().await.remove(&stream_id);
                Ok((false, Some(sm_err)))
            }
        }
    }

    /// Refresh cached route after `NotPrimary` / `EpochStale`.
    ///
    /// During scheduled isolation/failover, Phase 2 `SealExtentNodeCommit` can
    /// deactivate the old Primary's `ack_queue` ~1ms before `RegisterExtent` flips
    /// `primary_ready = 1` on the new Primary. If `DescribeStream` still returns
    /// the old `(epoch, primary_addr)`, call `sm.seal` to drive/await readiness.
    /// Returns `Ok(true)` iff the cached route advanced to a new `(epoch, primary_addr)`.
    async fn handle_stale_route(
        &self,
        stream_id: StreamId,
        route: &StreamRoute,
    ) -> Result<bool, StorageError> {
        match self.refresh_route(stream_id).await {
            Ok(refreshed)
                if refreshed.epoch != route.epoch
                    || refreshed.primary_addr != route.primary_addr =>
            {
                Ok(true)
            }
            Ok(_) => {
                let (advanced, _) = self.seal_and_update_route(stream_id, route).await?;
                Ok(advanced)
            }
            Err(_) => {
                self.routes.lock().await.remove(&stream_id);
                Ok(false)
            }
        }
    }

    /// Append a stride-1 record (`offset_span = 1`, `timestamp_ms = 0`) to `stream_id`.
    ///
    /// Intended for [`TimestampType::LogAppendTime`] streams (where the Primary stamps
    /// monotonic server time). On [`TimestampType::CreateTime`] streams this persists
    /// Unix epoch `0`; use [`Self::append_entry`] with an explicit timestamp instead.
    pub async fn append(
        &self,
        stream_id: StreamId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        self.append_entry(stream_id, payload, 1, 0).await
    }

    /// Append a variable-stride entry (`offset_span >= 1`) to `stream_id`, automatically
    /// routing to the cached Primary ExtentNode and refreshing/retrying on epoch or topology
    /// changes.
    ///
    /// Timestamp behavior is governed by the stream's [`TimestampType`]:
    /// - [`TimestampType::LogAppendTime`]: Primary stamps monotonic server time (ignoring `timestamp_ms`).
    /// - [`TimestampType::CreateTime`]: Primary stores `timestamp_ms` verbatim (including `0`).
    pub async fn append_entry(
        &self,
        stream_id: StreamId,
        payload: Bytes,
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None => self.refresh_route(stream_id).await?,
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let (advanced, _) = self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(e);
                    continue;
                }
            };

            match en
                .append_entry(
                    stream_id,
                    route.epoch,
                    payload.clone(),
                    offset_span,
                    timestamp_ms,
                )
                .await
            {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    skip_next_backoff = self.handle_stale_route(stream_id, &route).await?;
                    last_err = Some(
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build(),
                    );
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    // Either SM already moved the stream to a newer epoch/primary, or the
                    // Primary restarted in-place with empty volatile state. Refresh route
                    // from SM first; if SM confirms the stream doesn't exist, propagate
                    // UnknownStream immediately. If SM still points at the same
                    // (epoch, primary), trigger sm.seal() to recover from volatile state loss.
                    let mut seal_err = None;
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(_) => {
                            let (advanced, err) =
                                self.seal_and_update_route(stream_id, &route).await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(e @ StorageError::ExtentSealed { .. }) => {
                    // Connection is healthy; seal via SM without evicting shared EN socket (#10).
                    let (advanced, seal_err) =
                        self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(StorageError::Network { .. }) => {
                    // Refresh route first: if SM already moved the stream to a new epoch/primary,
                    // switch cleanly without triggering a false sm.seal() storm (#10).
                    let refreshed = self.refresh_route(stream_id).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else {
                        let (advanced, err) = self.seal_and_update_route(stream_id, &route).await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!("append to {} failed, retrying", route.primary_addr),
                        }
                        .build()
                    }));
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }

    /// Append a batch of stride-1 records (`offset_span = 1`, `timestamp_ms = 0`) to
    /// `stream_id` in a single `AppendBatch` RPC, automatically routing to the cached
    /// Primary ExtentNode and refreshing/retrying on epoch or topology changes.
    ///
    /// Intended for [`TimestampType::LogAppendTime`] streams. On [`TimestampType::CreateTime`]
    /// streams this persists Unix epoch `0`; use [`Self::append_entries`] with explicit
    /// timestamps instead.
    pub async fn append_batch(
        &self,
        stream_id: StreamId,
        payloads: &[Bytes],
    ) -> Result<AppendBatchResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None => self.refresh_route(stream_id).await?,
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let (advanced, _) = self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(e);
                    continue;
                }
            };

            match en.append_batch(stream_id, route.epoch, payloads).await {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    skip_next_backoff = self.handle_stale_route(stream_id, &route).await?;
                    last_err = Some(
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build(),
                    );
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    // Either SM already moved the stream to a newer epoch/primary, or the
                    // Primary restarted in-place with empty volatile state. Refresh route
                    // from SM first; if SM confirms the stream doesn't exist, propagate
                    // UnknownStream immediately. If SM still points at the same
                    // (epoch, primary), trigger sm.seal() to recover from volatile state loss.
                    let mut seal_err = None;
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(_) => {
                            let (advanced, err) =
                                self.seal_and_update_route(stream_id, &route).await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(e @ StorageError::ExtentSealed { .. }) => {
                    let (advanced, seal_err) =
                        self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(StorageError::Network { .. }) => {
                    let refreshed = self.refresh_route(stream_id).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else {
                        let (advanced, err) = self.seal_and_update_route(stream_id, &route).await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!(
                                "append_batch to {} failed, retrying",
                                route.primary_addr
                            ),
                        }
                        .build()
                    }));
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append_batch failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }

    /// Append a batch of variable-stride entries to `stream_id` in a single `AppendBatch` RPC.
    pub async fn append_entries(
        &self,
        stream_id: StreamId,
        entries: &[AppendEntryInput],
    ) -> Result<AppendBatchResult, StorageError> {
        self.append_entries_with_gate(stream_id, entries, None)
            .await
    }

    /// Append a batch of variable-stride entries to `stream_id`, notifying `on_enqueued`
    /// immediately after the first attempt's `AppendBatch` frame enters `StreamClient`'s FIFO
    /// TCP writer channel (so pipelined Kafka `ProduceRequest`s preserve strict arrival order
    /// without waiting for quorum ACKs).
    pub async fn append_entries_with_gate(
        &self,
        stream_id: StreamId,
        entries: &[AppendEntryInput],
        mut on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None => self.refresh_route(stream_id).await?,
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let (advanced, _) = self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(e);
                    continue;
                }
            };

            match en
                .append_entries_with_gate(stream_id, route.epoch, entries, on_enqueued.take())
                .await
            {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    skip_next_backoff = self.handle_stale_route(stream_id, &route).await?;
                    last_err = Some(
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build(),
                    );
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    let mut seal_err = None;
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(_) => {
                            let (advanced, err) =
                                self.seal_and_update_route(stream_id, &route).await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(e @ StorageError::ExtentSealed { .. }) => {
                    let (advanced, seal_err) =
                        self.seal_and_update_route(stream_id, &route).await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                }
                Err(StorageError::Network { .. }) => {
                    let refreshed = self.refresh_route(stream_id).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else {
                        let (advanced, err) = self.seal_and_update_route(stream_id, &route).await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!(
                                "append_entries to {} failed, retrying",
                                route.primary_addr
                            ),
                        }
                        .build()
                    }));
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append_entries failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }

    /// Read up to `max_entries` entries starting at logical `offset` (floor-aligned),
    /// seamlessly spanning across extent boundaries until `max_entries` entries have
    /// been collected or the active tail is reached.
    pub async fn read(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u16,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_bytes(stream_id, offset, max_entries as u32, 0)
            .await
    }

    /// Byte-bounded variant of [`Self::read`] (ideal for Kafka `Fetch`), returning up
    /// to `max_entries` entries and at most `max_bytes` payload+header bytes (`0` = server default,
    /// always returning at least 1 entry if available).
    pub async fn read_bytes(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if max_entries == 0 {
            return Ok(Vec::new());
        }

        let target = max_entries as usize;
        let mut results = Vec::with_capacity(target.min(1024));
        let mut collected_wire_bytes = 0usize;
        let mut next_offset = offset;

        while results.len() < target {
            let remaining_entries = (target - results.len()) as u32;
            let remaining_bytes = if max_bytes > 0 {
                let cap = max_bytes as usize;
                if !results.is_empty() && collected_wire_bytes >= cap {
                    break;
                }
                cap.saturating_sub(collected_wire_bytes).max(1) as u32
            } else {
                0
            };

            let (msgs, stop_after_batch) = match self
                .read_single_extent(stream_id, next_offset, remaining_entries, remaining_bytes)
                .await
            {
                Ok(res) => res,
                Err(StorageError::InvalidOffset { .. }) if !results.is_empty() => break,
                Err(e) => return Err(e),
            };
            if msgs.is_empty() {
                break;
            }
            for m in msgs {
                let entry_wire = ENTRY_HEADER_SIZE + m.payload.len();
                if max_bytes > 0
                    && !results.is_empty()
                    && collected_wire_bytes + entry_wire > max_bytes as usize
                {
                    return Ok(results);
                }
                next_offset = m.next_offset();
                collected_wire_bytes += entry_wire;
                results.push(m);
            }
            if stop_after_batch {
                break;
            }
        }

        Ok(results)
    }

    async fn read_single_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<(Vec<StreamRecord>, bool), StorageError> {
        let mut last_err = None;
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            let extent_info = match sm.seek(stream_id, offset).await {
                Ok(info) => info,
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                    continue;
                }
                Err(e) => return Err(e),
            };
            match self
                .read_single_extent_from_info(
                    stream_id,
                    offset,
                    max_entries,
                    max_bytes,
                    &extent_info,
                    false,
                )
                .await
            {
                Ok((msgs, _hwm, stop, _is_active_primary)) => return Ok((msgs, stop)),
                Err(e)
                    if attempt == 0
                        && matches!(
                            e,
                            StorageError::Network { .. } | StorageError::Internal { .. }
                        ) =>
                {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!(
                    "read_single_extent failed for stream {stream_id} offset {offset}"
                ),
            }
            .build()
        }))
    }

    /// Delete a stream via StreamManager and remove its cached route.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            match sm.delete_stream(stream_id).await {
                Ok(()) => {
                    self.routes.lock().await.remove(&stream_id);
                    return Ok(());
                }
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("delete_stream failed for stream {stream_id}"),
        }
        .build())
    }

    /// Describe stream extents via StreamManager (`count = 0` returns all ready extents; `count = 1` returns latest).
    pub async fn describe_stream(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            match sm.describe_stream(stream_id, count).await {
                Ok(extents) => {
                    if let Some(latest) = extents.first()
                        && latest.state == ExtentState::Active
                        && let Some(primary) = latest
                            .replicas
                            .iter()
                            .find(|r| r.role == common::types::ROLE_PRIMARY)
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: latest.epoch,
                                primary_addr: primary.node_addr.clone(),
                            },
                        );
                    }
                    return Ok(extents);
                }
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("describe_stream failed for stream {stream_id}"),
        }
        .build())
    }

    /// Resolve a logical offset to its covering `ExtentInfo` via StreamManager.
    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
    ) -> Result<ExtentInfo, StorageError> {
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            match sm.seek(stream_id, offset).await {
                Ok(info) => return Ok(info),
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("seek_extent failed for stream {stream_id} offset {offset}"),
        }
        .build())
    }

    /// Query the stream's earliest retained logical offset (`trim_offset`) via StreamManager.
    pub async fn stream_trim_offset(&self, stream_id: StreamId) -> Result<u64, StorageError> {
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            match sm.seek_timestamp(stream_id, 0).await {
                Ok(res) => return Ok(res.trim_offset),
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("stream_trim_offset failed for stream {stream_id}"),
        }
        .build())
    }

    /// Query the stream's quorum-committed High Watermark (exclusive tail offset) directly
    /// from its cached Primary ExtentNode (0 MySQL queries on cache hit), refreshing the
    /// route on stale/network errors and falling back to StreamManager if no Active Primary exists.
    pub async fn query_primary_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        for attempt in 0..2 {
            let route = { self.routes.lock().await.get(&stream_id).cloned() };
            let primary_addr = match route {
                Some(r) => r.primary_addr,
                None => match self.refresh_route(stream_id).await {
                    Ok(r) => r.primary_addr,
                    Err(_) => {
                        let sm = self.get_sm_client().await?;
                        return sm.query_offset(stream_id).await;
                    }
                },
            };

            let had_pooled = self.en_pool.lock().await.contains_key(&primary_addr);
            if let Ok(en) = self.get_extent_node_client(&primary_addr).await {
                match en.query_primary_offset(stream_id).await {
                    Ok(off) => return Ok(off),
                    Err(e)
                        if attempt == 0
                            && matches!(
                                e,
                                StorageError::Network { .. }
                                    | StorageError::UnknownStream { .. }
                                    | StorageError::NotPrimary { .. }
                            ) =>
                    {
                        if had_pooled && matches!(e, StorageError::Network { .. }) {
                            self.evict_extent_node_client(&primary_addr).await;
                        }
                        self.routes.lock().await.remove(&stream_id);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            } else if attempt == 0 {
                self.evict_extent_node_client(&primary_addr).await;
                self.routes.lock().await.remove(&stream_id);
            }
        }
        let sm = self.get_sm_client().await?;
        sm.query_offset(stream_id).await
    }

    /// Probe StreamManager liveness (used by broker `/readyz` checks).
    pub async fn ping_sm(&self) -> Result<(), StorageError> {
        for attempt in 0..2 {
            let sm = self.get_sm_client().await?;
            match sm.describe_node(None).await {
                Ok(_) => return Ok(()),
                Err(StorageError::Network { .. }) if attempt == 0 => {
                    self.invalidate_sm_client().await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: "StreamManager ping failed",
        }
        .build())
    }

    /// Read directly from a cached `ExtentInfo` without contacting StreamManager/MySQL.
    ///
    /// For `ExtentState::Active` extents, reads strictly from the Primary replica
    /// (zero Secondary hedging) so `ReadResp` and `high_watermark` are strictly
    /// bounded by the Primary's quorum-committed offset (`KB-001`).
    ///
    /// Returns `(records, high_watermark, reached_active_tail, is_active_primary)`.
    pub async fn read_extent_bounded(
        &self,
        stream_id: StreamId,
        extent_info: &ExtentInfo,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
    ) -> Result<(Vec<StreamRecord>, Offset, bool, bool), StorageError> {
        self.read_single_extent_from_info(
            stream_id,
            offset,
            max_entries,
            max_bytes,
            extent_info,
            true,
        )
        .await
    }

    async fn read_single_extent_from_info(
        &self,
        stream_id: StreamId,
        offset: Offset,
        max_entries: u32,
        max_bytes: u32,
        extent_info: &ExtentInfo,
        primary_only_active: bool,
    ) -> Result<(Vec<StreamRecord>, Offset, bool, bool), StorageError> {
        let extent_id = ExtentId(extent_info.extent_id);
        let state = extent_info.state;
        // ISSUE5-001: Clamp per-extent reads for non-Active extents by authoritative
        // logical `max_offset = extent_info.end_offset` (not entry count) so variable-stride
        // entries can never spill into discarded unacknowledged suffixes on an old Primary
        // or a wider S3 object.
        let max_offset = if state != ExtentState::Active {
            if offset.0 >= extent_info.end_offset {
                return Ok((Vec::new(), Offset(extent_info.end_offset), true, false));
            }
            extent_info.end_offset
        } else {
            0
        };
        if max_entries == 0 {
            return Ok((
                Vec::new(),
                Offset(extent_info.end_offset),
                state == ExtentState::Active,
                false,
            ));
        }
        let cold_s3_key = if state == ExtentState::Flushed {
            extent_info.s3_key.as_deref()
        } else {
            None
        };
        let live_replicas: Vec<(String, u8)> = extent_info
            .replicas
            .iter()
            .filter(|r| {
                r.is_alive
                    && (!primary_only_active
                        || state != ExtentState::Active
                        || r.role == common::types::ROLE_PRIMARY)
            })
            .map(|r| (r.node_addr.clone(), r.role))
            .collect();

        if live_replicas.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no live replica available to read stream {stream_id} extent {}",
                    extent_info.extent_id
                ),
            }
            .build());
        }

        let limit = max_entries as usize;
        let effective_byte_cap = if max_bytes > 0 {
            (max_bytes as usize).min(16 * 1024 * 1024)
        } else {
            16 * 1024 * 1024
        };
        let mut saw_empty_active_secondary: Option<Offset> = None;
        let mut last_err: Option<StorageError> = None;

        type ClassifiedExtentRead = (Vec<StreamRecord>, Offset, bool, bool);
        let classify = |addr: &str,
                        role: u8,
                        res: Result<(Vec<StreamRecord>, Offset, bool), StorageError>|
         -> Result<Option<ClassifiedExtentRead>, StorageError> {
            match res {
                Ok((mut msgs, hwm, is_active_primary)) => {
                    msgs.truncate(limit);
                    let live_primary = state == ExtentState::Active
                        && role == common::types::ROLE_PRIMARY
                        && is_active_primary;
                    if !msgs.is_empty() {
                        let wire_bytes: usize = msgs
                            .iter()
                            .map(|m| ENTRY_HEADER_SIZE + m.payload.len())
                            .sum();
                        let reached_active_tail =
                            live_primary && msgs.len() < limit && wire_bytes < effective_byte_cap;
                        Ok(Some((msgs, hwm, reached_active_tail, live_primary)))
                    } else if state != ExtentState::Active {
                        Err(InternalSnafu {
                            message: format!(
                                "replica {addr} returned empty read for {state:?} extent {} of stream {stream_id} at offset {} (< end_offset {})",
                                extent_info.extent_id, offset.0, extent_info.end_offset
                            ),
                        }
                        .build())
                    } else if role == common::types::ROLE_PRIMARY {
                        // KBC-002: If the cached Active extent has since been sealed or this node
                        // is no longer the unsealed Primary, error so callers invalidate their
                        // extent cache and re-seek via StreamManager instead of stalling forever.
                        if primary_only_active && !is_active_primary {
                            Err(ExtentSealedSnafu { extent_id }.build())
                        } else {
                            Ok(Some((msgs, hwm, true, live_primary)))
                        }
                    } else {
                        Ok(None)
                    }
                }
                Err(e) => Err(e),
            }
        };

        // Fast hedged path across the first two live replicas when enabled.
        if live_replicas.len() >= 2 && !self.hedge_delay.is_zero() {
            let (addr0, role0) = live_replicas[0].clone();
            let (addr1, role1) = live_replicas[1].clone();
            let f0 = self.read_from_en_with_reconnect(
                &addr0,
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                cold_s3_key,
            );
            tokio::pin!(f0);

            let fallback_start = tokio::select! {
                res0 = &mut f0 => {
                    let hwm_hint = res0.as_ref().ok().map(|(_, h, _)| *h);
                    match classify(&addr0, role0, res0) {
                        Ok(Some(out)) => return Ok(out),
                        Ok(None) => saw_empty_active_secondary = hwm_hint,
                        Err(e) => last_err = Some(e),
                    }
                    1usize
                }
                _ = tokio::time::sleep(self.hedge_delay) => {
                    let f1 = self.read_from_en_with_reconnect(
                        &addr1,
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        cold_s3_key,
                    );
                    tokio::pin!(f1);
                    tokio::select! {
                        res0 = &mut f0 => {
                            let hwm0 = res0.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr0, role0, res0) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm0,
                                Err(e) => last_err = Some(e),
                            }
                            let res1 = f1.await;
                            let hwm1 = res1.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr1, role1, res1) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm1.or(saw_empty_active_secondary),
                                Err(e) => last_err = Some(e),
                            }
                        }
                        res1 = &mut f1 => {
                            let hwm1 = res1.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr1, role1, res1) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm1,
                                Err(e) => last_err = Some(e),
                            }
                            let res0 = f0.await;
                            let hwm0 = res0.as_ref().ok().map(|(_, h, _)| *h);
                            match classify(&addr0, role0, res0) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = hwm0.or(saw_empty_active_secondary),
                                Err(e) => last_err = Some(e),
                            }
                        }
                    }
                    2usize
                }
            };

            for (addr, role) in &live_replicas[fallback_start..] {
                let res = self
                    .read_from_en_with_reconnect(
                        addr,
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        cold_s3_key,
                    )
                    .await;
                let hwm_hint = res.as_ref().ok().map(|(_, h, _)| *h);
                match classify(addr, *role, res) {
                    Ok(Some(out)) => return Ok(out),
                    Ok(None) => {
                        saw_empty_active_secondary = hwm_hint.or(saw_empty_active_secondary)
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            if let Some(hwm) = saw_empty_active_secondary {
                return Ok((Vec::new(), hwm, true, false));
            }
            return Err(last_err.unwrap_or_else(|| {
                InternalSnafu {
                    message: format!(
                        "hedged read failed on all replicas for stream {stream_id} extent {}",
                        extent_info.extent_id
                    ),
                }
                .build()
            }));
        }

        // Single-replica or hedging-disabled sequential path.
        for (addr, role) in &live_replicas {
            let res = self
                .read_from_en_with_reconnect(
                    addr,
                    stream_id,
                    extent_id,
                    offset,
                    max_entries,
                    max_offset,
                    max_bytes,
                    cold_s3_key,
                )
                .await;
            let hwm_hint = res.as_ref().ok().map(|(_, h, _)| *h);
            match classify(addr, *role, res) {
                Ok(Some(out)) => return Ok(out),
                Ok(None) => saw_empty_active_secondary = hwm_hint.or(saw_empty_active_secondary),
                Err(e) => last_err = Some(e),
            }
        }
        if let Some(hwm) = saw_empty_active_secondary {
            return Ok((Vec::new(), hwm, true, false));
        }
        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!(
                    "no live replica available to read stream {stream_id} extent {}",
                    extent_info.extent_id
                ),
            }
            .build()
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_timestamp_on_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        timestamp_ms: u64,
        extent_id: Option<ExtentId>,
        min_offset: u64,
        max_offset: u64,
        s3_key: Option<&str>,
    ) -> Result<LookupTimestampOutcome, StorageError> {
        let had_pooled = self.en_pool.lock().await.contains_key(addr);
        let en = self.get_extent_node_client(addr).await?;
        match en
            .lookup_timestamp(
                stream_id,
                timestamp_ms,
                extent_id,
                min_offset,
                max_offset,
                s3_key,
            )
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client(addr).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .lookup_timestamp(
                        stream_id,
                        timestamp_ms,
                        extent_id,
                        min_offset,
                        max_offset,
                        s3_key,
                    )
                    .await
                {
                    Ok(outcome) => Ok(outcome),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict_extent_node_client(addr).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                if matches!(e, StorageError::Network { .. }) {
                    self.evict_extent_node_client(addr).await;
                }
                Err(e)
            }
        }
    }

    /// Resolve a target Unix millisecond timestamp to the earliest retained stream
    /// offset with `record.timestamp_ms >= timestamp_ms` (or the quorum-committed
    /// live tail `next_offset` with `matched_timestamp_ms: None` if all records
    /// precede `timestamp_ms` or the stream is empty).
    ///
    /// Fast path: when a Primary route is cached for `stream_id`, queries the Primary
    /// directly in 1 RTT (0 MySQL queries, 0 S3 calls) — ideal for MQTT `SUBSCRIBE`.
    /// Falls back automatically to `StreamManager::SeekTimestamp` + EN/S3 cold lookup
    /// for historical timestamps (e.g. Kafka `ListOffsets`).
    pub async fn lookup_timestamp(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
    ) -> Result<TimestampLookupResult, StorageError> {
        // 1. Hot 1-RTT Primary fast path when route is cached.
        if let Some(route) = self.routes.lock().await.get(&stream_id).cloned() {
            match self
                .lookup_timestamp_on_en_with_reconnect(
                    &route.primary_addr,
                    stream_id,
                    timestamp_ms,
                    None,
                    0,
                    0,
                    None,
                )
                .await
            {
                Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                Ok(LookupTimestampOutcome::NeedSmFallback) => {}
                Err(StorageError::NotPrimary { .. })
                | Err(StorageError::EpochStale { .. })
                | Err(StorageError::UnknownStream { .. })
                | Err(StorageError::Network { .. }) => {
                    self.routes.lock().await.remove(&stream_id);
                }
                Err(e) => return Err(e),
            }
        }

        // 2. Historical / cold / uncached path via StreamManager SeekTimestamp.
        const MAX_ATTEMPTS: usize = 3;
        let mut last_err: Option<StorageError> = None;

        for _ in 0..MAX_ATTEMPTS {
            let sm = self.get_sm_client().await?;
            let seek_res = match sm.seek_timestamp(stream_id, timestamp_ms).await {
                Ok(r) => r,
                Err(e) if matches!(e, StorageError::Network { .. }) => {
                    self.invalidate_sm_client().await;
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            };

            // Exact resolution directly from SM metadata (0 EN/S3 RTT).
            if let Some((offset, matched_timestamp_ms)) = seek_res.exact_match {
                return Ok(TimestampLookupResult {
                    offset,
                    matched_timestamp_ms,
                });
            }

            let Some(extent_info) = seek_res.extents.into_iter().next() else {
                return Ok(TimestampLookupResult {
                    offset: Offset(seek_res.trim_offset),
                    matched_timestamp_ms: None,
                });
            };

            if extent_info.state == ExtentState::Active {
                let primary_addr = extent_info
                    .replicas
                    .iter()
                    .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
                    .or_else(|| extent_info.replicas.iter().find(|r| r.is_alive))
                    .map(|r| r.node_addr.clone());
                let Some(addr) = primary_addr else {
                    return Err(InternalSnafu {
                        message: format!(
                            "no live primary available for timestamp lookup on stream {stream_id}"
                        ),
                    }
                    .build());
                };
                self.routes.lock().await.insert(
                    stream_id,
                    StreamRoute {
                        epoch: extent_info.epoch,
                        primary_addr: addr.clone(),
                    },
                );
                // SM has authoritatively proved no retained Sealed/Flushed extent strictly
                // before `extent_info.start_offset` matches `timestamp_ms`. Clamp `min_offset`
                // to `max(trim_offset, extent_info.start_offset)` so stale `evicted_max_timestamp_ms`
                // from trimmed high-CreateTime predecessors can never cause a `NeedSmFallback`
                // livelock, while any concurrent post-SM rollover/eviction of this active extent
                // still triggers `NeedSmFallback` cleanly (`latest_evicted_end_offset > start_offset`).
                let active_min_offset = seek_res.trim_offset.max(extent_info.start_offset);
                match self
                    .lookup_timestamp_on_en_with_reconnect(
                        &addr,
                        stream_id,
                        timestamp_ms,
                        None,
                        active_min_offset,
                        0,
                        None,
                    )
                    .await
                {
                    Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                    Ok(LookupTimestampOutcome::NeedSmFallback) => {
                        // A rollover + flush raced between SM and Primary; retry SM.
                        continue;
                    }
                    Err(e)
                        if matches!(
                            e,
                            StorageError::NotPrimary { .. }
                                | StorageError::EpochStale { .. }
                                | StorageError::UnknownStream { .. }
                                | StorageError::Network { .. }
                        ) =>
                    {
                        self.routes.lock().await.remove(&stream_id);
                        last_err = Some(e);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }

            // Sealed or Flushed extent: query live replicas (with s3_key for stateless cold S3 lookup).
            let cold_s3_key = if extent_info.state == ExtentState::Flushed {
                extent_info.s3_key.as_deref()
            } else {
                None
            };
            let live_replicas: Vec<String> = extent_info
                .replicas
                .iter()
                .filter(|r| r.is_alive)
                .map(|r| r.node_addr.clone())
                .collect();

            if live_replicas.is_empty() {
                return Err(InternalSnafu {
                    message: format!(
                        "no live replica available for timestamp lookup on stream {stream_id} extent {}",
                        extent_info.extent_id
                    ),
                }
                .build());
            }

            let mut replica_err: Option<StorageError> = None;
            for addr in &live_replicas {
                match self
                    .lookup_timestamp_on_en_with_reconnect(
                        addr,
                        stream_id,
                        timestamp_ms,
                        Some(ExtentId(extent_info.extent_id)),
                        seek_res.trim_offset,
                        extent_info.end_offset,
                        cold_s3_key,
                    )
                    .await
                {
                    Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                    Ok(LookupTimestampOutcome::NeedSmFallback) => break,
                    Err(e) => replica_err = Some(e),
                }
            }
            if let Some(e) = replica_err {
                last_err = Some(e);
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("lookup_timestamp failed for stream {stream_id}"),
            }
            .build()
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_not_primary_response_to_domain_error() {
        let response = Frame::append_ack_error(
            1,
            StreamId(9),
            Epoch(3),
            ExtentId(7),
            ErrorCode::NotPrimary,
            "this extent node is not the stream primary",
        );

        let error = StreamClient::check_error(&response).unwrap_err();
        assert!(matches!(
            error,
            StorageError::NotPrimary {
                stream_id: StreamId(9),
                epoch: Epoch(3),
                ..
            }
        ));
    }

    /// CARBON-014: When concurrent `append()` calls are coalesced by `writer_task`
    /// into `PendingWaiter::Coalesced` and subsequently time out on an unresponsive
    /// server, `inner.pending` must be cleaned up instead of leaking entries forever.
    #[tokio::test]
    async fn carbon_014_coalesced_append_timeout_cleans_pending_map() {
        use tokio::io::AsyncReadExt;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        // Blackhole server: drains bytes but never sends any response frame.
        let blackhole = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 4096];
                while sock.read(&mut buf).await.unwrap_or(0) > 0 {}
            }
        });

        let client = Arc::new(
            StreamClient::connect_with_timeouts(
                &addr,
                Duration::from_secs(2),
                Duration::from_millis(120),
            )
            .await
            .expect("connect to blackhole server"),
        );

        let mut futs = Vec::new();
        for i in 0..8u32 {
            let c = Arc::clone(&client);
            futs.push(tokio::spawn(async move {
                c.append(StreamId(77), Epoch(1), Bytes::from(format!("rec-{i}")))
                    .await
            }));
        }

        for f in futs {
            let res = f.await.unwrap();
            assert!(
                matches!(res, Err(StorageError::Network { .. })),
                "expected RPC timeout Network error, got {res:?}"
            );
        }

        let remaining = client.inner.pending.lock().map.len();
        assert_eq!(
            remaining, 0,
            "CARBON-014: inner.pending must have 0 leaked entries after coalesced append timeouts"
        );

        blackhole.abort();
    }

    /// Regression test for the stale-socket EOF-before-send race:
    /// When the remote server closes the TCP connection while no request is in
    /// flight (`reader_task` exits on EOF), a subsequent `send_request()` must
    /// fail immediately with `StorageError::Network` instead of stalling for
    /// the full `request_timeout`.
    #[tokio::test]
    async fn send_request_fails_fast_after_peer_eof_without_waiting_for_timeout() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let accept_task = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            // Immediately close server side cleanly (TCP FIN) with no in-flight requests.
            drop(sock);
        });

        let client = StreamClient::connect_with_timeouts(
            &addr,
            Duration::from_secs(2),
            Duration::from_secs(5),
        )
        .await
        .expect("connect to ephemeral listener");

        accept_task.await.unwrap();
        // Give reader_task a moment to observe EOF and exit.
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            client.is_closed(),
            "client must mark itself closed after peer EOF"
        );

        let t0 = std::time::Instant::now();
        let res = client
            .append(StreamId(1), Epoch(1), Bytes::from_static(b"after-eof"))
            .await;
        let elapsed = t0.elapsed();

        assert!(
            matches!(res, Err(StorageError::Network { .. })),
            "expected fast Network error after peer EOF, got {res:?}"
        );
        assert!(
            elapsed < Duration::from_millis(200),
            "expected fast failure (<200ms), but waited {elapsed:?} (request_timeout=5s)"
        );
        assert_eq!(client.inner.pending.lock().map.len(), 0);
    }

    /// Regression test for `writer_task` failing with a write error while a
    /// request is already registered in `inner.pending`: `writer_task` must
    /// drain `pending` immediately rather than leaving the caller to time out.
    #[tokio::test]
    async fn send_request_fails_fast_when_peer_drops_concurrently() {
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();

        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            drop(sock);
        });

        let client = StreamClient::connect_with_timeouts(
            &addr,
            Duration::from_secs(2),
            Duration::from_secs(5),
        )
        .await
        .expect("connect");

        let t0 = std::time::Instant::now();
        let res = client
            .append(StreamId(2), Epoch(1), Bytes::from_static(b"in-flight"))
            .await;
        let elapsed = t0.elapsed();

        server.await.unwrap();
        assert!(
            matches!(res, Err(StorageError::Network { .. })),
            "expected Network error when peer drops, got {res:?}"
        );
        assert!(
            elapsed < Duration::from_millis(300),
            "expected fast failure (<300ms), but waited {elapsed:?}"
        );
        assert_eq!(client.inner.pending.lock().map.len(), 0);
    }
}
