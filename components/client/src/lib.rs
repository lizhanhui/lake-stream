use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{
    EpochStaleSnafu, ExtentSealedSnafu, InternalSnafu, InvalidFrameSnafu, InvalidOffsetSnafu,
    NetworkSnafu, NotPrimarySnafu, StorageError, UnknownStreamSnafu,
};
use common::hasher::IdentityBuildHasher;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentInfo, ExtentPolicy, ExtentState, IsolateNodeResult,
    NodeDetail, NodeMetrics, Offset, Opcode, StorageClass, StreamId, StreamRecord,
    TimestampLookupResult,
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

/// Result of a successful append: the logical offset and `LogAppendTime` assigned
/// to this record, plus the extent and epoch the record landed on (for diagnostics).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Logical offset assigned to this record.
    pub offset: Offset,
    /// Server-assigned monotonic `LogAppendTime` (Unix epoch milliseconds).
    pub timestamp_ms: u64,
    /// The extent the record was written to (server-assigned, for diagnostics).
    pub extent_id: ExtentId,
    pub epoch: Epoch,
}

/// Result of a successful batch append: the first assigned logical offset (`base_offset`),
/// total number of appended records (`record_count`), assigned `timestamp_ms`, and
/// extent/epoch diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendBatchResult {
    pub base_offset: Offset,
    pub record_count: u32,
    pub timestamp_ms: u64,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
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
type CoalescedWaiters = Vec<(u32, ResponseTx)>;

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
                    stream_id, epoch, ..
                } = drained[idx].variable_header
                    && drained[idx].flags() == 0
                {
                    let mut end = idx + 1;
                    let mut total_bytes = 4 + drained[idx].payload.as_ref().map_or(0, Bytes::len);
                    while end < drained.len() && (end - idx) < MAX_COALESCED_RECORDS {
                        if let VariableHeader::Append {
                            stream_id: s2,
                            epoch: e2,
                            ..
                        } = drained[end].variable_header
                            && drained[end].flags() == 0
                            && s2 == stream_id
                            && e2 == epoch
                        {
                            let rec_bytes = 4 + drained[end].payload.as_ref().map_or(0, Bytes::len);
                            if total_bytes + rec_bytes > MAX_COALESCED_BYTES {
                                break;
                            }
                            total_bytes += rec_bytes;
                            end += 1;
                        } else {
                            break;
                        }
                    }

                    if end - idx >= 2 {
                        let batch_req_id = inner.next_request_id.fetch_add(1, Ordering::Relaxed);
                        let mut waiters: CoalescedWaiters = Vec::with_capacity(end - idx);
                        let mut packed = BytesMut::with_capacity(total_bytes);
                        let mut count = 0u32;

                        {
                            let mut state = inner.pending.lock();
                            if state.closed {
                                break;
                            }
                            for frame in &drained[idx..end] {
                                let orig_id = frame.request_id();
                                if let Some(PendingWaiter::Single(tx)) = state.map.remove(&orig_id)
                                {
                                    let bytes = frame.payload.as_deref().unwrap_or(&[]);
                                    packed.put_u32(bytes.len() as u32);
                                    packed.extend_from_slice(bytes);
                                    waiters.push((orig_id, tx));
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
                            out_frames.push(Frame::new(
                                VariableHeader::AppendBatch {
                                    request_id: batch_req_id,
                                    stream_id,
                                    epoch,
                                    record_count: count,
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
                    for (_, tx) in waiters {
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
                                ..
                            } => {
                                let (sid, ep, eid, base, ts) =
                                    (*stream_id, *epoch, *extent_id, base_offset.0, *timestamp_ms);
                                for (i, (orig_req_id, tx)) in waiters.into_iter().enumerate() {
                                    let ack = Frame::new(
                                        VariableHeader::AppendAck {
                                            request_id: orig_req_id,
                                            stream_id: sid,
                                            epoch: ep,
                                            extent_id: eid,
                                            offset: Offset(base + i as u64),
                                            timestamp_ms: ts,
                                        },
                                        None,
                                    );
                                    let _ = tx.send(Ok(ack));
                                }
                            }
                            _ => {
                                for (orig_req_id, tx) in waiters {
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
    /// Supports pipelining: multiple send_request calls can be in flight concurrently.
    async fn send_request(&self, frame: Frame) -> Result<Frame, StorageError> {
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
                            waiters.iter().any(|(_, tx)| !tx.is_closed())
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
            _ => InternalSnafu { message: msg }.build(),
        })
    }

    /// Create a new stream on the StreamManager.
    /// Variable header carries stream name, per-stream replication factor, storage class,
    /// and the stream's extent-sizing policy.
    /// `replication_factor` must be >= 1; the server rejects `replication_factor = 0`.
    /// If any `policy` field is 0, the StreamManager substitutes its default.
    /// Returns (StreamId, ExtentId, Epoch, ExtentNode address for the first extent).
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        let req = Frame::new(
            VariableHeader::CreateStream {
                request_id: self.alloc_request_id(),
                stream_name: Bytes::from(name.to_owned()),
                replication_factor,
                storage_class,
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

    /// Append a message to a stream. Returns the assigned offset and diagnostics.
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
        let req = Frame::new(
            VariableHeader::Append {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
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
                timestamp_ms,
                ..
            } => Ok(AppendResult {
                offset: *offset,
                timestamp_ms: *timestamp_ms,
                extent_id: *extent_id,
                epoch: *epoch,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected AppendAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Append a batch of records in a single `AppendBatch` frame (`[len: u32 BE][payload]...`).
    ///
    /// Returns [`AppendBatchResult`] with the first assigned offset (`base_offset`),
    /// `record_count`, and Primary-assigned `timestamp_ms`; record `i` received logical
    /// offset `base_offset + i`.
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
        let total_bytes: usize = payloads.iter().map(|p| 4 + p.len()).sum();
        let mut packed = BytesMut::with_capacity(total_bytes);
        for p in payloads {
            packed.put_u32(p.len() as u32);
            packed.extend_from_slice(p);
        }

        let req = Frame::new(
            VariableHeader::AppendBatch {
                request_id: self.alloc_request_id(),
                stream_id,
                epoch,
                record_count: payloads.len() as u32,
            },
            Some(packed.freeze()),
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;

        match &resp.variable_header {
            VariableHeader::AppendBatchAck {
                extent_id,
                epoch,
                base_offset,
                record_count,
                timestamp_ms,
                ..
            } => Ok(AppendBatchResult {
                base_offset: *base_offset,
                record_count: *record_count,
                timestamp_ms: *timestamp_ms,
                extent_id: *extent_id,
                epoch: *epoch,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected AppendBatchAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Read `count` records (with offset, server-assigned `timestamp_ms`, and payload)
    /// from a stream starting at `offset`.
    ///
    /// The server resolves byte positions internally via the extent's internal index,
    /// so only the logical offset is needed.
    pub async fn read(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        count: u16,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        self.read_with_s3_key(stream_id, extent_id, offset, count, None)
            .await
    }

    /// Read `count` records from a stream starting at `offset`, optionally supplying
    /// an authoritative `s3_key` for stateless cold S3 reads on any live ExtentNode.
    pub async fn read_with_s3_key(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        count: u16,
        s3_key: Option<&str>,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let req = Frame::new(
            VariableHeader::Read {
                request_id: self.alloc_request_id(),
                stream_id,
                extent_id,
                offset,
                count: count as u32,
                s3_key: s3_key.map(str::to_string),
            },
            None,
        );
        let resp = self.send_request(req).await?;
        Self::check_error(&resp)?;

        let (base_offset, msg_count) = match &resp.variable_header {
            VariableHeader::ReadResp { offset, count, .. } => (*offset, *count as usize),
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected ReadResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };

        // Decode payload: [u32 BE len][u64 BE timestamp_ms][payload] repeated.
        let mut records = Vec::with_capacity(msg_count);
        let raw_payload = resp.payload.unwrap_or_default();
        let mut pos = 0usize;
        let total_len = raw_payload.len();

        for idx in 0..msg_count {
            if pos + 12 > total_len {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: expected {msg_count} records, truncated at record {idx} header"
                    ),
                }
                .build());
            }
            let len = u32::from_be_bytes(raw_payload[pos..pos + 4].try_into().unwrap()) as usize;
            let timestamp_ms =
                u64::from_be_bytes(raw_payload[pos + 4..pos + 12].try_into().unwrap());
            pos += 12;
            if pos + len > total_len {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: record {idx} declares {len} bytes, only {} remaining",
                        total_len - pos
                    ),
                }
                .build());
            }
            records.push(StreamRecord {
                offset: Offset(base_offset.0 + idx as u64),
                timestamp_ms,
                payload: raw_payload.slice(pos..pos + len),
            });
            pos += len;
        }

        if pos != total_len {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "malformed ReadResp payload: {} unexpected trailing byte(s) after {msg_count} record(s)",
                    total_len - pos
                ),
            }
            .build());
        }

        Ok(records)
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
        let req = Frame::new(
            VariableHeader::QueryOffset {
                request_id: self.alloc_request_id(),
                stream_id,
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

    /// Isolate an ExtentNode (`Alive -> Draining`) and trigger scheduled seal-and-new
    /// failover of all active streams hosted on that node.
    pub async fn isolate_node(&self, target: &str) -> Result<IsolateNodeResult, StorageError> {
        let req = Frame::new(
            VariableHeader::IsolateNode {
                request_id: self.alloc_request_id(),
                target: target.to_owned(),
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
    async fn read_from_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        count: u16,
        s3_key: Option<&str>,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let had_pooled = self.en_pool.lock().await.contains_key(addr);
        let en = self.get_extent_node_client(addr).await?;
        match en
            .read_with_s3_key(stream_id, extent_id, offset, count, s3_key)
            .await
        {
            Ok(msgs) => Ok(msgs),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client(addr).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .read_with_s3_key(stream_id, extent_id, offset, count, s3_key)
                    .await
                {
                    Ok(msgs) => Ok(msgs),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict_extent_node_client(addr).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                // Only evict the shared pooled TCP connection on transport errors;
                // domain errors (UnknownStream, InvalidOffset, InternalError) leave
                // the healthy socket intact for concurrent streams (#10).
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

    /// Create a stream and cache its initial Primary route.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        let sm = self.get_sm_client().await?;
        let (stream_id, extent_id, epoch, primary_addr) = sm
            .create_stream(name, replication_factor, storage_class, policy)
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

    /// Append a record to `stream_id`, automatically routing to the cached
    /// Primary ExtentNode and refreshing/retrying on epoch or topology changes.
    pub async fn append(
        &self,
        stream_id: StreamId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None => self.refresh_route(stream_id).await?,
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let sm = self.get_sm_client().await?;
                    if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                        && !new_primary.is_empty()
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: new_epoch,
                                primary_addr: new_primary,
                            },
                        );
                    } else {
                        self.routes.lock().await.remove(&stream_id);
                    }
                    last_err = Some(e);
                    continue;
                }
            };

            match en.append(stream_id, route.epoch, payload.clone()).await {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    // During scheduled isolation/failover, Phase 2 SealExtentNodeCommit can
                    // deactivate the old Primary's ack_queue ~1ms before RegisterExtent flips
                    // `primary_ready = 1` on the new Primary. If DescribeStream still returns
                    // the old (epoch, primary_addr), call `sm.seal` to drive/await readiness.
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr => {}
                        Ok(_) => {
                            let sm = self.get_sm_client().await?;
                            if let Ok((new_epoch, new_primary)) =
                                sm.seal(stream_id, route.epoch).await
                                && !new_primary.is_empty()
                            {
                                self.routes.lock().await.insert(
                                    stream_id,
                                    StreamRoute {
                                        epoch: new_epoch,
                                        primary_addr: new_primary,
                                    },
                                );
                            } else {
                                self.routes.lock().await.remove(&stream_id);
                            }
                        }
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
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
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr => {}
                        Ok(_) => {
                            let sm = self.get_sm_client().await?;
                            if let Ok((new_epoch, new_primary)) =
                                sm.seal(stream_id, route.epoch).await
                                && !new_primary.is_empty()
                            {
                                self.routes.lock().await.insert(
                                    stream_id,
                                    StreamRoute {
                                        epoch: new_epoch,
                                        primary_addr: new_primary,
                                    },
                                );
                            } else {
                                self.routes.lock().await.remove(&stream_id);
                            }
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(e);
                }
                Err(StorageError::ExtentSealed { .. }) => {
                    // Connection is healthy; seal via SM without evicting shared EN socket (#10).
                    let sm = self.get_sm_client().await?;
                    if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                        && !new_primary.is_empty()
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: new_epoch,
                                primary_addr: new_primary,
                            },
                        );
                    } else {
                        self.routes.lock().await.remove(&stream_id);
                    }
                    last_err = Some(
                        NetworkSnafu {
                            message: format!("extent sealed on {}, retrying", route.primary_addr),
                        }
                        .build(),
                    );
                }
                Err(StorageError::Network { .. }) => {
                    // Refresh route first: if SM already moved the stream to a new epoch/primary,
                    // switch cleanly without triggering a false sm.seal() storm (#10).
                    let refreshed = self.refresh_route(stream_id).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client(&route.primary_addr).await;
                    if !route_changed {
                        let sm = self.get_sm_client().await?;
                        if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                            && !new_primary.is_empty()
                        {
                            self.routes.lock().await.insert(
                                stream_id,
                                StreamRoute {
                                    epoch: new_epoch,
                                    primary_addr: new_primary,
                                },
                            );
                        } else {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(
                        NetworkSnafu {
                            message: format!("append to {} failed, retrying", route.primary_addr),
                        }
                        .build(),
                    );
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

    /// Append a batch of records to `stream_id` in a single `AppendBatch` RPC,
    /// automatically routing to the cached Primary ExtentNode and refreshing/retrying
    /// on epoch or topology changes.
    pub async fn append_batch(
        &self,
        stream_id: StreamId,
        payloads: &[Bytes],
    ) -> Result<AppendBatchResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None => self.refresh_route(stream_id).await?,
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    self.evict_extent_node_client(&route.primary_addr).await;
                    let sm = self.get_sm_client().await?;
                    if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                        && !new_primary.is_empty()
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: new_epoch,
                                primary_addr: new_primary,
                            },
                        );
                    } else {
                        self.routes.lock().await.remove(&stream_id);
                    }
                    last_err = Some(e);
                    continue;
                }
            };

            match en.append_batch(stream_id, route.epoch, payloads).await {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr => {}
                        Ok(_) => {
                            let sm = self.get_sm_client().await?;
                            if let Ok((new_epoch, new_primary)) =
                                sm.seal(stream_id, route.epoch).await
                                && !new_primary.is_empty()
                            {
                                self.routes.lock().await.insert(
                                    stream_id,
                                    StreamRoute {
                                        epoch: new_epoch,
                                        primary_addr: new_primary,
                                    },
                                );
                            } else {
                                self.routes.lock().await.remove(&stream_id);
                            }
                        }
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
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
                    match self.refresh_route(stream_id).await {
                        Ok(refreshed)
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr => {}
                        Ok(_) => {
                            let sm = self.get_sm_client().await?;
                            if let Ok((new_epoch, new_primary)) =
                                sm.seal(stream_id, route.epoch).await
                                && !new_primary.is_empty()
                            {
                                self.routes.lock().await.insert(
                                    stream_id,
                                    StreamRoute {
                                        epoch: new_epoch,
                                        primary_addr: new_primary,
                                    },
                                );
                            } else {
                                self.routes.lock().await.remove(&stream_id);
                            }
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(_) => {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(e);
                }
                Err(StorageError::ExtentSealed { .. }) => {
                    let sm = self.get_sm_client().await?;
                    if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                        && !new_primary.is_empty()
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: new_epoch,
                                primary_addr: new_primary,
                            },
                        );
                    } else {
                        self.routes.lock().await.remove(&stream_id);
                    }
                    last_err = Some(
                        NetworkSnafu {
                            message: format!(
                                "extent sealed on {} during append_batch, retrying",
                                route.primary_addr
                            ),
                        }
                        .build(),
                    );
                }
                Err(StorageError::Network { .. }) => {
                    let refreshed = self.refresh_route(stream_id).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client(&route.primary_addr).await;
                    if !route_changed {
                        let sm = self.get_sm_client().await?;
                        if let Ok((new_epoch, new_primary)) = sm.seal(stream_id, route.epoch).await
                            && !new_primary.is_empty()
                        {
                            self.routes.lock().await.insert(
                                stream_id,
                                StreamRoute {
                                    epoch: new_epoch,
                                    primary_addr: new_primary,
                                },
                            );
                        } else {
                            self.routes.lock().await.remove(&stream_id);
                        }
                    }
                    last_err = Some(
                        NetworkSnafu {
                            message: format!(
                                "append_batch to {} failed, retrying",
                                route.primary_addr
                            ),
                        }
                        .build(),
                    );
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

    /// Read up to `count` records starting at logical `offset`, seamlessly spanning
    /// across extent boundaries until `count` records have been collected or the
    /// active tail is reached.
    ///
    /// When multiple live replicas exist and `hedge_delay > 0`, implements
    /// hedged reads (*The Tail at Scale*): fires a backup read to the second
    /// live replica if the first has not responded within `hedge_delay`, taking
    /// whichever valid response completes first.
    pub async fn read(
        &self,
        stream_id: StreamId,
        offset: Offset,
        count: u16,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }

        let target = count as usize;
        let mut results = Vec::with_capacity(target.min(1024));
        let mut next_offset = offset;

        while results.len() < target {
            let remaining = (target - results.len()) as u16;
            let (msgs, stop_after_batch) = self
                .read_single_extent(stream_id, next_offset, remaining)
                .await?;
            if msgs.is_empty() {
                break;
            }
            next_offset = Offset(next_offset.0 + msgs.len() as u64);
            results.extend(msgs);
            if stop_after_batch {
                break;
            }
        }

        Ok(results)
    }

    /// Read records from the single extent owning `offset` via `seek` + pooled/hedged EN read.
    ///
    /// Retries `seek` once if SM disconnects or if all `live_replicas` fail on a
    /// non-`Flushed` extent (e.g. a draining node flushed `Sealed -> Flushed` and
    /// stopped right after `sm.seek`, so a fresh `seek` returns the S3 key and
    /// stateless cold-read replicas).
    ///
    /// Returns `(records, stop_after_batch)` where `stop_after_batch` is `true` only
    /// when the authoritative Primary of an `Active` extent returned fewer records
    /// than requested (without hitting the 32 MiB frame ceiling), proving `next_offset`
    /// has reached the live tail (`CARBON-002`).
    async fn read_single_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
        count: u16,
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
            let state = extent_info.state;
            match self
                .read_single_extent_from_info(stream_id, offset, count, extent_info)
                .await
            {
                Ok(res) => return Ok(res),
                // Only re-seek on transient replica transport/availability errors (e.g.
                // a draining node flushed `Sealed -> Flushed` and disconnected right after
                // `sm.seek`, or all live replicas became unreachable); genuine protocol
                // errors like `InvalidOffset` / `UnknownStream` fail immediately.
                Err(e)
                    if attempt == 0
                        && state != ExtentState::Flushed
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

    async fn read_single_extent_from_info(
        &self,
        stream_id: StreamId,
        offset: Offset,
        count: u16,
        extent_info: ExtentInfo,
    ) -> Result<(Vec<StreamRecord>, bool), StorageError> {
        let extent_id = ExtentId(extent_info.extent_id);
        let state = extent_info.state;
        // ISSUE5-001: Clamp per-extent reads for non-Active extents to the
        // authoritative metadata end_offset so reads never spill into discarded
        // unacknowledged suffixes on an old Primary or a wider S3 object.
        let effective_count = if state != ExtentState::Active {
            if offset.0 >= extent_info.end_offset {
                return Ok((Vec::new(), false));
            }
            let max_in_extent = extent_info.end_offset - offset.0;
            max_in_extent.min(count as u64) as u16
        } else {
            count
        };
        if effective_count == 0 {
            return Ok((Vec::new(), state == ExtentState::Active));
        }
        let cold_s3_key = if state == ExtentState::Flushed {
            extent_info.s3_key.as_deref()
        } else {
            None
        };
        let live_replicas: Vec<(String, u8)> = extent_info
            .replicas
            .iter()
            .filter(|r| r.is_alive)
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

        let limit = effective_count as usize;
        let mut saw_empty_active_secondary = false;
        let mut last_err: Option<StorageError> = None;

        // Classify a replica's response (`CARBON-002`):
        // - Non-empty messages are usable; if served by a Secondary on an Active
        //   extent with `msgs.len() < limit`, `stop_after_batch = false` so the
        //   outer loop continues in case the Secondary held only a partial prefix.
        // - For Sealed/Flushed extents (`offset < end_offset`), an empty response
        //   means the replica is incomplete and must fail over to peers.
        // - For Active extents, Primary (`role == 0`) empty means true tail EOF,
        //   whereas Secondary (`role != 0`) empty defers until peers are checked.
        let classify = |addr: &str,
                        role: u8,
                        res: Result<Vec<StreamRecord>, StorageError>|
         -> Result<Option<(Vec<StreamRecord>, bool)>, StorageError> {
            match res {
                Ok(mut msgs) => {
                    msgs.truncate(limit);
                    if !msgs.is_empty() {
                        let wire_bytes: usize = msgs.iter().map(|m| 12 + m.payload.len()).sum();
                        let reached_active_tail = state == ExtentState::Active
                            && role == common::types::ROLE_PRIMARY
                            && msgs.len() < limit
                            && wire_bytes < 16 * 1024 * 1024;
                        Ok(Some((msgs, reached_active_tail)))
                    } else if state != ExtentState::Active {
                        Err(InternalSnafu {
                            message: format!(
                                "replica {addr} returned empty read for {state:?} extent {} of stream {stream_id} at offset {} (< end_offset {})",
                                extent_info.extent_id, offset.0, extent_info.end_offset
                            ),
                        }
                        .build())
                    } else if role == common::types::ROLE_PRIMARY {
                        Ok(Some((msgs, true)))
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
                effective_count,
                cold_s3_key,
            );
            tokio::pin!(f0);

            let fallback_start = tokio::select! {
                res0 = &mut f0 => {
                    match classify(&addr0, role0, res0) {
                        Ok(Some(out)) => return Ok(out),
                        Ok(None) => saw_empty_active_secondary = true,
                        Err(e) => last_err = Some(e),
                    }
                    1usize
                }
                _ = tokio::time::sleep(self.hedge_delay) => {
                    // First replica exceeded hedge_delay — issue hedged read to second replica.
                    let f1 = self.read_from_en_with_reconnect(
                        &addr1,
                        stream_id,
                        extent_id,
                        offset,
                        effective_count,
                        cold_s3_key,
                    );
                    tokio::pin!(f1);
                    tokio::select! {
                        res0 = &mut f0 => {
                            match classify(&addr0, role0, res0) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = true,
                                Err(e) => last_err = Some(e),
                            }
                            match classify(&addr1, role1, f1.await) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = true,
                                Err(e) => last_err = Some(e),
                            }
                        }
                        res1 = &mut f1 => {
                            match classify(&addr1, role1, res1) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = true,
                                Err(e) => last_err = Some(e),
                            }
                            match classify(&addr0, role0, f0.await) {
                                Ok(Some(out)) => return Ok(out),
                                Ok(None) => saw_empty_active_secondary = true,
                                Err(e) => last_err = Some(e),
                            }
                        }
                    }
                    2usize
                }
            };

            // Fall through to any remaining unqueried replicas.
            for (addr, role) in &live_replicas[fallback_start..] {
                let res = self
                    .read_from_en_with_reconnect(
                        addr,
                        stream_id,
                        extent_id,
                        offset,
                        effective_count,
                        cold_s3_key,
                    )
                    .await;
                match classify(addr, *role, res) {
                    Ok(Some(out)) => return Ok(out),
                    Ok(None) => saw_empty_active_secondary = true,
                    Err(e) => last_err = Some(e),
                }
            }
            if saw_empty_active_secondary {
                return Ok((Vec::new(), true));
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
                    effective_count,
                    cold_s3_key,
                )
                .await;
            match classify(addr, *role, res) {
                Ok(Some(out)) => return Ok(out),
                Ok(None) => saw_empty_active_secondary = true,
                Err(e) => last_err = Some(e),
            }
        }
        if saw_empty_active_secondary {
            return Ok((Vec::new(), true));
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
                match self
                    .lookup_timestamp_on_en_with_reconnect(
                        &addr,
                        stream_id,
                        timestamp_ms,
                        None,
                        seek_res.trim_offset,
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
