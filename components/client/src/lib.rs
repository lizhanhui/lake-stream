use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use bytes::{Buf, Bytes};
use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{
    EpochStaleSnafu, ExtentSealedSnafu, InternalSnafu, InvalidFrameSnafu, NetworkSnafu,
    NotPrimarySnafu, StorageError, UnknownStreamSnafu,
};
use common::hasher::IdentityBuildHasher;
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentInfo, ExtentPolicy, ExtentState, NodeMetrics, Offset, Opcode,
    StorageClass, StreamId,
};
use futures_util::{SinkExt, StreamExt};
use log::warn;
use parking_lot::Mutex as SyncMutex;
use rpc::codec::FrameCodec;
use rpc::frame::{Frame, VariableHeader};
use rpc::payload::{
    build_connect_payload, build_heartbeat_payload, build_string_payload, parse_extent_info_vec,
};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::codec::{FramedRead, FramedWrite};

/// Result of a successful append: the logical offset assigned to this record,
/// plus the extent and epoch the record landed on (for diagnostics).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Logical offset assigned to this record.
    pub offset: Offset,
    /// The extent the record was written to (server-assigned, for diagnostics).
    pub extent_id: ExtentId,
    pub epoch: Epoch,
}

type PendingMap = HashMap<u32, oneshot::Sender<Result<Frame, StorageError>>, IdentityBuildHasher>;

struct Inner {
    write_tx: mpsc::Sender<Frame>,
    pending: SyncMutex<PendingMap>,
    next_request_id: AtomicU32,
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
        let framed_write = FramedWrite::with_capacity(write_half, FrameCodec, 64 * 1024);

        // Channel for sending frames to the writer task.
        let (write_tx, write_rx) = mpsc::channel::<Frame>(1024);

        let inner = Arc::new(Inner {
            write_tx,
            pending: SyncMutex::new(HashMap::with_hasher(IdentityBuildHasher)),
            next_request_id: AtomicU32::new(1),
        });

        let writer_handle = tokio::spawn(Self::writer_task(framed_write, write_rx));
        let reader_handle = tokio::spawn(Self::reader_task(framed_read, Arc::clone(&inner)));

        Ok(Self {
            inner,
            request_timeout,
            primary_cache: Mutex::new(HashMap::new()),
            _reader_handle: reader_handle,
            _writer_handle: writer_handle,
        })
    }

    /// Background writer task: drains queued frames with feed+flush batching to
    /// coalesce pipelined requests into fewer TCP write syscalls.
    async fn writer_task(
        mut framed_write: FramedWrite<tokio::net::tcp::OwnedWriteHalf, FrameCodec>,
        mut write_rx: mpsc::Receiver<Frame>,
    ) {
        while let Some(frame) = write_rx.recv().await {
            if let Err(e) = framed_write.feed(frame).await {
                warn!("StreamClient writer error: {e}");
                break;
            }
            while let Ok(next) = write_rx.try_recv() {
                if let Err(e) = framed_write.feed(next).await {
                    warn!("StreamClient writer error: {e}");
                    return;
                }
            }
            if let Err(e) = framed_write.flush().await {
                warn!("StreamClient writer flush error: {e}");
                break;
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
                    let tx = inner.pending.lock().remove(&request_id);
                    if let Some(tx) = tx {
                        // Ignore send error: caller may have timed out and dropped the receiver.
                        let _ = tx.send(Ok(frame));
                    }
                }
                Some(Err(e)) => {
                    warn!("StreamClient reader error: {e}");
                    // Notify all pending callers of the error.
                    let mut pending = inner.pending.lock();
                    for (_, tx) in pending.drain() {
                        let _ = tx.send(Err(NetworkSnafu {
                            message: format!("connection read error: {e}"),
                        }
                        .build()));
                    }
                    break;
                }
                None => {
                    // Connection closed.
                    let mut pending = inner.pending.lock();
                    for (_, tx) in pending.drain() {
                        let _ = tx.send(Err(NetworkSnafu {
                            message: "connection closed",
                        }
                        .build()));
                    }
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

        // Insert into pending map BEFORE sending to avoid race with reader task.
        self.inner.pending.lock().insert(request_id, tx);

        // Send the frame to the writer task.
        if self.inner.write_tx.send(frame).await.is_err() {
            // Writer task is gone — clean up and report.
            self.inner.pending.lock().remove(&request_id);
            return Err(NetworkSnafu {
                message: "connection closed",
            }
            .build());
        }

        // Wait for response with timeout.
        match tokio::time::timeout(self.request_timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_recv_err)) => {
                // Sender was dropped (reader task died).
                Err(NetworkSnafu {
                    message: "connection closed",
                }
                .build())
            }
            Err(_timeout) => {
                // Timed out — clean up pending slot.
                self.inner.pending.lock().remove(&request_id);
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

        let msg = String::from_utf8_lossy(resp.payload.as_deref().unwrap_or_default()).to_string();
        let error_code = ErrorCode::from_u16(resp.error_code());
        Err(match error_code {
            Some(ErrorCode::UnknownStream) => UnknownStreamSnafu {
                stream_id: resp.stream_id(),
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

    fn validate_u16_str(field: &str, value: &str) -> Result<(), StorageError> {
        if value.len() > u16::MAX as usize {
            return Err(InvalidFrameSnafu {
                message: format!("{field} length {} exceeds u16::MAX", value.len()),
            }
            .build());
        }
        Ok(())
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
        Self::validate_u16_str("stream_name", name)?;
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
                ..
            } => Ok(AppendResult {
                offset: *offset,
                extent_id: *extent_id,
                epoch: *epoch,
            }),
            other => Err(InvalidFrameSnafu {
                message: format!("expected AppendAck, got {:?}", other.opcode()),
            }
            .build()),
        }
    }

    /// Read `count` messages from a stream starting at `offset`.
    ///
    /// The server resolves byte positions internally via the extent's internal index,
    /// so only the logical offset is needed.
    pub async fn read(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        count: u16,
    ) -> Result<Vec<Bytes>, StorageError> {
        self.read_with_s3_key(stream_id, extent_id, offset, count, None)
            .await
    }

    /// Read `count` messages from a stream starting at `offset`, optionally supplying
    /// an authoritative `s3_key` for stateless cold S3 reads on any live ExtentNode.
    pub async fn read_with_s3_key(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        count: u16,
        s3_key: Option<&str>,
    ) -> Result<Vec<Bytes>, StorageError> {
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

        let msg_count = match &resp.variable_header {
            VariableHeader::ReadResp { count, .. } => *count as usize,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected ReadResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };

        // Decode payload: [u32 len][bytes] repeated. Validate that every
        // advertised record is present and complete instead of silently
        // returning a truncated partial batch (Finding 24).
        let mut messages = Vec::with_capacity(msg_count);
        let mut buf: &[u8] = resp.payload.as_deref().unwrap_or_default();

        for idx in 0..msg_count {
            if buf.remaining() < 4 {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: expected {msg_count} records, truncated at record {idx} length prefix"
                    ),
                }
                .build());
            }
            let len = buf.get_u32() as usize;
            if buf.remaining() < len {
                return Err(InvalidFrameSnafu {
                    message: format!(
                        "truncated ReadResp payload: record {idx} declares {len} bytes, only {} remaining",
                        buf.remaining()
                    ),
                }
                .build());
            }
            messages.push(Bytes::copy_from_slice(&buf[..len]));
            buf.advance(len);
        }

        if buf.has_remaining() {
            return Err(InvalidFrameSnafu {
                message: format!(
                    "malformed ReadResp payload: {} unexpected trailing byte(s) after {msg_count} record(s)",
                    buf.remaining()
                ),
            }
            .build());
        }

        Ok(messages)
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

    /// Send Connect to StreamManager to register an ExtentNode node.
    pub async fn connect_extent_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
    ) -> Result<(), StorageError> {
        Self::validate_u16_str("node_id", node_id)?;
        Self::validate_u16_str("addr", addr)?;
        let req = Frame::new(
            VariableHeader::Connect {
                request_id: self.alloc_request_id(),
            },
            Some(build_connect_payload(node_id, addr, heartbeat_interval_ms)),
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
        Self::validate_u16_str("node_id", node_id)?;
        let req = Frame::new(
            VariableHeader::Heartbeat {
                request_id: self.alloc_request_id(),
            },
            Some(build_heartbeat_payload(node_id, metrics)),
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
        Self::validate_u16_str("node_id", node_id)?;
        let req = Frame::new(
            VariableHeader::Disconnect {
                request_id: self.alloc_request_id(),
            },
            Some(build_string_payload(node_id)),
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
        if !matches!(
            resp.variable_header,
            VariableHeader::DescribeStreamResp { .. }
        ) {
            return Err(InvalidFrameSnafu {
                message: format!("expected DescribeStreamResp, got {:?}", resp.opcode()),
            }
            .build());
        }
        let extents = parse_extent_info_vec(resp.payload.as_deref().unwrap_or_default())
            .ok_or_else(|| {
                InternalSnafu {
                    message: "invalid DescribeStream response payload",
                }
                .build()
            })?;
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
        if !matches!(
            resp.variable_header,
            VariableHeader::DescribeExtentResp { .. }
        ) {
            return Err(InvalidFrameSnafu {
                message: format!("expected DescribeExtentResp, got {:?}", resp.opcode()),
            }
            .build());
        }
        let extents = parse_extent_info_vec(resp.payload.as_deref().unwrap_or_default())
            .ok_or_else(|| {
                InternalSnafu {
                    message: "invalid DescribeExtent response payload",
                }
                .build()
            })?;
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
        if !matches!(resp.variable_header, VariableHeader::SeekResp { .. }) {
            return Err(InvalidFrameSnafu {
                message: format!("expected SeekResp, got {:?}", resp.opcode()),
            }
            .build());
        }
        let extents = parse_extent_info_vec(resp.payload.as_deref().unwrap_or_default())
            .ok_or_else(|| {
                InternalSnafu {
                    message: "invalid Seek response payload",
                }
                .build()
            })?;
        extents.into_iter().next().ok_or_else(|| {
            InternalSnafu {
                message: "Seek response returned empty result",
            }
            .build()
        })
    }

    // ── High-level operations ──

    /// Describe a stream by name, returning the resolved StreamId and extent info.
    pub async fn describe_stream_by_name(
        &self,
        name: &str,
        count: u32,
    ) -> Result<(StreamId, Vec<ExtentInfo>), StorageError> {
        Self::validate_u16_str("stream_name", name)?;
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
        let stream_id = match &resp.variable_header {
            VariableHeader::DescribeStreamResp { stream_id, .. } => *stream_id,
            other => {
                return Err(InvalidFrameSnafu {
                    message: format!("expected DescribeStreamResp, got {:?}", other.opcode()),
                }
                .build());
            }
        };
        let extents = parse_extent_info_vec(resp.payload.as_deref().unwrap_or_default())
            .ok_or_else(|| {
                InternalSnafu {
                    message: "invalid DescribeStream response payload",
                }
                .build()
            })?;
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
        if let Some(existing) = self.sm_client.lock().await.clone() {
            return Ok(existing);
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
        if let Some(existing) = self.en_pool.lock().await.get(addr).cloned() {
            return Ok(existing);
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
    ) -> Result<Vec<Bytes>, StorageError> {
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
                        self.evict_extent_node_client(addr).await;
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                self.evict_extent_node_client(addr).await;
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
        const MAX_ATTEMPTS: usize = 3;
        let mut last_err = None;

        for _ in 0..MAX_ATTEMPTS {
            let route = match self.routes.lock().await.get(&stream_id).cloned() {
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
                    let _ = self.refresh_route(stream_id).await;
                    last_err = Some(
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build(),
                    );
                }
                Err(StorageError::ExtentSealed { .. }) | Err(StorageError::Network { .. }) => {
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
    ) -> Result<Vec<Bytes>, StorageError> {
        if count == 0 {
            return Ok(Vec::new());
        }

        let target = count as usize;
        let mut results = Vec::with_capacity(target.min(1024));
        let mut next_offset = offset;

        while results.len() < target {
            let remaining = (target - results.len()) as u16;
            let (msgs, extent_state) = self
                .read_single_extent(stream_id, next_offset, remaining)
                .await?;
            if msgs.is_empty() {
                break;
            }
            next_offset = Offset(next_offset.0 + msgs.len() as u64);
            results.extend(msgs);
            if extent_state == ExtentState::Active {
                break;
            }
        }

        Ok(results)
    }

    /// Read records from the single extent owning `offset` via `seek` + pooled/hedged EN read.
    async fn read_single_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
        count: u16,
    ) -> Result<(Vec<Bytes>, ExtentState), StorageError> {
        let sm = self.get_sm_client().await?;
        let extent_info = sm.seek(stream_id, offset).await?;
        let extent_id = ExtentId(extent_info.extent_id);
        let state = extent_info.state;
        let cold_s3_key = if state == ExtentState::Flushed {
            extent_info.s3_key.as_deref()
        } else {
            None
        };
        let live_addrs: Vec<String> = extent_info
            .replicas
            .iter()
            .filter(|r| r.is_alive)
            .map(|r| r.node_addr.clone())
            .collect();

        if live_addrs.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no live replica available to read stream {stream_id} extent {}",
                    extent_info.extent_id
                ),
            }
            .build());
        }

        // Fast hedged path across the first two live replicas when enabled.
        if live_addrs.len() >= 2 && !self.hedge_delay.is_zero() {
            let addr0 = live_addrs[0].clone();
            let addr1 = live_addrs[1].clone();
            let f0 = self.read_from_en_with_reconnect(
                &addr0,
                stream_id,
                extent_id,
                offset,
                count,
                cold_s3_key,
            );
            tokio::pin!(f0);

            tokio::select! {
                res0 = &mut f0 => {
                    if let Ok(msgs) = res0 {
                        return Ok((msgs, state));
                    }
                }
                _ = tokio::time::sleep(self.hedge_delay) => {
                    // First replica exceeded hedge_delay — issue hedged read to second replica.
                    let f1 = self.read_from_en_with_reconnect(
                        &addr1,
                        stream_id,
                        extent_id,
                        offset,
                        count,
                        cold_s3_key,
                    );
                    tokio::pin!(f1);
                    tokio::select! {
                        res0 = &mut f0 => {
                            if let Ok(msgs) = res0 {
                                return Ok((msgs, state));
                            }
                            if let Ok(msgs) = f1.await {
                                return Ok((msgs, state));
                            }
                        }
                        res1 = &mut f1 => {
                            if let Ok(msgs) = res1 {
                                return Ok((msgs, state));
                            }
                            if let Ok(msgs) = f0.await {
                                return Ok((msgs, state));
                            }
                        }
                    }
                }
            }

            // Fall through to any remaining replicas (index >= 1).
            let mut last_err = None;
            for addr in &live_addrs[1..] {
                match self
                    .read_from_en_with_reconnect(
                        addr,
                        stream_id,
                        extent_id,
                        offset,
                        count,
                        cold_s3_key,
                    )
                    .await
                {
                    Ok(msgs) => return Ok((msgs, state)),
                    Err(e) => last_err = Some(e),
                }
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
        let mut last_err = None;
        for addr in &live_addrs {
            match self
                .read_from_en_with_reconnect(addr, stream_id, extent_id, offset, count, cold_s3_key)
                .await
            {
                Ok(msgs) => return Ok((msgs, state)),
                Err(e) => last_err = Some(e),
            }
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

    #[test]
    fn validate_u16_str_rejects_oversized_strings() {
        let huge = "a".repeat((u16::MAX as usize) + 1);
        let err = StreamClient::validate_u16_str("stream_name", &huge).unwrap_err();
        assert!(matches!(err, StorageError::InvalidFrame { .. }));
    }
}
