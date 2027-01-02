use bytes::{BufMut, Bytes, BytesMut};
use common::errors::{InvalidFrameSnafu, PayloadTooLargeSnafu, StorageError};
use common::types::{
    ENTRY_HEADER_SIZE, EntrySequence, Epoch, ExtentId, ExtentPolicy, Offset, StorageClass,
    StreamId, StreamRecord, TimestampLookupResult, TimestampType,
};
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::oneshot;

use std::time::Duration;

use super::{SmRpcError, StreamClient};
use crate::{
    AppendBatchResult, AppendEntryInput, AppendResult, LookupTimestampOutcome,
    LookupTimestampRequest, ReadBounds,
};

/// Parameters for a classified `CreateStream` RPC with optional managed WAL writer token.
#[derive(Clone, Copy)]
pub(crate) struct CreateStreamSpec<'a> {
    pub(crate) name: &'a str,
    pub(crate) replication_factor: u8,
    pub(crate) storage_class: StorageClass,
    pub(crate) timestamp_type: TimestampType,
    pub(crate) policy: ExtentPolicy,
    pub(crate) writer_token: u64,
    pub(crate) topic_token: Option<common::topic_fence::TopicCreateToken>,
}

struct PackedAppendBatch {
    stream_id: StreamId,
    epoch: Epoch,
    entry_count: u32,
    sequences: Vec<EntrySequence>,
    packed_payload: Bytes,
    writer_token: u64,
    on_enqueued: Option<oneshot::Sender<()>>,
}

fn check_append_size(framed: usize, sequence_slots: usize) -> Result<(), StorageError> {
    let limit = common::types::max_framed_append_bytes(sequence_slots);
    if framed > limit {
        return Err(PayloadTooLargeSnafu {
            message: format!("framed append size {framed} exceeds RPC limit {limit}"),
        }
        .build());
    }
    Ok(())
}

impl StreamClient {
    /// Create a new stream on the StreamManager with an explicit [`TimestampType`]
    /// (`LogAppendTime` or Kafka-style `CreateTime`).
    ///
    /// Stream creation is declarative: StreamManager persists the desired stream
    /// specification and returns `StreamId` immediately while reconciling replica
    /// placement and ExtentNode registration asynchronously. Use
    /// [`Self::wait_stream_ready`] when a caller needs an active `(ExtentId, Epoch, primary_addr)`.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        self.create_stream_with_writer_token(
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            0,
        )
        .await
    }

    pub async fn create_stream_with_writer_token(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        writer_token: u64,
    ) -> Result<StreamId, StorageError> {
        let spec = CreateStreamSpec {
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            writer_token,
            topic_token: None,
        };
        self.create_stream_with_writer_token_classified(spec, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn create_stream_with_writer_token_classified(
        &self,
        spec: CreateStreamSpec<'_>,
        timeout: Duration,
    ) -> Result<StreamId, SmRpcError> {
        let req = Frame::new(
            VariableHeader::CreateStream {
                request_id: self.alloc_request_id(),
                stream_name: Bytes::from(spec.name.to_owned()),
                replication_factor: spec.replication_factor,
                storage_class: spec.storage_class,
                timestamp_type: spec.timestamp_type,
                policy: spec.policy,
            },
            None,
        )
        .with_writer_token(spec.writer_token)
        .with_topic_token(spec.topic_token);
        let resp = self.send_frame_classified(req, timeout).await?;

        match &resp.variable_header {
            VariableHeader::CreateStreamResp { stream_id, .. } => Ok(*stream_id),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected CreateStreamResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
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
        self.send_entry(
            stream_id,
            epoch,
            AppendEntryInput {
                payload,
                offset_span,
                timestamp_ms,
                sequence: None,
            },
            0,
            None,
        )
        .await
    }

    async fn send_entry(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entry: AppendEntryInput,
        writer_token: u64,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendResult, StorageError> {
        let AppendEntryInput {
            payload,
            offset_span,
            timestamp_ms,
            sequence,
        } = entry;
        check_append_size(payload.len().saturating_add(ENTRY_HEADER_SIZE), 0)?;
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
                sequence: sequence.unwrap_or(EntrySequence::NONE),
            },
            Some(payload),
        )
        .with_writer_token(writer_token);
        let resp = self.send_append(req, on_enqueued).await?;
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
    /// universally framed `AppendBatch` RPC. The complete request must fit one extent.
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
        let total_bytes = payloads.iter().fold(0usize, |n, p| {
            n.saturating_add(ENTRY_HEADER_SIZE).saturating_add(p.len())
        });
        check_append_size(total_bytes, 0)?;
        let mut packed = BytesMut::with_capacity(total_bytes);
        for p in payloads {
            packed.put_u32(p.len() as u32);
            packed.put_u64(0); // 0: Primary stamps LogAppendTime (use append_entries for CreateTime)
            packed.put_u32(1); // offset_span = 1
            packed.extend_from_slice(p);
        }
        let batch = PackedAppendBatch {
            stream_id,
            epoch,
            entry_count: payloads.len() as u32,
            sequences: Vec::new(),
            packed_payload: packed.freeze(),
            writer_token: 0,
            on_enqueued: None,
        };
        self.send_packed_append_batch(batch).await
    }

    /// Append a batch of variable-stride entries (with optional `CreateTime` timestamps and
    /// idempotent producer sequences). One entry uses `Append` directly. Explicit
    /// multi-entry requests must fit one fresh extent and never split.
    /// If provided, `on_enqueued` is notified immediately after the
    /// request frame is pushed onto the FIFO TCP writer channel (before awaiting ACK).
    pub async fn append_entries(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entries: &[AppendEntryInput],
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        self.append_entries_with_writer_token(stream_id, epoch, entries, 0, on_enqueued)
            .await
    }

    pub async fn append_entries_with_writer_token(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        entries: &[AppendEntryInput],
        writer_token: u64,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        if let [entry] = entries {
            let ack = self
                .send_entry(stream_id, epoch, entry.clone(), writer_token, on_enqueued)
                .await?;
            return Ok(AppendBatchResult {
                base_offset: ack.offset,
                entry_count: 1,
                offset_span: ack.offset_span,
                timestamp_ms: ack.timestamp_ms,
                extent_id: ack.extent_id,
                epoch: ack.epoch,
                trim_offset: ack.trim_offset,
            });
        }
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
        check_append_size(total_bytes, if any_seq { entries.len() } else { 0 })?;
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
        let batch = PackedAppendBatch {
            stream_id,
            epoch,
            entry_count,
            sequences,
            packed_payload: packed.freeze(),
            writer_token,
            on_enqueued,
        };
        self.send_packed_append_batch(batch).await
    }

    /// Release the Produce ordering gate after FIFO enqueue, never after quorum.
    async fn send_append(
        &self,
        req: Frame,
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<Frame, StorageError> {
        let deadline = std::time::Instant::now() + self.request_timeout;
        let (request_id, rx) = self.enqueue_request(req, self.request_timeout).await?;
        if let Some(gate) = on_enqueued {
            let _ = gate.send(());
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let resp = self
            .await_enqueued_response(request_id, rx, remaining)
            .await?;
        Self::check_error(&resp)?;
        Ok(resp)
    }

    async fn send_packed_append_batch(
        &self,
        batch: PackedAppendBatch,
    ) -> Result<AppendBatchResult, StorageError> {
        let req = Frame::new(
            VariableHeader::AppendBatch {
                request_id: self.alloc_request_id(),
                stream_id: batch.stream_id,
                epoch: batch.epoch,
                entry_count: batch.entry_count,
                sequences: batch.sequences,
            },
            Some(batch.packed_payload),
        )
        .with_writer_token(batch.writer_token);
        let resp = self.send_append(req, batch.on_enqueued).await?;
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
        let bounds = ReadBounds {
            offset,
            max_entries: max_entries as u32,
            max_offset: 0,
            max_bytes: 0,
            s3_key: None,
        };
        self.read_bounded(stream_id, extent_id, bounds).await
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
        let bounds = ReadBounds {
            offset,
            max_entries: max_entries as u32,
            max_offset: 0,
            max_bytes: 0,
            s3_key,
        };
        self.read_bounded(stream_id, extent_id, bounds).await
    }

    /// Read up to `bounds.max_entries` entries bounded by optional `max_offset`
    /// (exclusive; `0` = unbounded) and `max_bytes` (`0` = server default 32 MiB cap),
    /// floor-aligned to the containing entry.
    pub async fn read_bounded(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        bounds: ReadBounds<'_>,
    ) -> Result<Vec<StreamRecord>, StorageError> {
        let (records, _, _) = self
            .read_bounded_with_hwm(stream_id, extent_id, bounds)
            .await?;
        Ok(records)
    }

    /// Read up to `bounds.max_entries` entries and return `(records, high_watermark, is_active_primary)` from `ReadResp`.
    pub async fn read_bounded_with_hwm(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        bounds: ReadBounds<'_>,
    ) -> Result<(Vec<StreamRecord>, Offset, bool), StorageError> {
        let req = Frame::new(
            VariableHeader::Read {
                request_id: self.alloc_request_id(),
                stream_id,
                extent_id,
                offset: bounds.offset,
                max_entries: bounds.max_entries,
                max_offset: bounds.max_offset,
                max_bytes: bounds.max_bytes,
                s3_key: bounds.s3_key.map(str::to_string),
            },
            None,
        );
        let resp = self.send_frame(req, self.request_timeout).await?;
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

    /// Lookup the smallest offset whose record timestamp >= `req.timestamp_ms` on an ExtentNode.
    ///
    /// - When `req.extent_id` is `None`: stream-scoped Primary fast path.
    /// - When `req.extent_id` is `Some`: extent-scoped hot RAM or stateless S3 cold lookup.
    pub async fn lookup_timestamp(
        &self,
        stream_id: StreamId,
        req: LookupTimestampRequest<'_>,
    ) -> Result<LookupTimestampOutcome, StorageError> {
        let frame = Frame::new(
            VariableHeader::LookupTimestamp {
                request_id: self.alloc_request_id(),
                stream_id,
                timestamp_ms: req.timestamp_ms,
                extent_id: req.extent_id,
                min_offset: req.min_offset,
                max_offset: req.max_offset,
                s3_key: req.s3_key.map(str::to_string),
            },
            None,
        );
        let resp = self.send_frame(frame, self.request_timeout).await?;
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
        self.query_offset_classified(stream_id, false, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    /// Query the quorum-committed High Watermark from an ExtentNode, failing with
    /// `StorageError::NotPrimary` if the target node is not the current unsealed Primary (`KBC-002`).
    pub async fn query_primary_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        self.query_offset_classified(stream_id, true, self.request_timeout)
            .await
            .map_err(SmRpcError::into_storage_error)
    }

    pub(crate) async fn query_offset_classified(
        &self,
        stream_id: StreamId,
        require_active_primary: bool,
        timeout: Duration,
    ) -> Result<Offset, SmRpcError> {
        let req = Frame::new(
            VariableHeader::QueryOffset {
                request_id: self.alloc_request_id(),
                stream_id,
                require_active_primary,
            },
            None,
        );
        let resp = self.send_frame_classified(req, timeout).await?;
        match &resp.variable_header {
            VariableHeader::QueryOffsetResp { offset, .. } => Ok(*offset),
            other => Err(SmRpcError::ServerOrProtocol(
                InvalidFrameSnafu {
                    message: format!("expected QueryOffsetResp, got {:?}", other.opcode()),
                }
                .build(),
            )),
        }
    }
}
