use bytes::{BufMut, BytesMut};
use common::types::{ErrorCode, ExtentId, Offset};
use rpc::frame::{Frame, VariableHeader};

use super::ExtentNodeStore;
use crate::extent::ENTRY_HEADER_SIZE;
use crate::stream::PrimaryTimestampLookup;

/// Cap `ReadResp` bulk payload to 32 MiB (safely below `MAX_FRAME_BODY_LEN = 64 MiB`)
/// while always emitting at least 1 entry so large multi-entry reads never
/// exceed the wire limit and drop the client TCP connection (#9).
const MAX_READ_RESP_PAYLOAD_BYTES: usize = 32 * 1024 * 1024;

impl ExtentNodeStore {
    #[fastrace::trace(name = "en.read")]
    pub(crate) async fn handle_read(&self, frame: Frame) -> Frame {
        let (stream_id, extent_id, offset, max_entries, max_offset, req_max_bytes, explicit_s3_key) =
            match &frame.variable_header {
                VariableHeader::Read {
                    stream_id,
                    extent_id,
                    offset,
                    max_entries,
                    max_offset,
                    max_bytes,
                    s3_key,
                    ..
                } => (
                    *stream_id,
                    *extent_id,
                    *offset,
                    *max_entries,
                    *max_offset,
                    *max_bytes,
                    s3_key.clone(),
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid Read frame",
                        ExtentId(0),
                    );
                }
            };
        let effective_max_bytes = if req_max_bytes > 0 {
            (req_max_bytes as usize).min(MAX_READ_RESP_PAYLOAD_BYTES)
        } else {
            MAX_READ_RESP_PAYLOAD_BYTES
        };

        // Fast path: zero-copy arena wire slice (drop papaya pin guard before any .await).
        let (
            stream_found,
            high_watermark,
            extent_sealed,
            is_active_primary,
            in_memory_result,
            evicted_meta,
        ) = {
            let guard = self.streams.pin();
            match guard.get(&stream_id) {
                Some(stream) => {
                    // Take a consistent snapshot of `(cur_epoch, ReplicaInfo, HWM, target Extent)`
                    // under the thread-sharded `role_transition.read()` lock so a concurrent
                    // `RegisterExtent` / `Seal` epoch transition can never leave `cur_epoch` and
                    // `extent` out of sync and bypass RF >= 2 active-Primary quorum clamping
                    // (`CARBON-001`). Drop `_transition` and `StreamInner` before scanning the arena.
                    let (
                        hwm,
                        extent,
                        mut evicted,
                        ext_sealed,
                        active_primary_now,
                        active_primary_quorum_end,
                    ) = {
                        let _transition = self.role_transition.read();
                        let cur_epoch = stream.epoch();
                        let cur_primary_standalone = {
                            let replicas = self.replicas.pin();
                            replicas
                                .get(&stream_id)
                                .filter(|ri| ri.is_primary_at(cur_epoch))
                                .map(|ri| ri.is_standalone())
                        };

                        // Single short StreamInner read lock: snapshot HWM inputs and
                        // Arc-clone the target Extent handle, then release immediately
                        // before lock-free index lookup and arena header scan.
                        let need_epoch_start = cur_primary_standalone == Some(false);
                        let (local_max, cur_epoch_start, extent, evicted) =
                            stream.snapshot_for_read(extent_id, cur_epoch, need_epoch_start);

                        let hwm = match cur_primary_standalone {
                            Some(standalone) => stream.quorum_committed_offset_from_snapshot(
                                cur_epoch,
                                standalone,
                                local_max,
                                cur_epoch_start,
                            ),
                            None => Offset(local_max),
                        };

                        let ext_quorum_sealed =
                            extent.as_ref().is_none_or(|e| e.is_quorum_sealed());
                        let ext_sealed = extent.as_ref().is_none_or(|e| e.is_immutable());
                        let is_cur_epoch_primary_extent = cur_primary_standalone.is_some()
                            && extent.as_ref().is_some_and(|e| e.epoch == cur_epoch);
                        let is_cur_epoch_active_primary =
                            !ext_sealed && is_cur_epoch_primary_extent;
                        let active_primary_now =
                            is_cur_epoch_active_primary && !stream.is_epoch_sealed(cur_epoch);

                        // Bound Primary reads on RF >= 2 streams by quorum_committed_offset
                        // while the extent is active OR autonomously sealed without yet
                        // reaching write quorum (`!is_quorum_sealed()`), so readers never
                        // observe un-quorumed local appends (`CARBON-001`).
                        let active_primary_quorum_end = if is_cur_epoch_primary_extent
                            && (!ext_sealed || !ext_quorum_sealed)
                            && cur_primary_standalone == Some(false)
                        {
                            Some(hwm.0)
                        } else {
                            None
                        };

                        (
                            hwm,
                            extent,
                            evicted,
                            ext_sealed,
                            active_primary_now,
                            active_primary_quorum_end,
                        )
                    };

                    let mut res = if max_entries == 0 {
                        Ok((offset, 0, 0, bytes::Bytes::new()))
                    } else if let Some(quorum_end) = active_primary_quorum_end
                        && offset.0 >= quorum_end
                    {
                        Ok((offset, 0, 0, bytes::Bytes::new()))
                    } else if let Some(ref ext) = extent {
                        let clamped_max = match active_primary_quorum_end {
                            Some(quorum_end) if max_offset == 0 => quorum_end,
                            Some(quorum_end) => max_offset.min(quorum_end),
                            None => max_offset,
                        };
                        ext.read_wire_slice_from_offset(
                            stream_id,
                            offset,
                            max_entries,
                            clamped_max,
                            effective_max_bytes,
                        )
                    } else {
                        Err(common::errors::InternalSnafu {
                            message: format!(
                                "stream {}: extent {} not found",
                                stream_id, extent_id
                            ),
                        }
                        .build())
                    };
                    // CARBON-002: On an Active extent whose Secondary is quarantined at
                    // that epoch, reading at/beyond the frozen local frontier must error
                    // instead of returning a false empty EOF `Ok(vec![])`.
                    if max_entries > 0
                        && matches!(res, Ok((_, 0, _, _)))
                        && let Some(ref ext) = extent
                        && !ext_sealed
                        && offset.0 >= ext.start_offset.0
                        && (max_offset == 0 || offset.0 < max_offset)
                        && self.forwarding_quarantined(stream_id, ext.epoch)
                    {
                        res = Err(common::errors::InternalSnafu {
                            message: format!(
                                "stream {stream_id}: extent {extent_id} replica is quarantined at epoch {}",
                                ext.epoch
                            ),
                        }
                        .build());
                    }
                    if res.is_ok() {
                        evicted = None;
                    } else if evicted.is_none() {
                        evicted = stream.evicted_extent_meta(extent_id);
                    }
                    (
                        true,
                        hwm,
                        ext_sealed,
                        active_primary_now,
                        Some(res),
                        evicted,
                    )
                }
                None => (false, Offset(max_offset), true, false, None, None),
            }
        };

        // Hot zero-copy memory hit: transmit arena slice directly via `writev`.
        if let Some(Ok((base_offset, emitted_count, payload_bytes, wire_slice))) = in_memory_result
        {
            self.metrics
                .reads_memory_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.metrics
                .read_bytes_total
                .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);
            return Frame::new(
                VariableHeader::ReadResp {
                    request_id: frame.request_id(),
                    stream_id,
                    base_offset,
                    entry_count: emitted_count,
                    high_watermark,
                    extent_sealed,
                    is_active_primary,
                },
                if wire_slice.is_empty() {
                    None
                } else {
                    Some(wire_slice)
                },
            );
        }

        // Cold S3 fallback path.
        let s3_records = if let Some(ref key) = explicit_s3_key
            && let Some(s3_client) = self.s3_client.get()
        {
            let expected_prefix = format!("{}/data/{}/", s3_client.namespace(), stream_id.0);
            if !key.starts_with(&expected_prefix) || key.contains("..") || key.contains('\0') {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidOffset,
                    &format!(
                        "invalid s3_key for stream {}: must start with '{}'",
                        stream_id, expected_prefix
                    ),
                    extent_id,
                );
            }
            self.s3_read_cache
                .read_extent_by_key_bounded(
                    s3_client.as_ref(),
                    key,
                    stream_id,
                    extent_id,
                    offset.0,
                    max_entries,
                    max_offset,
                    effective_max_bytes,
                )
                .await
        } else if let Some(meta) = evicted_meta
            && let Some(s3_client) = self.s3_client.get()
        {
            self.s3_read_cache
                .read_extent_bounded(
                    s3_client.as_ref(),
                    s3_client.namespace(),
                    stream_id,
                    meta,
                    offset.0,
                    max_entries,
                    max_offset,
                    effective_max_bytes,
                )
                .await
        } else if !stream_found {
            return Frame::error_from_request(
                &frame,
                ErrorCode::UnknownStream,
                &format!("stream {} not found", stream_id),
                ExtentId(0),
            );
        } else {
            match in_memory_result {
                Some(Err(in_mem_err)) => Err(in_mem_err),
                _ => unreachable!(),
            }
        };

        match s3_records {
            Ok(records) => {
                let mut emit_count = 0usize;
                let mut total_size = 0usize;
                for rec in &records {
                    let rec_bytes = ENTRY_HEADER_SIZE + rec.payload.len();
                    if emit_count > 0 && total_size + rec_bytes > effective_max_bytes {
                        break;
                    }
                    total_size += rec_bytes;
                    emit_count += 1;
                }
                let emitted = &records[..emit_count];
                let payload_bytes: u64 = emitted.iter().map(|r| r.payload.len() as u64).sum();
                self.metrics
                    .reads_s3_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.metrics
                    .read_bytes_total
                    .fetch_add(payload_bytes, std::sync::atomic::Ordering::Relaxed);

                let resp_base_offset = emitted.first().map_or(offset, |r| r.offset);
                let mut payload = BytesMut::with_capacity(total_size);
                for rec in emitted {
                    payload.put_u32(rec.payload.len() as u32);
                    payload.put_u64(rec.timestamp_ms);
                    payload.put_u32(rec.offset_span);
                    payload.extend_from_slice(&rec.payload);
                }
                Frame::new(
                    VariableHeader::ReadResp {
                        request_id: frame.request_id(),
                        stream_id,
                        base_offset: resp_base_offset,
                        entry_count: emitted.len() as u32,
                        high_watermark,
                        extent_sealed: true,
                        is_active_primary: false,
                    },
                    if payload.is_empty() {
                        None
                    } else {
                        Some(payload.freeze())
                    },
                )
            }
            Err(e) => Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
                &e.to_string(),
                ExtentId(0),
            ),
        }
    }

    pub(crate) fn handle_query_offset(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, require_active_primary) = match &frame.variable_header {
            VariableHeader::QueryOffset {
                request_id,
                stream_id,
                require_active_primary,
            } => (*request_id, *stream_id, *require_active_primary),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid QueryOffset frame",
                    ExtentId(0),
                );
            }
        };
        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::UnknownStream,
                    &format!("stream {} not found", stream_id),
                    ExtentId(0),
                );
            }
        };

        let cur_epoch = stream.epoch();
        if require_active_primary {
            // KBC-002: Reject stale/demoted Secondary or sealed Primary routes with NotPrimary
            // so ClusterClient::query_primary_offset refreshes via StreamManager immediately.
            let Some(replica) = self.primary_replica_at(stream_id, cur_epoch) else {
                return Frame::query_offset_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::NotPrimary,
                    "this extent node is not the active stream primary",
                );
            };
            if stream.is_epoch_sealed(cur_epoch) || stream.mutable_extent_id().is_none() {
                return Frame::query_offset_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::NotPrimary,
                    "stream epoch is sealed on this extent node",
                );
            }
            let offset = stream.quorum_committed_offset(cur_epoch, replica.is_standalone());
            return Frame::new(
                VariableHeader::QueryOffsetResp {
                    request_id,
                    stream_id,
                    offset,
                },
                None,
            );
        }

        let offset = match self.primary_replica_at(stream_id, cur_epoch) {
            Some(replica) => stream.quorum_committed_offset(cur_epoch, replica.is_standalone()),
            None => stream.max_offset(),
        };

        Frame::new(
            VariableHeader::QueryOffsetResp {
                request_id,
                stream_id,
                offset,
            },
            None,
        )
    }

    /// Handle `LookupTimestamp` (0x0C):
    /// - Stream-scoped (`extent_id == None`): 1-RTT Primary fast path across quorum-committed
    ///   RAM extents (with `need_sm_fallback = true` when historical evicted extents may match).
    /// - Extent-scoped (`extent_id == Some(eid)`): binary search in RAM or stateless S3 cold
    ///   lookup via `s3_key` (1 header+index range read + at most 1 chunk range read).
    #[fastrace::trace(name = "en.lookup_timestamp")]
    pub(crate) async fn handle_lookup_timestamp(&self, frame: Frame) -> Frame {
        let (
            request_id,
            stream_id,
            timestamp_ms,
            extent_id,
            min_offset,
            max_offset,
            explicit_s3_key,
        ) = match &frame.variable_header {
            VariableHeader::LookupTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
                extent_id,
                min_offset,
                max_offset,
                s3_key,
            } => (
                *request_id,
                *stream_id,
                *timestamp_ms,
                *extent_id,
                *min_offset,
                *max_offset,
                s3_key.clone(),
            ),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid LookupTimestamp frame",
                    ExtentId(0),
                );
            }
        };

        // ── Mode 1: Stream-level Primary fast path (`extent_id == None`) ──
        let Some(eid) = extent_id else {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&stream_id) else {
                return Frame::lookup_timestamp_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {} not found", stream_id),
                );
            };
            let epoch = stream.epoch();
            let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
                return Frame::lookup_timestamp_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::NotPrimary,
                    "this extent node is not the stream primary",
                );
            };
            if stream.is_epoch_sealed(epoch) {
                return Frame::lookup_timestamp_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::NotPrimary,
                    "stream epoch is sealed on this node",
                );
            }
            return match stream.lookup_timestamp_primary(
                epoch,
                replica.is_standalone(),
                min_offset,
                timestamp_ms,
            ) {
                PrimaryTimestampLookup::Resolved {
                    offset,
                    matched_timestamp_ms,
                } => Frame::new(
                    VariableHeader::LookupTimestampResp {
                        request_id,
                        stream_id,
                        offset,
                        matched_timestamp_ms,
                        need_sm_fallback: false,
                    },
                    None,
                ),
                PrimaryTimestampLookup::NeedSmFallback => Frame::new(
                    VariableHeader::LookupTimestampResp {
                        request_id,
                        stream_id,
                        offset: Offset(0),
                        matched_timestamp_ms: None,
                        need_sm_fallback: true,
                    },
                    None,
                ),
            };
        };

        // ── Mode 2: Extent-scoped hot RAM or cold S3 lookup ──
        let (stream_found, in_mem_res, evicted_meta, fallback_end) = {
            let guard = self.streams.pin();
            match guard.get(&stream_id) {
                Some(stream) => {
                    let mut res =
                        stream.lookup_timestamp_extent(eid, min_offset, max_offset, timestamp_ms);
                    if matches!(res, Ok(None))
                        && let Some((ext_epoch, is_sealed)) =
                            stream.with_extent(eid, |e| (e.epoch, e.is_immutable()))
                        && !is_sealed
                        && self.forwarding_quarantined(stream_id, ext_epoch)
                    {
                        res = Err(common::errors::InternalSnafu {
                            message: format!(
                                "stream {stream_id}: extent {eid} replica is quarantined at epoch {ext_epoch}"
                            ),
                        }
                        .build());
                    }
                    let evicted = if res.is_err() {
                        stream.evicted_extent_meta(eid)
                    } else {
                        None
                    };
                    let end = stream
                        .with_extent(eid, |e| e.readable_end_offset().0)
                        .unwrap_or(max_offset);
                    (true, Some(res), evicted, end)
                }
                None => (false, None, None, max_offset),
            }
        };

        let resolved = match in_mem_res {
            Some(Ok(Some((offset, timestamp_ms)))) => {
                Ok(crate::s3_reader::S3TimestampLookup::Found {
                    offset,
                    timestamp_ms,
                })
            }
            Some(Ok(None)) => Ok(crate::s3_reader::S3TimestampLookup::NotFound {
                end_offset: Offset(if max_offset > 0 {
                    max_offset
                } else {
                    fallback_end
                }),
            }),
            other => {
                if let Some(ref key) = explicit_s3_key
                    && let Some(s3_client) = self.s3_client.get()
                {
                    let expected_prefix =
                        format!("{}/data/{}/", s3_client.namespace(), stream_id.0);
                    if !key.starts_with(&expected_prefix)
                        || key.contains("..")
                        || key.contains('\0')
                    {
                        return Frame::lookup_timestamp_resp_error(
                            request_id,
                            stream_id,
                            ErrorCode::InvalidOffset,
                            &format!(
                                "invalid s3_key for stream {}: must start with '{}'",
                                stream_id, expected_prefix
                            ),
                        );
                    }
                    self.s3_read_cache
                        .lookup_timestamp_by_key(
                            s3_client.as_ref(),
                            key,
                            stream_id,
                            eid,
                            min_offset,
                            max_offset,
                            timestamp_ms,
                        )
                        .await
                } else if let Some(meta) = evicted_meta
                    && let Some(s3_client) = self.s3_client.get()
                {
                    self.s3_read_cache
                        .lookup_timestamp_extent(
                            s3_client.as_ref(),
                            s3_client.namespace(),
                            stream_id,
                            meta,
                            min_offset,
                            max_offset,
                            timestamp_ms,
                        )
                        .await
                } else if !stream_found {
                    return Frame::lookup_timestamp_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::UnknownStream,
                        &format!("stream {} not found", stream_id),
                    );
                } else {
                    match other {
                        Some(Err(e)) => Err(e),
                        _ => unreachable!(),
                    }
                }
            }
        };

        match resolved {
            Ok(crate::s3_reader::S3TimestampLookup::Found {
                offset,
                timestamp_ms,
            }) => Frame::new(
                VariableHeader::LookupTimestampResp {
                    request_id,
                    stream_id,
                    offset,
                    matched_timestamp_ms: Some(timestamp_ms),
                    need_sm_fallback: false,
                },
                None,
            ),
            Ok(crate::s3_reader::S3TimestampLookup::NotFound { end_offset }) => Frame::new(
                VariableHeader::LookupTimestampResp {
                    request_id,
                    stream_id,
                    offset: end_offset,
                    matched_timestamp_ms: None,
                    need_sm_fallback: false,
                },
                None,
            ),
            Err(e) => Frame::lookup_timestamp_resp_error(
                request_id,
                stream_id,
                ErrorCode::InternalError,
                &e.to_string(),
            ),
        }
    }
}
