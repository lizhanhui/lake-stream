use std::sync::atomic::Ordering;

use bytes::{BufMut, Bytes, BytesMut};
use common::types::{ErrorCode, ExtentId, StorageClass};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::ExtentNodeStore;
use crate::s3_flusher::FlushRequest;

impl ExtentNodeStore {
    /// Handle REPORT_EXTENTS: SM queries this EN for all extents it holds for a stream.
    /// Used during crash recovery so SM can discover extents it doesn't know about.
    pub(crate) fn handle_report_extents(&self, frame: Frame) -> Frame {
        let (stream_id, epoch) = match &frame.variable_header {
            VariableHeader::ReportExtents {
                stream_id, epoch, ..
            } => (*stream_id, *epoch),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid ReportExtents frame",
                    ExtentId(0),
                );
            }
        };

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                // Stream not found — return empty response.
                return Frame::new(
                    VariableHeader::ReportExtentsResp {
                        request_id: frame.request_id(),
                        stream_id,
                        epoch,
                    },
                    Some(Bytes::from(0u32.to_be_bytes().to_vec())), // num_extents = 0
                );
            }
        };

        let report = stream.report_extents(epoch);
        // Encode payload: [num_extents:u32] per extent: [extent_id:u32][start_offset:u64][end_offset:u64][state:u8]
        let mut buf = BytesMut::with_capacity(4 + report.len() * (4 + 8 + 8 + 1));
        buf.put_u32(report.len() as u32);
        for (eid, start, end, state) in &report {
            buf.put_u32(eid.0);
            buf.put_u64(start.0);
            buf.put_u64(*end);
            buf.put_u8(state.as_u8());
        }

        Frame::new(
            VariableHeader::ReportExtentsResp {
                request_id: frame.request_id(),
                stream_id,
                epoch: stream.epoch(),
            },
            Some(buf.freeze()),
        )
    }

    pub(crate) async fn handle_seal(&self, frame: Frame) -> Frame {
        // Parse SealExtentNodePrepare fields.
        let (request_id, stream_id, epoch, extent_id_from, req_start_offset) =
            match &frame.variable_header {
                VariableHeader::SealExtentNodePrepare {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id_from,
                    start_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *epoch,
                    *extent_id_from,
                    *start_offset,
                ),
                _ => {
                    return Frame::seal_extent_node_resp_error(
                        frame.request_id(),
                        frame.stream_id(),
                        ErrorCode::InternalError,
                        "invalid SealExtentNodePrepare frame",
                    );
                }
            };

        // Fence `epoch` immediately BEFORE draining in-flight writers so no new
        // append or concurrent `seal_and_create` can enter or allocate a new
        // extent in `epoch` while we drain.
        {
            let guard = self.streams.pin();
            match guard.get(&stream_id) {
                Some(stream) => stream.mark_epoch_sealed(epoch),
                None => {
                    // Stream not found. The SM is sealing a secondary that never received
                    // any Forward frames — respond with start_offset to indicate zero
                    // committed records for quorum.
                    info!(
                        "seal for absent stream {} epoch {}: responding with start_offset={req_start_offset}",
                        stream_id, epoch
                    );
                    return Frame::new(
                        VariableHeader::SealExtentNodeResp {
                            request_id,
                            stream_id,
                            epoch,
                            extent_id: extent_id_from,
                            start_offset: req_start_offset,
                            end_offset: req_start_offset,
                        },
                        None,
                    );
                }
            }
        }

        // Drain any already-active stream-level writers asynchronously without
        // blocking a Tokio worker thread (papaya pin guard dropped across .await).
        loop {
            let inflight = {
                let guard = self.streams.pin();
                match guard.get(&stream_id) {
                    Some(stream) => stream.in_flight().load(Ordering::Acquire),
                    None => 0,
                }
            };
            if inflight == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }

        let _transition = self.role_transition.write().unwrap();
        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                return Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id: extent_id_from,
                        start_offset: req_start_offset,
                        end_offset: req_start_offset,
                    },
                    None,
                );
            }
        };

        // Find the LAST MUTABLE extent for (stream_id, epoch).
        // Only seal extents at the requested epoch — newer epochs are untouched.
        let active_id = match stream.active_extent_at_epoch(epoch) {
            Some(id) => id,
            None => {
                // No active extent — all extents already sealed.
                // Return idempotent response with the actual sealed extent's offsets.
                let (extent_id, start_offset, end_offset) = stream
                    .last_sealed_extent_at_epoch(epoch)
                    .unwrap_or((extent_id_from, req_start_offset, req_start_offset));
                let _ = stream;
                let payload =
                    self.build_seal_predecessor_payload(stream_id, extent_id_from, extent_id);
                return Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id,
                        start_offset,
                        end_offset,
                    },
                    payload,
                );
            }
        };

        match stream.seal(active_id, None) {
            Some((start_offset, end_offset)) => {
                let sealed_extent_id = active_id;
                // Defer S3 flush until Phase 2 (`SealExtentNodeCommit`) delivers SM's
                // authoritative committed `end_offset` so local uncommitted records
                // beyond quorum are never flushed to S3 under a mismatched key.
                if stream.storage_class() == StorageClass::S3
                    && self.primary_replica_at(stream_id, epoch).is_some()
                {
                    stream.with_extent(sealed_extent_id, |ext| ext.mark_seal_flush_pending());
                }
                drop(guard);
                drop(_transition);

                info!(
                    "sealed extent {} for stream {}, start_offset={start_offset}, end_offset={end_offset}",
                    sealed_extent_id, stream_id
                );
                // Primary seals finalize CRC32 — send checksum to secondaries inline.
                // (Must run after releasing `role_transition.write()` because
                // `send_forward_checksum` acquires `role_transition.read()`.)
                self.send_forward_checksum(stream_id, sealed_extent_id);

                // Build payload with predecessor extents (extent_id >= extent_id_from AND < sealed).
                let payload = self.build_seal_predecessor_payload(
                    stream_id,
                    extent_id_from,
                    sealed_extent_id,
                );

                Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id: sealed_extent_id,
                        start_offset,
                        end_offset,
                    },
                    payload,
                )
            }
            None => {
                // Already sealed — return the sealed extent's end_offset idempotently.
                let end_offset = stream.sealed_end_offset(active_id);
                let start_offset = stream
                    .with_extent(active_id, |e| e.start_offset.0)
                    .unwrap_or(req_start_offset);
                let _ = stream;
                info!(
                    "extent {} for stream {} already sealed, returning end_offset={end_offset} idempotently",
                    active_id, stream_id
                );

                let payload =
                    self.build_seal_predecessor_payload(stream_id, extent_id_from, active_id);

                Frame::new(
                    VariableHeader::SealExtentNodeResp {
                        request_id,
                        stream_id,
                        epoch,
                        extent_id: active_id,
                        start_offset,
                        end_offset,
                    },
                    payload,
                )
            }
        }
    }

    /// Build a payload containing predecessor extents for a seal response.
    ///
    /// Returns extent info for extents with `extent_id >= extent_id_from AND < sealed_extent_id`.
    /// Payload format (matches `ReportExtentsResp` and SM's `parse_seal_predecessor_payload`):
    /// `[num_extents:u32]` then for each: `[extent_id:u32][start_offset:u64][end_offset:u64][state:u8]`
    pub(crate) fn build_seal_predecessor_payload(
        &self,
        stream_id: common::types::StreamId,
        extent_id_from: ExtentId,
        sealed_extent_id: ExtentId,
    ) -> Option<Bytes> {
        let guard = self.streams.pin();
        let stream = guard.get(&stream_id)?;

        let mut predecessors: Vec<(ExtentId, u64, u64, common::types::ExtentState)> = Vec::new();
        // Iterate over all known extents to find predecessors.
        let mut eid = extent_id_from;
        while eid.0 < sealed_extent_id.0 {
            if let Some((start, end, state)) = stream.with_extent(eid, |ext| {
                let start = ext.start_offset.0;
                let end = start + ext.message_count();
                (start, end, ext.state())
            }) {
                predecessors.push((eid, start, end, state));
            }
            eid = ExtentId(eid.0 + 1);
        }

        if predecessors.is_empty() {
            return None;
        }

        let mut buf = BytesMut::with_capacity(4 + predecessors.len() * (4 + 8 + 8 + 1));
        buf.put_u32(predecessors.len() as u32);
        for (eid, start, end, state) in &predecessors {
            buf.put_u32(eid.0);
            buf.put_u64(*start);
            buf.put_u64(*end);
            buf.put_u8(state.as_u8());
        }
        Some(buf.freeze())
    }

    /// Handle FLUSH_EXTENT (0x1B): SM commands this EN to upload a sealed extent
    /// to S3 on behalf of a dead Primary (disaster recovery).
    ///
    /// Returns FlushExtentResp on success (accepted), FlushExtentRespError on skip/error.
    pub(crate) fn handle_flush_extent(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, extent_id, epoch, start_offset, end_offset) =
            match &frame.variable_header {
                VariableHeader::FlushExtent {
                    request_id,
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    end_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *end_offset,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid FlushExtent frame",
                        ExtentId(0),
                    );
                }
            };

        // Guard: S3 must be configured.
        let flush_tx = match self.flush_tx {
            Some(ref tx) => tx,
            None => {
                warn!(
                    "FlushExtent: no S3 configured, ignoring stream={} extent={}",
                    stream_id, extent_id,
                );
                return Frame::flush_extent_resp_error(
                    request_id,
                    stream_id,
                    extent_id,
                    ErrorCode::InternalError,
                    "no S3 configured",
                );
            }
        };

        // Guard: extent must exist, belong to an S3 stream at matching epoch,
        // be sealed, and not already flushed.
        // Phase 2 (SealExtentNodeCommit) should have already sealed and
        // committed the offset. Warn if the extent is Active (unexpected)
        // or if local offset differs from SM's authoritative offset.
        let ready = self
            .streams
            .pin()
            .get(&stream_id)
            .and_then(|s| {
                if s.storage_class() == StorageClass::Memory {
                    return Some(false);
                }
                s.with_extent(extent_id, |ext| {
                    if ext.epoch != epoch {
                        warn!(
                            "FlushExtent: epoch mismatch for stream={} extent={}: frame={}, extent={}",
                            stream_id, extent_id, epoch, ext.epoch,
                        );
                        return false;
                    }
                    if ext.is_corrupt() {
                        error!(
                            "FlushExtent: refusing to flush corrupt extent (CRC32 mismatch): stream={} extent={}",
                            stream_id, extent_id,
                        );
                        return false;
                    }
                    if ext.is_flushed() {
                        return false;
                    }
                    if !ext.is_sealed() {
                        warn!(
                            "FlushExtent: extent is not sealed (unexpected), sealing now: stream={} extent={} end_offset={}",
                            stream_id, extent_id, end_offset,
                        );
                        ext.seal(Some(end_offset));
                    } else {
                        // Defense-in-depth: verify local seal matches SM's offset.
                        let local_end = ext.start_offset.0 + ext.message_count();
                        if local_end != end_offset {
                            warn!(
                                "FlushExtent: local seal offset {} differs from SM offset {}, correcting: stream={} extent={}",
                                local_end, end_offset, stream_id, extent_id,
                            );
                            ext.correct_seal_offset(end_offset);
                        }
                    }
                    true
                })
            })
            .unwrap_or(false);

        if !ready {
            info!(
                "FlushExtent: skipping stream={} extent={} (not found or already flushed)",
                stream_id, extent_id,
            );
            return Frame::new(
                VariableHeader::FlushExtentResp {
                    request_id,
                    stream_id,
                    extent_id,
                },
                None,
            );
        }

        // Deduplicate: skip if already in progress (covers both Primary and DR paths).
        {
            let started = self
                .streams
                .pin()
                .get(&stream_id)
                .map(|s| s.start_flush(extent_id))
                .unwrap_or(false);
            if !started {
                info!(
                    "FlushExtent: already in progress for stream={} extent={}, skipping",
                    stream_id, extent_id,
                );
                return Frame::new(
                    VariableHeader::FlushExtentResp {
                        request_id,
                        stream_id,
                        extent_id,
                    },
                    None,
                );
            }
        }

        // Enqueue onto the existing flusher. If the channel is full, clear
        // the flush marker so SM can retry on the next scan.
        if flush_tx
            .try_send(FlushRequest {
                stream_id,
                extent_id,
                start_offset,
                end_offset,
            })
            .is_err()
        {
            warn!(
                "FlushExtent: flush channel full for stream={} extent={}",
                stream_id, extent_id,
            );
            if let Some(s) = self.streams.pin().get(&stream_id) {
                s.finish_flush(extent_id);
            }
            return Frame::flush_extent_resp_error(
                request_id,
                stream_id,
                extent_id,
                ErrorCode::InternalError,
                "flush channel full",
            );
        }

        info!(
            "FlushExtent: queued DR flush for stream={} extent={}",
            stream_id, extent_id,
        );
        Frame::new(
            VariableHeader::FlushExtentResp {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }

    /// Handle SealExtentNode phase 2: commit local seal point to SM's
    /// authoritative committed offset. Returns SealExtentNodeCommitResp.
    pub(crate) fn handle_seal_commit(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, extent_id, epoch, start_offset, end_offset) =
            match &frame.variable_header {
                VariableHeader::SealExtentNodeCommit {
                    request_id,
                    stream_id,
                    extent_id,
                    epoch,
                    start_offset,
                    end_offset,
                } => (
                    *request_id,
                    *stream_id,
                    *extent_id,
                    *epoch,
                    *start_offset,
                    *end_offset,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid SealExtentNodeCommit frame",
                        ExtentId(0),
                    );
                }
            };

        let guard = self.streams.pin();
        let stream = match guard.get(&stream_id) {
            Some(s) => s,
            None => {
                return Frame::new(
                    VariableHeader::SealExtentNodeCommitResp {
                        request_id,
                        stream_id,
                        extent_id,
                    },
                    None,
                );
            }
        };

        // Explicit SM seal commit must fence the epoch and cancel any deferred
        // backpressure successor so this sealed epoch can never auto-resume.
        stream.mark_epoch_sealed(epoch);
        stream.clear_deferred_successor();
        if stream.epoch() == epoch {
            stream.deactivate_ack_queue();
        }

        let mut should_flush = false;
        let mut flush_start_offset = start_offset;
        stream.with_extent(extent_id, |ext| {
            if ext.epoch != epoch {
                warn!(
                    "SealCommit: epoch mismatch for stream={} extent={}: frame={}, extent={}",
                    stream_id, extent_id, epoch, ext.epoch,
                );
                return;
            }
            if !ext.is_sealed() {
                // Not yet sealed — seal with SM's authoritative offset.
                ext.seal(Some(end_offset));
                info!(
                    "SealCommit: sealed extent {} for stream {} at end_offset={}",
                    extent_id, stream_id, end_offset,
                );
            } else {
                ext.correct_seal_offset(end_offset);
            }
            flush_start_offset = ext.start_offset.0;
            if stream.storage_class() == StorageClass::S3
                && !ext.is_flushed()
                && ext.take_seal_flush_pending()
            {
                should_flush = true;
            }
        });

        // Enqueue Primary S3 flush now with SM's authoritative committed `end_offset`.
        if should_flush
            && let Some(ref tx) = self.flush_tx
            && stream.start_flush(extent_id)
            && tx
                .try_send(FlushRequest {
                    stream_id,
                    extent_id,
                    start_offset: flush_start_offset,
                    end_offset,
                })
                .is_err()
        {
            stream.finish_flush(extent_id);
        }

        Frame::new(
            VariableHeader::SealExtentNodeCommitResp {
                request_id,
                stream_id,
                extent_id,
            },
            None,
        )
    }
}
