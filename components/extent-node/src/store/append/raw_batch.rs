use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, StreamId, TimestampType};
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::AppendOutcome;
use crate::ack_queue::PendingAck;
use crate::metrics::EnLatencyPhase;
use crate::producer_state::{BatchSequencePlan, unix_now_ms};
use crate::store::{ExtentNodeStore, JournalAppendSlice, PrimaryWriteReplica};
use crate::stream::{ProducerBatchCommit, Stream, StreamWriterState};

/// Parameters for a raw `AppendBatch` executed under exclusive single-writer ownership.
pub(super) struct RawBatchAppendReq<'a> {
    pub(super) request_id: u32,
    pub(super) stream_id: StreamId,
    pub(super) epoch: Epoch,
    pub(super) entry_count: u32,
    pub(super) sequences: &'a [EntrySequence],
    pub(super) raw_payload: Bytes,
    pub(super) response_tx: Option<Sender<Frame>>,
    pub(super) received_at: Option<Instant>,
}

impl ExtentNodeStore {
    /// Perform a contiguous `AppendBatch` write (universal 16-byte entry framing) into
    /// the active extent under exclusive single-writer ownership.
    pub(super) fn do_append_raw_batch_and_respond(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        req: RawBatchAppendReq<'_>,
    ) -> (Option<Frame>, AppendOutcome) {
        let view = stream.view();
        if view.is_epoch_sealed(req.epoch) {
            let extent_id = view
                .last_immutable_extent_at_epoch(req.epoch)
                .map(|(id, _, _, _, _)| id)
                .unwrap_or(ExtentId(0));
            let err = Frame::append_ack_error(
                req.request_id,
                req.stream_id,
                req.epoch,
                extent_id,
                ErrorCode::EpochSealed,
                "epoch is sealed",
            );
            if let Some(tx) = req.response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        }
        let Some(replica) = view
            .primary_replica_at(req.epoch)
            .map(|r| r.write_replica())
        else {
            let err = Frame::append_ack_error(
                req.request_id,
                req.stream_id,
                req.epoch,
                ExtentId(0),
                ErrorCode::NotPrimary,
                "this extent node is not the stream primary",
            );
            if let Some(ref tx) = req.response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        };
        drop(view);
        self.do_append_raw_batch_and_respond_with_replica(stream, state, replica, req)
    }

    /// Inner `AppendBatch` write when caller owns the stream's `in_flight` pipeline
    /// and validated `replica`. Loads `StreamView` ONCE (0 RMWs).
    pub(super) fn do_append_raw_batch_and_respond_with_replica(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        replica: PrimaryWriteReplica,
        req: RawBatchAppendReq<'_>,
    ) -> (Option<Frame>, AppendOutcome) {
        let RawBatchAppendReq {
            request_id,
            stream_id,
            epoch,
            entry_count,
            sequences,
            raw_payload,
            response_tx,
            received_at,
        } = req;
        if entry_count == 0 {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InvalidRequest,
                "AppendBatch requires entry_count > 0",
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        }
        if !sequences.is_empty() && sequences.len() != entry_count as usize {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InvalidRequest,
                &format!(
                    "AppendBatch sequences length ({}) != entry_count ({entry_count})",
                    sequences.len()
                ),
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        }

        let view = stream.view();
        let max_cap = view.max_extent_capacity;
        let (total_span, client_max_ts) = match crate::extent::Extent::validate_append_batch(
            &raw_payload,
            entry_count,
            (max_cap as usize).min(common::types::max_framed_append_bytes(sequences.len())),
        ) {
            Ok(v) => v,
            Err(e) => {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    e.wire_error_code(),
                    &e.to_string(),
                );
                if let Some(ref tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
        };

        let ts_type = view.timestamp_type;
        let trim_offset = view.trim_offset;
        let is_standalone = replica.is_standalone();
        let uses_journal = view.storage_class.uses_journal();
        let needs_ack_queue = !is_standalone || uses_journal;
        let has_idempotent_seqs = !sequences.is_empty() && sequences.iter().any(|s| s.is_enabled());
        let now_ms = if has_idempotent_seqs {
            unix_now_ms()
        } else {
            0
        };

        let mut eff_payload = raw_payload;
        let mut eff_entry_count = entry_count;
        let mut eff_total_span = total_span;
        let mut eff_client_max_ts = client_max_ts;
        let mut eff_sequences: &[EntrySequence] = sequences;
        let mut prefix_override: Option<(u64, u32, u64)> = None;

        if has_idempotent_seqs {
            let mut items: SmallVec<[(u32, EntrySequence); 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut byte_offsets: SmallVec<[usize; 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut entry_timestamps: SmallVec<[u64; 16]> =
                SmallVec::with_capacity(entry_count as usize);
            let mut pos = 0usize;
            for &seq in sequences {
                byte_offsets.push(pos);
                let (len, ts, span) = crate::extent::decode_entry_header(&eff_payload[pos..]);
                items.push((span, seq));
                entry_timestamps.push(ts);
                pos += crate::extent::ENTRY_HEADER_SIZE + len;
            }

            match stream.plan_producer_batch_with_state(
                state,
                &items,
                now_ms,
                self.producer_id_expiration_ms,
            ) {
                Err((code, msg)) => {
                    let err = Frame::append_ack_error_with_trim(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        code,
                        trim_offset,
                        &msg,
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
                Ok(BatchSequencePlan::AllDuplicate {
                    first_base_offset,
                    last_offset,
                    total_span: dup_span,
                    max_timestamp_ms,
                }) => {
                    self.metrics.record_idempotent_duplicate();
                    let dup_extent_id = view
                        .extents
                        .last()
                        .map(|e| e.id)
                        .unwrap_or(replica.extent_id);
                    let already_quorum = (!uses_journal && is_standalone)
                        || stream.quorum_committed_offset(epoch, false).0 > last_offset;
                    if already_quorum || response_tx.is_none() {
                        let ack = Frame::new(
                            VariableHeader::AppendBatchAck {
                                request_id,
                                stream_id,
                                epoch,
                                extent_id: dup_extent_id,
                                base_offset: Offset(first_base_offset),
                                entry_count,
                                offset_span: dup_span,
                                timestamp_ms: max_timestamp_ms,
                                timestamp_type: ts_type,
                                trim_offset,
                            },
                            None,
                        );
                        if let Some(rx_at) = received_at {
                            self.metrics.latency.record_standalone(
                                stream_id,
                                epoch,
                                rx_at.elapsed(),
                            );
                        }
                        if let Some(ref tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(ack), AppendOutcome::Completed);
                    }
                    if let Some(ref resp_tx) = response_tx {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
                        let now = Instant::now();
                        if let Some(rx_at) = received_at {
                            self.metrics.latency.record(
                                EnLatencyPhase::PrimaryAppendLocal,
                                stream_id,
                                epoch,
                                now.saturating_duration_since(rx_at),
                            );
                        }
                        aq.enqueue(PendingAck {
                            request_id,
                            stream_id,
                            response_tx: resp_tx.clone(),
                            assigned_offset: last_offset,
                            override_base_offset: Some(first_base_offset),
                            entry_count,
                            offset_span: dup_span,
                            timestamp_ms: max_timestamp_ms,
                            timestamp_type: ts_type,
                            trim_offset,
                            extent_id: dup_extent_id,
                            epoch,
                            created_at: now,
                            received_at,
                        });
                        aq.try_drain_quorum();
                    }
                    return (None, AppendOutcome::Completed);
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count,
                    first_base_offset,
                    prefix_span,
                    prefix_end_offset,
                    prefix_max_ts,
                }) => {
                    let current_tail = view.max_end_offset().0;
                    if current_tail != prefix_end_offset {
                        let err = Frame::append_ack_error_with_trim(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::OutOfOrderSequence,
                            trim_offset,
                            &format!(
                                "non-contiguous prefix-duplicate AppendBatch: prefix ended at {prefix_end_offset}, stream tail at {current_tail}"
                            ),
                        );
                        if let Some(ref tx) = response_tx {
                            let _ = tx.try_send(err);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(err), AppendOutcome::Completed);
                    }
                    let split_byte = byte_offsets[skip_count];
                    eff_payload = eff_payload.slice(split_byte..);
                    eff_sequences = &sequences[skip_count..];
                    eff_entry_count = entry_count - skip_count as u32;
                    eff_total_span = total_span - prefix_span;
                    eff_client_max_ts = entry_timestamps[skip_count..]
                        .iter()
                        .copied()
                        .max()
                        .unwrap_or(0);
                    prefix_override = Some((first_base_offset, prefix_span, prefix_max_ts));
                }
                Ok(BatchSequencePlan::AllNew) => {}
            }
        }

        let journal_reservation = if uses_journal {
            match self
                .estimate_chunked_journal_batch(&eff_payload, eff_entry_count, eff_sequences)
                .and_then(|(total_enc, max_single)| {
                    self.reserve_journal_bytes(total_enc, max_single)
                }) {
                Ok(r) => Some(r),
                Err((code, msg)) => {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        code,
                        &msg,
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
            }
        } else {
            None
        };

        // The writer owns this target set for the whole turn. A resumed
        // successor changes publication metadata, not the reserved channels.
        let mut permits = if view.has_secondaries() {
            match view.reserve_forward(eff_payload.len()) {
                Ok(p) => Some(p),
                Err(_) => {
                    let err = Self::admission_error(stream, request_id, epoch);
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::DownstreamDenied);
                    }
                    return (Some(err), AppendOutcome::DownstreamDenied);
                }
            }
        } else {
            None
        };
        let resumed_view;
        let mut view = &*view;
        let log_append_ts = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => 0,
        };

        let try_write = |state: &mut StreamWriterState| {
            let Some(ext) = state.active_writer_mut() else {
                return Err(common::errors::InternalSnafu {
                    message: format!("stream {}: no active extent", stream.id),
                }
                .build());
            };
            let eid = ext.id;
            match ext.append_entries_batch_prevalidated(
                &eff_payload,
                eff_entry_count,
                eff_total_span,
                eff_client_max_ts,
                ts_type,
                log_append_ts,
            ) {
                Ok(res) => {
                    let arena_slice = if !needs_ack_queue {
                        None
                    } else {
                        Some(ext.committed_slice(res.byte_pos, res.end_byte_pos))
                    };
                    Ok((eid, res, arena_slice))
                }
                Err(e) => Err(e),
            }
        };

        let (extent_id, batch_result, arena_slice) = match try_write(state) {
            Ok(v) => v,
            Err(StorageError::ExtentFull { .. }) => {
                // Only the new suffix needs space; a duplicate prefix stays in its original extent.
                state.require_framed_append(eff_payload.len());
                return (None, AppendOutcome::ExtentFull);
            }
            Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                if view.deferred_successor.is_some()
                    && self.try_resume_deferred_successor_on_stream(stream_id, stream, state)
                {
                    resumed_view = stream.view_full();
                    view = &resumed_view;
                    match try_write(state) {
                        Ok(v) => v,
                        Err(StorageError::ExtentFull { .. }) => {
                            state.require_framed_append(eff_payload.len());
                            return (None, AppendOutcome::ExtentFull);
                        }
                        Err(_) => {
                            let (err_code, err_msg) =
                                self.classify_immutable_append_error_view(view);
                            let err = Frame::append_ack_error(
                                request_id, stream_id, epoch, extent_id, err_code, err_msg,
                            );
                            if let Some(ref tx) = response_tx {
                                let _ = tx.try_send(err);
                                return (None, AppendOutcome::Completed);
                            }
                            return (Some(err), AppendOutcome::Completed);
                        }
                    }
                } else {
                    let (err_code, err_msg) = self.classify_immutable_append_error_view(view);
                    let err = Frame::append_ack_error(
                        request_id, stream_id, epoch, extent_id, err_code, err_msg,
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
            }
            Err(e) => {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    &e.to_string(),
                );
                if let Some(ref tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
        };

        stream.raise_timestamp_floor(batch_result.max_timestamp_ms);

        let base_offset = batch_result.base_offset;
        let last_offset = base_offset.0 + (batch_result.offset_span - 1) as u64;

        // Initialize AckQueue BEFORE submitting to the local journal so fast
        // `on_journal_durable` callbacks never observe `ack_queue == None`.
        if needs_ack_queue {
            let _ = stream.init_ack_queue(
                epoch,
                replica.required_secondary_acks(),
                self.replication_timeout,
            );
        }

        // Submit pre-reserved journal records BEFORE committing producer sequence
        // or enqueueing PendingAck so a reactor error fails closed explicitly.
        if let Some(journal_res) = journal_reservation {
            let mut j_recs = Vec::with_capacity(4);
            let raw_slice = arena_slice.clone().unwrap_or_default();
            let seqs_slice: &[EntrySequence] = if has_idempotent_seqs {
                eff_sequences
            } else {
                &[]
            };
            let submit_res = self
                .push_chunked_journal_append_records(
                    &mut j_recs,
                    JournalAppendSlice {
                        stream_id,
                        epoch,
                        extent_id,
                        base_offset: base_offset.0,
                        base_byte_pos: batch_result.byte_pos,
                        raw_arena_slice: &raw_slice,
                        entry_count: batch_result.entry_count,
                        sequences: seqs_slice,
                    },
                )
                .and_then(|()| self.submit_journal_reserved(journal_res, j_recs));
            if let Err((code, msg)) = submit_res {
                let err =
                    Frame::append_ack_error(request_id, stream_id, epoch, extent_id, code, &msg);
                if let Some(ref tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
        }

        if has_idempotent_seqs {
            stream.record_producer_batch_committed_with_state(
                state,
                ProducerBatchCommit {
                    sequences: eff_sequences,
                    base_offset: batch_result.base_offset.0,
                    raw_payload: &eff_payload,
                    entry_count: eff_entry_count,
                    ts_type,
                    log_append_ts,
                    now_ms,
                    expiration_ms: self.producer_id_expiration_ms,
                },
            );
        }

        if prefix_override.is_some() {
            self.metrics.record_idempotent_duplicate();
        }
        let payload_bytes = eff_payload
            .len()
            .saturating_sub(crate::extent::ENTRY_HEADER_SIZE * eff_entry_count as usize)
            as u64;
        self.metrics
            .record_primary_append(eff_entry_count as u64, payload_bytes);
        self.record_schedule_ingest(stream, true, eff_entry_count as u64, payload_bytes);

        let (ack_base_offset, ack_offset_span, ack_timestamp_ms, override_base) =
            match prefix_override {
                Some((first_base, prefix_span, prefix_ts)) => (
                    Offset(first_base),
                    prefix_span.saturating_add(batch_result.offset_span),
                    prefix_ts.max(batch_result.max_timestamp_ms),
                    Some(first_base),
                ),
                None => (
                    base_offset,
                    batch_result.offset_span,
                    batch_result.max_timestamp_ms,
                    None,
                ),
            };

        if !needs_ack_queue {
            let ack = Frame::new(
                VariableHeader::AppendBatchAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id,
                    base_offset: ack_base_offset,
                    entry_count,
                    offset_span: ack_offset_span,
                    timestamp_ms: ack_timestamp_ms,
                    timestamp_type: ts_type,
                    trim_offset,
                },
                None,
            );
            if let Some(rx_at) = received_at {
                self.metrics
                    .latency
                    .record_standalone(stream_id, epoch, rx_at.elapsed());
            }
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, AppendOutcome::Completed)
            } else {
                (Some(ack), AppendOutcome::Completed)
            }
        } else {
            if let Some(ref resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
                let now = Instant::now();
                if let Some(rx_at) = received_at {
                    self.metrics.latency.record(
                        EnLatencyPhase::PrimaryAppendLocal,
                        stream_id,
                        epoch,
                        now.saturating_duration_since(rx_at),
                    );
                }
                aq.enqueue(PendingAck {
                    request_id,
                    stream_id,
                    response_tx: resp_tx.clone(),
                    assigned_offset: last_offset,
                    override_base_offset: override_base,
                    entry_count,
                    offset_span: ack_offset_span,
                    timestamp_ms: ack_timestamp_ms,
                    timestamp_type: ts_type,
                    trim_offset,
                    extent_id,
                    epoch,
                    created_at: now,
                    received_at,
                });
                if uses_journal {
                    aq.try_drain_quorum();
                }
            }

            if let Some(permits) = &mut permits {
                let forward_batch = Frame::new(
                    VariableHeader::ForwardBatch {
                        stream_id,
                        extent_id,
                        epoch,
                        start_offset: base_offset,
                        start_byte_pos: batch_result.byte_pos,
                        entry_count: batch_result.entry_count,
                        offset_span: batch_result.offset_span,
                        sequences: if has_idempotent_seqs {
                            eff_sequences.to_vec()
                        } else {
                            Vec::new()
                        },
                    },
                    arena_slice,
                );
                stream.forward_reserved(view, extent_id, Some(epoch), forward_batch, permits);
            }

            (None, AppendOutcome::Completed)
        }
    }
}
