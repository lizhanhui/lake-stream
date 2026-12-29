mod append_batch_inner;
mod drain;
mod raw_batch;
mod rollover;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, FLAG_SYSTEM_TICK, Offset, StreamId, TimestampType,
};
use log::info;
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use tokio::sync::mpsc::Sender;

use self::raw_batch::RawBatchAppendReq;
use super::{AppendJob, ExtentNodeStore, PrimaryWriteReplica, StreamJob};
use crate::ack_queue::PendingAck;
use crate::metrics::EnLatencyPhase;
use crate::producer_state::{SequenceCheck, unix_now_ms};
use crate::stream::{
    OwnedLeaderGuard, ProducerRecordWrite, SealOutcome, SealReason, Stream, StreamWriterState,
    jittered_threshold,
};

/// Parameters for a single-entry primary append executed under exclusive ownership.
#[derive(Clone, Copy)]
pub(super) struct SingleAppendReq<'a> {
    pub(super) request_id: u32,
    pub(super) stream_id: StreamId,
    pub(super) epoch: Epoch,
    pub(super) offset_span: u32,
    pub(super) req_timestamp_ms: u64,
    pub(super) sequence: EntrySequence,
    pub(super) payload: Option<&'a Bytes>,
    pub(super) response_tx: Option<&'a Sender<Frame>>,
    pub(super) received_at: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppendOutcome {
    /// Request handled (accepted, queued for ACK, or returned an immediate error).
    Completed,
    /// Active extent had insufficient room; caller should roll over and retry.
    ExtentFull,
    /// Downstream admission denied before local mutation; subsequent entries in
    /// the same ordered turn must not overtake this request.
    DownstreamDenied,
}

impl ExtentNodeStore {
    pub(super) fn admission_failure(stream: &Stream) -> (ErrorCode, &'static str) {
        // A TCP reconnect retains its channel. A dead writer does not: retrying
        // the same cached sender cannot recover until registration replaces it.
        if stream.view().downstream_txs.iter().any(|tx| tx.is_closed()) {
            (ErrorCode::SealRequired, "downstream writer closed")
        } else {
            (
                ErrorCode::ResourceExhausted,
                "downstream replication backpressure",
            )
        }
    }

    pub(super) fn admission_error(stream: &Stream, request_id: u32, epoch: Epoch) -> Frame {
        let (code, message) = Self::admission_failure(stream);
        Frame::append_ack_error(request_id, stream.id, epoch, ExtentId(0), code, message)
    }

    /// Handle Append — pipelined group commit with stream-level leader election.
    #[inline]
    pub(crate) async fn handle_append(
        &self,
        frame: Frame,
        response_tx: Option<&Sender<Frame>>,
    ) -> Option<Frame> {
        self.handle_append_with_outcome(frame, response_tx).await.0
    }

    pub(super) async fn handle_append_with_outcome(
        &self,
        frame: Frame,
        response_tx: Option<&Sender<Frame>>,
    ) -> (Option<Frame>, AppendOutcome) {
        let received_at = self.metrics.latency.histograms_enabled().then(Instant::now);
        let stream_id = frame.stream_id();
        let client_epoch = frame.epoch();

        let (
            batch_entry_count,
            single_offset_span,
            single_timestamp_ms,
            single_sequence,
            batch_sequences,
        ) = match &frame.variable_header {
            VariableHeader::AppendBatch {
                entry_count,
                sequences,
                ..
            } => (*entry_count, 0, 0, EntrySequence::NONE, sequences.clone()),
            VariableHeader::Append {
                offset_span,
                timestamp_ms,
                sequence,
                ..
            } => (0, *offset_span, *timestamp_ms, *sequence, Vec::new()),
            _ => (0, 1, 0, EntrySequence::NONE, Vec::new()),
        };

        // ── Validation + leader election + own append (scoped pin guard) ──
        let (
            epoch,
            own_result,
            own_outcome,
            is_tick,
            tick_seal_reason,
            payload,
            request_id,
            leader_opt,
        ) = {
            let guard = self.streams.pin();
            let stream = match guard.get(&stream_id) {
                Some(s) => s,
                None => {
                    return (
                        Some(Frame::error_from_request(
                            &frame,
                            ErrorCode::UnknownStream,
                            &format!("stream {} not found", stream_id),
                            ExtentId(0),
                        )),
                        AppendOutcome::Completed,
                    );
                }
            };

            let pre_view = stream.view();
            let epoch = pre_view.epoch;
            if client_epoch != Epoch(0) && client_epoch != epoch {
                return (
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::EpochStale,
                        &format!("epoch stale: client={}, current={}", client_epoch, epoch),
                        ExtentId(0),
                    )),
                    AppendOutcome::Completed,
                );
            }
            if pre_view.is_epoch_sealed(epoch) {
                let extent_id = pre_view
                    .last_immutable_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                return (
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::EpochSealed,
                        "epoch is sealed",
                        extent_id,
                    )),
                    AppendOutcome::Completed,
                );
            }
            if pre_view.primary_replica_at(epoch).is_none() {
                let extent_id = pre_view
                    .replica
                    .as_ref()
                    .map_or(ExtentId(0), |ri| ri.extent_id);
                return (
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::NotPrimary,
                        "this extent node is not the stream primary",
                        extent_id,
                    )),
                    AppendOutcome::Completed,
                );
            }
            let is_tick = batch_entry_count == 0 && (frame.flags() & FLAG_SYSTEM_TICK != 0);
            let client_writer_token = frame.writer_token();
            if !is_tick && !pre_view.writer_token_matches(client_writer_token) {
                return (
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::WriterFenced,
                        &format!(
                            "managed WAL writer token mismatch: client={}, current={}",
                            client_writer_token, pre_view.writer_token
                        ),
                        ExtentId(0),
                    )),
                    AppendOutcome::Completed,
                );
            }
            drop(pre_view);

            let mut leader = if is_tick {
                match stream.try_acquire_leader_if_idle() {
                    Some(g) => g,
                    None => return (None, AppendOutcome::Completed),
                }
            } else {
                match stream.try_acquire_leader(1) {
                    Ok(g) => g,
                    Err(_) => {
                        let request_id = frame.request_id();
                        let job = AppendJob {
                            request_id,
                            stream_id,
                            epoch,
                            writer_token: client_writer_token,
                            entry_count: batch_entry_count,
                            offset_span: single_offset_span,
                            timestamp_ms: single_timestamp_ms,
                            sequence: single_sequence,
                            sequences: batch_sequences,
                            payload: frame.payload.unwrap_or_default(),
                            response_tx: response_tx.cloned(),
                            received_at,
                        };
                        let _ = stream.job_tx().send(StreamJob::Append(job));
                        return (None, AppendOutcome::Completed);
                    }
                }
            };

            // Re-verify `StreamView` AFTER acquiring `in_flight` leadership.
            let view = stream.view();
            if !is_tick && !view.writer_token_matches(client_writer_token) {
                let err = Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::WriterFenced,
                    &format!(
                        "managed WAL writer token mismatch: client={}, current={}",
                        client_writer_token, view.writer_token
                    ),
                    ExtentId(0),
                ));
                drop(view);
                let owned = leader.finish();
                (
                    epoch,
                    err,
                    AppendOutcome::Completed,
                    is_tick,
                    None,
                    Bytes::new(),
                    frame.request_id(),
                    owned,
                )
            } else if view.is_epoch_sealed(epoch) {
                let err = if is_tick {
                    None
                } else {
                    let extent_id = view
                        .last_immutable_extent_at_epoch(epoch)
                        .map(|(id, _, _, _, _)| id)
                        .unwrap_or(ExtentId(0));
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::EpochSealed,
                        "epoch is sealed",
                        extent_id,
                    ))
                };
                drop(view);
                let owned = leader.finish();
                (
                    epoch,
                    err,
                    AppendOutcome::Completed,
                    is_tick,
                    None,
                    Bytes::new(),
                    frame.request_id(),
                    owned,
                )
            } else if let Some(replica) = view.primary_replica_at(epoch).map(|r| r.write_replica())
            {
                drop(view);
                if is_tick {
                    let shrink_threshold =
                        jittered_threshold(stream_id, self.idle_shrink_threshold);
                    let flush_threshold = jittered_threshold(stream_id, self.flush_interval);
                    let tick_reason = if stream.should_idle_shrink(shrink_threshold) {
                        Some(SealReason::IdleShrink)
                    } else if stream.should_time_based_flush(flush_threshold) {
                        Some(SealReason::TimeBasedFlush)
                    } else {
                        None
                    };
                    if tick_reason.is_some() {
                        let owned = leader.into_owned();
                        (
                            epoch,
                            None,
                            AppendOutcome::Completed,
                            true,
                            tick_reason,
                            Bytes::new(),
                            0,
                            Some(owned),
                        )
                    } else {
                        let owned = leader.finish();
                        (
                            epoch,
                            None,
                            AppendOutcome::Completed,
                            true,
                            None,
                            Bytes::new(),
                            0,
                            owned,
                        )
                    }
                } else {
                    let request_id = frame.request_id();
                    let (own_result, own_outcome, retry_payload) = if batch_entry_count > 0 {
                        let payload = frame.payload.unwrap_or_default();
                        let (res, outcome) = leader.with_state_mut(|state| {
                            self.do_append_raw_batch_and_respond_with_replica(
                                stream,
                                state,
                                replica,
                                RawBatchAppendReq {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    entry_count: batch_entry_count,
                                    sequences: &batch_sequences,
                                    raw_payload: payload.clone(),
                                    response_tx: response_tx.cloned(),
                                    received_at,
                                },
                            )
                        });
                        let full = outcome == AppendOutcome::ExtentFull;
                        (res, outcome, if full { payload } else { Bytes::new() })
                    } else {
                        let (res, outcome) = leader.with_state_mut(|state| {
                            self.do_append_and_respond_with_replica(
                                stream,
                                state,
                                replica,
                                SingleAppendReq {
                                    request_id,
                                    stream_id,
                                    epoch,
                                    offset_span: single_offset_span,
                                    req_timestamp_ms: single_timestamp_ms,
                                    sequence: single_sequence,
                                    payload: frame.payload.as_ref(),
                                    response_tx,
                                    received_at,
                                },
                            )
                        });
                        let full = outcome == AppendOutcome::ExtentFull;
                        (
                            res,
                            outcome,
                            if full {
                                frame.payload.unwrap_or_default()
                            } else {
                                Bytes::new()
                            },
                        )
                    };
                    if own_outcome == AppendOutcome::ExtentFull {
                        let owned = leader.into_owned();
                        (
                            epoch,
                            own_result,
                            own_outcome,
                            false,
                            None,
                            retry_payload,
                            request_id,
                            Some(owned),
                        )
                    } else {
                        let owned = leader.finish();
                        (
                            epoch,
                            own_result,
                            own_outcome,
                            false,
                            None,
                            Bytes::new(),
                            request_id,
                            owned,
                        )
                    }
                }
            } else {
                let err = if is_tick {
                    None
                } else if client_epoch != Epoch(0) && client_epoch != view.epoch {
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::EpochStale,
                        &format!(
                            "epoch stale: client={}, current={}",
                            client_epoch, view.epoch
                        ),
                        ExtentId(0),
                    ))
                } else {
                    let extent_id = view.replica.as_ref().map_or(ExtentId(0), |ri| ri.extent_id);
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::NotPrimary,
                        "this extent node is not the stream primary",
                        extent_id,
                    ))
                };
                drop(view);
                let owned = leader.finish();
                (
                    epoch,
                    err,
                    AppendOutcome::Completed,
                    is_tick,
                    None,
                    Bytes::new(),
                    frame.request_id(),
                    owned,
                )
            }
        };
        // Pin guard dropped — safe to .await.

        // ── System tick path ──
        if is_tick {
            if let Some(reason) = tick_seal_reason {
                let Some(mut leader) = leader_opt else {
                    return (None, AppendOutcome::Completed);
                };
                let stream = std::sync::Arc::clone(leader.stream());
                let outcome = leader
                    .with_state_mut(|state| self.seal_and_create_on_stream(&stream, state, reason));
                if leader.release_own_slots() {
                    let batch_seals = self.drain_follower_jobs_on_stream(leader);
                    for outcome in &batch_seals {
                        self.dispatch_seal_outcome(stream_id, outcome);
                    }
                }
                if let SealOutcome::RolledOver(ref notification) = outcome {
                    self.dispatch_seal_outcome(stream_id, &outcome);
                    info!(
                        "tick seal ({:?}): stream={}, sealed={}, new={}, capacity={}",
                        reason,
                        stream_id,
                        notification.sealed_extent_id,
                        notification.new_extent_id,
                        notification.new_extent_capacity,
                    );
                }
            } else if let Some(leader) = leader_opt {
                let batch_seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            return (None, AppendOutcome::Completed);
        }

        // ── Extent-full path: seal+create, retry, then drain ──
        if own_outcome == AppendOutcome::ExtentFull {
            let Some(mut leader) = leader_opt else {
                return (None, AppendOutcome::Completed);
            };
            let stream = std::sync::Arc::clone(leader.stream());
            let seal_outcome = leader.with_state_mut(|state| {
                if batch_entry_count == 0 {
                    state.require_entry(payload.len());
                }
                self.seal_and_create_on_stream(&stream, state, SealReason::ExtentFull)
            });

            if !matches!(seal_outcome, SealOutcome::RolledOver(_)) {
                let effective_extent_id = match seal_outcome {
                    SealOutcome::SealedOnly {
                        sealed_extent_id, ..
                    } => sealed_extent_id,
                    _ => ExtentId(0),
                };
                if leader.release_own_slots() {
                    let batch_seals = self.drain_follower_jobs_on_stream(leader);
                    for outcome in &batch_seals {
                        self.dispatch_seal_outcome(stream_id, outcome);
                    }
                }
                self.dispatch_seal_outcome(stream_id, &seal_outcome);
                let (err_code, err_msg, final_outcome) =
                    if matches!(seal_outcome, SealOutcome::SealedOnly { .. }) {
                        let (c, m) = self.sealed_only_append_error();
                        (c, m, AppendOutcome::Completed)
                    } else if matches!(seal_outcome, SealOutcome::DownstreamBusy) {
                        let (c, m) = Self::admission_failure(&stream);
                        (c, m, AppendOutcome::DownstreamDenied)
                    } else {
                        (
                            ErrorCode::EpochSealed,
                            "extent full: eviction blocked, seal required",
                            AppendOutcome::Completed,
                        )
                    };
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    effective_extent_id,
                    err_code,
                    err_msg,
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, final_outcome);
                }
                return (Some(err), final_outcome);
            }

            let (retry_result, retry_outcome) = leader.with_state_mut(|state| {
                let (mut res, retry_outcome) = if batch_entry_count > 0 {
                    self.do_append_raw_batch_and_respond(
                        &stream,
                        state,
                        RawBatchAppendReq {
                            request_id,
                            stream_id,
                            epoch,
                            entry_count: batch_entry_count,
                            sequences: &batch_sequences,
                            raw_payload: payload.clone(),
                            response_tx: response_tx.cloned(),
                            received_at,
                        },
                    )
                } else {
                    self.do_append_and_respond(
                        &stream,
                        state,
                        SingleAppendReq {
                            request_id,
                            stream_id,
                            epoch,
                            offset_span: single_offset_span,
                            req_timestamp_ms: single_timestamp_ms,
                            sequence: single_sequence,
                            payload: Some(&payload),
                            response_tx,
                            received_at,
                        },
                    )
                };
                if retry_outcome == AppendOutcome::ExtentFull {
                    state.require_framed_append(0);
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::PayloadTooLarge,
                        "payload exceeds extent capacity after seal and retry",
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        res = None;
                    } else {
                        res = Some(err);
                    }
                    return (res, AppendOutcome::Completed);
                }
                (res, retry_outcome)
            });

            if leader.release_own_slots() {
                let batch_seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            self.dispatch_seal_outcome(stream_id, &seal_outcome);
            return (retry_result, retry_outcome);
        }

        // ── Normal path: drain followers if any arrived ──
        if let Some(leader) = leader_opt {
            self.finish_and_drain(stream_id, leader);
        }

        (own_result, own_outcome)
    }

    fn finish_and_drain(&self, stream_id: StreamId, leader: OwnedLeaderGuard) {
        let batch_seals = self.drain_follower_jobs_on_stream(leader);
        for outcome in &batch_seals {
            self.dispatch_seal_outcome(stream_id, outcome);
        }
    }

    /// Perform a single append via the stream's active extent under exclusive
    /// single-writer ownership.
    pub(super) fn do_append_and_respond(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        req: SingleAppendReq<'_>,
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
            if let Some(tx) = req.response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        };
        drop(view);
        self.do_append_and_respond_with_replica(stream, state, replica, req)
    }

    /// Inner fast-path append when caller owns the stream's `in_flight` pipeline
    /// and has validated `replica` for `(stream_id, epoch)`.
    pub(super) fn do_append_and_respond_with_replica(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        replica: PrimaryWriteReplica,
        req: SingleAppendReq<'_>,
    ) -> (Option<Frame>, AppendOutcome) {
        let SingleAppendReq {
            request_id,
            stream_id,
            epoch,
            offset_span,
            req_timestamp_ms,
            sequence,
            payload,
            response_tx,
            received_at,
        } = req;
        if offset_span == 0 {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InvalidRequest,
                "Append requires offset_span >= 1",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        }

        let view = stream.view();
        let ts_type = view.timestamp_type;
        let trim_offset = view.trim_offset;
        let now_ms = if sequence.is_enabled() {
            unix_now_ms()
        } else {
            0
        };

        if sequence.is_enabled() {
            match stream.check_producer_sequence_with_state(
                state,
                sequence,
                offset_span,
                now_ms,
                self.producer_id_expiration_ms,
            ) {
                SequenceCheck::Reject { code, message } => {
                    let err = Frame::append_ack_error_with_trim(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        code,
                        trim_offset,
                        &message,
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
                SequenceCheck::Duplicate(meta) => {
                    self.metrics.record_idempotent_duplicate();
                    let dup_extent_id = view
                        .extents
                        .last()
                        .map(|e| e.id)
                        .unwrap_or(replica.extent_id);
                    let last_offset = meta.last_offset();
                    let uses_journal = view.storage_class.uses_journal();
                    let already_quorum = (!uses_journal && replica.is_standalone())
                        || stream.quorum_committed_offset(epoch, false).0 > last_offset;
                    if already_quorum || response_tx.is_none() {
                        let ack = Frame::new(
                            VariableHeader::AppendAck {
                                request_id,
                                stream_id,
                                epoch,
                                extent_id: dup_extent_id,
                                offset: Offset(meta.base_offset),
                                offset_span: meta.offset_span,
                                timestamp_ms: meta.timestamp_ms,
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
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, AppendOutcome::Completed);
                        }
                        return (Some(ack), AppendOutcome::Completed);
                    }
                    if let Some(resp_tx) = response_tx {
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
                            override_base_offset: Some(meta.base_offset),
                            entry_count: 0,
                            offset_span: meta.offset_span,
                            timestamp_ms: meta.timestamp_ms,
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
                SequenceCheck::NonIdempotent
                | SequenceCheck::AcceptNew
                | SequenceCheck::AcceptNext
                | SequenceCheck::AcceptEpochBump => {}
            }
        }

        let payload_slice: &[u8] = payload.map_or(&[], Bytes::as_ref);
        let payload_len = payload_slice.len();
        let framed_len = crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len);
        let max_cap =
            (view.max_extent_capacity as usize).min(common::types::max_framed_append_bytes(0));
        if max_cap > 0 && framed_len > max_cap {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::PayloadTooLarge,
                "payload exceeds extent or RPC capacity",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, AppendOutcome::Completed);
            }
            return (Some(err), AppendOutcome::Completed);
        }
        let uses_journal = view.storage_class.uses_journal();
        let journal_reservation = if uses_journal {
            let seq_cnt = usize::from(sequence.is_enabled());
            let single_enc =
                journal::JournalRecord::append_entries_encoded_len(framed_len, seq_cnt);
            match self.reserve_journal_bytes(single_enc, single_enc) {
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
                    if let Some(tx) = response_tx {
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
            match view.reserve_forward(payload_len) {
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
        let timestamp_ms = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => req_timestamp_ms,
        };

        let (append_result, extent_id) = match stream.try_append_active_with_state(
            state,
            payload_slice,
            offset_span,
            timestamp_ms,
        ) {
            Ok(r) => r,
            Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                if view.deferred_successor.is_some()
                    && self.try_resume_deferred_successor_on_stream(stream_id, stream, state)
                {
                    resumed_view = stream.view_full();
                    view = &resumed_view;
                    match stream.try_append_active_with_state(
                        state,
                        payload_slice,
                        offset_span,
                        timestamp_ms,
                    ) {
                        Ok(r) => r,
                        Err(StorageError::ExtentFull { .. }) => {
                            return (None, AppendOutcome::ExtentFull);
                        }
                        Err(_) => {
                            let (err_code, err_msg) =
                                self.classify_immutable_append_error_view(view);
                            let err = Frame::append_ack_error(
                                request_id, stream_id, epoch, extent_id, err_code, err_msg,
                            );
                            if let Some(tx) = response_tx {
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
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, AppendOutcome::Completed);
                    }
                    return (Some(err), AppendOutcome::Completed);
                }
            }
            Err(StorageError::ExtentFull { .. }) => {
                return (None, AppendOutcome::ExtentFull);
            }
            Err(e) => {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    e.wire_error_code(),
                    &e.to_string(),
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
        };

        if ts_type == TimestampType::CreateTime {
            stream.raise_timestamp_floor(append_result.timestamp_ms);
        }

        let offset = append_result.offset;
        let last_offset = offset.0 + (append_result.offset_span - 1) as u64;

        // Initialize AckQueue BEFORE submitting to the local journal so an
        // ultra-fast `on_journal_durable` completion can never observe `ack_queue == None`.
        let needs_ack_queue = !replica.is_standalone() || uses_journal;
        if needs_ack_queue {
            let _ = stream.init_ack_queue(
                epoch,
                replica.required_secondary_acks(),
                self.replication_timeout,
            );
        }

        // Submit to the local journal BEFORE committing producer sequence or
        // enqueueing a PendingAck so a reactor failure fails the request explicitly
        // rather than parking an ack or committing an un-journaled sequence.
        if let Some(journal_res) = journal_reservation {
            let mut j_recs = Vec::with_capacity(1);
            let raw_entries = state
                .active_writer_mut()
                .map(|w| {
                    let end_bp = append_result.byte_pos
                        + crate::extent::ENTRY_HEADER_SIZE as u64
                        + payload_len as u64;
                    w.committed_slice(append_result.byte_pos, end_bp)
                })
                .unwrap_or_default();
            j_recs.push(journal::JournalRecord::AppendEntries {
                stream_id,
                epoch,
                extent_id,
                start_offset: offset.0,
                max_offset: last_offset,
                start_byte_pos: append_result.byte_pos,
                entry_count: 1,
                offset_span: append_result.offset_span,
                sequences: if sequence.is_enabled() {
                    vec![sequence]
                } else {
                    Vec::new()
                },
                raw_entries,
            });
            if let Err((code, msg)) = self.submit_journal_reserved(journal_res, j_recs) {
                let err =
                    Frame::append_ack_error(request_id, stream_id, epoch, extent_id, code, &msg);
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, AppendOutcome::Completed);
                }
                return (Some(err), AppendOutcome::Completed);
            }
        }

        if sequence.is_enabled() {
            stream.record_producer_committed_with_state(
                state,
                ProducerRecordWrite {
                    seq: sequence,
                    base_offset: offset.0,
                    offset_span: append_result.offset_span,
                    timestamp_ms: append_result.timestamp_ms,
                    now_ms,
                    expiration_ms: self.producer_id_expiration_ms,
                },
            );
        }

        self.metrics.record_primary_append(1, payload_len as u64);
        self.record_schedule_ingest(stream, true, 1, payload_len as u64);

        if !needs_ack_queue {
            let ack = Frame::new(
                VariableHeader::AppendAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id,
                    offset,
                    offset_span: append_result.offset_span,
                    timestamp_ms: append_result.timestamp_ms,
                    trim_offset,
                },
                None,
            );
            if let Some(rx_at) = received_at {
                self.metrics
                    .latency
                    .record_standalone(stream_id, epoch, rx_at.elapsed());
            }
            if let Some(tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, AppendOutcome::Completed)
            } else {
                (Some(ack), AppendOutcome::Completed)
            }
        } else {
            if let Some(resp_tx) = response_tx {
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
                    override_base_offset: None,
                    entry_count: 0,
                    offset_span: append_result.offset_span,
                    timestamp_ms: append_result.timestamp_ms,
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
                let forward_frame = Frame::new(
                    VariableHeader::Forward {
                        stream_id,
                        extent_id,
                        epoch,
                        offset,
                        byte_pos: append_result.byte_pos,
                        offset_span: append_result.offset_span,
                        timestamp_ms: append_result.timestamp_ms,
                        sequence,
                    },
                    Some(payload.cloned().unwrap_or_default()),
                );
                stream.forward_reserved(view, extent_id, Some(epoch), forward_frame, permits);
            }

            (None, AppendOutcome::Completed)
        }
    }
}
