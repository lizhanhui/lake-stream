use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, TimestampType};
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::AppendOutcome;
use crate::ack_queue::PendingAck;
use crate::metrics::EnLatencyPhase;
use crate::store::{AppendJob, ExtentNodeStore, StreamJob};
use crate::stream::{OwnedLeaderGuard, SealOutcome, SealReason};

impl ExtentNodeStore {
    /// Optimized batch append: all frames share the same stream_id/epoch and
    /// carry no producer sequence (sequenced appends run individually so
    /// pipelined batches observe their predecessor's committed state).
    ///
    /// Amortizes map lookups, leader election, `StreamView` load (once per batch,
    /// 0 atomic RMWs), and `ForwardBatch` creation.
    #[fastrace::trace(name = "en.append_batch")]
    pub(crate) async fn handle_append_batch_inner(
        &self,
        frames: &[Frame],
        response_tx: Option<&Sender<Frame>>,
    ) -> Vec<Frame> {
        debug_assert!(frames.iter().all(|f| !matches!(
            f.variable_header,
            VariableHeader::Append { sequence, .. } if sequence.is_enabled()
        )));
        debug_assert!(
            frames
                .iter()
                .try_fold(0u32, |acc, f| acc.checked_add(f.offset_span()))
                .is_some()
        );
        let received_at = self.metrics.latency.histograms_enabled().then(Instant::now);
        let stream_id = frames[0].stream_id();

        struct BatchEntry {
            request_id: u32,
            offset: Offset,
            offset_span: u32,
            byte_pos: u64,
            timestamp_ms: u64,
            payload_len: usize,
            extent_id: ExtentId,
        }
        struct FailedFrame {
            request_id: u32,
            offset_span: u32,
            timestamp_ms: u64,
            payload: Bytes,
        }

        let mut responses = Vec::new();
        let mut entries: SmallVec<[BatchEntry; 32]> = SmallVec::with_capacity(frames.len());
        let mut failed_frames: SmallVec<[FailedFrame; 8]> = SmallVec::new();
        let mut extent_full = false;

        // ── Validation + leader election + batch appends (scoped pin guard) ──
        let (epoch, leader_opt): (Epoch, Option<OwnedLeaderGuard>) = {
            let guard = self.streams.pin();
            let stream = match guard.get(&stream_id) {
                Some(s) => s,
                None => {
                    for frame in frames {
                        responses.push(Frame::error_from_request(
                            frame,
                            ErrorCode::UnknownStream,
                            &format!("stream {} not found", stream_id),
                            ExtentId(0),
                        ));
                    }
                    return responses;
                }
            };

            let pre_view = stream.view();
            let epoch = pre_view.epoch;
            let client_epoch = frames[0].epoch();
            if client_epoch != Epoch(0) && client_epoch != epoch {
                for frame in frames {
                    responses.push(Frame::error_from_request(
                        frame,
                        ErrorCode::EpochStale,
                        &format!("epoch stale: client={}, current={}", client_epoch, epoch),
                        ExtentId(0),
                    ));
                }
                return responses;
            }
            if pre_view.is_epoch_sealed(epoch) {
                let extent_id = pre_view
                    .last_immutable_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                for frame in frames {
                    responses.push(Frame::error_from_request(
                        frame,
                        ErrorCode::EpochSealed,
                        "epoch is sealed",
                        extent_id,
                    ));
                }
                return responses;
            }
            if pre_view.primary_replica_at(epoch).is_none() {
                let extent_id = pre_view
                    .replica
                    .as_ref()
                    .map_or(ExtentId(0), |replica| replica.extent_id);
                for frame in frames {
                    responses.push(Frame::error_from_request(
                        frame,
                        ErrorCode::NotPrimary,
                        "this extent node is not the stream primary",
                        extent_id,
                    ));
                }
                return responses;
            }
            drop(pre_view);

            let batch_len = frames.len() as u64;
            let mut leader = match stream.try_acquire_leader(batch_len) {
                Ok(g) => g,
                Err(_) => {
                    for frame in frames {
                        let (offset_span, timestamp_ms, sequence) = match frame.variable_header {
                            VariableHeader::Append {
                                offset_span,
                                timestamp_ms,
                                sequence,
                                ..
                            } => (offset_span, timestamp_ms, sequence),
                            _ => (1, 0, EntrySequence::NONE),
                        };
                        let job = AppendJob {
                            request_id: frame.request_id(),
                            stream_id,
                            epoch,
                            entry_count: 0,
                            offset_span,
                            timestamp_ms,
                            sequence,
                            sequences: Vec::new(),
                            payload: frame.payload.clone().unwrap_or_default(),
                            response_tx: response_tx.cloned(),
                            received_at,
                        };
                        let _ = stream.job_tx().send(StreamJob::Append(job));
                    }
                    return responses;
                }
            };

            // FAST PATH: Active single writer (prev == 0). Load `StreamView` ONCE.
            let mut view = stream.view_full();
            if view.is_epoch_sealed(epoch) {
                let extent_id = view
                    .last_immutable_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                for frame in frames {
                    let err = Frame::error_from_request(
                        frame,
                        ErrorCode::EpochSealed,
                        "epoch is sealed",
                        extent_id,
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                    } else {
                        responses.push(err);
                    }
                }
                (epoch, leader.finish())
            } else if let Some(replica) = view.primary_replica_at(epoch).cloned() {
                if view.deferred_successor.is_some()
                    && leader.with_state_mut(|state| {
                        self.try_resume_deferred_successor_on_stream(stream_id, stream, state)
                    })
                {
                    view = stream.view_full();
                }
                let (sealed_err_code, sealed_err_msg) =
                    self.classify_immutable_append_error_view(&view);
                let max_cap = (view.max_extent_capacity as usize)
                    .min(common::types::max_framed_append_bytes(0));
                let ts_type = view.timestamp_type;
                let trim_offset = view.trim_offset;
                let mut log_append_ts = None;
                let is_standalone = replica.is_standalone();
                let uses_journal = view.storage_class.uses_journal();
                let needs_ack_queue = !is_standalone || uses_journal;

                let mut deferred_errors: SmallVec<[Box<Frame>; 4]> = SmallVec::new();
                let mut batch_arena_slice: Option<Bytes> = None;
                let mut batch_total_span = 0u32;
                let mut reservation = None;
                let mut batch_journal_res: Option<journal::JournalReservation<'_>> = None;
                let mut journal_submit_failed = false;

                let active_res: Result<(), StorageError> = leader.with_state_mut(|state| {
                    let Some(eid) = state.active_writer_mut().map(|w| w.id) else {
                        return Err(common::errors::InternalSnafu {
                            message: format!("stream {}: no active extent", stream.id),
                        }
                        .build());
                    };
                    let mut deferred = state.active_writer_mut().unwrap().begin_deferred_batch();

                    for (frame_idx, frame) in frames.iter().enumerate() {
                        let request_id = frame.request_id();
                        let (offset_span, req_ts) = match frame.variable_header {
                            VariableHeader::Append {
                                offset_span,
                                timestamp_ms,
                                ..
                            } => (offset_span, timestamp_ms),
                            _ => (1, 0),
                        };
                        let payload_bytes: &[u8] = frame.payload.as_deref().unwrap_or(&[]);
                        let payload_len = payload_bytes.len();

                        if offset_span == 0 {
                            deferred_errors.push(Box::new(Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                ExtentId(0),
                                ErrorCode::InvalidRequest,
                                "Append requires offset_span >= 1",
                            )));
                            continue;
                        }

                        if extent_full {
                            failed_frames.push(FailedFrame {
                                request_id,
                                offset_span,
                                timestamp_ms: req_ts,
                                payload: frame.payload.clone().unwrap_or_default(),
                            });
                            continue;
                        }

                        if max_cap > 0
                            && crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len)
                                > max_cap
                        {
                            deferred_errors.push(Box::new(Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                ExtentId(0),
                                ErrorCode::PayloadTooLarge,
                                "payload exceeds extent or RPC capacity",
                            )));
                            continue;
                        }

                        // One ForwardBatch per writer turn. Only charge once a new
                        // entry survives validation; unused upper-bound bytes are refunded.
                        if view.has_secondaries()
                            && reservation
                                .get_or_insert_with(|| {
                                    let bytes: usize = frames[frame_idx..]
                                        .iter()
                                        .filter_map(|f| {
                                            if f.offset_span() == 0 {
                                                return None;
                                            }
                                            let framed = f
                                                .payload
                                                .as_ref()
                                                .map_or(0, Bytes::len)
                                                .saturating_add(crate::extent::ENTRY_HEADER_SIZE);
                                            (max_cap == 0 || framed <= max_cap).then_some(framed)
                                        })
                                        .sum();
                                    view.reserve_forward(bytes)
                                })
                                .is_err()
                        {
                            // The unaccepted suffix must not overtake its denied head.
                            for pending in &frames[frame_idx..] {
                                deferred_errors.push(Box::new(Self::admission_error(
                                    stream,
                                    pending.request_id(),
                                    epoch,
                                )));
                            }
                            break;
                        }
                        let frame_journal_res = if uses_journal {
                            let raw_len =
                                crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len);
                            let single_enc =
                                journal::JournalRecord::append_entries_encoded_len(raw_len, 0);
                            match self.reserve_journal_bytes(single_enc, single_enc) {
                                Ok(r) => Some(r),
                                Err((code, msg)) => {
                                    deferred_errors.push(Box::new(Frame::append_ack_error(
                                        request_id,
                                        stream_id,
                                        epoch,
                                        ExtentId(0),
                                        code,
                                        &msg,
                                    )));
                                    continue;
                                }
                            }
                        } else {
                            None
                        };

                        let effective_ts = match ts_type {
                            TimestampType::LogAppendTime => {
                                *log_append_ts.get_or_insert_with(|| stream.next_timestamp_ms())
                            }
                            TimestampType::CreateTime => req_ts,
                        };

                        let append_res = state.active_writer_mut().unwrap().append_entry_deferred(
                            &mut deferred,
                            payload_bytes,
                            offset_span,
                            effective_ts,
                        );
                        match append_res {
                            Ok(result) => {
                                if let Some(jr) = frame_journal_res {
                                    match &mut batch_journal_res {
                                        Some(existing) => existing.merge(jr),
                                        None => batch_journal_res = Some(jr),
                                    }
                                }
                                if ts_type == TimestampType::CreateTime {
                                    stream.raise_timestamp_floor(result.timestamp_ms);
                                }
                                batch_total_span += result.offset_span;
                                entries.push(BatchEntry {
                                    request_id,
                                    offset: result.offset,
                                    offset_span: result.offset_span,
                                    byte_pos: result.byte_pos,
                                    timestamp_ms: result.timestamp_ms,
                                    payload_len,
                                    extent_id: eid,
                                });
                            }
                            Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                                deferred_errors.push(Box::new(Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    extent_id,
                                    sealed_err_code,
                                    sealed_err_msg,
                                )));
                            }
                            Err(StorageError::ExtentFull { .. }) => {
                                extent_full = true;
                                failed_frames.push(FailedFrame {
                                    request_id,
                                    offset_span,
                                    timestamp_ms: req_ts,
                                    payload: frame.payload.clone().unwrap_or_default(),
                                });
                            }
                            Err(e) => {
                                deferred_errors.push(Box::new(Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    e.wire_error_code(),
                                    &e.to_string(),
                                )));
                            }
                        }
                    }

                    let writer = state.active_writer_mut().unwrap();
                    writer.publish_deferred(deferred);
                    if needs_ack_queue && !entries.is_empty() {
                        let first_byte_pos = entries[0].byte_pos;
                        let last = entries.last().unwrap();
                        let end_byte_pos = last.byte_pos
                            + crate::extent::ENTRY_HEADER_SIZE as u64
                            + last.payload_len as u64;
                        batch_arena_slice =
                            Some(writer.committed_slice(first_byte_pos, end_byte_pos));
                    }

                    // Initialize AckQueue BEFORE submitting to the local journal so fast
                    // `on_journal_durable` callbacks never observe `ack_queue == None`.
                    if needs_ack_queue && !entries.is_empty() {
                        let _ = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
                    }

                    // Submit pre-reserved journal records BEFORE enqueueing PendingAcks
                    // so failures fail closed cleanly.
                    if uses_journal && !entries.is_empty() {
                        let batch_extent_id = entries[0].extent_id;
                        let submit_res = if let Some(journal_res) = batch_journal_res.take() {
                            let mut j_recs = Vec::with_capacity(4);
                            let raw_slice = batch_arena_slice.clone().unwrap_or_default();
                            self.push_chunked_journal_append_records(
                                &mut j_recs,
                                stream_id,
                                epoch,
                                batch_extent_id,
                                entries[0].offset.0,
                                entries[0].byte_pos,
                                &raw_slice,
                                entries.len() as u32,
                                &[],
                            )
                            .and_then(|()| self.submit_journal_reserved(journal_res, j_recs))
                        } else {
                            Err((
                                ErrorCode::InternalError,
                                "missing journal reservation for JournalS3 batch".to_string(),
                            ))
                        };
                        if let Err((code, msg)) = submit_res {
                            journal_submit_failed = true;
                            for entry in &entries {
                                deferred_errors.push(Box::new(Frame::append_ack_error(
                                    entry.request_id,
                                    stream_id,
                                    epoch,
                                    entry.extent_id,
                                    code,
                                    &msg,
                                )));
                            }
                        }
                    }
                    Ok(())
                });

                for err in deferred_errors {
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(*err);
                    } else {
                        responses.push(*err);
                    }
                }
                if let Err(e) = active_res {
                    for frame in frames {
                        let err = Frame::append_ack_error(
                            frame.request_id(),
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::InternalError,
                            &e.to_string(),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                        } else {
                            responses.push(err);
                        }
                    }
                }

                if !entries.is_empty() && !journal_submit_failed {
                    let total_bytes: u64 = entries.iter().map(|e| e.payload_len as u64).sum();
                    self.metrics
                        .record_primary_append(entries.len() as u64, total_bytes);

                    if !needs_ack_queue {
                        for entry in &entries {
                            let ack = Frame::new(
                                VariableHeader::AppendAck {
                                    request_id: entry.request_id,
                                    stream_id,
                                    epoch,
                                    extent_id: entry.extent_id,
                                    offset: entry.offset,
                                    offset_span: entry.offset_span,
                                    timestamp_ms: entry.timestamp_ms,
                                    trim_offset,
                                },
                                None,
                            );
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(ack);
                            } else {
                                responses.push(ack);
                            }
                            if let Some(rx_at) = received_at {
                                self.metrics.latency.record_standalone(
                                    stream_id,
                                    epoch,
                                    rx_at.elapsed(),
                                );
                            }
                        }
                    } else {
                        if let Some(resp_tx) = response_tx {
                            let aq = stream.init_ack_queue(
                                epoch,
                                replica.required_secondary_acks(),
                                self.replication_timeout,
                            );
                            let now = Instant::now();
                            let local_elapsed =
                                received_at.map(|rx_at| now.saturating_duration_since(rx_at));
                            for entry in &entries {
                                if let Some(d) = local_elapsed {
                                    self.metrics.latency.record(
                                        EnLatencyPhase::PrimaryAppendLocal,
                                        stream_id,
                                        epoch,
                                        d,
                                    );
                                }
                                aq.enqueue(PendingAck {
                                    request_id: entry.request_id,
                                    stream_id,
                                    response_tx: resp_tx.clone(),
                                    assigned_offset: entry.offset.0
                                        + (entry.offset_span - 1) as u64,
                                    override_base_offset: None,
                                    entry_count: 0,
                                    offset_span: entry.offset_span,
                                    timestamp_ms: entry.timestamp_ms,
                                    timestamp_type: ts_type,
                                    trim_offset,
                                    extent_id: entry.extent_id,
                                    epoch,
                                    created_at: now,
                                    received_at,
                                });
                            }
                            if uses_journal {
                                aq.try_drain_quorum();
                            }
                        }
                        if view.has_secondaries() {
                            let batch_extent_id = entries[0].extent_id;
                            let forward_batch = Frame::new(
                                VariableHeader::ForwardBatch {
                                    stream_id,
                                    extent_id: batch_extent_id,
                                    epoch,
                                    start_offset: entries[0].offset,
                                    start_byte_pos: entries[0].byte_pos,
                                    entry_count: entries.len() as u32,
                                    offset_span: batch_total_span,
                                    sequences: Vec::new(),
                                },
                                batch_arena_slice,
                            );
                            let mut permits = reservation
                                .take()
                                .expect("new entries have a reservation")
                                .expect("denied entries cannot be published");
                            stream.forward_reserved(
                                &view,
                                batch_extent_id,
                                Some(epoch),
                                forward_batch,
                                &mut permits,
                            );
                        }
                    }
                }

                if extent_full {
                    (epoch, Some(leader.into_owned()))
                } else {
                    (epoch, leader.finish())
                }
            } else {
                let extent_id = view.replica.as_ref().map_or(ExtentId(0), |ri| ri.extent_id);
                for frame in frames {
                    let err = if client_epoch != Epoch(0) && client_epoch != view.epoch {
                        Frame::error_from_request(
                            frame,
                            ErrorCode::EpochStale,
                            &format!(
                                "epoch stale: client={}, current={}",
                                client_epoch, view.epoch
                            ),
                            ExtentId(0),
                        )
                    } else {
                        Frame::error_from_request(
                            frame,
                            ErrorCode::NotPrimary,
                            "this extent node is not the stream primary",
                            extent_id,
                        )
                    };
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                    } else {
                        responses.push(err);
                    }
                }
                (epoch, leader.finish())
            }
        };
        // Pin guard dropped — safe to .await.

        if extent_full {
            let Some(mut leader) = leader_opt else {
                return responses;
            };
            let stream = std::sync::Arc::clone(leader.stream());
            let mut seal_outcomes: SmallVec<[SealOutcome; 1]> = SmallVec::new();
            let mut cursor = 0usize;

            leader.with_state_mut(|state| {
                while cursor < failed_frames.len() {
                    state.require_entry(failed_frames[cursor].payload.len());
                    let outcome =
                        self.seal_and_create_on_stream(&stream, state, SealReason::ExtentFull);
                    match outcome {
                        SealOutcome::RolledOver(_) => {
                            seal_outcomes.push(outcome);
                        }
                        SealOutcome::SealedOnly {
                            sealed_extent_id, ..
                        } => {
                            seal_outcomes.push(outcome);
                            let (err_code, err_msg) = self.sealed_only_append_error();
                            for ff in &failed_frames[cursor..] {
                                let err = Frame::append_ack_error(
                                    ff.request_id,
                                    stream_id,
                                    epoch,
                                    sealed_extent_id,
                                    err_code,
                                    err_msg,
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                } else {
                                    responses.push(err);
                                }
                            }
                            break;
                        }
                        SealOutcome::Skipped | SealOutcome::DownstreamBusy => {
                            let (err_code, err_msg) =
                                if matches!(outcome, SealOutcome::DownstreamBusy) {
                                    Self::admission_failure(&stream)
                                } else if stream.is_epoch_sealed(epoch) {
                                    (ErrorCode::EpochSealed, "epoch is sealed")
                                } else {
                                    (
                                        ErrorCode::EpochSealed,
                                        "extent full: eviction blocked, seal required",
                                    )
                                };
                            for ff in &failed_frames[cursor..] {
                                let err = Frame::append_ack_error(
                                    ff.request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    err_code,
                                    err_msg,
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                } else {
                                    responses.push(err);
                                }
                            }
                            break;
                        }
                    }

                    let mut retry_full_at: Option<usize> = None;
                    let mut denied = false;
                    for (offset, ff) in failed_frames[cursor..].iter().enumerate() {
                        let (resp, outcome) = self.do_append_and_respond(
                            &stream,
                            state,
                            ff.request_id,
                            stream_id,
                            epoch,
                            ff.offset_span,
                            ff.timestamp_ms,
                            EntrySequence::NONE,
                            ff.payload.clone(),
                            response_tx.cloned(),
                            received_at,
                        );
                        if let Some(frame) = resp {
                            responses.push(frame);
                        }
                        match outcome {
                            AppendOutcome::DownstreamDenied => {
                                // The unaccepted suffix must not overtake its denied head.
                                for pending in &failed_frames[cursor + offset + 1..] {
                                    let err =
                                        Self::admission_error(&stream, pending.request_id, epoch);
                                    if let Some(tx) = response_tx {
                                        let _ = tx.try_send(err);
                                    } else {
                                        responses.push(err);
                                    }
                                }
                                denied = true;
                                break;
                            }
                            AppendOutcome::ExtentFull => {
                                if offset == 0 {
                                    let err = Frame::append_ack_error(
                                        ff.request_id,
                                        stream_id,
                                        epoch,
                                        ExtentId(0),
                                        ErrorCode::PayloadTooLarge,
                                        "payload exceeds extent capacity after seal and retry",
                                    );
                                    if let Some(tx) = response_tx {
                                        let _ = tx.try_send(err);
                                    } else {
                                        responses.push(err);
                                    }
                                    // Keep the slice base fixed: offset advances on continue.
                                    continue;
                                }
                                retry_full_at = Some(cursor + offset);
                                break;
                            }
                            AppendOutcome::Completed => {}
                        }
                    }

                    if denied {
                        break;
                    }
                    if let Some(idx) = retry_full_at {
                        cursor = idx;
                    } else {
                        break;
                    }
                }
            });

            if leader.release_own_slots() {
                let batch_seals = self.drain_follower_jobs_on_stream(leader);
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            for outcome in &seal_outcomes {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
            return responses;
        }

        // ── Normal path: drain followers if any arrived ──
        if let Some(leader) = leader_opt {
            let batch_seals = self.drain_follower_jobs_on_stream(leader);
            for outcome in &batch_seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
        }

        responses
    }
}
