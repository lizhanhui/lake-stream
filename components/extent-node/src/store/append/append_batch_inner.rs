use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, TimestampType};
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::{AppendOutcome, SingleAppendReq};
use crate::ack_queue::PendingAck;
use crate::metrics::EnLatencyPhase;
use crate::producer_state::{ProducerBatchOverlay, SequenceCheck, unix_now_ms};
use crate::store::{AppendJob, ExtentNodeStore, JournalAppendSlice, StreamJob};
use crate::stream::{OwnedLeaderGuard, ProducerRecordWrite, SealOutcome, SealReason};

impl ExtentNodeStore {
    /// Optimized batch append: all frames share the same stream_id/epoch.
    ///
    /// Amortizes map lookups, leader election, `StreamView` load (once per batch,
    /// 0 atomic RMWs), `Fanout::reserve`, and `ForwardBatch` creation — including
    /// pipelined idempotent/sequenced `Append`s via a per-turn [`ProducerBatchOverlay`].
    #[fastrace::trace(name = "en.append_batch")]
    pub(crate) async fn handle_append_batch_inner(
        &self,
        frames: &[Frame],
        response_tx: Option<&Sender<Frame>>,
    ) -> Vec<Frame> {
        debug_assert!(
            frames
                .iter()
                .try_fold(0u32, |acc, f| acc.checked_add(f.offset_span()))
                .is_some()
        );
        let received_at = self.metrics.latency.histograms_enabled().then(Instant::now);
        let stream_id = frames[0].stream_id();

        struct BatchEntry {
            frame_idx: usize,
            request_id: u32,
            offset: Offset,
            offset_span: u32,
            byte_pos: u64,
            timestamp_ms: u64,
            payload_len: usize,
            extent_id: ExtentId,
            sequence: EntrySequence,
        }
        struct FailedFrame {
            request_id: u32,
            offset_span: u32,
            timestamp_ms: u64,
            sequence: EntrySequence,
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
            if pre_view.writer_token != 0
                && frames
                    .iter()
                    .any(|f| !pre_view.writer_token_matches(f.writer_token()))
            {
                let expected = pre_view.writer_token;
                for frame in frames {
                    responses.push(Frame::error_from_request(
                        frame,
                        ErrorCode::WriterFenced,
                        &format!(
                            "managed WAL writer token mismatch: client={}, current={}",
                            frame.writer_token(),
                            expected
                        ),
                        ExtentId(0),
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
                            writer_token: frame.writer_token(),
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
            if view.writer_token != 0
                && frames
                    .iter()
                    .any(|f| !view.writer_token_matches(f.writer_token()))
            {
                let expected = view.writer_token;
                for frame in frames {
                    let err = Frame::error_from_request(
                        frame,
                        ErrorCode::WriterFenced,
                        &format!(
                            "managed WAL writer token mismatch: client={}, current={}",
                            frame.writer_token(),
                            expected
                        ),
                        ExtentId(0),
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                    } else {
                        responses.push(err);
                    }
                }
                (epoch, leader.finish())
            } else if view.is_epoch_sealed(epoch) {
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
            } else if let Some(replica) = view.primary_replica_at(epoch).map(|r| r.write_replica())
            {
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
                let any_seq_enabled = frames.iter().any(|f| {
                    matches!(
                        f.variable_header,
                        VariableHeader::Append { sequence, .. } if sequence.is_enabled()
                    )
                });
                let now_ms = if any_seq_enabled { unix_now_ms() } else { 0 };
                let is_standalone = replica.is_standalone();
                let uses_journal = view.storage_class.uses_journal();
                let needs_ack_queue = !is_standalone || uses_journal;

                enum DeferredNonSuccess {
                    Error {
                        frame_idx: usize,
                        frame: Box<Frame>,
                    },
                    Duplicate {
                        frame_idx: usize,
                        request_id: u32,
                        extent_id: ExtentId,
                        base_offset: u64,
                        last_offset: u64,
                        offset_span: u32,
                        timestamp_ms: u64,
                        in_turn: bool,
                    },
                }
                impl DeferredNonSuccess {
                    fn frame_idx(&self) -> usize {
                        match self {
                            Self::Error { frame_idx, .. } | Self::Duplicate { frame_idx, .. } => {
                                *frame_idx
                            }
                        }
                    }
                }
                let mut deferred_non_success: SmallVec<[DeferredNonSuccess; 4]> = SmallVec::new();
                let mut batch_arena_slice: Option<Bytes> = None;
                let mut batch_total_span = 0u32;
                let mut reservation = None;
                let mut batch_journal_res: Option<journal::JournalReservation<'_>> = None;
                let mut journal_submit_err: Option<(ErrorCode, String)> = None;

                let active_res: Result<(), StorageError> = leader.with_state_mut(|state| {
                    let Some(eid) = state.active_writer_mut().map(|w| w.id) else {
                        return Err(common::errors::InternalSnafu {
                            message: format!("stream {}: no active extent", stream.id),
                        }
                        .build());
                    };
                    let mut deferred = state.active_writer_mut().unwrap().begin_deferred_batch();
                    let mut overlay = ProducerBatchOverlay::default();

                    for (frame_idx, frame) in frames.iter().enumerate() {
                        let request_id = frame.request_id();
                        let (offset_span, req_ts, sequence) = match frame.variable_header {
                            VariableHeader::Append {
                                offset_span,
                                timestamp_ms,
                                sequence,
                                ..
                            } => (offset_span, timestamp_ms, sequence),
                            _ => (1, 0, EntrySequence::NONE),
                        };
                        let payload_bytes: &[u8] = frame.payload.as_deref().unwrap_or(&[]);
                        let payload_len = payload_bytes.len();

                        if offset_span == 0 {
                            deferred_non_success.push(DeferredNonSuccess::Error {
                                frame_idx,
                                frame: Box::new(Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    ErrorCode::InvalidRequest,
                                    "Append requires offset_span >= 1",
                                )),
                            });
                            continue;
                        }

                        if extent_full {
                            failed_frames.push(FailedFrame {
                                request_id,
                                offset_span,
                                timestamp_ms: req_ts,
                                sequence,
                                payload: frame.payload.clone().unwrap_or_default(),
                            });
                            continue;
                        }

                        if sequence.is_enabled() {
                            match stream.check_producer_sequence_with_overlay(
                                state,
                                &overlay,
                                sequence,
                                offset_span,
                                now_ms,
                                self.producer_id_expiration_ms,
                            ) {
                                SequenceCheck::Reject { code, message } => {
                                    deferred_non_success.push(DeferredNonSuccess::Error {
                                        frame_idx,
                                        frame: Box::new(Frame::append_ack_error_with_trim(
                                            request_id,
                                            stream_id,
                                            epoch,
                                            ExtentId(0),
                                            code,
                                            trim_offset,
                                            &message,
                                        )),
                                    });
                                    continue;
                                }
                                SequenceCheck::Duplicate(meta) => {
                                    let in_turn = entries
                                        .first()
                                        .is_some_and(|first| meta.last_offset() >= first.offset.0);
                                    deferred_non_success.push(DeferredNonSuccess::Duplicate {
                                        frame_idx,
                                        request_id,
                                        extent_id: eid,
                                        base_offset: meta.base_offset,
                                        last_offset: meta.last_offset(),
                                        offset_span: meta.offset_span,
                                        timestamp_ms: meta.timestamp_ms,
                                        in_turn,
                                    });
                                    continue;
                                }
                                SequenceCheck::NonIdempotent
                                | SequenceCheck::AcceptNew
                                | SequenceCheck::AcceptNext
                                | SequenceCheck::AcceptEpochBump => {}
                            }
                        }

                        if max_cap > 0
                            && crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len)
                                > max_cap
                        {
                            deferred_non_success.push(DeferredNonSuccess::Error {
                                frame_idx,
                                frame: Box::new(Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    ErrorCode::PayloadTooLarge,
                                    "payload exceeds extent or RPC capacity",
                                )),
                            });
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
                            for (offset, pending) in frames[frame_idx..].iter().enumerate() {
                                deferred_non_success.push(DeferredNonSuccess::Error {
                                    frame_idx: frame_idx + offset,
                                    frame: Box::new(Self::admission_error(
                                        stream,
                                        pending.request_id(),
                                        epoch,
                                    )),
                                });
                            }
                            break;
                        }
                        let frame_journal_res = if uses_journal {
                            let raw_len =
                                crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len);
                            let seq_cnt = usize::from(sequence.is_enabled());
                            let single_enc = journal::JournalRecord::append_entries_encoded_len(
                                raw_len, seq_cnt,
                            );
                            match self.reserve_journal_bytes(single_enc, single_enc) {
                                Ok(r) => Some(r),
                                Err((code, msg)) => {
                                    deferred_non_success.push(DeferredNonSuccess::Error {
                                        frame_idx,
                                        frame: Box::new(Frame::append_ack_error(
                                            request_id,
                                            stream_id,
                                            epoch,
                                            ExtentId(0),
                                            code,
                                            &msg,
                                        )),
                                    });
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
                                if sequence.is_enabled() {
                                    stream.record_producer_speculative_with_overlay(
                                        state,
                                        &mut overlay,
                                        ProducerRecordWrite {
                                            seq: sequence,
                                            base_offset: result.offset.0,
                                            offset_span: result.offset_span,
                                            timestamp_ms: result.timestamp_ms,
                                            now_ms,
                                            expiration_ms: self.producer_id_expiration_ms,
                                        },
                                    );
                                }
                                batch_total_span += result.offset_span;
                                entries.push(BatchEntry {
                                    frame_idx,
                                    request_id,
                                    offset: result.offset,
                                    offset_span: result.offset_span,
                                    byte_pos: result.byte_pos,
                                    timestamp_ms: result.timestamp_ms,
                                    payload_len,
                                    extent_id: eid,
                                    sequence,
                                });
                            }
                            Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                                deferred_non_success.push(DeferredNonSuccess::Error {
                                    frame_idx,
                                    frame: Box::new(Frame::append_ack_error(
                                        request_id,
                                        stream_id,
                                        epoch,
                                        extent_id,
                                        sealed_err_code,
                                        sealed_err_msg,
                                    )),
                                });
                            }
                            Err(StorageError::ExtentFull { .. }) => {
                                extent_full = true;
                                failed_frames.push(FailedFrame {
                                    request_id,
                                    offset_span,
                                    timestamp_ms: req_ts,
                                    sequence,
                                    payload: frame.payload.clone().unwrap_or_default(),
                                });
                            }
                            Err(e) => {
                                deferred_non_success.push(DeferredNonSuccess::Error {
                                    frame_idx,
                                    frame: Box::new(Frame::append_ack_error(
                                        request_id,
                                        stream_id,
                                        epoch,
                                        ExtentId(0),
                                        e.wire_error_code(),
                                        &e.to_string(),
                                    )),
                                });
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

                    // Submit pre-reserved journal records BEFORE committing producer
                    // sequences or enqueueing PendingAcks so failures fail closed cleanly.
                    if uses_journal && !entries.is_empty() {
                        let batch_extent_id = entries[0].extent_id;
                        let submit_res = if let Some(journal_res) = batch_journal_res.take() {
                            let mut j_recs = Vec::with_capacity(4);
                            let j_seqs: Vec<EntrySequence> =
                                if entries.iter().any(|e| e.sequence.is_enabled()) {
                                    entries.iter().map(|e| e.sequence).collect()
                                } else {
                                    Vec::new()
                                };
                            let raw_slice = batch_arena_slice.clone().unwrap_or_default();
                            self.push_chunked_journal_append_records(
                                &mut j_recs,
                                JournalAppendSlice {
                                    stream_id,
                                    epoch,
                                    extent_id: batch_extent_id,
                                    base_offset: entries[0].offset.0,
                                    base_byte_pos: entries[0].byte_pos,
                                    raw_arena_slice: &raw_slice,
                                    entry_count: entries.len() as u32,
                                    sequences: &j_seqs,
                                },
                            )
                            .and_then(|()| self.submit_journal_reserved(journal_res, j_recs))
                        } else {
                            Err((
                                ErrorCode::InternalError,
                                "missing journal reservation for JournalS3 batch".to_string(),
                            ))
                        };
                        if let Err((code, msg)) = submit_res {
                            for entry in &entries {
                                deferred_non_success.push(DeferredNonSuccess::Error {
                                    frame_idx: entry.frame_idx,
                                    frame: Box::new(Frame::append_ack_error(
                                        entry.request_id,
                                        stream_id,
                                        epoch,
                                        entry.extent_id,
                                        code,
                                        &msg,
                                    )),
                                });
                            }
                            journal_submit_err = Some((code, msg));
                        }
                    }

                    if journal_submit_err.is_none() {
                        for entry in &entries {
                            if entry.sequence.is_enabled() {
                                stream.record_producer_committed_with_state(
                                    state,
                                    ProducerRecordWrite {
                                        seq: entry.sequence,
                                        base_offset: entry.offset.0,
                                        offset_span: entry.offset_span,
                                        timestamp_ms: entry.timestamp_ms,
                                        now_ms,
                                        expiration_ms: self.producer_id_expiration_ms,
                                    },
                                );
                            }
                        }
                    }
                    Ok(())
                });

                let journal_submit_failed = journal_submit_err.is_some();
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
                } else {
                    if !entries.is_empty() && !journal_submit_failed {
                        let total_bytes: u64 = entries.iter().map(|e| e.payload_len as u64).sum();
                        self.metrics
                            .record_primary_append(entries.len() as u64, total_bytes);
                        self.record_schedule_ingest(
                            stream,
                            true,
                            entries.len() as u64,
                            total_bytes,
                        );
                    }
                    let committed_slice: &[BatchEntry] =
                        if journal_submit_failed { &[] } else { &entries };
                    let mut c_idx = 0usize;
                    let mut d_iter = deferred_non_success.into_iter().peekable();
                    let mut aq_opt = None;
                    let now = Instant::now();
                    let local_elapsed =
                        received_at.map(|rx_at| now.saturating_duration_since(rx_at));
                    let mut drained_dups = false;

                    while c_idx < committed_slice.len() || d_iter.peek().is_some() {
                        let take_committed = match d_iter.peek() {
                            Some(d) if c_idx < committed_slice.len() => {
                                committed_slice[c_idx].frame_idx < d.frame_idx()
                            }
                            None => true,
                            Some(_) => false,
                        };
                        if take_committed {
                            let entry = &committed_slice[c_idx];
                            c_idx += 1;
                            if !needs_ack_queue {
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
                            } else if let Some(resp_tx) = response_tx {
                                let aq = aq_opt.get_or_insert_with(|| {
                                    stream.init_ack_queue(
                                        epoch,
                                        replica.required_secondary_acks(),
                                        self.replication_timeout,
                                    )
                                });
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
                        } else if let Some(item) = d_iter.next() {
                            match item {
                                DeferredNonSuccess::Error { frame, .. } => {
                                    if let Some(tx) = response_tx {
                                        let _ = tx.try_send(*frame);
                                    } else {
                                        responses.push(*frame);
                                    }
                                }
                                DeferredNonSuccess::Duplicate {
                                    request_id,
                                    extent_id,
                                    base_offset,
                                    last_offset,
                                    offset_span,
                                    timestamp_ms,
                                    in_turn,
                                    ..
                                } => {
                                    if in_turn && let Some((code, ref msg)) = journal_submit_err {
                                        let err = Frame::append_ack_error(
                                            request_id, stream_id, epoch, extent_id, code, msg,
                                        );
                                        if let Some(tx) = response_tx {
                                            let _ = tx.try_send(err);
                                        } else {
                                            responses.push(err);
                                        }
                                        continue;
                                    }
                                    self.metrics.record_idempotent_duplicate();
                                    let already_quorum = (!uses_journal && is_standalone)
                                        || stream.quorum_committed_offset(epoch, false).0
                                            > last_offset;
                                    if already_quorum || response_tx.is_none() {
                                        let ack = Frame::new(
                                            VariableHeader::AppendAck {
                                                request_id,
                                                stream_id,
                                                epoch,
                                                extent_id,
                                                offset: Offset(base_offset),
                                                offset_span,
                                                timestamp_ms,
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
                                    } else if let Some(resp_tx) = response_tx {
                                        let aq = aq_opt.get_or_insert_with(|| {
                                            stream.init_ack_queue(
                                                epoch,
                                                replica.required_secondary_acks(),
                                                self.replication_timeout,
                                            )
                                        });
                                        if let Some(d) = local_elapsed {
                                            self.metrics.latency.record(
                                                EnLatencyPhase::PrimaryAppendLocal,
                                                stream_id,
                                                epoch,
                                                d,
                                            );
                                        }
                                        aq.enqueue(PendingAck {
                                            request_id,
                                            stream_id,
                                            response_tx: resp_tx.clone(),
                                            assigned_offset: last_offset,
                                            override_base_offset: Some(base_offset),
                                            entry_count: 0,
                                            offset_span,
                                            timestamp_ms,
                                            timestamp_type: ts_type,
                                            trim_offset,
                                            extent_id,
                                            epoch,
                                            created_at: now,
                                            received_at,
                                        });
                                        drained_dups = true;
                                    }
                                }
                            }
                        }
                    }

                    if (uses_journal || drained_dups)
                        && let Some(aq) = aq_opt
                    {
                        aq.try_drain_quorum();
                    }

                    if needs_ack_queue
                        && !entries.is_empty()
                        && !journal_submit_failed
                        && view.has_secondaries()
                    {
                        let batch_extent_id = entries[0].extent_id;
                        let fwd_seqs = if entries.iter().any(|e| e.sequence.is_enabled()) {
                            entries.iter().map(|e| e.sequence).collect()
                        } else {
                            Vec::new()
                        };
                        let forward_batch = Frame::new(
                            VariableHeader::ForwardBatch {
                                stream_id,
                                extent_id: batch_extent_id,
                                epoch,
                                start_offset: entries[0].offset,
                                start_byte_pos: entries[0].byte_pos,
                                entry_count: entries.len() as u32,
                                offset_span: batch_total_span,
                                sequences: fwd_seqs,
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
                            SingleAppendReq {
                                request_id: ff.request_id,
                                stream_id,
                                epoch,
                                offset_span: ff.offset_span,
                                req_timestamp_ms: ff.timestamp_ms,
                                sequence: ff.sequence,
                                payload: Some(&ff.payload),
                                response_tx,
                                received_at,
                            },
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
