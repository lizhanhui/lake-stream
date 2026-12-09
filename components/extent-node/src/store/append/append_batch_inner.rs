use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, TimestampType};
use fastant::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use crate::ack_queue::PendingAck;
use crate::producer_state::{SequenceCheck, unix_now_ms};
use crate::store::{AppendJob, ExtentNodeStore};
use crate::stream::{SealOutcome, SealReason};

impl ExtentNodeStore {
    /// Optimized batch append: all frames share the same stream_id/epoch.
    ///
    /// Amortizes map lookups (3N → 3), leader elections (N → 1),
    /// ReplicaInfo access (N clones → 0, borrow within guard), and
    /// atomic operations (2N → 2).
    ///
    /// Pin guards are scoped in blocks so they're dropped before `.await` points
    /// (papaya pin guards are non-Send).
    #[fastrace::trace(name = "en.append_batch")]
    pub(crate) async fn handle_append_batch_inner(
        &self,
        frames: &[Frame],
        response_tx: Option<&Sender<Frame>>,
    ) -> Vec<Frame> {
        let stream_id = frames[0].stream_id();

        struct BatchEntry {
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
        let (epoch, batch_len) = {
            let _transition = self.role_transition.read().unwrap();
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

            let epoch = stream.epoch();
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
            if stream.is_epoch_sealed(epoch) {
                let extent_id = stream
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

            if self.primary_replica_at(stream_id, epoch).is_none() {
                let extent_id = self
                    .replicas
                    .pin()
                    .get(&stream_id)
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

            let batch_len = frames.len() as u64;
            let prev = stream.in_flight().fetch_add(batch_len, Ordering::Acquire);

            if prev > 0 {
                // SLOW PATH: active writer exists. Push all as AppendJobs.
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
                    };
                    let _ = stream.job_tx().send(job);
                }
                return responses; // All deferred — empty responses.
            }

            // FAST PATH: I'm the active writer (prev == 0).
            if stream.has_deferred_successor() {
                let _ = self.try_resume_deferred_successor_on_stream(stream_id, stream);
            }
            let (sealed_err_code, sealed_err_msg) = self.classify_immutable_append_error(stream);
            let (_, max_cap, _) = stream.capacity_bounds();
            let ts_type = stream.timestamp_type();
            let trim_offset = stream.trim_offset();
            let log_append_ts = match ts_type {
                TimestampType::LogAppendTime => stream.next_timestamp_ms(),
                TimestampType::CreateTime => 0,
            };
            let any_seq_enabled = frames.iter().any(|f| {
                matches!(
                    f.variable_header,
                    VariableHeader::Append { sequence, .. } if sequence.is_enabled()
                )
            });
            let now_ms = if any_seq_enabled { unix_now_ms() } else { 0 };
            let primary_ri = self.primary_replica_at(stream_id, epoch);
            let mut batch_arena_slice: Option<Bytes> = None;
            let mut batch_total_span = 0u32;
            let active_res = stream.with_mutable_extent(|extent| {
                let eid = extent.id;
                let mut writer = extent.writer();
                for frame in frames {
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
                    let payload = frame.payload.clone().unwrap_or_default();
                    let payload_len = payload.len();

                    if extent_full {
                        failed_frames.push(FailedFrame {
                            request_id,
                            offset_span,
                            timestamp_ms: req_ts,
                            sequence,
                            payload,
                        });
                        continue;
                    }

                    if sequence.is_enabled() {
                        match stream.check_producer_sequence(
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
                                } else {
                                    responses.push(err);
                                }
                                continue;
                            }
                            SequenceCheck::Duplicate(meta) => {
                                self.metrics
                                    .idempotent_duplicates_total
                                    .fetch_add(1, Ordering::Relaxed);
                                let last_off = meta.last_offset();
                                let standalone =
                                    primary_ri.as_ref().is_none_or(|r| r.is_standalone());
                                let already_quorum = standalone
                                    || stream.quorum_committed_offset(epoch, false).0 > last_off;
                                if already_quorum || response_tx.is_none() {
                                    let ack = Frame::new(
                                        VariableHeader::AppendAck {
                                            request_id,
                                            stream_id,
                                            epoch,
                                            extent_id: eid,
                                            offset: Offset(meta.base_offset),
                                            offset_span: meta.offset_span,
                                            timestamp_ms: meta.timestamp_ms,
                                            trim_offset,
                                        },
                                        None,
                                    );
                                    if let Some(tx) = response_tx {
                                        let _ = tx.try_send(ack);
                                    } else {
                                        responses.push(ack);
                                    }
                                } else if let (Some(resp_tx), Some(ri)) =
                                    (response_tx, primary_ri.as_ref())
                                {
                                    let aq = stream.init_ack_queue(
                                        epoch,
                                        ri.required_secondary_acks(),
                                        self.replication_timeout,
                                    );
                                    aq.enqueue(PendingAck {
                                        request_id,
                                        stream_id,
                                        response_tx: resp_tx.clone(),
                                        assigned_offset: last_off,
                                        override_base_offset: Some(meta.base_offset),
                                        entry_count: 0,
                                        offset_span: meta.offset_span,
                                        timestamp_ms: meta.timestamp_ms,
                                        timestamp_type: ts_type,
                                        trim_offset,
                                        extent_id: eid,
                                        epoch,
                                        created_at: Instant::now(),
                                    });
                                    let mut inner = aq.lock_inner();
                                    inner.receive_pending();
                                    inner.drain_quorum();
                                }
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
                            > max_cap as usize
                    {
                        let err = Frame::append_ack_error(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::PayloadTooLarge,
                            "payload exceeds max_extent_capacity",
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                        } else {
                            responses.push(err);
                        }
                        continue;
                    }

                    let effective_ts = match ts_type {
                        TimestampType::LogAppendTime => log_append_ts,
                        TimestampType::CreateTime => {
                            stream.raise_timestamp_floor(req_ts);
                            req_ts
                        }
                    };

                    match writer.append_entry(payload.clone(), offset_span, effective_ts) {
                        Ok(result) => {
                            if sequence.is_enabled() {
                                stream.record_producer_committed(
                                    sequence,
                                    result.offset.0,
                                    result.offset_span,
                                    result.timestamp_ms,
                                    now_ms,
                                    self.producer_id_expiration_ms,
                                );
                            }
                            batch_total_span = batch_total_span.saturating_add(result.offset_span);
                            entries.push(BatchEntry {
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
                            let err = Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                extent_id,
                                sealed_err_code,
                                sealed_err_msg,
                            );
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(err);
                            } else {
                                responses.push(err);
                            }
                        }
                        Err(StorageError::ExtentFull { .. }) => {
                            extent_full = true;
                            failed_frames.push(FailedFrame {
                                request_id,
                                offset_span,
                                timestamp_ms: req_ts,
                                sequence,
                                payload,
                            });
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
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(err);
                            } else {
                                responses.push(err);
                            }
                        }
                    }
                }
                if !entries.is_empty() {
                    let first_byte_pos = entries[0].byte_pos;
                    let last = entries.last().unwrap();
                    let end_byte_pos = last.byte_pos
                        + crate::extent::ENTRY_HEADER_SIZE as u64
                        + last.payload_len as u64;
                    batch_arena_slice = Some(extent.committed_slice(first_byte_pos, end_byte_pos));
                }
            });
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

            // Process successful entries: metrics, replica info, forwards, ACKs.
            if !entries.is_empty() {
                let total_bytes: u64 = entries.iter().map(|e| e.payload_len as u64).sum();
                self.append_count
                    .fetch_add(entries.len() as u64, Ordering::Relaxed);
                self.bytes_written.fetch_add(total_bytes, Ordering::Relaxed);
                self.metrics
                    .primary_appends_total
                    .fetch_add(entries.len() as u64, Ordering::Relaxed);
                self.metrics
                    .primary_append_bytes_total
                    .fetch_add(total_bytes, Ordering::Relaxed);

                let replica = self.replicas.pin().get(&stream_id).map(Arc::clone);

                match replica.as_ref() {
                    None => {
                        for entry in &entries {
                            let ack = Frame::append_ack_error(
                                entry.request_id,
                                stream_id,
                                epoch,
                                entry.extent_id,
                                ErrorCode::NotPrimary,
                                "this extent node is not the stream primary",
                            );
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(ack);
                            } else {
                                responses.push(ack);
                            }
                        }
                    }
                    Some(ri) if ri.is_primary_at(epoch) => {
                        if ri.is_standalone() {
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
                            }
                        } else {
                            if let Some(resp_tx) = response_tx {
                                let aq = stream.init_ack_queue(
                                    epoch,
                                    ri.required_secondary_acks(),
                                    self.replication_timeout,
                                );
                                let now = Instant::now();
                                for entry in &entries {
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
                                    });
                                }
                            }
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
                            stream.send_forward_batch_with_init(
                                batch_extent_id,
                                epoch,
                                std::iter::once(forward_batch),
                            );
                        }
                    }
                    Some(_) => {
                        for entry in &entries {
                            let ack = Frame::append_ack_error(
                                entry.request_id,
                                stream_id,
                                epoch,
                                entry.extent_id,
                                ErrorCode::NotPrimary,
                                "this extent node is not the stream primary",
                            );
                            if let Some(tx) = response_tx {
                                let _ = tx.try_send(ack);
                            } else {
                                responses.push(ack);
                            }
                        }
                    }
                }
            }

            (epoch, batch_len)
        };
        // Pin guard dropped — safe to .await.

        // ── Extent-full: seal+create, retry failed frames, then drain ──
        if extent_full {
            let mut seal_outcomes: SmallVec<[SealOutcome; 1]> = SmallVec::new();
            let mut cursor = 0usize;

            while cursor < failed_frames.len() {
                let outcome = self.seal_and_create(stream_id, SealReason::ExtentFull);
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
                    SealOutcome::Skipped => {
                        for ff in &failed_frames[cursor..] {
                            let err = Frame::append_ack_error(
                                ff.request_id,
                                stream_id,
                                epoch,
                                ExtentId(0),
                                ErrorCode::EpochSealed,
                                "extent full: eviction blocked, seal required",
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

                let mut just_sealed = true;
                let mut retry_full_at: Option<usize> = None;
                {
                    let guard = self.streams.pin();
                    let Some(stream) = guard.get(&stream_id) else {
                        break;
                    };
                    for (offset, ff) in failed_frames[cursor..].iter().enumerate() {
                        let (resp, retry_full) = self.do_append_and_respond(
                            stream,
                            ff.request_id,
                            stream_id,
                            epoch,
                            ff.offset_span,
                            ff.timestamp_ms,
                            ff.sequence,
                            ff.payload.clone(),
                            response_tx.cloned(),
                        );
                        if let Some(frame) = resp {
                            responses.push(frame);
                        }
                        if retry_full {
                            if just_sealed && offset == 0 {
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
                                cursor += 1;
                                just_sealed = false;
                                continue;
                            }
                            retry_full_at = Some(cursor + offset);
                            break;
                        }
                        just_sealed = false;
                    }
                }

                if let Some(idx) = retry_full_at {
                    cursor = idx;
                } else {
                    break;
                }
            }

            let remaining = {
                let guard = self.streams.pin();
                if let Some(stream) = guard.get(&stream_id) {
                    stream.in_flight().fetch_sub(batch_len, Ordering::Release)
                } else {
                    0
                }
            };

            if remaining > batch_len {
                let batch_seals = self.drain_follower_jobs(stream_id).await;
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            for outcome in &seal_outcomes {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
            return responses;
        }

        // ── Normal path: decrement in_flight and drain followers if any ──
        let remaining = {
            let guard = self.streams.pin();
            if let Some(stream) = guard.get(&stream_id) {
                stream.in_flight().fetch_sub(batch_len, Ordering::Release)
            } else {
                0
            }
        };

        if remaining > batch_len {
            let batch_seals = self.drain_follower_jobs(stream_id).await;
            for outcome in &batch_seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
        }

        responses
    }
}
