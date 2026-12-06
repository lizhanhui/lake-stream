use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, FLAG_SYSTEM_TICK, Offset, StorageClass, StreamId,
    TimestampType,
};
use fastant::Instant;
use log::{debug, info, warn};
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::{AppendJob, ExtentNodeStore, ExtentUpdate};
use crate::ack_queue::{PendingAck, PendingSealBarrier};
use crate::producer_state::{BatchSequencePlan, SequenceCheck, unix_now_ms};
use crate::stream::{SealOutcome, SealReason, Stream, jittered_threshold};

impl ExtentNodeStore {
    /// Handle Append — pipelined group commit with stream-level leader election.
    ///
    /// Uses per-stream `in_flight` counter for leader election:
    /// - `prev == 0`: This thread becomes the active writer (fast path).
    ///   Appends its own payload, then drains any follower jobs from the channel.
    /// - `prev > 0`: An active writer exists. Push an `AppendJob` to the channel
    ///   and return `None` immediately (deferred ACK).
    ///
    /// The active writer handles replication (Forward + PendingAck for RF≥2)
    /// or sends immediate AppendAck (RF=1/standalone) for each job.
    /// On ExtentFull, the leader seals the active extent, creates a new one,
    /// and retries — all transparently within the same leader tenure.
    ///
    /// Pin guards are scoped in blocks so they're dropped before `.await` points
    /// (papaya pin guards are non-Send).
    pub(crate) async fn handle_append(
        &self,
        frame: Frame,
        response_tx: Option<&Sender<Frame>>,
    ) -> Option<Frame> {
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
            extent_full,
            remaining,
            is_tick,
            tick_seal_reason,
            payload,
            request_id,
        ) = {
            let guard = self.streams.pin();
            let stream = match guard.get(&stream_id) {
                Some(s) => s,
                None => {
                    return Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::UnknownStream,
                        &format!("stream {} not found", stream_id),
                        ExtentId(0),
                    ));
                }
            };

            let epoch = stream.epoch();
            if client_epoch != Epoch(0) && client_epoch != epoch {
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochStale,
                    &format!("epoch stale: client={}, current={}", client_epoch, epoch),
                    ExtentId(0),
                ));
            }
            if stream.is_epoch_sealed(epoch) {
                let extent_id = stream
                    .last_sealed_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::ExtentSealed,
                    "epoch is sealed",
                    extent_id,
                ));
            }

            // Only an explicitly registered Primary may mutate stream data. A stream
            // can exist before ReplicaInfo is published when ForwardInitExtent wins
            // the race with RegisterExtent; that state is a lazy Secondary, not a
            // standalone Primary.
            let replica = self.primary_replica_at(stream_id, epoch);
            if replica.is_none() {
                let extent_id = self
                    .replicas
                    .pin()
                    .get(&stream_id)
                    .map_or(ExtentId(0), |ri| ri.extent_id);
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::NotPrimary,
                    "this extent node is not the stream primary",
                    extent_id,
                ));
            }

            let is_tick = batch_entry_count == 0 && (frame.flags() & FLAG_SYSTEM_TICK != 0);
            let prev = stream.in_flight().fetch_add(1, Ordering::Acquire);

            if prev > 0 {
                if is_tick {
                    stream.in_flight().fetch_sub(1, Ordering::Release);
                    return None;
                }
                let job = AppendJob {
                    request_id: frame.request_id(),
                    stream_id,
                    epoch,
                    entry_count: batch_entry_count,
                    offset_span: single_offset_span,
                    timestamp_ms: single_timestamp_ms,
                    sequence: single_sequence,
                    sequences: batch_sequences,
                    payload: frame.payload.clone().unwrap_or_default(),
                    response_tx: response_tx.cloned(),
                };
                let _ = stream.job_tx().send(job);
                return None;
            }

            // FAST PATH: I'm the active writer (prev == 0).

            if is_tick {
                let shrink_threshold = jittered_threshold(stream_id, self.idle_shrink_threshold);
                let flush_threshold = jittered_threshold(stream_id, self.flush_interval);
                let tick_reason = if stream.should_idle_shrink(shrink_threshold) {
                    Some(SealReason::IdleShrink)
                } else if stream.should_time_based_flush(flush_threshold) {
                    Some(SealReason::TimeBasedFlush)
                } else {
                    None
                };
                let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                (
                    epoch,
                    None,
                    false,
                    remaining,
                    true,
                    tick_reason,
                    Bytes::new(),
                    0,
                )
            } else {
                let payload = frame.payload.clone().unwrap_or_default();
                let request_id = frame.request_id();
                let (own_result, extent_full) = if batch_entry_count > 0 {
                    self.do_append_raw_batch_and_respond(
                        stream,
                        request_id,
                        stream_id,
                        epoch,
                        batch_entry_count,
                        &batch_sequences,
                        payload.clone(),
                        response_tx.cloned(),
                    )
                } else {
                    self.do_append_and_respond(
                        stream,
                        request_id,
                        stream_id,
                        epoch,
                        single_offset_span,
                        single_timestamp_ms,
                        single_sequence,
                        payload.clone(),
                        response_tx.cloned(),
                    )
                };
                if extent_full {
                    // Don't decrement in_flight — we're still the leader.
                    // Will decrement after seal+create+retry below.
                    (epoch, own_result, true, 0, false, None, payload, request_id)
                } else {
                    let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                    (
                        epoch, own_result, false, remaining, false, None, payload, request_id,
                    )
                }
            }
        };
        // Pin guard dropped — safe to .await.

        // ── System tick path ──
        if is_tick {
            if remaining > 1 {
                let batch_seals = self.drain_follower_jobs(stream_id).await;
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            if let Some(reason) = tick_seal_reason {
                let outcome = self.seal_and_create(stream_id, reason);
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
            }
            return None;
        }

        // ── Extent-full path: seal+create, retry, then drain ──
        if extent_full {
            let seal_outcome = self.seal_and_create(stream_id, SealReason::ExtentFull);

            // Backpressure or memory budget: active extent was sealed (or already sealed)
            // without a successor. Dispatch ForwardChecksum + FlushRequest immediately and
            // return ExtentSealed carrying the real sealed_extent_id so the client seals via SM.
            if !matches!(seal_outcome, SealOutcome::RolledOver(_)) {
                let effective_extent_id = match seal_outcome {
                    SealOutcome::SealedOnly {
                        sealed_extent_id, ..
                    } => sealed_extent_id,
                    _ => ExtentId(0),
                };
                let remaining = {
                    let guard = self.streams.pin();
                    if let Some(stream) = guard.get(&stream_id) {
                        stream.in_flight().fetch_sub(1, Ordering::Release)
                    } else {
                        0
                    }
                };
                if remaining > 1 {
                    let batch_seals = self.drain_follower_jobs(stream_id).await;
                    for outcome in &batch_seals {
                        self.dispatch_seal_outcome(stream_id, outcome);
                    }
                }
                self.dispatch_seal_outcome(stream_id, &seal_outcome);
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    effective_extent_id,
                    ErrorCode::ExtentSealed,
                    "extent full: eviction blocked, seal required",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return None;
                }
                return Some(err);
            }

            // Re-acquire pin guard for retry on the new extent.
            let mut extra_seals: SmallVec<[SealOutcome; 2]> = SmallVec::new();
            let (mut retry_result, retry_full) = {
                let guard = self.streams.pin();
                match guard.get(&stream_id) {
                    Some(stream) => {
                        if batch_entry_count > 0 {
                            self.do_append_raw_batch_and_respond(
                                stream,
                                request_id,
                                stream_id,
                                epoch,
                                batch_entry_count,
                                &batch_sequences,
                                payload.clone(),
                                response_tx.cloned(),
                            )
                        } else {
                            self.do_append_and_respond(
                                stream,
                                request_id,
                                stream_id,
                                epoch,
                                single_offset_span,
                                single_timestamp_ms,
                                single_sequence,
                                payload.clone(),
                                response_tx.cloned(),
                            )
                        }
                    }
                    None => return None,
                }
            };

            if retry_full {
                if batch_entry_count > 1 {
                    // Batch exceeds a single fresh extent's capacity (e.g. small test extents):
                    // split and append entries sequentially across extent rollovers while still
                    // replying with a single AppendBatchAck.
                    retry_result = self.append_split_raw_batch(
                        request_id,
                        stream_id,
                        epoch,
                        batch_entry_count,
                        &batch_sequences,
                        &payload,
                        response_tx,
                        &mut extra_seals,
                    );
                } else {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::InternalError,
                        "payload exceeds extent capacity after seal and retry",
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        retry_result = None;
                    } else {
                        retry_result = Some(err);
                    }
                }
            }

            let remaining = {
                let guard = self.streams.pin();
                match guard.get(&stream_id) {
                    Some(stream) => stream.in_flight().fetch_sub(1, Ordering::Release),
                    None => return None,
                }
            };

            if remaining > 1 {
                let batch_seals = self.drain_follower_jobs(stream_id).await;
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            self.dispatch_seal_outcome(stream_id, &seal_outcome);
            for outcome in &extra_seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
            return retry_result;
        }

        // ── Normal path: drain followers if any arrived ──
        if remaining > 1 {
            let batch_seals = self.drain_follower_jobs(stream_id).await;
            for outcome in &batch_seals {
                self.dispatch_seal_outcome(stream_id, outcome);
            }
        }

        own_result
    }

    /// Perform a single append via the stream's active extent and handle replication / ACK.
    ///
    /// Returns `(Option<Frame>, bool)`:
    /// - Option<Frame>: response frame (None if deferred or sent via channel)
    /// - bool: whether ExtentFull occurred (caller should trigger proactive seal)
    ///
    /// Forward frames are pushed **inline** into the stream's cached per-secondary
    /// mpsc channels, while the leader still holds `in_flight > 0`. This guarantees
    /// FIFO ordering — no subsequent leader can push frames before us.
    ///
    /// When response_tx is Some, success ACKs are sent via the channel and the
    /// Frame return is None. When response_tx is None, success ACKs are returned
    /// as Some(Frame).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn do_append_and_respond(
        &self,
        stream: &Stream,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        offset_span: u32,
        req_timestamp_ms: u64,
        sequence: EntrySequence,
        payload: Bytes,
        response_tx: Option<Sender<Frame>>,
    ) -> (Option<Frame>, bool) {
        if offset_span == 0 {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InternalError,
                "Append requires offset_span >= 1",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }

        let _transition = self.role_transition.read().unwrap();
        let replica = self.primary_replica_at(stream_id, epoch);
        let replica = match replica {
            Some(ri) => ri,
            replica => {
                let extent_id = replica.as_ref().map_or(ExtentId(0), |ri| ri.extent_id);
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    extent_id,
                    ErrorCode::NotPrimary,
                    "this extent node is not the stream primary",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return (None, false);
                }
                return (Some(err), false);
            }
        };

        let ts_type = stream.timestamp_type();
        let trim_offset = stream.trim_offset();
        let now_ms = if sequence.is_enabled() {
            unix_now_ms()
        } else {
            0
        };

        // Inline idempotent producer sequence check before touching the active extent.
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
                        return (None, false);
                    }
                    return (Some(err), false);
                }
                SequenceCheck::Duplicate(meta) => {
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    let dup_extent_id = stream.active_extent_id().unwrap_or(replica.extent_id);
                    let last_offset = meta.last_offset();
                    let already_quorum = replica.is_standalone()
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
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, false);
                        }
                        return (Some(ack), false);
                    }
                    if let Some(ref resp_tx) = response_tx {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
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
                            created_at: Instant::now(),
                        });
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        inner.drain_quorum();
                    }
                    return (None, false);
                }
                SequenceCheck::NonIdempotent
                | SequenceCheck::AcceptNew
                | SequenceCheck::AcceptNext
                | SequenceCheck::AcceptEpochBump => {}
            }
        }

        let payload_len = payload.len();
        let (_, max_cap, _) = stream.capacity_bounds();
        if max_cap > 0
            && crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len) > max_cap as usize
        {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InternalError,
                "payload exceeds max_extent_capacity",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }
        let payload_for_forward = payload.clone();
        let timestamp_ms = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => {
                stream.raise_timestamp_floor(req_timestamp_ms);
                req_timestamp_ms
            }
        };

        // Write locally via single-writer append on the active extent.
        let (append_result, extent_id) =
            match stream.try_append_active(payload, offset_span, timestamp_ms) {
                Ok(r) => r,
                Err(StorageError::ExtentSealed { extent_id, .. }) => {
                    if stream.has_deferred_successor()
                        && self.try_resume_deferred_successor_on_stream(stream_id, stream)
                        && let Ok(r) = stream.try_append_active(
                            payload_for_forward.clone(),
                            offset_span,
                            timestamp_ms,
                        )
                    {
                        r
                    } else {
                        let err = Frame::append_ack_error(
                            request_id,
                            stream_id,
                            epoch,
                            extent_id,
                            ErrorCode::ExtentSealed,
                            "extent is sealed",
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return (None, false);
                        }
                        return (Some(err), false);
                    }
                }
                Err(StorageError::ExtentFull { .. }) => {
                    return (None, true);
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
                        return (None, false);
                    }
                    return (Some(err), false);
                }
            };

        let offset = append_result.offset;
        let last_offset = offset.0 + (append_result.offset_span - 1) as u64;

        // Commit into ProducerStateTable ONLY AFTER active extent append succeeds.
        if sequence.is_enabled() {
            stream.record_producer_committed(
                sequence,
                offset.0,
                append_result.offset_span,
                append_result.timestamp_ms,
                now_ms,
                self.producer_id_expiration_ms,
            );
        }

        // Update metrics counters.
        self.append_count.fetch_add(1, Ordering::Relaxed);
        self.bytes_written
            .fetch_add(payload_len as u64, Ordering::Relaxed);
        self.metrics
            .primary_appends_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .primary_append_bytes_total
            .fetch_add(payload_len as u64, Ordering::Relaxed);

        if replica.is_standalone() {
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
            if let Some(tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, false)
            } else {
                (Some(ack), false)
            }
        } else {
            // Enqueue PendingAck BEFORE pushing Forward so Secondary's Watermark
            // can never race ahead of `aq.enqueue()` and leave PendingAck stranded.
            if let Some(ref resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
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
                    created_at: Instant::now(),
                });
            }

            if stream.has_secondaries() {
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
                    Some(payload_for_forward),
                );
                self.send_forward_with_init(stream, forward_frame);
            }

            (None, false)
        }
    }

    /// Perform a contiguous `AppendBatch` write (universal 16-byte entry framing) into
    /// the active extent, forward a single zero-copy `ForwardBatch` to secondaries, and
    /// enqueue a single batch `PendingAck` (or send `AppendBatchAck` immediately for RF=1).
    #[allow(clippy::too_many_arguments)]
    fn do_append_raw_batch_and_respond(
        &self,
        stream: &Stream,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: Bytes,
        response_tx: Option<Sender<Frame>>,
    ) -> (Option<Frame>, bool) {
        if entry_count == 0 {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InternalError,
                "AppendBatch requires entry_count > 0",
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }
        if !sequences.is_empty() && sequences.len() != entry_count as usize {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::InternalError,
                &format!(
                    "AppendBatch sequences length ({}) != entry_count ({entry_count})",
                    sequences.len()
                ),
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }

        // Pre-validate batch framing and per-entry max_extent_capacity once before touching
        // the active extent so oversized entries fail immediately without triggering
        // unnecessary rollovers or non-atomic partial batch commits (CRB-003), while avoiding
        // duplicate header validation inside `append_entries_batch_prevalidated`.
        let (_, max_cap, _) = stream.capacity_bounds();
        let (total_span, client_max_ts) = match crate::extent::Extent::validate_batch_entry_sizes(
            &raw_payload,
            entry_count,
            max_cap as usize,
        ) {
            Ok(v) => v,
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
                    return (None, false);
                }
                return (Some(err), false);
            }
        };

        let _transition = self.role_transition.read().unwrap();
        let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::NotPrimary,
                "this extent node is not the stream primary",
            );
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        };

        let ts_type = stream.timestamp_type();
        let trim_offset = stream.trim_offset();
        let is_standalone = replica.is_standalone();
        let has_idempotent_seqs = !sequences.is_empty() && sequences.iter().any(|s| s.is_enabled());
        let now_ms = if has_idempotent_seqs {
            unix_now_ms()
        } else {
            0
        };

        // Atomic pre-validation of all idempotent entries in the batch before mutating extent/state.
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

            match stream.plan_producer_batch(&items, now_ms, self.producer_id_expiration_ms) {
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
                        return (None, false);
                    }
                    return (Some(err), false);
                }
                Ok(BatchSequencePlan::AllDuplicate {
                    first_base_offset,
                    last_offset,
                    total_span: dup_span,
                    max_timestamp_ms,
                }) => {
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    let dup_extent_id = stream.active_extent_id().unwrap_or(replica.extent_id);
                    let already_quorum = is_standalone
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
                        if let Some(ref tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return (None, false);
                        }
                        return (Some(ack), false);
                    }
                    if let Some(ref resp_tx) = response_tx {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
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
                            created_at: Instant::now(),
                        });
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        inner.drain_quorum();
                    }
                    return (None, false);
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count,
                    first_base_offset,
                    prefix_span,
                    prefix_end_offset,
                    prefix_max_ts,
                }) => {
                    // IDP-004: Ensure the newly appended suffix will sit immediately adjacent to
                    // the duplicate prefix so AppendBatchAck's `[base_offset, base_offset+span)`
                    // never spans across another producer's interleaved records.
                    let current_tail = stream.max_offset().0;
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
                            return (None, false);
                        }
                        return (Some(err), false);
                    }
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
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

        let log_append_ts = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => 0,
        };
        let append_res = stream.with_active_extent(|ext| {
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
                    let arena_slice = if is_standalone {
                        None
                    } else {
                        Some(ext.committed_slice(res.byte_pos, res.end_byte_pos))
                    };
                    (eid, Ok((res, arena_slice)))
                }
                Err(e) => (eid, Err(e)),
            }
        });

        let (extent_id, batch_result, arena_slice) = match append_res {
            Ok((eid, Ok((res, slice)))) => (eid, res, slice),
            Ok((_, Err(StorageError::ExtentFull { .. }))) => return (None, true),
            Ok((_, Err(StorageError::ExtentSealed { extent_id, .. }))) => {
                if stream.has_deferred_successor()
                    && self.try_resume_deferred_successor_on_stream(stream_id, stream)
                    && let Ok((eid, Ok((res, slice)))) = stream.with_active_extent(|ext| {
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
                                let arena_slice = if is_standalone {
                                    None
                                } else {
                                    Some(ext.committed_slice(res.byte_pos, res.end_byte_pos))
                                };
                                (eid, Ok((res, arena_slice)))
                            }
                            Err(e) => (eid, Err(e)),
                        }
                    })
                {
                    (eid, res, slice)
                } else {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        extent_id,
                        ErrorCode::ExtentSealed,
                        "extent is sealed",
                    );
                    if let Some(ref tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, false);
                    }
                    return (Some(err), false);
                }
            }
            Ok((_, Err(e))) | Err(e) => {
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
                    return (None, false);
                }
                return (Some(err), false);
            }
        };

        stream.raise_timestamp_floor(batch_result.max_timestamp_ms);

        // Commit newly appended entries into ProducerStateTable ONLY AFTER extent write succeeds.
        if has_idempotent_seqs {
            stream.record_producer_batch_committed(
                eff_sequences,
                batch_result.base_offset.0,
                &eff_payload,
                eff_entry_count,
                ts_type,
                log_append_ts,
                now_ms,
                self.producer_id_expiration_ms,
            );
        }

        let payload_bytes = eff_payload
            .len()
            .saturating_sub(crate::extent::ENTRY_HEADER_SIZE * eff_entry_count as usize)
            as u64;
        self.append_count
            .fetch_add(eff_entry_count as u64, Ordering::Relaxed);
        self.bytes_written
            .fetch_add(payload_bytes, Ordering::Relaxed);
        self.metrics
            .primary_appends_total
            .fetch_add(eff_entry_count as u64, Ordering::Relaxed);
        self.metrics
            .primary_append_bytes_total
            .fetch_add(payload_bytes, Ordering::Relaxed);

        let base_offset = batch_result.base_offset;
        let last_offset = base_offset.0 + (batch_result.offset_span - 1) as u64;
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

        if is_standalone {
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
            if let Some(ref tx) = response_tx {
                let _ = tx.try_send(ack);
                (None, false)
            } else {
                (Some(ack), false)
            }
        } else {
            if let Some(ref resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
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
                    created_at: Instant::now(),
                });
            }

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
            stream.send_forward_batch_with_init(extent_id, epoch, std::iter::once(forward_batch));

            (None, false)
        }
    }

    /// Fallback when an `AppendBatch` payload exceeds a single fresh extent's capacity
    /// (e.g. small test extents): unpack universal 16-byte-framed entries and append
    /// them across extent rollovers while returning a single `AppendBatchAck`.
    #[allow(clippy::too_many_arguments)]
    fn append_split_raw_batch(
        &self,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        sequences: &[EntrySequence],
        raw_payload: &Bytes,
        response_tx: Option<&Sender<Frame>>,
        extra_seals: &mut SmallVec<[SealOutcome; 2]>,
    ) -> Option<Frame> {
        let mut entries: SmallVec<[(Bytes, u64, u32, EntrySequence); 32]> =
            SmallVec::with_capacity(entry_count as usize);
        let mut pos = 0usize;
        let mut total_offset_span = 0u32;
        for idx in 0..entry_count as usize {
            if pos + crate::extent::ENTRY_HEADER_SIZE > raw_payload.len() {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    "malformed AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return None;
                }
                return Some(err);
            }
            let (len, ts, span) = crate::extent::decode_entry_header(&raw_payload[pos..]);
            if span == 0 {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    "invalid offset_span=0 in AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return None;
                }
                return Some(err);
            }
            total_offset_span = match total_offset_span.checked_add(span) {
                Some(v) => v,
                None => {
                    let err = Frame::append_ack_error(
                        request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::InternalError,
                        "AppendBatch offset_span overflow",
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return None;
                    }
                    return Some(err);
                }
            };
            pos += crate::extent::ENTRY_HEADER_SIZE;
            if pos + len > raw_payload.len() {
                let err = Frame::append_ack_error(
                    request_id,
                    stream_id,
                    epoch,
                    ExtentId(0),
                    ErrorCode::InternalError,
                    "truncated AppendBatch payload",
                );
                if let Some(tx) = response_tx {
                    let _ = tx.try_send(err);
                    return None;
                }
                return Some(err);
            }
            let seq = sequences.get(idx).copied().unwrap_or(EntrySequence::NONE);
            entries.push((raw_payload.slice(pos..pos + len), ts, span, seq));
            pos += len;
        }

        let (ts_type, log_append_ts, trim_offset) = {
            let guard = self.streams.pin();
            guard
                .get(&stream_id)
                .map(|s| {
                    let tt = s.timestamp_type();
                    let ts = match tt {
                        TimestampType::LogAppendTime => s.next_timestamp_ms(),
                        TimestampType::CreateTime => 0,
                    };
                    (tt, ts, s.trim_offset())
                })
                .unwrap_or((TimestampType::LogAppendTime, 0, 0))
        };

        let has_idempotent_seqs = entries.iter().any(|(_, _, _, s)| s.is_enabled());
        let now_ms = if has_idempotent_seqs {
            unix_now_ms()
        } else {
            0
        };
        let mut base_offset: Option<Offset> = None;
        let mut max_ts = 0u64;
        let mut skip_count = 0usize;

        if has_idempotent_seqs {
            let items: SmallVec<[(u32, EntrySequence); 32]> =
                entries.iter().map(|(_, _, sp, sq)| (*sp, *sq)).collect();
            let guard = self.streams.pin();
            let stream = guard.get(&stream_id)?;
            match stream.plan_producer_batch(&items, now_ms, self.producer_id_expiration_ms) {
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
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return None;
                    }
                    return Some(err);
                }
                Ok(BatchSequencePlan::AllDuplicate {
                    first_base_offset,
                    last_offset,
                    total_span: dup_span,
                    max_timestamp_ms,
                }) => {
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    let dup_extent_id = stream.active_extent_id().unwrap_or(ExtentId(0));
                    let standalone = self
                        .primary_replica_at(stream_id, epoch)
                        .is_none_or(|r| r.is_standalone());
                    let already_quorum =
                        standalone || stream.quorum_committed_offset(epoch, false).0 > last_offset;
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
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(ack);
                            return None;
                        }
                        return Some(ack);
                    }
                    if let Some(resp_tx) = response_tx
                        && let Some(replica) = self.primary_replica_at(stream_id, epoch)
                    {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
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
                            created_at: Instant::now(),
                        });
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        inner.drain_quorum();
                    }
                    return None;
                }
                Ok(BatchSequencePlan::PrefixDuplicate {
                    skip_count: sc,
                    first_base_offset,
                    prefix_end_offset,
                    prefix_max_ts,
                    ..
                }) => {
                    // IDP-004: Reject non-contiguous prefix-duplicate split batch before writing.
                    let current_tail = stream.max_offset().0;
                    if current_tail != prefix_end_offset {
                        let err = Frame::append_ack_error_with_trim(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::OutOfOrderSequence,
                            trim_offset,
                            &format!(
                                "non-contiguous prefix-duplicate split AppendBatch: prefix ended at {prefix_end_offset}, stream tail at {current_tail}"
                            ),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return None;
                        }
                        return Some(err);
                    }
                    self.metrics
                        .idempotent_duplicates_total
                        .fetch_add(1, Ordering::Relaxed);
                    skip_count = sc;
                    base_offset = Some(Offset(first_base_offset));
                    max_ts = prefix_max_ts;
                }
                Ok(BatchSequencePlan::AllNew) => {}
            }
        }

        let mut last_offset = Offset(0);
        let mut last_extent_id = ExtentId(0);

        for (rec, req_ts, span, seq) in entries.into_iter().skip(skip_count) {
            let mut retried_after_seal = false;
            loop {
                let step = {
                    let guard = self.streams.pin();
                    let stream = guard.get(&stream_id)?;
                    let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
                        let err = Frame::append_ack_error(
                            request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::NotPrimary,
                            "this extent node is not the stream primary",
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return None;
                        }
                        return Some(err);
                    };
                    let effective_ts = match ts_type {
                        TimestampType::LogAppendTime => log_append_ts,
                        TimestampType::CreateTime => {
                            stream.raise_timestamp_floor(req_ts);
                            req_ts
                        }
                    };
                    let rec_for_fwd = rec.clone();
                    match stream.try_append_active(rec.clone(), span, effective_ts) {
                        Ok((res, eid)) => {
                            if seq.is_enabled() {
                                stream.record_producer_committed(
                                    seq,
                                    res.offset.0,
                                    res.offset_span,
                                    res.timestamp_ms,
                                    now_ms,
                                    self.producer_id_expiration_ms,
                                );
                            }
                            max_ts = max_ts.max(res.timestamp_ms);
                            self.append_count.fetch_add(1, Ordering::Relaxed);
                            self.bytes_written
                                .fetch_add(rec_for_fwd.len() as u64, Ordering::Relaxed);
                            self.metrics
                                .primary_appends_total
                                .fetch_add(1, Ordering::Relaxed);
                            self.metrics
                                .primary_append_bytes_total
                                .fetch_add(rec_for_fwd.len() as u64, Ordering::Relaxed);
                            if !replica.is_standalone() {
                                let fwd = Frame::new(
                                    VariableHeader::Forward {
                                        stream_id,
                                        extent_id: eid,
                                        epoch,
                                        offset: res.offset,
                                        byte_pos: res.byte_pos,
                                        offset_span: res.offset_span,
                                        timestamp_ms: res.timestamp_ms,
                                        sequence: seq,
                                    },
                                    Some(rec_for_fwd),
                                );
                                self.send_forward_with_init(stream, fwd);
                            }
                            Ok((res.offset, res.offset_span, eid))
                        }
                        Err(e) => Err(e),
                    }
                };

                match step {
                    Ok((off, sp, eid)) => {
                        if base_offset.is_none() {
                            base_offset = Some(off);
                        }
                        last_offset = Offset(off.0 + (sp - 1) as u64);
                        last_extent_id = eid;
                        break;
                    }
                    Err(StorageError::ExtentFull { .. }) if !retried_after_seal => {
                        let outcome = self.seal_and_create(stream_id, SealReason::ExtentFull);
                        match outcome {
                            SealOutcome::RolledOver(_) => {
                                extra_seals.push(outcome);
                                retried_after_seal = true;
                            }
                            SealOutcome::SealedOnly {
                                sealed_extent_id, ..
                            } => {
                                extra_seals.push(outcome);
                                let err = Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    sealed_extent_id,
                                    ErrorCode::ExtentSealed,
                                    "extent full: eviction blocked, seal required",
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                    return None;
                                }
                                return Some(err);
                            }
                            SealOutcome::Skipped => {
                                let err = Frame::append_ack_error(
                                    request_id,
                                    stream_id,
                                    epoch,
                                    ExtentId(0),
                                    ErrorCode::ExtentSealed,
                                    "extent full: eviction blocked, seal required",
                                );
                                if let Some(tx) = response_tx {
                                    let _ = tx.try_send(err);
                                    return None;
                                }
                                return Some(err);
                            }
                        }
                    }
                    Err(e) => {
                        let (code, eid) = match &e {
                            StorageError::ExtentSealed { extent_id, .. } => {
                                (ErrorCode::ExtentSealed, *extent_id)
                            }
                            StorageError::NotPrimary { .. } => (ErrorCode::NotPrimary, ExtentId(0)),
                            StorageError::EpochStale { .. } => (ErrorCode::EpochStale, ExtentId(0)),
                            _ => (ErrorCode::InternalError, ExtentId(0)),
                        };
                        let err = Frame::append_ack_error(
                            request_id,
                            stream_id,
                            epoch,
                            eid,
                            code,
                            &e.to_string(),
                        );
                        if let Some(tx) = response_tx {
                            let _ = tx.try_send(err);
                            return None;
                        }
                        return Some(err);
                    }
                }
            }
        }

        let base_offset = base_offset.unwrap_or(Offset(0));
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                ExtentId(0),
                ErrorCode::UnknownStream,
                "stream not found",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return None;
            }
            return Some(err);
        };
        let Some(replica) = self.primary_replica_at(stream_id, epoch) else {
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                last_extent_id,
                ErrorCode::NotPrimary,
                "this extent node is no longer the stream primary",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return None;
            }
            return Some(err);
        };
        if replica.is_standalone() {
            let ack = Frame::new(
                VariableHeader::AppendBatchAck {
                    request_id,
                    stream_id,
                    epoch,
                    extent_id: last_extent_id,
                    base_offset,
                    entry_count,
                    offset_span: total_offset_span,
                    timestamp_ms: max_ts,
                    timestamp_type: ts_type,
                    trim_offset,
                },
                None,
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(ack);
                None
            } else {
                Some(ack)
            }
        } else {
            if let Some(resp_tx) = response_tx {
                let aq = stream.init_ack_queue(
                    epoch,
                    replica.required_secondary_acks(),
                    self.replication_timeout,
                );
                aq.enqueue(PendingAck {
                    request_id,
                    stream_id,
                    response_tx: resp_tx.clone(),
                    assigned_offset: last_offset.0,
                    override_base_offset: (skip_count > 0).then_some(base_offset.0),
                    entry_count,
                    offset_span: total_offset_span,
                    timestamp_ms: max_ts,
                    timestamp_type: ts_type,
                    trim_offset,
                    extent_id: last_extent_id,
                    epoch,
                    created_at: Instant::now(),
                });
                let mut inner = aq.lock_inner();
                inner.receive_pending();
                inner.drain_quorum();
            }
            None
        }
    }

    /// Drain follower append jobs from the stream's channel and process them.
    ///
    /// Called by the active writer after its own append when `in_flight > 1`.
    /// Loops until all followers have been processed.
    ///
    /// Forward frames are pushed inline by `do_append_and_respond` — this method
    /// only returns seal notifications for the caller to send SM updates.
    ///
    /// On ExtentFull, this method calls `seal_and_create` (which manages its own
    /// pin guard) and retries the remaining jobs on the new extent.
    /// Pin guards are scoped in blocks so they're dropped before `yield_now().await`.
    async fn drain_follower_jobs(&self, stream_id: StreamId) -> SmallVec<[SealOutcome; 1]> {
        let mut notifications = SmallVec::with_capacity(1);

        loop {
            // ── Phase 1: Drain jobs from the channel ──
            let mut batch: Vec<AppendJob> = Vec::new();
            loop {
                // Scope pin guard — must be dropped before yield_now().await.
                let need_yield = {
                    let guard = self.streams.pin();
                    let stream = match guard.get(&stream_id) {
                        Some(s) => s,
                        None => return notifications,
                    };
                    match stream.job_rx().try_recv() {
                        Ok(job) => {
                            batch.push(job);
                            while let Ok(job) = stream.job_rx().try_recv() {
                                batch.push(job);
                            }
                            false
                        }
                        Err(_) if !batch.is_empty() => false,
                        Err(_) => {
                            // Follower incremented in_flight but hasn't pushed yet.
                            let delegated = stream.in_flight().load(Ordering::Acquire);
                            delegated > 0
                        }
                    }
                };
                if need_yield {
                    tokio::task::yield_now().await;
                } else {
                    break;
                }
            }

            // ── Phase 2: Process the batch ──
            let batch_len = batch.len();
            let mut cursor = 0usize;
            let mut just_sealed = false;

            while cursor < batch_len {
                let mut extent_full_at: Option<usize> = None;

                // Process jobs starting from `cursor` (scoped pin guard).
                {
                    let guard = self.streams.pin();
                    let stream = match guard.get(&stream_id) {
                        Some(s) => s,
                        None => break,
                    };
                    for (offset, job) in batch[cursor..].iter().enumerate() {
                        let (_, extent_full) = if job.entry_count > 0 {
                            self.do_append_raw_batch_and_respond(
                                stream,
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                job.entry_count,
                                &job.sequences,
                                job.payload.clone(),
                                job.response_tx.clone(),
                            )
                        } else {
                            self.do_append_and_respond(
                                stream,
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                job.offset_span,
                                job.timestamp_ms,
                                job.sequence,
                                job.payload.clone(),
                                job.response_tx.clone(),
                            )
                        };
                        if extent_full {
                            if just_sealed && offset == 0 {
                                if job.entry_count > 1 {
                                    // Will handle via split fallback outside pin guard.
                                    extent_full_at = Some(cursor + offset);
                                    break;
                                }
                                // Still full immediately after seal+create: payload
                                // cannot fit in the newly created extent. Fail it
                                // explicitly instead of looping or dropping it.
                                let err = Frame::append_ack_error(
                                    job.request_id,
                                    job.stream_id,
                                    job.epoch,
                                    ExtentId(0),
                                    ErrorCode::InternalError,
                                    "payload exceeds extent capacity after seal and retry",
                                );
                                if let Some(ref tx) = job.response_tx {
                                    let _ = tx.try_send(err);
                                }
                                cursor += 1;
                                just_sealed = false;
                                continue;
                            }
                            extent_full_at = Some(cursor + offset);
                            break;
                        }
                        just_sealed = false;
                    }
                }
                // Pin guard dropped.

                if let Some(index) = extent_full_at {
                    if just_sealed && index == cursor && batch[index].entry_count > 1 {
                        let job = &batch[index];
                        let mut extra: SmallVec<[SealOutcome; 2]> = SmallVec::new();
                        let _ = self.append_split_raw_batch(
                            job.request_id,
                            job.stream_id,
                            job.epoch,
                            job.entry_count,
                            &job.sequences,
                            &job.payload,
                            job.response_tx.as_ref(),
                            &mut extra,
                        );
                        notifications.extend(extra);
                        cursor = index + 1;
                        just_sealed = false;
                        continue;
                    }
                    let seal_outcome = self.seal_and_create(stream_id, SealReason::ExtentFull);
                    match seal_outcome {
                        SealOutcome::RolledOver(_) => {
                            notifications.push(seal_outcome);
                            cursor = index;
                            just_sealed = true;
                        }
                        SealOutcome::SealedOnly {
                            sealed_extent_id, ..
                        } => {
                            notifications.push(seal_outcome);
                            for job in &batch[index..] {
                                let err = Frame::append_ack_error(
                                    job.request_id,
                                    job.stream_id,
                                    job.epoch,
                                    sealed_extent_id,
                                    ErrorCode::ExtentSealed,
                                    "extent full: eviction blocked, seal required",
                                );
                                if let Some(ref tx) = job.response_tx {
                                    let _ = tx.try_send(err);
                                }
                            }
                            break;
                        }
                        SealOutcome::Skipped => {
                            for job in &batch[index..] {
                                let err = Frame::append_ack_error(
                                    job.request_id,
                                    job.stream_id,
                                    job.epoch,
                                    ExtentId(0),
                                    ErrorCode::ExtentSealed,
                                    "extent full: eviction blocked, seal required",
                                );
                                if let Some(ref tx) = job.response_tx {
                                    let _ = tx.try_send(err);
                                }
                            }
                            break;
                        }
                    }
                } else {
                    break;
                }
            }

            let done = {
                let guard = self.streams.pin();
                if let Some(stream) = guard.get(&stream_id) {
                    let remaining = stream
                        .in_flight()
                        .fetch_sub(batch_len as u64, Ordering::Release);
                    remaining <= batch_len as u64
                } else {
                    true
                }
            };
            if done {
                break;
            }
            // More followers arrived during processing — loop again.
        }

        notifications
    }

    /// Seal the active extent and create a new one.
    ///
    /// Acquires write lock on the stream's inner RwLock. Returns the seal outcome:
    /// - `RolledOver(SealNotification)` if sealed and successor created,
    /// - `SealedOnly { .. }` if `ExtentFull` sealed the active extent but backpressure /
    ///   memory budget prevented creating a successor,
    /// - `Skipped` if not eligible or a discretionary tick seal was deferred.
    pub(crate) fn seal_and_create(&self, stream_id: StreamId, reason: SealReason) -> SealOutcome {
        let _transition = self.role_transition.read().unwrap();
        if let Some(stream) = self.streams.pin().get(&stream_id) {
            if stream.is_epoch_sealed(stream.epoch()) {
                return SealOutcome::Skipped;
            }
            let epoch = stream.epoch();
            if self.primary_replica_at(stream_id, epoch).is_none() {
                return SealOutcome::Skipped;
            }
            // Re-check tick eligibility under read guard before sealing.
            match reason {
                SealReason::IdleShrink => {
                    let shrink_threshold =
                        jittered_threshold(stream_id, self.idle_shrink_threshold);
                    if !stream.should_idle_shrink(shrink_threshold) {
                        return SealOutcome::Skipped;
                    }
                }
                SealReason::TimeBasedFlush => {
                    let flush_threshold = jittered_threshold(stream_id, self.flush_interval);
                    if !stream.should_time_based_flush(flush_threshold) {
                        return SealOutcome::Skipped;
                    }
                }
                SealReason::ExtentFull => {}
            }
            // Admission against the node's hard `max_memory_bytes` budget is
            // enforced atomically inside `Stream::seal_and_create_next` AFTER
            // standby reuse and eviction so exact-budget rollovers never stall
            // on a pre-eviction / pre-reuse check (OPEN-001).
            let t0 = std::time::Instant::now();
            let outcome = stream.seal_and_create_next(reason);
            let seal_us = t0.elapsed().as_micros();
            match &outcome {
                SealOutcome::RolledOver(n) => {
                    // CARBON-012: Emit ForwardChecksum immediately upon local seal so it
                    // travels on the FIFO downstream channel strictly ahead of successor
                    // ForwardInitExtent / ForwardBatch frames (`docs/design.md:47`).
                    self.send_forward_checksum_locked(stream, stream_id, n.sealed_extent_id);
                    info!(
                        "seal_and_create: stream={}, sealed={}, new={}, capacity={}, reason={:?}, duration={}us",
                        stream_id,
                        n.sealed_extent_id,
                        n.new_extent_id,
                        n.new_extent_capacity,
                        reason,
                        seal_us,
                    );
                }
                SealOutcome::SealedOnly {
                    sealed_extent_id,
                    end_offset,
                    ..
                } => {
                    self.send_forward_checksum_locked(stream, stream_id, *sealed_extent_id);
                    warn!(
                        "seal_and_create: stream={}, sealed={} (end_offset={}) without successor due to backpressure, reason={:?}, duration={}us",
                        stream_id, sealed_extent_id, end_offset, reason, seal_us,
                    );
                }
                SealOutcome::Skipped => {}
            }
            outcome
        } else {
            SealOutcome::Skipped
        }
    }

    /// Attempt to create a deferred successor extent for a Primary stream that
    /// previously hit S3 flush backpressure or node `max_memory_bytes` on
    /// `ExtentFull`. Returns `true` if a successor extent was created and
    /// reported to StreamManager.
    pub(crate) fn try_resume_deferred_successor(&self, stream_id: StreamId) -> bool {
        let _transition = self.role_transition.read().unwrap();
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return false;
        };
        self.try_resume_deferred_successor_on_stream(stream_id, stream)
    }

    /// Resume a deferred backpressure successor on `stream`.
    ///
    /// **Caller must already hold `self.role_transition.read()`** — avoids
    /// re-entrant `std::sync::RwLock::read()` deadlocks when a concurrent
    /// `RegisterExtent` / `ForwardInitExtent` is waiting on `write()`.
    pub(crate) fn try_resume_deferred_successor_on_stream(
        &self,
        stream_id: StreamId,
        stream: &Stream,
    ) -> bool {
        if !stream.has_deferred_successor() {
            return false;
        }
        if self.primary_replica_at(stream_id, stream.epoch()).is_none() {
            return false;
        }
        // Admission is enforced atomically inside `try_create_deferred_successor`
        // after standby reuse and eviction (OPEN-001).
        if let Some(n) = stream.try_create_deferred_successor() {
            info!(
                "resumed stream {} after backpressure: sealed={}, new={}, capacity={}, epoch={}",
                stream_id, n.sealed_extent_id, n.new_extent_id, n.new_extent_capacity, n.epoch,
            );
            // If the preceding `SealedOnly` barrier is still waiting for write
            // quorum in AckQueue, attach the resumed successor in-place so the
            // eventual `UpdateExtentSealed` carries both sealed + new extents.
            let attached_to_barrier = stream
                .ack_queue()
                .map(|aq| {
                    aq.attach_deferred_successor(
                        n.epoch,
                        n.sealed_extent_id,
                        n.new_extent_id,
                        n.new_extent_capacity,
                    )
                })
                .unwrap_or(false);
            if !attached_to_barrier && let Some(ref tx) = self.update_tx {
                let producer_state = stream.encode_producer_state_snapshot(
                    Some(n.end_offset),
                    unix_now_ms(),
                    self.producer_id_expiration_ms,
                );
                let _ = tx.try_send(ExtentUpdate::Sealed {
                    stream_id,
                    sealed_extent_id: n.sealed_extent_id,
                    start_offset: n.start_offset,
                    end_offset: n.end_offset,
                    first_timestamp_ms: n.first_timestamp_ms,
                    max_timestamp_ms: n.max_timestamp_ms,
                    new_extent_id: n.new_extent_id,
                    new_extent_capacity: n.new_extent_capacity,
                    epoch: n.epoch,
                    producer_state,
                });
            }
            true
        } else {
            false
        }
    }

    /// Dispatch post-seal side effects for a [`SealOutcome`].
    ///
    /// `ForwardChecksum` is emitted inline inside [`seal_and_create`] right
    /// behind the sealed extent's `ForwardBatch` frames (`CARBON-012`); this
    /// method gates `UpdateExtentSealed` (and subsequent S3 flush) until write
    /// quorum covers `[start_offset, end_offset)`.
    pub(crate) fn dispatch_seal_outcome(&self, stream_id: StreamId, outcome: &SealOutcome) {
        match outcome {
            SealOutcome::RolledOver(n) => {
                self.gate_seal_on_quorum(PendingSealBarrier {
                    stream_id,
                    epoch: n.epoch,
                    sealed_extent_id: n.sealed_extent_id,
                    start_offset: n.start_offset,
                    end_offset: n.end_offset,
                    first_timestamp_ms: n.first_timestamp_ms,
                    max_timestamp_ms: n.max_timestamp_ms,
                    new_extent_id: Some(n.new_extent_id),
                    new_extent_capacity: n.new_extent_capacity,
                });
            }
            SealOutcome::SealedOnly {
                sealed_extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            } => {
                self.gate_seal_on_quorum(PendingSealBarrier {
                    stream_id,
                    epoch: *epoch,
                    sealed_extent_id: *sealed_extent_id,
                    start_offset: *start_offset,
                    end_offset: *end_offset,
                    first_timestamp_ms: *first_timestamp_ms,
                    max_timestamp_ms: *max_timestamp_ms,
                    new_extent_id: None,
                    new_extent_capacity: 0,
                });
            }
            SealOutcome::Skipped => {}
        }
    }

    /// Gate an autonomous seal notification (and subsequent S3 flush) until write
    /// quorum (`Primary + RF/2 Secondaries`) covers `[start_offset, end_offset)`.
    ///
    /// - For RF=1 (`is_standalone()`), completes immediately.
    /// - For RF>=2, registers a [`PendingSealBarrier`] in `AckQueue` (or completes
    ///   immediately if watermarks already cover `end_offset`).
    fn gate_seal_on_quorum(&self, barrier: PendingSealBarrier) {
        let ready = {
            let _transition = self.role_transition.read().unwrap();
            let Some(replica) = self.primary_replica_at(barrier.stream_id, barrier.epoch) else {
                return;
            };
            if self.is_epoch_sealed(barrier.stream_id, barrier.epoch) {
                return;
            }
            if replica.is_standalone() {
                Some(barrier)
            } else {
                let guard = self.streams.pin();
                let Some(stream) = guard.get(&barrier.stream_id) else {
                    return;
                };
                match stream.ack_queue() {
                    Some(aq) => aq.register_or_satisfy_seal_barrier(barrier),
                    None => None,
                }
            }
        };
        if let Some(b) = ready {
            self.complete_quorum_seal(b);
        }
    }

    /// Complete a seal barrier once write quorum has covered `[start_offset, end_offset)`.
    ///
    /// Marks `FLAG_QUORUM_SEALED` on the sealed extent and emits `ExtentUpdate::Sealed`
    /// to `StreamManagerClient`. When `update_tx` is present, S3 flush is deferred until
    /// SM returns `UpdateExtentAck { epoch_active: true }` (Pillar 3). When `update_tx`
    /// is absent (standalone EN unit tests), marks `FLAG_SM_SEAL_ACKED` and enqueues
    /// the S3 flush directly.
    pub(crate) fn complete_quorum_seal(&self, barrier: PendingSealBarrier) {
        let _transition = self.role_transition.read().unwrap();
        if self
            .primary_replica_at(barrier.stream_id, barrier.epoch)
            .is_none()
        {
            return;
        }
        if self.is_epoch_sealed(barrier.stream_id, barrier.epoch) {
            return;
        }
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&barrier.stream_id) else {
            return;
        };
        stream.mark_extent_quorum_sealed(barrier.sealed_extent_id);

        if let Some(ref tx) = self.update_tx {
            let producer_state = stream.encode_producer_state_snapshot(
                Some(barrier.end_offset),
                unix_now_ms(),
                self.producer_id_expiration_ms,
            );
            let _ = tx.try_send(ExtentUpdate::Sealed {
                stream_id: barrier.stream_id,
                sealed_extent_id: barrier.sealed_extent_id,
                start_offset: barrier.start_offset,
                end_offset: barrier.end_offset,
                first_timestamp_ms: barrier.first_timestamp_ms,
                max_timestamp_ms: barrier.max_timestamp_ms,
                new_extent_id: barrier.new_extent_id.unwrap_or(ExtentId(0)),
                new_extent_capacity: barrier.new_extent_capacity,
                epoch: barrier.epoch,
                producer_state,
            });
        } else {
            // Standalone store without SM: mark SM-acked and enqueue S3 flush directly.
            stream.mark_extent_sm_seal_acked(barrier.sealed_extent_id);
            self.enqueue_acked_flush_locked(
                barrier.stream_id,
                stream,
                barrier.sealed_extent_id,
                barrier.start_offset,
                barrier.end_offset,
                barrier.epoch,
            );
        }
    }

    /// Mark an extent as SM-seal-acknowledged (`FLAG_SM_SEAL_ACKED`).
    pub(crate) fn mark_extent_sm_seal_acked(&self, stream_id: StreamId, extent_id: ExtentId) {
        let guard = self.streams.pin();
        if let Some(stream) = guard.get(&stream_id) {
            stream.mark_extent_sm_seal_acked(extent_id);
        }
    }

    /// Enqueue an S3 flush for a quorum-sealed extent after SM acknowledges
    /// `UpdateExtentSealed` with `epoch_active == true`.
    pub(crate) fn enqueue_acked_flush(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        epoch: Epoch,
    ) {
        let _transition = self.role_transition.read().unwrap();
        if self.primary_replica_at(stream_id, epoch).is_none() {
            return;
        }
        if self.is_epoch_sealed(stream_id, epoch) {
            return;
        }
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return;
        };
        self.enqueue_acked_flush_locked(
            stream_id,
            stream,
            extent_id,
            start_offset,
            end_offset,
            epoch,
        );
    }

    /// Caller must hold `self.role_transition.read()`.
    fn enqueue_acked_flush_locked(
        &self,
        stream_id: StreamId,
        stream: &Stream,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        epoch: Epoch,
    ) {
        let Some(ref tx) = self.flush_tx else {
            return;
        };
        if stream.storage_class() == StorageClass::Memory {
            return;
        }
        stream.mark_extent_flush_authorized(extent_id);
        if !stream.start_flush(extent_id) {
            return;
        }
        if tx
            .try_send(crate::s3_flusher::FlushRequest {
                stream_id,
                extent_id,
                start_offset,
                end_offset,
                epoch,
                check_exists_before_put: false,
            })
            .is_err()
        {
            stream.finish_flush(extent_id);
        }
    }

    /// Send a ForwardChecksum for a sealed extent inline via per-stream channels.
    ///
    /// Fire-and-forget: the secondary defers verification via `try_verify_checksum()`.
    pub(crate) fn send_forward_checksum(&self, stream_id: StreamId, sealed_extent_id: ExtentId) {
        let _transition = self.role_transition.read().unwrap();
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return;
        };
        self.send_forward_checksum_locked(stream, stream_id, sealed_extent_id);
    }

    /// Caller must already hold `self.role_transition.read()`.
    fn send_forward_checksum_locked(
        &self,
        stream: &Stream,
        stream_id: StreamId,
        sealed_extent_id: ExtentId,
    ) {
        if !stream.has_secondaries() {
            return;
        }
        let (checksum, committed_bytes, epoch) = match stream.with_extent(sealed_extent_id, |ext| {
            (
                ext.finalized_crc32().unwrap_or(0),
                ext.committed_data().len() as u64,
                ext.epoch,
            )
        }) {
            Some(values) => values,
            None => return,
        };
        if self.primary_replica_at(stream_id, epoch).is_none() {
            return;
        }
        debug!(
            "ForwardChecksum sent: stream={}, extent={}, crc32={:#x}, bytes={}",
            stream_id, sealed_extent_id, checksum, committed_bytes,
        );
        let frame = Frame::new(
            VariableHeader::ForwardChecksum {
                stream_id,
                extent_id: sealed_extent_id,
                epoch,
                checksum,
                committed_bytes,
            },
            None,
        );
        self.send_forward_with_init(stream, frame);
    }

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
                    .last_sealed_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                for frame in frames {
                    responses.push(Frame::error_from_request(
                        frame,
                        ErrorCode::ExtentSealed,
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
            let active_res = stream.with_active_extent(|extent| {
                let eid = extent.id;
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
                            ErrorCode::InternalError,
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

                    match extent.append_entry(payload.clone(), offset_span, effective_ts) {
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
                        Err(StorageError::ExtentSealed { extent_id, .. }) => {
                            let err = Frame::append_ack_error(
                                request_id,
                                stream_id,
                                epoch,
                                extent_id,
                                ErrorCode::ExtentSealed,
                                "extent is sealed",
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
                        for ff in &failed_frames[cursor..] {
                            let err = Frame::append_ack_error(
                                ff.request_id,
                                stream_id,
                                epoch,
                                sealed_extent_id,
                                ErrorCode::ExtentSealed,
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
                    SealOutcome::Skipped => {
                        for ff in &failed_frames[cursor..] {
                            let err = Frame::append_ack_error(
                                ff.request_id,
                                stream_id,
                                epoch,
                                ExtentId(0),
                                ErrorCode::ExtentSealed,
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
                                    ErrorCode::InternalError,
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
