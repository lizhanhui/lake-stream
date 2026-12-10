mod append_batch_inner;
mod drain_and_seal;
mod raw_batch;
mod split_batch;

use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, FLAG_SYSTEM_TICK, Offset, StreamId, TimestampType,
};
use fastant::Instant;
use log::info;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use super::{AppendJob, ExtentNodeStore};
use crate::ack_queue::PendingAck;
use crate::producer_state::{SequenceCheck, unix_now_ms};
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
            stream_handle,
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

            // Lock-free pre-check via atomic `StreamRoleState` (zero node locks,
            // zero `replicas.pin()` lookup).
            let pre_role = stream.role_state();
            let epoch = pre_role.epoch;
            if client_epoch != Epoch(0) && client_epoch != epoch {
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochStale,
                    &format!("epoch stale: client={}, current={}", client_epoch, epoch),
                    ExtentId(0),
                ));
            }
            if pre_role.is_epoch_sealed(epoch) {
                let extent_id = stream
                    .last_immutable_extent_at_epoch(epoch)
                    .map(|(id, _, _, _, _)| id)
                    .unwrap_or(ExtentId(0));
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::EpochSealed,
                    "epoch is sealed",
                    extent_id,
                ));
            }
            if pre_role.primary_replica_at(epoch).is_none() {
                let extent_id = pre_role
                    .replica
                    .as_ref()
                    .map_or(ExtentId(0), |ri| ri.extent_id);
                return Some(Frame::error_from_request(
                    &frame,
                    ErrorCode::NotPrimary,
                    "this extent node is not the stream primary",
                    extent_id,
                ));
            }
            drop(pre_role);

            let is_tick = batch_entry_count == 0 && (frame.flags() & FLAG_SYSTEM_TICK != 0);
            if is_tick {
                // Acquire leadership ONLY if idle (`0 -> 1`). Never increment and
                // decrement `in_flight` as a follower: a non-leader `fetch_sub(1)`
                // could drop `in_flight` to 0 while an outgoing leader already
                // entered `drain_follower_jobs_on_stream`, breaking mutual exclusion.
                if stream
                    .in_flight()
                    .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
                    .is_err()
                {
                    return None;
                }
            } else {
                let prev = stream.in_flight().fetch_add(1, Ordering::Acquire);
                if prev > 0 {
                    let request_id = frame.request_id();
                    let job = AppendJob {
                        request_id,
                        stream_id,
                        epoch,
                        entry_count: batch_entry_count,
                        offset_span: single_offset_span,
                        timestamp_ms: single_timestamp_ms,
                        sequence: single_sequence,
                        sequences: batch_sequences,
                        payload: frame.payload.unwrap_or_default(),
                        response_tx: response_tx.cloned(),
                    };
                    let _ = stream.job_tx().send(job);
                    return None;
                }
            }

            // FAST PATH: I'm the active writer (prev == 0).
            // Re-verify `role_state` AFTER `in_flight.fetch_add(1, Acquire)` to establish
            // happens-before with any prior `StreamOps` (`SealPrepare`, `FenceStaleEpoch`,
            // `RegisterExtent`, `Delete`) that just exited `in_flight`.
            let role = stream.role_state();
            if role.is_epoch_sealed(epoch) {
                let err = if is_tick {
                    None
                } else {
                    let extent_id = stream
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
                let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                let handle = (remaining > 1).then(|| std::sync::Arc::clone(stream));
                (
                    epoch,
                    err,
                    false,
                    remaining,
                    is_tick,
                    None,
                    Bytes::new(),
                    frame.request_id(),
                    handle,
                )
            } else if let Some(replica) = role.primary_replica_at(epoch) {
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
                        // Keep `in_flight` held across `seal_and_create_on_stream` so tick
                        // rollovers are strictly serialized against `StreamOps` and appends.
                        (
                            epoch,
                            None,
                            false,
                            0,
                            true,
                            tick_reason,
                            Bytes::new(),
                            0,
                            Some(std::sync::Arc::clone(stream)),
                        )
                    } else {
                        let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                        let handle = (remaining > 1).then(|| std::sync::Arc::clone(stream));
                        (
                            epoch,
                            None,
                            false,
                            remaining,
                            true,
                            None,
                            Bytes::new(),
                            0,
                            handle,
                        )
                    }
                } else {
                    let request_id = frame.request_id();
                    let (own_result, extent_full, retry_payload) = if batch_entry_count > 0 {
                        let payload = frame.payload.unwrap_or_default();
                        let (res, full) = self.do_append_raw_batch_and_respond_with_replica(
                            stream,
                            replica,
                            request_id,
                            stream_id,
                            epoch,
                            batch_entry_count,
                            &batch_sequences,
                            payload.clone(),
                            response_tx.cloned(),
                        );
                        (res, full, if full { payload } else { Bytes::new() })
                    } else {
                        let (res, full) = self.do_append_and_respond_with_replica(
                            stream,
                            replica,
                            request_id,
                            stream_id,
                            epoch,
                            single_offset_span,
                            single_timestamp_ms,
                            single_sequence,
                            frame.payload.as_ref(),
                            response_tx,
                        );
                        (
                            res,
                            full,
                            if full {
                                frame.payload.unwrap_or_default()
                            } else {
                                Bytes::new()
                            },
                        )
                    };
                    if extent_full {
                        // Don't decrement in_flight — we're still the leader.
                        // Will decrement after seal+create+retry below.
                        (
                            epoch,
                            own_result,
                            true,
                            0,
                            false,
                            None,
                            retry_payload,
                            request_id,
                            Some(std::sync::Arc::clone(stream)),
                        )
                    } else {
                        let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                        let handle = (remaining > 1).then(|| std::sync::Arc::clone(stream));
                        (
                            epoch,
                            own_result,
                            false,
                            remaining,
                            false,
                            None,
                            Bytes::new(),
                            request_id,
                            handle,
                        )
                    }
                }
            } else {
                let err = if is_tick {
                    None
                } else if client_epoch != Epoch(0) && client_epoch != role.epoch {
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::EpochStale,
                        &format!(
                            "epoch stale: client={}, current={}",
                            client_epoch, role.epoch
                        ),
                        ExtentId(0),
                    ))
                } else {
                    let extent_id = role.replica.as_ref().map_or(ExtentId(0), |ri| ri.extent_id);
                    Some(Frame::error_from_request(
                        &frame,
                        ErrorCode::NotPrimary,
                        "this extent node is not the stream primary",
                        extent_id,
                    ))
                };
                let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
                let handle = (remaining > 1).then(|| std::sync::Arc::clone(stream));
                (
                    epoch,
                    err,
                    false,
                    remaining,
                    is_tick,
                    None,
                    Bytes::new(),
                    frame.request_id(),
                    handle,
                )
            }
        };
        // Pin guard dropped — safe to .await.

        // ── System tick path ──
        if is_tick {
            if let Some(reason) = tick_seal_reason {
                let outcome = match stream_handle.as_ref() {
                    Some(stream) => self.seal_and_create_on_stream(stream, reason),
                    None => SealOutcome::Skipped,
                };
                let remaining = match stream_handle.as_ref() {
                    Some(stream) => stream.in_flight().fetch_sub(1, Ordering::Release),
                    None => 0,
                };
                if remaining > 1
                    && let Some(ref stream) = stream_handle
                {
                    let batch_seals = self.drain_follower_jobs_on_stream(stream).await;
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
            } else if remaining > 1
                && let Some(ref stream) = stream_handle
            {
                let batch_seals = self.drain_follower_jobs_on_stream(stream).await;
                for outcome in &batch_seals {
                    self.dispatch_seal_outcome(stream_id, outcome);
                }
            }
            return None;
        }

        // ── Extent-full path: seal+create, retry, then drain ──
        if extent_full {
            let seal_outcome = match stream_handle.as_ref() {
                Some(stream) => self.seal_and_create_on_stream(stream, SealReason::ExtentFull),
                None => SealOutcome::Skipped,
            };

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
                let remaining = match stream_handle.as_ref() {
                    Some(stream) => stream.in_flight().fetch_sub(1, Ordering::Release),
                    None => 0,
                };
                if remaining > 1
                    && let Some(ref stream) = stream_handle
                {
                    let batch_seals = self.drain_follower_jobs_on_stream(stream).await;
                    for outcome in &batch_seals {
                        self.dispatch_seal_outcome(stream_id, outcome);
                    }
                }
                self.dispatch_seal_outcome(stream_id, &seal_outcome);
                let (err_code, err_msg) = if matches!(seal_outcome, SealOutcome::SealedOnly { .. })
                {
                    self.sealed_only_append_error()
                } else {
                    (
                        ErrorCode::EpochSealed,
                        "extent full: eviction blocked, seal required",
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
                    return None;
                }
                return Some(err);
            }

            // Retry on the new extent using the leader's retained `stream_handle`
            // so a concurrent `DeleteStream` never drops `in_flight` without draining.
            let mut extra_seals: SmallVec<[SealOutcome; 2]> = SmallVec::new();
            let (mut retry_result, retry_full) = match stream_handle.as_ref() {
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
                None => (None, false),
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
                        ErrorCode::PayloadTooLarge,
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

            let remaining = match stream_handle.as_ref() {
                Some(stream) => stream.in_flight().fetch_sub(1, Ordering::Release),
                None => return None,
            };

            if remaining > 1
                && let Some(ref stream) = stream_handle
            {
                let batch_seals = self.drain_follower_jobs_on_stream(stream).await;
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
        if remaining > 1
            && let Some(ref stream) = stream_handle
        {
            let batch_seals = self.drain_follower_jobs_on_stream(stream).await;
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
        let role = stream.role_state();
        if role.is_epoch_sealed(epoch) {
            let extent_id = stream
                .last_immutable_extent_at_epoch(epoch)
                .map(|(id, _, _, _, _)| id)
                .unwrap_or(ExtentId(0));
            let err = Frame::append_ack_error(
                request_id,
                stream_id,
                epoch,
                extent_id,
                ErrorCode::EpochSealed,
                "epoch is sealed",
            );
            if let Some(tx) = response_tx {
                let _ = tx.try_send(err);
                return (None, false);
            }
            return (Some(err), false);
        }
        let Some(replica) = role.primary_replica_at(epoch) else {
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
                return (None, false);
            }
            return (Some(err), false);
        };
        self.do_append_and_respond_with_replica(
            stream,
            replica,
            request_id,
            stream_id,
            epoch,
            offset_span,
            req_timestamp_ms,
            sequence,
            Some(&payload),
            response_tx.as_ref(),
        )
    }

    /// Inner fast-path append when caller owns the stream's `in_flight` pipeline
    /// and has validated `replica` for `(stream_id, epoch)`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn do_append_and_respond_with_replica(
        &self,
        stream: &Stream,
        replica: &crate::store::ReplicaInfo,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        offset_span: u32,
        req_timestamp_ms: u64,
        sequence: EntrySequence,
        payload: Option<&Bytes>,
        response_tx: Option<&Sender<Frame>>,
    ) -> (Option<Frame>, bool) {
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
                return (None, false);
            }
            return (Some(err), false);
        }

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
                    let dup_extent_id = stream.mutable_extent_id().unwrap_or(replica.extent_id);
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

        let payload_slice: &[u8] = payload.map_or(&[], Bytes::as_ref);
        let payload_len = payload_slice.len();
        let max_cap = stream.max_extent_capacity();
        if max_cap > 0
            && crate::extent::ENTRY_HEADER_SIZE.saturating_add(payload_len) > max_cap as usize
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
                return (None, false);
            }
            return (Some(err), false);
        }
        let timestamp_ms = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => req_timestamp_ms,
        };

        // Write locally via single-writer append on the active extent.
        let (append_result, extent_id) =
            match stream.try_append_active(payload_slice, offset_span, timestamp_ms) {
                Ok(r) => r,
                Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                    if stream.has_deferred_successor()
                        && self.try_resume_deferred_successor_on_stream(stream_id, stream)
                        && let Ok(r) =
                            stream.try_append_active(payload_slice, offset_span, timestamp_ms)
                    {
                        r
                    } else {
                        let (err_code, err_msg) = self.classify_immutable_append_error(stream);
                        let err = Frame::append_ack_error(
                            request_id, stream_id, epoch, extent_id, err_code, err_msg,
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
                        e.wire_error_code(),
                        &e.to_string(),
                    );
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                        return (None, false);
                    }
                    return (Some(err), false);
                }
            };

        if ts_type == TimestampType::CreateTime {
            stream.raise_timestamp_floor(append_result.timestamp_ms);
        }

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

        // Update metrics counters (heartbeat deltas are derived from cumulative totals).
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
                    Some(payload.cloned().unwrap_or_default()),
                );
                self.send_forward_with_init(stream, forward_frame);
            }

            (None, false)
        }
    }
}
