use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
#[cfg(test)]
use common::types::StreamId;
use common::types::{EntrySequence, Epoch, ErrorCode, ExtentId, Offset, TimestampType};
use quanta::Instant;
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::oneshot;

use super::raw_batch::RawBatchAppendReq;
use super::{AppendOutcome, SingleAppendReq};
use crate::ack_queue::PendingAck;
use crate::extent::ENTRY_HEADER_SIZE;
use crate::metrics::EnLatencyPhase;
use crate::producer_state::{ProducerBatchOverlay, SequenceCheck, unix_now_ms};
use crate::store::{
    AppendJob, ExtentNodeStore, JournalAppendSlice, PrimaryWriteReplica, StreamJob, StreamOps,
};
use crate::stream::{
    OwnedLeaderGuard, ProducerRecordWrite, SealOutcome, SealReason, Stream, StreamView,
    StreamWriterState,
};

enum DrainRunOutcome {
    Completed,
    ExtentFull(usize),
    DownstreamDenied,
}

fn deny_suffix(stream: &Stream, jobs: &[AppendJob]) {
    for job in jobs {
        if let Some(tx) = &job.response_tx {
            let _ = tx.try_send(ExtentNodeStore::admission_error(
                stream,
                job.request_id,
                job.epoch,
            ));
        }
    }
}

impl ExtentNodeStore {
    /// Submit a high-priority per-stream control/housekeeping operation through
    /// `stream`'s single-writer `in_flight` pipeline.
    ///
    /// - **Idle fast path (`prev == 0`)**: executes `exec_inline` directly on the
    ///   caller's stack with **zero `oneshot::channel()` allocation**, then drains
    ///   any followers that arrived concurrently.
    /// - **Contended path (`prev > 0`)**: enqueues `build_op(reply_tx)` onto
    ///   `stream.admin_tx()` (drained with priority BEFORE `job_rx`) and awaits reply.
    ///
    /// Returns `None` only if the leader was cancelled/dropped during fallback
    /// teardown and the `oneshot` sender was closed without a reply (never panics).
    pub(crate) async fn submit_stream_op_inline<T>(
        &self,
        stream: &Arc<Stream>,
        exec_inline: impl FnOnce(&mut StreamWriterState) -> T,
        build_op: impl FnOnce(oneshot::Sender<T>) -> StreamOps,
    ) -> Option<T> {
        match stream.try_acquire_leader(1) {
            Ok(mut guard) => {
                let result = guard.with_state_mut(exec_inline);
                if let Some(owned) = guard.finish() {
                    let seals = self.drain_follower_jobs_on_stream(owned);
                    for outcome in &seals {
                        self.dispatch_seal_outcome(stream.id, outcome);
                    }
                }
                Some(result)
            }
            Err(_) => {
                let (reply_tx, reply_rx) = oneshot::channel();
                stream
                    .admin_tx()
                    .send(build_op(reply_tx))
                    .expect("stream admin channel is unbounded and open");
                reply_rx.await.ok()
            }
        }
    }

    /// Convenience wrapper looking up `stream_id` before draining followers (used by tests).
    #[cfg(test)]
    pub(crate) async fn drain_follower_jobs(
        &self,
        stream_id: StreamId,
    ) -> SmallVec<[SealOutcome; 1]> {
        let stream = { self.streams.pin().get(&stream_id).cloned() };
        match stream {
            Some(s) => {
                if s.in_flight().load(Ordering::Acquire) > 0 {
                    let owned = OwnedLeaderGuard::from_existing_for_test(s);
                    return self.drain_follower_jobs_on_stream(owned);
                }
                SmallVec::new()
            }
            None => SmallVec::new(),
        }
    }

    /// Drain high-priority admin ops and FIFO data jobs (Primary `AppendJob`s and
    /// Secondary `ForwardJob`s) sequentially under exclusive single-writer ownership.
    ///
    /// Drains `admin_rx` BEFORE `job_rx` on every iteration so fencing/sealing ops
    /// take effect immediately without waiting behind queued data jobs.
    pub(crate) fn drain_follower_jobs_on_stream(
        &self,
        mut leader: OwnedLeaderGuard,
    ) -> SmallVec<[SealOutcome; 1]> {
        let stream = Arc::clone(leader.stream());
        let mut notifications = SmallVec::with_capacity(1);

        loop {
            // ── Phase 1: Drain priority admin ops and FIFO data jobs ──
            let mut admin_batch: SmallVec<[StreamOps; 2]> = SmallVec::new();
            let mut jobs: Vec<StreamJob> = Vec::new();
            let mut spins = 0u32;
            loop {
                while let Ok(op) = stream.admin_rx().try_recv() {
                    admin_batch.push(op);
                }
                while let Ok(job) = stream.job_rx().try_recv() {
                    jobs.push(job);
                }
                if !admin_batch.is_empty() || !jobs.is_empty() {
                    break;
                }
                // Follower reserved a slot (`in_flight`) but has not pushed yet.
                // Stay on this worker and retry; yield the OS thread if the
                // follower was preempted so we never starve it.
                if stream.in_flight().load(Ordering::Acquire) > 0 {
                    spins = spins.saturating_add(1);
                    if spins < 64 {
                        std::hint::spin_loop();
                    } else {
                        std::thread::yield_now();
                    }
                } else {
                    leader.disarm_idle();
                    return notifications;
                }
            }

            let admin_len = admin_batch.len();
            let jobs_len = jobs.len();

            // ── Phase 2: Execute admin ops first, then FIFO data jobs ──
            leader.with_state_mut(|state| {
                for op in admin_batch {
                    self.execute_stream_op(&stream, state, op);
                }

                // Partition contiguous Primary Append runs from Secondary Forward jobs
                // while preserving strict FIFO order across `jobs` in O(N).
                let mut append_run: Vec<AppendJob> = Vec::new();
                for job in jobs {
                    match job {
                        StreamJob::Forward(fwd) => {
                            if !append_run.is_empty() {
                                self.process_drained_append_batch(
                                    &stream,
                                    state,
                                    &append_run,
                                    &mut notifications,
                                );
                                append_run.clear();
                            }
                            self.execute_forward_job(&stream, state, fwd);
                        }
                        StreamJob::Append(aj) => {
                            append_run.push(aj);
                        }
                    }
                }
                if !append_run.is_empty() {
                    self.process_drained_append_batch(
                        &stream,
                        state,
                        &append_run,
                        &mut notifications,
                    );
                }
            });

            let processed = (admin_len + jobs_len) as u64;
            if leader.complete_drained(processed) {
                break;
            }
        }

        notifications
    }

    /// Process a drained batch of Primary [`AppendJob`]s under exclusive
    /// single-writer ownership, coalescing runs of single-`Append` jobs into
    /// one deferred publish + one zero-copy `ForwardBatch`.
    fn process_drained_append_batch(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        batch: &[AppendJob],
        notifications: &mut SmallVec<[SealOutcome; 1]>,
    ) {
        let batch_len = batch.len();
        let mut cursor = 0usize;
        let mut just_sealed = false;

        while cursor < batch_len {
            let mut extent_full_at: Option<usize> = None;
            let mut idx = cursor;

            while idx < batch_len {
                let job = &batch[idx];
                if job.entry_count == 0 && job.offset_span > 0 {
                    const MAX_COALESCED_RUN_WIRE_BYTES: usize = 8 * 1024 * 1024;
                    const MAX_COALESCED_RUN_JOBS: usize = 1024;
                    const PER_ENTRY_WIRE_OVERHEAD: usize = ENTRY_HEADER_SIZE + 32;

                    let max_cap = (stream.max_extent_capacity() as usize)
                        .min(common::types::max_framed_append_bytes(0));
                    let run_epoch = job.epoch;
                    let mut run_wire_bytes =
                        PER_ENTRY_WIRE_OVERHEAD.saturating_add(job.payload.len());
                    let first_framed = ENTRY_HEADER_SIZE.saturating_add(job.payload.len());
                    let mut run_framed_bytes = if max_cap == 0 || first_framed <= max_cap {
                        first_framed
                    } else {
                        0
                    };
                    let mut run_span = job.offset_span;
                    let mut run_end = idx + 1;
                    while run_end < batch_len
                        && run_end - idx < MAX_COALESCED_RUN_JOBS
                        && batch[run_end].entry_count == 0
                        && batch[run_end].offset_span > 0
                        && batch[run_end].epoch == run_epoch
                        && batch[run_end].writer_token == job.writer_token
                    {
                        let next_bytes =
                            PER_ENTRY_WIRE_OVERHEAD.saturating_add(batch[run_end].payload.len());
                        if run_wire_bytes.saturating_add(next_bytes) > MAX_COALESCED_RUN_WIRE_BYTES
                        {
                            break;
                        }
                        let Some(span) = run_span.checked_add(batch[run_end].offset_span) else {
                            break;
                        };
                        run_span = span;
                        run_wire_bytes += next_bytes;
                        let next_framed =
                            ENTRY_HEADER_SIZE.saturating_add(batch[run_end].payload.len());
                        if max_cap == 0 || next_framed <= max_cap {
                            run_framed_bytes = run_framed_bytes.saturating_add(next_framed);
                        }
                        run_end += 1;
                    }

                    let view = stream.view();
                    if !view.writer_token_matches(job.writer_token) {
                        let expected = view.writer_token;
                        for failed in &batch[idx..run_end] {
                            let err = Frame::append_ack_error(
                                failed.request_id,
                                failed.stream_id,
                                failed.epoch,
                                ExtentId(0),
                                ErrorCode::WriterFenced,
                                &format!(
                                    "managed WAL writer token mismatch: client={}, current={}",
                                    failed.writer_token, expected
                                ),
                            );
                            if let Some(ref tx) = failed.response_tx {
                                let _ = tx.try_send(err);
                            }
                        }
                        idx = run_end;
                        just_sealed = false;
                        continue;
                    }
                    if view.is_epoch_sealed(run_epoch) {
                        let sealed_eid = view
                            .last_immutable_extent_at_epoch(run_epoch)
                            .map(|(id, _, _, _, _)| id)
                            .unwrap_or(ExtentId(0));
                        for failed in &batch[idx..run_end] {
                            let err = Frame::append_ack_error(
                                failed.request_id,
                                failed.stream_id,
                                failed.epoch,
                                sealed_eid,
                                ErrorCode::EpochSealed,
                                "epoch is sealed",
                            );
                            if let Some(ref tx) = failed.response_tx {
                                let _ = tx.try_send(err);
                            }
                        }
                        idx = run_end;
                        just_sealed = false;
                        continue;
                    }
                    if let Some(replica) = view
                        .primary_replica_at(run_epoch)
                        .map(|r| r.write_replica())
                    {
                        drop(view);
                        match self.drain_single_append_run(
                            stream,
                            state,
                            replica,
                            run_epoch,
                            &batch[idx..run_end],
                            run_framed_bytes,
                        ) {
                            DrainRunOutcome::ExtentFull(rel_full) => {
                                let abs_full = idx + rel_full;
                                if just_sealed && abs_full == cursor {
                                    let ff = &batch[abs_full];
                                    let err = Frame::append_ack_error(
                                        ff.request_id,
                                        ff.stream_id,
                                        ff.epoch,
                                        ExtentId(0),
                                        ErrorCode::PayloadTooLarge,
                                        "payload exceeds extent capacity after seal and retry",
                                    );
                                    if let Some(ref tx) = ff.response_tx {
                                        let _ = tx.try_send(err);
                                    }
                                    cursor = abs_full + 1;
                                    idx = cursor;
                                    just_sealed = false;
                                    continue;
                                }
                                extent_full_at = Some(abs_full);
                                break;
                            }
                            DrainRunOutcome::DownstreamDenied => {
                                // The unaccepted suffix must not overtake its denied head.
                                deny_suffix(stream, &batch[run_end..]);
                                return;
                            }
                            DrainRunOutcome::Completed => {}
                        }
                        idx = run_end;
                        just_sealed = false;
                        continue;
                    } else {
                        let (code, msg) = if view.epoch != run_epoch {
                            (ErrorCode::EpochStale, "epoch is stale")
                        } else {
                            (
                                ErrorCode::NotPrimary,
                                "this extent node is not the stream primary",
                            )
                        };
                        for failed in &batch[idx..run_end] {
                            let err = Frame::append_ack_error(
                                failed.request_id,
                                failed.stream_id,
                                failed.epoch,
                                ExtentId(0),
                                code,
                                msg,
                            );
                            if let Some(ref tx) = failed.response_tx {
                                let _ = tx.try_send(err);
                            }
                        }
                        idx = run_end;
                        just_sealed = false;
                        continue;
                    }
                }

                let view = stream.view();
                if !view.writer_token_matches(job.writer_token) {
                    let err = Frame::append_ack_error(
                        job.request_id,
                        job.stream_id,
                        job.epoch,
                        ExtentId(0),
                        ErrorCode::WriterFenced,
                        &format!(
                            "managed WAL writer token mismatch: client={}, current={}",
                            job.writer_token, view.writer_token
                        ),
                    );
                    if let Some(ref tx) = job.response_tx {
                        let _ = tx.try_send(err);
                    }
                    idx += 1;
                    just_sealed = false;
                    continue;
                }
                if view.is_epoch_sealed(job.epoch) {
                    let sealed_eid = view
                        .last_immutable_extent_at_epoch(job.epoch)
                        .map(|(id, _, _, _, _)| id)
                        .unwrap_or(ExtentId(0));
                    let err = Frame::append_ack_error(
                        job.request_id,
                        job.stream_id,
                        job.epoch,
                        sealed_eid,
                        ErrorCode::EpochSealed,
                        "epoch is sealed",
                    );
                    if let Some(ref tx) = job.response_tx {
                        let _ = tx.try_send(err);
                    }
                    idx += 1;
                    just_sealed = false;
                    continue;
                }

                let Some(replica) = view
                    .primary_replica_at(job.epoch)
                    .map(|r| r.write_replica())
                else {
                    let (code, msg) = if view.epoch != job.epoch {
                        (ErrorCode::EpochStale, "epoch is stale")
                    } else {
                        (
                            ErrorCode::NotPrimary,
                            "this extent node is not the stream primary",
                        )
                    };
                    let err = Frame::append_ack_error(
                        job.request_id,
                        job.stream_id,
                        job.epoch,
                        ExtentId(0),
                        code,
                        msg,
                    );
                    if let Some(ref tx) = job.response_tx {
                        let _ = tx.try_send(err);
                    }
                    idx += 1;
                    just_sealed = false;
                    continue;
                };
                drop(view);

                let (_, outcome) = if job.entry_count > 0 {
                    self.do_append_raw_batch_and_respond_with_replica(
                        stream,
                        state,
                        replica,
                        RawBatchAppendReq {
                            request_id: job.request_id,
                            stream_id: job.stream_id,
                            epoch: job.epoch,
                            entry_count: job.entry_count,
                            sequences: &job.sequences,
                            raw_payload: job.payload.clone(),
                            response_tx: job.response_tx.clone(),
                            received_at: job.received_at,
                        },
                    )
                } else {
                    self.do_append_and_respond_with_replica(
                        stream,
                        state,
                        replica,
                        SingleAppendReq {
                            request_id: job.request_id,
                            stream_id: job.stream_id,
                            epoch: job.epoch,
                            offset_span: job.offset_span,
                            req_timestamp_ms: job.timestamp_ms,
                            sequence: job.sequence,
                            payload: Some(&job.payload),
                            response_tx: job.response_tx.as_ref(),
                            received_at: job.received_at,
                        },
                    )
                };
                match outcome {
                    AppendOutcome::DownstreamDenied => {
                        // The unaccepted suffix must not overtake its denied head.
                        deny_suffix(stream, &batch[idx + 1..]);
                        return;
                    }
                    AppendOutcome::ExtentFull => {
                        if just_sealed && idx == cursor {
                            state.require_framed_append(0);
                            let err = Frame::append_ack_error(
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                ExtentId(0),
                                ErrorCode::PayloadTooLarge,
                                "payload exceeds extent capacity after seal and retry",
                            );
                            if let Some(ref tx) = job.response_tx {
                                let _ = tx.try_send(err);
                            }
                            cursor = idx + 1;
                            idx = cursor;
                            just_sealed = false;
                            continue;
                        }
                        extent_full_at = Some(idx);
                        break;
                    }
                    AppendOutcome::Completed => {}
                }
                idx += 1;
                just_sealed = false;
            }

            if let Some(index) = extent_full_at {
                if batch[index].entry_count == 0 {
                    state.require_entry(batch[index].payload.len());
                }
                let seal_outcome =
                    self.seal_and_create_on_stream(stream, state, SealReason::ExtentFull);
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
                        let (err_code, err_msg) = self.sealed_only_append_error();
                        for job in &batch[index..] {
                            let err = Frame::append_ack_error(
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                sealed_extent_id,
                                err_code,
                                err_msg,
                            );
                            if let Some(ref tx) = job.response_tx {
                                let _ = tx.try_send(err);
                            }
                        }
                        break;
                    }
                    SealOutcome::DownstreamBusy => {
                        deny_suffix(stream, &batch[index..]);
                        break;
                    }
                    SealOutcome::Skipped => {
                        for job in &batch[index..] {
                            let err = Frame::append_ack_error(
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                ExtentId(0),
                                ErrorCode::EpochSealed,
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
    }

    /// Process a contiguous run of same-epoch single-`Append` follower jobs with
    /// one `StreamView` load, one `LogAppendTime` sample, one deferred frontier
    /// publish (contiguous SIMD CRC32), and one coalesced zero-copy `ForwardBatch`
    /// — including pipelined sequenced jobs via [`ProducerBatchOverlay`].
    fn drain_single_append_run(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        replica: PrimaryWriteReplica,
        epoch: Epoch,
        jobs: &[AppendJob],
        mut remaining_framed_bytes: usize,
    ) -> DrainRunOutcome {
        let stream_id = stream.id;
        let mut view: Arc<StreamView> = stream.view_full();
        if view.deferred_successor.is_some()
            && self.try_resume_deferred_successor_on_stream(stream_id, stream, state)
        {
            view = stream.view_full();
        }
        let max_cap =
            (view.max_extent_capacity as usize).min(common::types::max_framed_append_bytes(0));
        let ts_type = view.timestamp_type;
        let trim_offset = view.trim_offset;
        let mut log_append_ts = None;
        let any_seq_enabled = jobs.iter().any(|j| j.sequence.is_enabled());
        let now_ms = if any_seq_enabled { unix_now_ms() } else { 0 };
        let is_standalone = replica.is_standalone();
        let uses_journal = view.storage_class.uses_journal();
        let needs_ack_queue = !is_standalone || uses_journal;
        let (sealed_err_code, sealed_err_msg) = self.classify_immutable_append_error_view(&view);

        struct CommittedJob {
            job_idx: usize,
            offset: Offset,
            offset_span: u32,
            byte_pos: u64,
            timestamp_ms: u64,
            payload_len: usize,
            extent_id: ExtentId,
            sequence: EntrySequence,
        }
        enum DeferredJobEvent {
            Error {
                job_idx: usize,
                frame: Box<Frame>,
            },
            Duplicate {
                job_idx: usize,
                extent_id: ExtentId,
                base_offset: u64,
                last_offset: u64,
                offset_span: u32,
                timestamp_ms: u64,
                in_turn: bool,
            },
        }
        impl DeferredJobEvent {
            fn job_idx(&self) -> usize {
                match self {
                    Self::Error { job_idx, .. } | Self::Duplicate { job_idx, .. } => *job_idx,
                }
            }
        }

        let mut committed: SmallVec<[CommittedJob; 32]> = SmallVec::with_capacity(jobs.len());
        let mut deferred_events: SmallVec<[DeferredJobEvent; 4]> = SmallVec::new();
        let mut full_at: Option<usize> = None;
        let mut denied = false;
        let mut batch_total_span = 0u32;
        let mut batch_arena_slice: Option<Bytes> = None;
        let mut reservation = None;
        let mut batch_journal_res: Option<journal::JournalReservation<'_>> = None;

        let Some(eid) = state.active_writer_mut().map(|w| w.id) else {
            let msg = format!("stream {}: no active extent", stream.id);
            for job in jobs {
                if let Some(ref tx) = job.response_tx {
                    let err = Frame::append_ack_error(
                        job.request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::InternalError,
                        &msg,
                    );
                    let _ = tx.try_send(err);
                }
            }
            return DrainRunOutcome::Completed;
        };

        let mut deferred = state.active_writer_mut().unwrap().begin_deferred_batch();
        let mut overlay = ProducerBatchOverlay::default();

        for (job_idx, job) in jobs.iter().enumerate() {
            let payload_len = job.payload.len();
            let framed_len = ENTRY_HEADER_SIZE.saturating_add(payload_len);
            let counted_in_estimate = max_cap == 0 || framed_len <= max_cap;

            if job.sequence.is_enabled() {
                match stream.check_producer_sequence_with_overlay(
                    state,
                    &overlay,
                    job.sequence,
                    job.offset_span,
                    now_ms,
                    self.producer_id_expiration_ms,
                ) {
                    SequenceCheck::Reject { code, message } => {
                        if counted_in_estimate {
                            remaining_framed_bytes =
                                remaining_framed_bytes.saturating_sub(framed_len);
                        }
                        deferred_events.push(DeferredJobEvent::Error {
                            job_idx,
                            frame: Box::new(Frame::append_ack_error_with_trim(
                                job.request_id,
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
                        if counted_in_estimate {
                            remaining_framed_bytes =
                                remaining_framed_bytes.saturating_sub(framed_len);
                        }
                        let in_turn = committed
                            .first()
                            .is_some_and(|first| meta.last_offset() >= first.offset.0);
                        deferred_events.push(DeferredJobEvent::Duplicate {
                            job_idx,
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

            if !counted_in_estimate {
                deferred_events.push(DeferredJobEvent::Error {
                    job_idx,
                    frame: Box::new(Frame::append_ack_error(
                        job.request_id,
                        stream_id,
                        epoch,
                        ExtentId(0),
                        ErrorCode::PayloadTooLarge,
                        "payload exceeds extent or RPC capacity",
                    )),
                });
                continue;
            }

            // One ForwardBatch per writer turn. `remaining_framed_bytes` was
            // accumulated during run formation (P1-B), avoiding a second scan.
            if view.has_secondaries()
                && reservation
                    .get_or_insert_with(|| view.reserve_forward(remaining_framed_bytes))
                    .is_err()
            {
                // The unaccepted suffix must not overtake its denied head.
                for (idx, pending) in jobs.iter().enumerate().skip(job_idx) {
                    deferred_events.push(DeferredJobEvent::Error {
                        job_idx: idx,
                        frame: Box::new(Self::admission_error(stream, pending.request_id, epoch)),
                    });
                }
                denied = true;
                break;
            }
            let job_journal_res = if uses_journal {
                let seq_cnt = usize::from(job.sequence.is_enabled());
                let single_enc =
                    journal::JournalRecord::append_entries_encoded_len(framed_len, seq_cnt);
                match self.reserve_journal_bytes(single_enc, single_enc) {
                    Ok(r) => Some(r),
                    Err((code, msg)) => {
                        deferred_events.push(DeferredJobEvent::Error {
                            job_idx,
                            frame: Box::new(Frame::append_ack_error(
                                job.request_id,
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
                TimestampType::CreateTime => job.timestamp_ms,
            };

            let append_res = state.active_writer_mut().unwrap().append_entry_deferred(
                &mut deferred,
                job.payload.as_ref(),
                job.offset_span,
                effective_ts,
            );
            match append_res {
                Ok(result) => {
                    if let Some(jr) = job_journal_res {
                        match &mut batch_journal_res {
                            Some(existing) => existing.merge(jr),
                            None => batch_journal_res = Some(jr),
                        }
                    }
                    if ts_type == TimestampType::CreateTime {
                        stream.raise_timestamp_floor(result.timestamp_ms);
                    }
                    if job.sequence.is_enabled() {
                        stream.record_producer_speculative_with_overlay(
                            state,
                            &mut overlay,
                            ProducerRecordWrite {
                                seq: job.sequence,
                                base_offset: result.offset.0,
                                offset_span: result.offset_span,
                                timestamp_ms: result.timestamp_ms,
                                now_ms,
                                expiration_ms: self.producer_id_expiration_ms,
                            },
                        );
                    }
                    batch_total_span += result.offset_span;
                    committed.push(CommittedJob {
                        job_idx,
                        offset: result.offset,
                        offset_span: result.offset_span,
                        byte_pos: result.byte_pos,
                        timestamp_ms: result.timestamp_ms,
                        payload_len,
                        extent_id: eid,
                        sequence: job.sequence,
                    });
                }
                Err(StorageError::ExtentFull { .. }) => {
                    full_at = Some(job_idx);
                    break;
                }
                Err(StorageError::ExtentImmutable { extent_id, .. }) => {
                    deferred_events.push(DeferredJobEvent::Error {
                        job_idx,
                        frame: Box::new(Frame::append_ack_error(
                            job.request_id,
                            stream_id,
                            epoch,
                            extent_id,
                            sealed_err_code,
                            sealed_err_msg,
                        )),
                    });
                }
                Err(e) => {
                    deferred_events.push(DeferredJobEvent::Error {
                        job_idx,
                        frame: Box::new(Frame::append_ack_error(
                            job.request_id,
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
        if needs_ack_queue && !committed.is_empty() {
            let first_bp = committed[0].byte_pos;
            let last = committed.last().unwrap();
            let end_bp = last.byte_pos + ENTRY_HEADER_SIZE as u64 + last.payload_len as u64;
            batch_arena_slice = Some(writer.committed_slice(first_bp, end_bp));
        }

        // Initialize AckQueue BEFORE submitting to the local journal so fast
        // `on_journal_durable` callbacks never observe `ack_queue == None`.
        if needs_ack_queue && !committed.is_empty() {
            let _ = stream.init_ack_queue(
                epoch,
                replica.required_secondary_acks(),
                self.replication_timeout,
            );
        }

        // Submit pre-reserved journal records BEFORE committing producer
        // sequences or enqueueing PendingAcks so failures fail closed cleanly.
        let mut journal_submit_err: Option<(ErrorCode, String)> = None;
        if uses_journal && !committed.is_empty() {
            let batch_extent_id = committed[0].extent_id;
            let submit_res = if let Some(journal_res) = batch_journal_res.take() {
                let mut j_recs = Vec::with_capacity(4);
                let j_seqs: Vec<EntrySequence> =
                    if committed.iter().any(|e| e.sequence.is_enabled()) {
                        committed.iter().map(|e| e.sequence).collect()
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
                        base_offset: committed[0].offset.0,
                        base_byte_pos: committed[0].byte_pos,
                        raw_arena_slice: &raw_slice,
                        entry_count: committed.len() as u32,
                        sequences: &j_seqs,
                    },
                )
                .and_then(|()| self.submit_journal_reserved(journal_res, j_recs))
            } else {
                Err((
                    ErrorCode::InternalError,
                    "missing journal reservation for committed JournalS3 batch".to_string(),
                ))
            };
            if let Err((code, msg)) = submit_res {
                for entry in &committed {
                    let job = &jobs[entry.job_idx];
                    if let Some(ref tx) = job.response_tx {
                        let err = Frame::append_ack_error(
                            job.request_id,
                            stream_id,
                            epoch,
                            entry.extent_id,
                            code,
                            &msg,
                        );
                        let _ = tx.try_send(err);
                    }
                }
                journal_submit_err = Some((code, msg));
            }
        }
        let journal_submit_failed = journal_submit_err.is_some();
        if !journal_submit_failed {
            for entry in &committed {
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

        if !committed.is_empty() && !journal_submit_failed {
            let total_bytes: u64 = committed.iter().map(|c| c.payload_len as u64).sum();
            self.metrics
                .record_primary_append(committed.len() as u64, total_bytes);
            self.record_schedule_ingest(stream, true, committed.len() as u64, total_bytes);
        }

        let committed_slice: &[CommittedJob] = if journal_submit_failed {
            &[]
        } else {
            &committed
        };
        let mut c_idx = 0usize;
        let mut d_iter = deferred_events.into_iter().peekable();
        let mut aq_opt = None;
        let now = Instant::now();
        let mut drained_dups = false;

        while c_idx < committed_slice.len() || d_iter.peek().is_some() {
            let take_committed = match d_iter.peek() {
                Some(d) if c_idx < committed_slice.len() => {
                    committed_slice[c_idx].job_idx < d.job_idx()
                }
                None => true,
                Some(_) => false,
            };
            if take_committed {
                let entry = &committed_slice[c_idx];
                c_idx += 1;
                let job = &jobs[entry.job_idx];
                if !needs_ack_queue {
                    if let Some(ref tx) = job.response_tx {
                        let ack = Frame::new(
                            VariableHeader::AppendAck {
                                request_id: job.request_id,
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
                        let _ = tx.try_send(ack);
                    }
                    if let Some(rx_at) = job.received_at {
                        self.metrics
                            .latency
                            .record_standalone(stream_id, epoch, rx_at.elapsed());
                    }
                } else {
                    if let Some(rx_at) = job.received_at {
                        self.metrics.latency.record(
                            EnLatencyPhase::PrimaryAppendLocal,
                            stream_id,
                            epoch,
                            now.saturating_duration_since(rx_at),
                        );
                    }
                    if let Some(ref resp_tx) = job.response_tx {
                        let aq = aq_opt.get_or_insert_with(|| {
                            stream.init_ack_queue(
                                epoch,
                                replica.required_secondary_acks(),
                                self.replication_timeout,
                            )
                        });
                        aq.enqueue(PendingAck {
                            request_id: job.request_id,
                            stream_id,
                            response_tx: resp_tx.clone(),
                            assigned_offset: entry.offset.0 + (entry.offset_span - 1) as u64,
                            override_base_offset: None,
                            entry_count: 0,
                            offset_span: entry.offset_span,
                            timestamp_ms: entry.timestamp_ms,
                            timestamp_type: ts_type,
                            trim_offset,
                            extent_id: entry.extent_id,
                            epoch,
                            created_at: now,
                            received_at: job.received_at,
                        });
                    }
                }
            } else if let Some(ev) = d_iter.next() {
                match ev {
                    DeferredJobEvent::Error { job_idx, frame } => {
                        if let Some(ref tx) = jobs[job_idx].response_tx {
                            let _ = tx.try_send(*frame);
                        }
                    }
                    DeferredJobEvent::Duplicate {
                        job_idx,
                        extent_id,
                        base_offset,
                        last_offset,
                        offset_span,
                        timestamp_ms,
                        in_turn,
                    } => {
                        let job = &jobs[job_idx];
                        if in_turn && let Some((code, ref msg)) = journal_submit_err {
                            if let Some(ref tx) = job.response_tx {
                                let err = Frame::append_ack_error(
                                    job.request_id,
                                    stream_id,
                                    epoch,
                                    extent_id,
                                    code,
                                    msg,
                                );
                                let _ = tx.try_send(err);
                            }
                            continue;
                        }
                        self.metrics.record_idempotent_duplicate();
                        let already_quorum = (!uses_journal && is_standalone)
                            || stream.quorum_committed_offset(epoch, false).0 > last_offset;
                        if already_quorum {
                            if let Some(ref tx) = job.response_tx {
                                let ack = Frame::new(
                                    VariableHeader::AppendAck {
                                        request_id: job.request_id,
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
                                let _ = tx.try_send(ack);
                            }
                            if let Some(rx_at) = job.received_at {
                                self.metrics.latency.record_standalone(
                                    stream_id,
                                    epoch,
                                    rx_at.elapsed(),
                                );
                            }
                        } else if let Some(ref resp_tx) = job.response_tx {
                            let aq = aq_opt.get_or_insert_with(|| {
                                stream.init_ack_queue(
                                    epoch,
                                    replica.required_secondary_acks(),
                                    self.replication_timeout,
                                )
                            });
                            if let Some(rx_at) = job.received_at {
                                self.metrics.latency.record(
                                    EnLatencyPhase::PrimaryAppendLocal,
                                    stream_id,
                                    epoch,
                                    now.saturating_duration_since(rx_at),
                                );
                            }
                            aq.enqueue(PendingAck {
                                request_id: job.request_id,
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
                                received_at: job.received_at,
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
            && !committed.is_empty()
            && !journal_submit_failed
            && view.has_secondaries()
        {
            let batch_extent_id = committed[0].extent_id;
            let fwd_seqs = if committed.iter().any(|e| e.sequence.is_enabled()) {
                committed.iter().map(|e| e.sequence).collect()
            } else {
                Vec::new()
            };
            let forward_batch = Frame::new(
                VariableHeader::ForwardBatch {
                    stream_id,
                    extent_id: batch_extent_id,
                    epoch,
                    start_offset: committed[0].offset,
                    start_byte_pos: committed[0].byte_pos,
                    entry_count: committed.len() as u32,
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

        if denied {
            DrainRunOutcome::DownstreamDenied
        } else if let Some(idx) = full_at {
            DrainRunOutcome::ExtentFull(idx)
        } else {
            DrainRunOutcome::Completed
        }
    }
}
