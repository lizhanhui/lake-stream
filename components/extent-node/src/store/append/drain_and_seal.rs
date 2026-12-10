use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use common::errors::StorageError;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, Offset, StorageClass, StreamId, TimestampType,
};
use fastant::Instant;
use log::{debug, info, warn};
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::oneshot;

use crate::ack_queue::{PendingAck, PendingSealBarrier};
use crate::producer_state::{SequenceCheck, unix_now_ms};
use crate::store::{AppendJob, ExtentNodeStore, ExtentUpdate, ReplicaInfo, StreamOps};
use crate::stream::{SealOutcome, SealReason, Stream, jittered_threshold};

impl ExtentNodeStore {
    /// Submit a high-priority per-stream control operation through `stream`'s
    /// single-writer `in_flight` pipeline (RocksDB WriteThread style).
    ///
    /// - If no writer is active (`prev == 0`), executes inline and drains any
    ///   followers that arrived while executing.
    /// - If a writer is active (`prev > 0`), enqueues on `stream.admin_tx()`
    ///   (drained with priority BEFORE `job_rx`) and awaits the `oneshot` reply.
    pub(crate) async fn submit_stream_op<T>(
        &self,
        stream: &Arc<Stream>,
        build_op: impl FnOnce(oneshot::Sender<T>) -> StreamOps,
    ) -> T {
        let (reply_tx, reply_rx) = oneshot::channel();
        let op = build_op(reply_tx);
        let prev = stream.in_flight().fetch_add(1, Ordering::Acquire);
        if prev == 0 {
            self.execute_stream_op(stream, op);
            let remaining = stream.in_flight().fetch_sub(1, Ordering::Release);
            if remaining > 1 {
                let seals = self.drain_follower_jobs_on_stream(stream).await;
                for outcome in &seals {
                    self.dispatch_seal_outcome(stream.id, outcome);
                }
            }
            reply_rx
                .await
                .expect("inline stream admin op always replies")
        } else {
            stream
                .admin_tx()
                .send(op)
                .expect("stream admin channel is unbounded and open");
            reply_rx
                .await
                .expect("stream leader always executes queued admin ops")
        }
    }

    /// Execute one [`StreamOps`] with exclusive single-writer ownership of `stream`.
    pub(super) fn execute_stream_op(&self, stream: &Stream, op: StreamOps) {
        match op {
            StreamOps::SealPrepare {
                request_id,
                epoch,
                extent_id_from,
                req_start_offset,
                reply,
            } => {
                let frame = self.execute_seal_prepare_on_stream(
                    stream,
                    request_id,
                    epoch,
                    extent_id_from,
                    req_start_offset,
                );
                let _ = reply.send(frame);
            }
            StreamOps::SealCommit {
                request_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
                reply,
            } => {
                let frame = self.execute_seal_commit_on_stream(
                    stream,
                    request_id,
                    extent_id,
                    epoch,
                    start_offset,
                    end_offset,
                );
                let _ = reply.send(frame);
            }
            StreamOps::RegisterExtent {
                request_id,
                extent_id,
                role,
                start_offset,
                epoch,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
                replica_addrs,
                timestamp_floor_ms,
                trim_offset,
                decoded_producer_state,
                reply,
            } => {
                let frame = self.execute_register_extent_on_stream(
                    stream,
                    request_id,
                    extent_id,
                    role,
                    start_offset,
                    epoch,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    &policy,
                    replica_addrs,
                    timestamp_floor_ms,
                    trim_offset,
                    decoded_producer_state,
                );
                let _ = reply.send(frame);
            }
            StreamOps::FenceStaleEpoch { epoch, reply } => {
                stream.mark_epoch_sealed(epoch);
                if stream.epoch() == epoch {
                    stream.deactivate_ack_queue();
                }
                let _ = reply.send(());
            }
            StreamOps::Delete { reply } => {
                stream.mark_deleted();
                stream.deactivate_ack_queue();
                let drained = stream.take_all_extents();
                let _ = reply.send(drained);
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
            Some(s) => self.drain_follower_jobs_on_stream(&s).await,
            None => SmallVec::new(),
        }
    }

    /// Drain high-priority admin ops and follower append jobs from `stream`'s channels
    /// and process them sequentially under exclusive single-writer ownership.
    ///
    /// Called by the active writer after its own op when `in_flight > 1`.
    /// Drains `admin_rx` BEFORE `job_rx` on every iteration so fencing/sealing ops
    /// take effect immediately without waiting behind queued appends.
    pub(crate) async fn drain_follower_jobs_on_stream(
        &self,
        stream: &Arc<Stream>,
    ) -> SmallVec<[SealOutcome; 1]> {
        let stream_id = stream.id;
        let mut notifications = SmallVec::with_capacity(1);

        loop {
            // ── Phase 1: Drain priority admin ops and follower append jobs ──
            let mut admin_batch: SmallVec<[StreamOps; 2]> = SmallVec::new();
            let mut batch: Vec<AppendJob> = Vec::new();
            loop {
                while let Ok(op) = stream.admin_rx().try_recv() {
                    admin_batch.push(op);
                }
                while let Ok(job) = stream.job_rx().try_recv() {
                    batch.push(job);
                }
                if !admin_batch.is_empty() || !batch.is_empty() {
                    break;
                }
                // Follower incremented in_flight but hasn't pushed to admin_tx/job_tx yet.
                if stream.in_flight().load(Ordering::Acquire) > 0 {
                    tokio::task::yield_now().await;
                } else {
                    return notifications;
                }
            }

            // ── Phase 2a: Execute high-priority admin ops first ──
            let admin_len = admin_batch.len();
            for op in admin_batch {
                self.execute_stream_op(stream, op);
            }

            // ── Phase 2b: Process drained AppendJobs ──
            let batch_len = batch.len();
            let mut cursor = 0usize;
            let mut just_sealed = false;

            while cursor < batch_len {
                let mut extent_full_at: Option<usize> = None;

                {
                    let mut idx = cursor;
                    while idx < batch_len {
                        let job = &batch[idx];
                        if job.entry_count == 0 && job.offset_span > 0 {
                            // Cap coalesced run wire size and job count (matching
                            // `server/src/handler.rs`) so `ForwardBatch` frames stay
                            // well below `DownstreamSender`'s 32 MiB byte budget and
                            // `MAX_FRAME_BODY_LEN` (64 MiB), while bounding writer-lock
                            // hold time and thread-local `FlatBufferBuilder` growth.
                            const MAX_COALESCED_RUN_WIRE_BYTES: usize = 8 * 1024 * 1024;
                            const MAX_COALESCED_RUN_JOBS: usize = 1024;
                            const PER_ENTRY_WIRE_OVERHEAD: usize =
                                crate::extent::ENTRY_HEADER_SIZE + 32;

                            let run_epoch = job.epoch;
                            let mut run_wire_bytes =
                                PER_ENTRY_WIRE_OVERHEAD.saturating_add(job.payload.len());
                            let mut run_end = idx + 1;
                            while run_end < batch_len
                                && run_end - idx < MAX_COALESCED_RUN_JOBS
                                && batch[run_end].entry_count == 0
                                && batch[run_end].offset_span > 0
                                && batch[run_end].epoch == run_epoch
                            {
                                let next_bytes = PER_ENTRY_WIRE_OVERHEAD
                                    .saturating_add(batch[run_end].payload.len());
                                if run_wire_bytes.saturating_add(next_bytes)
                                    > MAX_COALESCED_RUN_WIRE_BYTES
                                {
                                    break;
                                }
                                run_wire_bytes += next_bytes;
                                run_end += 1;
                            }
                            let role = stream.role_state();
                            if role.is_epoch_sealed(run_epoch) {
                                let sealed_eid = stream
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
                            if let Some(replica) = role.primary_replica_at(run_epoch) {
                                let full_offset = self.drain_single_append_run(
                                    stream,
                                    replica,
                                    stream_id,
                                    run_epoch,
                                    &batch[idx..run_end],
                                );
                                if let Some(rel_full) = full_offset {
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
                                idx = run_end;
                                just_sealed = false;
                                continue;
                            } else {
                                let (code, msg) = if role.epoch != run_epoch {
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

                        let role = stream.role_state();
                        if role.is_epoch_sealed(job.epoch) {
                            let sealed_eid = stream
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

                        let Some(replica) = role.primary_replica_at(job.epoch) else {
                            let (code, msg) = if role.epoch != job.epoch {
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

                        let (_, extent_full) = if job.entry_count > 0 {
                            self.do_append_raw_batch_and_respond_with_replica(
                                stream,
                                replica,
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                job.entry_count,
                                &job.sequences,
                                job.payload.clone(),
                                job.response_tx.clone(),
                            )
                        } else {
                            self.do_append_and_respond_with_replica(
                                stream,
                                replica,
                                job.request_id,
                                job.stream_id,
                                job.epoch,
                                job.offset_span,
                                job.timestamp_ms,
                                job.sequence,
                                Some(&job.payload),
                                job.response_tx.as_ref(),
                            )
                        };
                        if extent_full {
                            if just_sealed && idx == cursor {
                                if job.entry_count > 1 {
                                    // Will handle via split fallback below.
                                    extent_full_at = Some(idx);
                                    break;
                                }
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
                        idx += 1;
                        just_sealed = false;
                    }
                }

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
                    let seal_outcome =
                        self.seal_and_create_on_stream(stream, SealReason::ExtentFull);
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

            let processed = (admin_len + batch_len) as u64;
            let remaining = stream.in_flight().fetch_sub(processed, Ordering::Release);
            if remaining <= processed {
                break;
            }
            // More followers or admin ops arrived during processing — loop again.
        }

        notifications
    }

    /// Process a contiguous run of same-epoch single-`Append` follower jobs under
    /// one `stream.with_mutable_extent`, one `LogAppendTime` sample, one deferred
    /// frontier publish, and (for RF >= 2) one coalesced zero-copy `ForwardBatch`.
    ///
    /// Returns `Some(rel_idx)` if `jobs[rel_idx]` hit `ExtentFull` (all preceding
    /// jobs in `0..rel_idx` have been published, forwarded, and ACKed).
    fn drain_single_append_run(
        &self,
        stream: &Stream,
        replica: &ReplicaInfo,
        stream_id: StreamId,
        epoch: Epoch,
        jobs: &[AppendJob],
    ) -> Option<usize> {
        if stream.has_deferred_successor() {
            let _ = self.try_resume_deferred_successor_on_stream(stream_id, stream);
        }
        let max_cap = stream.max_extent_capacity();
        let ts_type = stream.timestamp_type();
        let trim_offset = stream.trim_offset();
        let log_append_ts = match ts_type {
            TimestampType::LogAppendTime => stream.next_timestamp_ms(),
            TimestampType::CreateTime => 0,
        };
        let any_seq_enabled = jobs.iter().any(|j| j.sequence.is_enabled());
        let now_ms = if any_seq_enabled { unix_now_ms() } else { 0 };
        let is_standalone = replica.is_standalone();
        let (sealed_err_code, sealed_err_msg) = self.classify_immutable_append_error(stream);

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
            },
        }

        let mut committed: SmallVec<[CommittedJob; 32]> = SmallVec::with_capacity(jobs.len());
        let mut deferred_events: SmallVec<[DeferredJobEvent; 4]> = SmallVec::new();
        let mut full_at: Option<usize> = None;
        let mut batch_total_span = 0u32;
        let mut batch_arena_slice: Option<Bytes> = None;

        let active_res = stream.with_mutable_extent(|writer| {
            let eid = writer.id;
            let mut deferred = writer.begin_deferred_batch();

            for (job_idx, job) in jobs.iter().enumerate() {
                let payload_len = job.payload.len();

                if job.sequence.is_enabled() {
                    match stream.check_producer_sequence(
                        job.sequence,
                        job.offset_span,
                        now_ms,
                        self.producer_id_expiration_ms,
                    ) {
                        SequenceCheck::Reject { code, message } => {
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
                            self.metrics
                                .idempotent_duplicates_total
                                .fetch_add(1, Ordering::Relaxed);
                            deferred_events.push(DeferredJobEvent::Duplicate {
                                job_idx,
                                extent_id: eid,
                                base_offset: meta.base_offset,
                                last_offset: meta.last_offset(),
                                offset_span: meta.offset_span,
                                timestamp_ms: meta.timestamp_ms,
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
                        > max_cap as usize
                {
                    deferred_events.push(DeferredJobEvent::Error {
                        job_idx,
                        frame: Box::new(Frame::append_ack_error(
                            job.request_id,
                            stream_id,
                            epoch,
                            ExtentId(0),
                            ErrorCode::PayloadTooLarge,
                            "payload exceeds max_extent_capacity",
                        )),
                    });
                    continue;
                }

                let effective_ts = match ts_type {
                    TimestampType::LogAppendTime => log_append_ts,
                    TimestampType::CreateTime => job.timestamp_ms,
                };

                match writer.append_entry_deferred(
                    &mut deferred,
                    job.payload.as_ref(),
                    job.offset_span,
                    effective_ts,
                ) {
                    Ok(result) => {
                        if ts_type == TimestampType::CreateTime {
                            stream.raise_timestamp_floor(result.timestamp_ms);
                        }
                        if job.sequence.is_enabled() {
                            stream.record_producer_committed(
                                job.sequence,
                                result.offset.0,
                                result.offset_span,
                                result.timestamp_ms,
                                now_ms,
                                self.producer_id_expiration_ms,
                            );
                        }
                        batch_total_span = batch_total_span.saturating_add(result.offset_span);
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

            writer.publish_deferred(deferred);
            if !is_standalone && !committed.is_empty() {
                let first_bp = committed[0].byte_pos;
                let last = committed.last().unwrap();
                let end_bp = last.byte_pos
                    + crate::extent::ENTRY_HEADER_SIZE as u64
                    + last.payload_len as u64;
                batch_arena_slice = Some(writer.committed_slice(first_bp, end_bp));
            }
        });

        if let Err(e) = active_res {
            let msg = e.to_string();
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
            return None;
        }

        // Deliver deferred errors and duplicate ACKs outside `self.writers`.
        for ev in deferred_events {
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
                } => {
                    let job = &jobs[job_idx];
                    let already_quorum = is_standalone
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
                    } else if let Some(ref resp_tx) = job.response_tx {
                        let aq = stream.init_ack_queue(
                            epoch,
                            replica.required_secondary_acks(),
                            self.replication_timeout,
                        );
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
                            created_at: Instant::now(),
                        });
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        inner.drain_quorum();
                    }
                }
            }
        }

        if !committed.is_empty() {
            let total_bytes: u64 = committed.iter().map(|c| c.payload_len as u64).sum();
            self.metrics
                .primary_appends_total
                .fetch_add(committed.len() as u64, Ordering::Relaxed);
            self.metrics
                .primary_append_bytes_total
                .fetch_add(total_bytes, Ordering::Relaxed);

            if is_standalone {
                for entry in &committed {
                    let job = &jobs[entry.job_idx];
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
                }
            } else {
                let mut aq_opt = None;
                let now = Instant::now();
                for entry in &committed {
                    let job = &jobs[entry.job_idx];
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
                        });
                    }
                }
                if stream.has_secondaries() {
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
                    stream.send_forward_batch_with_init(
                        batch_extent_id,
                        epoch,
                        std::iter::once(forward_batch),
                    );
                }
            }
        }

        full_at
    }

    /// Seal the active extent and create a new one.
    ///
    /// Acquires write lock on the stream's inner RwLock. Returns the seal outcome:
    /// - `RolledOver(SealNotification)` if sealed and successor created,
    /// - `SealedOnly { .. }` if `ExtentFull` sealed the active extent but backpressure /
    ///   memory budget prevented creating a successor,
    /// - `Skipped` if not eligible or a discretionary tick seal was deferred.
    pub(crate) fn seal_and_create(&self, stream_id: StreamId, reason: SealReason) -> SealOutcome {
        if let Some(stream) = self.streams.pin().get(&stream_id) {
            self.seal_and_create_on_stream(stream, reason)
        } else {
            SealOutcome::Skipped
        }
    }

    pub(crate) fn seal_and_create_on_stream(
        &self,
        stream: &Stream,
        reason: SealReason,
    ) -> SealOutcome {
        let stream_id = stream.id;
        let role = stream.role_state();
        let epoch = role.epoch;
        if role.is_epoch_sealed(epoch) || role.primary_replica_at(epoch).is_none() {
            return SealOutcome::Skipped;
        }
        // Re-check tick eligibility under read guard before sealing.
        match reason {
            SealReason::IdleShrink => {
                let shrink_threshold = jittered_threshold(stream_id, self.idle_shrink_threshold);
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
        // Admission against the node's hard `max_memory_bytes` budget and
        // active Primary role/seal checks are enforced atomically inside
        // `Stream::seal_and_create_next_as_primary` AFTER standby reuse and
        // eviction so exact-budget rollovers never stall (OPEN-001).
        let t0 = std::time::Instant::now();
        let outcome = stream.seal_and_create_next_as_primary(reason);
        let seal_us = t0.elapsed().as_micros();
        match &outcome {
            SealOutcome::RolledOver(n) => {
                // CARBON-012: Emit ForwardChecksum immediately upon local seal so it
                // travels on the FIFO downstream channel strictly ahead of successor
                // ForwardInitExtent / ForwardBatch frames (`docs/design.md:47`).
                self.send_forward_checksum_on_stream(stream, stream_id, n.sealed_extent_id);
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
                self.send_forward_checksum_on_stream(stream, stream_id, *sealed_extent_id);
                warn!(
                    "seal_and_create: stream={}, sealed={} (end_offset={}) without successor due to backpressure, reason={:?}, duration={}us",
                    stream_id, sealed_extent_id, end_offset, reason, seal_us,
                );
            }
            SealOutcome::Skipped => {}
        }
        outcome
    }

    /// Attempt to create a deferred successor extent for a Primary stream that
    /// previously hit S3 flush backpressure or node `max_memory_bytes` on
    /// `ExtentFull`. Returns `true` if a successor extent was created and
    /// reported to StreamManager.
    pub(crate) fn try_resume_deferred_successor(&self, stream_id: StreamId) -> bool {
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return false;
        };
        self.try_resume_deferred_successor_on_stream(stream_id, stream)
    }

    /// Proactively wake `preferred_stream_id` and any other Primary streams on
    /// this ExtentNode waiting in `deferred_successor` after an S3 flush frees
    /// shared node-wide `ArenaBudget`.
    pub(crate) fn try_resume_deferred_successors_after_flush(&self, preferred_stream_id: StreamId) {
        let guard = self.streams.pin();
        if let Some(stream) = guard.get(&preferred_stream_id) {
            let _ = self.try_resume_deferred_successor_on_stream(preferred_stream_id, stream);
        }
        for (&sid, stream) in guard.iter() {
            if sid == preferred_stream_id {
                continue;
            }
            if stream.has_deferred_successor() {
                let _ = self.try_resume_deferred_successor_on_stream(sid, stream);
            }
        }
    }

    /// Resume a deferred backpressure successor on `stream`.
    pub(crate) fn try_resume_deferred_successor_on_stream(
        &self,
        stream_id: StreamId,
        stream: &Stream,
    ) -> bool {
        if !stream.has_deferred_successor() {
            return false;
        }
        let role = stream.role_state();
        let epoch = role.epoch;
        if role.is_epoch_sealed(epoch)
            || self.is_epoch_sealed(stream_id, epoch)
            || role.primary_replica_at(epoch).is_none()
        {
            return false;
        }
        // Admission and active Primary role/seal checks are enforced atomically
        // inside `try_create_deferred_successor_as_primary` under
        // `writers.lock()` -> `inner.write()` (OPEN-001).
        if let Some(n) = stream.try_create_deferred_successor_as_primary() {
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
    pub(super) fn gate_seal_on_quorum(&self, barrier: PendingSealBarrier) {
        let ready = {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&barrier.stream_id) else {
                return;
            };
            let role = stream.role_state();
            if role.is_epoch_sealed(barrier.epoch)
                || self.is_epoch_sealed(barrier.stream_id, barrier.epoch)
            {
                return;
            }
            let Some(replica) = role.primary_replica_at(barrier.epoch) else {
                return;
            };
            if replica.is_standalone() {
                Some(barrier)
            } else {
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
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&barrier.stream_id) else {
            return;
        };
        let role = stream.role_state();
        if role.primary_replica_at(barrier.epoch).is_none()
            || role.is_epoch_sealed(barrier.epoch)
            || self.is_epoch_sealed(barrier.stream_id, barrier.epoch)
        {
            return;
        }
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
            self.enqueue_acked_flush_on_stream(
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
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return;
        };
        let role = stream.role_state();
        if role.primary_replica_at(epoch).is_none()
            || role.is_epoch_sealed(epoch)
            || self.is_epoch_sealed(stream_id, epoch)
        {
            return;
        }
        self.enqueue_acked_flush_on_stream(
            stream_id,
            stream,
            extent_id,
            start_offset,
            end_offset,
            epoch,
        );
    }

    pub(super) fn enqueue_acked_flush_on_stream(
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
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return;
        };
        self.send_forward_checksum_on_stream(stream, stream_id, sealed_extent_id);
    }

    pub(crate) fn send_forward_checksum_on_stream(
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
        if stream.role_state().primary_replica_at(epoch).is_none() {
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
}
