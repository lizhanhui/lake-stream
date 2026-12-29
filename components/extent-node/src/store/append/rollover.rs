use std::sync::Arc;

use common::types::{Epoch, ExtentId, StorageClass, StreamId};
use log::{debug, info, warn};
use rpc::frame::{Frame, VariableHeader};

use crate::ack_queue::PendingSealBarrier;
use crate::store::register::RegisterExtentCmd;
use crate::store::seal::SealCommitCmd;
use crate::store::{ExtentNodeStore, ExtentUpdate, ForwardJob, StreamOps};
use crate::stream::{
    SealNotification, SealOutcome, SealReason, Stream, StreamWriterState, jittered_threshold,
};

impl ExtentNodeStore {
    fn seal_reason_due(&self, stream: &Stream, reason: SealReason) -> bool {
        match reason {
            SealReason::IdleShrink => {
                let shrink_threshold = jittered_threshold(stream.id, self.idle_shrink_threshold);
                stream.should_idle_shrink(shrink_threshold)
            }
            SealReason::TimeBasedFlush => {
                let flush_threshold = jittered_threshold(stream.id, self.flush_interval);
                stream.should_time_based_flush(flush_threshold)
            }
            SealReason::ExtentFull | SealReason::JournalReclaim => true,
        }
    }

    /// Seal and replace the active extent under exclusive writer ownership.
    pub(crate) fn seal_and_create_on_stream(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        reason: SealReason,
    ) -> SealOutcome {
        let outcome = self.try_seal_and_create(stream, state, reason);
        // Only a sealed extent awaiting a successor can carry a floor across turns.
        if matches!(reason, SealReason::ExtentFull) && !stream.has_deferred_successor() {
            state.require_framed_append(0);
        }
        outcome
    }

    fn try_seal_and_create(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        reason: SealReason,
    ) -> SealOutcome {
        // Reserve checksum (and possibly init) before sealing. Check epoch,
        // role, active extent state, and tick thresholds first so fenced or
        // skipped seals never mask `EpochSealed` or inflate denial counters.
        let (targets, frames) = {
            let view = stream.view();
            let epoch = view.epoch;
            if view.is_epoch_sealed(epoch) || view.primary_replica_at(epoch).is_none() {
                return SealOutcome::Skipped;
            }
            let Some(active) = view.extents.last() else {
                return SealOutcome::Skipped;
            };
            if active.state() != common::types::ExtentState::Mutable {
                return SealOutcome::Skipped;
            }
            // A view pins retired arenas. Only keep the senders across rollover.
            (
                view.downstream_txs.clone(),
                1 + usize::from(active.needs_init_forward()),
            )
        };
        if !self.seal_reason_due(stream, reason) {
            return SealOutcome::Skipped;
        }
        let Ok(mut permits) = crate::downstream::Fanout::reserve(
            &targets,
            frames,
            frames * crate::downstream::charge(0),
            true,
        ) else {
            return SealOutcome::DownstreamBusy;
        };
        let stream_id = stream.id;
        let init = {
            let view = stream.view();
            if view.storage_class.uses_journal() {
                match self.reserve_init(stream.id, view.epoch, view.next_extent_id) {
                    Ok(ticket) => Some(ticket),
                    // Under pressure reclaim must still be able to seal and
                    // flush data without publishing an unjournaled successor.
                    Err(_)
                        if matches!(
                            reason,
                            SealReason::JournalReclaim | SealReason::ExtentFull
                        ) =>
                    {
                        None
                    }
                    Err(_) => return SealOutcome::Skipped,
                }
            } else {
                None
            }
        };
        let allow_successor = !stream.storage_class().uses_journal() || init.is_some();
        let t0 = std::time::Instant::now();
        let outcome = stream.seal_and_create_next_as_primary_with_state(
            state,
            reason,
            allow_successor,
            self.producer_id_expiration_ms,
        );
        let seal_us = t0.elapsed().as_micros();
        let view = stream.view();
        match &outcome {
            SealOutcome::RolledOver(n) => {
                if view.storage_class.uses_journal() && n.end_offset > n.start_offset {
                    let ps = stream
                        .cached_sealed_producer_state(n.sealed_extent_id, n.end_offset)
                        .flatten();
                    self.submit_journal_record(journal::JournalRecord::SealExtent {
                        stream_id,
                        epoch: n.epoch,
                        extent_id: n.sealed_extent_id,
                        start_offset: n.start_offset,
                        end_offset: n.end_offset,
                        first_timestamp_ms: n.first_timestamp_ms,
                        max_timestamp_ms: n.max_timestamp_ms,
                        producer_state: ps,
                    });
                }
                drop(view);
                if let Some(ticket) = init
                    && let Err((_, msg)) = ticket.submit(stream)
                {
                    warn!("journal rollover failed for stream {stream_id}: {msg}");
                    return SealOutcome::Skipped;
                }
                self.send_forward_checksum_on_stream(
                    stream,
                    stream_id,
                    n.sealed_extent_id,
                    &mut permits,
                );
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
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            } => {
                if view.storage_class.uses_journal() && *end_offset > *start_offset {
                    let ps = stream
                        .cached_sealed_producer_state(*sealed_extent_id, *end_offset)
                        .flatten();
                    self.submit_journal_record(journal::JournalRecord::SealExtent {
                        stream_id,
                        epoch: *epoch,
                        extent_id: *sealed_extent_id,
                        start_offset: *start_offset,
                        end_offset: *end_offset,
                        first_timestamp_ms: *first_timestamp_ms,
                        max_timestamp_ms: *max_timestamp_ms,
                        producer_state: ps,
                    });
                }
                drop(view);
                self.send_forward_checksum_on_stream(
                    stream,
                    stream_id,
                    *sealed_extent_id,
                    &mut permits,
                );
                warn!(
                    "seal_and_create: stream={}, sealed={} (end_offset={}) without successor due to backpressure, reason={:?}, duration={}us",
                    stream_id, sealed_extent_id, end_offset, reason, seal_us,
                );
            }
            SealOutcome::Skipped | SealOutcome::DownstreamBusy => {}
        }
        outcome
    }

    /// Test helper: seal and create via `stream`'s single-writer pipeline.
    #[cfg(test)]
    pub(crate) fn seal_and_create(&self, stream_id: StreamId, reason: SealReason) -> SealOutcome {
        let Some(stream) = self.streams.pin().get(&stream_id).cloned() else {
            return SealOutcome::Skipped;
        };
        if let Ok(mut guard) = stream.try_acquire_leader(1) {
            let outcome = guard
                .with_state_mut(|state| self.seal_and_create_on_stream(&stream, state, reason));
            let _ = guard.finish();
            outcome
        } else {
            SealOutcome::Skipped
        }
    }

    /// Core single-writer deferred successor resume (called inside `&mut StreamWriterState`).
    pub(super) fn resume_deferred_successor_inner(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
    ) -> Option<SealNotification> {
        let stream_id = stream.id;
        {
            let view = stream.view();
            view.deferred_successor?;
            let epoch = view.epoch;
            if view.is_epoch_sealed(epoch)
                || self.is_epoch_sealed(stream_id, epoch)
                || view.primary_replica_at(epoch).is_none()
            {
                return None;
            }
        }
        let init = {
            let view = stream.view();
            if view.storage_class.uses_journal() {
                Some(
                    self.reserve_init(stream.id, view.epoch, view.next_extent_id)
                        .ok()?,
                )
            } else {
                None
            }
        };
        let notification = stream.try_create_deferred_successor_as_primary_with_state(state)?;
        if let Some(ticket) = init {
            ticket.submit(stream).ok()?;
        }
        Some(notification)
    }

    /// Post-resume notification dispatch (outside `&mut StreamWriterState`).
    pub(crate) fn dispatch_resumed_deferred_successor(
        &self,
        stream_id: StreamId,
        stream: &Stream,
        n: SealNotification,
    ) {
        info!(
            "resumed stream {} after backpressure: sealed={}, new={}, capacity={}, epoch={}",
            stream_id, n.sealed_extent_id, n.new_extent_id, n.new_extent_capacity, n.epoch,
        );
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
            let producer_state = stream
                .cached_sealed_producer_state(n.sealed_extent_id, n.end_offset)
                .flatten();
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
    }

    /// Resume a deferred backpressure successor on `stream` while already holding
    /// exclusive single-writer `&mut StreamWriterState`.
    pub(crate) fn try_resume_deferred_successor_on_stream(
        &self,
        stream_id: StreamId,
        stream: &Stream,
        state: &mut StreamWriterState,
    ) -> bool {
        if let Some(n) = self.resume_deferred_successor_inner(stream, state) {
            self.dispatch_resumed_deferred_successor(stream_id, stream, n);
            true
        } else {
            false
        }
    }

    /// Proactively wake `preferred_stream_id` and any other Primary streams on
    /// this ExtentNode waiting in `deferred_successor` after an S3 flush frees
    /// shared node-wide `ArenaBudget`.
    ///
    /// Pre-filters lock-free via `stream.has_deferred_successor()` (0 ns for
    /// non-backpressured streams) and routes actual resumes through `in_flight`.
    pub(crate) async fn try_resume_deferred_successors_after_flush(
        &self,
        preferred_stream_id: StreamId,
    ) {
        let candidates: Vec<(StreamId, Arc<Stream>)> = {
            let guard = self.streams.pin();
            let mut list = Vec::new();
            if let Some(stream) = guard.get(&preferred_stream_id)
                && stream.has_deferred_successor()
            {
                list.push((preferred_stream_id, Arc::clone(stream)));
            }
            for (&sid, stream) in guard.iter() {
                if sid != preferred_stream_id && stream.has_deferred_successor() {
                    list.push((sid, Arc::clone(stream)));
                }
            }
            list
        };
        for (sid, stream) in candidates {
            let notif = self
                .submit_stream_op_inline(
                    &stream,
                    |state| self.resume_deferred_successor_inner(&stream, state),
                    |reply| StreamOps::ResumeDeferredSuccessor { reply },
                )
                .await
                .flatten();
            if let Some(n) = notif {
                self.dispatch_resumed_deferred_successor(sid, &stream, n);
            }
        }
    }

    /// Dispatch post-seal side effects for a [`SealOutcome`].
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
            SealOutcome::Skipped | SealOutcome::DownstreamBusy => {}
        }
    }

    /// Gate an autonomous seal notification (and subsequent S3 flush) until write
    /// quorum (`Primary + RF/2 Secondaries`) covers `[start_offset, end_offset)`.
    pub(super) fn gate_seal_on_quorum(&self, barrier: PendingSealBarrier) {
        let ready = {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&barrier.stream_id) else {
                return;
            };
            let view = stream.view();
            if view.is_epoch_sealed(barrier.epoch)
                || self.is_epoch_sealed(barrier.stream_id, barrier.epoch)
            {
                return;
            }
            let Some(replica) = view.primary_replica_at(barrier.epoch) else {
                return;
            };
            if replica.is_standalone() && !view.storage_class.uses_journal() {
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
    /// Uses the sealed extent's cached producer state snapshot (zero locks!).
    pub(crate) fn complete_quorum_seal(&self, barrier: PendingSealBarrier) {
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&barrier.stream_id) else {
            return;
        };
        let view = stream.view();
        if view.primary_replica_at(barrier.epoch).is_none()
            || view.is_epoch_sealed(barrier.epoch)
            || self.is_epoch_sealed(barrier.stream_id, barrier.epoch)
        {
            return;
        }
        stream.mark_extent_quorum_sealed(barrier.sealed_extent_id);

        if let Some(ref tx) = self.update_tx {
            let producer_state = stream
                .cached_sealed_producer_state(barrier.sealed_extent_id, barrier.end_offset)
                .flatten();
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

    pub(crate) fn mark_extent_sm_seal_acked(&self, stream_id: StreamId, extent_id: ExtentId) {
        let guard = self.streams.pin();
        if let Some(stream) = guard.get(&stream_id) {
            stream.mark_extent_sm_seal_acked(extent_id);
        }
    }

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
        let view = stream.view();
        if view.primary_replica_at(epoch).is_none()
            || view.is_epoch_sealed(epoch)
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
    pub(crate) fn send_forward_checksum(&self, stream_id: StreamId, sealed_extent_id: ExtentId) {
        let guard = self.streams.pin();
        let Some(stream) = guard.get(&stream_id) else {
            return;
        };
        let view = stream.view();
        match view.reserve_checksum(sealed_extent_id) {
            Ok(mut permits) => self.send_forward_checksum_on_stream(
                stream,
                stream_id,
                sealed_extent_id,
                &mut permits,
            ),
            Err(error) => {
                // Terminal seals must fence the old epoch even on a failed link.
                // Unlike autonomous rollover there will be no subsequent data.
                for tx in &view.downstream_txs {
                    tx.record_control_drop();
                }
                warn!(
                    "terminal checksum unavailable: stream={stream_id} extent={sealed_extent_id} reason={error:?}"
                );
            }
        }
    }

    pub(crate) fn send_forward_checksum_on_stream(
        &self,
        stream: &Stream,
        stream_id: StreamId,
        sealed_extent_id: ExtentId,
        permits: &mut crate::downstream::Fanout<'_>,
    ) {
        let view = stream.view();
        if !view.has_secondaries() {
            return;
        }
        let Some(ext) = view.find_extent(sealed_extent_id) else {
            return;
        };
        let checksum = ext.finalized_crc32().unwrap_or(0);
        let committed_bytes = ext.committed_data().len() as u64;
        let epoch = ext.epoch;
        if view.primary_replica_at(epoch).is_none() {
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
        stream.forward_reserved(&view, sealed_extent_id, None, frame, permits);
    }

    /// Execute one [`StreamOps`] with exclusive single-writer ownership of `stream`.
    pub(super) fn execute_stream_op(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        op: StreamOps,
    ) {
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
                    state,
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
                    state,
                    SealCommitCmd {
                        request_id,
                        extent_id,
                        epoch,
                        start_offset,
                        end_offset,
                    },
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
                writer_token,
                decoded_producer_state,
                reply,
            } => {
                let frame = self.execute_register_extent_on_stream(
                    stream,
                    state,
                    RegisterExtentCmd {
                        request_id,
                        extent_id,
                        role,
                        start_offset,
                        epoch,
                        replication_factor,
                        storage_class,
                        timestamp_type,
                        policy: &policy,
                        replica_addrs,
                        timestamp_floor_ms,
                        trim_offset,
                        writer_token,
                        decoded_producer_state,
                    },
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
                let drained = stream.take_all_extents_with_state(state);
                let _ = reply.send(drained);
            }
            StreamOps::MarkExtentFlushed {
                extent_id,
                expected_epoch,
                reply,
            } => {
                let res = stream.mark_extent_flushed_with_state(state, extent_id, expected_epoch);
                let _ = reply.send(res);
            }
            StreamOps::ResumeDeferredSuccessor { reply } => {
                let res = self.resume_deferred_successor_inner(stream, state);
                let _ = reply.send(res);
            }
            StreamOps::ReleaseSpares { reply } => {
                stream.release_spares(state);
                let _ = reply.send(());
            }
            StreamOps::EvictExpiredFlushed { ttl, reply } => {
                let count = stream.evict_expired_flushed_extents_with_state(state, ttl);
                let _ = reply.send(count);
            }
            StreamOps::CaptureProducerSnapshot {
                max_end_offset,
                now_ms,
                expiration_ms,
                reply,
            } => {
                let ps = stream.encode_producer_state_snapshot_with_state(
                    state,
                    max_end_offset,
                    now_ms,
                    expiration_ms,
                );
                let _ = reply.send(ps);
            }
            StreamOps::ShutdownSealStandalone { epoch, reply } => {
                let res = self.execute_shutdown_seal_standalone(stream, state, epoch);
                let _ = reply.send(res);
            }
            StreamOps::ShutdownSealReplicated {
                epoch,
                target_end,
                reply,
            } => {
                let res = self.execute_shutdown_seal_replicated(stream, state, epoch, target_end);
                let _ = reply.send(res);
            }
            StreamOps::JournalReclaim { extent_id, reply } => {
                let outcome = self.execute_journal_reclaim_seal(stream, state, extent_id);
                let _ = reply.send(outcome);
            }
        }
    }

    /// Execute one queued Secondary [`ForwardJob`] under exclusive single-writer ownership.
    pub(super) fn execute_forward_job(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        job: ForwardJob,
    ) {
        match job {
            ForwardJob::InitExtent { frame } => {
                self.execute_forward_init_extent_on_stream(stream, state, &frame);
            }
            ForwardJob::Single { frame, reply } => {
                let resp = self.execute_forward_on_stream(stream, state, &frame);
                let _ = reply.send(resp);
            }
            ForwardJob::Batch { frames, reply } => {
                let resp = self.execute_forward_batch_on_stream(stream, state, &frames);
                let _ = reply.send(resp);
            }
            ForwardJob::BatchFrame { frame, reply } => {
                let resp = self.execute_forward_batch_frame_on_stream(stream, state, &frame);
                let _ = reply.send(resp);
            }
            ForwardJob::Checksum { frame } => {
                self.execute_forward_checksum_on_stream(stream, state, &frame);
            }
            ForwardJob::Flushed { frame, reply } => {
                let resp = self.execute_forward_flushed_on_stream(stream, state, &frame);
                let _ = reply.send(resp);
            }
        }
    }
}
