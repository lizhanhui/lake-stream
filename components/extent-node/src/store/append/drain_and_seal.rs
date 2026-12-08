use std::sync::atomic::Ordering;

use common::types::{Epoch, ErrorCode, ExtentId, StorageClass, StreamId};
use log::{debug, info, warn};
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;

use crate::ack_queue::PendingSealBarrier;
use crate::producer_state::unix_now_ms;
use crate::store::{AppendJob, ExtentNodeStore, ExtentUpdate};
use crate::stream::{SealOutcome, SealReason, Stream, jittered_threshold};

impl ExtentNodeStore {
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
    pub(super) async fn drain_follower_jobs(
        &self,
        stream_id: StreamId,
    ) -> SmallVec<[SealOutcome; 1]> {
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
                                    ErrorCode::PayloadTooLarge,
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

    /// Proactively wake `preferred_stream_id` and any other Primary streams on
    /// this ExtentNode waiting in `deferred_successor` after an S3 flush frees
    /// shared node-wide `ArenaBudget`.
    pub(crate) fn try_resume_deferred_successors_after_flush(&self, preferred_stream_id: StreamId) {
        let _transition = self.role_transition.read().unwrap();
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
    pub(super) fn gate_seal_on_quorum(&self, barrier: PendingSealBarrier) {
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
    pub(super) fn enqueue_acked_flush_locked(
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
    pub(super) fn send_forward_checksum_locked(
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
}
