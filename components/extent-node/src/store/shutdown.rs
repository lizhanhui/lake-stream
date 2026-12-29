//! Graceful `SIGTERM` / Spot-reclaim shutdown durability helpers for `ExtentNodeStore`:
//! - Atomic `SealExtentNodePrepare` admission gating (`reject_new_seal_prepares`,
//!   `has_active_seal_prepares`, `has_seal_flush_pending`).
//! - Standalone `RF = 1` S3 active-extent sealing and multi-epoch pending Phase 2
//!   promotion (`CARBON-004` + R2-1 / R2-2).
//! - Quorum-bounded `SealedOnly` sealing for remaining `RF >= 2` S3 Primaries when
//!   fewer than `RF/2 + 1` Alive peers exist (e.g., `N = 2, RF = 2`).
//! - Backpressure-aware `UpdateExtentSealed` delivery and `flush_tx` enqueue
//!   (R2-3 / R2-4).

use std::sync::atomic::Ordering;
use std::time::Duration;

use common::types::{Epoch, ExtentId, StreamId};
use log::{error, warn};

use crate::s3_flusher::FlushRequest;
use crate::store::{ExtentNodeStore, ExtentUpdate, StreamOps};
use crate::stream::{SealOutcome, Stream, StreamWriterState};

struct SealedOnlyExtent {
    stream_id: StreamId,
    sealed_extent_id: ExtentId,
    start_offset: u64,
    end_offset: u64,
    first_timestamp_ms: u64,
    max_timestamp_ms: u64,
    epoch: Epoch,
    producer_state: Option<bytes::Bytes>,
}

#[inline]
fn sealed_only_update(sealed: SealedOnlyExtent) -> ExtentUpdate {
    ExtentUpdate::Sealed {
        stream_id: sealed.stream_id,
        sealed_extent_id: sealed.sealed_extent_id,
        start_offset: sealed.start_offset,
        end_offset: sealed.end_offset,
        first_timestamp_ms: sealed.first_timestamp_ms,
        max_timestamp_ms: sealed.max_timestamp_ms,
        new_extent_id: ExtentId(0),
        new_extent_capacity: 0,
        epoch: sealed.epoch,
        producer_state: sealed.producer_state,
    }
}

impl ExtentNodeStore {
    /// Stop accepting new Phase 1 `SealExtentNodePrepare` requests while still
    /// allowing in-flight Phase 2 `SealExtentNodeCommit` RPCs to complete during
    /// graceful shutdown. Acquires `control_lock` so any Prepare
    /// admitted before this returns is guaranteed to be reflected in
    /// `active_seal_prepares` (R2-1).
    pub fn reject_new_seal_prepares(&self) {
        let _control = self.control_lock.lock();
        self.rejecting_seal_prepare.store(true, Ordering::Release);
    }

    /// Return whether any admitted `SealExtentNodePrepare` handler is currently
    /// executing (e.g. draining in-flight writers before calling `stream.seal()`).
    pub fn has_active_seal_prepares(&self) -> bool {
        self.active_seal_prepares.load(Ordering::Acquire) > 0
    }

    /// Return whether any stream on this node has an extent awaiting SM Phase 2
    /// `SealExtentNodeCommit` to enqueue its S3 flush.
    pub fn has_seal_flush_pending(&self) -> bool {
        let guard = self.streams.pin();
        guard
            .iter()
            .any(|(_, stream)| stream.has_seal_flush_pending())
    }

    /// Post-ingress safety net for standalone (`RF = 1`) S3 Primary extents that
    /// were fenced by Phase 1 `SealExtentNodePrepare` (`FLAG_SEAL_FLUSH_PENDING`)
    /// across **any** epoch (including older epochs replaced by a newer
    /// `RegisterExtent` on this node — R2-2) and did not receive Phase 2
    /// `SealExtentNodeCommit` before TCP ingress closed.
    ///
    /// Returns the `ExtentUpdate::Sealed` notifications to be delivered to SM
    /// with awaited backpressure via [`Self::deliver_shutdown_sealed_updates`]
    /// (R2-3). Does NOT falsely mark `FLAG_SM_SEAL_ACKED` locally.
    pub fn promote_standalone_pending_seal_flushes_for_shutdown(&self) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }
        let guard = self.streams.pin();
        let mut updates = Vec::new();
        for (stream_id, stream) in guard.iter() {
            if !stream.storage_class().uses_s3() {
                continue;
            }
            let view = stream.view();
            let current_epoch_standalone = view
                .primary_replica_at(view.epoch)
                .is_some_and(|r| r.is_standalone());
            let promoted =
                stream.promote_pending_seal_flushes_for_shutdown(current_epoch_standalone);
            for (eid, start_offset, end_offset, min_ts, max_ts, ext_epoch) in promoted {
                let ps = stream
                    .cached_sealed_producer_state(eid, end_offset)
                    .flatten();
                let sealed = SealedOnlyExtent {
                    stream_id: *stream_id,
                    sealed_extent_id: eid,
                    start_offset,
                    end_offset,
                    first_timestamp_ms: min_ts,
                    max_timestamp_ms: max_ts,
                    epoch: ext_epoch,
                    producer_state: ps,
                };
                updates.push(sealed_only_update(sealed));
            }
        }
        updates
    }

    pub(crate) fn execute_shutdown_seal_standalone(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        epoch: Epoch,
    ) -> (SealOutcome, Option<bytes::Bytes>) {
        let view = stream.view();
        if view
            .primary_replica_at(epoch)
            .is_none_or(|r| !r.is_standalone())
        {
            return (SealOutcome::Skipped, None);
        }
        let outcome =
            stream.seal_active_only_with_state(state, None, false, self.producer_id_expiration_ms);
        if let SealOutcome::SealedOnly {
            sealed_extent_id,
            end_offset,
            ..
        } = &outcome
        {
            stream.mark_extent_quorum_sealed(*sealed_extent_id);
            // Authorize local S3 upload unconditionally (P1-1) so Step 6
            // always uploads acknowledged data even if SM is unreachable or
            // rejects `UpdateExtentSealed`. Do NOT falsely set
            // `FLAG_SM_SEAL_ACKED` when `update_tx` is present.
            stream.mark_extent_flush_authorized(*sealed_extent_id);
            if self.update_tx.is_none() {
                stream.mark_extent_sm_seal_acked(*sealed_extent_id);
            }
            let ps = stream.encode_producer_state_snapshot_with_state(
                state,
                Some(*end_offset),
                crate::producer_state::unix_now_ms(),
                self.producer_id_expiration_ms,
            );
            (outcome, ps)
        } else {
            (outcome, None)
        }
    }

    pub(crate) fn execute_shutdown_seal_replicated(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        epoch: Epoch,
        target_end: u64,
    ) -> (SealOutcome, bool, Option<bytes::Bytes>) {
        let view = stream.view();
        if view.is_epoch_sealed(epoch)
            || self.is_epoch_sealed(stream.id, epoch)
            || view
                .primary_replica_at(epoch)
                .is_none_or(|r| r.is_standalone())
        {
            return (SealOutcome::Skipped, false, None);
        }
        let (outcome, full_match) = stream.seal_active_only_at_offset_with_state(
            state,
            target_end,
            self.producer_id_expiration_ms,
        );
        if let SealOutcome::SealedOnly {
            sealed_extent_id,
            start_offset,
            end_offset,
            ..
        } = &outcome
        {
            stream.mark_extent_quorum_sealed(*sealed_extent_id);
            if end_offset > start_offset {
                stream.mark_extent_flush_authorized(*sealed_extent_id);
            }
            if self.update_tx.is_none() {
                stream.mark_extent_sm_seal_acked(*sealed_extent_id);
            }
            let ps = stream.encode_producer_state_snapshot_with_state(
                state,
                Some(*end_offset),
                crate::producer_state::unix_now_ms(),
                self.producer_id_expiration_ms,
            );
            (outcome, full_match, ps)
        } else {
            (outcome, full_match, None)
        }
    }

    /// Locally seal all non-empty standalone (`RF = 1`) `StorageClass::S3` Primary
    /// active extents on graceful shutdown (`CARBON-004` + R2-1) — including any
    /// standalone RF=1 active extent whose epoch was fenced by an interrupted
    /// Phase 1 Prepare before ingress closed — and return their `ExtentUpdate::Sealed`
    /// notifications for backpressure-aware delivery to SM.
    pub async fn seal_standalone_s3_active_extents_for_shutdown_updates(
        &self,
    ) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }
        let candidates: Vec<(StreamId, Epoch, std::sync::Arc<Stream>)> = {
            let guard = self.streams.pin();
            guard
                .iter()
                .filter_map(|(stream_id, stream)| {
                    let view = stream.view();
                    let epoch = view.epoch;
                    let replica = view.primary_replica_at(epoch)?;
                    if !replica.is_standalone() || !stream.storage_class().uses_s3() {
                        return None;
                    }
                    stream
                        .has_non_empty_mutable_extent_at_epoch(epoch)
                        .then(|| (*stream_id, epoch, std::sync::Arc::clone(stream)))
                })
                .collect()
        };

        let mut updates = Vec::new();
        for (stream_id, epoch, stream) in candidates {
            let Some((outcome, ps)) = self
                .submit_stream_op_inline(
                    &stream,
                    |state| self.execute_shutdown_seal_standalone(&stream, state, epoch),
                    |reply| StreamOps::ShutdownSealStandalone { epoch, reply },
                )
                .await
            else {
                continue;
            };
            if let SealOutcome::SealedOnly {
                sealed_extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
                ..
            } = outcome
            {
                let sealed = SealedOnlyExtent {
                    stream_id,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    epoch,
                    producer_state: ps,
                };
                updates.push(sealed_only_update(sealed));
            }
        }
        updates
    }

    /// Convenience wrapper over
    /// [`Self::seal_standalone_s3_active_extents_for_shutdown_updates`] that best-effort
    /// enqueues updates via `try_send` and returns the count sealed.
    pub async fn seal_standalone_s3_active_extents_for_shutdown(&self) -> usize {
        let updates = self
            .seal_standalone_s3_active_extents_for_shutdown_updates()
            .await;
        let count = updates.len();
        if let Some(ref update_tx) = self.update_tx {
            for upd in updates {
                let _ = update_tx.try_send(upd);
            }
        }
        count
    }

    /// Quorum-bounded `SealedOnly` shutdown seal for remaining `RF >= 2` S3
    /// Primary active extents that could not be evacuated during `isolate_self`
    /// because fewer than `RF/2 + 1` Alive peers remained (e.g., `N = 2, RF = 2`).
    ///
    /// Runs AFTER TCP ingress closes (no new appends can arrive) and WHILE
    /// `self.downstream` is still connected so in-flight secondary watermarks
    /// can finish settling.
    pub async fn seal_replicated_s3_primary_extents_for_shutdown(
        &self,
        wait_budget: Duration,
    ) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }

        // Step 1: Wait briefly for any already-forwarded appends to receive
        // secondary watermarks while downstream TCP sessions are still open.
        if !wait_budget.is_zero() {
            let deadline = tokio::time::Instant::now() + wait_budget;
            loop {
                let any_pending = {
                    let guard = self.streams.pin();
                    guard.iter().any(|(stream_id, stream)| {
                        let view = stream.view();
                        let epoch = view.epoch;
                        if view.is_epoch_sealed(epoch)
                            || self.is_epoch_sealed(*stream_id, epoch)
                            || !stream.storage_class().uses_s3()
                        {
                            return false;
                        }
                        let Some(replica) = view.primary_replica_at(epoch) else {
                            return false;
                        };
                        !replica.is_standalone()
                            && stream
                                .ack_queue()
                                .is_some_and(|aq| aq.has_pending_acks(epoch))
                    })
                };
                if !any_pending || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        // Step 2: Discover unfenced RF >= 2 S3 Primary streams with active extents
        // (including 0-record tail extents `[N, N)` left by `TimeBasedFlush` or fresh
        // stream creation so full `N = 2, RF = 2` graceful restarts cleanly transition
        // `[N, N)` to `Flushed` and reopen on restart — P1-2).
        let candidates: Vec<(StreamId, Epoch, std::sync::Arc<Stream>)> = {
            let guard = self.streams.pin();
            guard
                .iter()
                .filter_map(|(stream_id, stream)| {
                    let view = stream.view();
                    let epoch = view.epoch;
                    if view.is_epoch_sealed(epoch)
                        || self.is_epoch_sealed(*stream_id, epoch)
                        || !stream.storage_class().uses_s3()
                    {
                        return None;
                    }
                    let replica = view.primary_replica_at(epoch)?;
                    if replica.is_standalone() {
                        return None;
                    }
                    stream
                        .mutable_extent_bounds_at_epoch(epoch)
                        .map(|_| (*stream_id, epoch, std::sync::Arc::clone(stream)))
                })
                .collect()
        };

        let mut updates = Vec::new();
        for (stream_id, epoch, stream) in candidates {
            let bounds = stream.mutable_extent_bounds_at_epoch(epoch);
            let committed = stream
                .ack_queue()
                .and_then(|aq| aq.committed_end_offset(epoch));
            let target_end = match (bounds, committed) {
                (Some((start_offset, next_offset)), Some(committed_end))
                    if next_offset > start_offset && committed_end > start_offset =>
                {
                    Some(committed_end.clamp(start_offset, next_offset))
                }
                (Some((start_offset, next_offset)), _) if next_offset == start_offset => {
                    Some(start_offset)
                }
                _ => None,
            };
            let Some(target_end) = target_end else {
                continue;
            };
            let Some((sealed_outcome, crc_finalized, ps)) = self
                .submit_stream_op_inline(
                    &stream,
                    |state| {
                        self.execute_shutdown_seal_replicated(&stream, state, epoch, target_end)
                    },
                    |reply| StreamOps::ShutdownSealReplicated {
                        epoch,
                        target_end,
                        reply,
                    },
                )
                .await
            else {
                continue;
            };

            if let SealOutcome::SealedOnly {
                sealed_extent_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            } = sealed_outcome
            {
                if crc_finalized {
                    // Send finalized CRC32 to secondaries while downstream is still open.
                    self.send_forward_checksum(stream_id, sealed_extent_id);
                }
                let sealed = SealedOnlyExtent {
                    stream_id,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    epoch,
                    producer_state: ps,
                };
                updates.push(sealed_only_update(sealed));
            }
        }
        updates
    }

    /// Deliver shutdown `ExtentUpdate::Sealed` notifications to `update_tx` with
    /// awaited backpressure (never silently dropping on a full 1024-entry channel
    /// — R2-3). Returns `true` iff every update was enqueued before `deadline`.
    pub async fn deliver_shutdown_sealed_updates(
        &self,
        updates: Vec<ExtentUpdate>,
        deadline: tokio::time::Instant,
    ) -> bool {
        let Some(ref update_tx) = self.update_tx else {
            return true;
        };
        for update in updates {
            match tokio::time::timeout_at(deadline, update_tx.send(update)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    warn!("deliver_shutdown_sealed_updates: update channel closed");
                    return false;
                }
                Err(_) => {
                    warn!(
                        "deliver_shutdown_sealed_updates: timed out waiting for update queue capacity"
                    );
                    return false;
                }
            }
        }
        true
    }

    /// Enqueue every `FLAG_FLUSH_AUTHORIZED` unflushed S3 extent across all streams
    /// into `flush_tx` with awaited backpressure up to `deadline` (R2-4), ensuring
    /// shutdown S3 drain never silently drops authorized extents when `flush_tx` is
    /// full while S3 workers are draining.
    ///
    /// Returns the number of extents enqueued in this pass. Logs an error if any
    /// authorized extents could not be enqueued before `deadline`.
    pub async fn enqueue_all_authorized_flushes_for_shutdown(
        &self,
        deadline: tokio::time::Instant,
    ) -> usize {
        let Some(ref flush_tx) = self.flush_tx else {
            return 0;
        };

        let pending: Vec<FlushRequest> = {
            let guard = self.streams.pin();
            let mut reqs = Vec::new();
            for (stream_id, stream) in guard.iter() {
                for (extent_id, start_offset, end_offset, ext_epoch) in
                    stream.flush_authorized_extents()
                {
                    if stream.start_flush(extent_id) {
                        reqs.push(FlushRequest {
                            stream_id: *stream_id,
                            extent_id,
                            start_offset,
                            end_offset,
                            epoch: ext_epoch,
                            check_exists_before_put: false,
                        });
                    }
                }
            }
            reqs
        };

        let total = pending.len();
        let mut enqueued = 0usize;
        let mut iter = pending.into_iter();
        while let Some(req) = iter.next() {
            let sid = req.stream_id;
            let eid = req.extent_id;
            let fail_reason = match tokio::time::timeout_at(deadline, flush_tx.send(req)).await {
                Ok(Ok(())) => {
                    enqueued += 1;
                    continue;
                }
                Ok(Err(_)) => "flush channel closed",
                Err(_) => "timed out",
            };
            let guard = self.streams.pin();
            if let Some(stream) = guard.get(&sid) {
                stream.finish_flush(eid);
            }
            for rem in iter {
                if let Some(stream) = guard.get(&rem.stream_id) {
                    stream.finish_flush(rem.extent_id);
                }
            }
            error!(
                "enqueue_all_authorized_flushes_for_shutdown: {fail_reason} with {}/{total} authorized extent(s) still unqueued",
                total - enqueued
            );
            break;
        }
        enqueued
    }
}
