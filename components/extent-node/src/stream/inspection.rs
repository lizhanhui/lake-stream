use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::types::{Epoch, ExtentId, ExtentState, Offset};
use rpc::frame::Frame;

use super::pipeline::StreamWriterState;
use super::{
    EvictedExtentMeta, Stream, StreamResourceStats, StreamView, drop_extents_off_hot_path,
};
use crate::extent::{Extent, ExtentWriter};

/// Atomic lock-free snapshot of per-stream read metadata captured from a single
/// [`ArcSwap<StreamView>`] load so `handle_read` runs with zero locks and zero
/// atomic RMWs.
pub(crate) struct ReadSnapshot {
    pub view: Arc<StreamView>,
    pub local_max: u64,
    pub cur_epoch_start: u64,
    pub extent: Option<Extent>,
    pub ext_quorum_sealed: bool,
    pub ext_sealed: bool,
    pub evicted: Option<EvictedExtentMeta>,
}

impl Stream {
    /// Whether this stream can accept appends (its last extent is active/unsealed).
    pub fn is_mutable(&self) -> bool {
        self.view
            .load()
            .extents
            .last()
            .map(|e| e.state() == ExtentState::Mutable)
            .unwrap_or(false)
    }

    /// The extent ID of the active (last) extent, or None if no extents.
    pub fn mutable_extent_id(&self) -> Option<ExtentId> {
        self.view.load().extents.last().map(|e| e.id)
    }

    /// The extent ID of the last mutable extent at the given epoch.
    pub fn mutable_extent_at_epoch(&self, epoch: Epoch) -> Option<ExtentId> {
        self.view
            .load()
            .extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.state() == ExtentState::Mutable)
            .map(|e| e.id)
    }

    /// Whether the active (last) extent belongs to `epoch`, is unsealed, and
    /// holds at least one committed record (`readable_offset_span() > 0`).
    pub fn has_non_empty_mutable_extent_at_epoch(&self, epoch: Epoch) -> bool {
        self.view.load().extents.last().is_some_and(|e| {
            e.epoch == epoch && e.state() == ExtentState::Mutable && e.readable_offset_span() > 0
        })
    }

    /// The last sealed extent at the given epoch.
    pub fn last_immutable_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        self.view.load().last_immutable_extent_at_epoch(epoch)
    }

    /// The highest flushed+evicted extent recorded for `epoch`, if any (`CARBON-003`).
    pub fn last_evicted_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        self.view
            .load()
            .evicted
            .latest_evicted_by_epoch
            .iter()
            .rev()
            .find(|(ep, _)| *ep == epoch)
            .map(|(_, ev)| {
                (
                    ev.extent_id,
                    ev.start_offset,
                    ev.end_offset,
                    ev.first_timestamp_ms,
                    ev.max_timestamp_ms,
                )
            })
    }

    /// The maximum offset (exclusive): the next offset that would be assigned.
    pub fn max_offset(&self) -> Offset {
        self.view.load().max_end_offset()
    }

    /// Quorum-committed exclusive tail offset (High Watermark) for `epoch` on a Primary.
    pub fn quorum_committed_offset(&self, epoch: Epoch, standalone: bool) -> Offset {
        let view = self.view.load();
        let local_max = view.max_end_offset().0;
        if standalone {
            return Offset(local_max);
        }
        let epoch_start = view
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(view.evicted.latest_evicted_end_offset);

        let quorum_end = self
            .ack_queue
            .get()
            .and_then(|aq| aq.committed_end_offset(epoch))
            .map(|q| q.min(local_max))
            .unwrap_or_else(|| epoch_start.min(local_max));
        Offset(quorum_end)
    }

    /// Compute quorum-committed exclusive tail offset (HWM) from pre-snapshotted
    /// `(local_max, epoch_start)` without reloading `StreamView`.
    #[inline]
    pub(crate) fn quorum_committed_offset_from_snapshot(
        &self,
        epoch: Epoch,
        standalone: bool,
        local_max: u64,
        epoch_start: u64,
    ) -> Offset {
        if standalone {
            return Offset(local_max);
        }
        let quorum_end = self
            .ack_queue
            .get()
            .and_then(|aq| aq.committed_end_offset(epoch))
            .map(|q| q.min(local_max))
            .unwrap_or_else(|| epoch_start.min(local_max));
        Offset(quorum_end)
    }

    /// Snapshot stream-level read state, role/epoch, and target `Extent` handle
    /// from a single lock-free `ArcSwap<StreamView>` load.
    #[inline]
    pub(crate) fn snapshot_for_read(&self, extent_id: ExtentId) -> ReadSnapshot {
        let view = self.view.load_full();
        let cur_epoch = view.epoch;
        let need_cur_epoch_start = view
            .primary_replica_at(cur_epoch)
            .is_some_and(|ri| !ri.is_standalone() || view.storage_class.uses_journal());
        let local_max = view.max_end_offset().0;
        let extent = view.find_extent(extent_id).cloned();
        let ext_quorum_sealed = extent.as_ref().is_none_or(|e| e.is_quorum_sealed());
        let ext_sealed = extent.as_ref().is_none_or(|e| e.is_immutable());
        let cur_epoch_start = if need_cur_epoch_start {
            view.extents
                .iter()
                .find(|e| e.epoch == cur_epoch)
                .map(|e| e.start_offset.0)
                .unwrap_or(view.evicted.latest_evicted_end_offset)
        } else {
            0
        };
        let evicted = if extent.is_none() {
            view.evicted.evicted_extents.get(&extent_id).copied()
        } else {
            None
        };
        ReadSnapshot {
            view,
            local_max,
            cur_epoch_start,
            extent,
            ext_quorum_sealed,
            ext_sealed,
            evicted,
        }
    }

    /// Closure-based lock-free access to an extent by ID.
    pub fn with_extent<F, R>(&self, extent_id: ExtentId, f: F) -> Option<R>
    where
        F: FnOnce(&Extent) -> R,
    {
        let view = self.view.load();
        view.find_extent(extent_id).map(f)
    }

    /// Report extents for this stream that belong to the specified epoch.
    pub fn report_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, Offset, u64, ExtentState, u64, u64)> {
        // Replayed extents are locally fenced, not quorum sealed. Reporting
        // them as mutable on SM leadership change would move the next seal's
        // lower bound past unreported predecessors. Let Prepare return the
        // entire chain for atomic reconciliation with the epoch transition.
        if self.is_recovered_from_journal_at(epoch) {
            return Vec::new();
        }
        let view = self.view.load();
        view.extents
            .iter()
            .filter(|e| e.epoch == epoch)
            .map(|e| {
                if e.is_immutable() && e.is_quorum_sealed() {
                    let end_offset = e.start_offset.0 + e.readable_offset_span();
                    let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                    (
                        e.id,
                        e.start_offset,
                        end_offset,
                        ExtentState::Immutable,
                        min_ts,
                        max_ts,
                    )
                } else {
                    (
                        e.id,
                        e.start_offset,
                        e.start_offset.0,
                        ExtentState::Mutable,
                        0,
                        0,
                    )
                }
            })
            .collect()
    }

    /// Return `(extent_id, quorum_committed_end_offset)` for this stream's
    /// active extent at `epoch` when at least one quorum-committed record exists
    /// beyond `start_offset`.
    pub fn mutable_extent_quorum_progress(
        &self,
        epoch: Epoch,
        standalone: bool,
    ) -> Option<(ExtentId, u64)> {
        let (extent_id, start_offset, local_end) = {
            let view = self.view.load();
            let ext = view.extents.last()?;
            if ext.epoch != epoch || ext.state() != ExtentState::Mutable {
                return None;
            }
            (ext.id, ext.start_offset.0, ext.next_offset().0)
        };
        let committed_end = if standalone {
            local_end
        } else {
            self.ack_queue
                .get()?
                .committed_end_offset(epoch)?
                .min(local_end)
        };
        (committed_end > start_offset).then_some((extent_id, committed_end))
    }

    /// Remove and drop off-hot-path any non-flushed extents belonging to `epoch`
    /// with `id > max_sealed_extent_id` under single-writer ownership (`CARBON-001`).
    pub(crate) fn prune_superseded_extents_in_epoch_with_state(
        &self,
        state: &mut StreamWriterState,
        epoch: Epoch,
        max_sealed_extent_id: ExtentId,
    ) {
        let mut dropped = Vec::new();
        let mut i = 0;
        while i < state.extents.len() {
            if state.extents[i].epoch == epoch
                && state.extents[i].id.0 > max_sealed_extent_id.0
                && !state.extents[i].is_flushed()
            {
                let ext = state.extents.remove(i);
                let eid = ext.id;
                self.flush_in_progress.pin().remove(&eid);
                self.partial_flushed_end.pin().remove(&eid);
                drop(ext);
                if let Some(writer) = state.remove_writer(eid) {
                    dropped.push(writer);
                }
            } else {
                i += 1;
            }
        }
        if !dropped.is_empty() {
            self.publish_view(state);
            drop_extents_off_hot_path(dropped);
        }
    }

    /// Standalone wrapper for `prune_superseded_extents_in_epoch` (unit tests).
    #[cfg(test)]
    pub fn prune_superseded_extents_in_epoch(&self, epoch: Epoch, max_sealed_extent_id: ExtentId) {
        self.with_standalone_state(|state| {
            self.prune_superseded_extents_in_epoch_with_state(state, epoch, max_sealed_extent_id);
        });
    }

    /// The end_offset of the specified sealed extent, or 0 if not found or not sealed.
    pub fn sealed_end_offset(&self, extent_id: ExtentId) -> u64 {
        let view = self.view.load();
        if let Some(extent) = view.find_extent(extent_id)
            && extent.is_immutable()
        {
            return extent.committed_offset();
        }
        0
    }

    /// Push a frame to all secondary channels. Fire-and-forget.
    pub(crate) fn send_forward(&self, frame: Frame) {
        let view = self.view.load();
        self.send_frame_to_all(&view.downstream_txs, frame, "forward frame");
    }

    /// Whether this stream's active extent should be idle-shrunk.
    pub fn should_idle_shrink(&self, threshold: std::time::Duration) -> bool {
        let view = self.view.load();
        let extent = match view.extents.last() {
            Some(e) if e.state() == ExtentState::Mutable => e,
            _ => return false,
        };
        if view.next_extent_capacity <= view.min_extent_capacity && extent.bytes_written() == 0 {
            return false;
        }
        if view.min_extent_capacity == 0 {
            return false;
        }
        let created_at = match view.active_extent_created_at {
            Some(t) => t,
            None => return false,
        };
        if created_at.elapsed() < threshold {
            return false;
        }
        extent.bytes_written() < (extent.capacity() as u64) / 2
    }

    /// Whether this stream's active extent should be sealed for a time-based S3 flush.
    pub fn should_time_based_flush(&self, threshold: Duration) -> bool {
        if threshold.is_zero() {
            return false;
        }
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return false;
        }
        let extent = match view.extents.last() {
            Some(e) if e.state() == ExtentState::Mutable => e,
            _ => return false,
        };
        if extent.bytes_written() == 0 {
            return false;
        }
        view.active_extent_created_at
            .is_some_and(|t| t.elapsed() >= threshold)
    }

    /// Total arena bytes currently allocated by this stream (active/cached extents + pool).
    /// 100% lock-free.
    pub fn allocated_arena_bytes(&self) -> u64 {
        let view = self.view.load();
        let active_bytes: u64 = view.extents.iter().map(|e| e.capacity() as u64).sum();
        let pool_bytes = self.arena_pool_bytes.load(Ordering::Relaxed)
            + self.standby.bytes.load(Ordering::Relaxed);
        active_bytes + pool_bytes
    }

    /// Detailed resource breakdown for this stream (100% lock-free).
    pub fn resource_stats(&self) -> StreamResourceStats {
        let view = self.view.load();
        let mut stats = StreamResourceStats {
            pool_extents: self.pool_extents.load(Ordering::Relaxed)
                + self.standby.count.load(Ordering::Relaxed),
            arena_pool_bytes: self.arena_pool_bytes.load(Ordering::Relaxed)
                + self.standby.bytes.load(Ordering::Relaxed),
            backpressured: view.deferred_successor.is_some() || view.is_s3_backpressured(),
            ..Default::default()
        };
        let is_s3 = view.storage_class.uses_s3();
        for ext in &view.extents {
            stats.arena_active_bytes = stats
                .arena_active_bytes
                .saturating_add(ext.capacity() as u64);
            stats.arena_written_bytes = stats
                .arena_written_bytes
                .saturating_add(ext.bytes_written());
            if ext.is_flushed() {
                stats.flushed_extents += 1;
            } else {
                match ext.state() {
                    ExtentState::Mutable => stats.mutable_extents += 1,
                    ExtentState::Immutable => {
                        stats.immutable_extents += 1;
                        if is_s3 {
                            stats.unflushed_immutable_extents += 1;
                        }
                    }
                    ExtentState::Flushed => stats.flushed_extents += 1,
                    ExtentState::Unspecified => {}
                }
            }
        }
        stats
    }

    /// The planned arena capacity for the next autonomously created extent.
    pub fn next_extent_capacity(&self) -> u32 {
        self.view.load().next_extent_capacity
    }

    /// Return the maximum number of extents to retain (0 = no limit).
    pub fn max_extents(&self) -> usize {
        self.view.load().max_extents
    }

    /// Return (min_extent_capacity, max_extent_capacity, growth_factor) for this stream.
    pub fn capacity_bounds(&self) -> (u32, u32, u8) {
        let view = self.view.load();
        (
            view.min_extent_capacity,
            view.max_extent_capacity,
            view.growth_factor,
        )
    }

    /// Return metadata for a flushed S3 extent that has been evicted from memory.
    pub fn evicted_extent_meta(&self, extent_id: ExtentId) -> Option<EvictedExtentMeta> {
        self.view
            .load()
            .evicted
            .evicted_extents
            .get(&extent_id)
            .copied()
    }

    /// Record metadata for an evicted S3 extent (used by recovery/tests).
    pub fn record_evicted_extent(&self, meta: EvictedExtentMeta) {
        let epoch = self.epoch();
        self.with_standalone_state(|state| {
            state.insert_evicted_meta(meta, epoch);
            self.publish_view(state);
        });
    }

    /// Mark `extent_id` as flushed to S3 under single-writer ownership and
    /// immediately evict any oldest flushed extents exceeding `max_extents`.
    pub(crate) fn mark_extent_flushed_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        expected_epoch: Option<Epoch>,
    ) -> Option<bool> {
        let ext = state.extents.iter().find(|e| e.id == extent_id)?;
        if let Some(expected) = expected_epoch
            && ext.epoch != expected
        {
            return Some(false);
        }
        ext.mark_flushed();
        let to_drop = state.evict_oldest_extents(self);
        drop_extents_off_hot_path(to_drop);
        Some(true)
    }

    /// Standalone wrapper for `mark_extent_flushed` (unit tests).
    pub fn mark_extent_flushed(
        &self,
        extent_id: ExtentId,
        expected_epoch: Option<Epoch>,
    ) -> Option<bool> {
        self.with_standalone_state(|state| {
            self.mark_extent_flushed_with_state(state, extent_id, expected_epoch)
        })
    }

    /// Lock-free pre-check returning `true` iff this stream currently has a
    /// leading flushed S3 extent whose `flushed_at` age is at least `ttl`.
    #[inline]
    pub(crate) fn has_expired_flushed_extent(&self, ttl: Duration, now: Instant) -> bool {
        if ttl.is_zero() {
            return false;
        }
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return false;
        }
        let Some(oldest) = view.extents.first() else {
            return false;
        };
        if !oldest.is_flushed() || oldest.state() == ExtentState::Mutable {
            return false;
        }
        oldest
            .flushed_at()
            .is_some_and(|at| now.saturating_duration_since(at) >= ttl)
    }

    /// Evict leading flushed S3 extents whose `flushed_at` age is at least `ttl`
    /// under single-writer ownership.
    pub(crate) fn evict_expired_flushed_extents_with_state(
        &self,
        state: &mut StreamWriterState,
        ttl: Duration,
    ) -> usize {
        if ttl.is_zero() || !state.storage_class.uses_s3() {
            return 0;
        }
        let now = Instant::now();
        let mut dropped: Vec<ExtentWriter> = Vec::new();
        while let Some(oldest) = state.extents.first() {
            if !oldest.is_flushed() || oldest.state() == ExtentState::Mutable {
                break;
            }
            let Some(flushed_at) = oldest.flushed_at() else {
                break;
            };
            if now.saturating_duration_since(flushed_at) < ttl {
                break;
            }
            let evicted = state.extents.remove(0);
            let evicted_id = evicted.id;
            let start_offset = evicted.start_offset.0;
            let end_offset = evicted.readable_end_offset().0;
            let (first_timestamp_ms, max_timestamp_ms) =
                evicted.timestamp_bounds().unwrap_or((0, 0));
            state.insert_evicted_meta(
                EvictedExtentMeta {
                    extent_id: evicted_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                },
                evicted.epoch,
            );
            drop(evicted);
            if let Some(writer) = state.remove_writer(evicted_id) {
                dropped.push(writer);
            }
        }
        let evicted_count = dropped.len();
        if evicted_count > 0 {
            self.publish_view(state);
            dropped.extend(state.extent_pool.drain(..));
            self.standby.drain(|spare| dropped.push(spare));
            self.sync_pool_stats(state);
            drop_extents_off_hot_path(dropped);
        }
        evicted_count
    }

    /// Standalone wrapper for `evict_expired_flushed_extents` (unit tests).
    pub fn evict_expired_flushed_extents(&self, ttl: Duration) -> usize {
        self.with_standalone_state(|state| {
            self.evict_expired_flushed_extents_with_state(state, ttl)
        })
    }

    /// Return all sealed extents created in `epoch` on this stream that have
    /// reached write quorum, been acknowledged by SM, and have not yet been
    /// flushed to S3: `(extent_id, start_offset, end_offset)`.
    pub fn unflushed_immutable_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return Vec::new();
        }
        view.extents
            .iter()
            .filter(|e| {
                e.epoch == epoch
                    && e.is_immutable()
                    && e.is_quorum_sealed()
                    && e.is_sm_seal_acked()
                    && !e.is_flushed()
                    && !e.is_corrupt()
            })
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                )
            })
            .collect()
    }

    /// Return all sealed extents created in `epoch` that have reached write
    /// quorum (`FLAG_QUORUM_SEALED`) but have not yet been acknowledged by SM.
    pub fn unacked_quorum_sealed_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, u64, u64, ExtentId, u32, u64, u64)> {
        let view = self.view.load();
        let mut out = Vec::new();
        for (i, e) in view.extents.iter().enumerate() {
            if e.epoch == epoch
                && e.is_immutable()
                && e.is_quorum_sealed()
                && !e.is_sm_seal_acked()
                && !e.is_flushed()
                && !e.is_corrupt()
            {
                let (new_id, new_cap) = view
                    .extents
                    .get(i + 1)
                    .filter(|next| next.epoch == epoch && next.id.0 == e.id.0 + 1)
                    .map(|next| (next.id, next.capacity()))
                    .unwrap_or((ExtentId(0), 0));
                let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                out.push((
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    new_id,
                    new_cap,
                    min_ts,
                    max_ts,
                ));
            }
        }
        out
    }

    /// Return all sealed unflushed extents in `epoch` regardless of quorum/SM-ACK flags.
    pub fn sm_reconciled_unflushed_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return Vec::new();
        }
        view.extents
            .iter()
            .filter(|e| e.epoch == epoch && e.is_immutable() && !e.is_flushed() && !e.is_corrupt())
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                )
            })
            .collect()
    }
}
