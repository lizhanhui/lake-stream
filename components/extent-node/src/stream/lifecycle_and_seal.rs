use std::sync::Arc;
use std::time::{Duration, Instant};

use common::errors::StorageError;
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, TimestampType,
};
use smallvec::SmallVec;

use super::inner::ExtentAllocSpec;
use super::pipeline::StreamWriterState;
use super::{
    DeferredSuccessor, SealNotification, SealOutcome, SealReason, Stream, drop_extents_off_hot_path,
};
use crate::downstream::DownstreamSender;
use crate::extent::{ArenaReservation, ExtentWriter};
use crate::producer_state::unix_now_ms;
use crate::store::ReplicaInfo;

/// Parameters for atomically registering an extent and publishing its role/epoch.
pub(crate) struct RegisterExtentSpec {
    pub(crate) id: ExtentId,
    pub(crate) start_offset: Offset,
    pub(crate) epoch: Epoch,
    pub(crate) extent_capacity: u32,
    pub(crate) replica: Arc<ReplicaInfo>,
    pub(crate) clear_init_forward: bool,
    pub(crate) downstream_txs: Option<SmallVec<[DownstreamSender; 4]>>,
    pub(crate) timestamp_floor_ms: u64,
    pub(crate) trim_offset: u64,
}

/// Outcome of atomically applying a within-epoch Secondary `ForwardInitExtent`
/// under exclusive single-writer ownership.
pub(crate) enum ForwardInitOutcome {
    Sealed,
    IgnoredStaleOrConflicting,
    Duplicate,
    Quarantine { reason: &'static str },
    QuarantineCrcMismatch { prev_eid: ExtentId },
    Applied { prev_eid: ExtentId },
}

impl Stream {
    // ── Lock-free atomic extent flag helpers ───────────────────────────

    pub fn clear_extent_init_forward(&self, extent_id: ExtentId) {
        if let Some(ext) = self.view.load().find_extent(extent_id) {
            ext.clear_init_forward();
        }
    }

    pub fn mark_extent_quorum_sealed(&self, extent_id: ExtentId) -> bool {
        if let Some(ext) = self.view.load().find_extent(extent_id) {
            ext.mark_quorum_sealed();
            true
        } else {
            false
        }
    }

    pub fn mark_extent_sm_seal_acked(&self, extent_id: ExtentId) -> bool {
        if let Some(ext) = self.view.load().find_extent(extent_id) {
            ext.mark_sm_seal_acked();
            true
        } else {
            false
        }
    }

    pub fn mark_extent_flush_authorized(&self, extent_id: ExtentId) -> bool {
        if let Some(ext) = self.view.load().find_extent(extent_id) {
            ext.mark_flush_authorized();
            true
        } else {
            false
        }
    }

    /// Return all sealed S3 extents on this stream whose Primary S3 upload has
    /// been authoritatively authorized (`FLAG_FLUSH_AUTHORIZED`) and not yet
    /// completed (`!is_flushed()`), across both active and sealed epochs (`CARBON-005`).
    pub fn flush_authorized_extents(&self) -> Vec<(ExtentId, u64, u64, Epoch)> {
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return Vec::new();
        }
        view.extents
            .iter()
            .filter(|e| {
                e.is_immutable()
                    && e.is_flush_authorized()
                    && !e.is_flushed()
                    && !e.is_corrupt()
                    && e.readable_offset_span() > 0
            })
            .map(|e| {
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    e.epoch,
                )
            })
            .collect()
    }

    pub fn has_seal_flush_pending(&self) -> bool {
        self.view
            .load()
            .extents
            .iter()
            .any(|e| e.is_seal_flush_pending())
    }

    /// Promote any sealed S3 extents across **all** epochs still waiting on Phase 2
    /// `SealExtentNodeCommit` (`FLAG_SEAL_FLUSH_PENDING`) that belonged to a
    /// standalone (`RF = 1`) Primary — along with any unflushed sealed predecessors
    /// in those epochs — to `FLAG_FLUSH_AUTHORIZED` during graceful shutdown.
    pub fn promote_pending_seal_flushes_for_shutdown(
        &self,
        current_epoch_standalone: bool,
    ) -> Vec<(ExtentId, u64, u64, u64, u64, Epoch)> {
        let view = self.view.load();
        if !view.storage_class.uses_s3() {
            return Vec::new();
        }
        let current_epoch = self.epoch();
        let mut pending_standalone_epochs: Vec<Epoch> = Vec::new();
        for ext in &view.extents {
            if ext.is_seal_flush_pending()
                && (ext.is_standalone_primary()
                    || (current_epoch_standalone && ext.epoch == current_epoch))
                && !pending_standalone_epochs.contains(&ext.epoch)
            {
                pending_standalone_epochs.push(ext.epoch);
            }
        }
        if pending_standalone_epochs.is_empty() {
            return Vec::new();
        }
        let mut promoted = Vec::new();
        for ext in &view.extents {
            if !pending_standalone_epochs.contains(&ext.epoch)
                || !ext.is_immutable()
                || ext.is_flushed()
                || ext.is_corrupt()
                || ext.readable_offset_span() == 0
            {
                continue;
            }
            let was_pending = ext.take_seal_flush_pending();
            if was_pending || !ext.is_flush_authorized() {
                ext.mark_quorum_sealed();
                ext.mark_flush_authorized();
                let start = ext.start_offset.0;
                let end = start + ext.readable_offset_span();
                let (min_ts, max_ts) = ext.timestamp_bounds().unwrap_or((0, 0));
                promoted.push((ext.id, start, end, min_ts, max_ts, ext.epoch));
            }
        }
        promoted
    }

    pub fn storage_class(&self) -> StorageClass {
        self.view.load().storage_class
    }

    pub fn extent_pool_enabled(&self) -> bool {
        self.view.load().enable_extent_pool
    }

    pub fn start_flush(&self, extent_id: ExtentId) -> bool {
        let guard = self.flush_in_progress.pin();
        if guard.contains_key(&extent_id) {
            false
        } else {
            guard.insert(extent_id, ());
            true
        }
    }

    pub fn finish_flush(&self, extent_id: ExtentId) {
        self.flush_in_progress.pin().remove(&extent_id);
    }

    pub fn is_partial_flushed_at(&self, extent_id: ExtentId, actual_end_offset: u64) -> bool {
        self.partial_flushed_end
            .pin()
            .get(&extent_id)
            .is_some_and(|&prev_end| prev_end == actual_end_offset)
    }

    pub fn mark_partial_flushed(&self, extent_id: ExtentId, actual_end_offset: u64) {
        self.partial_flushed_end
            .pin()
            .insert(extent_id, actual_end_offset);
    }

    pub fn clear_partial_flushed(&self, extent_id: ExtentId) {
        self.partial_flushed_end.pin().remove(&extent_id);
    }

    // ── Single-writer configuration methods ────────────────────────────

    pub(crate) fn apply_policy_with_state(
        &self,
        state: &mut StreamWriterState,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: &ExtentPolicy,
    ) {
        if policy.cache > 0 {
            state.max_extents = policy.cache as usize;
        }
        state.storage_class = storage_class;
        state.timestamp_type = timestamp_type;
        state.enable_extent_pool = policy.enable_extent_pool;
        state.min_extent_capacity = policy.min_capacity;
        state.max_extent_capacity = policy.max_capacity;
        state.growth_factor = policy.scale_factor;
        if state.extents.is_empty() {
            state.next_extent_capacity = policy.min_capacity;
        }
        if !policy.enable_extent_pool {
            let mut to_drop: Vec<ExtentWriter> = state.extent_pool.drain(..).collect();
            self.standby.drain(|spare| to_drop.push(spare));
            self.sync_pool_stats(state);
            drop_extents_off_hot_path(to_drop);
        }
    }

    pub fn set_max_extents(&self, max: usize) {
        self.with_standalone_state(|state| {
            state.max_extents = max;
            self.publish_view(state);
        });
    }

    pub fn set_storage_class(&self, class: StorageClass) {
        self.with_standalone_state(|state| {
            state.storage_class = class;
            self.publish_view(state);
        });
    }

    pub fn set_enable_extent_pool(&self, enabled: bool) {
        let to_drop = self.with_standalone_state(|state| {
            state.enable_extent_pool = enabled;
            let mut dropped = Vec::new();
            if !enabled {
                dropped.extend(state.extent_pool.drain(..));
                self.standby.drain(|spare| dropped.push(spare));
                self.sync_pool_stats(state);
            }
            self.publish_view(state);
            dropped
        });
        drop_extents_off_hot_path(to_drop);
    }

    pub fn set_capacity_bounds(&self, min: u32, max: u32, growth_factor: u8) {
        self.with_standalone_state(|state| {
            state.min_extent_capacity = min;
            state.max_extent_capacity = max;
            state.growth_factor = growth_factor;
            if state.extents.is_empty() {
                state.next_extent_capacity = min;
            }
            self.publish_view(state);
        });
    }

    // ── Single-writer extent registration & rollover ───────────────────

    pub fn register_extent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) {
        let (to_drop, prealloc_cap) = self.with_standalone_state(|state| {
            state.epoch = epoch;
            state.deferred_successor = None;
            {
                let hist = Arc::make_mut(&mut state.evicted);
                hist.latest_evicted_end_offset = hist.latest_evicted_end_offset.max(start_offset.0);
                if state.extents.is_empty() && start_offset.0 > 0 {
                    hist.has_evicted_history = true;
                }
            }
            state.next_extent_capacity = extent_capacity;
            state.next_extent_id = ExtentId(id.0 + 1);
            state.active_extent_created_at = Some(Instant::now());
            let mut dropped = state.pre_evict_before_push(self);
            let Some((writer, stale)) = state.take_or_alloc_extent(
                self,
                ExtentAllocSpec {
                    id,
                    start_offset,
                    target_capacity: extent_capacity,
                    epoch,
                },
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                self.publish_view(state);
                return (dropped, None);
            };
            dropped.extend(stale);
            state.extents.push(writer.reader());
            state.writers.push(writer);
            dropped.extend(state.evict_oldest_extents(self));
            self.publish_view(state);

            let prealloc = state
                .needs_standby_prealloc(self, extent_capacity)
                .then_some(extent_capacity);
            (dropped, prealloc)
        });
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
    }

    pub fn try_register_extent_if_absent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> Result<Option<Offset>, StorageError> {
        let (existing_opt, to_drop, prealloc_cap) = self.with_standalone_state(|state| {
            if let Some(existing) = state.extents.iter().find(|e| e.id == id) {
                return Ok((Some(existing.start_offset), Vec::new(), None));
            }
            let mut dropped = state.pre_evict_before_push(self);
            let Some((writer, stale)) = state.take_or_alloc_extent(
                self,
                ExtentAllocSpec {
                    id,
                    start_offset,
                    target_capacity: extent_capacity,
                    epoch,
                },
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop_extents_off_hot_path(dropped);
                return common::errors::ResourceExhaustedSnafu {
                    message: "extent node memory budget exceeded",
                }
                .fail();
            };

            state.epoch = epoch;
            state.deferred_successor = None;
            {
                let hist = Arc::make_mut(&mut state.evicted);
                hist.latest_evicted_end_offset = hist.latest_evicted_end_offset.max(start_offset.0);
                if state.extents.is_empty() && start_offset.0 > 0 {
                    hist.has_evicted_history = true;
                }
            }
            state.next_extent_capacity = extent_capacity;
            state.next_extent_id = ExtentId(id.0 + 1);
            state.active_extent_created_at = Some(Instant::now());
            dropped.extend(stale);
            state.extents.push(writer.reader());
            state.writers.push(writer);
            dropped.extend(state.evict_oldest_extents(self));
            self.publish_view(state);

            let prealloc = state
                .needs_standby_prealloc(self, extent_capacity)
                .then_some(extent_capacity);
            Ok((None, dropped, prealloc))
        })?;
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Ok(existing_opt)
    }

    /// Atomically register `spec.id` (if absent) AND publish the new `(epoch, replica)`
    /// inside `&mut StreamWriterState`.
    pub(crate) fn try_register_extent_with_role_with_state(
        &self,
        state: &mut StreamWriterState,
        spec: RegisterExtentSpec,
    ) -> Result<Option<Offset>, StorageError> {
        let RegisterExtentSpec {
            id,
            start_offset,
            epoch,
            extent_capacity,
            replica,
            clear_init_forward,
            downstream_txs,
            timestamp_floor_ms,
            trim_offset,
        } = spec;
        self.raise_timestamp_floor(timestamp_floor_ms);

        let (existing_opt, to_drop, prealloc_cap) = if let Some(existing_ext) =
            state.extents.iter().find(|e| e.id == id)
        {
            if existing_ext.epoch != epoch {
                return Err(common::errors::EpochStaleSnafu {
                    stream_id: self.id,
                    epoch,
                }
                .build());
            }
            let existing = existing_ext.start_offset;
            if clear_init_forward {
                existing_ext.clear_init_forward();
            }
            {
                let hist = Arc::make_mut(&mut state.evicted);
                hist.evicted_max_timestamp_ms =
                    hist.evicted_max_timestamp_ms.max(timestamp_floor_ms);
            }
            state.trim_offset = state.trim_offset.max(trim_offset);
            if let Some(txs) = downstream_txs {
                state.downstream_txs = txs;
            }
            state.epoch = epoch;
            state.replica = Some(replica);
            self.publish_view(state);
            (Some(existing), Vec::new(), None)
        } else {
            let mut dropped = state.pre_evict_before_push(self);
            let Some((writer, stale)) = state.take_or_alloc_extent(
                self,
                ExtentAllocSpec {
                    id,
                    start_offset,
                    target_capacity: extent_capacity,
                    epoch,
                },
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop_extents_off_hot_path(dropped);
                return common::errors::ResourceExhaustedSnafu {
                    message: "extent node memory budget exceeded",
                }
                .fail();
            };

            state.deferred_successor = None;
            state.rollover_floor = 0;
            {
                let hist = Arc::make_mut(&mut state.evicted);
                hist.latest_evicted_end_offset = hist.latest_evicted_end_offset.max(start_offset.0);
                if state.extents.is_empty() && start_offset.0 > 0 {
                    hist.has_evicted_history = true;
                }
                hist.evicted_max_timestamp_ms =
                    hist.evicted_max_timestamp_ms.max(timestamp_floor_ms);
            }
            state.trim_offset = state.trim_offset.max(trim_offset);
            state.next_extent_capacity = extent_capacity;
            state.next_extent_id = ExtentId(id.0 + 1);
            state.active_extent_created_at = Some(Instant::now());
            if clear_init_forward {
                writer.clear_init_forward();
            }
            dropped.extend(stale);
            state.extents.push(writer.reader());
            state.writers.push(writer);
            dropped.extend(state.evict_oldest_extents(self));
            if let Some(txs) = downstream_txs {
                state.downstream_txs = txs;
            }
            state.epoch = epoch;
            state.replica = Some(replica);
            self.publish_view(state);

            let prealloc = state
                .needs_standby_prealloc(self, extent_capacity)
                .then_some(extent_capacity);
            (None, dropped, prealloc)
        };

        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Ok(existing_opt)
    }

    /// Atomically apply a within-epoch Secondary `ForwardInitExtent` rollover
    /// under exclusive single-writer ownership.
    pub(crate) fn apply_forward_init_extent_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: Offset,
        extent_capacity: u32,
        timestamp_type: TimestampType,
    ) -> ForwardInitOutcome {
        let view = self.view();
        if view.is_epoch_sealed(epoch) {
            return ForwardInitOutcome::Sealed;
        }
        let Some(existing) = view.replica.as_ref() else {
            return ForwardInitOutcome::Quarantine {
                reason: "unregistered stream",
            };
        };
        if existing.epoch.0 > epoch.0 || (existing.is_primary() && existing.epoch == epoch) {
            return ForwardInitOutcome::IgnoredStaleOrConflicting;
        }
        if existing.epoch.0 < epoch.0 {
            return ForwardInitOutcome::Quarantine {
                reason: "unregistered epoch",
            };
        }
        if existing.extent_id == extent_id {
            return ForwardInitOutcome::Duplicate;
        }
        if existing.extent_id.0 > extent_id.0 {
            return ForwardInitOutcome::IgnoredStaleOrConflicting;
        }

        let prev_eid = existing.extent_id;
        let existing_role = existing.role;
        let existing_rf = existing.replication_factor;
        drop(view);

        if extent_id.0 != prev_eid.0.saturating_add(1) || state.max_end_offset() != start_offset {
            return ForwardInitOutcome::Quarantine {
                reason: "successor mismatch",
            };
        }
        if state
            .find_extent(extent_id)
            .is_some_and(|ext| ext.epoch != epoch)
        {
            return ForwardInitOutcome::Quarantine {
                reason: "extent epoch mismatch",
            };
        }

        state.timestamp_type = timestamp_type;
        if let Some(prev_writer) = state.find_writer_mut(prev_eid) {
            if !prev_writer.is_immutable() {
                prev_writer.seal(Some(start_offset.0));
            }
            if prev_writer.try_verify_checksum() == Some(false) {
                prev_writer.mark_corrupt();
                return ForwardInitOutcome::QuarantineCrcMismatch { prev_eid };
            }
        }

        let mut dropped = Vec::new();
        let mut prealloc = None;
        if !state.extents.iter().any(|e| e.id == extent_id) {
            dropped = state.pre_evict_before_push(self);
            let Some((writer, stale)) = state.take_or_alloc_extent(
                self,
                ExtentAllocSpec {
                    id: extent_id,
                    start_offset,
                    target_capacity: extent_capacity,
                    epoch,
                },
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop_extents_off_hot_path(dropped);
                return ForwardInitOutcome::Quarantine {
                    reason: "memory budget exceeded",
                };
            };
            state.deferred_successor = None;
            {
                let hist = Arc::make_mut(&mut state.evicted);
                hist.latest_evicted_end_offset = hist.latest_evicted_end_offset.max(start_offset.0);
                if state.extents.is_empty() && start_offset.0 > 0 {
                    hist.has_evicted_history = true;
                }
            }
            state.next_extent_capacity = extent_capacity;
            state.next_extent_id = ExtentId(extent_id.0 + 1);
            state.active_extent_created_at = Some(Instant::now());
            dropped.extend(stale);
            state.extents.push(writer.reader());
            state.writers.push(writer);
            dropped.extend(state.evict_oldest_extents(self));
            prealloc = state
                .needs_standby_prealloc(self, extent_capacity)
                .then_some(extent_capacity);
        }

        let next_ri = Arc::new(ReplicaInfo {
            stream_id: self.id,
            extent_id,
            epoch,
            role: existing_role,
            replication_factor: existing_rf,
            replica_addrs: Vec::new(),
        });
        state.epoch = epoch;
        state.replica = Some(next_ri);
        self.publish_view(state);

        drop_extents_off_hot_path(dropped);
        if let Some(cap) = prealloc {
            self.maybe_prealloc_standby(cap);
        }
        ForwardInitOutcome::Applied { prev_eid }
    }

    #[cfg(test)]
    pub fn register_extent_if_absent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> Option<Offset> {
        self.try_register_extent_if_absent(id, start_offset, epoch, extent_capacity)
            .expect("register_extent_if_absent exceeded budget")
    }

    #[cfg(test)]
    pub fn register_extent_simple(
        &self,
        id: ExtentId,
        start_offset: Offset,
        extent_capacity: u32,
        epoch: Epoch,
    ) {
        self.set_capacity_bounds(extent_capacity, extent_capacity, 2);
        self.register_extent(id, start_offset, epoch, extent_capacity);
    }

    // ── Sealing & deferred successor ───────────────────────────────────

    pub(crate) fn seal_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        committed_offset: Option<u64>,
        producer_id_expiration_ms: u64,
    ) -> Option<(u64, u64)> {
        if state.deferred_successor.is_some() {
            state.deferred_successor = None;
            self.publish_view(state);
        }
        let (start_offset, end_offset) = state.seal_extent(extent_id, committed_offset)?;
        self.cache_sealed_producer_state_with_state(
            state,
            extent_id,
            end_offset,
            unix_now_ms(),
            producer_id_expiration_ms,
        );
        Some((start_offset, end_offset))
    }

    pub fn seal(&self, extent_id: ExtentId, committed_offset: Option<u64>) -> Option<(u64, u64)> {
        self.with_standalone_state(|state| {
            self.seal_with_state(state, extent_id, committed_offset, 0)
        })
    }

    pub fn seal_and_create_next(&self, reason: SealReason) -> SealOutcome {
        self.with_standalone_state(|state| {
            self.seal_and_create_next_inner(state, reason, false, true, 0)
        })
    }

    pub(crate) fn seal_and_create_next_as_primary_with_state(
        &self,
        state: &mut StreamWriterState,
        reason: SealReason,
        allow_successor: bool,
        producer_id_expiration_ms: u64,
    ) -> SealOutcome {
        self.seal_and_create_next_inner(
            state,
            reason,
            true,
            allow_successor,
            producer_id_expiration_ms,
        )
    }

    fn seal_and_create_next_inner(
        &self,
        state: &mut StreamWriterState,
        reason: SealReason,
        require_primary_role: bool,
        allow_successor: bool,
        producer_id_expiration_ms: u64,
    ) -> SealOutcome {
        {
            let view = self.view();
            if view.is_epoch_sealed(view.epoch)
                || (require_primary_role && view.primary_replica_at(view.epoch).is_none())
            {
                return SealOutcome::Skipped;
            }
        }
        let Some(active_id) = state.extents.last().map(|e| e.id) else {
            return SealOutcome::Skipped;
        };
        let active_bytes_written = state.extents.last().map(|e| e.bytes_written()).unwrap_or(0);
        let mut to_drop: Vec<ExtentWriter> = Vec::new();
        let mut pre_reservation: Option<ArenaReservation> = None;

        if allow_successor
            && matches!(
                reason,
                SealReason::IdleShrink | SealReason::TimeBasedFlush | SealReason::JournalReclaim
            )
        {
            if state.is_s3_backpressured()
                || state
                    .extents
                    .last()
                    .is_none_or(|e| e.state() != ExtentState::Mutable)
            {
                return SealOutcome::Skipped;
            }
            let planned_cap = match reason {
                SealReason::IdleShrink => {
                    if active_bytes_written == 0 {
                        state.min_extent_capacity
                    } else {
                        (state.next_extent_capacity / 2).max(state.min_extent_capacity)
                    }
                }
                SealReason::TimeBasedFlush | SealReason::JournalReclaim => {
                    state.next_extent_capacity
                }
                SealReason::ExtentFull => unreachable!(),
            };
            let mut pre_evicted = state.pre_evict_before_push(self);
            pre_evicted.extend(self.drain_standby_into_pool(state));
            let has_pool_match = state
                .extent_pool
                .iter_mut()
                .any(|e| e.capacity() == planned_cap && e.can_recycle());
            if !has_pool_match {
                match self.arena_budget.try_reserve(planned_cap as u64) {
                    Some(res) => pre_reservation = Some(res),
                    None => {
                        pre_evicted.clear();
                        if matches!(reason, SealReason::IdleShrink) {
                            state.extent_pool.clear();
                            self.standby.drain(drop);
                            self.sync_pool_stats(state);
                        }
                        match self.arena_budget.try_reserve(planned_cap as u64) {
                            Some(res) => pre_reservation = Some(res),
                            None => {
                                drop_extents_off_hot_path(pre_evicted);
                                return SealOutcome::Skipped;
                            }
                        }
                    }
                }
            }
            to_drop.extend(pre_evicted);
        }

        let Some((start_offset, end_offset)) = state.seal_extent(active_id, None) else {
            drop_extents_off_hot_path(to_drop);
            return SealOutcome::Skipped;
        };
        self.cache_sealed_producer_state_with_state(
            state,
            active_id,
            end_offset,
            unix_now_ms(),
            producer_id_expiration_ms,
        );
        let (first_timestamp_ms, max_timestamp_ms) = state
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));

        match reason {
            SealReason::ExtentFull => {
                state.next_extent_capacity = (state
                    .next_extent_capacity
                    .saturating_mul(state.growth_factor as u32))
                .min(state.max_extent_capacity);
            }
            SealReason::IdleShrink => {
                if active_bytes_written == 0 {
                    state.next_extent_capacity = state.min_extent_capacity;
                    to_drop.extend(state.extent_pool.drain(..));
                    self.standby.drain(|spare| to_drop.push(spare));
                    self.sync_pool_stats(state);
                } else {
                    state.next_extent_capacity =
                        (state.next_extent_capacity / 2).max(state.min_extent_capacity);
                    if !state.extent_pool_active() {
                        to_drop.extend(state.extent_pool.drain(..));
                        self.standby.drain(|spare| to_drop.push(spare));
                        self.sync_pool_stats(state);
                    }
                }
            }
            SealReason::TimeBasedFlush | SealReason::JournalReclaim => {}
        }

        let epoch = state.epoch;
        let Some((new_id, _, evicted)) = allow_successor
            .then(|| state.try_create_next_extent(self, epoch, &self.arena_budget, pre_reservation))
            .flatten()
        else {
            state.deferred_successor = Some(DeferredSuccessor {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
                deferred_at: Instant::now(),
            });
            self.publish_view(state);
            drop_extents_off_hot_path(to_drop);
            return SealOutcome::SealedOnly {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            };
        };
        state.deferred_successor = None;
        to_drop.extend(evicted);
        let new_capacity = state.extents.last().map(|e| e.capacity()).unwrap_or(0);
        let predicted_cap = match reason {
            SealReason::ExtentFull => {
                state.memory_target(&self.arena_budget, state.predicted_growth_capacity())
            }
            SealReason::IdleShrink | SealReason::TimeBasedFlush | SealReason::JournalReclaim => {
                state.next_extent_capacity
            }
        };
        self.publish_view(state);
        let prealloc = state
            .needs_standby_prealloc(self, predicted_cap)
            .then_some(predicted_cap);

        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc {
            self.maybe_prealloc_standby(cap);
        }
        SealOutcome::RolledOver(SealNotification {
            sealed_extent_id: active_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            new_extent_id: new_id,
            epoch,
            new_extent_capacity: new_capacity,
        })
    }

    pub(crate) fn seal_active_only_with_state(
        &self,
        state: &mut StreamWriterState,
        committed_end_offset: Option<u64>,
        set_deferred_successor: bool,
        producer_id_expiration_ms: u64,
    ) -> SealOutcome {
        let Some(active_id) = state.extents.last().map(|e| e.id) else {
            return SealOutcome::Skipped;
        };
        let Some((start_offset, end_offset)) = state.seal_extent(active_id, committed_end_offset)
        else {
            return SealOutcome::Skipped;
        };
        self.cache_sealed_producer_state_with_state(
            state,
            active_id,
            end_offset,
            unix_now_ms(),
            producer_id_expiration_ms,
        );
        let (first_timestamp_ms, max_timestamp_ms) = state
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));
        let epoch = state.epoch;
        if set_deferred_successor {
            state.deferred_successor = Some(DeferredSuccessor {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
                deferred_at: Instant::now(),
            });
        } else {
            state.deferred_successor = None;
        }
        self.publish_view(state);
        SealOutcome::SealedOnly {
            sealed_extent_id: active_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            epoch,
        }
    }

    pub fn seal_active_only(&self) -> SealOutcome {
        self.with_standalone_state(|state| self.seal_active_only_with_state(state, None, true, 0))
    }

    pub(crate) fn seal_active_only_at_offset_with_state(
        &self,
        state: &mut StreamWriterState,
        committed_end_offset: u64,
        producer_id_expiration_ms: u64,
    ) -> (SealOutcome, bool) {
        let Some(last) = state.extents.last() else {
            return (SealOutcome::Skipped, false);
        };
        let full_match = committed_end_offset == last.next_offset().0;
        let seal_arg = if full_match {
            None
        } else {
            Some(committed_end_offset)
        };
        let outcome =
            self.seal_active_only_with_state(state, seal_arg, false, producer_id_expiration_ms);
        let matched = full_match && !matches!(outcome, SealOutcome::Skipped);
        (outcome, matched)
    }

    pub fn mutable_extent_bounds_at_epoch(&self, epoch: Epoch) -> Option<(u64, u64)> {
        let view = self.view.load();
        let last = view.extents.last()?;
        if last.epoch != epoch || last.is_immutable() {
            return None;
        }
        Some((last.start_offset.0, last.next_offset().0))
    }

    #[inline]
    pub fn has_deferred_successor(&self) -> bool {
        self.view.load().deferred_successor.is_some()
    }

    pub fn deferred_successor_elapsed(&self) -> Option<Duration> {
        self.view
            .load()
            .deferred_successor
            .map(|d| d.deferred_at.elapsed())
    }

    pub(crate) fn clear_deferred_successor_with_state(&self, state: &mut StreamWriterState) {
        if state.deferred_successor.take().is_some() {
            state.rollover_floor = 0;
            self.publish_view(state);
        }
    }

    pub fn try_create_deferred_successor(&self) -> Option<SealNotification> {
        self.with_standalone_state(|state| self.try_create_deferred_successor_inner(state, false))
    }

    pub(crate) fn try_create_deferred_successor_as_primary_with_state(
        &self,
        state: &mut StreamWriterState,
    ) -> Option<SealNotification> {
        self.try_create_deferred_successor_inner(state, true)
    }

    fn try_create_deferred_successor_inner(
        &self,
        state: &mut StreamWriterState,
        require_primary_role: bool,
    ) -> Option<SealNotification> {
        let deferred = state.deferred_successor?;
        {
            let view = self.view();
            if view.epoch != deferred.epoch
                || view.is_epoch_sealed(deferred.epoch)
                || (require_primary_role && view.primary_replica_at(deferred.epoch).is_none())
                || state.extents.last().map(|e| e.id) != Some(deferred.sealed_extent_id)
            {
                state.deferred_successor = None;
                state.rollover_floor = 0;
                drop(view);
                self.publish_view(state);
                return None;
            }
        }
        let (new_id, _, evicted) =
            state.try_create_next_extent(self, deferred.epoch, &self.arena_budget, None)?;
        state.deferred_successor = None;
        let new_capacity = state.extents.last().map(|e| e.capacity()).unwrap_or(0);
        let predicted_cap = state.next_extent_capacity;
        self.publish_view(state);
        let prealloc = state
            .needs_standby_prealloc(self, predicted_cap)
            .then_some(predicted_cap);

        drop_extents_off_hot_path(evicted);
        if let Some(cap) = prealloc {
            self.maybe_prealloc_standby(cap);
        }
        Some(SealNotification {
            sealed_extent_id: deferred.sealed_extent_id,
            start_offset: deferred.start_offset,
            end_offset: deferred.end_offset,
            first_timestamp_ms: deferred.first_timestamp_ms,
            max_timestamp_ms: deferred.max_timestamp_ms,
            new_extent_id: new_id,
            epoch: deferred.epoch,
            new_extent_capacity: new_capacity,
        })
    }
}
