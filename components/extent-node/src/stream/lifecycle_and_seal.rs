use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::errors::StorageError;
use common::types::{Epoch, ExtentId, ExtentState, Offset, StorageClass, TimestampType};

use super::{
    DeferredSuccessor, SealNotification, SealOutcome, SealReason, Stream, drop_extents_off_hot_path,
};
use crate::downstream::DownstreamSender;
use crate::extent::{ArenaReservation, ExtentWriter};
use crate::store::ReplicaInfo;

/// Outcome of atomically applying a within-epoch Secondary `ForwardInitExtent`
/// under `writers.lock()` -> `inner.write()`.
pub(crate) enum ForwardInitOutcome {
    Sealed,
    IgnoredStaleOrConflicting,
    Duplicate,
    Quarantine { reason: &'static str },
    QuarantineCrcMismatch { prev_eid: ExtentId },
    Applied { prev_eid: ExtentId },
}

impl Stream {
    /// Clear `FLAG_INIT_FORWARD` on `extent_id` (used when SM eagerly registers
    /// the initial epoch extent on all Secondaries).
    pub fn clear_extent_init_forward(&self, extent_id: ExtentId) {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.clear_init_forward();
        }
    }

    /// Mark `extent_id` as quorum-sealed (`FLAG_QUORUM_SEALED`).
    pub fn mark_extent_quorum_sealed(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.mark_quorum_sealed();
            true
        } else {
            false
        }
    }

    /// Mark `extent_id` as SM-seal-acknowledged (`FLAG_SM_SEAL_ACKED`).
    pub fn mark_extent_sm_seal_acked(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
            ext.mark_sm_seal_acked();
            true
        } else {
            false
        }
    }

    /// Mark `extent_id` as flush-authorized (`FLAG_FLUSH_AUTHORIZED`).
    pub fn mark_extent_flush_authorized(&self, extent_id: ExtentId) -> bool {
        let inner = self.inner.read();
        if let Some(ext) = inner.extents.iter().find(|e| e.id == extent_id) {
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
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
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

    /// Return whether any extent in this stream is waiting for SM Phase 2
    /// `SealExtentNodeCommit` to authorize and enqueue its S3 flush.
    pub fn has_seal_flush_pending(&self) -> bool {
        let inner = self.inner.read();
        inner.extents.iter().any(|e| e.is_seal_flush_pending())
    }

    /// Promote any sealed S3 extents across **all** epochs still waiting on Phase 2
    /// `SealExtentNodeCommit` (`FLAG_SEAL_FLUSH_PENDING`) that belonged to a
    /// standalone (`RF = 1`) Primary — along with any unflushed sealed predecessors
    /// in those epochs — to `FLAG_FLUSH_AUTHORIZED` during graceful shutdown
    /// (R2-2 + R2-3).
    ///
    /// Does NOT falsely set `FLAG_SM_SEAL_ACKED` locally; the real SM ACK on
    /// `UpdateExtentSealed` sets `FLAG_SM_SEAL_ACKED`.
    pub fn promote_pending_seal_flushes_for_shutdown(
        &self,
        current_epoch_standalone: bool,
    ) -> Vec<(ExtentId, u64, u64, u64, u64, Epoch)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        let current_epoch = self.epoch();
        let mut pending_standalone_epochs: Vec<Epoch> = Vec::new();
        for ext in &inner.extents {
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
        for ext in &inner.extents {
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

    /// Return the storage class for this stream.
    pub fn storage_class(&self) -> StorageClass {
        self.inner.read().storage_class
    }

    /// Try to mark an extent as flush-in-progress. Returns `true` if inserted
    /// (caller should proceed with flush), `false` if already in progress (dedup).
    pub fn start_flush(&self, extent_id: ExtentId) -> bool {
        let guard = self.flush_in_progress.pin();
        if guard.contains_key(&extent_id) {
            false
        } else {
            guard.insert(extent_id, ());
            true
        }
    }

    /// Clear the flush-in-progress marker for an extent (flush completed or failed).
    pub fn finish_flush(&self, extent_id: ExtentId) {
        self.flush_in_progress.pin().remove(&extent_id);
    }

    /// Returns `true` if a partial DR S3 upload for `extent_id` at
    /// `actual_end_offset` has already succeeded on this node (`CARBON-016`).
    pub fn is_partial_flushed_at(&self, extent_id: ExtentId, actual_end_offset: u64) -> bool {
        self.partial_flushed_end
            .pin()
            .get(&extent_id)
            .is_some_and(|&prev_end| prev_end == actual_end_offset)
    }

    /// Record that a partial DR S3 upload for `extent_id` succeeded up to
    /// `actual_end_offset` (`CARBON-016`).
    pub fn mark_partial_flushed(&self, extent_id: ExtentId, actual_end_offset: u64) {
        self.partial_flushed_end
            .pin()
            .insert(extent_id, actual_end_offset);
    }

    /// Clear any recorded partial DR S3 upload marker for `extent_id`.
    pub fn clear_partial_flushed(&self, extent_id: ExtentId) {
        self.partial_flushed_end.pin().remove(&extent_id);
    }

    // ── Write-lock methods ─────────────────────────────────────────────

    /// Set the maximum number of extents to retain per stream.
    /// 0 means no limit (default).
    pub fn set_max_extents(&self, max: usize) {
        self.inner.write().max_extents = max;
    }

    /// Set the storage class for this stream.
    pub fn set_storage_class(&self, class: StorageClass) {
        self.inner.write().storage_class = class;
    }

    /// Enable or disable extent-pool recycling and background standby arena
    /// pre-allocation. Disabling immediately drains any existing pooled arenas
    /// off the lock.
    pub fn set_enable_extent_pool(&self, enabled: bool) {
        let to_drop = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            inner.enable_extent_pool = enabled;
            if !enabled {
                writers.extent_pool.drain(..).collect::<Vec<_>>()
            } else {
                Vec::new()
            }
        };
        drop_extents_off_hot_path(to_drop);
    }

    /// Whether extent-pool recycling and standby pre-allocation are enabled.
    pub fn extent_pool_enabled(&self) -> bool {
        self.inner.read().enable_extent_pool
    }

    /// Set the adaptive capacity bounds for this stream.
    /// Called by `try_create_stream` to apply SM-configured capacity policy.
    pub fn set_capacity_bounds(&self, min: u32, max: u32, growth_factor: u8) {
        self.max_extent_capacity.store(max, Ordering::Release);
        let mut inner = self.inner.write();
        inner.min_extent_capacity = min;
        inner.max_extent_capacity = max;
        inner.growth_factor = growth_factor;
        // If next_extent_capacity hasn't been set yet (no extents registered),
        // initialize it to min so the first extent starts small.
        if inner.extents.is_empty() {
            inner.next_extent_capacity = min;
        }
    }

    /// Register a new extent on this stream (called when SM sends RegisterExtent
    /// or when a secondary receives ForwardInitExtent).
    ///
    /// `extent_capacity` is the arena size for this specific extent.
    /// For primaries (SM path), this equals `min_extent_capacity` (first extent starts at min).
    /// For secondaries (ForwardInitExtent), this equals the primary's actual extent capacity.
    ///
    /// Stream-level capacity bounds (min, max, growth_factor) are expected to be
    /// already configured by `try_create_stream` / `set_capacity_bounds`.
    pub fn register_extent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) {
        let (to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            self.set_epoch(epoch);
            inner.deferred_successor = None;
            inner.latest_evicted_end_offset = inner.latest_evicted_end_offset.max(start_offset.0);
            if inner.extents.is_empty() && start_offset.0 > 0 {
                inner.has_evicted_history = true;
            }
            inner.next_extent_capacity = extent_capacity;
            inner.next_extent_id = ExtentId(id.0 + 1);
            inner.active_extent_created_at = Some(Instant::now());
            let mut dropped = inner.pre_evict_before_push(&mut writers, self.id);
            let Some((writer, stale)) = inner.take_or_alloc_extent(
                &mut writers,
                id,
                start_offset,
                extent_capacity,
                epoch,
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop(inner);
                drop(writers);
                drop_extents_off_hot_path(dropped);
                return;
            };
            dropped.extend(stale);
            inner.extents.push(writer.reader());
            writers.writers.push(writer);
            dropped.extend(inner.evict_oldest_extents(&mut writers, self.id));

            let prealloc = inner
                .needs_standby_prealloc(&writers, extent_capacity)
                .then_some(extent_capacity);
            (dropped, prealloc)
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
    }

    /// Register an extent only if it does not already exist.
    ///
    /// Acquires the write lock once and performs the existence check and the
    /// insert atomically, so concurrent `ForwardInitExtent` and `Forward`
    /// deliveries cannot both observe "absent" and push duplicate extents.
    ///
    /// Returns `None` if the extent was newly created, or `Some(existing_start_offset)`
    /// if an extent with this id already exists (in which case the caller may
    /// emit a mismatch warning — the existing value is preserved).
    /// Outcome of [`Stream::register_extent_if_absent`].
    pub fn try_register_extent_if_absent(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
    ) -> Result<Option<Offset>, StorageError> {
        let (to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            if inner.extents.iter().any(|e| e.id == id) {
                let existing = inner
                    .extents
                    .iter()
                    .find(|e| e.id == id)
                    .map(|e| e.start_offset);
                return Ok(existing);
            }

            let mut dropped = inner.pre_evict_before_push(&mut writers, self.id);
            let Some((writer, stale)) = inner.take_or_alloc_extent(
                &mut writers,
                id,
                start_offset,
                extent_capacity,
                epoch,
                &self.arena_budget,
                &mut dropped,
                None,
            ) else {
                drop(inner);
                drop(writers);
                drop_extents_off_hot_path(dropped);
                return common::errors::ResourceExhaustedSnafu {
                    message: "extent node memory budget exceeded",
                }
                .fail();
            };

            self.set_epoch(epoch);
            inner.deferred_successor = None;
            inner.latest_evicted_end_offset = inner.latest_evicted_end_offset.max(start_offset.0);
            if inner.extents.is_empty() && start_offset.0 > 0 {
                inner.has_evicted_history = true;
            }
            inner.next_extent_capacity = extent_capacity;
            inner.next_extent_id = ExtentId(id.0 + 1);
            inner.active_extent_created_at = Some(Instant::now());
            dropped.extend(stale);
            inner.extents.push(writer.reader());
            writers.writers.push(writer);
            dropped.extend(inner.evict_oldest_extents(&mut writers, self.id));

            let prealloc = inner
                .needs_standby_prealloc(&writers, extent_capacity)
                .then_some(extent_capacity);
            (dropped, prealloc)
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Ok(None)
    }

    /// Atomically register `id` (if absent) AND publish the new `(epoch, replica)`
    /// `StreamRoleState` under `writers.lock()` -> `inner.write()`, ensuring lock-free
    /// `snapshot_for_read` readers and Secondary forwarders never observe split
    /// epoch/extent/role state.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_register_extent_with_role(
        &self,
        id: ExtentId,
        start_offset: Offset,
        epoch: Epoch,
        extent_capacity: u32,
        replica: Arc<ReplicaInfo>,
        clear_init_forward: bool,
        downstream_txs: Option<Vec<DownstreamSender>>,
        timestamp_floor_ms: u64,
        trim_offset: u64,
    ) -> Result<Option<Offset>, StorageError> {
        self.raise_timestamp_floor(timestamp_floor_ms);
        let (existing_opt, to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();

            if let Some(existing_ext) = inner.extents.iter().find(|e| e.id == id) {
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
                inner.evicted_max_timestamp_ms =
                    inner.evicted_max_timestamp_ms.max(timestamp_floor_ms);
                inner.trim_offset = inner.trim_offset.max(trim_offset);
                if let Some(txs) = downstream_txs {
                    inner.downstream_txs = txs;
                }
                self.set_role_state(epoch, Some(replica));
                (Some(existing), Vec::new(), None)
            } else {
                let mut dropped = inner.pre_evict_before_push(&mut writers, self.id);
                let Some((writer, stale)) = inner.take_or_alloc_extent(
                    &mut writers,
                    id,
                    start_offset,
                    extent_capacity,
                    epoch,
                    &self.arena_budget,
                    &mut dropped,
                    None,
                ) else {
                    drop(inner);
                    drop(writers);
                    drop_extents_off_hot_path(dropped);
                    return common::errors::ResourceExhaustedSnafu {
                        message: "extent node memory budget exceeded",
                    }
                    .fail();
                };

                inner.deferred_successor = None;
                inner.latest_evicted_end_offset =
                    inner.latest_evicted_end_offset.max(start_offset.0);
                if inner.extents.is_empty() && start_offset.0 > 0 {
                    inner.has_evicted_history = true;
                }
                inner.evicted_max_timestamp_ms =
                    inner.evicted_max_timestamp_ms.max(timestamp_floor_ms);
                inner.trim_offset = inner.trim_offset.max(trim_offset);
                inner.next_extent_capacity = extent_capacity;
                inner.next_extent_id = ExtentId(id.0 + 1);
                inner.active_extent_created_at = Some(Instant::now());
                if clear_init_forward {
                    writer.clear_init_forward();
                }
                dropped.extend(stale);
                inner.extents.push(writer.reader());
                writers.writers.push(writer);
                dropped.extend(inner.evict_oldest_extents(&mut writers, self.id));
                if let Some(txs) = downstream_txs {
                    inner.downstream_txs = txs;
                }
                self.set_role_state(epoch, Some(replica));

                let prealloc = inner
                    .needs_standby_prealloc(&writers, extent_capacity)
                    .then_some(extent_capacity);
                (None, dropped, prealloc)
            }
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Ok(existing_opt)
    }

    /// Atomically apply a within-epoch Secondary `ForwardInitExtent` rollover
    /// under `writers.lock()` -> `inner.write()`, strictly serialized against
    /// `SealPrepare`, `SealCommit`, `RegisterExtent`, and Secondary `Forward*`.
    pub(crate) fn apply_forward_init_extent(
        &self,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: Offset,
        extent_capacity: u32,
        timestamp_type: TimestampType,
    ) -> ForwardInitOutcome {
        let (outcome, to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            let role = self.role_state();
            if role.is_epoch_sealed(epoch) {
                return ForwardInitOutcome::Sealed;
            }
            let Some(existing) = role.replica.as_ref() else {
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
            if extent_id.0 != prev_eid.0.saturating_add(1) || inner.max_end_offset() != start_offset
            {
                return ForwardInitOutcome::Quarantine {
                    reason: "successor mismatch",
                };
            }
            if inner
                .find_extent(extent_id)
                .is_some_and(|ext| ext.epoch != epoch)
            {
                return ForwardInitOutcome::Quarantine {
                    reason: "extent epoch mismatch",
                };
            }

            self.set_timestamp_type(timestamp_type);
            if let Some(prev_writer) = writers.find_mut(prev_eid) {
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
            if !inner.extents.iter().any(|e| e.id == extent_id) {
                dropped = inner.pre_evict_before_push(&mut writers, self.id);
                let Some((writer, stale)) = inner.take_or_alloc_extent(
                    &mut writers,
                    extent_id,
                    start_offset,
                    extent_capacity,
                    epoch,
                    &self.arena_budget,
                    &mut dropped,
                    None,
                ) else {
                    drop(inner);
                    drop(writers);
                    drop_extents_off_hot_path(dropped);
                    return ForwardInitOutcome::Quarantine {
                        reason: "memory budget exceeded",
                    };
                };
                inner.deferred_successor = None;
                inner.latest_evicted_end_offset =
                    inner.latest_evicted_end_offset.max(start_offset.0);
                if inner.extents.is_empty() && start_offset.0 > 0 {
                    inner.has_evicted_history = true;
                }
                inner.next_extent_capacity = extent_capacity;
                inner.next_extent_id = ExtentId(extent_id.0 + 1);
                inner.active_extent_created_at = Some(Instant::now());
                dropped.extend(stale);
                inner.extents.push(writer.reader());
                writers.writers.push(writer);
                dropped.extend(inner.evict_oldest_extents(&mut writers, self.id));
                prealloc = inner
                    .needs_standby_prealloc(&writers, extent_capacity)
                    .then_some(extent_capacity);
            }

            let next_ri = Arc::new(ReplicaInfo {
                stream_id: self.id,
                extent_id,
                epoch,
                role: existing.role,
                replication_factor: existing.replication_factor,
                replica_addrs: Vec::new(),
            });
            self.set_role_state(epoch, Some(next_ri));
            (ForwardInitOutcome::Applied { prev_eid }, dropped, prealloc)
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        outcome
    }

    /// Convenience wrapper over [`Self::try_register_extent_if_absent`] used by unit tests.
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

    /// Simplified register_extent for tests and backward compatibility.
    /// Sets capacity bounds on the stream then registers the extent.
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

    /// Seal the extent identified by `extent_id`.
    /// Returns `(start_offset, end_offset)` of the sealed extent, or `None` if:
    /// - no extents exist
    /// - the active extent doesn't match `extent_id`
    /// - the extent is already sealed
    ///
    /// `end_offset` = `start_offset + message_count` (exclusive upper bound).
    ///
    /// If `committed_offset` is `Some`, it's the primary's committed offset propagated
    /// via SM. The sealed extent will accept late forwarded appends up to that offset.
    /// If `None`, the extent uses its local record_count (primary sealing itself).
    ///
    /// After seal, the stream has no active extent until SM sends a new `RegisterExtent`
    /// or the Primary autonomously creates one via `create_next_extent()`.
    pub fn seal(&self, extent_id: ExtentId, committed_offset: Option<u64>) -> Option<(u64, u64)> {
        let mut writers = self.writers.lock();
        let mut inner = self.inner.write();
        // Explicit SM/external seal must never auto-resume a deferred successor.
        inner.deferred_successor = None;
        writers.seal_extent(extent_id, committed_offset)
    }

    /// Seal the active extent and create a new one with adaptive capacity.
    ///
    /// - For discretionary tick seals (`IdleShrink`, `TimeBasedFlush`), defers
    ///   without sealing (`SealOutcome::Skipped`) if S3 backpressure blocks
    ///   allocating a successor extent.
    /// - For mandatory `ExtentFull` seals, seals the active extent even if S3
    ///   backpressure blocks creating a successor, returning
    ///   `SealOutcome::SealedOnly` so the caller can still emit `ForwardChecksum`
    ///   + `FlushRequest` and report the real `ExtentId` in `ExtentSealed`.
    ///
    /// Acquires the write lock internally, then drops any evicted or cleared
    /// pool extents outside the lock and off the hot append thread.
    pub fn seal_and_create_next(&self, reason: SealReason) -> SealOutcome {
        self.seal_and_create_next_inner(reason, false)
    }

    /// Store-level variant that additionally verifies active Primary role state
    /// under `writers.lock()` -> `inner.write()` so autonomous rollovers can
    /// never race with an epoch seal or demotion.
    pub(crate) fn seal_and_create_next_as_primary(&self, reason: SealReason) -> SealOutcome {
        self.seal_and_create_next_inner(reason, true)
    }

    fn seal_and_create_next_inner(
        &self,
        reason: SealReason,
        require_primary_role: bool,
    ) -> SealOutcome {
        let (outcome, to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            let role = self.role_state();
            if role.is_epoch_sealed(role.epoch)
                || (require_primary_role && role.primary_replica_at(role.epoch).is_none())
            {
                return SealOutcome::Skipped;
            }
            let Some(active_id) = inner.extents.last().map(|e| e.id) else {
                return SealOutcome::Skipped;
            };
            // Discretionary tick seals must not brick an active writable extent
            // when S3 backpressure or the atomic arena budget prevents obtaining
            // a successor extent (via pool reuse, eviction, or fresh reservation).
            let active_bytes_written = inner.extents.last().map(|e| e.bytes_written()).unwrap_or(0);
            let mut to_drop: Vec<ExtentWriter> = Vec::new();
            let mut pre_reservation: Option<ArenaReservation> = None;

            if matches!(reason, SealReason::IdleShrink | SealReason::TimeBasedFlush) {
                if inner.is_s3_backpressured()
                    || inner
                        .extents
                        .last()
                        .is_none_or(|e| e.state() != ExtentState::Mutable)
                {
                    return SealOutcome::Skipped;
                }
                let planned_cap = match reason {
                    SealReason::IdleShrink => {
                        if active_bytes_written == 0 {
                            inner.min_extent_capacity
                        } else {
                            (inner.next_extent_capacity / 2).max(inner.min_extent_capacity)
                        }
                    }
                    SealReason::TimeBasedFlush => inner.next_extent_capacity,
                    SealReason::ExtentFull => unreachable!(),
                };
                // Pre-evict any already-evictable sealed extents (never touches
                // the active extent) so freed arenas can be recycled or dropped
                // before checking the atomic budget.
                let mut pre_evicted = inner.pre_evict_before_push(&mut writers, self.id);
                let has_pool_match = writers
                    .extent_pool
                    .iter()
                    .any(|e| e.capacity() == planned_cap);
                if !has_pool_match {
                    match self.arena_budget.try_reserve(planned_cap as u64) {
                        Some(res) => pre_reservation = Some(res),
                        None => {
                            // Release just-evicted extents synchronously and retry.
                            pre_evicted.clear();
                            if matches!(reason, SealReason::IdleShrink) {
                                writers.extent_pool.clear();
                            }
                            match self.arena_budget.try_reserve(planned_cap as u64) {
                                Some(res) => pre_reservation = Some(res),
                                None => {
                                    drop(inner);
                                    drop(writers);
                                    drop_extents_off_hot_path(pre_evicted);
                                    return SealOutcome::Skipped;
                                }
                            }
                        }
                    }
                }
                to_drop.extend(pre_evicted);
            }

            let Some((start_offset, end_offset)) = writers.seal_extent(active_id, None) else {
                drop(inner);
                drop(writers);
                drop_extents_off_hot_path(to_drop);
                return SealOutcome::Skipped;
            };
            let (first_timestamp_ms, max_timestamp_ms) = inner
                .find_extent(active_id)
                .and_then(|e| e.timestamp_bounds())
                .unwrap_or((0, 0));

            // Compute next extent capacity based on seal reason.
            match reason {
                SealReason::ExtentFull => {
                    // Scale up: multiply capacity by growth_factor (capped at max).
                    inner.next_extent_capacity = (inner
                        .next_extent_capacity
                        .saturating_mul(inner.growth_factor as u32))
                    .min(inner.max_extent_capacity);
                }
                SealReason::IdleShrink => {
                    if active_bytes_written == 0 {
                        // Completely empty — jump to floor and free pool memory off-lock.
                        inner.next_extent_capacity = inner.min_extent_capacity;
                        to_drop.extend(writers.extent_pool.drain(..));
                    } else {
                        // Partially filled — gradual halve; release standby pool if heuristic
                        // drops back below max_extent_capacity.
                        inner.next_extent_capacity =
                            (inner.next_extent_capacity / 2).max(inner.min_extent_capacity);
                        if !inner.extent_pool_active() {
                            to_drop.extend(writers.extent_pool.drain(..));
                        }
                    }
                }
                SealReason::TimeBasedFlush => {
                    // Preserve current steady-state capacity when sealing purely to bound RPO.
                }
            }

            // try_create_next_extent runs eviction first, then reuses standby/pool
            // or allocates against the atomic ArenaBudget.
            let epoch = Epoch(self.epoch.load(Ordering::Acquire));
            let Some((new_id, _, evicted)) = inner.try_create_next_extent(
                &mut writers,
                self.id,
                epoch,
                &self.arena_budget,
                pre_reservation,
            ) else {
                inner.deferred_successor = Some(DeferredSuccessor {
                    sealed_extent_id: active_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    epoch,
                    deferred_at: Instant::now(),
                });
                drop(inner);
                drop(writers);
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
            inner.deferred_successor = None;
            to_drop.extend(evicted);
            let new_capacity = inner.extents.last().map(|e| e.capacity()).unwrap_or(0);
            let predicted_cap = match reason {
                SealReason::ExtentFull => inner.predicted_growth_capacity(),
                SealReason::IdleShrink | SealReason::TimeBasedFlush => inner.next_extent_capacity,
            };
            let prealloc = inner
                .needs_standby_prealloc(&writers, predicted_cap)
                .then_some(predicted_cap);
            (
                SealOutcome::RolledOver(SealNotification {
                    sealed_extent_id: active_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id: new_id,
                    epoch,
                    new_extent_capacity: new_capacity,
                }),
                to_drop,
                prealloc,
            )
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        outcome
    }

    /// Seal the current active extent without allocating a successor (used when
    /// `ExtentFull` hits the node-level `max_memory_bytes` budget).
    pub fn seal_active_only(&self) -> SealOutcome {
        self.seal_active_only_inner(None, true)
    }

    /// Seal the current active extent at an explicit quorum-committed offset
    /// without allocating a successor or setting `deferred_successor` (used on
    /// graceful `SIGTERM` shutdown when no replacement quorum exists, e.g.,
    /// `N = 2, RF = 2`, so the extent can flush to S3 before exit).
    ///
    /// When `committed_end_offset` equals the active extent's `next_offset`,
    /// takes the Primary `seal(None)` path so the incremental CRC32 is finalized
    /// for `ForwardChecksum`.
    pub fn seal_active_only_at_offset(&self, committed_end_offset: u64) -> (SealOutcome, bool) {
        let mut writers = self.writers.lock();
        let mut inner = self.inner.write();
        let Some(last) = inner.extents.last() else {
            return (SealOutcome::Skipped, false);
        };
        let active_id = last.id;
        let full_match = committed_end_offset == last.next_offset().0;
        let seal_arg = if full_match {
            None
        } else {
            Some(committed_end_offset)
        };
        let Some((start_offset, end_offset)) = writers.seal_extent(active_id, seal_arg) else {
            return (SealOutcome::Skipped, false);
        };
        let (first_timestamp_ms, max_timestamp_ms) = inner
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));
        let epoch = Epoch(self.epoch.load(Ordering::Acquire));
        inner.deferred_successor = None;
        (
            SealOutcome::SealedOnly {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
            },
            full_match,
        )
    }

    pub(super) fn seal_active_only_inner(
        &self,
        committed_end_offset: Option<u64>,
        set_deferred_successor: bool,
    ) -> SealOutcome {
        let mut writers = self.writers.lock();
        let mut inner = self.inner.write();
        let Some(active_id) = inner.extents.last().map(|e| e.id) else {
            return SealOutcome::Skipped;
        };
        let Some((start_offset, end_offset)) = writers.seal_extent(active_id, committed_end_offset)
        else {
            return SealOutcome::Skipped;
        };
        let (first_timestamp_ms, max_timestamp_ms) = inner
            .find_extent(active_id)
            .and_then(|e| e.timestamp_bounds())
            .unwrap_or((0, 0));
        let epoch = Epoch(self.epoch.load(Ordering::Acquire));
        if set_deferred_successor {
            inner.deferred_successor = Some(DeferredSuccessor {
                sealed_extent_id: active_id,
                start_offset,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                epoch,
                deferred_at: Instant::now(),
            });
        } else {
            inner.deferred_successor = None;
        }
        SealOutcome::SealedOnly {
            sealed_extent_id: active_id,
            start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            epoch,
        }
    }

    /// Return `(start_offset, next_offset)` of the active mutable extent at `epoch`,
    /// or `None` if no open active extent exists at `epoch`.
    pub fn mutable_extent_bounds_at_epoch(&self, epoch: Epoch) -> Option<(u64, u64)> {
        let inner = self.inner.read();
        let last = inner.extents.last()?;
        if last.epoch != epoch || last.is_immutable() {
            return None;
        }
        Some((last.start_offset.0, last.next_offset().0))
    }

    /// Whether this stream has a deferred successor waiting for backpressure relief.
    pub fn has_deferred_successor(&self) -> bool {
        self.inner.read().deferred_successor.is_some()
    }

    /// How long this stream's `deferred_successor` has been waiting for backpressure relief,
    /// or `None` if no deferred successor is pending.
    pub fn deferred_successor_elapsed(&self) -> Option<Duration> {
        self.inner
            .read()
            .deferred_successor
            .map(|d| d.deferred_at.elapsed())
    }

    /// Clear any pending deferred successor (called on explicit SM seal commit
    /// so an SM-sealed stream cannot auto-resume within the sealed epoch).
    pub fn clear_deferred_successor(&self) {
        self.inner.write().deferred_successor = None;
    }

    /// Attempt to allocate a deferred successor extent once S3 flush or memory
    /// backpressure clears. Returns `Some(SealNotification)` if created so the
    /// caller can report `ExtentUpdate::Sealed` to StreamManager.
    pub fn try_create_deferred_successor(&self) -> Option<SealNotification> {
        self.try_create_deferred_successor_inner(false)
    }

    /// Store-level variant that additionally verifies active Primary role state
    /// under `writers.lock()` -> `inner.write()` so off-leader resume callers
    /// (`ForwardFlushed`, S3 flusher) never race with epoch seal or demotion.
    pub(crate) fn try_create_deferred_successor_as_primary(&self) -> Option<SealNotification> {
        self.try_create_deferred_successor_inner(true)
    }

    fn try_create_deferred_successor_inner(
        &self,
        require_primary_role: bool,
    ) -> Option<SealNotification> {
        let (notif, to_drop, prealloc_cap) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            let deferred = inner.deferred_successor?;
            let role = self.role_state();
            if role.epoch != deferred.epoch
                || role.is_epoch_sealed(deferred.epoch)
                || (require_primary_role && role.primary_replica_at(deferred.epoch).is_none())
                || inner.extents.last().map(|e| e.id) != Some(deferred.sealed_extent_id)
            {
                inner.deferred_successor = None;
                return None;
            }
            let (new_id, _, evicted) = inner.try_create_next_extent(
                &mut writers,
                self.id,
                deferred.epoch,
                &self.arena_budget,
                None,
            )?;
            inner.deferred_successor = None;
            let new_capacity = inner.extents.last().map(|e| e.capacity()).unwrap_or(0);
            let predicted_cap = inner.next_extent_capacity;
            let prealloc = inner
                .needs_standby_prealloc(&writers, predicted_cap)
                .then_some(predicted_cap);
            (
                SealNotification {
                    sealed_extent_id: deferred.sealed_extent_id,
                    start_offset: deferred.start_offset,
                    end_offset: deferred.end_offset,
                    first_timestamp_ms: deferred.first_timestamp_ms,
                    max_timestamp_ms: deferred.max_timestamp_ms,
                    new_extent_id: new_id,
                    epoch: deferred.epoch,
                    new_extent_capacity: new_capacity,
                },
                evicted,
                prealloc,
            )
        };
        drop_extents_off_hot_path(to_drop);
        if let Some(cap) = prealloc_cap {
            self.maybe_prealloc_standby(cap);
        }
        Some(notif)
    }

    /// Set cached downstream senders (used by unit tests).
    #[cfg(test)]
    pub(crate) fn set_downstream_txs(&self, txs: Vec<DownstreamSender>) {
        self.inner.write().downstream_txs = txs;
    }

    /// Drain all live extents and pooled standby arenas for a deleted stream so
    /// its [`ArenaBudget`] reservations are reclaimed immediately upon drop
    /// instead of waiting for `papaya`'s epoch-based deferred reclamation.
    pub(crate) fn take_all_extents(
        &self,
    ) -> (
        Vec<crate::extent::Extent>,
        Vec<ExtentWriter>,
        std::collections::VecDeque<ExtentWriter>,
    ) {
        let mut writers = self.writers.lock();
        let mut inner = self.inner.write();
        inner.enable_extent_pool = false;
        inner.downstream_txs.clear();
        inner.deferred_successor = None;
        (
            std::mem::take(&mut inner.extents),
            std::mem::take(&mut writers.writers),
            std::mem::take(&mut writers.extent_pool),
        )
    }

    // ── Test helpers ───────────────────────────────────────────────────

    /// Set the active_extent_created_at timestamp (test only).
    #[cfg(test)]
    pub fn set_active_extent_created_at(&self, time: Option<Instant>) {
        self.inner.write().active_extent_created_at = time;
    }
}
