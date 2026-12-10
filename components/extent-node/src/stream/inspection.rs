use std::sync::Arc;
use std::time::{Duration, Instant};

use common::types::{Epoch, ExtentId, ExtentState, Offset, StorageClass};
use rpc::frame::Frame;

use super::{
    EvictedExtentMeta, Stream, StreamResourceStats, StreamRoleState, drop_extents_off_hot_path,
};
use crate::extent::{Extent, ExtentWriter};

/// Atomic snapshot of per-stream read metadata captured under a single short
/// `StreamInner::read()` lock so `handle_read` runs without any node-wide lock.
pub(crate) struct ReadSnapshot {
    pub role: Arc<StreamRoleState>,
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
        let inner = self.inner.read();
        inner
            .extents
            .last()
            .map(|e| e.state() == ExtentState::Mutable)
            .unwrap_or(false)
    }

    /// The extent ID of the active (last) extent, or None if no extents.
    pub fn mutable_extent_id(&self) -> Option<ExtentId> {
        let inner = self.inner.read();
        inner.extents.last().map(|e| e.id)
    }

    /// The extent ID of the last mutable extent at the given epoch.
    /// Returns None if no unsealed extent exists at that epoch.
    pub fn mutable_extent_at_epoch(&self, epoch: Epoch) -> Option<ExtentId> {
        let inner = self.inner.read();
        inner
            .extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.state() == ExtentState::Mutable)
            .map(|e| e.id)
    }

    /// Whether the active (last) extent belongs to `epoch`, is unsealed, and
    /// holds at least one committed record (`readable_offset_span() > 0`).
    pub fn has_non_empty_mutable_extent_at_epoch(&self, epoch: Epoch) -> bool {
        let inner = self.inner.read();
        inner.extents.last().is_some_and(|e| {
            e.epoch == epoch && e.state() == ExtentState::Mutable && e.readable_offset_span() > 0
        })
    }

    /// The last sealed extent at the given epoch.
    /// Returns `(extent_id, start_offset, end_offset, first_timestamp_ms, max_timestamp_ms)`
    /// or None if no sealed extent exists at that epoch.
    pub fn last_immutable_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        let inner = self.inner.read();
        inner
            .extents
            .iter()
            .rev()
            .find(|e| e.epoch == epoch && e.is_immutable())
            .map(|e| {
                let (min_ts, max_ts) = e.timestamp_bounds().unwrap_or((0, 0));
                (
                    e.id,
                    e.start_offset.0,
                    e.start_offset.0 + e.readable_offset_span(),
                    min_ts,
                    max_ts,
                )
            })
    }

    /// The highest flushed+evicted extent recorded for `epoch`, if any (`CARBON-003`).
    pub fn last_evicted_extent_at_epoch(
        &self,
        epoch: Epoch,
    ) -> Option<(ExtentId, u64, u64, u64, u64)> {
        let inner = self.inner.read();
        inner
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
    /// Preserves the stream's last evicted offset when all flushed extents have
    /// been reclaimed by `flushed_cache_ttl_secs` (`CARBON-003`).
    pub fn max_offset(&self) -> Offset {
        self.inner.read().max_end_offset()
    }

    /// Quorum-committed exclusive tail offset (High Watermark) for `epoch` on a Primary.
    ///
    /// For standalone (`RF = 1`) streams, equals `max_offset()`. For `RF >= 2`, bounds the
    /// local frontier by `AckQueue::committed_end_offset(epoch)` (falling back to the epoch's
    /// authoritative `start_offset` before any append in `epoch` reaches quorum), ensuring
    /// readers and `QueryOffset` never expose un-quorumed local appends (`CARBON-001`).
    pub fn quorum_committed_offset(&self, epoch: Epoch, standalone: bool) -> Offset {
        let inner = self.inner.read();
        let local_max = inner.max_end_offset().0;
        if standalone {
            return Offset(local_max);
        }
        let epoch_start = inner
            .extents
            .iter()
            .find(|e| e.epoch == epoch)
            .map(|e| e.start_offset.0)
            .unwrap_or(inner.latest_evicted_end_offset);

        let quorum_end = self
            .ack_queue
            .get()
            .and_then(|aq| aq.committed_end_offset(epoch))
            .map(|q| q.min(local_max))
            .unwrap_or_else(|| epoch_start.min(local_max));
        Offset(quorum_end)
    }

    /// Compute quorum-committed exclusive tail offset (HWM) from pre-snapshotted
    /// `(local_max, epoch_start)` without re-acquiring `self.inner.read()`.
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

    /// Snapshot stream-level read state, `role_state`, and clone the target `Extent`
    /// handle under a **single** short `self.inner.read()` lock so callers can drop
    /// the lock before performing lock-free index lookup and arena scanning.
    #[inline]
    pub(crate) fn snapshot_for_read(&self, extent_id: ExtentId) -> ReadSnapshot {
        let inner = self.inner.read();
        let role = self.role_state_full();
        let cur_epoch = role.epoch;
        let need_cur_epoch_start = role
            .primary_replica_at(cur_epoch)
            .is_some_and(|ri| !ri.is_standalone());
        let local_max = inner.max_end_offset().0;
        let extent = inner.find_extent(extent_id).cloned();
        let ext_quorum_sealed = extent.as_ref().is_none_or(|e| e.is_quorum_sealed());
        let ext_sealed = extent.as_ref().is_none_or(|e| e.is_immutable());
        let cur_epoch_start = if need_cur_epoch_start {
            inner
                .extents
                .iter()
                .find(|e| e.epoch == cur_epoch)
                .map(|e| e.start_offset.0)
                .unwrap_or(inner.latest_evicted_end_offset)
        } else {
            0
        };
        let evicted = if extent.is_none() {
            inner.evicted_extents.get(&extent_id).copied()
        } else {
            None
        };
        ReadSnapshot {
            role,
            local_max,
            cur_epoch_start,
            extent,
            ext_quorum_sealed,
            ext_sealed,
            evicted,
        }
    }

    /// Closure-based access to an extent by ID. Returns `None` if the extent
    /// does not exist; otherwise applies `f` to the extent and returns `Some(R)`.
    ///
    /// Use this instead of the old `find_extent(&self) -> Option<&Extent>` pattern,
    /// which cannot return a reference from behind the RwLock guard.
    pub fn with_extent<F, R>(&self, extent_id: ExtentId, f: F) -> Option<R>
    where
        F: FnOnce(&Extent) -> R,
    {
        let inner = self.inner.read();
        inner.find_extent(extent_id).map(f)
    }

    /// Report extents for this stream that belong to the specified epoch.
    ///
    /// During recovery, SM only cares about extents created in the specified epoch
    /// (extents from prior epochs are already reconciled in MySQL metadata).
    /// Only extents that have passed the write-quorum gate (`is_quorum_sealed()`)
    /// are reported as `Sealed`; unsealed or unquorumed extents are reported as
    /// `Active` with `end_offset = start_offset` so non-quorum offsets never
    /// leak into MySQL metadata (`CARBON-001`).
    pub fn report_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, Offset, u64, ExtentState, u64, u64)> {
        let inner = self.inner.read();
        inner
            .extents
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
    ///
    /// For `RF >= 2` (`!standalone`), bounds the reported progress by `AckQueue`'s
    /// write-quorum frontier so unacknowledged local appends never advance
    /// `extent.end_offset` in MySQL (`CARBON-001`).
    pub fn mutable_extent_quorum_progress(
        &self,
        epoch: Epoch,
        standalone: bool,
    ) -> Option<(ExtentId, u64)> {
        let (extent_id, start_offset, local_end) = {
            let inner = self.inner.read();
            let ext = inner.extents.last()?;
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

    /// Remove and drop off-lock any non-flushed extents belonging to `epoch`
    /// with `id > max_sealed_extent_id` after SM's Phase 2 `SealExtentNodeCommit`
    /// finalizes `epoch` at `max_sealed_extent_id` (`CARBON-001`).
    pub fn prune_superseded_extents_in_epoch(&self, epoch: Epoch, max_sealed_extent_id: ExtentId) {
        let removed: Vec<ExtentWriter> = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            let mut dropped = Vec::new();
            let mut i = 0;
            while i < inner.extents.len() {
                if inner.extents[i].epoch == epoch
                    && inner.extents[i].id.0 > max_sealed_extent_id.0
                    && !inner.extents[i].is_flushed()
                {
                    let ext = inner.extents.remove(i);
                    let eid = ext.id;
                    self.flush_in_progress.pin().remove(&eid);
                    self.partial_flushed_end.pin().remove(&eid);
                    drop(ext);
                    if let Some(writer) = writers.remove(eid) {
                        dropped.push(writer);
                    }
                } else {
                    i += 1;
                }
            }
            dropped
        };
        drop_extents_off_hot_path(removed);
    }

    /// The end_offset of the specified sealed extent.
    /// Used by handle_seal to return committed offset idempotently when the
    /// extent was already sealed (e.g., primary already sealed via extent-full path).
    /// Returns 0 if the extent is not found or not sealed.
    pub fn sealed_end_offset(&self, extent_id: ExtentId) -> u64 {
        let inner = self.inner.read();
        if let Some(extent) = inner.find_extent(extent_id)
            && extent.is_immutable()
        {
            return extent.committed_offset();
        }
        0
    }

    /// Whether this stream has secondary senders (i.e., is Primary with RF >= 2).
    pub(crate) fn has_secondaries(&self) -> bool {
        let inner = self.inner.read();
        !inner.downstream_txs.is_empty()
    }

    /// Push a frame to all secondary channels. Fire-and-forget.
    ///
    /// Called inline from the leader's append path while `in_flight > 0`,
    /// guaranteeing FIFO ordering — no frame from a subsequent leader can
    /// appear in the channel before frames from the current leader.
    pub(crate) fn send_forward(&self, frame: Frame) {
        let inner = self.inner.read();
        self.send_frame_to_all(&inner.downstream_txs, frame, "forward frame");
    }

    /// Whether this stream's active extent should be idle-shrunk.
    ///
    /// Returns `true` if:
    /// - The active extent has been alive longer than `threshold`
    /// - The active extent is less than 50% full
    /// - NOT already at min capacity with zero bytes written (nothing to reclaim)
    pub fn should_idle_shrink(&self, threshold: std::time::Duration) -> bool {
        let inner = self.inner.read();
        let extent = match inner.extents.last() {
            Some(e) if e.state() == ExtentState::Mutable => e,
            _ => return false,
        };

        // Already at min and empty — nothing to reclaim.
        if inner.next_extent_capacity <= inner.min_extent_capacity && extent.bytes_written() == 0 {
            return false;
        }

        // min_extent_capacity == 0 means adaptive sizing not configured (legacy).
        if inner.min_extent_capacity == 0 {
            return false;
        }

        let created_at = match inner.active_extent_created_at {
            Some(t) => t,
            None => return false,
        };

        if created_at.elapsed() < threshold {
            return false;
        }

        extent.bytes_written() < (extent.capacity() as u64) / 2
    }

    /// Whether this stream's active extent should be sealed for a time-based S3 flush.
    ///
    /// Returns `true` when the stream uses `StorageClass::S3`, has a non-empty
    /// active extent, and the extent's age has reached `threshold` (bounds RPO
    /// per `docs/design.md`).
    pub fn should_time_based_flush(&self, threshold: Duration) -> bool {
        if threshold.is_zero() {
            return false;
        }
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return false;
        }
        let extent = match inner.extents.last() {
            Some(e) if e.state() == ExtentState::Mutable => e,
            _ => return false,
        };
        if extent.bytes_written() == 0 {
            return false;
        }
        inner
            .active_extent_created_at
            .is_some_and(|t| t.elapsed() >= threshold)
    }

    /// Total arena bytes currently allocated by this stream (active/cached extents + pool).
    pub fn allocated_arena_bytes(&self) -> u64 {
        let writers = self.writers.lock();
        let inner = self.inner.read();
        let active_bytes: u64 = inner.extents.iter().map(|e| e.capacity() as u64).sum();
        let pool_bytes: u64 = writers
            .extent_pool
            .iter()
            .map(|e| e.capacity() as u64)
            .sum();
        active_bytes + pool_bytes
    }

    /// Detailed resource breakdown for this stream under strict `writers -> inner` lock order.
    pub fn resource_stats(&self) -> StreamResourceStats {
        let writers = self.writers.lock();
        let inner = self.inner.read();
        let mut stats = StreamResourceStats {
            pool_extents: writers.extent_pool.len() as u64,
            arena_pool_bytes: writers
                .extent_pool
                .iter()
                .map(|e| e.capacity() as u64)
                .sum(),
            backpressured: inner.deferred_successor.is_some() || inner.is_s3_backpressured(),
            ..Default::default()
        };
        let is_s3 = inner.storage_class == StorageClass::S3;
        for ext in &inner.extents {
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
        self.inner.read().next_extent_capacity
    }

    /// Return the maximum number of extents to retain (0 = no limit).
    pub fn max_extents(&self) -> usize {
        self.inner.read().max_extents
    }

    /// Return (min_extent_capacity, max_extent_capacity, growth_factor) for this stream.
    pub fn capacity_bounds(&self) -> (u32, u32, u8) {
        let inner = self.inner.read();
        (
            inner.min_extent_capacity,
            inner.max_extent_capacity,
            inner.growth_factor,
        )
    }

    /// Return metadata for a flushed S3 extent that has been evicted from memory.
    pub fn evicted_extent_meta(&self, extent_id: ExtentId) -> Option<EvictedExtentMeta> {
        self.inner.read().evicted_extents.get(&extent_id).copied()
    }

    /// Record metadata for an evicted S3 extent (used by recovery/tests).
    pub fn record_evicted_extent(&self, meta: EvictedExtentMeta) {
        let epoch = self.epoch();
        self.inner.write().insert_evicted_meta(meta, epoch);
    }

    /// Mark `extent_id` as flushed to S3 (optionally validating `expected_epoch`)
    /// and immediately evict any oldest flushed extents exceeding `max_extents`.
    ///
    /// Returns:
    /// - `Some(true)` if the extent was found, epoch matched (or wasn't checked), and marked flushed
    /// - `Some(false)` if the extent was found but its epoch did not match `expected_epoch`
    /// - `None` if `extent_id` does not exist on this stream
    pub fn mark_extent_flushed(
        &self,
        extent_id: ExtentId,
        expected_epoch: Option<Epoch>,
    ) -> Option<bool> {
        let (outcome, to_drop) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            let ext = inner.extents.iter().find(|e| e.id == extent_id)?;
            if let Some(expected) = expected_epoch
                && ext.epoch != expected
            {
                return Some(false);
            }
            ext.mark_flushed();
            let to_drop = inner.evict_oldest_extents(&mut writers, self.id);
            (Some(true), to_drop)
        };
        drop_extents_off_hot_path(to_drop);
        outcome
    }

    /// Evict leading flushed S3 extents whose `flushed_at` age is at least `ttl`,
    /// reclaiming arena memory on idle streams even when `extents.len() <= max_extents`.
    ///
    /// Never evicts `Active` or unflushed `Sealed` extents, and drops evicted arenas
    /// directly off-lock (not re-pooling them) so memory is returned to the allocator.
    /// Returns the number of extents evicted.
    pub fn evict_expired_flushed_extents(&self, ttl: Duration) -> usize {
        if ttl.is_zero() {
            return 0;
        }
        let now = Instant::now();
        let (evicted_count, to_drop) = {
            let mut writers = self.writers.lock();
            let mut inner = self.inner.write();
            if inner.storage_class != StorageClass::S3 {
                return 0;
            }
            let mut dropped = Vec::new();
            while let Some(oldest) = inner.extents.first() {
                if !oldest.is_flushed() || oldest.state() == ExtentState::Mutable {
                    break;
                }
                let Some(flushed_at) = oldest.flushed_at() else {
                    break;
                };
                if now.saturating_duration_since(flushed_at) < ttl {
                    break;
                }
                let evicted = inner.extents.remove(0);
                let evicted_id = evicted.id;
                let start_offset = evicted.start_offset.0;
                let end_offset = evicted.readable_end_offset().0;
                let (first_timestamp_ms, max_timestamp_ms) =
                    evicted.timestamp_bounds().unwrap_or((0, 0));
                inner.insert_evicted_meta(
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
                if let Some(writer) = writers.remove(evicted_id) {
                    dropped.push(writer);
                }
            }
            let evicted_count = dropped.len();
            // If we reclaimed idle flushed extents, also release idle pooled arenas.
            if evicted_count > 0 {
                dropped.extend(writers.extent_pool.drain(..));
            }
            (evicted_count, dropped)
        };
        drop_extents_off_hot_path(to_drop);
        evicted_count
    }

    /// Return all sealed extents created in `epoch` on this stream that have
    /// reached write quorum, been acknowledged by SM, and have not yet been
    /// flushed to S3: `(extent_id, start_offset, end_offset)`.
    ///
    /// Scoped to `e.epoch == epoch` so a newly promoted Primary never flushes an
    /// older-epoch extent where this node may have been a lagging Secondary
    /// (older-epoch DR flushes are driven exclusively by SM's `FlushExtent` with
    /// SM's authoritative `end_offset`). Also skips corrupt extents and extents
    /// that have not yet passed both quorum-drain and SM-seal-ACK gates.
    pub fn unflushed_immutable_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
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
    /// quorum (`FLAG_QUORUM_SEALED`) but have not yet been acknowledged by SM
    /// (`!FLAG_SM_SEAL_ACKED`), together with their successor `(new_extent_id,
    /// new_extent_capacity)` if one was already opened in the same epoch.
    ///
    /// Used by `reconcile_unflushed_extents()` so an `ExtentUpdate::Sealed`
    /// dropped during a transient `update_tx` channel saturation is retried.
    pub fn unacked_quorum_sealed_extents(
        &self,
        epoch: Epoch,
    ) -> Vec<(ExtentId, u64, u64, ExtentId, u32, u64, u64)> {
        let inner = self.inner.read();
        let mut out = Vec::new();
        for (i, e) in inner.extents.iter().enumerate() {
            if e.epoch == epoch
                && e.is_immutable()
                && e.is_quorum_sealed()
                && !e.is_sm_seal_acked()
                && !e.is_flushed()
                && !e.is_corrupt()
            {
                let (new_id, new_cap) = inner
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

    /// Return all sealed unflushed extents in `epoch` regardless of quorum/SM-ACK
    /// flags, used by `handle_seal_commit` where SM has already reconciled and
    /// durably recorded predecessor extents under its authoritative commit.
    pub fn sm_reconciled_unflushed_extents(&self, epoch: Epoch) -> Vec<(ExtentId, u64, u64)> {
        let inner = self.inner.read();
        if inner.storage_class != StorageClass::S3 {
            return Vec::new();
        }
        inner
            .extents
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
