use std::sync::Arc;
use std::time::Instant;

use common::types::{Epoch, ExtentId, Offset, StorageClass, StreamId};

use super::{
    EvictedExtentMeta, MAX_EVICTED_EXTENT_META, MAX_TRACKED_EVICTED_EPOCHS, StreamInner,
    StreamWriters, drop_extents_off_hot_path,
};
use crate::extent::{ArenaBudget, ArenaReservation, Extent, ExtentWriter};

impl StreamInner {
    /// Find an extent by its ID.
    pub(super) fn find_extent(&self, extent_id: ExtentId) -> Option<&Extent> {
        self.extents.iter().find(|e| e.id == extent_id)
    }

    /// Try to create the next extent (write lock must be held by caller).
    ///
    /// Uses `next_extent_capacity` for the new extent (adaptive sizing).
    /// Extent ID is incremented locally — no SM round-trip needed.
    ///
    /// **S3 backpressure**: Before allocating, checks if the stream is at or
    /// over its extent limit with the oldest extent not yet flushed to S3.
    /// In that case, eviction is blocked and creating another extent would
    /// grow memory without bound. Returns `None` — the caller propagates
    /// this as an error so the client seals via SM and gets a new replica
    /// set on different nodes.
    ///
    /// **Memory streams**: Allocation always proceeds; eviction runs after
    /// allocation and cleans up oldest extents unconditionally.
    ///
    /// Returns `Some((new_extent_id, start_offset))` on success, `None` on
    /// backpressure.
    /// Returns true if S3 flush backlog currently blocks allocating another extent.
    pub(super) fn is_s3_backpressured(&self) -> bool {
        self.max_extents > 0
            && self.extents.len() >= self.max_extents
            && self.storage_class == StorageClass::S3
            && self.extents.first().is_some_and(|e| !e.is_flushed())
    }

    /// Predicted capacity of the next extent if the active extent fills up.
    pub(super) fn predicted_growth_capacity(&self) -> u32 {
        if self.max_extent_capacity > 0 && self.growth_factor > 1 {
            self.next_extent_capacity
                .saturating_mul(self.growth_factor as u32)
                .min(self.max_extent_capacity)
        } else {
            self.next_extent_capacity
        }
    }

    /// Whether this stream should currently use `extent_pool` recycling and
    /// background standby pre-allocation.
    ///
    /// - Always `true` when explicitly requested via `ExtentPolicy::enable_extent_pool`.
    /// - Otherwise heuristic: off while starting small or ramping up
    ///   (`next_extent_capacity < max_extent_capacity`, avoiding standby memory
    ///   overhead on warm/low-rate streams), and automatically engaged once the
    ///   stream scales up to `max_extent_capacity` (and automatically disengaged
    ///   if `IdleShrink` shrinks it back below `max_extent_capacity`).
    pub(super) fn extent_pool_active(&self) -> bool {
        self.enable_extent_pool
            || (self.max_extent_capacity > self.min_extent_capacity
                && self.next_extent_capacity >= self.max_extent_capacity)
    }

    /// Whether the stream should asynchronously pre-warm one standby arena of
    /// `target_capacity` in `writers.extent_pool`.
    pub(super) fn needs_standby_prealloc(
        &self,
        writers: &StreamWriters,
        target_capacity: u32,
    ) -> bool {
        self.extent_pool_active()
            && self.max_extents > 0
            && target_capacity > 0
            && !writers
                .extent_pool
                .iter()
                .any(|e| e.capacity() == target_capacity)
    }

    /// Recycle a matching-capacity extent from `writers.extent_pool` in O(1), or
    /// reserve capacity from `budget` and allocate a fresh extent.
    ///
    /// Returns `None` if `budget` cannot accommodate `target_capacity` (after
    /// dropping any stale pool entries and `evicted_candidates`).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn take_or_alloc_extent(
        &mut self,
        writers: &mut StreamWriters,
        id: ExtentId,
        start_offset: Offset,
        target_capacity: u32,
        epoch: Epoch,
        budget: &Arc<ArenaBudget>,
        evicted_candidates: &mut Vec<ExtentWriter>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(ExtentWriter, Vec<ExtentWriter>)> {
        if let Some(pos) = writers
            .extent_pool
            .iter()
            .position(|e| e.capacity() == target_capacity)
        {
            // Release any pre-acquired reservation since we're recycling an
            // already-budgeted arena from the pool.
            drop(pre_reservation);
            let mut recycled = writers.extent_pool.remove(pos).unwrap();
            recycled.reset(id, start_offset, epoch);
            return Some((recycled, Vec::new()));
        }

        // Drop stale pool entries whose capacity no longer matches the active
        // target or predicted next growth size so memory isn't retained across
        // ramp-up transitions.
        let predicted = self.predicted_growth_capacity();
        let mut stale = Vec::new();
        let mut idx = 0;
        while idx < writers.extent_pool.len() {
            let cap = writers.extent_pool[idx].capacity();
            if cap != target_capacity && cap != predicted {
                stale.push(writers.extent_pool.remove(idx).unwrap());
            } else {
                idx += 1;
            }
        }

        let reservation =
            match pre_reservation.or_else(|| budget.try_reserve(target_capacity as u64)) {
                Some(r) => r,
                None => {
                    // Synchronously release any just-evicted / stale reservations
                    // so freed budget is immediately available for this allocation.
                    stale.clear();
                    evicted_candidates.clear();
                    // Also release any remaining pooled arenas on this stream if tight.
                    writers.extent_pool.clear();
                    budget.try_reserve(target_capacity as u64)?
                }
            };

        Some((
            ExtentWriter::with_capacity_and_budget(
                id,
                start_offset,
                target_capacity,
                epoch,
                Some(reservation),
            ),
            stale,
        ))
    }

    /// Evict oldest eligible extents BEFORE pushing a new extent so that a
    /// freshly-flushed matching extent can be recycled immediately on this
    /// rollover rather than allocating a new arena.
    pub(super) fn pre_evict_before_push(
        &mut self,
        writers: &mut StreamWriters,
        stream_id: StreamId,
    ) -> Vec<ExtentWriter> {
        if self.max_extents == 0 {
            return Vec::new();
        }
        self.evict_oldest_extents_to(writers, stream_id, self.max_extents.saturating_sub(1))
    }

    pub(super) fn max_end_offset(&self) -> Offset {
        if let Some(last) = self.extents.last() {
            last.next_offset()
        } else {
            Offset(self.latest_evicted_end_offset)
        }
    }

    pub(super) fn try_create_next_extent(
        &mut self,
        writers: &mut StreamWriters,
        stream_id: StreamId,
        epoch: Epoch,
        budget: &Arc<ArenaBudget>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(ExtentId, Offset, Vec<ExtentWriter>)> {
        // S3 backpressure: refuse to allocate if eviction is blocked.
        if self.is_s3_backpressured() {
            return None;
        }

        let end_offset = self.max_end_offset();
        let new_id = self.next_extent_id;
        let target_capacity = self.next_extent_capacity;

        // Evict oldest flushed extent into `extent_pool` first so it can be
        // recycled immediately on this rollover.
        let mut to_drop = self.pre_evict_before_push(writers, stream_id);
        let Some((writer, stale)) = self.take_or_alloc_extent(
            writers,
            new_id,
            end_offset,
            target_capacity,
            epoch,
            budget,
            &mut to_drop,
            pre_reservation,
        ) else {
            drop_extents_off_hot_path(to_drop);
            return None;
        };
        self.next_extent_id = ExtentId(new_id.0 + 1);
        to_drop.extend(stale);
        self.extents.push(writer.reader());
        writers.writers.push(writer);

        self.active_extent_created_at = Some(Instant::now());
        to_drop.extend(self.evict_oldest_extents(writers, stream_id));
        Some((new_id, end_offset, to_drop))
    }

    /// Recycle oldest extents into the pool when count exceeds `max_extents`.
    /// Returns any non-recycled evicted extents so the caller can drop them
    /// AFTER releasing locks and off the hot append thread.
    pub(super) fn evict_oldest_extents(
        &mut self,
        writers: &mut StreamWriters,
        stream_id: StreamId,
    ) -> Vec<ExtentWriter> {
        self.evict_oldest_extents_to(writers, stream_id, self.max_extents)
    }

    /// Recycle oldest extents into the pool while `extents.len() > max_after`
    /// (preserving at least one extent).
    pub(super) fn evict_oldest_extents_to(
        &mut self,
        writers: &mut StreamWriters,
        stream_id: StreamId,
        max_after: usize,
    ) -> Vec<ExtentWriter> {
        let mut to_drop = Vec::new();
        if self.max_extents == 0 {
            if self.extents.len() > 4 {
                log::warn!(
                    "stream {} has {} extents but max_extents=0 (no eviction); \
                     memory will grow unbounded",
                    stream_id,
                    self.extents.len(),
                );
            }
            return to_drop;
        }
        let is_s3 = self.storage_class == StorageClass::S3;
        while self.extents.len() > max_after && self.extents.len() > 1 {
            // For S3 streams, only evict extents that have been flushed to S3.
            // The oldest extent is at index 0; if it's not eligible, stop —
            // we can't skip it and evict a newer one (ordering matters).
            if is_s3 && !self.extents[0].is_flushed() {
                break;
            }
            let evicted_reader = self.extents.remove(0);
            let evicted_id = evicted_reader.id;
            if is_s3 && evicted_reader.is_flushed() {
                let start_offset = evicted_reader.start_offset.0;
                let end_offset = evicted_reader.readable_end_offset().0;
                let (first_timestamp_ms, max_timestamp_ms) =
                    evicted_reader.timestamp_bounds().unwrap_or((0, 0));
                self.insert_evicted_meta(
                    EvictedExtentMeta {
                        extent_id: evicted_id,
                        start_offset,
                        end_offset,
                        first_timestamp_ms,
                        max_timestamp_ms,
                    },
                    evicted_reader.epoch,
                );
            }
            // Drop StreamInner's `Extent` reader clone BEFORE checking `can_recycle()`,
            // so `Arc::get_mut(&mut writer.reader.shared)` succeeds iff no external
            // reader clone or live `Bytes` slice still holds a reference.
            drop(evicted_reader);

            let Some(mut evicted_writer) = writers.remove(evicted_id) else {
                continue;
            };
            // Only pool extents that already match the target capacity.
            // Mismatched extents (from growth transitions) are dropped off the
            // hot path to avoid blocking resize or TLB shootdowns while holding
            // locks.
            if self.extent_pool_active()
                && evicted_writer.can_recycle()
                && writers.extent_pool.len() < 2
                && evicted_writer.capacity() == self.next_extent_capacity
            {
                writers.extent_pool.push_back(evicted_writer);
            } else {
                to_drop.push(evicted_writer);
            }
        }
        to_drop
    }

    pub(super) fn insert_evicted_meta(&mut self, meta: EvictedExtentMeta, epoch: Epoch) {
        self.latest_evicted_end_offset = self.latest_evicted_end_offset.max(meta.end_offset);
        self.has_evicted_history = true;
        self.evicted_max_timestamp_ms = self.evicted_max_timestamp_ms.max(meta.max_timestamp_ms);
        if let Some((_, existing)) = self
            .latest_evicted_by_epoch
            .iter_mut()
            .find(|(ep, _)| *ep == epoch)
        {
            if meta.extent_id.0 >= existing.extent_id.0 {
                *existing = meta;
            }
        } else {
            self.latest_evicted_by_epoch.push_back((epoch, meta));
            while self.latest_evicted_by_epoch.len() > MAX_TRACKED_EVICTED_EPOCHS {
                self.latest_evicted_by_epoch.pop_front();
            }
        }

        if self.evicted_extents.insert(meta.extent_id, meta).is_none() {
            self.evicted_extents_order.push_back(meta.extent_id);
            while self.evicted_extents.len() > MAX_EVICTED_EXTENT_META {
                if let Some(oldest) = self.evicted_extents_order.pop_front() {
                    self.evicted_extents.remove(&oldest);
                } else {
                    break;
                }
            }
        }
    }
}
