use std::sync::Arc;
use std::time::Instant;

use common::types::{Epoch, ExtentId, Offset};

use super::pipeline::StreamWriterState;
use super::{
    EvictedExtentMeta, MAX_EVICTED_EXTENT_META, MAX_TRACKED_EVICTED_EPOCHS, Stream,
    drop_extents_off_hot_path,
};
use crate::extent::{ArenaBudget, ArenaReservation, ExtentWriter};

#[derive(Clone, Copy)]
pub(super) struct ExtentAllocSpec {
    pub(super) id: ExtentId,
    pub(super) start_offset: Offset,
    pub(super) target_capacity: u32,
    pub(super) epoch: Epoch,
}

impl StreamWriterState {
    /// Returns true if S3 flush backlog currently blocks allocating another extent.
    #[inline]
    pub(super) fn is_s3_backpressured(&self) -> bool {
        self.max_extents > 0
            && self.extents.len() >= self.max_extents
            && self.storage_class.uses_s3()
            && self.extents.first().is_some_and(|e| !e.is_flushed())
    }

    /// Predicted capacity of the next extent if the active extent fills up.
    #[inline]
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
    #[inline]
    pub(super) fn extent_pool_active(&self) -> bool {
        self.enable_extent_pool
            || (self.max_extent_capacity > self.min_extent_capacity
                && self.next_extent_capacity >= self.max_extent_capacity)
    }

    /// A flushed S3 cache is optional. Leave the last quarter of a bounded
    /// node budget for concurrent primary and secondary rollovers. The atomic
    /// reservation remains the hard limit even if readers pin evicted views.
    fn cache_under_pressure(&self, stream: &Stream) -> bool {
        if self.max_extents == 0 || !self.storage_class.uses_s3() {
            return false;
        }
        let budget = &stream.arena_budget;
        let limit = budget.max_bytes();
        limit != 0 && budget.reserved_bytes() >= limit - limit / 4
    }

    /// Whether the stream should asynchronously pre-warm one standby arena of
    /// `target_capacity`.
    pub(super) fn needs_standby_prealloc(&self, stream: &Stream, target_capacity: u32) -> bool {
        self.extent_pool_active()
            && self.max_extents > 0
            && target_capacity > 0
            && !self.cache_under_pressure(stream)
            && stream
                .standby
                .count
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
            && !self
                .extent_pool
                .iter()
                .any(|e| e.capacity() == target_capacity)
    }

    /// Recycle a matching-capacity extent from `self.extent_pool` in O(1), or
    /// reserve capacity from `budget` and allocate a fresh extent.
    ///
    /// Checks [`ExtentWriter::can_recycle`] at **allocation time** rather than
    /// eviction time so a transient zero-copy `ForwardBatch` `Bytes` slice or
    /// reader `StreamView` guard at eviction time does not force permanent
    /// `munmap`/`mmap` page-fault churn on 256 MiB arenas.
    pub(super) fn take_or_alloc_extent(
        &mut self,
        stream: &Stream,
        spec: ExtentAllocSpec,
        budget: &Arc<ArenaBudget>,
        evicted_candidates: &mut Vec<ExtentWriter>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(ExtentWriter, Vec<ExtentWriter>)> {
        let ExtentAllocSpec {
            id,
            start_offset,
            target_capacity,
            epoch,
        } = spec;
        let mut stale = stream.drain_standby_into_pool(self);

        // A density-limited stream may never reach its configured ceiling.
        // Reuse its victim directly without enabling speculative preallocation.
        if self.memory_window.is_some()
            && let Some(pos) = evicted_candidates
                .iter_mut()
                .position(|e| e.capacity() == target_capacity && e.can_recycle())
        {
            let mut recycled = evicted_candidates.swap_remove(pos);
            recycled.reset(id, start_offset, epoch);
            return Some((recycled, stale));
        }

        if let Some(pos) = self
            .extent_pool
            .iter_mut()
            .position(|e| e.capacity() == target_capacity && e.can_recycle())
        {
            drop(pre_reservation);
            let mut recycled = self.extent_pool.remove(pos).unwrap();
            recycled.reset(id, start_offset, epoch);
            stream.sync_pool_stats(self);
            return Some((recycled, stale));
        }

        // Drop stale pool entries whose capacity no longer matches the active
        // target or predicted next growth size so memory isn't retained across
        // ramp-up transitions.
        let predicted = self.predicted_growth_capacity();
        let mut idx = 0;
        while idx < self.extent_pool.len() {
            let cap = self.extent_pool[idx].capacity();
            if cap != target_capacity && cap != predicted {
                stale.push(self.extent_pool.remove(idx).unwrap());
            } else {
                idx += 1;
            }
        }
        stream.sync_pool_stats(self);

        let reservation =
            match pre_reservation.or_else(|| budget.try_reserve(target_capacity as u64)) {
                Some(r) => r,
                None => {
                    // Synchronously release any just-evicted / stale reservations
                    // so freed budget is immediately available for this allocation.
                    stale.clear();
                    evicted_candidates.clear();
                    // Also release any remaining pooled arenas (including transiently
                    // unrecyclable ones) on this stream if budget is tight.
                    self.extent_pool.clear();
                    stream.standby.drain(drop);
                    stream.sync_pool_stats(self);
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
    pub(super) fn pre_evict_before_push(&mut self, stream: &Stream) -> Vec<ExtentWriter> {
        if self.max_extents == 0 {
            return Vec::new();
        }
        let retain = if self.cache_under_pressure(stream) {
            1
        } else {
            self.max_extents.saturating_sub(1)
        };
        self.evict_oldest_extents_to(stream, retain)
    }

    #[inline]
    pub(super) fn max_end_offset(&self) -> Offset {
        if let Some(last) = self.extents.last() {
            last.next_offset()
        } else {
            Offset(self.evicted.latest_evicted_end_offset)
        }
    }

    /// The entire validated request must fit the successor. Packed batches
    /// already contain the universal header for every entry.
    pub(crate) fn require_framed_append(&mut self, bytes: usize) {
        debug_assert!(bytes <= self.max_extent_capacity as usize);
        self.rollover_floor = bytes as u32;
    }

    pub(crate) fn require_entry(&mut self, payload: usize) {
        self.require_framed_append(payload + crate::extent::ENTRY_HEADER_SIZE);
    }

    pub(super) fn memory_target(&self, budget: &ArenaBudget, requested: u32) -> u32 {
        if self.memory_window.is_none() || self.min_extent_capacity == 0 {
            return requested.max(self.rollover_floor);
        }
        let peers = self
            .replica
            .as_ref()
            .map_or(&[][..], |r| r.replica_addrs.as_slice());
        let min = self.min_extent_capacity;
        let floor = min.max(self.rollover_floor);
        if budget.at_pressure(95) {
            return floor;
        }
        let fair = min.saturating_mul(budget.growth_limit(peers));
        if fair >= requested {
            return requested.max(floor);
        }
        let mut tier = min;
        let factor = u32::from(self.growth_factor).max(2);
        while tier <= fair / factor {
            tier *= factor;
        }
        tier.max(floor)
    }

    pub(super) fn try_create_next_extent(
        &mut self,
        stream: &Stream,
        epoch: Epoch,
        budget: &Arc<ArenaBudget>,
        pre_reservation: Option<ArenaReservation>,
    ) -> Option<(ExtentId, Offset, Vec<ExtentWriter>)> {
        if self.is_s3_backpressured() {
            return None;
        }

        let end_offset = self.max_end_offset();
        let new_id = self.next_extent_id;
        if pre_reservation.is_none() {
            self.next_extent_capacity = self.memory_target(budget, self.next_extent_capacity);
        }
        let mut pre_reservation = pre_reservation;

        // Evict oldest flushed extent into `extent_pool` first and publish
        // `StreamView` so the old view releases its `Extent` clone before
        // `take_or_alloc_extent` checks `can_recycle()`.
        let mut to_drop = self.pre_evict_before_push(stream);
        let (writer, stale) = loop {
            let cap = self.next_extent_capacity;
            if let Some(pair) = self.take_or_alloc_extent(
                stream,
                ExtentAllocSpec {
                    id: new_id,
                    start_offset: end_offset,
                    target_capacity: cap,
                    epoch,
                },
                budget,
                &mut to_drop,
                pre_reservation.take(),
            ) {
                break pair;
            }
            let floor = self.min_extent_capacity.max(self.rollover_floor);
            if self.memory_window.is_none() || cap <= floor {
                drop_extents_off_hot_path(to_drop);
                return None;
            }
            self.next_extent_capacity = (cap / 2).max(floor);
        };
        self.rollover_floor = 0;
        self.next_extent_id = ExtentId(new_id.0 + 1);
        to_drop.extend(stale);
        self.extents.push(writer.reader());
        self.writers.push(writer);

        self.active_extent_created_at = Some(Instant::now());
        to_drop.extend(self.evict_oldest_extents(stream));
        Some((new_id, end_offset, to_drop))
    }

    /// Recycle oldest extents into the pool when count exceeds `max_extents`.
    /// Returns any non-recycled evicted extents so the caller can drop them
    /// off the hot append thread.
    pub(super) fn evict_oldest_extents(&mut self, stream: &Stream) -> Vec<ExtentWriter> {
        if !self.cache_under_pressure(stream) {
            return self.evict_oldest_extents_to(stream, self.max_extents);
        }

        // Unlike pre-eviction, there is no pending allocation to reuse the
        // victims. Return their reservations to the node, not the local pool.
        let mut dropped = self.evict_oldest_extents_to(stream, 1);
        dropped.extend(self.extent_pool.drain(..));
        stream.standby.drain(|spare| dropped.push(spare));
        stream.sync_pool_stats(self);
        dropped
    }

    /// Recycle oldest extents into the pool while `extents.len() > max_after`
    /// (preserving at least one extent).
    ///
    /// Publishes `StreamView` (dropping the previous `Arc<StreamView>`) right
    /// after removing evicted readers so `ExtentWriter::can_recycle()` succeeds
    /// immediately on the next `take_or_alloc_extent`, and pools matching-capacity
    /// writers even if a transient `Bytes` slice is still in flight.
    pub(super) fn evict_oldest_extents_to(
        &mut self,
        stream: &Stream,
        max_after: usize,
    ) -> Vec<ExtentWriter> {
        let mut to_drop = Vec::new();
        if self.max_extents == 0 {
            if self.extents.len() > 4 {
                log::warn!(
                    "stream {} has {} extents but max_extents=0 (no eviction); \
                     memory will grow unbounded",
                    stream.id,
                    self.extents.len(),
                );
            }
            return to_drop;
        }
        let is_s3 = self.storage_class.uses_s3();
        let mut evicted_writers = Vec::new();
        while self.extents.len() > max_after && self.extents.len() > 1 {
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
            drop(evicted_reader);
            if let Some(evicted_writer) = self.remove_writer(evicted_id) {
                evicted_writers.push(evicted_writer);
            }
        }

        if !evicted_writers.is_empty() {
            // Publish updated `StreamView` and drop the old `Arc<StreamView>` so
            // its `Extent` reader clones release BEFORE pooling / allocation-time
            // `can_recycle()` checks.
            stream.publish_view(self);

            let pool_active = self.extent_pool_active();
            let target_cap = self.next_extent_capacity;
            for evicted_writer in evicted_writers {
                if pool_active
                    && self.extent_pool.len() < 2
                    && evicted_writer.capacity() == target_cap
                {
                    self.extent_pool.push_back(evicted_writer);
                } else {
                    to_drop.push(evicted_writer);
                }
            }
            stream.sync_pool_stats(self);
        }
        to_drop
    }

    pub(super) fn insert_evicted_meta(&mut self, meta: EvictedExtentMeta, epoch: Epoch) {
        let hist = Arc::make_mut(&mut self.evicted);
        hist.latest_evicted_end_offset = hist.latest_evicted_end_offset.max(meta.end_offset);
        hist.has_evicted_history = true;
        hist.evicted_max_timestamp_ms = hist.evicted_max_timestamp_ms.max(meta.max_timestamp_ms);
        if let Some((_, existing)) = hist
            .latest_evicted_by_epoch
            .iter_mut()
            .find(|(ep, _)| *ep == epoch)
        {
            if meta.extent_id.0 >= existing.extent_id.0 {
                *existing = meta;
            }
        } else {
            hist.latest_evicted_by_epoch.push_back((epoch, meta));
            while hist.latest_evicted_by_epoch.len() > MAX_TRACKED_EVICTED_EPOCHS {
                hist.latest_evicted_by_epoch.pop_front();
            }
        }

        if hist.evicted_extents.insert(meta.extent_id, meta).is_none() {
            hist.evicted_extents_order.push_back(meta.extent_id);
            while hist.evicted_extents.len() > MAX_EVICTED_EXTENT_META {
                if let Some(oldest) = hist.evicted_extents_order.pop_front() {
                    hist.evicted_extents.remove(&oldest);
                } else {
                    break;
                }
            }
        }
    }
}
