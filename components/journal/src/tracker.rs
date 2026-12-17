//! Per-extent LSN pin tracking for ring-buffer tail reclamation and backpressure.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use common::types::{ExtentId, StreamId};

/// Tracks the earliest pinned LSN across all unflushed `JournalS3` extents.
///
/// The ring-buffer `tail_lsn` can safely advance to the minimum `first_lsn`
/// across all currently pinned extents (or to `durable_lsn` when no extents
/// are pinned).
#[derive(Debug, Default)]
pub(crate) struct ExtentPinTracker {
    /// `(stream_id, extent_id) -> (first_lsn, last_lsn)`
    pins: HashMap<(StreamId, ExtentId), (u64, u64)>,
    /// Ordered index `(first_lsn, stream_id, extent_id)` for O(1) minimum lookup.
    by_first_lsn: BTreeSet<(u64, u32, u32)>,
    /// Secondary index `stream_id -> set of extent_ids` for fast stream unpinning.
    by_stream: BTreeMap<u32, Vec<ExtentId>>,
}

impl ExtentPinTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Pin `(stream_id, extent_id)` as covering `[batch_lsn, batch_end_lsn)`.
    pub(crate) fn pin(
        &mut self,
        stream_id: StreamId,
        extent_id: ExtentId,
        batch_lsn: u64,
        batch_end_lsn: u64,
    ) {
        let key = (stream_id, extent_id);
        match self.pins.get_mut(&key) {
            Some((first, last)) => {
                if batch_lsn < *first {
                    self.by_first_lsn
                        .remove(&(*first, stream_id.0, extent_id.0));
                    *first = batch_lsn;
                    self.by_first_lsn
                        .insert((batch_lsn, stream_id.0, extent_id.0));
                }
                if batch_end_lsn > *last {
                    *last = batch_end_lsn;
                }
            }
            None => {
                self.pins.insert(key, (batch_lsn, batch_end_lsn));
                self.by_first_lsn
                    .insert((batch_lsn, stream_id.0, extent_id.0));
                self.by_stream
                    .entry(stream_id.0)
                    .or_default()
                    .push(extent_id);
            }
        }
    }

    /// Unpin a flushed or obsolete `(stream_id, extent_id)` and return the new
    /// safe `tail_lsn` (`min_pinned_lsn`, or `durable_lsn` if nothing remains pinned).
    pub(crate) fn unpin_extent(
        &mut self,
        stream_id: StreamId,
        extent_id: ExtentId,
        durable_lsn: u64,
    ) -> u64 {
        if let Some((first, _)) = self.pins.remove(&(stream_id, extent_id)) {
            self.by_first_lsn.remove(&(first, stream_id.0, extent_id.0));
            if let Some(extents) = self.by_stream.get_mut(&stream_id.0) {
                extents.retain(|&eid| eid != extent_id);
                if extents.is_empty() {
                    self.by_stream.remove(&stream_id.0);
                }
            }
        }
        self.reclaimable_tail_lsn(durable_lsn)
    }

    /// Unpin all extents belonging to `stream_id` (e.g., on `DeleteStream` or
    /// epoch truncation) and return the new safe `tail_lsn`.
    pub(crate) fn unpin_stream(&mut self, stream_id: StreamId, durable_lsn: u64) -> u64 {
        if let Some(extents) = self.by_stream.remove(&stream_id.0) {
            for eid in extents {
                if let Some((first, _)) = self.pins.remove(&(stream_id, eid)) {
                    self.by_first_lsn.remove(&(first, stream_id.0, eid.0));
                }
            }
        }
        self.reclaimable_tail_lsn(durable_lsn)
    }

    /// Earliest LSN that must remain retained in the ring buffer.
    #[inline]
    pub(crate) fn reclaimable_tail_lsn(&self, durable_lsn: u64) -> u64 {
        self.by_first_lsn
            .first()
            .map_or(durable_lsn, |&(first_lsn, _, _)| first_lsn.min(durable_lsn))
    }
}
