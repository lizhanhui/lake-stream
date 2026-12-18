//! Per-extent LSN pin tracking for ring-buffer tail reclamation and backpressure.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use common::types::{ExtentId, StreamId};
use quanta::Instant;

#[derive(Debug, Clone, Copy)]
struct PinEntry {
    first_lsn: u64,
    last_lsn: u64,
    last_reclaim_notified: Option<Instant>,
}

/// Tracks the earliest pinned LSN across all unflushed `JournalS3` extents.
///
/// The ring-buffer `tail_lsn` can safely advance to the minimum `first_lsn`
/// across all currently pinned extents (or to `durable_lsn` when no extents
/// are pinned).
#[derive(Debug, Default)]
pub(crate) struct ExtentPinTracker {
    /// `(stream_id, extent_id) -> PinEntry`
    pins: HashMap<(StreamId, ExtentId), PinEntry>,
    /// Ordered index `(first_lsn, stream_id, extent_id)` for O(1) minimum lookup
    /// and ordered proactive tail reclamation scans.
    by_first_lsn: BTreeSet<(u64, u32, u32)>,
    /// Secondary index `stream_id -> list of extent_ids` for fast stream unpinning.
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
            Some(entry) => {
                if batch_lsn < entry.first_lsn {
                    self.by_first_lsn
                        .remove(&(entry.first_lsn, stream_id.0, extent_id.0));
                    entry.first_lsn = batch_lsn;
                    self.by_first_lsn
                        .insert((batch_lsn, stream_id.0, extent_id.0));
                }
                if batch_end_lsn > entry.last_lsn {
                    entry.last_lsn = batch_end_lsn;
                }
            }
            None => {
                self.pins.insert(
                    key,
                    PinEntry {
                        first_lsn: batch_lsn,
                        last_lsn: batch_end_lsn,
                        last_reclaim_notified: None,
                    },
                );
                self.by_first_lsn
                    .insert((batch_lsn, stream_id.0, extent_id.0));
                self.by_stream
                    .entry(stream_id.0)
                    .or_default()
                    .push(extent_id);
                common::fault_point!(observe "journal.pins", self.pins.len() as u64);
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
        if let Some(entry) = self.pins.remove(&(stream_id, extent_id)) {
            self.by_first_lsn
                .remove(&(entry.first_lsn, stream_id.0, extent_id.0));
            if let Some(extents) = self.by_stream.get_mut(&stream_id.0) {
                extents.retain(|&eid| eid != extent_id);
                if extents.is_empty() {
                    self.by_stream.remove(&stream_id.0);
                }
            }
        }
        common::fault_point!(observe "journal.pins", self.pins.len() as u64);
        self.reclaimable_tail_lsn(durable_lsn)
    }

    /// Unpin all extents belonging to `stream_id` (e.g., on `DeleteStream` or
    /// epoch truncation) and return the new safe `tail_lsn`.
    pub(crate) fn unpin_stream(&mut self, stream_id: StreamId, durable_lsn: u64) -> u64 {
        if let Some(extents) = self.by_stream.remove(&stream_id.0) {
            for eid in extents {
                if let Some(entry) = self.pins.remove(&(stream_id, eid)) {
                    self.by_first_lsn
                        .remove(&(entry.first_lsn, stream_id.0, eid.0));
                }
            }
        }
        common::fault_point!(observe "journal.pins", self.pins.len() as u64);
        self.reclaimable_tail_lsn(durable_lsn)
    }

    /// Collect up to `max_items` oldest pinned `(StreamId, ExtentId)` entries
    /// whose `first_lsn < reclaim_before_lsn` and have not been signaled within `cooldown`.
    ///
    /// Marks each returned entry with `last_reclaim_notified = Some(now)` so a hot
    /// burst does not flood `CompletionSink::on_reclaim_needed` on every batch.
    pub(crate) fn collect_reclaim_candidates(
        &mut self,
        reclaim_before_lsn: u64,
        now: Instant,
        cooldown: Duration,
        max_items: usize,
    ) -> Vec<(StreamId, ExtentId)> {
        if max_items == 0 {
            return Vec::new();
        }
        let mut out = Vec::new();
        for &(first_lsn, sid_u32, eid_u32) in &self.by_first_lsn {
            if first_lsn >= reclaim_before_lsn || out.len() >= max_items {
                break;
            }
            let key = (StreamId(sid_u32), ExtentId(eid_u32));
            if let Some(entry) = self.pins.get_mut(&key) {
                if let Some(prev) = entry.last_reclaim_notified
                    && now.saturating_duration_since(prev) < cooldown
                {
                    continue;
                }
                entry.last_reclaim_notified = Some(now);
                out.push(key);
            }
        }
        out
    }

    /// Earliest LSN that must remain retained in the ring buffer.
    #[inline]
    pub(crate) fn reclaimable_tail_lsn(&self, durable_lsn: u64) -> u64 {
        self.by_first_lsn
            .first()
            .map_or(durable_lsn, |&(first_lsn, _, _)| first_lsn.min(durable_lsn))
    }
}
