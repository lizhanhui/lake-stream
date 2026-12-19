//! Per-extent LSN pin tracking for ring-buffer tail reclamation and backpressure.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::time::Duration;

use common::types::{Epoch, ExtentId, StreamId};
use quanta::Instant;

use crate::{BATCH_HEADER_SIZE, BLOCK_SIZE, CompletionSink, JournalRecord};

type Key = (StreamId, ExtentId);

#[derive(Debug)]
struct PendingMove {
    end: u64,
    new: u64,
    old: u64,
    key: Key,
}

// A whole batch's initializers must fit into one reserved cleaning block.
pub(crate) const MARKERS_PER_BLOCK: usize =
    (BLOCK_SIZE - BATCH_HEADER_SIZE) / JournalRecord::INIT_EXTENT_ENCODED_LEN;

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
    pins: HashMap<Key, PinEntry>,
    /// Ordered index `(first_lsn, stream_id, extent_id)` for O(1) minimum lookup
    /// and ordered proactive tail reclamation scans.
    by_first_lsn: BTreeSet<(u64, u32, u32)>,
    /// Only initializers without subsequent append or seal records are movable.
    idle: HashMap<Key, JournalRecord>,
    moves: VecDeque<PendingMove>,
    initializations: VecDeque<(u64, StreamId, Epoch, ExtentId)>,
    /// Secondary index `stream_id -> list of extent_ids` for fast stream unpinning.
    by_stream: BTreeMap<u32, Vec<ExtentId>>,
}

impl ExtentPinTracker {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Record in physical serialization order, before any subsequent append.
    /// A duplicate init is a cleaner copy, never a new logical extent.
    pub(crate) fn record(&mut self, rec: &JournalRecord, first: u64, end: u64) {
        let key = rec.stream_extent();
        let init = matches!(rec, JournalRecord::InitExtent { .. });
        let new = init && !self.pins.contains_key(&key);
        self.pin(key.0, key.1, first, end);
        if init {
            if new {
                self.idle.insert(key, rec.clone());
                self.observe();
            } else if self.idle.get(&key) == Some(rec) {
                self.moves.push_back(PendingMove {
                    end,
                    new: first,
                    old: self.pins[&key].first_lsn,
                    key,
                });
            }
        } else if self.idle.remove(&key).is_some() {
            self.observe();
        }
    }

    pub(crate) fn track_submission(&mut self, rec: &JournalRecord, first: u64, copy: bool) {
        // The durable frontier only advances by complete batches. Crossing
        // the first block therefore covers the entire record, even for a
        // multi-block group whose final size isn't known at packing time.
        let end = first + BLOCK_SIZE as u64;
        if !copy
            && let JournalRecord::InitExtent {
                stream_id,
                epoch,
                extent_id,
                ..
            } = rec
        {
            self.initializations
                .push_back((end, *stream_id, *epoch, *extent_id));
        }
        self.record(rec, first, end);
    }

    pub(crate) fn complete(&mut self, durable: u64, sink: &impl CompletionSink) -> bool {
        while self.initializations.front().is_some_and(|n| n.0 <= durable) {
            let (_, sid, epoch, eid) = self.initializations.pop_front().unwrap();
            sink.on_init_durable(sid, epoch, eid);
        }
        self.commit_copies(durable)
    }

    fn observe(&self) {
        common::fault_point!(observe "journal.data_pins", (self.pins.len() - self.idle.len()) as u64);
    }

    /// Pack whole adjacent idle batches into one reserved block. Moving a
    /// partial batch cannot free space. Never skip over a data-bearing pin or
    /// leave a selected copy queued across another command-processing pass.
    pub(crate) fn prepare_copy(
        &self,
        queue: &mut VecDeque<(JournalRecord, u64)>,
        horizon: u64,
        durable: u64,
    ) -> bool {
        if !self.moves.is_empty() || self.idle.is_empty() {
            return false;
        }
        let mut markers = Vec::new();
        let mut batch_start = 0;
        let mut last = None;
        for &(lsn, sid, eid) in &self.by_first_lsn {
            if last != Some(lsn) {
                if lsn >= horizon || markers.len() == MARKERS_PER_BLOCK {
                    break;
                }
                batch_start = markers.len();
                last = Some(lsn);
            }
            let key = (StreamId(sid), ExtentId(eid));
            if let Some(marker) = self.idle.get(&key)
                && self.pins[&key].last_lsn <= durable
                && markers.len() < MARKERS_PER_BLOCK
            {
                markers.push(marker);
            } else {
                markers.truncate(batch_start);
                break;
            }
        }
        if markers.is_empty() {
            return false;
        }
        for marker in markers {
            queue.push_front((marker.clone(), 0));
        }
        true
    }

    /// The old pin protects the copy through every out-of-order completion.
    /// A later append may already have made it non-idle; it follows the copy.
    pub(crate) fn commit_copies(&mut self, durable: u64) -> bool {
        let mut moved = false;
        while self.moves.front().is_some_and(|m| m.end <= durable) {
            let PendingMove { new, old, key, .. } = self.moves.pop_front().unwrap();
            if let Some(pin) = self.pins.get_mut(&key)
                && pin.first_lsn == old
            {
                let (sid, eid) = key;
                self.by_first_lsn.remove(&(old, sid.0, eid.0));
                self.by_first_lsn.insert((new, sid.0, eid.0));
                pin.first_lsn = new;
                pin.last_reclaim_notified = None;
                moved = true;
            }
        }
        moved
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
                self.observe();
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
        self.idle.remove(&(stream_id, extent_id));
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
        self.observe();
        common::fault_point!(observe "journal.pins", self.pins.len() as u64);
        self.reclaimable_tail_lsn(durable_lsn)
    }

    /// Unpin all extents belonging to `stream_id` (e.g., on `DeleteStream` or
    /// epoch truncation) and return the new safe `tail_lsn`.
    pub(crate) fn unpin_stream(&mut self, stream_id: StreamId, durable_lsn: u64) -> u64 {
        if let Some(extents) = self.by_stream.remove(&stream_id.0) {
            for eid in extents {
                self.idle.remove(&(stream_id, eid));
                if let Some(entry) = self.pins.remove(&(stream_id, eid)) {
                    self.by_first_lsn
                        .remove(&(entry.first_lsn, stream_id.0, eid.0));
                }
            }
        }
        self.observe();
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
            if self.idle.contains_key(&key) {
                continue;
            }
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
