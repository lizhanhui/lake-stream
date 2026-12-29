use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::Guard;
use bytes::Bytes;
use common::producer_state::ProducerRecordInput;
use common::types::{EntrySequence, Epoch, ExtentId, TimestampType};
use crossbeam_channel::{Receiver, Sender};

use super::pipeline::StreamWriterState;
use super::{Stream, StreamView};
use crate::ack_queue::AckQueue;
use crate::producer_state::ProducerBatchOverlay;
use crate::store::{StreamJob, StreamOps};

/// Single idempotent producer write recorded into `ProducerStateTable` or overlay.
#[derive(Clone, Copy)]
pub(crate) struct ProducerRecordWrite {
    pub(crate) seq: EntrySequence,
    pub(crate) base_offset: u64,
    pub(crate) offset_span: u32,
    pub(crate) timestamp_ms: u64,
    pub(crate) now_ms: u64,
    pub(crate) expiration_ms: u64,
}

/// Raw batch of idempotent producer writes committed to `ProducerStateTable`.
#[derive(Clone, Copy)]
pub(crate) struct ProducerBatchCommit<'a> {
    pub(crate) sequences: &'a [EntrySequence],
    pub(crate) base_offset: u64,
    pub(crate) raw_payload: &'a [u8],
    pub(crate) entry_count: u32,
    pub(crate) ts_type: TimestampType,
    pub(crate) log_append_ts: u64,
    pub(crate) now_ms: u64,
    pub(crate) expiration_ms: u64,
}

/// Recalibrate the TSC-backed wall clock against `SystemTime::now()` every 5 s
/// so NTP steps/slews and long-term TSC frequency drift never accumulate.
const WALL_CLOCK_RECALIBRATE_INTERVAL_NS: u64 = 5_000_000_000;

struct CalibratedWallClock {
    anchor_instant: quanta::Instant,
    anchor_unix_ns: u64,
    drift_ns: AtomicI64,
    next_recalibrate_ns: AtomicU64,
}

#[cold]
#[inline(never)]
#[optimize(size)]
fn recalibrate_wall_clock(clock: &CalibratedWallClock, raw_ns: u64, expected_next: u64) {
    let next = raw_ns.saturating_add(WALL_CLOCK_RECALIBRATE_INTERVAL_NS);
    if clock
        .next_recalibrate_ns
        .compare_exchange(expected_next, next, Ordering::Relaxed, Ordering::Relaxed)
        .is_ok()
    {
        let real_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let fresh_raw_ns = clock.anchor_unix_ns.saturating_add(
            quanta::Instant::now()
                .saturating_duration_since(clock.anchor_instant)
                .as_nanos() as u64,
        );
        let drift = (real_ns as i128 - fresh_raw_ns as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        clock.drift_ns.store(drift, Ordering::Relaxed);
    }
}

/// Process-wide `quanta` wall-clock anchor (hardware-counter Unix epoch ms without
/// syscalls on the hot path, periodically recalibrated against `SystemTime::now()`).
#[inline(always)]
fn fast_unix_now_ms() -> u64 {
    static CLOCK: OnceLock<CalibratedWallClock> = OnceLock::new();
    let clock = CLOCK.get_or_init(|| {
        // Ensure quanta's global clock is calibrated before pairing the two samples.
        let _ = quanta::Instant::now();
        let anchor_unix_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let anchor_instant = quanta::Instant::now();
        CalibratedWallClock {
            anchor_instant,
            anchor_unix_ns,
            drift_ns: AtomicI64::new(0),
            next_recalibrate_ns: AtomicU64::new(
                anchor_unix_ns.saturating_add(WALL_CLOCK_RECALIBRATE_INTERVAL_NS),
            ),
        }
    });
    let elapsed_ns = quanta::Instant::now()
        .saturating_duration_since(clock.anchor_instant)
        .as_nanos() as u64;
    let raw_ns = clock.anchor_unix_ns.saturating_add(elapsed_ns);
    let next_recal = clock.next_recalibrate_ns.load(Ordering::Relaxed);
    if raw_ns >= next_recal {
        recalibrate_wall_clock(clock, raw_ns, next_recal);
    }
    let drift = clock.drift_ns.load(Ordering::Relaxed);
    raw_ns.saturating_add_signed(drift) / 1_000_000
}

impl Stream {
    /// Current epoch of this stream (lock-free atomic load).
    #[inline(always)]
    pub fn epoch(&self) -> Epoch {
        Epoch(self.epoch.load(Ordering::Acquire))
    }

    /// Borrow the unified immutable [`StreamView`] snapshot with zero locks and
    /// zero atomic RMWs.
    #[inline(always)]
    pub(crate) fn view(&self) -> Guard<Arc<StreamView>> {
        self.view.load()
    }

    /// Clone an owned `Arc<StreamView>` snapshot (for crossing `.await` or
    /// returning from `snapshot_for_read`).
    #[inline(always)]
    pub(crate) fn view_full(&self) -> Arc<StreamView> {
        self.view.load_full()
    }

    /// Update the epoch (standalone wrapper for tests).
    pub fn set_epoch(&self, epoch: Epoch) {
        self.with_standalone_state(|state| {
            state.epoch = epoch;
            self.publish_view(state);
        });
    }

    /// Lock-free read of `max_extent_capacity` for hot-path payload bounds validation.
    #[inline(always)]
    pub fn max_extent_capacity(&self) -> u32 {
        self.max_extent_capacity.load(Ordering::Acquire)
    }

    /// Allocate the next monotonic server `LogAppendTime` (Unix epoch ms).
    #[inline]
    pub fn next_timestamp_ms(&self) -> u64 {
        let now_ms = fast_unix_now_ms();
        let prev = self.last_timestamp_ms.load(Ordering::Acquire);
        if now_ms > prev {
            let old = self.last_timestamp_ms.fetch_max(now_ms, Ordering::AcqRel);
            now_ms.max(old)
        } else {
            prev
        }
    }

    /// Monotonically raise the stream's `last_timestamp_ms` floor (safe from any thread).
    #[inline]
    pub fn raise_timestamp_floor(&self, floor_ms: u64) {
        if floor_ms > self.last_timestamp_ms.load(Ordering::Relaxed) {
            self.last_timestamp_ms.fetch_max(floor_ms, Ordering::AcqRel);
        }
    }

    /// Current monotonic timestamp watermark on this stream.
    #[inline]
    pub fn last_timestamp_ms(&self) -> u64 {
        self.last_timestamp_ms.load(Ordering::Acquire)
    }

    /// Return the per-stream timestamp assignment policy (`LogAppendTime` or `CreateTime`).
    #[inline]
    pub fn timestamp_type(&self) -> TimestampType {
        TimestampType::from_u8(self.timestamp_type.load(Ordering::Acquire))
            .unwrap_or(TimestampType::LogAppendTime)
    }

    /// Set the per-stream timestamp assignment policy under single-writer state.
    pub(crate) fn set_timestamp_type_with_state(
        &self,
        state: &mut StreamWriterState,
        timestamp_type: TimestampType,
    ) {
        if state.timestamp_type != timestamp_type {
            state.timestamp_type = timestamp_type;
            self.publish_view(state);
        }
    }

    /// Set the per-stream timestamp assignment policy (standalone wrapper).
    #[inline]
    pub fn set_timestamp_type(&self, timestamp_type: TimestampType) {
        self.with_standalone_state(|state| {
            self.set_timestamp_type_with_state(state, timestamp_type);
        });
    }

    /// Apply SM-authoritative epoch metadata (`timestamp_floor_ms`, `trim_offset`)
    /// under single-writer state.
    pub(crate) fn apply_epoch_metadata_with_state(
        &self,
        state: &mut StreamWriterState,
        timestamp_floor_ms: u64,
        trim_offset: u64,
    ) {
        self.raise_timestamp_floor(timestamp_floor_ms);
        let hist = Arc::make_mut(&mut state.evicted);
        hist.evicted_max_timestamp_ms = hist.evicted_max_timestamp_ms.max(timestamp_floor_ms);
        state.trim_offset = state.trim_offset.max(trim_offset);
        self.publish_view(state);
    }

    /// Apply SM-authoritative epoch metadata (standalone wrapper).
    pub fn apply_epoch_metadata(&self, timestamp_floor_ms: u64, trim_offset: u64) {
        self.with_standalone_state(|state| {
            self.apply_epoch_metadata_with_state(state, timestamp_floor_ms, trim_offset);
        });
    }

    /// Return the current SM-propagated `trim_offset` floor for this stream (lock-free).
    #[inline]
    pub fn trim_offset(&self) -> u64 {
        self.view.load().trim_offset
    }

    // ── Single-writer ProducerStateTable methods (zero Mutex) ──────────

    #[inline]
    pub(crate) fn check_producer_sequence_with_state(
        &self,
        state: &mut StreamWriterState,
        seq: common::types::EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> crate::producer_state::SequenceCheck {
        if !seq.is_enabled() {
            return crate::producer_state::SequenceCheck::NonIdempotent;
        }
        state
            .producer_state
            .check_entry(seq, offset_span, now_ms, expiration_ms)
    }

    #[inline]
    pub(crate) fn check_producer_sequence_with_overlay(
        &self,
        state: &StreamWriterState,
        overlay: &crate::producer_state::ProducerBatchOverlay,
        seq: common::types::EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> crate::producer_state::SequenceCheck {
        overlay.check_entry(
            &state.producer_state,
            seq,
            offset_span,
            now_ms,
            expiration_ms,
        )
    }

    #[inline]
    pub(crate) fn record_producer_speculative_with_overlay(
        &self,
        state: &StreamWriterState,
        overlay: &mut ProducerBatchOverlay,
        write: ProducerRecordWrite,
    ) {
        overlay.record_speculative(
            &state.producer_state,
            ProducerRecordInput {
                seq: write.seq,
                base_offset: write.base_offset,
                offset_span: write.offset_span,
                timestamp_ms: write.timestamp_ms,
                now_ms: write.now_ms,
                expiration_ms: write.expiration_ms,
            },
        );
    }

    #[inline]
    pub(crate) fn plan_producer_batch_with_state(
        &self,
        state: &mut StreamWriterState,
        items: &[(u32, common::types::EntrySequence)],
        now_ms: u64,
        expiration_ms: u64,
    ) -> Result<crate::producer_state::BatchSequencePlan, (common::types::ErrorCode, String)> {
        if items.is_empty() || items.iter().all(|(_, s)| !s.is_enabled()) {
            return Ok(crate::producer_state::BatchSequencePlan::AllNew);
        }
        state
            .producer_state
            .plan_batch(items, now_ms, expiration_ms)
    }

    #[inline]
    pub(crate) fn record_producer_committed_with_state(
        &self,
        state: &mut StreamWriterState,
        write: ProducerRecordWrite,
    ) {
        if !write.seq.is_enabled() {
            return;
        }
        if !self.has_producers.load(Ordering::Relaxed) {
            self.has_producers.store(true, Ordering::Release);
        }
        state.producer_state.record_committed(
            write.seq,
            write.base_offset,
            write.offset_span,
            write.timestamp_ms,
            write.now_ms,
            write.expiration_ms,
        );
    }

    pub(crate) fn record_producer_batch_committed_with_state(
        &self,
        state: &mut StreamWriterState,
        commit: ProducerBatchCommit<'_>,
    ) {
        let ProducerBatchCommit {
            sequences,
            base_offset,
            raw_payload,
            entry_count,
            ts_type,
            log_append_ts,
            now_ms,
            expiration_ms,
        } = commit;
        if sequences.is_empty()
            || sequences.len() != entry_count as usize
            || sequences.iter().all(|s| !s.is_enabled())
        {
            return;
        }
        if !self.has_producers.load(Ordering::Relaxed) {
            self.has_producers.store(true, Ordering::Release);
        }
        let mut pos = 0usize;
        let mut cur_offset = base_offset;
        for &seq in sequences {
            if pos + crate::extent::ENTRY_HEADER_SIZE > raw_payload.len() {
                break;
            }
            let (len, entry_ts, span) = crate::extent::decode_entry_header(&raw_payload[pos..]);
            pos += crate::extent::ENTRY_HEADER_SIZE;
            if pos + len > raw_payload.len() {
                break;
            }
            pos += len;
            let effective_ts = match ts_type {
                TimestampType::LogAppendTime => log_append_ts,
                TimestampType::CreateTime => entry_ts,
            };
            if seq.is_enabled() {
                state.producer_state.record_committed(
                    seq,
                    cur_offset,
                    span,
                    effective_ts,
                    now_ms,
                    expiration_ms,
                );
            }
            cur_offset = cur_offset.saturating_add(span as u64);
        }
    }

    pub(crate) fn truncate_producer_state_with_state(
        &self,
        state: &mut StreamWriterState,
        committed_end_offset: u64,
    ) {
        state
            .producer_state
            .truncate_from_offset(committed_end_offset);
    }

    pub(crate) fn set_producer_state_table_with_state(
        &self,
        state: &mut StreamWriterState,
        table: crate::producer_state::ProducerStateTable,
    ) {
        self.has_producers
            .store(!table.is_empty(), Ordering::Release);
        state.producer_state = table;
    }

    pub(crate) fn encode_producer_state_snapshot_with_state(
        &self,
        state: &mut StreamWriterState,
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        if !self.has_producers.load(Ordering::Acquire) {
            return None;
        }
        state
            .producer_state
            .encode_snapshot(max_end_offset, now_ms, expiration_ms)
    }

    /// Capture and cache `ProducerStateTable` snapshot on a sealed extent while
    /// holding exclusive single-writer ownership. Returns `None` in ~1 ns when
    /// no idempotent producers exist on this stream.
    pub(crate) fn cache_sealed_producer_state_with_state(
        &self,
        state: &mut StreamWriterState,
        extent_id: ExtentId,
        end_offset: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        let ps = self.encode_producer_state_snapshot_with_state(
            state,
            Some(end_offset),
            now_ms,
            expiration_ms,
        );
        if let Some(ext) = state.find_extent(extent_id) {
            ext.set_sealed_producer_state(end_offset, ps.clone());
        }
        ps
    }

    /// Return the cached sealed producer state for `extent_id` at `end_offset`
    /// with zero locking (returns `Some(None)` if no producers exist on this stream).
    pub(crate) fn cached_sealed_producer_state(
        &self,
        extent_id: ExtentId,
        end_offset: u64,
    ) -> Option<Option<Bytes>> {
        if !self.has_producers.load(Ordering::Acquire) {
            return Some(None);
        }
        let view = self.view.load();
        view.find_extent(extent_id)
            .and_then(|ext| ext.sealed_producer_state_at(end_offset))
    }

    // ── Standalone wrappers (unit tests) ───────────────────────────────

    pub fn check_producer_sequence(
        &self,
        seq: common::types::EntrySequence,
        offset_span: u32,
        now_ms: u64,
        expiration_ms: u64,
    ) -> crate::producer_state::SequenceCheck {
        self.with_standalone_state(|state| {
            self.check_producer_sequence_with_state(state, seq, offset_span, now_ms, expiration_ms)
        })
    }

    pub fn record_producer_committed(
        &self,
        seq: common::types::EntrySequence,
        base_offset: u64,
        offset_span: u32,
        timestamp_ms: u64,
        now_ms: u64,
        expiration_ms: u64,
    ) {
        self.with_standalone_state(|state| {
            self.record_producer_committed_with_state(
                state,
                ProducerRecordWrite {
                    seq,
                    base_offset,
                    offset_span,
                    timestamp_ms,
                    now_ms,
                    expiration_ms,
                },
            );
        });
    }

    pub fn load_producer_state_snapshot(&self, blob: Option<&[u8]>) -> Result<(), String> {
        let Some(bytes) = blob.filter(|b| !b.is_empty()) else {
            return Ok(());
        };
        let table = crate::producer_state::ProducerStateTable::decode_snapshot(bytes)?;
        self.with_standalone_state(|state| self.set_producer_state_table_with_state(state, table));
        Ok(())
    }

    pub fn encode_producer_state_snapshot(
        &self,
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
    ) -> Option<Bytes> {
        self.with_standalone_state(|state| {
            self.encode_producer_state_snapshot_with_state(
                state,
                max_end_offset,
                now_ms,
                expiration_ms,
            )
        })
    }

    /// Return the stream-level in_flight counter (for pipelined group commit).
    pub(crate) fn in_flight(&self) -> &AtomicU64 {
        &self.writer_cell.in_flight
    }

    /// Return a reference to the high-priority admin sender channel.
    pub(crate) fn admin_tx(&self) -> &Sender<StreamOps> {
        &self.admin_tx
    }

    /// Return a reference to the high-priority admin receiver channel.
    pub(crate) fn admin_rx(&self) -> &Receiver<StreamOps> {
        &self.admin_rx
    }

    /// Return a reference to the FIFO data job sender channel.
    pub(crate) fn job_tx(&self) -> &Sender<StreamJob> {
        &self.job_tx
    }

    /// Return a reference to the FIFO data job receiver channel.
    pub(crate) fn job_rx(&self) -> &Receiver<StreamJob> {
        &self.job_rx
    }

    /// Get the AckQueue for this stream (Primary only). Returns `None` on Secondaries.
    pub(crate) fn ack_queue(&self) -> Option<&AckQueue> {
        self.ack_queue.get()
    }

    /// Initialize the AckQueue for this stream (Primary only, idempotent).
    pub(crate) fn init_ack_queue(
        &self,
        epoch: Epoch,
        required_acks: u32,
        timeout: Duration,
    ) -> &AckQueue {
        let queue = self
            .ack_queue
            .get_or_init(|| AckQueue::with_timeout(required_acks, timeout));
        if let Some(stats) = self.latency_stats.get() {
            queue.attach_latency_stats(Arc::clone(stats));
        }
        queue.activate_with_journal(epoch, required_acks, self.storage_class().uses_journal());
        queue
    }

    pub(crate) fn deactivate_ack_queue(&self) {
        if let Some(queue) = self.ack_queue.get() {
            queue.deactivate();
        }
    }

    /// Drain all live extents and pooled standby arenas for a deleted stream under
    /// exclusive single-writer ownership so [`ArenaBudget`] reservations are
    /// reclaimed immediately upon drop.
    pub(crate) fn take_all_extents_with_state(
        &self,
        state: &mut StreamWriterState,
    ) -> (
        Vec<crate::extent::Extent>,
        Vec<crate::extent::ExtentWriter>,
        std::collections::VecDeque<crate::extent::ExtentWriter>,
    ) {
        state.enable_extent_pool = false;
        state.downstream_txs.clear();
        state.deferred_successor = None;
        state.rollover_floor = 0;
        state.memory_window = None;
        let extents: Vec<crate::extent::Extent> = state.extents.drain(..).collect();
        let writers = std::mem::take(&mut state.writers);
        let mut pool = std::mem::take(&mut state.extent_pool);
        self.standby.drain(|spare| pool.push_back(spare));
        self.sync_pool_stats(state);
        self.publish_view(state);
        (extents, writers, pool)
    }

    // ── Test helpers ───────────────────────────────────────────────────

    #[cfg(test)]
    pub(crate) fn set_downstream_txs(&self, txs: Vec<crate::downstream::DownstreamSender>) {
        self.with_standalone_state(|state| {
            state.downstream_txs = smallvec::SmallVec::from_vec(txs);
            self.publish_view(state);
        });
    }

    #[cfg(test)]
    pub fn set_active_extent_created_at(&self, time: Option<std::time::Instant>) {
        self.with_standalone_state(|state| {
            state.active_extent_created_at = time;
            self.publish_view(state);
        });
    }

    #[cfg(test)]
    pub(crate) fn push_test_pool_writer(&self, writer: crate::extent::ExtentWriter) {
        self.with_standalone_state(|state| {
            state.extent_pool.push_back(writer);
            self.sync_pool_stats(state);
        });
    }

    #[cfg(test)]
    pub(crate) fn pool_len_for_test(&self) -> usize {
        self.with_standalone_state(|state| {
            let stale = self.drain_standby_into_pool(state);
            super::drop_extents_off_hot_path(stale);
            state.extent_pool.len()
        })
    }

    #[cfg(test)]
    pub(crate) fn pool_snapshot_for_test(&self) -> Vec<(u32, usize)> {
        self.with_standalone_state(|state| {
            let stale = self.drain_standby_into_pool(state);
            super::drop_extents_off_hot_path(stale);
            state
                .extent_pool
                .iter()
                .map(|w| (w.capacity(), w.committed_data().as_ptr() as usize))
                .collect()
        })
    }
}
