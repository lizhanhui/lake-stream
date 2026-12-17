//! Per-stream lock-free ACK queue for quorum-based broadcast replication.
//!
//! Architecture:
//! - **Producer** ([`AckQueue::enqueue`]): lock-free unbounded crossbeam channel.
//! - **Wait-free readers** ([`AckQueue::committed_end_offset`], [`AckQueue::quorum_offset`]):
//!   read published `AtomicU64` quorum state with zero locks and zero atomic RMWs.
//! - **Flat-combining consumer** (`drainer_in_flight: AtomicU64` + `UnsafeCell<AckQueueConsumer>`):
//!   - Uncontended watermark updates execute inline on the caller's stack with zero
//!     heap allocation and zero channel hop.
//!   - Contended `RF >= 3` watermark readers hand off via `ctrl_tx` to the active
//!     watermark drainer without blocking.
//!   - `try_drain_quorum` and `sweep_expired_nonblocking` (100ms `ack_sweeper`) are
//!     strictly non-blocking and return immediately if another drainer is active,
//!     eliminating `parking_lot::RawMutex::lock_slow` contention completely.

mod consumer;
#[cfg(test)]
mod tests;

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::fmt::{Debug, Formatter, Result};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use common::config::{DEFAULT_REPLICATION_TIMEOUT_MS, MAX_REPLICATION_FACTOR};
use common::types::{Epoch, ErrorCode, ExtentId, StreamId, TimestampType};
use crossbeam_channel::Sender as CrossbeamSender;
use quanta::Instant;
use rpc::frame::Frame;
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

use crate::metrics::EnLatencyStats;
use consumer::AckQueueConsumer;

/// Default replication timeout used when no config is provided (e.g., in tests).
pub(crate) const DEFAULT_REPLICATION_TIMEOUT: Duration =
    Duration::from_millis(DEFAULT_REPLICATION_TIMEOUT_MS);

/// Maximum number of secondaries (MAX_REPLICATION_FACTOR - 1, excluding the Primary).
pub(super) const MAX_SECONDARIES: usize = MAX_REPLICATION_FACTOR - 1;

/// Sentinel value indicating "no offset reported" / "no quorum yet" / "inactive epoch".
pub(super) const NONE_U64: u64 = u64::MAX;

/// A pending client ACK waiting for quorum replication.
#[derive(Debug)]
pub struct PendingAck {
    /// The original request_id from the client's Append / AppendBatch frame.
    pub request_id: u32,
    /// The stream the append was written to.
    pub stream_id: StreamId,
    /// Channel back to the client connection's write task.
    pub response_tx: Sender<Frame>,
    /// The highest logical offset assigned to this append (`base_offset + offset_span - 1`).
    pub assigned_offset: u64,
    /// Optional explicit `base_offset` override (used when an idempotent batch had already-committed
    /// duplicate prefix entries whose original `base_offset` precedes the newly appended suffix).
    pub override_base_offset: Option<u64>,
    /// `0` for single-entry `AppendAck`; `>= 1` for `AppendBatchAck`.
    pub entry_count: u32,
    /// Total logical offset span covered by this append (`>= 1`).
    pub offset_span: u32,
    /// Entry/batch timestamp (Unix ms).
    pub timestamp_ms: u64,
    /// Stream timestamp policy (echoed in `AppendBatchAck` so coalesced clients
    /// preserve verbatim `CreateTime` values including `0`).
    pub timestamp_type: TimestampType,
    /// Stream `trim_offset` echoed inline in `AppendAck` / `AppendBatchAck`.
    pub trim_offset: u64,
    /// The extent the record landed on (for diagnostics in AppendAck).
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    /// When this PendingAck was created (local commit time), for timeout expiry & quorum latency.
    pub created_at: Instant,
    /// When the append frame arrived at the ExtentNode handler (if latency stats enabled).
    pub received_at: Option<Instant>,
}

/// Cold-path seal barrier registered when the Primary autonomously seals an
/// extent under RF >= 2. Held in `AckQueueConsumer` until write quorum covers
/// `[start_offset, end_offset)` before emitting `UpdateExtentSealed` and
/// allowing S3 flush.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSealBarrier {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub sealed_extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub new_extent_id: Option<ExtentId>,
    pub new_extent_capacity: u32,
}

/// Control/piggybacked work items processed by the active flat-combining drainer.
pub(super) enum AckCtrl {
    Watermark {
        epoch: Epoch,
        extent_id: ExtentId,
        secondary_index: u8,
        offset: u64,
    },
    JournalDurable {
        epoch: Epoch,
        extent_id: ExtentId,
        offset: u64,
    },
    DrainOnly,
}

/// Per-stream lock-free ACK queue on the Primary with cumulative quorum tracking.
pub struct AckQueue {
    /// Lock-free producer channel. Append leaders push PendingAcks here.
    tx: CrossbeamSender<PendingAck>,

    /// Lock-free piggyback channel for contended watermark/drain handoffs.
    ctrl_tx: CrossbeamSender<AckCtrl>,

    /// Epoch for which this queue is active; `u64::MAX` means inactive.
    active_epoch: AtomicU64,

    /// Published inclusive quorum offset (`u64::MAX` = no quorum yet).
    /// Read wait-free by `committed_end_offset` and `quorum_offset`.
    quorum_offset_atomic: AtomicU64,

    /// Published `required_acks` for wait-free checks.
    required_acks_atomic: AtomicU32,

    /// Whether this queue gates ACKs on Primary local-journal durability (`JournalS3`).
    requires_journal_atomic: AtomicBool,

    /// Published Primary local-journal durable offset (`u64::MAX` = not yet reported).
    journal_offset_atomic: AtomicU64,

    /// Per-secondary published acknowledged offsets (`u64::MAX` = never reported).
    acked_atomic: [AtomicU64; MAX_SECONDARIES],

    /// Number of queued `PendingSealBarrier`s (0 on the hot path 99.999% of the time).
    pending_seals_count: AtomicUsize,

    /// Flat-combining drainer counter (`0` = idle, `> 0` = active drainer + queued work).
    drainer_in_flight: AtomicU64,

    /// `true` while the active drainer is an `update_watermark` caller that will
    /// return any satisfied `PendingSealBarrier`s to its caller.
    active_drainer_is_watermark: AtomicBool,

    /// Exclusive consumer state, accessed ONLY by the holder of `drainer_in_flight`.
    consumer: UnsafeCell<AckQueueConsumer>,

    /// Node-level per-core latency stats, bound when the owning stream initializes the queue.
    latency_stats: OnceLock<Arc<EnLatencyStats>>,

    #[cfg(debug_assertions)]
    consumer_borrowed: AtomicBool,
}

// SAFETY: `consumer` is accessed exclusively by the single thread that transitions
// `drainer_in_flight` from `0 -> >0` (with Acquire/Release ordering). All other fields
// are atomic or `Send + Sync` crossbeam channels.
unsafe impl Send for AckQueue {}
unsafe impl Sync for AckQueue {}

struct DrainerGuard<'a> {
    queue: &'a AckQueue,
    claimed: u64,
    is_watermark: bool,
}

impl<'a> DrainerGuard<'a> {
    #[inline]
    fn consumer_mut(&mut self) -> &mut AckQueueConsumer {
        // SAFETY: `DrainerGuard` is only constructed when `drainer_in_flight`
        // transitioned `0 -> claimed`, guaranteeing exclusive access.
        unsafe { &mut *self.queue.consumer.get() }
    }

    /// Release exclusive ownership of the consumer. If additional piggybacked work
    /// arrived while we held the drainer, returns `Some(more)` and stays active;
    /// otherwise releases to `0` and returns `None`.
    #[inline]
    fn try_release_or_continue(&mut self) -> Option<u64> {
        if self.is_watermark {
            self.queue
                .active_drainer_is_watermark
                .store(false, Ordering::Release);
        }
        // Clear the debug borrow flag BEFORE publishing `in_flight == 0`.
        // Doing it after `fetch_sub` lets another worker CAS `0 -> 1` while the
        // flag is still set and panic with "AckQueue consumer double-borrowed".
        // `in_flight` stays above 0 until the `fetch_sub` below, so no other
        // drainer can enter during this window. If piggybacked work remains,
        // the counter never hits 0 and the flag is restored before return.
        #[cfg(debug_assertions)]
        self.queue.consumer_borrowed.store(false, Ordering::Release);
        let prev = self
            .queue
            .drainer_in_flight
            .fetch_sub(self.claimed, Ordering::AcqRel);
        let remaining = prev - self.claimed;
        if remaining == 0 {
            self.claimed = 0;
            None
        } else {
            self.claimed = remaining;
            #[cfg(debug_assertions)]
            {
                let already = self.queue.consumer_borrowed.swap(true, Ordering::AcqRel);
                debug_assert!(!already, "AckQueue consumer double-borrowed");
            }
            if self.is_watermark {
                self.queue
                    .active_drainer_is_watermark
                    .store(true, Ordering::Release);
            }
            Some(remaining)
        }
    }
}

impl Drop for DrainerGuard<'_> {
    fn drop(&mut self) {
        if self.claimed > 0 {
            // Unwind safety: release our claimed count.
            if self.is_watermark {
                self.queue
                    .active_drainer_is_watermark
                    .store(false, Ordering::Release);
            }
            #[cfg(debug_assertions)]
            self.queue.consumer_borrowed.store(false, Ordering::Release);
            self.queue
                .drainer_in_flight
                .fetch_sub(self.claimed, Ordering::AcqRel);
        }
    }
}

impl AckQueue {
    /// Bind node-level per-core latency stats. Later calls are ignored.
    pub fn attach_latency_stats(&self, stats: Arc<EnLatencyStats>) {
        let _ = self.latency_stats.set(stats);
    }

    #[inline]
    fn latency_stats(&self) -> Option<&EnLatencyStats> {
        self.latency_stats.get().map(Arc::as_ref)
    }

    pub fn new(required_secondary_acks: u32) -> Self {
        Self::with_timeout(required_secondary_acks, DEFAULT_REPLICATION_TIMEOUT)
    }

    pub fn with_timeout(required_secondary_acks: u32, replication_timeout: Duration) -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        let (ctrl_tx, ctrl_rx) = crossbeam_channel::unbounded();
        Self {
            tx,
            ctrl_tx,
            active_epoch: AtomicU64::new(0),
            quorum_offset_atomic: AtomicU64::new(NONE_U64),
            required_acks_atomic: AtomicU32::new(required_secondary_acks),
            requires_journal_atomic: AtomicBool::new(false),
            journal_offset_atomic: AtomicU64::new(NONE_U64),
            acked_atomic: std::array::from_fn(|_| AtomicU64::new(NONE_U64)),
            pending_seals_count: AtomicUsize::new(0),
            drainer_in_flight: AtomicU64::new(0),
            active_drainer_is_watermark: AtomicBool::new(false),
            consumer: UnsafeCell::new(AckQueueConsumer {
                rx,
                ctrl_rx,
                pending: VecDeque::new(),
                pending_seals: VecDeque::new(),
                extents: [None; MAX_SECONDARIES],
                acked: [NONE_U64; MAX_SECONDARIES],
                stall_observed_at: [None; MAX_SECONDARIES],
                required_acks: required_secondary_acks,
                requires_journal: false,
                journal_extent: None,
                journal_offset: NONE_U64,
                replication_timeout,
            }),
            latency_stats: OnceLock::new(),
            #[cfg(debug_assertions)]
            consumer_borrowed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn try_acquire_drainer(&self, is_watermark: bool) -> Option<DrainerGuard<'_>> {
        if self
            .drainer_in_flight
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            #[cfg(debug_assertions)]
            assert!(
                !self.consumer_borrowed.swap(true, Ordering::AcqRel),
                "AckQueue consumer double-borrowed"
            );
            if is_watermark {
                self.active_drainer_is_watermark
                    .store(true, Ordering::Release);
            }
            Some(DrainerGuard {
                queue: self,
                claimed: 1,
                is_watermark,
            })
        } else {
            None
        }
    }

    /// Acquire exclusive consumer access for cold-path control ops (or contended
    /// watermark updates while a seal barrier is armed). Short sub-microsecond
    /// spin without OS mutex syscalls.
    #[inline]
    fn acquire_drainer_spin(&self, is_watermark: bool) -> DrainerGuard<'_> {
        let mut spins = 0u32;
        loop {
            if let Some(guard) = self.try_acquire_drainer(is_watermark) {
                return guard;
            }
            spins = spins.wrapping_add(1);
            if spins < 64 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
        }
    }

    /// Publish `consumer.acked` and `quorum_offset` into wait-free atomics.
    #[inline]
    fn publish_quorum_state(&self, consumer: &AckQueueConsumer) -> Option<u64> {
        let q = consumer.compute_quorum_offset();
        self.quorum_offset_atomic
            .store(q.unwrap_or(NONE_U64), Ordering::Release);
        q
    }

    /// Drain all queued `AckCtrl` items onto `consumer`, returning whether any
    /// watermark advanced.
    fn drain_ctrl_ops(&self, consumer: &mut AckQueueConsumer) -> bool {
        let mut wm_updated = false;
        while let Ok(op) = consumer.ctrl_rx.try_recv() {
            match op {
                AckCtrl::Watermark {
                    epoch,
                    extent_id,
                    secondary_index,
                    offset,
                } => {
                    if self.is_active_at(epoch)
                        && consumer.apply_watermark(secondary_index, extent_id, offset)
                    {
                        let idx = secondary_index as usize;
                        if idx < MAX_SECONDARIES {
                            self.acked_atomic[idx].store(consumer.acked[idx], Ordering::Release);
                        }
                        wm_updated = true;
                    }
                }
                AckCtrl::JournalDurable {
                    epoch,
                    extent_id,
                    offset,
                } => {
                    if self.is_active_at(epoch) && consumer.apply_journal_durable(extent_id, offset)
                    {
                        self.journal_offset_atomic
                            .store(consumer.journal_offset, Ordering::Release);
                        wm_updated = true;
                    }
                }
                AckCtrl::DrainOnly => {}
            }
        }
        if wm_updated {
            self.publish_quorum_state(consumer);
        }
        wm_updated
    }

    /// Finish a non-watermark drainer pass: process any piggybacked `AckCtrl`
    /// items that arrived while we held `drainer_in_flight` and release to `0`.
    fn release_non_watermark_drainer(&self, mut guard: DrainerGuard<'_>) {
        loop {
            if guard.try_release_or_continue().is_none() {
                break;
            }
            let consumer = guard.consumer_mut();
            self.drain_ctrl_ops(consumer);
            consumer.receive_pending();
            let q = consumer.compute_quorum_offset();
            self.quorum_offset_atomic
                .store(q.unwrap_or(NONE_U64), Ordering::Release);
            let _ = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
        }
    }

    /// Enqueue a PendingAck from the append leader — **lock-free**.
    pub fn enqueue(&self, ack: PendingAck) {
        if !self.is_active_at(ack.epoch) {
            let frame = Frame::append_ack_error(
                ack.request_id,
                ack.stream_id,
                ack.epoch,
                ack.extent_id,
                ErrorCode::NotPrimary,
                "Primary assignment changed",
            );
            let _ = ack.response_tx.try_send(frame);
            return;
        }
        let _ = self.tx.send(ack);
    }

    #[inline]
    pub fn is_active_at(&self, epoch: Epoch) -> bool {
        self.active_epoch.load(Ordering::Acquire) == epoch.0 as u64
    }

    /// Wait-free inclusive quorum offset (`None` if quorum has not yet reported).
    #[inline]
    pub fn quorum_offset(&self) -> Option<u64> {
        let q = self.quorum_offset_atomic.load(Ordering::Acquire);
        (q != NONE_U64).then_some(q)
    }

    /// Wait-free exclusive upper bound (`quorum_offset + 1`) confirmed by write
    /// quorum at `epoch`, or `None` if inactive or quorum has not yet reported.
    #[inline]
    pub fn committed_end_offset(&self, epoch: Epoch) -> Option<u64> {
        if !self.is_active_at(epoch) {
            return None;
        }
        let q = self.quorum_offset_atomic.load(Ordering::Acquire);
        if q == NONE_U64 || !self.is_active_at(epoch) {
            return None;
        }
        Some(q.saturating_add(1))
    }

    /// Return whether there are unresolved client `PendingAck`s awaiting
    /// secondary watermarks at `epoch`.
    pub fn has_pending_acks(&self, epoch: Epoch) -> bool {
        if !self.is_active_at(epoch) {
            return false;
        }
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        self.drain_ctrl_ops(consumer);
        consumer.receive_pending();
        let has = !consumer.pending.is_empty();
        self.release_non_watermark_drainer(guard);
        has
    }

    /// Non-blocking drain of already-satisfied `PendingAck`s (used when an
    /// idempotent duplicate ACK is enqueued at an offset already covered by
    /// `quorum_offset`). Never blocks if another drainer is already active.
    pub fn try_drain_quorum(&self) {
        if let Some(mut guard) = self.try_acquire_drainer(false) {
            loop {
                let consumer = guard.consumer_mut();
                self.drain_ctrl_ops(consumer);
                consumer.receive_pending();
                let q = self.publish_quorum_state(consumer);
                let _ = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
                if guard.try_release_or_continue().is_none() {
                    break;
                }
            }
            return;
        }
        // Contended: piggyback a `DrainOnly` token so the active drainer runs one
        // more `receive_pending` + `drain_quorum` pass before releasing.
        let _ = self.ctrl_tx.send(AckCtrl::DrainOnly);
        let prev = self.drainer_in_flight.fetch_add(1, Ordering::AcqRel);
        if prev == 0 {
            #[cfg(debug_assertions)]
            assert!(
                !self.consumer_borrowed.swap(true, Ordering::AcqRel),
                "AckQueue consumer double-borrowed"
            );
            let mut guard = DrainerGuard {
                queue: self,
                claimed: 1,
                is_watermark: false,
            };
            loop {
                let consumer = guard.consumer_mut();
                self.drain_ctrl_ops(consumer);
                consumer.receive_pending();
                let q = self.publish_quorum_state(consumer);
                let _ = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
                if guard.try_release_or_continue().is_none() {
                    break;
                }
            }
        }
    }

    /// Non-blocking timeout sweep for the periodic 100ms `ack_sweeper`.
    ///
    /// Returns `(expired_count, lagging_secondary_indices)`. If a watermark reader
    /// is currently draining this `AckQueue`, returns `(0, empty)` immediately
    /// without blocking — the active drainer already runs the timeout sweep!
    pub fn sweep_expired_nonblocking(
        &self,
        num_secondaries: usize,
    ) -> (usize, SmallVec<[usize; MAX_SECONDARIES]>) {
        let Some(mut guard) = self.try_acquire_drainer(false) else {
            return (0, SmallVec::new());
        };
        let mut total_expired = 0usize;
        let mut max_expired_offset: Option<u64> = None;
        let mut lagging = SmallVec::new();
        loop {
            let consumer = guard.consumer_mut();
            self.drain_ctrl_ops(consumer);
            consumer.receive_pending();
            let q = self.publish_quorum_state(consumer);
            let (exp, max_off) = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
            total_expired += exp;
            if let Some(off) = max_off {
                max_expired_offset = Some(max_expired_offset.map_or(off, |p| p.max(off)));
            }
            if guard.try_release_or_continue().is_none() {
                break;
            }
        }
        if total_expired > 0
            && let Some(off) = max_expired_offset
        {
            let n = num_secondaries.min(MAX_SECONDARIES);
            for (idx, slot) in self.acked_atomic.iter().enumerate().take(n) {
                let w = slot.load(Ordering::Acquire);
                if w == NONE_U64 || w < off {
                    lagging.push(idx);
                }
            }
        }
        (total_expired, lagging)
    }

    /// Activate this queue for a Primary assignment. A new epoch or quorum
    /// topology invalidates all old pending acknowledgments and watermarks.
    pub fn activate(&self, epoch: Epoch, required_acks: u32) {
        self.activate_with_journal(epoch, required_acks, false);
    }

    /// Activate this queue for a Primary assignment with optional Primary local-journal
    /// durability gating (`StorageClass::JournalS3`).
    pub fn activate_with_journal(&self, epoch: Epoch, required_acks: u32, requires_journal: bool) {
        if self.is_active_at(epoch)
            && self.required_acks_atomic.load(Ordering::Acquire) == required_acks
            && self.requires_journal_atomic.load(Ordering::Acquire) == requires_journal
        {
            return;
        }

        self.active_epoch.store(NONE_U64, Ordering::Release);
        self.quorum_offset_atomic.store(NONE_U64, Ordering::Release);
        self.journal_offset_atomic
            .store(NONE_U64, Ordering::Release);
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        // Discard any stale queued control ops from the previous epoch.
        while consumer.ctrl_rx.try_recv().is_ok() {}
        consumer.fail_all_pending("Primary assignment changed");
        self.pending_seals_count.store(0, Ordering::Release);
        consumer.extents = [None; MAX_SECONDARIES];
        consumer.acked = [NONE_U64; MAX_SECONDARIES];
        for slot in &self.acked_atomic {
            slot.store(NONE_U64, Ordering::Release);
        }
        consumer.stall_observed_at = [None; MAX_SECONDARIES];
        consumer.required_acks = required_acks;
        consumer.requires_journal = requires_journal;
        consumer.journal_extent = None;
        consumer.journal_offset = NONE_U64;
        self.required_acks_atomic
            .store(required_acks, Ordering::Release);
        self.requires_journal_atomic
            .store(requires_journal, Ordering::Release);
        self.active_epoch.store(epoch.0 as u64, Ordering::Release);
        self.release_non_watermark_drainer(guard);
    }

    /// Fail all pending ACKs with a specific wire error code (e.g., fatal journal I/O error).
    pub fn fail_all_pending_with_code(&self, code: ErrorCode, message: &str) {
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        consumer.fail_all_pending_with_code(code, message);
        self.pending_seals_count.store(0, Ordering::Release);
        self.release_non_watermark_drainer(guard);
    }

    /// Deactivate the queue when this node becomes a Secondary.
    pub fn deactivate(&self) {
        self.active_epoch.store(NONE_U64, Ordering::Release);
        self.quorum_offset_atomic.store(NONE_U64, Ordering::Release);
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        while consumer.ctrl_rx.try_recv().is_ok() {}
        consumer.fail_all_pending("this extent node is not the stream primary");
        self.pending_seals_count.store(0, Ordering::Release);
        self.release_non_watermark_drainer(guard);
    }

    /// Register a cold-path seal barrier, or return `Some(barrier)` immediately
    /// if write quorum has already covered `[start_offset, end_offset)`.
    pub fn register_or_satisfy_seal_barrier(
        &self,
        barrier: PendingSealBarrier,
    ) -> Option<PendingSealBarrier> {
        if !self.is_active_at(barrier.epoch) {
            return None;
        }
        let mut guard = self.acquire_drainer_spin(false);
        if !self.is_active_at(barrier.epoch) {
            self.release_non_watermark_drainer(guard);
            return None;
        }
        let consumer = guard.consumer_mut();
        self.drain_ctrl_ops(consumer);
        consumer.receive_pending();
        let q = self.publish_quorum_state(consumer);
        let result =
            if consumer.pending_seals.is_empty() && is_seal_barrier_satisfied_at(q, &barrier) {
                Some(barrier)
            } else {
                consumer.pending_seals.push_back(barrier);
                self.pending_seals_count
                    .store(consumer.pending_seals.len(), Ordering::Release);
                None
            };
        self.release_non_watermark_drainer(guard);
        result
    }

    /// If a `SealedOnly` barrier for `(epoch, sealed_extent_id)` is still queued
    /// awaiting write quorum, attach its newly resumed successor metadata so the
    /// eventual `UpdateExtentSealed` carries both sealed and new extents.
    pub fn attach_deferred_successor(
        &self,
        epoch: Epoch,
        sealed_extent_id: ExtentId,
        new_extent_id: ExtentId,
        new_extent_capacity: u32,
    ) -> bool {
        if !self.is_active_at(epoch) {
            return false;
        }
        let mut guard = self.acquire_drainer_spin(false);
        if !self.is_active_at(epoch) {
            self.release_non_watermark_drainer(guard);
            return false;
        }
        let consumer = guard.consumer_mut();
        let mut updated = false;
        for barrier in &mut consumer.pending_seals {
            if barrier.sealed_extent_id == sealed_extent_id {
                barrier.new_extent_id = Some(new_extent_id);
                barrier.new_extent_capacity = new_extent_capacity;
                updated = true;
                break;
            }
        }
        self.release_non_watermark_drainer(guard);
        updated
    }

    /// Record a cumulative watermark from a secondary, drain satisfied client
    /// ACKs, and return `(expired_count, ready_seal_barriers)`.
    pub fn update_watermark(
        &self,
        epoch: Epoch,
        extent_id: ExtentId,
        secondary_index: u8,
        offset: u64,
    ) -> (usize, SmallVec<[PendingSealBarrier; 2]>) {
        if !self.is_active_at(epoch) {
            return (0, SmallVec::new());
        }

        // Fast path (99.9%): acquire drainer inline with zero alloc & zero channel.
        if let Some(guard) = self.try_acquire_drainer(true) {
            return self
                .run_watermark_drainer(guard, Some((epoch, extent_id, secondary_index, offset)));
        }

        // Contended hot path: if another `update_watermark` is actively draining
        // and no seal barrier is armed, hand off via `ctrl_tx` without spinning.
        if self.pending_seals_count.load(Ordering::Acquire) == 0
            && self.active_drainer_is_watermark.load(Ordering::Acquire)
        {
            let _ = self.ctrl_tx.send(AckCtrl::Watermark {
                epoch,
                extent_id,
                secondary_index,
                offset,
            });
            let prev = self.drainer_in_flight.fetch_add(1, Ordering::AcqRel);
            if prev == 0 {
                #[cfg(debug_assertions)]
                assert!(
                    !self.consumer_borrowed.swap(true, Ordering::AcqRel),
                    "AckQueue consumer double-borrowed"
                );
                self.active_drainer_is_watermark
                    .store(true, Ordering::Release);
                let guard = DrainerGuard {
                    queue: self,
                    claimed: 1,
                    is_watermark: true,
                };
                return self.run_watermark_drainer(guard, None);
            }
            return (0, SmallVec::new());
        }

        // Contended against a non-watermark op or with a seal barrier armed:
        // acquire drainer (sub-microsecond spin) so `ready_seals` are never stranded.
        let guard = self.acquire_drainer_spin(true);
        self.run_watermark_drainer(guard, Some((epoch, extent_id, secondary_index, offset)))
    }

    fn run_watermark_drainer(
        &self,
        mut guard: DrainerGuard<'_>,
        mut initial: Option<(Epoch, ExtentId, u8, u64)>,
    ) -> (usize, SmallVec<[PendingSealBarrier; 2]>) {
        let mut total_expired = 0usize;
        let mut ready_seals: SmallVec<[PendingSealBarrier; 2]> = SmallVec::new();

        loop {
            let consumer = guard.consumer_mut();
            if let Some((epoch, extent_id, secondary_index, offset)) = initial.take()
                && self.is_active_at(epoch)
                && consumer.apply_watermark(secondary_index, extent_id, offset)
            {
                let idx = secondary_index as usize;
                if idx < MAX_SECONDARIES {
                    self.acked_atomic[idx].store(consumer.acked[idx], Ordering::Release);
                }
            }
            self.drain_ctrl_ops(consumer);
            consumer.receive_pending();
            let q = self.publish_quorum_state(consumer);
            let (exp, _) = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
            total_expired += exp;
            if !consumer.pending_seals.is_empty() {
                consumer.drain_seal_barriers_into(q, &mut ready_seals);
                self.pending_seals_count
                    .store(consumer.pending_seals.len(), Ordering::Release);
            }
            if guard.try_release_or_continue().is_none() {
                break;
            }
        }
        (total_expired, ready_seals)
    }

    /// Record a cumulative Primary local-journal durable offset (`JournalS3`),
    /// drain satisfied client ACKs, and return `(expired_count, ready_seal_barriers)`.
    pub fn update_journal_durable(
        &self,
        epoch: Epoch,
        extent_id: ExtentId,
        offset: u64,
    ) -> (usize, SmallVec<[PendingSealBarrier; 2]>) {
        if !self.is_active_at(epoch) {
            return (0, SmallVec::new());
        }

        if let Some(guard) = self.try_acquire_drainer(true) {
            return self.run_journal_drainer(guard, Some((epoch, extent_id, offset)));
        }

        if self.pending_seals_count.load(Ordering::Acquire) == 0
            && self.active_drainer_is_watermark.load(Ordering::Acquire)
        {
            let _ = self.ctrl_tx.send(AckCtrl::JournalDurable {
                epoch,
                extent_id,
                offset,
            });
            let prev = self.drainer_in_flight.fetch_add(1, Ordering::AcqRel);
            if prev == 0 {
                #[cfg(debug_assertions)]
                assert!(
                    !self.consumer_borrowed.swap(true, Ordering::AcqRel),
                    "AckQueue consumer double-borrowed"
                );
                self.active_drainer_is_watermark
                    .store(true, Ordering::Release);
                let guard = DrainerGuard {
                    queue: self,
                    claimed: 1,
                    is_watermark: true,
                };
                return self.run_journal_drainer(guard, None);
            }
            return (0, SmallVec::new());
        }

        let guard = self.acquire_drainer_spin(true);
        self.run_journal_drainer(guard, Some((epoch, extent_id, offset)))
    }

    fn run_journal_drainer(
        &self,
        mut guard: DrainerGuard<'_>,
        mut initial: Option<(Epoch, ExtentId, u64)>,
    ) -> (usize, SmallVec<[PendingSealBarrier; 2]>) {
        let mut total_expired = 0usize;
        let mut ready_seals: SmallVec<[PendingSealBarrier; 2]> = SmallVec::new();

        loop {
            let consumer = guard.consumer_mut();
            if let Some((epoch, extent_id, offset)) = initial.take()
                && self.is_active_at(epoch)
                && consumer.apply_journal_durable(extent_id, offset)
            {
                self.journal_offset_atomic
                    .store(consumer.journal_offset, Ordering::Release);
            }
            self.drain_ctrl_ops(consumer);
            consumer.receive_pending();
            let q = self.publish_quorum_state(consumer);
            let (exp, _) = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
            total_expired += exp;
            if !consumer.pending_seals.is_empty() {
                consumer.drain_seal_barriers_into(q, &mut ready_seals);
                self.pending_seals_count
                    .store(consumer.pending_seals.len(), Ordering::Release);
            }
            if guard.try_release_or_continue().is_none() {
                break;
            }
        }
        (total_expired, ready_seals)
    }

    /// Detect minority Secondaries on an `RF >= 3` stream whose cumulative
    /// watermark has remained strictly behind the quorum frontier (`acked[idx] < q`
    /// or `u64::MAX`) with zero forward progress for at least `grace`.
    pub fn detect_stalled_secondaries(
        &self,
        epoch: Epoch,
        num_secondaries: usize,
        grace: Duration,
    ) -> SmallVec<[u8; 4]> {
        let mut stalled = SmallVec::new();
        if !self.is_active_at(epoch) {
            return stalled;
        }
        if num_secondaries <= self.required_acks_atomic.load(Ordering::Acquire) as usize {
            return stalled;
        }
        let mut guard = self.acquire_drainer_spin(false);
        if !self.is_active_at(epoch) {
            self.release_non_watermark_drainer(guard);
            return stalled;
        }
        let consumer = guard.consumer_mut();
        self.drain_ctrl_ops(consumer);
        let q = self.publish_quorum_state(consumer);
        if num_secondaries > consumer.required_acks as usize
            && let Some(quorum_off) = q
        {
            let now = Instant::now();
            debug_assert!(
                num_secondaries <= MAX_SECONDARIES,
                "num_secondaries {num_secondaries} exceeds MAX_SECONDARIES {MAX_SECONDARIES}"
            );
            let limit = num_secondaries.min(MAX_SECONDARIES);
            for idx in 0..limit {
                let acked = consumer.acked[idx];
                if acked != NONE_U64 && acked >= quorum_off {
                    consumer.stall_observed_at[idx] = None;
                    continue;
                }
                match consumer.stall_observed_at[idx] {
                    Some((prev_acked, since)) if prev_acked == acked => {
                        if now.saturating_duration_since(since) >= grace {
                            stalled.push(idx as u8);
                        }
                    }
                    _ => {
                        consumer.stall_observed_at[idx] = Some((acked, now));
                    }
                }
            }
        }
        self.release_non_watermark_drainer(guard);
        stalled
    }

    /// Test-only helper: return `required_acks` configured on this queue.
    #[cfg(test)]
    pub(crate) fn required_acks(&self) -> u32 {
        self.required_acks_atomic.load(Ordering::Acquire)
    }

    /// Test-only helper: receive pending ACKs and return the number currently queued.
    #[cfg(test)]
    pub(crate) fn pending_len_for_test(&self) -> usize {
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        self.drain_ctrl_ops(consumer);
        consumer.receive_pending();
        let len = consumer.pending.len();
        self.release_non_watermark_drainer(guard);
        len
    }

    /// Test-only helper: return `(expired_count, pending_len_after)` after draining quorum.
    #[cfg(test)]
    pub(crate) fn drain_quorum_for_test(&self) -> (usize, usize) {
        let mut guard = self.acquire_drainer_spin(false);
        let consumer = guard.consumer_mut();
        self.drain_ctrl_ops(consumer);
        consumer.receive_pending();
        let q = self.publish_quorum_state(consumer);
        let (exp, _) = consumer.drain_quorum_with_max_expired(q, self.latency_stats());
        let rem = consumer.pending.len();
        self.release_non_watermark_drainer(guard);
        (exp, rem)
    }
}

#[inline]
pub(super) fn is_seal_barrier_satisfied_at(
    quorum_offset: Option<u64>,
    barrier: &PendingSealBarrier,
) -> bool {
    if barrier.end_offset == 0 {
        return true;
    }
    quorum_offset.is_some_and(|q| q >= barrier.end_offset - 1)
}

const _: () = {
    fn _assert_send<T: Send>() {}
    fn _assert_sync<T: Sync>() {}
    fn _assert_all() {
        _assert_send::<AckQueue>();
        _assert_sync::<AckQueue>();
    }
};

impl Debug for AckQueue {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("AckQueue")
            .field("active_epoch", &self.active_epoch.load(Ordering::Relaxed))
            .field(
                "quorum_offset",
                &self.quorum_offset_atomic.load(Ordering::Relaxed),
            )
            .field(
                "required_acks",
                &self.required_acks_atomic.load(Ordering::Relaxed),
            )
            .finish()
    }
}
