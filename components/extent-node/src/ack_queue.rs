//! Per-stream ACK queue for quorum-based broadcast replication.
//!
//! Split into a lock-free producer half ([`AckQueue::enqueue`]) and a
//! Mutex-protected consumer half ([`AckQueue::drain_quorum`]).
//!
//! The append leader pushes `PendingAck` entries via a crossbeam unbounded
//! channel — **no Mutex, no contention** with the watermark reader.
//! The watermark reader locks `AckQueue.inner` to drain the channel,
//! update per-secondary offsets, and send AppendAck frames back to clients.

use std::collections::VecDeque;
use std::fmt::{Debug, Formatter, Result};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::config::{DEFAULT_REPLICATION_TIMEOUT_MS, MAX_REPLICATION_FACTOR};
use common::types::{Epoch, ErrorCode, ExtentId, Offset, StreamId, TimestampType};
use crossbeam_channel::Receiver;
use fastant::Instant;
use log::warn;
use parking_lot::{Mutex, MutexGuard};
use rpc::frame::{Frame, VariableHeader};
use smallvec::SmallVec;
use tokio::sync::mpsc::Sender;

/// Default replication timeout used when no config is provided (e.g., in tests).
pub(crate) const DEFAULT_REPLICATION_TIMEOUT: Duration =
    Duration::from_millis(DEFAULT_REPLICATION_TIMEOUT_MS);

/// Maximum number of secondaries (MAX_REPLICATION_FACTOR - 1, excluding the Primary).
const MAX_SECONDARIES: usize = MAX_REPLICATION_FACTOR - 1;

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
    /// When this PendingAck was created, for timeout expiry.
    pub created_at: Instant,
}

/// Cold-path seal barrier registered when the Primary autonomously seals an
/// extent under RF >= 2. Held in `AckQueueInner` until write quorum covers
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

/// Per-stream ACK queue on the Primary with cumulative quorum tracking.
///
/// Split into two halves to eliminate lock contention between the append
/// hot path (producer) and watermark readers (consumer):
///
/// - **Producer** ([`enqueue`]): pushes `PendingAck` via a lock-free
///   crossbeam channel. The append leader never acquires a Mutex.
///
/// - **Consumer** ([`lock_inner`]): watermark readers lock `inner` to
///   drain the channel, update `acked[]`, and send AppendAck frames.
///
/// `acked` is a fixed-size array indexed by secondary ordinal (role - 1).
/// Entries are `u64::MAX` (sentinel = "never reported").
pub struct AckQueue {
    /// Lock-free producer channel. Append leaders push PendingAcks here.
    tx: crossbeam_channel::Sender<PendingAck>,

    /// Epoch for which this queue is active; u64::MAX means inactive.
    active_epoch: AtomicU64,

    /// Consumer state, protected by Mutex. Only watermark readers touch this.
    inner: Mutex<AckQueueInner>,
}

/// Consumer-side state, protected by the Mutex inside [`AckQueue`].
pub struct AckQueueInner {
    /// Receiver end of the lock-free channel.
    rx: Receiver<PendingAck>,

    /// Pending client ACKs, ordered by offset (front = lowest).
    /// Populated by [`receive_pending`] which drains `rx`.
    pub(crate) pending: VecDeque<PendingAck>,

    /// Cold-path autonomous seal barriers waiting for write quorum, ordered by
    /// `end_offset` (front = lowest). Empty 99.999% of the time on the hot path.
    pending_seals: VecDeque<PendingSealBarrier>,

    /// Extent being acknowledged by each secondary.
    extents: [Option<ExtentId>; MAX_SECONDARIES],

    // Highest offset acknowledged by each secondary.
    /// `u64::MAX` = never reported for the corresponding extent.
    acked: [u64; MAX_SECONDARIES],

    /// Cold-path stall tracker per secondary (`(observed_acked, first_seen_lagging_at)`),
    /// touched ONLY by the periodic `detect_stalled_secondaries` sweep (0 ns hot-path cost).
    stall_observed_at: [Option<(u64, Instant)>; MAX_SECONDARIES],

    /// Number of secondary ACKs needed for quorum.
    pub required_acks: u32,

    /// Timeout for expiring stale PendingAcks.
    replication_timeout: Duration,
}

impl AckQueue {
    pub fn new(required_secondary_acks: u32) -> Self {
        Self::with_timeout(required_secondary_acks, DEFAULT_REPLICATION_TIMEOUT)
    }

    pub fn with_timeout(required_secondary_acks: u32, replication_timeout: Duration) -> Self {
        let (tx, rx) = crossbeam_channel::unbounded();
        Self {
            tx,
            active_epoch: AtomicU64::new(0),
            inner: Mutex::new(AckQueueInner {
                rx,
                pending: VecDeque::new(),
                pending_seals: VecDeque::new(),
                extents: [None; MAX_SECONDARIES],
                acked: [u64::MAX; MAX_SECONDARIES],
                stall_observed_at: [None; MAX_SECONDARIES],
                required_acks: required_secondary_acks,
                replication_timeout,
            }),
        }
    }

    /// Enqueue a PendingAck from the append leader — **lock-free**.
    ///
    /// Uses crossbeam's unbounded channel internally, so this never blocks
    /// and never contends with the watermark reader's Mutex.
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

    pub fn is_active_at(&self, epoch: Epoch) -> bool {
        self.active_epoch.load(Ordering::Acquire) == epoch.0 as u64
    }

    /// Exclusive upper bound (`quorum_offset + 1`) confirmed by write quorum
    /// at `epoch`, or `None` if inactive or quorum has not yet reported.
    pub fn committed_end_offset(&self, epoch: Epoch) -> Option<u64> {
        if !self.is_active_at(epoch) {
            return None;
        }
        self.inner
            .lock()
            .quorum_offset()
            .map(|q| q.saturating_add(1))
    }

    /// Return whether there are unresolved client `PendingAck`s awaiting
    /// secondary watermarks at `epoch`.
    pub fn has_pending_acks(&self, epoch: Epoch) -> bool {
        if !self.is_active_at(epoch) {
            return false;
        }
        let mut inner = self.inner.lock();
        inner.receive_pending();
        !inner.pending.is_empty()
    }

    /// Activate this queue for a Primary assignment. A new epoch or quorum
    /// topology invalidates all old pending acknowledgments and watermarks.
    pub fn activate(&self, epoch: Epoch, required_acks: u32) {
        if self.is_active_at(epoch) {
            let inner = self.inner.lock();
            if inner.required_acks == required_acks {
                return;
            }
            drop(inner);
        }

        self.active_epoch.store(u64::MAX, Ordering::Release);
        let mut inner = self.inner.lock();
        inner.fail_all_pending("Primary assignment changed");
        inner.extents = [None; MAX_SECONDARIES];
        inner.acked = [u64::MAX; MAX_SECONDARIES];
        inner.stall_observed_at = [None; MAX_SECONDARIES];
        inner.required_acks = required_acks;
        self.active_epoch.store(epoch.0 as u64, Ordering::Release);
    }

    /// Deactivate the queue when this node becomes a Secondary.
    pub fn deactivate(&self) {
        self.active_epoch.store(u64::MAX, Ordering::Release);
        self.inner
            .lock()
            .fail_all_pending("this extent node is not the stream primary");
    }

    /// Register a cold-path seal barrier, or return `Some(barrier)` immediately
    /// if write quorum has already covered `[start_offset, end_offset)`.
    ///
    /// Returns `None` if the barrier was queued awaiting watermarks or if this
    /// queue is no longer active at `barrier.epoch`.
    pub fn register_or_satisfy_seal_barrier(
        &self,
        barrier: PendingSealBarrier,
    ) -> Option<PendingSealBarrier> {
        if !self.is_active_at(barrier.epoch) {
            return None;
        }
        let mut inner = self.inner.lock();
        if !self.is_active_at(barrier.epoch) {
            return None;
        }
        inner.receive_pending();
        if inner.pending_seals.is_empty() && inner.is_seal_barrier_satisfied(&barrier) {
            return Some(barrier);
        }
        inner.pending_seals.push_back(barrier);
        None
    }

    /// If a `SealedOnly` barrier for `(epoch, sealed_extent_id)` is still queued
    /// awaiting write quorum, attach its newly resumed successor metadata so the
    /// eventual `UpdateExtentSealed` carries both sealed and new extents.
    ///
    /// Returns `true` if updated in-place, `false` if the barrier already drained.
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
        let mut inner = self.inner.lock();
        if !self.is_active_at(epoch) {
            return false;
        }
        for barrier in &mut inner.pending_seals {
            if barrier.sealed_extent_id == sealed_extent_id {
                barrier.new_extent_id = Some(new_extent_id);
                barrier.new_extent_capacity = new_extent_capacity;
                return true;
            }
        }
        false
    }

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
        let mut inner = self.inner.lock();
        if !self.is_active_at(epoch) {
            return (0, SmallVec::new());
        }
        inner.update_watermark(secondary_index, extent_id, offset);
        let expired = inner.drain_quorum();
        let ready_seals = inner.drain_seal_barriers();
        (expired, ready_seals)
    }

    /// Detect minority Secondaries on an `RF >= 3` stream whose cumulative
    /// watermark has remained strictly behind the quorum frontier (`acked[idx] < q`
    /// or `u64::MAX`) with zero forward progress for at least `grace`.
    ///
    /// Called off the hot path from the periodic heal sweeper. Zero cost on
    /// `enqueue`, `update_watermark`, and `drain_quorum`.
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
        let mut inner = self.inner.lock();
        if !self.is_active_at(epoch) {
            return stalled;
        }
        // Only applicable when there is a minority Secondary beyond write quorum
        // (`RF >= 3`, i.e., `num_secondaries > required_acks`). On `RF = 2`, a
        // stalled Secondary already blocks quorum and trips `replication_timeout`.
        if num_secondaries <= inner.required_acks as usize {
            return stalled;
        }
        let Some(quorum_off) = inner.quorum_offset() else {
            return stalled;
        };
        let now = Instant::now();
        debug_assert!(
            num_secondaries <= MAX_SECONDARIES,
            "num_secondaries {num_secondaries} exceeds MAX_SECONDARIES {MAX_SECONDARIES}"
        );
        let limit = num_secondaries.min(MAX_SECONDARIES);
        for idx in 0..limit {
            let acked = inner.acked[idx];
            if acked != u64::MAX && acked >= quorum_off {
                inner.stall_observed_at[idx] = None;
                continue;
            }
            match inner.stall_observed_at[idx] {
                Some((prev_acked, since)) if prev_acked == acked => {
                    if now.saturating_duration_since(since) >= grace {
                        stalled.push(idx as u8);
                    }
                }
                _ => {
                    // First observation of lag, OR secondary strictly advanced since
                    // the last sweep (actively catching up) — reset timer.
                    inner.stall_observed_at[idx] = Some((acked, now));
                }
            }
        }
        stalled
    }

    /// Lock the consumer-side state for watermark processing.
    ///
    /// Call [`AckQueueInner::receive_pending`] first to drain the channel,
    /// then [`AckQueueInner::ack_from_secondary`] and [`AckQueueInner::drain_quorum`].
    pub fn lock_inner(&self) -> MutexGuard<'_, AckQueueInner> {
        self.inner.lock()
    }
}

impl AckQueueInner {
    fn fail_all_pending(&mut self, message: &str) {
        self.receive_pending();
        self.pending_seals.clear();
        self.stall_observed_at = [None; MAX_SECONDARIES];
        while let Some(ack) = self.pending.pop_front() {
            let frame = Frame::append_ack_error(
                ack.request_id,
                ack.stream_id,
                ack.epoch,
                ack.extent_id,
                ErrorCode::NotPrimary,
                message,
            );
            let _ = ack.response_tx.try_send(frame);
        }
    }

    /// Drain all available PendingAcks from the lock-free channel into
    /// the local `pending` VecDeque. Call this before `drain_quorum`.
    pub(crate) fn receive_pending(&mut self) {
        while let Ok(ack) = self.rx.try_recv() {
            self.pending.push_back(ack);
        }
    }

    /// Compute the quorum offset: the highest offset where at least
    /// `required_acks` secondaries have confirmed.
    ///
    /// Returns None if quorum cannot be met (not enough secondaries have reported).
    pub fn quorum_offset(&self) -> Option<u64> {
        if self.required_acks == 0 {
            return None; // RF=1, no quorum needed
        }
        let required = self.required_acks as usize;

        // Collect offsets from secondaries that have reported (not u64::MAX).
        let mut offsets = [0u64; MAX_SECONDARIES];
        let mut count = 0;
        for &value in self.acked.iter() {
            if value != u64::MAX {
                offsets[count] = value;
                count += 1;
            }
        }
        if count < required {
            return None;
        }

        // Fast path for RF=2 (required=1): return the max.
        if required == 1 {
            return Some(offsets[..count].iter().copied().max().unwrap_or(0));
        }

        // General case: sort descending, pick the required-th highest.
        let slice = &mut offsets[..count];
        slice.sort_unstable_by(|a, b| b.cmp(a));
        slice.get(required - 1).copied()
    }

    /// Record a cumulative ACK from a secondary at the given index and offset.
    ///
    /// `secondary_index` is the secondary's ordinal (role - 1): secondary-1 → 0,
    /// secondary-2 → 1, etc. Callers resolve this once per (stream, connection)
    /// pair and cache it locally.
    pub fn update_watermark(&mut self, secondary: u8, extent_id: ExtentId, offset: u64) {
        self.receive_pending();

        let idx = secondary as usize;
        debug_assert!(
            idx < MAX_SECONDARIES,
            "secondary_index {} exceeds MAX_SECONDARIES {}",
            idx,
            MAX_SECONDARIES,
        );
        if idx >= MAX_SECONDARIES {
            return;
        }
        if let Some(prev_extent) = self.extents[idx]
            && extent_id.0 < prev_extent.0
        {
            // Delayed watermark from an older extent must never regress `acked[idx]`.
            return;
        }
        let current = self.acked[idx];
        if current != u64::MAX && offset <= current {
            // Within an epoch, logical stream offsets are strictly monotonic across extents.
            if self.extents[idx].is_none_or(|prev| extent_id.0 > prev.0) {
                self.extents[idx] = Some(extent_id);
            }
            return;
        }
        self.extents[idx] = Some(extent_id);
        self.acked[idx] = offset;
    }

    /// Drain all pending ACKs that have reached quorum, sending AppendAck
    /// frames back to the client connections.
    ///
    /// Call [`receive_pending`] first to transfer PendingAcks from the
    /// lock-free channel into the local VecDeque.
    ///
    /// After the normal quorum drain, sweeps the front of the queue for expired
    /// entries (older than the configured replication timeout) and sends error responses.
    pub fn drain_quorum(&mut self) -> usize {
        self.drain_quorum_with_max_expired().0
    }

    /// Like [`Self::drain_quorum`], also returning the highest `assigned_offset`
    /// among expired entries (if any) so callers can identify exactly which
    /// secondaries failed to acknowledge it.
    pub fn drain_quorum_with_max_expired(&mut self) -> (usize, Option<u64>) {
        let mut expired = 0usize;
        let mut max_expired_offset: Option<u64> = None;
        while let Some(front) = self.pending.front() {
            let Some(quorum_offset) = self.quorum_offset() else {
                break;
            };
            if front.assigned_offset > quorum_offset {
                break;
            }
            let ack = self.pending.pop_front().unwrap();
            let base_offset = ack.override_base_offset.unwrap_or_else(|| {
                ack.assigned_offset
                    .saturating_sub(ack.offset_span.saturating_sub(1) as u64)
            });
            let frame = if ack.entry_count > 0 {
                Frame::new(
                    VariableHeader::AppendBatchAck {
                        request_id: ack.request_id,
                        stream_id: ack.stream_id,
                        epoch: ack.epoch,
                        extent_id: ack.extent_id,
                        base_offset: Offset(base_offset),
                        entry_count: ack.entry_count,
                        offset_span: ack.offset_span,
                        timestamp_ms: ack.timestamp_ms,
                        timestamp_type: ack.timestamp_type,
                        trim_offset: ack.trim_offset,
                    },
                    None,
                )
            } else {
                Frame::new(
                    VariableHeader::AppendAck {
                        request_id: ack.request_id,
                        stream_id: ack.stream_id,
                        epoch: ack.epoch,
                        extent_id: ack.extent_id,
                        offset: Offset(base_offset),
                        offset_span: ack.offset_span,
                        timestamp_ms: ack.timestamp_ms,
                        trim_offset: ack.trim_offset,
                    },
                    None,
                )
            };
            // Log explicit warning on response queue overflow instead of silently
            // dropping ACKs (#10); Closed simply means the client disconnected.
            if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                ack.response_tx.try_send(frame)
            {
                log::warn!(
                    "response channel full for stream={} extent={} request_id={}, dropping deferred AppendAck",
                    ack.stream_id,
                    ack.extent_id,
                    ack.request_id,
                );
            }
        }

        // Timeout sweep: only check clock when unresolved PendingAcks remain.
        if !self.pending.is_empty() {
            let now = Instant::now();
            while let Some(front) = self.pending.front() {
                if now.saturating_duration_since(front.created_at) > self.replication_timeout {
                    let ack = self.pending.pop_front().unwrap();
                    warn!(
                        "PendingAck expired after replication timeout: request_id={}, stream_id={}, extent_id={}, offset={}",
                        ack.request_id, ack.stream_id, ack.extent_id, ack.assigned_offset,
                    );
                    let frame = Frame::append_ack_error(
                        ack.request_id,
                        ack.stream_id,
                        ack.epoch,
                        ack.extent_id,
                        ErrorCode::ReplicationTimeout,
                        "replication timeout",
                    );
                    let _ = ack.response_tx.try_send(frame);
                    max_expired_offset = Some(
                        max_expired_offset
                            .map_or(ack.assigned_offset, |prev| prev.max(ack.assigned_offset)),
                    );
                    expired += 1;
                } else {
                    break;
                }
            }
        }
        (expired, max_expired_offset)
    }

    /// Return the secondary indices (`0..num_secondaries`) that have not yet
    /// acknowledged `min_offset` (`acked[idx] == u64::MAX || acked[idx] < min_offset`).
    pub fn lagging_secondaries(
        &self,
        num_secondaries: usize,
        min_offset: u64,
    ) -> SmallVec<[usize; MAX_SECONDARIES]> {
        let mut lagging = SmallVec::new();
        let n = num_secondaries.min(MAX_SECONDARIES);
        for (idx, &w) in self.acked.iter().enumerate().take(n) {
            if w == u64::MAX || w < min_offset {
                lagging.push(idx);
            }
        }
        lagging
    }

    /// Check whether write quorum covers the exclusive `end_offset` of `barrier`.
    ///
    /// `Watermark.offset` / `quorum_offset()` is inclusive (`last_offset`),
    /// whereas `end_offset` is exclusive (`start_offset + count`).
    #[inline]
    fn is_seal_barrier_satisfied(&self, barrier: &PendingSealBarrier) -> bool {
        if barrier.end_offset == 0 {
            return true;
        }
        self.quorum_offset()
            .is_some_and(|q| q >= barrier.end_offset - 1)
    }

    /// Drain all queued seal barriers whose range `[start_offset, end_offset)`
    /// has reached write quorum.
    #[inline]
    pub fn drain_seal_barriers(&mut self) -> SmallVec<[PendingSealBarrier; 2]> {
        let mut ready = SmallVec::new();
        if self.pending_seals.is_empty() {
            return ready;
        }
        while let Some(front) = self.pending_seals.front() {
            if !self.is_seal_barrier_satisfied(front) {
                break;
            }
            ready.push(self.pending_seals.pop_front().unwrap());
        }
        ready
    }
}

// AckQueue must be Send + Sync for papaya::HashMap storage.
// crossbeam Sender/Receiver are Send + Sync, Mutex<AckQueueInner> is Send + Sync.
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
            .field("inner", &"<locked>")
            .finish()
    }
}

impl Debug for AckQueueInner {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("AckQueueInner")
            .field("pending_len", &self.pending.len())
            .field("acked", &self.acked)
            .field("required_acks", &self.required_acks)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn watermark_is_monotonic_across_extents() {
        let aq = AckQueue::new(1);
        aq.activate(Epoch(0), 1);

        // Advance on extent 5 to offset 5000.
        aq.update_watermark(Epoch(0), ExtentId(5), 0, 5000);
        assert_eq!(aq.lock_inner().quorum_offset(), Some(5000));

        // Delayed watermark from older extent 4 must NOT regress acked offset.
        aq.update_watermark(Epoch(0), ExtentId(4), 0, 3000);
        assert_eq!(aq.lock_inner().quorum_offset(), Some(5000));

        // Advance onto successor extent 6 at offset 5001.
        aq.update_watermark(Epoch(0), ExtentId(6), 0, 5001);
        assert_eq!(aq.lock_inner().quorum_offset(), Some(5001));

        // Duplicate/lower offset on extent 6 must NOT regress acked offset.
        aq.update_watermark(Epoch(0), ExtentId(6), 0, 5000);
        assert_eq!(aq.lock_inner().quorum_offset(), Some(5001));
    }

    #[test]
    fn seal_barrier_gates_until_quorum_and_clears_on_epoch_change() {
        let aq = AckQueue::new(1);
        aq.activate(Epoch(0), 1);

        // Empty extent at offset 0 is satisfied immediately without watermarks.
        let empty0 = PendingSealBarrier {
            stream_id: StreamId(1),
            epoch: Epoch(0),
            sealed_extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 0,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            new_extent_id: Some(ExtentId(2)),
            new_extent_capacity: 4096,
        };
        assert_eq!(
            aq.register_or_satisfy_seal_barrier(empty0.clone()),
            Some(empty0)
        );

        // Non-empty extent [0, 5) requires inclusive watermark >= 4.
        let b1 = PendingSealBarrier {
            stream_id: StreamId(1),
            epoch: Epoch(0),
            sealed_extent_id: ExtentId(1),
            start_offset: 0,
            end_offset: 5,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1004,
            new_extent_id: Some(ExtentId(2)),
            new_extent_capacity: 8192,
        };
        assert!(aq.register_or_satisfy_seal_barrier(b1.clone()).is_none());

        // Watermark at 3 does NOT satisfy end_offset=5.
        let (_, ready) = aq.update_watermark(Epoch(0), ExtentId(1), 0, 3);
        assert!(ready.is_empty());

        // Watermark at 4 satisfies end_offset=5!
        let (_, ready) = aq.update_watermark(Epoch(0), ExtentId(1), 0, 4);
        assert_eq!(ready.as_slice(), &[b1]);

        // Already-acked range (e.g. TimeBasedFlush / IdleShrink) satisfies immediately.
        let b2 = PendingSealBarrier {
            stream_id: StreamId(1),
            epoch: Epoch(0),
            sealed_extent_id: ExtentId(2),
            start_offset: 5,
            end_offset: 5,
            first_timestamp_ms: 0,
            max_timestamp_ms: 0,
            new_extent_id: Some(ExtentId(3)),
            new_extent_capacity: 4096,
        };
        assert_eq!(aq.register_or_satisfy_seal_barrier(b2.clone()), Some(b2));

        // Queued barrier for [5, 10) is discarded when epoch advances.
        let b3 = PendingSealBarrier {
            stream_id: StreamId(1),
            epoch: Epoch(0),
            sealed_extent_id: ExtentId(3),
            start_offset: 5,
            end_offset: 10,
            first_timestamp_ms: 2000,
            max_timestamp_ms: 2004,
            new_extent_id: Some(ExtentId(4)),
            new_extent_capacity: 4096,
        };
        assert!(aq.register_or_satisfy_seal_barrier(b3).is_none());
        aq.activate(Epoch(1), 1);
        let (_, ready_after_bump) = aq.update_watermark(Epoch(1), ExtentId(4), 0, 100);
        assert!(ready_after_bump.is_empty());
    }

    #[test]
    fn detect_stalled_secondaries_distinguishes_progress_idle_rf2_and_quarantine() {
        // RF=2 (required_acks=1, num_secondaries=1) never reports minority stalls.
        let aq_rf2 = AckQueue::new(1);
        aq_rf2.activate(Epoch(1), 1);
        aq_rf2.update_watermark(Epoch(1), ExtentId(1), 0, 10);
        assert!(
            aq_rf2
                .detect_stalled_secondaries(Epoch(1), 1, Duration::ZERO)
                .is_empty()
        );

        // RF=3 (required_acks=1, num_secondaries=2):
        let aq = AckQueue::new(1);
        aq.activate(Epoch(1), 1);

        // Before any quorum watermark arrives, nothing is stalled.
        assert!(
            aq.detect_stalled_secondaries(Epoch(1), 2, Duration::ZERO)
                .is_empty()
        );

        // Secondary 0 advances to 10; Secondary 1 has never reported (u64::MAX).
        aq.update_watermark(Epoch(1), ExtentId(1), 0, 10);
        let grace = Duration::from_millis(30);

        // First observation only starts the stall timer (avoids idle-to-active false positive).
        assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());

        // If Secondary 1 makes progress (even while still behind quorum 20), timer resets.
        aq.update_watermark(Epoch(1), ExtentId(1), 0, 20);
        aq.update_watermark(Epoch(1), ExtentId(1), 1, 5);
        std::thread::sleep(Duration::from_millis(35));
        assert!(
            aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty(),
            "advancing lagging secondary must reset stall timer"
        );

        // Now Secondary 1 freezes at 5 (quarantined) while quorum stays at 20.
        std::thread::sleep(Duration::from_millis(35));
        let stalled = aq.detect_stalled_secondaries(Epoch(1), 2, grace);
        assert_eq!(stalled.as_slice(), &[1u8]);

        // Once Secondary 1 catches up to quorum 20, stall clears immediately.
        aq.update_watermark(Epoch(1), ExtentId(1), 1, 20);
        assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());

        // Re-activating for a new epoch resets stall state cleanly.
        aq.update_watermark(Epoch(1), ExtentId(1), 0, 30);
        assert!(aq.detect_stalled_secondaries(Epoch(1), 2, grace).is_empty());
        aq.activate(Epoch(2), 1);
        assert!(
            aq.detect_stalled_secondaries(Epoch(2), 2, Duration::ZERO)
                .is_empty()
        );
    }
}
