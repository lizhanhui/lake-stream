//! Admission is per physical downstream shard, not per stream. A permit is not an ACK.
//!
//! Healthy traffic (`bytes < BACKLOG_BYTES`, `frames < BACKLOG_FRAMES`, and neither
//! in grace nor throttled) runs completely lock-free on a single cache-line-aligned
//! `AtomicU64` (`packed_bytes`) plus Tokio's lock-free `mpsc::Sender::capacity()`.
//! Cold pressure transitions (`high_since`, `throttled`, and the idle oversize
//! exception) serialize on a short `parking_lot::Mutex<PressureState>` gated by
//! `SLOW_PATH_BIT` in `packed_bytes`.
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rpc::frame::Frame;
use smallvec::SmallVec;
use tokio::sync::mpsc;

use super::{DownstreamSendError, DownstreamSender, MIN_QUEUED_FRAME_BYTES, QueuedFrame};

// Empirical, not computed from the link's advertised bandwidth or RTT.
const JITTER_GRACE: Duration = Duration::from_millis(10);
const BACKLOG_BYTES: usize = 8 * 1024 * 1024;
const BACKLOG_FRAMES: usize = 1024;

/// Bit 63 of `ShardAccounting::packed_bytes`: set iff `pressure.high_since.is_some()`
/// or `pressure.throttled`, or while a slow-path thread is mutating pressure state.
const SLOW_PATH_BIT: u64 = 1 << 63;
const BYTES_MASK: u64 = !SLOW_PATH_BIT;

#[derive(Debug, Default)]
struct PressureState {
    high_since: Option<Instant>,
    throttled: bool,
}

impl PressureState {
    /// `high_since` is the prior high observation until we observe an exit.
    /// Tokio may already have returned slots before *any* observer gets here.
    /// Settle the previous interval first, even for a mid-range sample. Once
    /// latched, only a low sample can reopen the shard.
    fn observe(&mut self, now: Instant, bytes: usize, frames: usize) {
        if bytes <= BACKLOG_BYTES / 2 && frames <= BACKLOG_FRAMES / 2 {
            *self = Self::default();
            return;
        }
        if self.throttled {
            return;
        }
        if let Some(start) = self.high_since
            && now.saturating_duration_since(start) >= JITTER_GRACE
        {
            self.throttled = true;
        } else if bytes >= BACKLOG_BYTES || frames >= BACKLOG_FRAMES {
            self.high_since.get_or_insert(now);
        } else {
            self.high_since = None;
        }
    }

    fn observe_if_needed(&mut self, bytes: usize, frames: usize) {
        if self.high_since.is_some() || bytes >= BACKLOG_BYTES || frames >= BACKLOG_FRAMES {
            self.observe(Instant::now(), bytes, frames);
        }
    }

    #[inline]
    fn needs_slow_path(&self) -> bool {
        self.high_since.is_some() || self.throttled
    }
}

/// Cache-line-aligned per-shard admission state.
///
/// Healthy `reserve()` and `release()` touch only `packed_bytes` (no mutex,
/// no `Instant::now()`). Pressure transitions serialize on `pressure`.
#[repr(align(64))]
#[derive(Debug, Default)]
pub(super) struct ShardAccounting {
    packed_bytes: AtomicU64,
    denials: AtomicU64,
    dropped: AtomicU64,
    pressure: Mutex<PressureState>,
}

impl ShardAccounting {
    #[cfg(test)]
    #[inline]
    pub(super) fn charged_bytes(&self) -> usize {
        (self.packed_bytes.load(Ordering::Acquire) & BYTES_MASK) as usize
    }

    #[inline]
    pub(super) fn denials(&self) -> u64 {
        self.denials.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    #[inline]
    pub(super) fn record_drop(&self) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// Refresh a tracked grace interval even when there are no new writes.
    pub(super) fn snapshot(&self, tx: &DownstreamSender) -> (usize, bool, u64, u64) {
        let raw = self.packed_bytes.load(Ordering::Acquire);
        let (bytes, throttled) = if raw & SLOW_PATH_BIT != 0 {
            let mut pressure = self.pressure.lock();
            // A concurrent drain may already have ended this pressure interval.
            let current = self.packed_bytes.load(Ordering::Acquire);
            let bytes = (current & BYTES_MASK) as usize;
            if current & SLOW_PATH_BIT != 0 {
                pressure.observe_if_needed(bytes, tx.occupied_frames());
                if !pressure.needs_slow_path() {
                    self.packed_bytes.fetch_and(BYTES_MASK, Ordering::Release);
                }
            }
            (bytes, pressure.throttled)
        } else {
            (raw as usize, false)
        };
        (bytes, throttled, self.denials(), self.dropped())
    }

    /// Never subtract across a concurrent transition into pressure tracking.
    #[inline]
    fn try_release_healthy(&self, bytes: u64) -> bool {
        let mut cur = self.packed_bytes.load(Ordering::Acquire);
        while cur & SLOW_PATH_BIT == 0 {
            if bytes == 0 {
                return true;
            }
            match self.packed_bytes.compare_exchange_weak(
                cur,
                cur - bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => cur = actual,
            }
        }
        false
    }

    /// Frame-only drains, write completion and unused tickets share one pressure
    /// transition. Sample current occupancy under the lock, not before waiting.
    #[inline]
    pub(super) fn release(&self, bytes: usize, frames: impl FnOnce() -> usize) {
        if self.try_release_healthy(bytes as u64) {
            return;
        }
        self.release_locked(bytes, frames);
    }

    fn release_locked(&self, bytes: usize, frames: impl FnOnce() -> usize) {
        let mut pressure = self.pressure.lock();
        // Reassert the gate: another slow operation may have cleared it while
        // we waited. Neither fast reservations nor refunds can now intervene.
        let prev = self.packed_bytes.fetch_or(SLOW_PATH_BIT, Ordering::AcqRel);
        let before = prev & BYTES_MASK;
        let after = before - bytes as u64;
        // Sample only the current count. Replaying an old pre-drain count
        // could resurrect an interval already settled by another observer.
        let cur_frames = frames();
        pressure.observe(Instant::now(), after as usize, cur_frames);
        let gate = if pressure.needs_slow_path() {
            SLOW_PATH_BIT
        } else {
            0
        };
        self.packed_bytes.store(after | gate, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn set_high_since_for_test(&self, at: Instant) {
        let mut pressure = self.pressure.lock();
        pressure.high_since = Some(at);
        self.packed_bytes.fetch_or(SLOW_PATH_BIT, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn is_throttled_for_test(&self) -> bool {
        self.pressure.lock().throttled
    }
}

pub(crate) fn charge(len: usize) -> usize {
    len.max(MIN_QUEUED_FRAME_BYTES)
}

struct Ticket<'a> {
    permits: mpsc::PermitIterator<'a, QueuedFrame>,
    usage: &'a ShardAccounting,
    tx: &'a mpsc::Sender<QueuedFrame>,
    bytes: usize,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let unused_frames = self.permits.len();
        if unused_frames == 0 && self.bytes == 0 {
            return;
        }
        if self.usage.try_release_healthy(self.bytes as u64) {
            // Healthy shard: normal field drop releases `self.permits` lock-free.
            return;
        }
        self.usage.release_locked(self.bytes, || {
            // Keep the tracked ticket refund and permit return in one transition.
            for _ in &mut self.permits {}
            self.tx.max_capacity().saturating_sub(self.tx.capacity())
        });
    }
}

impl DownstreamSender {
    fn reserve(
        &self,
        frames: usize,
        bytes: usize,
        control: bool,
    ) -> Result<Ticket<'_>, DownstreamSendError> {
        let permits = self.tx.try_reserve_many(frames).map_err(|err| {
            self.usage.denials.fetch_add(1, Ordering::Relaxed);
            match err {
                mpsc::error::TrySendError::Full(_) => DownstreamSendError::Full,
                mpsc::error::TrySendError::Closed(_) => DownstreamSendError::Closed,
            }
        })?;

        // Tokio has already deducted `frames` from `tx.capacity()`.
        let occupied_frames = self.occupied_frames();
        let req_bytes = bytes as u64;
        // Fast path requires strictly below BACKLOG_BYTES and within max_bytes.
        let fast_limit = (BACKLOG_BYTES as u64).min((self.max_bytes as u64).saturating_add(1));

        if occupied_frames < BACKLOG_FRAMES && req_bytes < fast_limit {
            let mut cur = self.usage.packed_bytes.load(Ordering::Acquire);
            loop {
                if (cur & SLOW_PATH_BIT) != 0 {
                    break;
                }
                let next = cur.saturating_add(req_bytes);
                if next >= fast_limit {
                    break;
                }
                match self.usage.packed_bytes.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        return Ok(Ticket {
                            permits,
                            usage: &self.usage,
                            tx: &self.tx,
                            bytes,
                        });
                    }
                    Err(actual) => cur = actual,
                }
            }
        }

        // Slow path: serialize pressure checks, grace timing, and idle-oversize
        // admission under `pressure`, blocking concurrent fast-path CAS via
        // `SLOW_PATH_BIT`.
        let mut pressure = self.usage.pressure.lock();
        let prev = self
            .usage
            .packed_bytes
            .fetch_or(SLOW_PATH_BIT, Ordering::AcqRel);
        let cur_bytes = (prev & BYTES_MASK) as usize;
        let occupied_frames = self.occupied_frames();
        let prev_frames = occupied_frames.saturating_sub(frames);
        pressure.observe_if_needed(cur_bytes, prev_frames);

        // A valid indivisible append (including its init) can exceed the byte
        // budget only on an empty shard. Frame limits always apply.
        if (!control && pressure.throttled)
            || (cur_bytes != 0 && bytes > self.max_bytes.saturating_sub(cur_bytes))
        {
            self.usage.denials.fetch_add(1, Ordering::Relaxed);
            let gate = if pressure.needs_slow_path() {
                SLOW_PATH_BIT
            } else {
                0
            };
            self.usage
                .packed_bytes
                .store((cur_bytes as u64) | gate, Ordering::Release);
            return Err(DownstreamSendError::Full);
        }

        let new_bytes = cur_bytes + bytes;
        pressure.observe_if_needed(new_bytes, occupied_frames);
        let gate = if pressure.needs_slow_path() {
            SLOW_PATH_BIT
        } else {
            0
        };
        self.usage
            .packed_bytes
            .store((new_bytes as u64) | gate, Ordering::Release);
        Ok(Ticket {
            permits,
            usage: &self.usage,
            tx: &self.tx,
            bytes,
        })
    }
}

/// Reserve the entire ordered fan-out before modifying the extent. On a
/// partial failure, dropping prior tickets releases both slots and bytes.
#[derive(Default)]
pub(crate) struct Fanout<'a> {
    tickets: SmallVec<[Ticket<'a>; 2]>,
}

impl<'a> Fanout<'a> {
    pub(crate) fn reserve(
        txs: &'a [DownstreamSender],
        frames: usize,
        bytes: usize,
        control: bool,
    ) -> Result<Self, DownstreamSendError> {
        let mut result = Self::default();
        for tx in txs {
            result.tickets.push(tx.reserve(frames, bytes, control)?);
        }
        Ok(result)
    }

    pub(crate) fn send(&mut self, frame: Frame) {
        let bytes = charge(frame.payload.as_ref().map_or(0, |p| p.len()));
        let mut frame = Some(frame);
        let n = self.tickets.len();
        for (index, ticket) in self.tickets.iter_mut().enumerate() {
            let permit = ticket.permits.next().expect("missing forward slot");
            let next_bytes = ticket
                .bytes
                .checked_sub(bytes)
                .expect("missing forward bytes");
            let frame = if index + 1 == n {
                frame.take().expect("missing frame")
            } else {
                frame.clone().expect("missing frame")
            };
            if ticket.tx.is_closed() {
                // Receiver already dropped; keep `bytes` on the ticket so Drop
                // refunds it cleanly instead of leaking into a closed channel.
                drop(permit);
                continue;
            }
            ticket.bytes = next_bytes;
            permit.send(QueuedFrame { frame, bytes });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, StreamId};

    #[test]
    fn first_mid_range_observation_settles_previous_frame_interval() {
        let start = Instant::now();
        for (elapsed, expired) in [
            (JITTER_GRACE - Duration::from_nanos(1), false),
            (JITTER_GRACE, true),
            (JITTER_GRACE + Duration::from_nanos(1), true),
        ] {
            let mut pressure = PressureState::default();
            pressure.observe(start, 0, BACKLOG_FRAMES);
            pressure.observe(start + elapsed, 0, BACKLOG_FRAMES - 1);
            assert_eq!(pressure.throttled, expired);
            assert_eq!(pressure.needs_slow_path(), expired);
            pressure.observe(start + 2 * JITTER_GRACE, 0, BACKLOG_FRAMES / 2 + 1);
            assert_eq!(pressure.throttled, expired);
            pressure.observe(start + 3 * JITTER_GRACE, 0, BACKLOG_FRAMES / 2);
            assert!(!pressure.needs_slow_path());
        }
    }

    async fn first_dequeue_with_observer(observe: impl FnOnce(&DownstreamSender)) {
        use super::super::{MAX_WRITEV_BATCH, WriteBatchGuard};

        let (tx, mut rx) = DownstreamSender::test_channel(4096);
        for _ in 0..BACKLOG_FRAMES {
            tx.try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                .unwrap();
        }
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        let first = rx.recv_raw().await.unwrap();
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES - 1);
        // Force the other observer to run after Tokio returns the first slot
        // but before the writer accounts for the batch. No scheduling race.
        observe(&tx);
        let mut pending = Vec::new();
        let guard = WriteBatchGuard::collect(&mut rx, first, &mut pending, MAX_WRITEV_BATCH);
        assert_eq!(tx.queued_bytes(), BACKLOG_FRAMES * charge(0));
        drop(guard);
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES - MAX_WRITEV_BATCH);
        assert!(matches!(
            tx.reserve(1, charge(0), false),
            Err(DownstreamSendError::Full)
        ));
        let first = rx.recv_raw().await.unwrap();
        drop(WriteBatchGuard::collect(
            &mut rx,
            first,
            &mut pending,
            MAX_WRITEV_BATCH,
        ));
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES / 2);
        assert!(tx.reserve(1, charge(0), false).is_ok());
        drop(rx);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[tokio::test]
    async fn first_dequeue_cannot_let_producer_restart_expired_grace() {
        first_dequeue_with_observer(|tx| {
            assert!(matches!(
                tx.reserve(1, charge(0), false),
                Err(DownstreamSendError::Full)
            ));
        })
        .await;
    }

    #[tokio::test]
    async fn first_dequeue_cannot_let_snapshot_erase_expired_grace() {
        first_dequeue_with_observer(|tx| {
            let (_, throttled, _, _) = tx.usage.snapshot(tx);
            assert!(throttled);
        })
        .await;
    }

    #[test]
    fn ticket_returns_permit_under_pressure_lock() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;
        use std::task::{Context, Wake, Waker};

        // Tokio wakes a queued permit waiter synchronously on slot return.
        // A nonblocking probe here distinguishes rollback inside the critical
        // section from locking only after releasing the permit (220a574).
        struct Probe {
            usage: Arc<ShardAccounting>,
            saw_lock: AtomicBool,
        }
        impl Wake for Probe {
            fn wake(self: Arc<Self>) {
                self.saw_lock
                    .store(self.usage.pressure.try_lock().is_none(), Ordering::Release);
            }
        }

        let (tx, _rx) = DownstreamSender::test_channel(BACKLOG_FRAMES);
        let held = tx
            .reserve(BACKLOG_FRAMES - 1, (BACKLOG_FRAMES - 1) * charge(0), false)
            .unwrap();
        let unused = tx.reserve(1, charge(0), false).unwrap();
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        let probe = Arc::new(Probe {
            usage: tx.usage.clone(),
            saw_lock: AtomicBool::new(false),
        });
        {
            let waker = Waker::from(probe.clone());
            let mut waiter = std::pin::pin!(tx.tx.reserve());
            assert!(
                waiter
                    .as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            drop(unused);
            assert!(
                probe.saw_lock.load(Ordering::Acquire),
                "permit returned outside pressure lock or waiter not woken"
            );
        }
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES - 1);
        assert!(tx.usage.is_throttled_for_test());
        drop(held);
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn jitter_resets_timer_and_recovery_requires_both_low_marks() {
        let start = Instant::now();
        let mut pressure = PressureState::default();
        let mut bytes = BACKLOG_BYTES;
        let mut frames = 0;

        pressure.observe(start, bytes, frames);
        pressure.observe(start + JITTER_GRACE / 2, bytes, frames);
        assert!(!pressure.throttled);
        bytes -= 1;
        pressure.observe(start + JITTER_GRACE / 2, bytes, frames);
        frames = BACKLOG_FRAMES;
        pressure.observe(start + JITTER_GRACE, bytes, frames);
        assert!(!pressure.throttled);
        pressure.observe(start + 2 * JITTER_GRACE, bytes, frames);
        assert!(pressure.throttled);
        frames = BACKLOG_FRAMES / 2;
        pressure.observe(start + 3 * JITTER_GRACE, bytes, frames);
        assert!(pressure.throttled);
        bytes = BACKLOG_BYTES / 2;
        pressure.observe(start + 4 * JITTER_GRACE, bytes, frames);
        assert!(!pressure.throttled);
        assert!(pressure.high_since.is_none());
    }

    #[test]
    fn writer_batch_release_observes_both_pressure_boundaries() {
        let (tx, mut rx) = DownstreamSender::test_channel(BACKLOG_FRAMES);
        for _ in 0..BACKLOG_FRAMES {
            tx.try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                .unwrap();
        }
        // The first release after grace expires latches pressure even though
        // the batch takes occupancy below the high mark. Only 512 reopens it.
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        let mut pending = Vec::new();
        for (batch, remaining) in [(256, 768), (255, 513), (1, 512)] {
            let first = rx.try_recv_raw().unwrap();
            let writer =
                super::super::WriteBatchGuard::collect(&mut rx, first, &mut pending, batch);
            assert_eq!(tx.occupied_frames(), remaining);
            assert_eq!(tx.queued_bytes(), (remaining + batch) * charge(0));
            assert_eq!(tx.reserve(1, charge(0), false).is_ok(), remaining == 512);
            drop(writer);
        }
        drop(rx);
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn expired_grace_blocks_healthy_refund_until_pressure_is_observed() {
        let (tx, _rx) = DownstreamSender::test_channel(4096);
        let remaining = tx.reserve(1, BACKLOG_BYTES * 3 / 4, false).unwrap();
        let refund = tx.reserve(1, BACKLOG_BYTES / 4, false).unwrap();
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        // A producer taking the lock before this refund must still see 8 MiB.
        assert!(!tx.usage.try_release_healthy(refund.bytes as u64));
        assert_eq!(tx.queued_bytes(), BACKLOG_BYTES);
        drop(refund);
        assert_eq!(tx.queued_bytes(), BACKLOG_BYTES * 3 / 4);
        assert!(matches!(
            tx.reserve(1, 64, false),
            Err(DownstreamSendError::Full)
        ));
        drop(remaining);
        assert!(tx.reserve(1, 64, false).is_ok());
    }

    #[test]
    fn expired_frame_grace_latches_on_unused_ticket_drop() {
        let (tx, mut rx) = DownstreamSender::test_channel(4096);
        for _ in 0..BACKLOG_FRAMES - 1 {
            tx.try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                .unwrap();
        }
        let unused = tx.reserve(1, charge(0), false).unwrap();
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES);
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);

        // Dropping the unused ticket must settle the tracked high interval
        // even though returning its permit leaves only 1,023 slots occupied.
        drop(unused);
        assert_eq!(tx.occupied_frames(), BACKLOG_FRAMES - 1);
        assert!(tx.usage.is_throttled_for_test());
        assert!(matches!(
            tx.reserve(1, charge(0), false),
            Err(DownstreamSendError::Full)
        ));

        // Draining down to BACKLOG_FRAMES / 2 reopens admission.
        let mut pending = Vec::new();
        while tx.occupied_frames() > BACKLOG_FRAMES / 2 {
            let need = tx.occupied_frames() - BACKLOG_FRAMES / 2;
            let first = rx.try_recv_raw().unwrap();
            let guard =
                super::super::WriteBatchGuard::collect(&mut rx, first, &mut pending, need.min(256));
            drop(guard);
        }
        assert!(!tx.usage.is_throttled_for_test());
        assert!(tx.reserve(1, charge(0), false).is_ok());
    }

    #[test]
    fn writer_counts_unpublished_permits_through_recovery() {
        let (tx, mut rx) = DownstreamSender::test_channel(4096);
        for _ in 0..BACKLOG_FRAMES - 1 {
            tx.try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                .unwrap();
        }
        let _reserved = tx.reserve(1, charge(0), false).unwrap();
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        let mut pending = Vec::new();
        for (count, left) in [(256, 768), (255, 513), (1, 512)] {
            let first = rx.try_recv_raw().unwrap();
            let guard = super::super::WriteBatchGuard::collect(&mut rx, first, &mut pending, count);
            assert_eq!(tx.occupied_frames(), left);
            assert_eq!(tx.usage.is_throttled_for_test(), left > 512);
            drop(guard);
            assert_eq!(rx.len(), left - 1);
            assert_eq!(tx.reserve(1, charge(0), false).is_ok(), left == 512);
        }
    }

    #[test]
    fn sustained_pressure_blocks_data_not_controls_and_refunds_on_drain() {
        let (tx, _rx) = DownstreamSender::test_channel(4096);
        let first = tx.reserve(1, BACKLOG_BYTES, false).unwrap();
        tx.usage
            .set_high_since_for_test(Instant::now() - JITTER_GRACE);
        assert!(matches!(
            tx.reserve(1, 64, false),
            Err(DownstreamSendError::Full)
        ));
        let control = tx.reserve(1, 64, true).unwrap();
        drop(first);
        assert!(!tx.usage.is_throttled_for_test());
        assert!(tx.reserve(1, 64, false).is_ok());
        drop(control);
        assert_eq!(tx.queued_bytes(), 0);
        assert_eq!(tx.tx.capacity(), 4096);
    }

    #[test]
    fn fanout_rolls_back_all_slots_and_bytes_and_preserves_writer_charge() {
        let (first, mut rx) = DownstreamSender::channel(2, 128);
        let (second, other) = DownstreamSender::channel(2, 128);
        let peers = [first, second];
        let busy = peers[1].reserve(1, 64, false).unwrap();
        assert!(Fanout::reserve(&peers, 2, 128, false).is_err());
        assert_eq!(peers[0].queued_bytes(), 0);
        assert_eq!(peers[0].tx.capacity(), 2);
        drop(busy);
        let mut reservation = Fanout::reserve(&peers, 2, 256, false).unwrap();
        reservation.send(Frame::system_tick(StreamId(1), Epoch(1)));
        drop(reservation);
        assert_eq!(peers[0].queued_bytes(), 64);
        let first = rx.try_recv_raw().unwrap();
        let writer = super::super::WriteBatchGuard::collect(&mut rx, first, &mut Vec::new(), 1);
        assert_eq!(peers[0].tx.capacity(), 2);
        assert!(peers[0].reserve(1, 128, false).is_err());
        drop(writer);
        assert_eq!(peers[0].queued_bytes(), 0);
        drop(other);
        assert!(matches!(
            Fanout::reserve(&peers, 1, 64, false),
            Err(DownstreamSendError::Closed)
        ));
        assert_eq!(peers[0].tx.capacity(), 2);
    }

    #[test]
    fn healthy_fast_path_stays_lock_free_and_reconciles_under_concurrency() {
        let (tx, mut rx) = DownstreamSender::test_channel(4096);
        let threads = 4;
        let per_thread = 1024;
        let barrier = std::sync::Barrier::new(threads + 1);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    barrier.wait();
                    for _ in 0..per_thread {
                        loop {
                            if tx
                                .try_send(Frame::system_tick(StreamId(1), Epoch(1)))
                                .is_ok()
                            {
                                break;
                            }
                            std::thread::yield_now();
                        }
                    }
                });
            }
            barrier.wait();
            let mut received = 0usize;
            let mut pending = Vec::new();
            while received < threads * per_thread {
                if let Ok(first) = rx.try_recv_raw() {
                    let _guard =
                        super::super::WriteBatchGuard::collect(&mut rx, first, &mut pending, 64);
                    received += pending.len();
                }
            }
        });
        assert_eq!(tx.queued_bytes(), 0);
        assert_eq!(tx.occupied_frames(), 0);
        assert_eq!(
            tx.usage.packed_bytes.load(Ordering::Acquire) & SLOW_PATH_BIT,
            0
        );
    }
}

#[cfg(test)]
#[test]
fn concurrent_admission_cannot_overbook_the_last_slot() {
    let (tx, _rx) = DownstreamSender::channel(1, 128);
    let start = std::sync::Barrier::new(8);
    let finish = std::sync::Barrier::new(8);
    let winners = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                let ticket = tx.reserve(1, 64, false);
                if ticket.is_ok() {
                    winners.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                finish.wait();
                drop(ticket);
            });
        }
    });
    assert_eq!(winners.into_inner(), 1);
    assert_eq!(tx.queued_bytes(), 0);
    assert_eq!(tx.tx.capacity(), 1);
}
