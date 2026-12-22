//! Admission is per physical downstream shard, not per stream. A permit is not an ACK.
use std::sync::Arc;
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

#[derive(Debug, Default)]
pub(super) struct Usage {
    pub bytes: usize,
    pub frames: usize,
    high_since: Option<Instant>,
    pub throttled: bool,
    pub denials: u64,
    pub dropped: u64,
}

impl Usage {
    fn observe(&mut self, now: Instant) {
        if self.bytes <= BACKLOG_BYTES / 2 && self.frames <= BACKLOG_FRAMES / 2 {
            self.high_since = None;
            self.throttled = false;
        } else if self.bytes >= BACKLOG_BYTES || self.frames >= BACKLOG_FRAMES {
            let start = *self.high_since.get_or_insert(now);
            self.throttled |= now.saturating_duration_since(start) >= JITTER_GRACE;
        } else if !self.throttled {
            self.high_since = None;
        }
    }

    pub(super) fn refresh(&mut self) {
        if self.high_since.is_some() || self.bytes >= BACKLOG_BYTES || self.frames >= BACKLOG_FRAMES
        {
            self.observe(Instant::now());
        }
    }

    pub(super) fn release(&mut self, frames: usize, bytes: usize) {
        self.refresh();
        self.frames -= frames;
        self.bytes -= bytes;
        self.refresh();
    }

    #[cfg(test)]
    pub(super) fn set_high_since_for_test(&mut self, at: Instant) {
        self.high_since = Some(at);
    }
}

pub(crate) fn charge(len: usize) -> usize {
    len.max(MIN_QUEUED_FRAME_BYTES)
}

struct Ticket<'a> {
    permits: mpsc::PermitIterator<'a, QueuedFrame>,
    usage: &'a Arc<Mutex<Usage>>,
    bytes: usize,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        if self.bytes != 0 || self.permits.len() != 0 {
            self.usage.lock().release(self.permits.len(), self.bytes);
        }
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
            self.usage.lock().denials += 1;
            match err {
                mpsc::error::TrySendError::Full(_) => DownstreamSendError::Full,
                mpsc::error::TrySendError::Closed(_) => DownstreamSendError::Closed,
            }
        })?;
        let mut usage = self.usage.lock();
        usage.refresh();
        // A valid indivisible append (including its init) can exceed the byte
        // budget only on an empty shard. Frame limits always apply.
        if (!control && usage.throttled)
            || (usage.bytes != 0 && bytes > self.max_bytes.saturating_sub(usage.bytes))
        {
            usage.denials += 1;
            return Err(DownstreamSendError::Full);
        }
        usage.bytes += bytes;
        usage.frames += frames;
        usage.refresh();
        Ok(Ticket {
            permits,
            usage: &self.usage,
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
            ticket.bytes = ticket
                .bytes
                .checked_sub(bytes)
                .expect("missing forward bytes");
            let frame = if index + 1 == n {
                frame.take()
            } else {
                frame.clone()
            };
            permit.send(QueuedFrame {
                frame,
                bytes,
                usage: Arc::clone(ticket.usage),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{Epoch, StreamId};

    #[test]
    fn jitter_resets_timer_and_recovery_requires_both_low_marks() {
        let start = Instant::now();
        let mut usage = Usage {
            bytes: BACKLOG_BYTES,
            ..Default::default()
        };
        usage.observe(start);
        usage.observe(start + JITTER_GRACE / 2);
        assert!(!usage.throttled);
        usage.bytes -= 1;
        usage.observe(start + JITTER_GRACE / 2);
        usage.frames = BACKLOG_FRAMES;
        usage.observe(start + JITTER_GRACE);
        assert!(!usage.throttled);
        usage.observe(start + 2 * JITTER_GRACE);
        assert!(usage.throttled);
        usage.frames = BACKLOG_FRAMES / 2;
        usage.observe(start + 3 * JITTER_GRACE);
        assert!(usage.throttled);
        usage.bytes = BACKLOG_BYTES / 2;
        usage.observe(start + 4 * JITTER_GRACE);
        assert!(!usage.throttled);
        assert!(usage.high_since.is_none());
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
        tx.usage.lock().high_since = Some(Instant::now() - JITTER_GRACE);
        for (batch, remaining) in [(256, 768), (255, 513), (1, 512)] {
            let mut writer = super::super::WriteBatchGuard::new(&tx.usage);
            for _ in 0..batch {
                writer.take(rx.try_recv().unwrap());
            }
            writer.release_frames();
            assert_eq!(tx.usage.lock().frames, remaining);
            assert_eq!(tx.queued_bytes(), (remaining + batch) * charge(0));
            assert_eq!(tx.reserve(1, charge(0), false).is_ok(), remaining == 512);
        }
        drop(rx);
        assert_eq!(tx.usage.lock().frames, 0);
        assert_eq!(tx.queued_bytes(), 0);
    }

    #[test]
    fn sustained_pressure_blocks_data_not_controls_and_refunds_on_drain() {
        let (tx, _rx) = DownstreamSender::test_channel(4096);
        let first = tx.reserve(1, BACKLOG_BYTES, false).unwrap();
        tx.usage.lock().high_since = Some(Instant::now() - JITTER_GRACE);
        assert!(matches!(
            tx.reserve(1, 64, false),
            Err(DownstreamSendError::Full)
        ));
        let control = tx.reserve(1, 64, true).unwrap();
        drop(first);
        assert!(!tx.usage.lock().throttled);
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
        let mut writer = super::super::WriteBatchGuard::new(&peers[0].usage);
        writer.take(rx.try_recv().unwrap());
        writer.release_frames();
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
