//! Lock-free shard-targeted event coalescing signals for `NS_INDEX = 6` background loops.
//!
//! - [`ShardSignal`]: packs all 30 `NS_INDEX` shards into a single `AtomicU32` dirty bitmask
//!   plus a `tokio::sync::Notify`, merging bursts of immediate work (`Ready`, `Cleanup`, `Purge`)
//!   into one targeted `Scan::Range` RPC per dirty shard.
//! - [`DeadlineSignal`]: tracks the earliest due timestamp (`AtomicU64`, `u64::MAX` = unarmed)
//!   per shard for future-dated queues (`Waiting` Wills, session `Expiry`), merging thousands of
//!   deadlines on the same shard into one wake-up at `min(due_at_ms)`.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::Notify;
use tokio::time;

use crate::client_hash::{INDEX_SHARD_COUNT, index_shard};

const _: () = assert!(
    INDEX_SHARD_COUNT <= 32,
    "ShardSignal bitmask assumes INDEX_SHARD_COUNT <= 32"
);

const MAX_LOCAL_DEADLINE_SLEEP_MS: u64 = 60_000;

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Lock-free 30-bit dirty-shard bitmask with zero-lost-wakeup notification.
#[derive(Default)]
pub(super) struct ShardSignal {
    dirty_mask: AtomicU32,
    notify: Notify,
}

impl ShardSignal {
    #[inline]
    pub(super) fn mark_shard(&self, shard: u8) {
        debug_assert!(shard < INDEX_SHARD_COUNT, "invalid shard {shard}");
        self.dirty_mask.fetch_or(1u32 << shard, Ordering::Release);
        self.notify.notify_one();
    }

    #[inline]
    pub(super) fn mark_client(&self, client_id: &str) {
        self.mark_shard(index_shard(client_id));
    }

    /// Re-arm a shard whose scan hit a full page or transient error.
    #[inline]
    pub(super) fn rearm_shard(&self, shard: u8) {
        self.mark_shard(shard);
    }

    /// Atomically drain all currently dirty shards in ascending shard order.
    pub(super) fn take_shards(&self) -> Vec<u8> {
        let mut mask = self.dirty_mask.swap(0, Ordering::AcqRel);
        if mask == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(mask.count_ones() as usize);
        while mask != 0 {
            let s = mask.trailing_zeros() as u8;
            if s < INDEX_SHARD_COUNT {
                out.push(s);
            }
            mask &= mask - 1;
        }
        out
    }

    /// Suspend until at least one shard bit is set, without losing concurrent notifications.
    pub(super) async fn wait_dirty(&self) {
        loop {
            let fut = self.notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.dirty_mask.load(Ordering::Acquire) != 0 {
                return;
            }
            fut.await;
            if self.dirty_mask.load(Ordering::Acquire) != 0 {
                return;
            }
        }
    }
}

/// Lock-free per-shard earliest-deadline tracker for future-dated queues (`Waiting`, `Expiry`).
pub(super) struct DeadlineSignal {
    earliest_ms: [AtomicU64; INDEX_SHARD_COUNT as usize],
    notify: Notify,
}

impl Default for DeadlineSignal {
    fn default() -> Self {
        Self {
            earliest_ms: std::array::from_fn(|_| AtomicU64::new(u64::MAX)),
            notify: Notify::new(),
        }
    }
}

impl DeadlineSignal {
    /// Record a deadline on `shard`, waking the sleeper only if it precedes the current earliest.
    #[inline]
    pub(super) fn arm_shard(&self, shard: u8, due_at_ms: u64) {
        debug_assert!(shard < INDEX_SHARD_COUNT, "invalid shard {shard}");
        let prev = self.earliest_ms[shard as usize].fetch_min(due_at_ms, Ordering::AcqRel);
        if due_at_ms < prev {
            self.notify.notify_one();
        }
    }

    #[inline]
    pub(super) fn arm_client(&self, client_id: &str, due_at_ms: u64) {
        self.arm_shard(index_shard(client_id), due_at_ms);
    }

    /// Return the minimum armed deadline across all shards, or `None` if all are unarmed.
    pub(super) fn next_earliest_ms(&self) -> Option<u64> {
        let mut best = u64::MAX;
        for slot in &self.earliest_ms {
            best = best.min(slot.load(Ordering::Acquire));
        }
        (best != u64::MAX).then_some(best)
    }

    /// Atomically claim and return every shard whose armed deadline is `<= now_ms`.
    pub(super) fn take_due_shards(&self, now_ms: u64) -> Vec<u8> {
        let mut out = Vec::new();
        for (idx, slot) in self.earliest_ms.iter().enumerate() {
            let mut cur = slot.load(Ordering::Acquire);
            while cur <= now_ms {
                match slot.compare_exchange(cur, u64::MAX, Ordering::AcqRel, Ordering::Acquire) {
                    Ok(_) => {
                        out.push(idx as u8);
                        break;
                    }
                    Err(actual) => cur = actual,
                }
            }
        }
        out
    }

    /// Reset all armed deadlines (e.g. when the broker loses registration liveness).
    pub(super) fn clear(&self) {
        for slot in &self.earliest_ms {
            slot.store(u64::MAX, Ordering::Release);
        }
    }

    /// Suspend until the earliest armed deadline is locally reached (recalculating immediately
    /// if an earlier deadline is armed while sleeping). Callers still verify against the
    /// authoritative cluster clock (`will_now_ms`) before scanning.
    pub(super) async fn wait_until_due(&self) {
        loop {
            let fut = self.notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();

            let Some(min_ms) = self.next_earliest_ms() else {
                fut.await;
                continue;
            };
            let local_now = unix_now_ms();
            if min_ms <= local_now {
                return;
            }
            let delay_ms = (min_ms - local_now).min(MAX_LOCAL_DEADLINE_SLEEP_MS);
            tokio::select! {
                _ = time::sleep(Duration::from_millis(delay_ms)) => {
                    if self.next_earliest_ms().is_some_and(|m| m <= unix_now_ms()) {
                        return;
                    }
                }
                _ = &mut fut => continue,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn shard_signal_coalesces_bursts_and_rearms_cleanly() {
        let sig = ShardSignal::default();
        assert!(sig.take_shards().is_empty());

        for _ in 0..100 {
            sig.mark_shard(14);
        }
        sig.mark_shard(2);
        sig.mark_shard(29);
        sig.mark_client("device-000001");

        let mut expected = vec![2, 14, 29, index_shard("device-000001")];
        expected.sort_unstable();
        expected.dedup();
        assert_eq!(sig.take_shards(), expected);
        assert!(sig.take_shards().is_empty());

        sig.rearm_shard(7);
        assert_eq!(sig.take_shards(), vec![7]);
    }

    #[tokio::test]
    async fn shard_signal_wait_dirty_does_not_miss_preexisting_or_concurrent_marks() {
        let sig = Arc::new(ShardSignal::default());
        sig.mark_shard(5);
        time::timeout(Duration::from_millis(200), sig.wait_dirty())
            .await
            .expect("preexisting dirty bit must wake immediately");
        assert_eq!(sig.take_shards(), vec![5]);

        let sig_c = Arc::clone(&sig);
        let waiter = tokio::spawn(async move {
            sig_c.wait_dirty().await;
            sig_c.take_shards()
        });
        tokio::task::yield_now().await;
        sig.mark_shard(19);
        let shards = time::timeout(Duration::from_millis(500), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(shards, vec![19]);
    }

    #[test]
    fn deadline_signal_merges_to_earliest_and_claims_only_due_shards() {
        let sig = DeadlineSignal::default();
        assert_eq!(sig.next_earliest_ms(), None);

        sig.arm_shard(4, 5_000);
        sig.arm_shard(4, 8_000); // later -> ignored
        sig.arm_shard(4, 3_000); // earlier -> wins
        sig.arm_shard(12, 6_000);
        assert_eq!(sig.next_earliest_ms(), Some(3_000));

        assert!(sig.take_due_shards(2_999).is_empty());
        assert_eq!(sig.take_due_shards(3_000), vec![4]);
        assert_eq!(sig.next_earliest_ms(), Some(6_000));
        assert_eq!(sig.take_due_shards(6_500), vec![12]);
        assert_eq!(sig.next_earliest_ms(), None);
    }

    #[tokio::test]
    async fn deadline_signal_wakes_early_when_sooner_deadline_is_armed() {
        let sig = Arc::new(DeadlineSignal::default());
        let now = unix_now_ms();
        sig.arm_shard(1, now + 60_000);

        let sig_c = Arc::clone(&sig);
        let waiter = tokio::spawn(async move {
            sig_c.wait_until_due().await;
        });
        tokio::task::yield_now().await;
        sig.arm_shard(2, now + 30);

        time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("sooner deadline must preempt long sleep")
            .unwrap();
        assert_eq!(sig.take_due_shards(unix_now_ms() + 10), vec![2]);
    }
}
