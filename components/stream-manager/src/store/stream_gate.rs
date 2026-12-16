//! On-demand per-`StreamId` sequential serializer (`StreamGate`).
//!
//! Enforces strict single-writer execution per stream inside the active Leader
//! `StreamManagerStore` without cross-stream Head-of-Line blocking and with zero
//! retained memory for idle streams.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use common::types::StreamId;
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

const SHARD_COUNT: usize = 64;

type ShardMap = HashMap<StreamId, Weak<AsyncMutex<()>>>;

/// RAII cleanup guard shared between in-flight `acquire` futures, `try_acquire`,
/// and `StreamPermit`.
///
/// Must always be dropped **after** the caller's strong `Arc<AsyncMutex<()>>` /
/// `OwnedMutexGuard<()>` so that cancelling the last waiter or dropping the
/// final permit immediately prunes a dead `Weak` entry from `shard`.
struct ShardCleanup {
    stream_id: StreamId,
    shard: Arc<parking_lot::Mutex<ShardMap>>,
}

impl Drop for ShardCleanup {
    fn drop(&mut self) {
        let mut map = self.shard.lock();
        if map
            .get(&self.stream_id)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            map.remove(&self.stream_id);
        }
    }
}

/// Proof that the caller holds exclusive sequential execution rights for
/// `stream_id` on this Leader `StreamManagerStore`.
///
/// Internal `_locked` helpers accept `&StreamPermit` so nested re-locking on the
/// same `StreamId` is prevented at compile time.
pub struct StreamPermit {
    stream_id: StreamId,
    // Rust drops struct fields in declaration order: `_guard` MUST precede
    // `_cleanup` so the strong `Arc` inside `OwnedMutexGuard` is released
    // before `ShardCleanup::drop` checks `weak.strong_count() == 0`.
    _guard: OwnedMutexGuard<()>,
    _cleanup: ShardCleanup,
}

impl StreamPermit {
    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }
}

/// 64-shard keyed async mutex table serializing mutating lifecycle operations
/// per [`StreamId`].
#[derive(Clone)]
pub struct StreamGate {
    shards: Arc<[Arc<parking_lot::Mutex<ShardMap>>; SHARD_COUNT]>,
}

impl Default for StreamGate {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamGate {
    pub fn new() -> Self {
        let shards = std::array::from_fn(|_| Arc::new(parking_lot::Mutex::new(HashMap::new())));
        Self {
            shards: Arc::new(shards),
        }
    }

    #[inline]
    fn shard_for(&self, stream_id: StreamId) -> &Arc<parking_lot::Mutex<ShardMap>> {
        &self.shards[(stream_id.0 as usize) & (SHARD_COUNT - 1)]
    }

    fn get_or_insert_mutex(
        shard: &Arc<parking_lot::Mutex<ShardMap>>,
        stream_id: StreamId,
    ) -> Arc<AsyncMutex<()>> {
        let mut map = shard.lock();
        if let Some(existing) = map.get(&stream_id).and_then(Weak::upgrade) {
            existing
        } else {
            let fresh = Arc::new(AsyncMutex::new(()));
            map.insert(stream_id, Arc::downgrade(&fresh));
            fresh
        }
    }

    /// Acquire exclusive sequential access for `stream_id`, awaiting any
    /// in-flight mutator on the same stream. Never blocks unrelated streams.
    pub async fn acquire(&self, stream_id: StreamId) -> StreamPermit {
        let shard = Arc::clone(self.shard_for(stream_id));
        // Declare `cleanup` BEFORE `mutex` so reverse local drop order on
        // future cancellation drops `mutex` (and `lock_owned`'s strong `Arc`)
        // before `cleanup` inspects `weak.strong_count() == 0`.
        let cleanup = ShardCleanup {
            stream_id,
            shard: Arc::clone(&shard),
        };
        let mutex = Self::get_or_insert_mutex(&shard, stream_id);
        let guard = mutex.lock_owned().await;
        StreamPermit {
            stream_id,
            _guard: guard,
            _cleanup: cleanup,
        }
    }

    /// Try to acquire exclusive sequential access for `stream_id` without
    /// waiting. Returns `None` immediately if the lock for `stream_id` is
    /// currently held (used by background `reconcile_sweep` to skip streams
    /// currently being driven by an active RPC).
    pub fn try_acquire(&self, stream_id: StreamId) -> Option<StreamPermit> {
        let shard = Arc::clone(self.shard_for(stream_id));
        let cleanup = ShardCleanup {
            stream_id,
            shard: Arc::clone(&shard),
        };
        let mutex = Self::get_or_insert_mutex(&shard, stream_id);
        // `try_lock_owned(self: Arc<Self>)` consumes `mutex` and drops it on
        // `Err`, after which `cleanup` drops on return and prunes any dead entry.
        match mutex.try_lock_owned() {
            Ok(guard) => Some(StreamPermit {
                stream_id,
                _guard: guard,
                _cleanup: cleanup,
            }),
            Err(_) => None,
        }
    }

    /// Number of currently tracked entries across all shards (for tests/metrics).
    #[cfg(test)]
    pub fn active_entries(&self) -> usize {
        self.shards.iter().map(|s| s.lock().len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use futures_util::task::noop_waker;

    use super::*;

    #[tokio::test]
    async fn same_stream_operations_serialize_strictly() {
        let gate = StreamGate::new();
        let active = Arc::new(AtomicUsize::new(0));
        let max_concurrent = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..8 {
            let g = gate.clone();
            let act = Arc::clone(&active);
            let max = Arc::clone(&max_concurrent);
            handles.push(tokio::spawn(async move {
                let permit = g.acquire(StreamId(42)).await;
                assert_eq!(permit.stream_id(), StreamId(42));
                let cur = act.fetch_add(1, Ordering::SeqCst) + 1;
                max.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(5)).await;
                act.fetch_sub(1, Ordering::SeqCst);
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(max_concurrent.load(Ordering::SeqCst), 1);
        assert_eq!(gate.active_entries(), 0);
    }

    #[tokio::test]
    async fn distinct_streams_run_in_parallel_without_hol_blocking() {
        let gate = StreamGate::new();
        // Hold stream 1 (same shard as stream 65!) while stream 65 runs freely.
        let p1 = gate.acquire(StreamId(1)).await;
        let p65 = tokio::time::timeout(Duration::from_millis(50), gate.acquire(StreamId(65)))
            .await
            .expect("distinct stream in same shard must not be blocked");
        assert_eq!(gate.active_entries(), 2);
        drop(p65);
        assert_eq!(gate.active_entries(), 1);
        drop(p1);
        assert_eq!(gate.active_entries(), 0);
    }

    #[tokio::test]
    async fn try_acquire_skips_busy_stream_and_succeeds_after_drop() {
        let gate = StreamGate::new();
        let permit = gate.acquire(StreamId(7)).await;
        assert!(gate.try_acquire(StreamId(7)).is_none());
        assert!(gate.try_acquire(StreamId(8)).is_some());
        drop(permit);
        let p2 = gate
            .try_acquire(StreamId(7))
            .expect("try_acquire must succeed once previous permit drops");
        drop(p2);
        assert_eq!(gate.active_entries(), 0);
    }

    #[tokio::test]
    async fn try_acquire_failure_and_concurrent_drop_leaves_zero_entries() {
        let gate = StreamGate::new();
        for _ in 0..64 {
            let permit = gate.acquire(StreamId(99)).await;
            let g_try = gate.clone();
            let dropper = tokio::spawn(async move {
                tokio::task::yield_now().await;
                drop(permit);
            });
            let _ = g_try.try_acquire(StreamId(99));
            dropper.await.unwrap();
            assert_eq!(gate.active_entries(), 0);
        }
        let p = gate.acquire(StreamId(99)).await;
        assert_eq!(gate.active_entries(), 1);
        drop(p);
        assert_eq!(gate.active_entries(), 0);
    }

    /// P3-1 regression: cancelling the last waiting `acquire` future after the
    /// holder drops (without polling the waiter again) must immediately prune
    /// the dead `Weak` entry from the shard.
    #[tokio::test]
    async fn cancelled_last_waiter_prunes_dead_shard_entry() {
        let gate = StreamGate::new();
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        for sid in 1u32..=128 {
            let holder = gate.acquire(StreamId(sid)).await;
            let mut waiter = Box::pin(gate.acquire(StreamId(sid)));
            assert!(
                matches!(waiter.as_mut().poll(&mut cx), Poll::Pending),
                "waiter must be Pending while holder owns permit"
            );
            // Holder drops while waiter still holds a strong Arc, then waiter
            // is cancelled without ever being polled again.
            drop(holder);
            drop(waiter);
            assert_eq!(
                gate.active_entries(),
                0,
                "cancelled last waiter for stream {sid} must not leak dead Weak"
            );
        }
    }
}
