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

/// Proof that the caller holds exclusive sequential execution rights for
/// `stream_id` on this Leader `StreamManagerStore`.
///
/// Internal `_locked` helpers accept `&StreamPermit` so nested re-locking on the
/// same `StreamId` is prevented at compile time.
pub struct StreamPermit {
    stream_id: StreamId,
    guard: Option<OwnedMutexGuard<()>>,
    shard: Arc<parking_lot::Mutex<ShardMap>>,
}

impl StreamPermit {
    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        // Release the async mutex and drop our `Arc` ref BEFORE checking
        // `strong_count == 0`, so we never remove an entry still held or
        // awaited by another task.
        drop(self.guard.take());
        let mut map = self.shard.lock();
        if map
            .get(&self.stream_id)
            .is_some_and(|weak| weak.strong_count() == 0)
        {
            map.remove(&self.stream_id);
        }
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

    /// Acquire exclusive sequential access for `stream_id`, awaiting any
    /// in-flight mutator on the same stream. Never blocks unrelated streams.
    pub async fn acquire(&self, stream_id: StreamId) -> StreamPermit {
        let shard = Arc::clone(self.shard_for(stream_id));
        let mutex = {
            let mut map = shard.lock();
            if let Some(existing) = map.get(&stream_id).and_then(Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(AsyncMutex::new(()));
                map.insert(stream_id, Arc::downgrade(&fresh));
                fresh
            }
        };
        let guard = mutex.lock_owned().await;
        StreamPermit {
            stream_id,
            guard: Some(guard),
            shard,
        }
    }

    /// Try to acquire exclusive sequential access for `stream_id` without
    /// waiting. Returns `None` immediately if the lock for `stream_id` is
    /// currently held (used by background `reconcile_sweep` to skip streams
    /// currently being driven by an active RPC).
    pub fn try_acquire(&self, stream_id: StreamId) -> Option<StreamPermit> {
        let shard = Arc::clone(self.shard_for(stream_id));
        let attempt = {
            let mutex = {
                let mut map = shard.lock();
                if let Some(existing) = map.get(&stream_id).and_then(Weak::upgrade) {
                    existing
                } else {
                    let fresh = Arc::new(AsyncMutex::new(()));
                    map.insert(stream_id, Arc::downgrade(&fresh));
                    fresh
                }
            };
            mutex.try_lock_owned()
        };
        match attempt {
            Ok(guard) => Some(StreamPermit {
                stream_id,
                guard: Some(guard),
                shard,
            }),
            Err(_) => {
                // `mutex` was moved into `try_lock_owned` and dropped before
                // returning `Err`, so `strong_count() == 0` accurately detects
                // a holder that dropped concurrently in this window.
                let mut map = shard.lock();
                if map
                    .get(&stream_id)
                    .is_some_and(|weak| weak.strong_count() == 0)
                {
                    map.remove(&stream_id);
                }
                None
            }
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
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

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
        // Subsequent acquire still works cleanly and leaves 0 entries after drop.
        let p = gate.acquire(StreamId(99)).await;
        assert_eq!(gate.active_entries(), 1);
        drop(p);
        assert_eq!(gate.active_entries(), 0);
    }
}
