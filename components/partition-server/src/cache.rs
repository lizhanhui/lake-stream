use std::{
    collections::HashMap,
    future::Future,
    hash::Hash,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use slatedb_wal::slatedb::{
    Error as SlateError,
    db_cache::{
        CacheFetch, CacheLoader, CachedEntry, CachedKey, DEFAULT_BLOCK_CACHE_CAPACITY,
        DEFAULT_META_CACHE_CAPACITY, DbCache, SplitCache,
        moka::{MokaCache, MokaCacheOptions},
    },
};
use tokio::sync::watch;

type InFlightResult<V> = Result<V, String>;
type InFlightReceiver<V> = watch::Receiver<Option<InFlightResult<V>>>;

/// Generic single-flight deduplicator: concurrent callers for the same `K` share one
/// in-flight loader future; followers receive the leader's result without re-running it.
struct SingleFlight<K, V> {
    in_flight: Arc<Mutex<HashMap<K, InFlightReceiver<V>>>>,
}

impl<K, V> SingleFlight<K, V>
where
    K: Eq + Hash + Clone,
    V: Clone,
{
    fn new() -> Self {
        Self {
            in_flight: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    async fn run<F, Fut, E>(&self, key: K, loader: F) -> Result<(V, bool), E>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<V, E>>,
        E: std::fmt::Display + From<String>,
    {
        enum Role<V> {
            Leader(watch::Sender<Option<InFlightResult<V>>>),
            Follower(InFlightReceiver<V>),
        }

        let role = {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(rx) = map.get(&key) {
                Role::Follower(rx.clone())
            } else {
                let (tx, rx) = watch::channel(None);
                map.insert(key.clone(), rx);
                Role::Leader(tx)
            }
        };

        match role {
            Role::Follower(mut rx) => loop {
                if let Some(res) = rx.borrow().as_ref() {
                    return match res {
                        Ok(val) => Ok((val.clone(), true)),
                        Err(msg) => Err(E::from(msg.clone())),
                    };
                }
                if rx.changed().await.is_err() {
                    // Leader dropped/cancelled before publishing; fall back to loading directly.
                    let val = loader().await?;
                    return Ok((val, false));
                }
            },
            Role::Leader(tx) => {
                struct CleanupGuard<K: Eq + Hash, V> {
                    in_flight: Arc<Mutex<HashMap<K, InFlightReceiver<V>>>>,
                    key: K,
                }
                impl<K: Eq + Hash, V> Drop for CleanupGuard<K, V> {
                    fn drop(&mut self) {
                        let mut map = self
                            .in_flight
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        map.remove(&self.key);
                    }
                }
                let _guard = CleanupGuard {
                    in_flight: self.in_flight.clone(),
                    key,
                };

                match loader().await {
                    Ok(val) => {
                        let _ = tx.send(Some(Ok(val.clone())));
                        Ok((val, false))
                    }
                    Err(err) => {
                        let _ = tx.send(Some(Err(err.to_string())));
                        Err(err)
                    }
                }
            }
        }
    }
}

/// `DbCache` wrapper that deduplicates concurrent misses on the same `CachedKey`.
///
/// SlateDB's `MokaCache` does not override `DbCache::fetch_*`, so concurrent readers
/// missing on the same SST block, index, or filter each issue a duplicate object-store
/// `GET`. Wrapping the split `MokaCache` in `SingleFlightCache` ensures only one loader
/// runs per key while concurrent callers await its result and count as cache hits.
pub(crate) struct SingleFlightCache {
    inner: Arc<dyn DbCache>,
    flight: SingleFlight<CachedKey, CachedEntry>,
}

impl SingleFlightCache {
    /// Build a split block/meta `MokaCache` with SlateDB's default capacities wrapped
    /// in single-flight miss deduplication.
    pub(crate) fn default_split() -> Self {
        let block_opts = MokaCacheOptions {
            max_capacity: DEFAULT_BLOCK_CACHE_CAPACITY,
            time_to_live: None,
            time_to_idle: None,
        };
        let meta_opts = MokaCacheOptions {
            max_capacity: DEFAULT_META_CACHE_CAPACITY,
            time_to_live: None,
            time_to_idle: None,
        };
        let split = SplitCache::new()
            .with_block_cache(Some(Arc::new(MokaCache::new_with_opts(block_opts))))
            .with_meta_cache(Some(Arc::new(MokaCache::new_with_opts(meta_opts))))
            .build();
        Self::new(Arc::new(split))
    }

    pub(crate) fn new(inner: Arc<dyn DbCache>) -> Self {
        Self {
            inner,
            flight: SingleFlight::new(),
        }
    }

    async fn fetch_dedup(
        &self,
        existing: Option<CachedEntry>,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, SlateError> {
        if let Some(entry) = existing {
            return Ok(CacheFetch::hit(entry));
        }

        struct ErrWrap(SlateError);
        impl std::fmt::Display for ErrWrap {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }
        impl From<String> for ErrWrap {
            fn from(msg: String) -> Self {
                Self(SlateError::unavailable(msg))
            }
        }

        let inner = self.inner.clone();
        let insert_key = key.clone();
        let (entry, shared_hit) = self
            .flight
            .run(key, move || async move {
                let entry = loader().await.map_err(ErrWrap)?;
                inner.insert(insert_key, entry.clone()).await;
                Ok(entry)
            })
            .await
            .map_err(|e: ErrWrap| e.0)?;

        if shared_hit {
            Ok(CacheFetch::hit(entry))
        } else {
            Ok(CacheFetch::miss(entry))
        }
    }
}

#[async_trait]
impl DbCache for SingleFlightCache {
    async fn get_block(&self, key: &CachedKey) -> Result<Option<CachedEntry>, SlateError> {
        self.inner.get_block(key).await
    }

    async fn get_index(&self, key: &CachedKey) -> Result<Option<CachedEntry>, SlateError> {
        self.inner.get_index(key).await
    }

    async fn get_filter(&self, key: &CachedKey) -> Result<Option<CachedEntry>, SlateError> {
        self.inner.get_filter(key).await
    }

    async fn get_stats(&self, key: &CachedKey) -> Result<Option<CachedEntry>, SlateError> {
        self.inner.get_stats(key).await
    }

    async fn insert(&self, key: CachedKey, value: CachedEntry) {
        self.inner.insert(key, value).await;
    }

    async fn remove(&self, key: &CachedKey) {
        self.inner.remove(key).await;
    }

    fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }

    async fn close(&self) -> Result<(), SlateError> {
        self.inner.close().await
    }

    async fn flush_scope(&self, db_cache_id: u64) -> Result<(), SlateError> {
        self.inner.flush_scope(db_cache_id).await
    }

    async fn flush_to_disk(&self) -> Result<(), SlateError> {
        self.inner.flush_to_disk().await
    }

    async fn fetch_block(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, SlateError> {
        let existing = self.inner.get_block(&key).await?;
        self.fetch_dedup(existing, key, loader).await
    }

    async fn fetch_index(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, SlateError> {
        let existing = self.inner.get_index(&key).await?;
        self.fetch_dedup(existing, key, loader).await
    }

    async fn fetch_filter(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, SlateError> {
        let existing = self.inner.get_filter(&key).await?;
        self.fetch_dedup(existing, key, loader).await
    }

    async fn fetch_stats(
        &self,
        key: CachedKey,
        loader: CacheLoader,
    ) -> Result<CacheFetch, SlateError> {
        let existing = self.inner.get_stats(&key).await?;
        self.fetch_dedup(existing, key, loader).await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use tokio::sync::Barrier;

    use super::SingleFlight;

    #[tokio::test]
    async fn single_flight_deduplicates_concurrent_misses() {
        let flight: Arc<SingleFlight<u64, String>> = Arc::new(SingleFlight::new());
        let calls = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(16));

        let mut handles = Vec::with_capacity(16);
        for _ in 0..16 {
            let f = flight.clone();
            let calls = calls.clone();
            let b = barrier.clone();
            handles.push(tokio::spawn(async move {
                b.wait().await;
                f.run::<_, _, String>(42, || async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok("block-bytes".to_string())
                })
                .await
                .unwrap()
            }));
        }

        let mut misses = 0usize;
        let mut hits = 0usize;
        for h in handles {
            let (val, shared_hit) = h.await.unwrap();
            assert_eq!(val, "block-bytes");
            if shared_hit {
                hits += 1;
            } else {
                misses += 1;
            }
        }

        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(misses, 1);
        assert_eq!(hits, 15);
    }

    #[tokio::test]
    async fn single_flight_cleans_up_on_error_and_allows_retry() {
        let flight: Arc<SingleFlight<u64, String>> = Arc::new(SingleFlight::new());
        let err = flight
            .run::<_, _, String>(7, || async { Err("boom".to_string()) })
            .await
            .unwrap_err();
        assert_eq!(err, "boom");

        let (val, shared_hit) = flight
            .run::<_, _, String>(7, || async { Ok("recovered".to_string()) })
            .await
            .unwrap();
        assert_eq!(val, "recovered");
        assert!(!shared_hit);
    }
}
