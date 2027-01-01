//! Bounded `Scan::Range` and parallel shard fan-out helpers for `NS_INDEX = 6`.

use std::future::Future;

use broker_core::errors::{BrokerError, InternalSnafu};
use bytes::Bytes;
use partition_client::{Error as KvError, Key, PageLimit, PartitionClient, Query, Record, Scan};
use tokio::task::JoinSet;

use crate::client_hash::INDEX_SHARD_COUNT;

use super::{IndexStore, MAX_STALE_CURSOR_RESTARTS, NS_INDEX};

/// Maximum concurrent per-shard `Scan::Range` RPCs issued by one fan-out helper.
pub const SHARD_SCAN_CONCURRENCY: usize = 4;

impl IndexStore {
    /// Execute `f(store, shard)` across all `0..INDEX_SHARD_COUNT` shards with bounded concurrency.
    ///
    /// **Fail-closed:** if any shard returns `Err`, aborts remaining in-flight tasks and returns
    /// that error. Results are returned sorted by shard index `0..INDEX_SHARD_COUNT`.
    pub(super) async fn for_each_shard<T, F, Fut>(&self, f: F) -> Result<Vec<(u8, T)>, BrokerError>
    where
        T: Send + 'static,
        F: Fn(IndexStore, u8) -> Fut,
        Fut: Future<Output = Result<T, BrokerError>> + Send + 'static,
    {
        let mut set: JoinSet<(u8, Result<T, BrokerError>)> = JoinSet::new();
        let mut results = Vec::with_capacity(INDEX_SHARD_COUNT as usize);

        for shard in 0..INDEX_SHARD_COUNT {
            if set.len() >= SHARD_SCAN_CONCURRENCY {
                match set.join_next().await {
                    Some(Ok((s, Ok(val)))) => results.push((s, val)),
                    Some(Ok((_, Err(e)))) => return Err(e),
                    Some(Err(e)) if e.is_cancelled() => {
                        return Err(partition_client::UnavailableSnafu.build().into());
                    }
                    Some(Err(e)) => {
                        return InternalSnafu {
                            message: format!("NS_INDEX shard scan task panicked: {e}"),
                        }
                        .fail();
                    }
                    None => {}
                }
            }
            let fut = f(self.clone(), shard);
            set.spawn(async move { (shard, fut.await) });
        }

        while let Some(joined) = set.join_next().await {
            match joined {
                Ok((s, Ok(val))) => results.push((s, val)),
                Ok((_, Err(e))) => return Err(e),
                Err(e) if e.is_cancelled() => {
                    return Err(partition_client::UnavailableSnafu.build().into());
                }
                Err(e) => {
                    return InternalSnafu {
                        message: format!("NS_INDEX shard scan task panicked: {e}"),
                    }
                    .fail();
                }
            }
        }

        results.sort_unstable_by_key(|(s, _)| *s);
        Ok(results)
    }

    pub(super) async fn scan_range_bounded(
        &self,
        kv: &PartitionClient,
        start: Bytes,
        end: Bytes,
        max_items: usize,
    ) -> Result<Vec<(Key, Record)>, BrokerError> {
        if start >= end || max_items == 0 {
            return Ok(Vec::new());
        }
        let mut out = Vec::with_capacity(max_items.min(256));
        let mut cur_start = start;
        let mut cursor = None;
        let mut restarts = 0usize;
        let mut last_key: Option<Key> = None;

        while out.len() < max_items && cur_start < end {
            let remaining = (max_items - out.len()).min(1024);
            let query = Query {
                table: self.table,
                scan: Scan::Range {
                    namespace: NS_INDEX,
                    start: cur_start.clone(),
                    end: end.clone(),
                },
            };
            let limit = PageLimit {
                items: remaining,
                bytes: 2 * 1024 * 1024,
            };
            match kv.scan(query, limit, cursor.take()).await {
                Ok(page) => {
                    for (k, rec) in page.rows {
                        if last_key.as_ref().is_some_and(|prev| k <= *prev) {
                            continue;
                        }
                        last_key = Some(k.clone());
                        out.push((k, rec));
                        if out.len() >= max_items {
                            return Ok(out);
                        }
                    }
                    match page.next {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                Err(KvError::StaleCursor { .. }) => {
                    restarts += 1;
                    if restarts > MAX_STALE_CURSOR_RESTARTS {
                        return Err(partition_client::StaleCursorSnafu.build().into());
                    }
                    cursor = None;
                    if let Some(prev) = &last_key {
                        // Restart inclusively at the last partition key; `last_key` skips seen rows.
                        cur_start = prev.partition.key.clone();
                    }
                }
                Err(e) => return Err(e.into()),
            }
        }
        Ok(out)
    }
}
