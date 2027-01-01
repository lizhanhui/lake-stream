use std::time::{Duration, Instant};

use bytes::Bytes;
use common::errors::{
    EpochStaleSnafu, InternalSnafu, InvalidFrameSnafu, NetworkSnafu, StorageError,
};
use common::types::StreamId;
use tokio::sync::oneshot;

use super::ClusterClient;
use crate::{AppendBatchResult, AppendEntryInput, AppendResult};

impl ClusterClient {
    /// Append a stride-1 record (`offset_span = 1`, `timestamp_ms = 0`) to `stream_id`.
    ///
    /// Intended for [`common::types::TimestampType::LogAppendTime`] streams (where the Primary stamps
    /// monotonic server time). On [`common::types::TimestampType::CreateTime`] streams this persists
    /// Unix epoch `0`; use [`Self::append_entry`] with an explicit timestamp instead.
    pub async fn append(
        &self,
        stream_id: StreamId,
        payload: Bytes,
    ) -> Result<AppendResult, StorageError> {
        self.append_entry(stream_id, payload, 1, 0).await
    }

    /// Append a variable-stride entry (`offset_span >= 1`) to `stream_id`, automatically
    /// routing to the cached Primary ExtentNode and refreshing/retrying on epoch or topology
    /// changes.
    ///
    /// **Delivery semantics:** Plain appends (`append` / `append_entry`) use
    /// `EntrySequence::NONE` and retry on network failures, providing **at-least-once**
    /// delivery (a response lost after commit on the Primary can produce a duplicate
    /// entry upon retry). Callers requiring **exactly-once** idempotent deduplication
    /// across retries and failovers should supply monotonic per-producer
    /// [`common::types::EntrySequence`] metadata via [`Self::append_entries`].
    ///
    /// Timestamp behavior is governed by the stream's [`common::types::TimestampType`]:
    /// - [`common::types::TimestampType::LogAppendTime`]: Primary stamps monotonic server time (ignoring `timestamp_ms`).
    /// - [`common::types::TimestampType::CreateTime`]: Primary stores `timestamp_ms` verbatim (including `0`).
    pub async fn append_entry(
        &self,
        stream_id: StreamId,
        payload: Bytes,
        offset_span: u32,
        timestamp_ms: u64,
    ) -> Result<AppendResult, StorageError> {
        if offset_span == 0 {
            return Err(InvalidFrameSnafu {
                message: "append_entry requires offset_span >= 1",
            }
            .build());
        }
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;
        let mut recovery_sm_deadline: Option<Instant> = None;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None if attempt == 0 => {
                    // Cold initial route discovery uses its own budget so a
                    // subsequent slow EN timeout does not starve SM recovery.
                    let dl = Instant::now() + self.request_timeout;
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
                None => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .seal_and_update_route_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                    continue;
                }
            };

            match en
                .append_entry(
                    stream_id,
                    route.epoch,
                    payload.clone(),
                    offset_span,
                    timestamp_ms,
                )
                .await
            {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    // Either SM already moved the stream to a newer epoch/primary, or the
                    // Primary restarted in-place with empty volatile state. Refresh route
                    // from SM first; if SM confirms the stream doesn't exist, propagate
                    // UnknownStream immediately. If SM still points at the same
                    // (epoch, primary), trigger sm.seal() to recover from volatile state loss.
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let mut seal_err = None;
                    match self.try_refresh_route_by_deadline(stream_id, dl).await {
                        Ok(Some(refreshed))
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(Some(_)) | Ok(None) => {
                            let (advanced, err) = self
                                .seal_and_update_route_by_deadline(stream_id, &route, dl)
                                .await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(sm_err) => {
                            self.routes.lock().await.remove(&stream_id);
                            seal_err = Some(sm_err);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(
                    e @ (StorageError::EpochSealed { .. }
                    | StorageError::SealRequired { .. }
                    | StorageError::ReplicationTimeout { .. }),
                ) => {
                    // Connection is healthy. Describe first: a successor published
                    // within a few milliseconds (e.g. by HealReplica on QuorumTimeout)
                    // is used directly, and only a route that stays put pays for sm.seal() (#10).
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(StorageError::Network { .. }) => {
                    // Refresh route first: if SM already moved the stream to a new epoch/primary,
                    // switch cleanly without triggering a false sm.seal() storm (#10).
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let refreshed = self.refresh_route_by_deadline(stream_id, dl).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client_if(&route.primary_addr, &en)
                        .await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else if Instant::now() < dl {
                        let (advanced, err) = self
                            .seal_and_update_route_by_deadline(stream_id, &route, dl)
                            .await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!("append to {} failed, retrying", route.primary_addr),
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }

    /// Append a batch of stride-1 records (`offset_span = 1`, `timestamp_ms = 0`) to
    /// `stream_id` in a single `AppendBatch` RPC, automatically routing to the cached
    /// Primary ExtentNode and refreshing/retrying on epoch or topology changes.
    ///
    /// Intended for [`common::types::TimestampType::LogAppendTime`] streams. On
    /// [`common::types::TimestampType::CreateTime`] streams this persists Unix epoch `0`;
    /// use [`Self::append_entries`] with explicit timestamps instead.
    pub async fn append_batch(
        &self,
        stream_id: StreamId,
        payloads: &[Bytes],
    ) -> Result<AppendBatchResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;
        let mut recovery_sm_deadline: Option<Instant> = None;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None if attempt == 0 => {
                    let dl = Instant::now() + self.request_timeout;
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
                None => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .seal_and_update_route_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                    continue;
                }
            };

            match en.append_batch(stream_id, route.epoch, payloads).await {
                Ok(res) => return Ok(res),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    // Either SM already moved the stream to a newer epoch/primary, or the
                    // Primary restarted in-place with empty volatile state. Refresh route
                    // from SM first; if SM confirms the stream doesn't exist, propagate
                    // UnknownStream immediately. If SM still points at the same
                    // (epoch, primary), trigger sm.seal() to recover from volatile state loss.
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let mut seal_err = None;
                    match self.try_refresh_route_by_deadline(stream_id, dl).await {
                        Ok(Some(refreshed))
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(Some(_)) | Ok(None) => {
                            let (advanced, err) = self
                                .seal_and_update_route_by_deadline(stream_id, &route, dl)
                                .await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(sm_err) => {
                            self.routes.lock().await.remove(&stream_id);
                            seal_err = Some(sm_err);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(
                    e @ (StorageError::EpochSealed { .. }
                    | StorageError::SealRequired { .. }
                    | StorageError::ReplicationTimeout { .. }),
                ) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(StorageError::Network { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let refreshed = self.refresh_route_by_deadline(stream_id, dl).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client_if(&route.primary_addr, &en)
                        .await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else if Instant::now() < dl {
                        let (advanced, err) = self
                            .seal_and_update_route_by_deadline(stream_id, &route, dl)
                            .await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!(
                                "append_batch to {} failed, retrying",
                                route.primary_addr
                            ),
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append_batch failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }

    /// Append one bounded unit of variable-stride entries (never split across extents), notifying `on_enqueued`
    /// immediately after the first attempt's append frame enters `StreamClient`'s FIFO
    /// TCP writer channel (so pipelined Kafka `ProduceRequest`s preserve strict arrival order
    /// without waiting for quorum ACKs).
    pub async fn append_entries(
        &self,
        stream_id: StreamId,
        entries: &[AppendEntryInput],
        on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        self.append_entries_with_writer_token(stream_id, entries, 0, on_enqueued)
            .await
    }

    /// Append entries carrying a fixed managed-WAL `writer_token` (`0` for ordinary streams).
    /// Ordinary EN failovers refresh routes while resending the exact same `writer_token`;
    /// `StorageError::WriterFenced` fails immediately without refreshing or sealing.
    pub async fn append_entries_with_writer_token(
        &self,
        stream_id: StreamId,
        entries: &[AppendEntryInput],
        writer_token: u64,
        mut on_enqueued: Option<oneshot::Sender<()>>,
    ) -> Result<AppendBatchResult, StorageError> {
        const MAX_ATTEMPTS: usize = 5;
        let mut last_err = None;
        let mut skip_next_backoff = false;
        let mut recovery_sm_deadline: Option<Instant> = None;

        for attempt in 0..MAX_ATTEMPTS {
            if attempt > 0 && !skip_next_backoff {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            skip_next_backoff = false;
            let cached_route = self.routes.lock().await.get(&stream_id).cloned();
            let route = match cached_route {
                Some(r) => r,
                None if attempt == 0 => {
                    let dl = Instant::now() + self.request_timeout;
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
                None => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    self.refresh_route_wait_ready_by_deadline(stream_id, dl)
                        .await?
                }
            };
            let en = match self.get_extent_node_client(&route.primary_addr).await {
                Ok(c) => c,
                Err(e) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .seal_and_update_route_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                    continue;
                }
            };

            match en
                .append_entries_with_writer_token(
                    stream_id,
                    route.epoch,
                    entries,
                    writer_token,
                    on_enqueued.take(),
                )
                .await
            {
                Ok(res) => return Ok(res),
                Err(e @ StorageError::WriterFenced { .. }) => return Err(e),
                Err(StorageError::NotPrimary { .. }) | Err(StorageError::EpochStale { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        EpochStaleSnafu {
                            stream_id,
                            epoch: route.epoch,
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e @ StorageError::UnknownStream { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let mut seal_err = None;
                    match self.try_refresh_route_by_deadline(stream_id, dl).await {
                        Ok(Some(refreshed))
                            if refreshed.epoch != route.epoch
                                || refreshed.primary_addr != route.primary_addr =>
                        {
                            skip_next_backoff = true;
                        }
                        Ok(Some(_)) | Ok(None) => {
                            let (advanced, err) = self
                                .seal_and_update_route_by_deadline(stream_id, &route, dl)
                                .await?;
                            skip_next_backoff = advanced;
                            seal_err = err;
                        }
                        Err(sm_err @ StorageError::UnknownStream { .. }) => return Err(sm_err),
                        Err(sm_err) => {
                            self.routes.lock().await.remove(&stream_id);
                            seal_err = Some(sm_err);
                        }
                    }
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(
                    e @ (StorageError::EpochSealed { .. }
                    | StorageError::SealRequired { .. }
                    | StorageError::ReplicationTimeout { .. }),
                ) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let (advanced, seal_err) = self
                        .refresh_route_or_seal_by_deadline(stream_id, &route, dl)
                        .await?;
                    skip_next_backoff = advanced;
                    last_err = Some(seal_err.unwrap_or(e));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(StorageError::Network { .. }) => {
                    let dl = *recovery_sm_deadline
                        .get_or_insert_with(|| Instant::now() + self.request_timeout);
                    let refreshed = self.refresh_route_by_deadline(stream_id, dl).await.ok();
                    let route_changed = refreshed.as_ref().is_some_and(|r| {
                        r.epoch != route.epoch || r.primary_addr != route.primary_addr
                    });
                    self.evict_extent_node_client_if(&route.primary_addr, &en)
                        .await;
                    let mut seal_err = None;
                    if route_changed {
                        skip_next_backoff = true;
                    } else if Instant::now() < dl {
                        let (advanced, err) = self
                            .seal_and_update_route_by_deadline(stream_id, &route, dl)
                            .await?;
                        skip_next_backoff = advanced;
                        seal_err = err;
                    }
                    last_err = Some(seal_err.unwrap_or_else(|| {
                        NetworkSnafu {
                            message: format!(
                                "append_entries to {} failed, retrying",
                                route.primary_addr
                            ),
                        }
                        .build()
                    }));
                    if Instant::now() >= dl {
                        break;
                    }
                }
                Err(e) => return Err(e),
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("append_entries failed after {MAX_ATTEMPTS} attempts"),
            }
            .build()
        }))
    }
}

#[cfg(test)]
#[path = "append_tests.rs"]
mod tests;
