use std::time::Instant;

use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, ExtentInfo, ExtentState, Offset, StreamId, TimestampLookupResult};

use super::{ClusterClient, SmReplayPolicy, StreamRoute};
use crate::{LookupTimestampOutcome, LookupTimestampRequest};

impl ClusterClient {
    /// Delete a stream via StreamManager and remove its cached route.
    ///
    /// Rotates past pre-dispatch connection failures, preserves strict
    /// `UnknownStream` for an initially missing stream, and on an ambiguous
    /// post-dispatch transport error evicts the failed session, clears the
    /// uncertain cached route, and surfaces the error without blind replay.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        match self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::BeforeDispatchOnly,
                |sm, budget| async move { sm.delete_stream_classified(stream_id, budget).await },
            )
            .await
        {
            Ok(()) => {
                self.routes.lock().await.remove(&stream_id);
                Ok(())
            }
            Err(e) => {
                if matches!(
                    e,
                    StorageError::Network { .. }
                        | StorageError::Io { .. }
                        | StorageError::UnknownStream { .. }
                ) {
                    self.routes.lock().await.remove(&stream_id);
                }
                Err(e)
            }
        }
    }

    pub(super) async fn describe_stream_by_name_with_extents_by_deadline(
        &self,
        name: &str,
        count: u32,
        deadline: Instant,
    ) -> Result<(StreamId, bool), StorageError> {
        let (stream_id, extents) = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move {
                    sm.describe_stream_by_name_classified(name, count, budget)
                        .await
                },
            )
            .await?;
        let mut ready = false;
        if let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
            && let Some(primary) = target
                .replicas
                .iter()
                .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
        {
            self.cache_route_if_newer(
                stream_id,
                StreamRoute {
                    epoch: target.epoch,
                    primary_addr: primary.node_addr.clone(),
                },
            )
            .await;
            ready = true;
        }
        Ok((stream_id, ready))
    }

    /// Resolve `name` to its `StreamId` together with its immutable [`common::topic_fence::StreamDescribeSpec`]
    /// (available even while the stream is still `Pending`, before any extent is ready).
    pub async fn describe_stream_spec_by_name(
        &self,
        name: &str,
    ) -> Result<(StreamId, Option<common::topic_fence::StreamDescribeSpec>), StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let (stream_id, spec, extents) = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move {
                    sm.describe_stream_spec_by_name_classified(name, 1, budget)
                        .await
                },
            )
            .await?;
        if let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
            && let Some(primary) = target
                .replicas
                .iter()
                .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
        {
            self.cache_route_if_newer(
                stream_id,
                StreamRoute {
                    epoch: target.epoch,
                    primary_addr: primary.node_addr.clone(),
                },
            )
            .await;
        }
        Ok((stream_id, spec))
    }

    /// Resolve `name` to its `StreamId` and opportunistically cache the Primary route
    /// when a ready writable extent is already published.
    ///
    /// Returns [`StorageError::UnknownStream`] only when `name` does not exist.
    pub async fn describe_stream_by_name(&self, name: &str) -> Result<StreamId, StorageError> {
        let (stream_id, _) = self
            .describe_stream_by_name_with_extents_by_deadline(
                name,
                1,
                Instant::now() + self.request_timeout,
            )
            .await?;
        Ok(stream_id)
    }

    pub(super) async fn describe_stream_by_deadline(
        &self,
        stream_id: StreamId,
        count: u32,
        deadline: Instant,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        let extents = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move {
                    sm.describe_stream_classified(stream_id, count, budget)
                        .await
                },
            )
            .await?;
        if let Some(latest) = extents.first()
            && latest.state == ExtentState::Mutable
            && let Some(primary) = latest
                .replicas
                .iter()
                .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
        {
            self.cache_route_if_newer(
                stream_id,
                StreamRoute {
                    epoch: latest.epoch,
                    primary_addr: primary.node_addr.clone(),
                },
            )
            .await;
        }
        Ok(extents)
    }

    /// Describe stream extents via StreamManager (`count = 0` returns all ready extents; `count = 1` returns latest).
    pub async fn describe_stream(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        self.describe_stream_by_deadline(stream_id, count, Instant::now() + self.request_timeout)
            .await
    }

    pub(super) async fn seek_extent_by_deadline(
        &self,
        stream_id: StreamId,
        offset: Offset,
        deadline: Instant,
    ) -> Result<ExtentInfo, StorageError> {
        self.execute_sm(
            deadline,
            self.sm_retry_attempts(),
            SmReplayPolicy::ReplayUncertain,
            |sm, budget| async move { sm.seek_classified(stream_id, offset, budget).await },
        )
        .await
    }

    /// Resolve a logical offset to its covering `ExtentInfo` via StreamManager.
    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
    ) -> Result<ExtentInfo, StorageError> {
        self.seek_extent_by_deadline(stream_id, offset, Instant::now() + self.request_timeout)
            .await
    }

    /// Query the stream's earliest retained logical offset (`trim_offset`) via StreamManager.
    pub async fn stream_trim_offset(&self, stream_id: StreamId) -> Result<u64, StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let res = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move { sm.seek_timestamp_classified(stream_id, 0, budget).await },
            )
            .await?;
        Ok(res.trim_offset)
    }

    async fn query_offset_sm_by_deadline(
        &self,
        stream_id: StreamId,
        deadline: Instant,
    ) -> Result<Offset, StorageError> {
        self.execute_sm(
            deadline,
            self.sm_retry_attempts(),
            SmReplayPolicy::ReplayUncertain,
            |sm, budget| async move { sm.query_offset_classified(stream_id, false, budget).await },
        )
        .await
    }

    /// Query the stream's quorum-committed High Watermark (exclusive tail offset) directly
    /// from its cached Primary ExtentNode (0 MySQL queries on cache hit), refreshing the
    /// route on stale/network errors and falling back to StreamManager if no Active Primary exists.
    pub async fn query_primary_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        let mut sm_deadline: Option<Instant> = None;
        for attempt in 0..2 {
            let route = { self.routes.lock().await.get(&stream_id).cloned() };
            let primary_addr = match route {
                Some(r) => r.primary_addr,
                None => {
                    let dl =
                        *sm_deadline.get_or_insert_with(|| Instant::now() + self.request_timeout);
                    match self.try_refresh_route_by_deadline(stream_id, dl).await {
                        Ok(Some(r)) => r.primary_addr,
                        Ok(None) => return self.query_offset_sm_by_deadline(stream_id, dl).await,
                        Err(e) => {
                            if Instant::now() >= dl {
                                return Err(e);
                            }
                            return self.query_offset_sm_by_deadline(stream_id, dl).await;
                        }
                    }
                }
            };

            let had_pooled = self.has_extent_node_client(&primary_addr).await;
            if let Ok(en) = self.get_extent_node_client(&primary_addr).await {
                match en.query_primary_offset(stream_id).await {
                    Ok(off) => return Ok(off),
                    Err(e)
                        if attempt == 0
                            && matches!(
                                e,
                                StorageError::Network { .. }
                                    | StorageError::UnknownStream { .. }
                                    | StorageError::NotPrimary { .. }
                            ) =>
                    {
                        if had_pooled && matches!(e, StorageError::Network { .. }) {
                            self.evict_extent_node_client_if(&primary_addr, &en).await;
                        }
                        self.routes.lock().await.remove(&stream_id);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            } else if attempt == 0 {
                self.routes.lock().await.remove(&stream_id);
            }
        }
        let dl = *sm_deadline.get_or_insert_with(|| Instant::now() + self.request_timeout);
        self.query_offset_sm_by_deadline(stream_id, dl).await
    }

    /// Probe StreamManager liveness (used by broker `/readyz` checks).
    pub async fn ping_sm(&self) -> Result<(), StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let _ = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move { sm.describe_node_classified(None, budget).await },
            )
            .await?;
        Ok(())
    }

    async fn lookup_timestamp_on_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        req: LookupTimestampRequest<'_>,
    ) -> Result<LookupTimestampOutcome, StorageError> {
        let had_pooled = self.has_extent_node_client(addr).await;
        let en = self.get_extent_node_client(addr).await?;
        match en.lookup_timestamp(stream_id, req).await {
            Ok(outcome) => Ok(outcome),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client_if(addr, &en).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh.lookup_timestamp(stream_id, req).await {
                    Ok(outcome) => Ok(outcome),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict_extent_node_client_if(addr, &fresh).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                if matches!(e, StorageError::Network { .. }) {
                    self.evict_extent_node_client_if(addr, &en).await;
                }
                Err(e)
            }
        }
    }

    /// Resolve a target Unix millisecond timestamp to the earliest retained stream
    /// offset with `record.timestamp_ms >= timestamp_ms` (or the quorum-committed
    /// live tail `next_offset` with `matched_timestamp_ms: None` if all records
    /// precede `timestamp_ms` or the stream is empty).
    ///
    /// Fast path: when a Primary route is cached for `stream_id`, queries the Primary
    /// directly in 1 RTT (0 MySQL queries, 0 S3 calls) — ideal for MQTT `SUBSCRIBE`.
    /// Falls back automatically to `StreamManager::SeekTimestamp` + EN/S3 cold lookup
    /// for historical timestamps (e.g. Kafka `ListOffsets`).
    pub async fn lookup_timestamp(
        &self,
        stream_id: StreamId,
        timestamp_ms: u64,
    ) -> Result<TimestampLookupResult, StorageError> {
        // 1. Hot 1-RTT Primary fast path when route is cached.
        // Clone and drop the `routes` guard BEFORE awaiting any network I/O so
        // stale-route eviction cannot deadlock on its own guard or block other streams.
        let cached_route = { self.routes.lock().await.get(&stream_id).cloned() };
        if let Some(route) = cached_route {
            let lookup_req = LookupTimestampRequest {
                timestamp_ms,
                extent_id: None,
                min_offset: 0,
                max_offset: 0,
                s3_key: None,
            };
            match self
                .lookup_timestamp_on_en_with_reconnect(&route.primary_addr, stream_id, lookup_req)
                .await
            {
                Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                Ok(LookupTimestampOutcome::NeedSmFallback) => {}
                Err(StorageError::NotPrimary { .. })
                | Err(StorageError::EpochStale { .. })
                | Err(StorageError::UnknownStream { .. })
                | Err(StorageError::Network { .. }) => {
                    self.evict_route_if_matches(stream_id, &route).await;
                }
                Err(e) => return Err(e),
            }
        }

        // 2. Historical / cold / uncached path via StreamManager SeekTimestamp.
        // Outer attempts re-query SM only for changed stream state (rollover +
        // flush `NeedSmFallback` or stale EN route), not to repeat SM transport
        // retries after `execute_sm` already exhausted endpoints/budget.
        const MAX_ATTEMPTS: usize = 3;
        let sm_deadline = Instant::now() + self.request_timeout;
        let mut last_err: Option<StorageError> = None;

        for _ in 0..MAX_ATTEMPTS {
            let seek_res = self
                .execute_sm(
                    sm_deadline,
                    self.sm_retry_attempts(),
                    SmReplayPolicy::ReplayUncertain,
                    |sm, budget| async move {
                        sm.seek_timestamp_classified(stream_id, timestamp_ms, budget)
                            .await
                    },
                )
                .await?;

            // Exact resolution directly from SM metadata (0 EN/S3 RTT).
            if let Some((offset, matched_timestamp_ms)) = seek_res.exact_match {
                return Ok(TimestampLookupResult {
                    offset,
                    matched_timestamp_ms,
                });
            }

            let Some(extent_info) = seek_res.extents.into_iter().next() else {
                return Ok(TimestampLookupResult {
                    offset: Offset(seek_res.trim_offset),
                    matched_timestamp_ms: None,
                });
            };

            if extent_info.state == ExtentState::Mutable {
                let primary_addr = extent_info
                    .replicas
                    .iter()
                    .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
                    .or_else(|| extent_info.replicas.iter().find(|r| r.is_alive))
                    .map(|r| r.node_addr.clone());
                let Some(addr) = primary_addr else {
                    return Err(InternalSnafu {
                        message: format!(
                            "no live primary available for timestamp lookup on stream {stream_id}"
                        ),
                    }
                    .build());
                };
                let fallback_route = StreamRoute {
                    epoch: extent_info.epoch,
                    primary_addr: addr.clone(),
                };
                self.cache_route_if_newer(stream_id, fallback_route.clone())
                    .await;
                // SM has authoritatively proved no retained Sealed/Flushed extent strictly
                // before `extent_info.start_offset` matches `timestamp_ms`. Clamp `min_offset`
                // to `max(trim_offset, extent_info.start_offset)` so stale `evicted_max_timestamp_ms`
                // from trimmed high-CreateTime predecessors can never cause a `NeedSmFallback`
                // livelock, while any concurrent post-SM rollover/eviction of this active extent
                // still triggers `NeedSmFallback` cleanly (`latest_evicted_end_offset > start_offset`).
                let active_min_offset = seek_res.trim_offset.max(extent_info.start_offset);
                let lookup_req = LookupTimestampRequest {
                    timestamp_ms,
                    extent_id: None,
                    min_offset: active_min_offset,
                    max_offset: 0,
                    s3_key: None,
                };
                match self
                    .lookup_timestamp_on_en_with_reconnect(&addr, stream_id, lookup_req)
                    .await
                {
                    Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                    Ok(LookupTimestampOutcome::NeedSmFallback) => {
                        // A rollover + flush raced between SM and Primary; retry SM.
                        continue;
                    }
                    Err(e)
                        if matches!(
                            e,
                            StorageError::NotPrimary { .. }
                                | StorageError::EpochStale { .. }
                                | StorageError::UnknownStream { .. }
                                | StorageError::Network { .. }
                        ) =>
                    {
                        self.evict_route_if_matches(stream_id, &fallback_route)
                            .await;
                        last_err = Some(e);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }

            // Sealed or Flushed extent: query live replicas (with s3_key for stateless cold S3 lookup).
            let cold_s3_key = if extent_info.state == ExtentState::Flushed {
                extent_info.s3_key.as_deref()
            } else {
                None
            };
            let live_replicas: Vec<String> = extent_info
                .replicas
                .iter()
                .filter(|r| r.is_alive)
                .map(|r| r.node_addr.clone())
                .collect();

            if live_replicas.is_empty() {
                return Err(InternalSnafu {
                    message: format!(
                        "no live replica available for timestamp lookup on stream {stream_id} extent {}",
                        extent_info.extent_id
                    ),
                }
                .build());
            }

            let lookup_req = LookupTimestampRequest {
                timestamp_ms,
                extent_id: Some(ExtentId(extent_info.extent_id)),
                min_offset: seek_res.trim_offset,
                max_offset: extent_info.end_offset,
                s3_key: cold_s3_key,
            };
            let mut replica_err: Option<StorageError> = None;
            for addr in &live_replicas {
                match self
                    .lookup_timestamp_on_en_with_reconnect(addr, stream_id, lookup_req)
                    .await
                {
                    Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                    Ok(LookupTimestampOutcome::NeedSmFallback) => break,
                    Err(e) => replica_err = Some(e),
                }
            }
            if let Some(e) = replica_err {
                last_err = Some(e);
            }
        }

        Err(last_err.unwrap_or_else(|| {
            InternalSnafu {
                message: format!("lookup_timestamp failed for stream {stream_id}"),
            }
            .build()
        }))
    }
}
