use common::errors::{InternalSnafu, StorageError};
use common::types::{ExtentId, ExtentInfo, ExtentState, Offset, StreamId, TimestampLookupResult};

use super::{ClusterClient, StreamRoute};
use crate::LookupTimestampOutcome;

impl ClusterClient {
    /// Delete a stream via StreamManager and remove its cached route.
    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm.delete_stream(stream_id).await {
                Ok(()) => {
                    self.routes.lock().await.remove(&stream_id);
                    return Ok(());
                }
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("delete_stream failed for stream {stream_id}"),
        }
        .build())
    }

    /// Resolve `name` to its `StreamId` and opportunistically cache the Primary route
    /// when a ready writable extent is already published.
    ///
    /// Returns [`StorageError::UnknownStream`] only when `name` does not exist.
    pub async fn describe_stream_by_name(&self, name: &str) -> Result<StreamId, StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm.describe_stream_by_name(name, 1).await {
                Ok((stream_id, extents)) => {
                    if let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
                        && let Some(primary) = target
                            .replicas
                            .iter()
                            .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: target.epoch,
                                primary_addr: primary.node_addr.clone(),
                            },
                        );
                    }
                    return Ok(stream_id);
                }
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("describe_stream_by_name failed for {name}"),
        }
        .build())
    }

    /// Describe stream extents via StreamManager (`count = 0` returns all ready extents; `count = 1` returns latest).
    pub async fn describe_stream(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        let deadline = std::time::Instant::now() + self.request_timeout;
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(Some(deadline)).await?;
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Err(common::errors::NetworkSnafu {
                    message: "RPC request timeout",
                }
                .build());
            }
            match sm.describe_stream(stream_id, count, remaining).await {
                Ok(extents) => {
                    if let Some(latest) = extents.first()
                        && latest.state == ExtentState::Mutable
                        && let Some(primary) = latest
                            .replicas
                            .iter()
                            .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
                    {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: latest.epoch,
                                primary_addr: primary.node_addr.clone(),
                            },
                        );
                    }
                    return Ok(extents);
                }
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("describe_stream failed for stream {stream_id}"),
        }
        .build())
    }

    /// Resolve a logical offset to its covering `ExtentInfo` via StreamManager.
    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: Offset,
    ) -> Result<ExtentInfo, StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm.seek(stream_id, offset).await {
                Ok(info) => return Ok(info),
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("seek_extent failed for stream {stream_id} offset {offset}"),
        }
        .build())
    }

    /// Query the stream's earliest retained logical offset (`trim_offset`) via StreamManager.
    pub async fn stream_trim_offset(&self, stream_id: StreamId) -> Result<u64, StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm.seek_timestamp(stream_id, 0).await {
                Ok(res) => return Ok(res.trim_offset),
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("stream_trim_offset failed for stream {stream_id}"),
        }
        .build())
    }

    /// Query the stream's quorum-committed High Watermark (exclusive tail offset) directly
    /// from its cached Primary ExtentNode (0 MySQL queries on cache hit), refreshing the
    /// route on stale/network errors and falling back to StreamManager if no Active Primary exists.
    pub async fn query_primary_offset(&self, stream_id: StreamId) -> Result<Offset, StorageError> {
        for attempt in 0..2 {
            let route = { self.routes.lock().await.get(&stream_id).cloned() };
            let primary_addr = match route {
                Some(r) => r.primary_addr,
                None => match self.try_refresh_route(stream_id).await {
                    Ok(Some(r)) => r.primary_addr,
                    Ok(None) | Err(_) => {
                        let sm = self.get_sm_client(None).await?;
                        return sm.query_offset(stream_id).await;
                    }
                },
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
        let sm = self.get_sm_client(None).await?;
        sm.query_offset(stream_id).await
    }

    /// Probe StreamManager liveness (used by broker `/readyz` checks).
    pub async fn ping_sm(&self) -> Result<(), StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm.describe_node(None).await {
                Ok(_) => return Ok(()),
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: "StreamManager ping failed",
        }
        .build())
    }

    #[allow(clippy::too_many_arguments)]
    async fn lookup_timestamp_on_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        timestamp_ms: u64,
        extent_id: Option<ExtentId>,
        min_offset: u64,
        max_offset: u64,
        s3_key: Option<&str>,
    ) -> Result<LookupTimestampOutcome, StorageError> {
        let had_pooled = self.has_extent_node_client(addr).await;
        let en = self.get_extent_node_client(addr).await?;
        match en
            .lookup_timestamp(
                stream_id,
                timestamp_ms,
                extent_id,
                min_offset,
                max_offset,
                s3_key,
            )
            .await
        {
            Ok(outcome) => Ok(outcome),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client_if(addr, &en).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .lookup_timestamp(
                        stream_id,
                        timestamp_ms,
                        extent_id,
                        min_offset,
                        max_offset,
                        s3_key,
                    )
                    .await
                {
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
        if let Some(route) = self.routes.lock().await.get(&stream_id).cloned() {
            match self
                .lookup_timestamp_on_en_with_reconnect(
                    &route.primary_addr,
                    stream_id,
                    timestamp_ms,
                    None,
                    0,
                    0,
                    None,
                )
                .await
            {
                Ok(LookupTimestampOutcome::Resolved(res)) => return Ok(res),
                Ok(LookupTimestampOutcome::NeedSmFallback) => {}
                Err(StorageError::NotPrimary { .. })
                | Err(StorageError::EpochStale { .. })
                | Err(StorageError::UnknownStream { .. })
                | Err(StorageError::Network { .. }) => {
                    self.routes.lock().await.remove(&stream_id);
                }
                Err(e) => return Err(e),
            }
        }

        // 2. Historical / cold / uncached path via StreamManager SeekTimestamp.
        const MAX_ATTEMPTS: usize = 3;
        let mut last_err: Option<StorageError> = None;

        for _ in 0..MAX_ATTEMPTS {
            let sm = self.get_sm_client(None).await?;
            let seek_res = match sm.seek_timestamp(stream_id, timestamp_ms).await {
                Ok(r) => r,
                Err(e) if matches!(e, StorageError::Network { .. }) => {
                    self.invalidate_sm_client_if(&sm).await;
                    last_err = Some(e);
                    continue;
                }
                Err(e) => return Err(e),
            };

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
                self.routes.lock().await.insert(
                    stream_id,
                    StreamRoute {
                        epoch: extent_info.epoch,
                        primary_addr: addr.clone(),
                    },
                );
                // SM has authoritatively proved no retained Sealed/Flushed extent strictly
                // before `extent_info.start_offset` matches `timestamp_ms`. Clamp `min_offset`
                // to `max(trim_offset, extent_info.start_offset)` so stale `evicted_max_timestamp_ms`
                // from trimmed high-CreateTime predecessors can never cause a `NeedSmFallback`
                // livelock, while any concurrent post-SM rollover/eviction of this active extent
                // still triggers `NeedSmFallback` cleanly (`latest_evicted_end_offset > start_offset`).
                let active_min_offset = seek_res.trim_offset.max(extent_info.start_offset);
                match self
                    .lookup_timestamp_on_en_with_reconnect(
                        &addr,
                        stream_id,
                        timestamp_ms,
                        None,
                        active_min_offset,
                        0,
                        None,
                    )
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
                        self.routes.lock().await.remove(&stream_id);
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

            let mut replica_err: Option<StorageError> = None;
            for addr in &live_replicas {
                match self
                    .lookup_timestamp_on_en_with_reconnect(
                        addr,
                        stream_id,
                        timestamp_ms,
                        Some(ExtentId(extent_info.extent_id)),
                        seek_res.trim_offset,
                        extent_info.end_offset,
                        cold_s3_key,
                    )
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
