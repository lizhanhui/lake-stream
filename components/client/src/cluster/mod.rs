mod admin;
mod append;
mod read;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{InternalSnafu, NetworkSnafu, StorageError, UnknownStreamSnafu};
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId, StreamRecord,
    TimestampType,
};
use tokio::sync::Mutex;

use crate::StreamClient;

/// Cached routing entry for a stream's active Primary replica.
#[derive(Debug, Clone)]
pub(super) struct StreamRoute {
    pub(super) epoch: Epoch,
    pub(super) primary_addr: String,
}

/// Default hedged-read delay ("The Tail at Scale", Dean & Barroso 2013).
/// If the first live replica hasn't answered within this duration and a second
/// live replica exists, a concurrent hedged read is fired to cut p99 tail latency.
const DEFAULT_HEDGE_DELAY: Duration = Duration::from_millis(10);

/// Pooled, routing client for a Lake Stream cluster (Finding 25).
///
/// Manages:
/// - Failover across one or more Stream Manager addresses
/// - A per-ExtentNode connection pool (`HashMap<String, Arc<StreamClient>>`)
/// - Per-stream `(Epoch, primary_addr)` route caching
/// - Automatic rediscovery / retry on `NotPrimary`, `EpochStale`, `ExtentSealed`,
///   or broken ExtentNode connections
/// - Hedged reads across live replicas for tail-latency tolerance.
pub struct ClusterClient {
    sm_addrs: Vec<String>,
    sm_client: Mutex<Option<Arc<StreamClient>>>,
    en_pool: Mutex<HashMap<String, Arc<StreamClient>>>,
    routes: Mutex<HashMap<StreamId, StreamRoute>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    hedge_delay: Duration,
}

impl ClusterClient {
    /// Create a new cluster client configured with one or more Stream Manager addresses.
    pub fn new(sm_addrs: Vec<String>) -> Self {
        Self {
            sm_addrs,
            sm_client: Mutex::new(None),
            en_pool: Mutex::new(HashMap::new()),
            routes: Mutex::new(HashMap::new()),
            connect_timeout: Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            request_timeout: Duration::from_millis(DEFAULT_SM_REQUEST_TIMEOUT_MS),
            hedge_delay: DEFAULT_HEDGE_DELAY,
        }
    }

    /// Configure the hedged-read delay (`Duration::ZERO` disables hedging).
    pub fn with_hedge_delay(mut self, delay: Duration) -> Self {
        self.hedge_delay = delay;
        self
    }

    /// Connect to a single Stream Manager address.
    pub async fn connect(sm_addr: &str) -> Result<Self, StorageError> {
        let client = Self::new(vec![sm_addr.to_string()]);
        let _ = client.get_sm_client().await?;
        Ok(client)
    }

    pub(super) async fn get_sm_client(&self) -> Result<Arc<StreamClient>, StorageError> {
        {
            let mut slot = self.sm_client.lock().await;
            if let Some(existing) = slot.as_ref() {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                *slot = None;
            }
        }
        let mut last_err = None;
        for addr in &self.sm_addrs {
            match StreamClient::connect_with_timeouts(
                addr,
                self.connect_timeout,
                self.request_timeout,
            )
            .await
            {
                Ok(c) => {
                    let arc = Arc::new(c);
                    *self.sm_client.lock().await = Some(Arc::clone(&arc));
                    return Ok(arc);
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            NetworkSnafu {
                message: "no StreamManager addresses configured",
            }
            .build()
        }))
    }

    pub(super) async fn invalidate_sm_client(&self) {
        *self.sm_client.lock().await = None;
    }

    /// Get or create a pooled `StreamClient` for the given ExtentNode address.
    pub async fn get_extent_node_client(
        &self,
        addr: &str,
    ) -> Result<Arc<StreamClient>, StorageError> {
        {
            let mut pool = self.en_pool.lock().await;
            if let Some(existing) = pool.get(addr) {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                pool.remove(addr);
            }
        }
        let client = Arc::new(
            StreamClient::connect_with_timeouts(addr, self.connect_timeout, self.request_timeout)
                .await?,
        );
        self.en_pool
            .lock()
            .await
            .insert(addr.to_string(), Arc::clone(&client));
        Ok(client)
    }

    pub(super) async fn evict_extent_node_client(&self, addr: &str) {
        self.en_pool.lock().await.remove(addr);
    }

    /// Read from an ExtentNode via the connection pool, transparently reconnecting
    /// once if a previously pooled TCP connection went stale (e.g. same-address EN restart).
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn read_from_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        max_offset: u64,
        max_bytes: u32,
        s3_key: Option<&str>,
    ) -> Result<(Vec<StreamRecord>, Offset, bool), StorageError> {
        let had_pooled = self.en_pool.lock().await.contains_key(addr);
        let en = self.get_extent_node_client(addr).await?;
        match en
            .read_bounded_with_hwm(
                stream_id,
                extent_id,
                offset,
                max_entries,
                max_offset,
                max_bytes,
                s3_key,
            )
            .await
        {
            Ok(res) => Ok(res),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client(addr).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .read_bounded_with_hwm(
                        stream_id,
                        extent_id,
                        offset,
                        max_entries,
                        max_offset,
                        max_bytes,
                        s3_key,
                    )
                    .await
                {
                    Ok(res) => Ok(res),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict_extent_node_client(addr).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                if matches!(e, StorageError::Network { .. }) {
                    self.evict_extent_node_client(addr).await;
                }
                Err(e)
            }
        }
    }

    pub(super) async fn refresh_route(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamRoute, StorageError> {
        let sm = self.get_sm_client().await?;
        let extents = match sm.describe_stream(stream_id, 1).await {
            Ok(e) => e,
            Err(StorageError::Network { .. }) => {
                self.invalidate_sm_client().await;
                let sm = self.get_sm_client().await?;
                sm.describe_stream(stream_id, 1).await?
            }
            Err(e) => return Err(e),
        };
        let target = extents
            .iter()
            .find(|e| e.state == ExtentState::Mutable)
            .or_else(|| extents.first())
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;
        let primary = target
            .replicas
            .iter()
            .find(|r| r.role == 0)
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!("no primary replica for stream {stream_id}"),
                }
                .build()
            })?;
        let route = StreamRoute {
            epoch: target.epoch,
            primary_addr: primary.node_addr.clone(),
        };
        self.routes.lock().await.insert(stream_id, route.clone());
        Ok(route)
    }

    /// Create a stream (default [`TimestampType::LogAppendTime`]) and cache its initial Primary route.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        self.create_stream_with_timestamp_type(
            name,
            replication_factor,
            storage_class,
            TimestampType::LogAppendTime,
            policy,
        )
        .await
    }

    /// Create a stream with an explicit [`TimestampType`] (`LogAppendTime` or `CreateTime`)
    /// and cache its initial Primary route.
    pub async fn create_stream_with_timestamp_type(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, ExtentId, Epoch, String), StorageError> {
        let sm = self.get_sm_client().await?;
        let (stream_id, extent_id, epoch, primary_addr) = sm
            .create_stream_with_timestamp_type(
                name,
                replication_factor,
                storage_class,
                timestamp_type,
                policy,
            )
            .await?;
        self.routes.lock().await.insert(
            stream_id,
            StreamRoute {
                epoch,
                primary_addr: primary_addr.clone(),
            },
        );
        Ok((stream_id, extent_id, epoch, primary_addr))
    }

    /// Open a stream by name (describe or create) and cache its Primary route.
    pub async fn open(
        &self,
        stream_name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        let sm = self.get_sm_client().await?;
        let stream_id = sm
            .open(stream_name, replication_factor, storage_class, policy)
            .await?;
        let _ = self.refresh_route(stream_id).await?;
        Ok(stream_id)
    }

    /// Request a seal on `stream_id` at `epoch` from StreamManager and update (or
    /// invalidate) the cached route accordingly. Returns `Ok((route_advanced, err))`
    /// where `route_advanced` is `true` iff SM returned a non-empty successor route
    /// whose `(epoch, primary_addr)` changed from `prev_route`, and `err` carries any
    /// SM rejection (e.g., under-quorum `SealedOnly` stream) so callers can surface
    /// the underlying SM error if retries exhaust.
    pub(super) async fn seal_and_update_route(
        &self,
        stream_id: StreamId,
        prev_route: &StreamRoute,
    ) -> Result<(bool, Option<StorageError>), StorageError> {
        let sm = self.get_sm_client().await?;
        match sm.seal(stream_id, prev_route.epoch).await {
            Ok((new_epoch, new_primary)) if !new_primary.is_empty() => {
                let advanced =
                    new_epoch != prev_route.epoch || new_primary != prev_route.primary_addr;
                self.routes.lock().await.insert(
                    stream_id,
                    StreamRoute {
                        epoch: new_epoch,
                        primary_addr: new_primary,
                    },
                );
                Ok((advanced, None))
            }
            Ok(_) => {
                self.routes.lock().await.remove(&stream_id);
                Ok((false, None))
            }
            Err(sm_err) => {
                self.routes.lock().await.remove(&stream_id);
                Ok((false, Some(sm_err)))
            }
        }
    }

    /// Refresh cached route after `NotPrimary` / `EpochStale`.
    ///
    /// During scheduled isolation/failover, Phase 2 `SealExtentNodeCommit` can
    /// deactivate the old Primary's `ack_queue` ~1ms before `RegisterExtent` flips
    /// `primary_ready = 1` on the new Primary. If `DescribeStream` still returns
    /// the old `(epoch, primary_addr)`, call `sm.seal` to drive/await readiness.
    /// Returns `Ok(true)` iff the cached route advanced to a new `(epoch, primary_addr)`.
    pub(super) async fn handle_stale_route(
        &self,
        stream_id: StreamId,
        route: &StreamRoute,
    ) -> Result<bool, StorageError> {
        match self.refresh_route(stream_id).await {
            Ok(refreshed)
                if refreshed.epoch != route.epoch
                    || refreshed.primary_addr != route.primary_addr =>
            {
                Ok(true)
            }
            Ok(_) => {
                let (advanced, _) = self.seal_and_update_route(stream_id, route).await?;
                Ok(advanced)
            }
            Err(_) => {
                self.routes.lock().await.remove(&stream_id);
                Ok(false)
            }
        }
    }
}
