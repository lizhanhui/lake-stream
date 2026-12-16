mod admin;
mod append;
mod read;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::errors::{InternalSnafu, NetworkSnafu, StorageError};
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

/// How long an append waits for `DescribeStream` to publish a successor before
/// issuing `sm.seal()`. Phase 2 wakes in-flight appends only after the successor
/// is `Ready`, but the describe can still land a couple of milliseconds early.
/// Polling covers that window so the append does not start a second seal (and
/// a second `RegisterExtent`) on the failover path. A seal that is actually
/// required pays at most this delay once.
const ROUTE_VISIBILITY_WAIT: Duration = Duration::from_millis(3);
const ROUTE_VISIBILITY_POLL: Duration = Duration::from_micros(500);

/// Describe until `route` changes or `deadline`, then seal once.
///
/// Describe errors are returned as `Ok((false, Some(err)))` so the caller can
/// surface them without issuing a seal. Seal failures propagate with `?`.
pub(super) async fn poll_refreshed_route_or_seal<D, S, DF, SF>(
    route: &StreamRoute,
    deadline: Instant,
    mut describe: D,
    mut seal: S,
) -> Result<(bool, Option<StorageError>), StorageError>
where
    D: FnMut() -> DF,
    DF: Future<Output = Result<StreamRoute, StorageError>>,
    S: FnMut() -> SF,
    SF: Future<Output = Result<(bool, Option<StorageError>), StorageError>>,
{
    loop {
        match describe().await {
            Ok(refreshed)
                if refreshed.epoch != route.epoch
                    || refreshed.primary_addr != route.primary_addr =>
            {
                return Ok((true, None));
            }
            Ok(_) => {
                let now = Instant::now();
                if now >= deadline {
                    return seal().await;
                }
                tokio::time::sleep(ROUTE_VISIBILITY_POLL.min(deadline - now)).await;
            }
            Err(err) => return Ok((false, Some(err))),
        }
    }
}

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

    /// Perform a single non-blocking `DescribeStream(stream_id, 1)` lookup.
    ///
    /// Returns:
    /// - `Ok(Some(route))` when a ready Primary extent is published (updating the route cache).
    /// - `Ok(None)` when the stream exists in metadata but is still `Pending` (0 ready extents).
    /// - `Err(StorageError::UnknownStream { .. })` when `stream_id` does not exist.
    pub(super) async fn try_refresh_route(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<StreamRoute>, StorageError> {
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
        let Some(target) = extents
            .iter()
            .find(|e| e.state == ExtentState::Mutable)
            .or_else(|| extents.first())
        else {
            return Ok(None);
        };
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
        Ok(Some(route))
    }

    pub(super) async fn refresh_route(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamRoute, StorageError> {
        self.try_refresh_route(stream_id).await?.ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {stream_id} has no ready extent yet"),
            }
            .build()
        })
    }

    /// Wait until `stream_id` has a ready primary route published by StreamManager
    /// (up to `timeout`), caching the route and returning `(ExtentId, Epoch, primary_addr)`.
    pub async fn wait_stream_ready_with_timeout(
        &self,
        stream_id: StreamId,
        timeout: Duration,
    ) -> Result<(ExtentId, Epoch, String), StorageError> {
        let deadline = Instant::now() + timeout;
        let mut delay = Duration::from_millis(2);
        loop {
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
            if let Some(target) = extents
                .iter()
                .find(|e| e.state == ExtentState::Mutable)
                .or_else(|| extents.first())
                && let Some(primary) = target.replicas.iter().find(|r| r.role == 0)
            {
                let route = StreamRoute {
                    epoch: target.epoch,
                    primary_addr: primary.node_addr.clone(),
                };
                self.routes.lock().await.insert(stream_id, route);
                return Ok((
                    ExtentId(target.extent_id),
                    target.epoch,
                    primary.node_addr.clone(),
                ));
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(InternalSnafu {
                    message: format!(
                        "timed out waiting for stream {stream_id} to become ready after {}ms",
                        timeout.as_millis()
                    ),
                }
                .build());
            }
            let sleep_for = delay.min(deadline - now);
            tokio::time::sleep(sleep_for).await;
            delay = (delay * 2).min(Duration::from_millis(50));
        }
    }

    /// Wait until `stream_id` has a ready primary route published by StreamManager
    /// using this client's `request_timeout`.
    pub async fn wait_stream_ready(
        &self,
        stream_id: StreamId,
    ) -> Result<(ExtentId, Epoch, String), StorageError> {
        self.wait_stream_ready_with_timeout(stream_id, self.request_timeout)
            .await
    }

    pub(super) async fn refresh_route_wait_ready(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamRoute, StorageError> {
        let (_, epoch, primary_addr) = self.wait_stream_ready(stream_id).await?;
        Ok(StreamRoute {
            epoch,
            primary_addr,
        })
    }

    /// Declaratively create a stream (default [`TimestampType::LogAppendTime`]).
    ///
    /// Returns `StreamId` immediately once StreamManager persists the desired stream
    /// specification. Data-plane operations (`append`, `read`, `open`) and
    /// [`Self::wait_stream_ready`] wait for initial replica readiness when needed.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        self.create_stream_with_timestamp_type(
            name,
            replication_factor,
            storage_class,
            TimestampType::LogAppendTime,
            policy,
        )
        .await
    }

    /// Declaratively create a stream with an explicit [`TimestampType`]
    /// (`LogAppendTime` or `CreateTime`).
    pub async fn create_stream_with_timestamp_type(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        let sm = self.get_sm_client().await?;
        sm.create_stream_with_timestamp_type(
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
        )
        .await
    }

    /// Open a stream by name (describe or create), wait for initial readiness, and
    /// cache its Primary route.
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
        let _ = self.refresh_route_wait_ready(stream_id).await?;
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

    /// Refresh the cached route, sealing only if it is still unchanged after
    /// [`ROUTE_VISIBILITY_WAIT`].
    ///
    /// `NotPrimary`, `EpochStale`, `EpochSealed`, and `SealRequired` all land
    /// here. A successor that `DescribeStream` publishes inside the wait is
    /// used directly, so a failover does not pay for a second `sm.seal()` /
    /// `RegisterExtent`. A route that never moves falls through to
    /// [`Self::seal_and_update_route`].
    pub(super) async fn refresh_route_or_seal(
        &self,
        stream_id: StreamId,
        route: &StreamRoute,
    ) -> Result<(bool, Option<StorageError>), StorageError> {
        let outcome = poll_refreshed_route_or_seal(
            route,
            Instant::now() + ROUTE_VISIBILITY_WAIT,
            || self.refresh_route(stream_id),
            || self.seal_and_update_route(stream_id, route),
        )
        .await?;
        if matches!(outcome, (false, Some(_))) {
            // Describe failed (seal errors already drop the cache themselves).
            // Dropping again is idempotent when the seal path already did it.
            self.routes.lock().await.remove(&stream_id);
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod route_poll_tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use common::errors::InternalSnafu;
    use common::types::Epoch;

    use super::{StreamRoute, poll_refreshed_route_or_seal};

    fn route(epoch: u32, addr: &str) -> StreamRoute {
        StreamRoute {
            epoch: Epoch(epoch),
            primary_addr: addr.to_string(),
        }
    }

    #[tokio::test]
    async fn second_describe_advances_without_sealing() {
        let describes = AtomicUsize::new(0);
        let seals = AtomicUsize::new(0);
        let outcome = poll_refreshed_route_or_seal(
            &route(1, "old"),
            Instant::now() + Duration::from_millis(30),
            || {
                let n = describes.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 {
                        Ok(route(1, "old"))
                    } else {
                        Ok(route(2, "new"))
                    }
                }
            },
            || {
                seals.fetch_add(1, Ordering::SeqCst);
                async { Ok((false, None)) }
            },
        )
        .await
        .unwrap();

        assert!(outcome.0);
        assert!(outcome.1.is_none());
        assert_eq!(seals.load(Ordering::SeqCst), 0);
        assert!(describes.load(Ordering::SeqCst) >= 2);
    }

    #[tokio::test]
    async fn unchanged_route_seals_once_at_deadline() {
        let seals = AtomicUsize::new(0);
        let outcome = poll_refreshed_route_or_seal(
            &route(1, "old"),
            Instant::now(),
            || async { Ok(route(1, "old")) },
            || {
                seals.fetch_add(1, Ordering::SeqCst);
                async { Ok((true, None)) }
            },
        )
        .await
        .unwrap();

        assert!(outcome.0);
        assert!(outcome.1.is_none());
        assert_eq!(seals.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn describe_error_does_not_seal() {
        let seals = AtomicUsize::new(0);
        let outcome = poll_refreshed_route_or_seal(
            &route(1, "old"),
            Instant::now() + Duration::from_millis(30),
            || async {
                Err(InternalSnafu {
                    message: "describe failed",
                }
                .build())
            },
            || {
                seals.fetch_add(1, Ordering::SeqCst);
                async { Ok((false, None)) }
            },
        )
        .await
        .unwrap();

        assert!(!outcome.0);
        assert!(outcome.1.is_some());
        assert_eq!(seals.load(Ordering::SeqCst), 0);
    }
}
