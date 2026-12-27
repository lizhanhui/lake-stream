mod admin;
mod append;
mod read;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::errors::{InternalSnafu, NetworkSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId, StreamRecord,
    TimestampType,
};
use tokio::sync::Mutex;

use crate::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};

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
    DF: Future<Output = Result<Option<StreamRoute>, StorageError>>,
    S: FnMut() -> SF,
    SF: Future<Output = Result<(bool, Option<StorageError>), StorageError>>,
{
    loop {
        match describe().await {
            Ok(Some(refreshed))
                if refreshed.epoch != route.epoch
                    || refreshed.primary_addr != route.primary_addr =>
            {
                return Ok((true, None));
            }
            Ok(Some(_)) | Ok(None) => {
                // Either the route has not moved yet, or SM only returned an
                // Immutable/SealedOnly predecessor while the successor epoch is
                // still Pending. Poll briefly, then drive `sm.seal()` so SM
                // activates/reopens the successor.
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

type ExtentNodeSlot = Arc<Mutex<Option<Arc<StreamClient>>>>;

/// Pooled, routing client for a Lake Stream cluster (Finding 25).
///
/// Manages:
/// - Failover across one or more Stream Manager addresses
/// - A per-ExtentNode connection pool (`HashMap<String, ExtentNodeSlot>`)
/// - Per-stream `(Epoch, primary_addr)` route caching
/// - Automatic rediscovery / retry on `NotPrimary`, `EpochStale`, `ExtentSealed`,
///   or broken ExtentNode connections
/// - Hedged reads across live replicas for tail-latency tolerance.
pub struct ClusterClient {
    sm_addrs: Vec<String>,
    sm_next_idx: std::sync::atomic::AtomicUsize,
    sm_client: Mutex<Option<(Arc<StreamClient>, usize)>>,
    en_pool: Mutex<HashMap<String, ExtentNodeSlot>>,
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
            sm_next_idx: std::sync::atomic::AtomicUsize::new(0),
            sm_client: Mutex::new(None),
            en_pool: Mutex::new(HashMap::new()),
            routes: Mutex::new(HashMap::new()),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            hedge_delay: DEFAULT_HEDGE_DELAY,
        }
    }

    /// Configure the hedged-read delay (`Duration::ZERO` disables hedging).
    pub fn with_hedge_delay(mut self, delay: Duration) -> Self {
        self.hedge_delay = delay;
        self
    }

    /// Configure the per-request RPC timeout.
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Connect to a single Stream Manager address.
    pub async fn connect(sm_addr: &str) -> Result<Self, StorageError> {
        let client = Self::new(vec![sm_addr.to_string()]);
        let _ = client.get_sm_client(None).await?;
        Ok(client)
    }

    /// The per-request budget used for cluster RPCs.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    pub(super) async fn get_sm_client(
        &self,
        deadline: Option<Instant>,
    ) -> Result<Arc<StreamClient>, StorageError> {
        // Hold the SM slot lock across connect so concurrent callers single-flight
        // onto one shared multiplexed TCP session instead of stampeding SM with
        // one socket per in-flight task.
        let mut slot = match deadline {
            Some(dl) => {
                tokio::time::timeout_at(tokio::time::Instant::from_std(dl), self.sm_client.lock())
                    .await
                    .map_err(|_| {
                        NetworkSnafu {
                            message: "StreamManager connect timed out",
                        }
                        .build()
                    })?
            }
            None => self.sm_client.lock().await,
        };
        if let Some((existing, idx)) = slot.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
            let next = (*idx + 1) % self.sm_addrs.len().max(1);
            self.sm_next_idx
                .store(next, std::sync::atomic::Ordering::Relaxed);
            *slot = None;
        }
        if self.sm_addrs.is_empty() {
            return Err(NetworkSnafu {
                message: "no StreamManager addresses configured",
            }
            .build());
        }
        let n = self.sm_addrs.len();
        let start = self.sm_next_idx.load(std::sync::atomic::Ordering::Relaxed) % n;
        let mut last_err = None;
        for offset in 0..n {
            let idx = (start + offset) % n;
            let connect_timeout = match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(NetworkSnafu {
                            message: "StreamManager connect timed out",
                        }
                        .build());
                    }
                    self.connect_timeout.min(rem)
                }
                None => self.connect_timeout,
            };
            let addr = &self.sm_addrs[idx];
            match StreamClient::connect(addr, connect_timeout, self.request_timeout).await {
                Ok(c) => {
                    let arc = Arc::new(c);
                    *slot = Some((Arc::clone(&arc), idx));
                    self.sm_next_idx
                        .store(idx, std::sync::atomic::Ordering::Relaxed);
                    return Ok(arc);
                }
                Err(e) => {
                    self.sm_next_idx
                        .store((idx + 1) % n, std::sync::atomic::Ordering::Relaxed);
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            NetworkSnafu {
                message: "no StreamManager addresses configured",
            }
            .build()
        }))
    }

    /// Invalidate the cached SM client only if it is still `failed`, advancing
    /// `sm_next_idx` past the failed endpoint so the next attempt tries a peer.
    pub(super) async fn invalidate_sm_client_if(&self, failed: &Arc<StreamClient>) {
        let mut slot = self.sm_client.lock().await;
        let n = self.sm_addrs.len().max(1);
        if let Some((cur, idx)) = slot.as_ref()
            && Arc::ptr_eq(cur, failed)
        {
            let next = (*idx + 1) % n;
            *slot = None;
            self.sm_next_idx
                .store(next, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(super) fn sm_retry_attempts(&self) -> usize {
        self.sm_addrs.len().max(2)
    }

    async fn extent_node_slot(&self, addr: &str) -> ExtentNodeSlot {
        let mut pool = self.en_pool.lock().await;
        if let Some(slot) = pool.get(addr) {
            return Arc::clone(slot);
        }
        let slot = Arc::new(Mutex::new(None));
        pool.insert(addr.to_string(), Arc::clone(&slot));
        slot
    }

    pub(super) async fn has_extent_node_client(&self, addr: &str) -> bool {
        let slot = { self.en_pool.lock().await.get(addr).cloned() };
        let Some(slot) = slot else {
            return false;
        };
        slot.lock()
            .await
            .as_ref()
            .is_some_and(|existing| !existing.is_closed())
    }

    /// Get or create a pooled `StreamClient` for the given ExtentNode address.
    ///
    /// Serialized per address so concurrent cache misses single-flight onto
    /// one TCP connection without blocking connects to other ExtentNodes.
    pub async fn get_extent_node_client(
        &self,
        addr: &str,
    ) -> Result<Arc<StreamClient>, StorageError> {
        let slot = self.extent_node_slot(addr).await;
        let mut guard = slot.lock().await;
        if let Some(existing) = guard.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
            *guard = None;
        }
        let client = Arc::new(
            StreamClient::connect(addr, self.connect_timeout, self.request_timeout).await?,
        );
        *guard = Some(Arc::clone(&client));
        Ok(client)
    }

    pub(super) async fn evict_extent_node_client_if(&self, addr: &str, failed: &Arc<StreamClient>) {
        let slot = { self.en_pool.lock().await.get(addr).cloned() };
        if let Some(slot) = slot {
            let mut guard = slot.lock().await;
            if guard.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, failed)) {
                *guard = None;
            }
        }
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
        let had_pooled = self.has_extent_node_client(addr).await;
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
                self.evict_extent_node_client_if(addr, &en).await;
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
        let extents = self.describe_stream(stream_id, 1).await?;
        let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable) else {
            return Ok(None);
        };
        let Some(primary) = target
            .replicas
            .iter()
            .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
        else {
            return Ok(None);
        };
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

    /// Wait until `stream_id` has a ready writable primary route (`ExtentState::Mutable`
    /// with a live Primary) published by StreamManager (up to `timeout`), caching
    /// the route and returning `(ExtentId, Epoch, primary_addr)`.
    pub async fn wait_stream_ready(
        &self,
        stream_id: StreamId,
        timeout: Duration,
    ) -> Result<(ExtentId, Epoch, String), StorageError> {
        let deadline = Instant::now() + timeout;
        let mut delay = Duration::from_millis(2);
        let timeout_err = || {
            common::errors::StreamReadyTimeoutSnafu {
                stream_id,
                timeout_ms: timeout.as_millis(),
            }
            .build()
        };
        loop {
            if Instant::now() >= deadline {
                return Err(timeout_err());
            }
            let mut extents_opt = None;
            let attempts = self.sm_retry_attempts();
            for attempt in 0..attempts {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(timeout_err());
                }
                let sm = match self.get_sm_client(Some(deadline)).await {
                    Ok(c) => c,
                    Err(_) if Instant::now() >= deadline => return Err(timeout_err()),
                    Err(e) if attempt + 1 < attempts => {
                        let _ = e;
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let rpc_rem = deadline.saturating_duration_since(Instant::now());
                if rpc_rem.is_zero() {
                    return Err(timeout_err());
                }
                match sm.describe_stream(stream_id, 1, rpc_rem).await {
                    Ok(e) => {
                        extents_opt = Some(e);
                        break;
                    }
                    Err(StorageError::Network { .. }) if Instant::now() >= deadline => {
                        self.invalidate_sm_client_if(&sm).await;
                        return Err(timeout_err());
                    }
                    Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                        self.invalidate_sm_client_if(&sm).await;
                    }
                    Err(e) => return Err(e),
                }
            }
            if let Some(extents) = extents_opt
                && let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
                && let Some(primary) = target
                    .replicas
                    .iter()
                    .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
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
                return Err(timeout_err());
            }
            let sleep_for = delay.min(deadline - now);
            tokio::time::sleep(sleep_for).await;
            delay = (delay * 2).min(Duration::from_millis(50));
        }
    }

    pub(super) async fn refresh_route_wait_ready(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamRoute, StorageError> {
        let (_, epoch, primary_addr) = self
            .wait_stream_ready(stream_id, self.request_timeout)
            .await?;
        Ok(StreamRoute {
            epoch,
            primary_addr,
        })
    }

    /// Declaratively create a stream with an explicit [`TimestampType`]
    /// (`LogAppendTime` or `CreateTime`).
    ///
    /// Returns `StreamId` immediately once StreamManager persists the desired stream
    /// specification. Data-plane operations (`append`, `read`, `open`) and
    /// [`Self::wait_stream_ready`] wait for initial replica readiness when needed.
    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        self.create_managed_wal_stream(
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            0,
        )
        .await
    }

    /// Create a stream, optionally bound to an initial managed-WAL `writer_token` (`>= 1`).
    pub async fn create_managed_wal_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        initial_writer_token: u64,
    ) -> Result<StreamId, StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm
                .create_stream_with_writer_token(
                    name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    initial_writer_token,
                )
                .await
            {
                Ok(stream_id) => return Ok(stream_id),
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => {
                    if matches!(e, StorageError::Network { .. }) {
                        self.invalidate_sm_client_if(&sm).await;
                    }
                    return Err(e);
                }
            }
        }
        Err(InternalSnafu {
            message: format!("create_stream failed for {name}"),
        }
        .build())
    }

    /// Compare-and-advance a managed WAL stream's durable writer token on StreamManager,
    /// sealing the previous epoch under strict quorum and updating the cached Primary route.
    pub async fn fence_wal_writer(
        &self,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
    ) -> Result<crate::WalFenceProof, StorageError> {
        let attempts = self.sm_retry_attempts();
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm
                .fence_wal_writer(stream_id, writer_token, expected_min_committed_end)
                .await
            {
                Ok(proof) => {
                    if !proof.primary_addr.is_empty() {
                        self.routes.lock().await.insert(
                            stream_id,
                            StreamRoute {
                                epoch: proof.sealed_epoch,
                                primary_addr: proof.primary_addr.clone(),
                            },
                        );
                    }
                    return Ok(proof);
                }
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => return Err(e),
            }
        }
        Err(InternalSnafu {
            message: format!("fence_wal_writer failed for stream {stream_id}"),
        }
        .build())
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
        let attempts = self.sm_retry_attempts();
        let mut stream_id = None;
        for attempt in 0..attempts {
            let sm = self.get_sm_client(None).await?;
            match sm
                .open(stream_name, replication_factor, storage_class, policy)
                .await
            {
                Ok(sid) => {
                    stream_id = Some(sid);
                    break;
                }
                Err(StorageError::Network { .. }) if attempt + 1 < attempts => {
                    self.invalidate_sm_client_if(&sm).await;
                }
                Err(e) => {
                    if matches!(e, StorageError::Network { .. }) {
                        self.invalidate_sm_client_if(&sm).await;
                    }
                    return Err(e);
                }
            }
        }
        let stream_id = stream_id.ok_or_else(|| {
            InternalSnafu {
                message: format!("open failed for {stream_name}"),
            }
            .build()
        })?;
        let _ = self.refresh_route_wait_ready(stream_id).await?;
        Ok(stream_id)
    }

    /// Resolve the current epoch after external writer isolation. Never fall back
    /// to an SM estimate when reporting the successor's committed boundary.
    pub async fn seal_for_recovery(
        &self,
        stream_id: StreamId,
    ) -> Result<(Epoch, Epoch, Offset), StorageError> {
        let wait = Duration::from_secs(15);
        let (_, previous, _) = self.wait_stream_ready(stream_id, wait).await?;
        let sm = self.get_sm_client(None).await?;
        let (sealed, _) = sm.seal(stream_id, previous).await?;
        let (_, current, primary) = self.wait_stream_ready(stream_id, wait).await?;
        if sealed.0 <= previous.0 || current != sealed {
            return Err(InternalSnafu {
                message: format!("unresolved stream epoch for {stream_id}"),
            }
            .build());
        }
        let owner = self.get_extent_node_client(&primary).await?;
        let tail = owner.query_primary_offset(stream_id).await?;
        Ok((previous, current, tail))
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
        let sm = self.get_sm_client(None).await?;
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
            || self.try_refresh_route(stream_id),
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
                        Ok(Some(route(1, "old")))
                    } else {
                        Ok(Some(route(2, "new")))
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
            || async { Ok(Some(route(1, "old"))) },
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

        // `Ok(None)` (e.g. only Immutable predecessor visible while successor is Pending)
        // must also drive `sm.seal()` once the visibility window elapses.
        let seals_none = AtomicUsize::new(0);
        let outcome_none = poll_refreshed_route_or_seal(
            &route(1, "old"),
            Instant::now(),
            || async { Ok(None) },
            || {
                seals_none.fetch_add(1, Ordering::SeqCst);
                async { Ok((true, None)) }
            },
        )
        .await
        .unwrap();
        assert!(outcome_none.0);
        assert!(outcome_none.1.is_none());
        assert_eq!(seals_none.load(Ordering::SeqCst), 1);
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
