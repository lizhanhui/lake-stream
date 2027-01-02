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

use crate::stream_client::{CreateStreamSpec, SmRpcError};
use crate::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, ReadBounds, StreamClient};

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

/// Replay policy for StreamManager transport failures in [`ClusterClient::execute_sm`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SmReplayPolicy {
    /// Safe to replay across SM endpoints even if the failed attempt may have
    /// been dispatched to the server (reads, fenced epoch/token writes, idempotent ops).
    ReplayUncertain,
    /// Only rotate/retry when the failure occurred strictly before the request
    /// entered the connection writer queue (connect failure, closed session,
    /// enqueue timeout). On uncertain post-dispatch failure, evict the failed
    /// session and surface the error without resending the mutation.
    BeforeDispatchOnly,
}

/// Mutex-protected StreamManager session state combining the cached session and
/// round-robin index so publication and eviction always update both atomically.
struct SmSessionState {
    client: Option<(Arc<StreamClient>, usize)>,
    next_idx: usize,
}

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
    sm_state: parking_lot::Mutex<SmSessionState>,
    pub(crate) sm_connect_gate: Mutex<()>,
    pub(crate) en_pool: Mutex<HashMap<String, ExtentNodeSlot>>,
    pub(crate) routes: Mutex<HashMap<StreamId, StreamRoute>>,
    connect_timeout: Duration,
    request_timeout: Duration,
    hedge_delay: Duration,
}

impl ClusterClient {
    /// Create a new cluster client configured with one or more Stream Manager addresses.
    pub fn new(sm_addrs: Vec<String>) -> Self {
        Self {
            sm_addrs,
            sm_state: parking_lot::Mutex::new(SmSessionState {
                client: None,
                next_idx: 0,
            }),
            sm_connect_gate: Mutex::new(()),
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
    ///
    /// Effective for both lazy (`ClusterClient::new`) and already-connected
    /// (`ClusterClient::connect`) clients because StreamManager RPCs receive
    /// explicit remaining budgets derived from this setting.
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

    pub(crate) async fn get_sm_client(
        &self,
        deadline: Option<Instant>,
    ) -> Result<Arc<StreamClient>, StorageError> {
        // Fast path: return a live cached session without contending on the
        // connect gate.
        {
            let state = self.sm_state.lock();
            if let Some((existing, _)) = state.client.as_ref()
                && !existing.is_closed()
            {
                return Ok(Arc::clone(existing));
            }
        }

        // Serialize connects via `sm_connect_gate` so concurrent cache misses
        // single-flight onto one TCP session, while keeping `sm_state`
        // non-blocking for `invalidate_sm_client_if`.
        let _gate = match deadline {
            Some(dl) => {
                if Instant::now() >= dl {
                    return Err(NetworkSnafu {
                        message: "StreamManager connect timed out",
                    }
                    .build());
                }
                tokio::time::timeout_at(
                    tokio::time::Instant::from_std(dl),
                    self.sm_connect_gate.lock(),
                )
                .await
                .map_err(|_| {
                    NetworkSnafu {
                        message: "StreamManager connect timed out",
                    }
                    .build()
                })?
            }
            None => self.sm_connect_gate.lock().await,
        };

        let start = {
            let mut state = self.sm_state.lock();
            if let Some((existing, idx)) = state.client.as_ref() {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                let next = (*idx + 1) % self.sm_addrs.len().max(1);
                state.client = None;
                state.next_idx = next;
            }
            if self.sm_addrs.is_empty() {
                return Err(NetworkSnafu {
                    message: "no StreamManager addresses configured",
                }
                .build());
            }
            state.next_idx % self.sm_addrs.len()
        };

        let n = self.sm_addrs.len();
        let mut last_err = None;
        for offset in 0..n {
            let idx = (start + offset) % n;
            let remaining_endpoints = (n - offset) as u32;
            let connect_timeout = match deadline {
                Some(dl) => {
                    let rem = dl.saturating_duration_since(Instant::now());
                    if rem.is_zero() {
                        return Err(last_err.unwrap_or_else(|| {
                            NetworkSnafu {
                                message: "StreamManager connect timed out",
                            }
                            .build()
                        }));
                    }
                    let slice = if remaining_endpoints > 1 {
                        (rem / remaining_endpoints)
                            .max(Duration::from_millis(1))
                            .min(rem)
                    } else {
                        rem
                    };
                    self.connect_timeout.min(slice)
                }
                None => self.connect_timeout,
            };
            let addr = &self.sm_addrs[idx];
            match StreamClient::connect(addr, connect_timeout, self.request_timeout).await {
                Ok(c) => {
                    let arc = Arc::new(c);
                    // Publish session and index atomically under `sm_state` so a
                    // concurrent fast-path eviction can never have its rotation
                    // overwritten by this publication.
                    let mut state = self.sm_state.lock();
                    state.client = Some((Arc::clone(&arc), idx));
                    state.next_idx = idx;
                    return Ok(arc);
                }
                Err(e) => {
                    self.sm_state.lock().next_idx = (idx + 1) % n;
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
    /// `next_idx` past the failed endpoint in the same critical section.
    ///
    /// Uses a non-blocking mutex so invalidation never stalls behind a concurrent
    /// reconnect holding `sm_connect_gate`.
    pub(crate) fn invalidate_sm_client_if(&self, failed: &Arc<StreamClient>) {
        let mut state = self.sm_state.lock();
        let n = self.sm_addrs.len().max(1);
        if let Some((cur, idx)) = state.client.as_ref()
            && Arc::ptr_eq(cur, failed)
        {
            let next = (*idx + 1) % n;
            state.client = None;
            state.next_idx = next;
        }
    }

    #[cfg(test)]
    pub(crate) fn sm_next_idx_for_test(&self) -> usize {
        self.sm_state.lock().next_idx
    }

    #[cfg(test)]
    pub(crate) fn sm_current_idx_for_test(&self) -> Option<usize> {
        self.sm_state.lock().client.as_ref().map(|(_, idx)| *idx)
    }

    #[cfg(test)]
    pub(crate) fn publish_sm_client_for_test(&self, client: Arc<StreamClient>, idx: usize) {
        let mut state = self.sm_state.lock();
        state.client = Some((client, idx));
        state.next_idx = idx;
    }

    pub(super) fn sm_retry_attempts(&self) -> usize {
        self.sm_addrs.len().max(2)
    }

    /// Execute one logical StreamManager RPC bounded by a single absolute
    /// `deadline`, separating session eviction from operation replay.
    ///
    /// - `ReplayUncertain`: divides remaining time across remaining attempts so
    ///   failover stays within the single logical deadline, evicting the failed
    ///   session on every transport error (including the final attempt).
    /// - `BeforeDispatchOnly`: gives the full remaining budget to the RPC;
    ///   rotates on pre-dispatch failures (connect error/timeout, closed socket,
    ///   enqueue timeout), but on uncertain post-dispatch failure evicts the
    ///   failed session and propagates the error without replaying the mutation.
    pub(crate) async fn execute_sm<T, F, Fut>(
        &self,
        deadline: Instant,
        max_attempts: usize,
        policy: SmReplayPolicy,
        mut op: F,
    ) -> Result<T, StorageError>
    where
        F: FnMut(Arc<StreamClient>, Duration) -> Fut,
        Fut: Future<Output = Result<T, SmRpcError>>,
    {
        let attempts = max_attempts.max(1);
        let mut last_err: Option<StorageError> = None;

        for attempt in 0..attempts {
            let now = Instant::now();
            let Some(total_remaining) = deadline.checked_duration_since(now) else {
                break;
            };
            if total_remaining.is_zero() {
                break;
            }

            let remaining_attempts = (attempts - attempt) as u32;
            let attempt_budget =
                if policy == SmReplayPolicy::ReplayUncertain && remaining_attempts > 1 {
                    (total_remaining / remaining_attempts)
                        .max(Duration::from_millis(1))
                        .min(total_remaining)
                } else {
                    total_remaining
                };
            let attempt_deadline = now + attempt_budget;

            let sm = match self.get_sm_client(Some(attempt_deadline)).await {
                Ok(c) => c,
                Err(e @ StorageError::Io { .. }) => {
                    // `get_sm_client` already rotated through every configured
                    // endpoint; do not spin on immediate connection refusals.
                    return Err(e);
                }
                Err(e) => {
                    last_err = Some(e);
                    if attempt_deadline >= deadline {
                        break;
                    }
                    continue;
                }
            };

            let Some(rpc_budget) = attempt_deadline.checked_duration_since(Instant::now()) else {
                last_err = Some(
                    NetworkSnafu {
                        message: "RPC request timeout",
                    }
                    .build(),
                );
                continue;
            };
            if rpc_budget.is_zero() {
                last_err = Some(
                    NetworkSnafu {
                        message: "RPC request timeout",
                    }
                    .build(),
                );
                continue;
            }

            match op(Arc::clone(&sm), rpc_budget).await {
                Ok(val) => return Ok(val),
                Err(SmRpcError::ServerOrProtocol(e)) => return Err(e),
                Err(SmRpcError::BeforeDispatch(e)) => {
                    self.invalidate_sm_client_if(&sm);
                    last_err = Some(e);
                }
                Err(SmRpcError::Uncertain(e)) => {
                    self.invalidate_sm_client_if(&sm);
                    match policy {
                        SmReplayPolicy::ReplayUncertain => {
                            last_err = Some(e);
                        }
                        SmReplayPolicy::BeforeDispatchOnly => {
                            return Err(e);
                        }
                    }
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            NetworkSnafu {
                message: "RPC request timeout",
            }
            .build()
        }))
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

    /// Get or create a pooled `StreamClient` for the given ExtentNode address,
    /// bounding pool lookup, per-address slot contention, and TCP connect by `deadline`.
    pub(super) async fn get_extent_node_client_by_deadline(
        &self,
        addr: &str,
        deadline: Instant,
    ) -> Result<Arc<StreamClient>, StorageError> {
        let dl_tokio = tokio::time::Instant::from_std(deadline);
        if Instant::now() >= deadline {
            return Err(NetworkSnafu {
                message: format!("ExtentNode connect to {addr} timed out"),
            }
            .build());
        }
        let slot = {
            let mut pool = tokio::time::timeout_at(dl_tokio, self.en_pool.lock())
                .await
                .map_err(|_| {
                    NetworkSnafu {
                        message: format!("ExtentNode connect to {addr} timed out"),
                    }
                    .build()
                })?;
            if let Some(slot) = pool.get(addr) {
                Arc::clone(slot)
            } else {
                let slot = Arc::new(Mutex::new(None));
                pool.insert(addr.to_string(), Arc::clone(&slot));
                slot
            }
        };
        let mut guard = tokio::time::timeout_at(dl_tokio, slot.lock())
            .await
            .map_err(|_| {
                NetworkSnafu {
                    message: format!("ExtentNode connect to {addr} timed out"),
                }
                .build()
            })?;
        if let Some(existing) = guard.as_ref() {
            if !existing.is_closed() {
                return Ok(Arc::clone(existing));
            }
            *guard = None;
        }
        let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
            return Err(NetworkSnafu {
                message: format!("ExtentNode connect to {addr} timed out"),
            }
            .build());
        };
        if rem.is_zero() {
            return Err(NetworkSnafu {
                message: format!("ExtentNode connect to {addr} timed out"),
            }
            .build());
        }
        let connect_timeout = self.connect_timeout.min(rem);
        let client =
            Arc::new(StreamClient::connect(addr, connect_timeout, self.request_timeout).await?);
        *guard = Some(Arc::clone(&client));
        Ok(client)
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
    pub(super) async fn read_from_en_with_reconnect(
        &self,
        addr: &str,
        stream_id: StreamId,
        extent_id: ExtentId,
        bounds: ReadBounds<'_>,
    ) -> Result<(Vec<StreamRecord>, Offset, bool), StorageError> {
        let had_pooled = self.has_extent_node_client(addr).await;
        let en = self.get_extent_node_client(addr).await?;
        match en.read_bounded_with_hwm(stream_id, extent_id, bounds).await {
            Ok(res) => Ok(res),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict_extent_node_client_if(addr, &en).await;
                let fresh = self.get_extent_node_client(addr).await?;
                match fresh
                    .read_bounded_with_hwm(stream_id, extent_id, bounds)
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

    /// Publish `route` for `stream_id` only if no strictly newer epoch is
    /// already cached, preventing delayed SM responses from regressing a
    /// concurrently installed higher-epoch route.
    pub(super) async fn cache_route_if_newer(&self, stream_id: StreamId, route: StreamRoute) {
        let mut routes = self.routes.lock().await;
        if routes
            .get(&stream_id)
            .is_some_and(|cur| cur.epoch.0 > route.epoch.0)
        {
            return;
        }
        routes.insert(stream_id, route);
    }

    /// Evict the cached route for `stream_id` only if it still matches the
    /// failed `(epoch, primary_addr)`, so a concurrent refresh to a newer
    /// route is never discarded.
    pub(super) async fn evict_route_if_matches(&self, stream_id: StreamId, failed: &StreamRoute) {
        let mut routes = self.routes.lock().await;
        if routes
            .get(&stream_id)
            .is_some_and(|cur| cur.epoch == failed.epoch && cur.primary_addr == failed.primary_addr)
        {
            routes.remove(&stream_id);
        }
    }

    /// Perform a single non-blocking `DescribeStream(stream_id, 1)` lookup
    /// bounded by `deadline`.
    ///
    /// Returns:
    /// - `Ok(Some(route))` when a ready Primary extent is published (updating the route cache).
    /// - `Ok(None)` when the stream exists in metadata but is still `Pending` (0 ready extents).
    /// - `Err(StorageError::UnknownStream { .. })` when `stream_id` does not exist.
    pub(super) async fn try_refresh_route_by_deadline(
        &self,
        stream_id: StreamId,
        deadline: Instant,
    ) -> Result<Option<StreamRoute>, StorageError> {
        let extents = self
            .describe_stream_by_deadline(stream_id, 1, deadline)
            .await?;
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
        self.cache_route_if_newer(stream_id, route.clone()).await;
        Ok(Some(route))
    }

    pub(super) async fn refresh_route_by_deadline(
        &self,
        stream_id: StreamId,
        deadline: Instant,
    ) -> Result<StreamRoute, StorageError> {
        self.try_refresh_route_by_deadline(stream_id, deadline)
            .await?
            .ok_or_else(|| {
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
        self.wait_stream_ready_by_deadline(stream_id, Instant::now() + timeout, timeout)
            .await
    }

    pub(super) async fn wait_stream_ready_by_deadline(
        &self,
        stream_id: StreamId,
        deadline: Instant,
        reported_timeout: Duration,
    ) -> Result<(ExtentId, Epoch, String), StorageError> {
        let mut delay = Duration::from_millis(2);
        let timeout_err = || {
            common::errors::StreamReadyTimeoutSnafu {
                stream_id,
                timeout_ms: reported_timeout.as_millis(),
            }
            .build()
        };
        loop {
            if Instant::now() >= deadline {
                return Err(timeout_err());
            }
            let extents = match self
                .execute_sm(
                    deadline,
                    self.sm_retry_attempts(),
                    SmReplayPolicy::ReplayUncertain,
                    |sm, budget| async move {
                        sm.describe_stream_classified(stream_id, 1, budget).await
                    },
                )
                .await
            {
                Ok(e) => e,
                Err(StorageError::Network { .. } | StorageError::Io { .. })
                    if Instant::now() >= deadline =>
                {
                    return Err(timeout_err());
                }
                Err(e) => return Err(e),
            };
            if let Some(target) = extents.iter().find(|e| e.state == ExtentState::Mutable)
                && let Some(primary) = target
                    .replicas
                    .iter()
                    .find(|r| r.role == common::types::ROLE_PRIMARY && r.is_alive)
            {
                let route = StreamRoute {
                    epoch: target.epoch,
                    primary_addr: primary.node_addr.clone(),
                };
                self.cache_route_if_newer(stream_id, route).await;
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

    pub(super) async fn refresh_route_wait_ready_by_deadline(
        &self,
        stream_id: StreamId,
        deadline: Instant,
    ) -> Result<StreamRoute, StorageError> {
        let (_, epoch, primary_addr) = self
            .wait_stream_ready_by_deadline(stream_id, deadline, self.request_timeout)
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
    ///
    /// Rotates past pre-dispatch connection failures, but does not replay an
    /// ambiguous post-dispatch transport error (which evicts the failed session
    /// and propagates the error so duplicate streams/errors are never masked).
    pub async fn create_managed_wal_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        initial_writer_token: u64,
    ) -> Result<StreamId, StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let spec = CreateStreamSpec {
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            writer_token: initial_writer_token,
            topic_token: None,
        };
        self.execute_sm(
            deadline,
            self.sm_retry_attempts(),
            SmReplayPolicy::BeforeDispatchOnly,
            |sm, budget| async move {
                sm.create_stream_with_writer_token_classified(spec, budget)
                    .await
            },
        )
        .await
    }

    /// Create a broker topic partition stream (`t/{topic_id}/p/{p}`) carrying its PM-allocated
    /// [`common::topic_fence::TopicCreateToken`] so late creates are fenced by `CloseTopicCreates`.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_topic_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        topic_token: common::topic_fence::TopicCreateToken,
    ) -> Result<StreamId, StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let spec = CreateStreamSpec {
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            writer_token: 0,
            topic_token: Some(topic_token),
        };
        self.execute_sm(
            deadline,
            self.sm_retry_attempts(),
            SmReplayPolicy::BeforeDispatchOnly,
            |sm, budget| async move {
                sm.create_stream_with_writer_token_classified(spec, budget)
                    .await
            },
        )
        .await
    }

    /// Idempotently close `(namespace_id, provision_seq)` on StreamManager so no late or
    /// delayed `CreateStream` for that aborted/deleting topic can commit afterward.
    pub async fn close_topic_creates(
        &self,
        namespace_id: [u8; 16],
        provision_seq: u64,
    ) -> Result<(), StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        self.execute_sm(
            deadline,
            self.sm_retry_attempts(),
            SmReplayPolicy::ReplayUncertain,
            |sm, budget| async move {
                sm.close_topic_creates_classified(namespace_id, provision_seq, budget)
                    .await
            },
        )
        .await
    }

    /// Compare-and-advance a managed WAL stream's durable writer token on StreamManager,
    /// sealing the previous epoch under strict quorum and updating the cached Primary route.
    pub async fn fence_wal_writer(
        &self,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
    ) -> Result<crate::WalFenceProof, StorageError> {
        let deadline = Instant::now() + self.request_timeout;
        let proof = self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move {
                    sm.fence_wal_writer_classified(
                        stream_id,
                        writer_token,
                        expected_min_committed_end,
                        budget,
                    )
                    .await
                },
            )
            .await?;
        if !proof.primary_addr.is_empty() {
            self.cache_route_if_newer(
                stream_id,
                StreamRoute {
                    epoch: proof.sealed_epoch,
                    primary_addr: proof.primary_addr.clone(),
                },
            )
            .await;
        }
        Ok(proof)
    }

    /// Open a stream by name (describe or create), wait for initial readiness, and
    /// cache its Primary route, bounded by one shared logical `request_timeout` deadline.
    pub async fn open(
        &self,
        stream_name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        policy: ExtentPolicy,
    ) -> Result<StreamId, StorageError> {
        let deadline = Instant::now() + self.request_timeout;

        // 1. Describe by name first (idempotent read).
        match self
            .describe_stream_by_name_with_extents_by_deadline(stream_name, 1, deadline)
            .await
        {
            Ok((stream_id, ready)) => {
                if !ready {
                    let _ = self
                        .wait_stream_ready_by_deadline(stream_id, deadline, self.request_timeout)
                        .await?;
                }
                return Ok(stream_id);
            }
            Err(StorageError::UnknownStream { .. }) => {}
            Err(e) => return Err(e),
        }

        // 2. Stream does not exist yet: attempt strict (pre-dispatch-only) create.
        let spec = CreateStreamSpec {
            name: stream_name,
            replication_factor,
            storage_class,
            timestamp_type: TimestampType::LogAppendTime,
            policy,
            writer_token: 0,
            topic_token: None,
        };
        let (stream_id, already_ready) = match self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::BeforeDispatchOnly,
                |sm, budget| async move {
                    sm.create_stream_with_writer_token_classified(spec, budget)
                        .await
                },
            )
            .await
        {
            Ok(sid) => (sid, false),
            Err(StorageError::StreamAlreadyExists { .. }) => {
                // Concurrent creator won the name: adopt by name within the same deadline.
                self.describe_stream_by_name_with_extents_by_deadline(stream_name, 1, deadline)
                    .await?
            }
            Err(uncertain_err @ (StorageError::Network { .. } | StorageError::Io { .. })) => {
                // The failed session was already evicted. Re-describe within the
                // remaining deadline to adopt if the create actually committed; if
                // still absent, do NOT issue another unkeyed CreateStream.
                if Instant::now() < deadline {
                    if let Ok(resolved) = self
                        .describe_stream_by_name_with_extents_by_deadline(stream_name, 1, deadline)
                        .await
                    {
                        resolved
                    } else {
                        return Err(uncertain_err);
                    }
                } else {
                    return Err(uncertain_err);
                }
            }
            Err(e) => return Err(e),
        };

        // 3. Wait once for initial readiness within the same deadline.
        if !already_ready {
            let _ = self
                .wait_stream_ready_by_deadline(stream_id, deadline, self.request_timeout)
                .await?;
        }
        Ok(stream_id)
    }

    /// Resolve the current epoch after external writer isolation. Never fall back
    /// to an SM estimate when reporting the successor's committed boundary.
    pub async fn seal_for_recovery(
        &self,
        stream_id: StreamId,
    ) -> Result<(Epoch, Epoch, Offset), StorageError> {
        self.seal_for_recovery_with_timeout(stream_id, Duration::from_secs(15))
            .await
    }

    pub(crate) async fn seal_for_recovery_with_timeout(
        &self,
        stream_id: StreamId,
        wait: Duration,
    ) -> Result<(Epoch, Epoch, Offset), StorageError> {
        let deadline = Instant::now() + wait;
        let (_, previous, _) = self
            .wait_stream_ready_by_deadline(stream_id, deadline, wait)
            .await?;
        // Retry ONLY the seal RPC with the original `previous` expected epoch,
        // bounded by both the per-RPC request timeout and the overall recovery deadline.
        let seal_deadline = (Instant::now() + self.request_timeout).min(deadline);
        let (sealed, _) = self
            .execute_sm(
                seal_deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move { sm.seal_classified(stream_id, previous, budget).await },
            )
            .await?;
        let (_, current, primary) = self
            .wait_stream_ready_by_deadline(stream_id, deadline, wait)
            .await?;
        if sealed.0 <= previous.0 || current != sealed {
            return Err(InternalSnafu {
                message: format!("unresolved stream epoch for {stream_id}"),
            }
            .build());
        }
        // Bound EN acquisition and the direct primary tail query by both the
        // remaining recovery budget and the configured per-request timeout; fail
        // on expiry and never substitute an SM estimate.
        let owner = self
            .get_extent_node_client_by_deadline(&primary, deadline)
            .await?;
        let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
            return Err(NetworkSnafu {
                message: "seal_for_recovery primary offset query timed out",
            }
            .build());
        };
        let tail_budget = remaining.min(self.request_timeout);
        if tail_budget.is_zero() {
            return Err(NetworkSnafu {
                message: "seal_for_recovery primary offset query timed out",
            }
            .build());
        }
        let tail = owner
            .query_offset_classified(stream_id, true, tail_budget)
            .await
            .map_err(SmRpcError::into_storage_error)?;
        Ok((previous, current, tail))
    }

    /// Request a seal on `stream_id` at `prev_route.epoch` from StreamManager and
    /// update (or invalidate) the cached route accordingly. Returns
    /// `Ok((route_advanced, err))` where `route_advanced` is `true` iff SM returned
    /// a non-empty successor route whose `(epoch, primary_addr)` changed from
    /// `prev_route`, and `err` carries any SM rejection (e.g., under-quorum
    /// `SealedOnly` stream) so callers can surface the underlying SM error if
    /// retries exhaust.
    pub(super) async fn seal_and_update_route_by_deadline(
        &self,
        stream_id: StreamId,
        prev_route: &StreamRoute,
        deadline: Instant,
    ) -> Result<(bool, Option<StorageError>), StorageError> {
        let prev_epoch = prev_route.epoch;
        match self
            .execute_sm(
                deadline,
                self.sm_retry_attempts(),
                SmReplayPolicy::ReplayUncertain,
                |sm, budget| async move { sm.seal_classified(stream_id, prev_epoch, budget).await },
            )
            .await
        {
            Ok((new_epoch, new_primary)) if !new_primary.is_empty() => {
                let advanced =
                    new_epoch != prev_route.epoch || new_primary != prev_route.primary_addr;
                self.cache_route_if_newer(
                    stream_id,
                    StreamRoute {
                        epoch: new_epoch,
                        primary_addr: new_primary,
                    },
                )
                .await;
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
    /// [`ROUTE_VISIBILITY_WAIT`], bounded by `deadline`.
    ///
    /// `NotPrimary`, `EpochStale`, `EpochSealed`, and `SealRequired` all land
    /// here. A successor that `DescribeStream` publishes inside the wait is
    /// used directly, so a failover does not pay for a second `sm.seal()` /
    /// `RegisterExtent`. A route that never moves falls through to
    /// [`Self::seal_and_update_route_by_deadline`].
    pub(super) async fn refresh_route_or_seal_by_deadline(
        &self,
        stream_id: StreamId,
        route: &StreamRoute,
        deadline: Instant,
    ) -> Result<(bool, Option<StorageError>), StorageError> {
        let poll_deadline = (Instant::now() + ROUTE_VISIBILITY_WAIT).min(deadline);
        let outcome = poll_refreshed_route_or_seal(
            route,
            poll_deadline,
            || self.try_refresh_route_by_deadline(stream_id, deadline),
            || self.seal_and_update_route_by_deadline(stream_id, route, deadline),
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
