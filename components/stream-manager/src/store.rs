use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::allocator::Allocator;
use crate::metadata::{EpochSealResult, MetadataStore};
use crate::metrics::StreamManagerMetrics;
use bytes::Bytes;
use common::config::{
    DEFAULT_CACHE_EXTENTS, DEFAULT_EXTENT_GROWTH_FACTOR, DEFAULT_MAX_EXTENT_CAPACITY,
    DEFAULT_MIN_EXTENT_CAPACITY,
};
use common::errors::{InternalSnafu, StorageError};
use common::types::{
    Epoch, ErrorCode, ExtentId, ExtentPolicy, INITIAL_STREAM_EPOCH, Offset, Opcode, StorageClass,
    StreamConfig, StreamId,
};
use futures_util::future;
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;

/// Seal an ExtentNode's extent and return the sealed extent info.
///
/// Primary seal probe timeout in Phase 1 before falling back to Secondary quorum
/// (`docs/design.md`, ISSUE3-004). Only applied when `rf >= 2` (when secondaries exist).
const PRIMARY_SEAL_PROBE_TIMEOUT: Duration = Duration::from_millis(100);

/// Controls whether `seal_and_advance_epoch` is invoked for failure recovery or
/// planned evacuation/re-expansion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealMode {
    /// Failure recovery / client-driven seal: always runs Phase 1.
    FailureRecovery,
    /// Planned evacuation or re-expansion: pre-checks `Alive` peer capacity
    /// against the stream's configured `RF/2 + 1` quorum **before** Phase 1
    /// `SealExtentNodePrepare` so a healthy Primary is never fenced when no
    /// viable replacement replica set can be allocated.
    PlannedEvacuation,
}

/// Outcome of a planned epoch seal / migration (`SealMode::PlannedEvacuation`).
#[derive(Debug, Clone)]
pub enum PlannedSealOutcome {
    Sealed {
        new_epoch: Epoch,
        end_offset: Offset,
        new_primary: String,
        /// `true` when the successor epoch was placed at degraded RF
        /// (`replicas.len() < configured_rf`, `>= configured_rf / 2 + 1`).
        degraded: bool,
        /// `true` when a concurrent seal had already advanced `stream.epoch`
        /// past `expected_epoch`, so this call only confirmed readiness of the
        /// already-advanced epoch without performing a new seal (I2).
        already_advanced: bool,
    },
    /// Skipped before Phase 1 because fewer than `configured_rf / 2 + 1` Alive
    /// nodes were available to form a replacement write quorum.
    SkippedInsufficientPeers {
        configured_rf: usize,
        required_quorum: usize,
        available_alive: usize,
    },
}

/// Parsed reply from `SealExtentNodePrepare`.
struct SealPrepareReply {
    extent_id: ExtentId,
    start_offset: u64,
    end_offset: u64,
    first_timestamp_ms: u64,
    max_timestamp_ms: u64,
    predecessors: Vec<common::types::ExtentSummary>,
    producer_state: Option<Bytes>,
}

/// Authoritative result of sealing `(stream_id, epoch)` across Primary / Secondary quorum.
#[derive(Debug, Clone)]
pub struct SealResolution {
    pub sealed_extent_id: ExtentId,
    pub sealed_start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    /// True when Primary was unreachable, timed out, or restarted in-place without
    /// Primary state for the sealed epoch (requiring immediate DR flush on S3 streams).
    pub primary_lost_state: bool,
    /// Authoritative sealed extents (autonomous predecessors + sealed tail) to be
    /// persisted atomically inside `bump_epoch_and_seal_allocate`.
    pub reconciled_extents: Vec<(ExtentId, u64, u64, common::types::ExtentState, u64, u64)>,
    /// Replica addresses that timed out or errored during Phase 1 `SealExtentNodePrepare`,
    /// excluded when picking the replacement epoch's replica set.
    pub failed_addrs: Vec<String>,
    /// Truncated `ProducerStateTable` update directive at `end_offset` for `Epoch + 1` handoff (`IDP-002`).
    pub producer_state: common::producer_state::ProducerStateUpdate,
}

/// Classification of a `register_epoch_replicas` failure against authoritative
/// MySQL state.
enum RegisterRecovery {
    /// Another SM already bumped `stream.epoch` past the epoch we tried to register.
    EpochAdvanced(Epoch),
    /// Another SM already confirmed all replicas of this epoch (`primary_ready = 1`);
    /// our redundant `RegisterExtent` raced with a subsequent seal of the same epoch.
    AlreadyReady,
    /// The epoch is still current and still unready — propagate the registration error.
    StillUnready,
}

/// Persistent per-ExtentNode TCP connection pool for StreamManager control RPCs.
///
/// Eliminates ephemeral `TIME_WAIT` socket churn during failovers/flushes and
/// keeps `StreamClient` writer tasks alive for fire-and-forget `ForwardFlushed`
/// frames (fixing the 10ms sleep-and-abort race — blocking.md #12).
#[derive(Clone)]
struct EnClientPool {
    clients: Arc<tokio::sync::Mutex<HashMap<String, Arc<client::StreamClient>>>>,
    incarnations: Arc<tokio::sync::Mutex<HashMap<String, u64>>>,
    next_request_id: Arc<std::sync::atomic::AtomicU32>,
    connect_timeout: Duration,
    request_timeout: Duration,
}

impl Default for EnClientPool {
    fn default() -> Self {
        Self::with_timeouts(
            Duration::from_millis(common::config::DEFAULT_CONNECT_TIMEOUT_MS),
            Duration::from_millis(common::config::DEFAULT_SM_REQUEST_TIMEOUT_MS),
        )
    }
}

impl EnClientPool {
    fn with_timeouts(connect_timeout: Duration, request_timeout: Duration) -> Self {
        Self {
            clients: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            incarnations: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            next_request_id: Arc::new(std::sync::atomic::AtomicU32::new(0)),
            connect_timeout,
            request_timeout,
        }
    }

    /// Record a node's latest process `incarnation_id`. If the incarnation changed
    /// (in-place restart on the same `addr`), evict any cached TCP socket to `addr`
    /// and return `true` so callers can wake the heartbeat checker immediately.
    async fn note_incarnation(&self, addr: &str, incarnation_id: u64) -> bool {
        if incarnation_id == 0 {
            return false;
        }
        let changed = {
            let mut inc = self.incarnations.lock().await;
            match inc.insert(addr.to_string(), incarnation_id) {
                Some(prev) => prev != incarnation_id,
                None => false,
            }
        };
        if changed {
            self.clients.lock().await.remove(addr);
        }
        changed
    }

    fn alloc_request_id(&self) -> u32 {
        self.next_request_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .wrapping_add(1)
    }

    async fn get(&self, addr: &str) -> Result<Arc<client::StreamClient>, StorageError> {
        {
            let mut map = self.clients.lock().await;
            if let Some(existing) = map.get(addr) {
                if !existing.is_closed() {
                    return Ok(Arc::clone(existing));
                }
                map.remove(addr);
            }
        }
        let fresh = Arc::new(
            client::StreamClient::connect_with_timeouts(
                addr,
                self.connect_timeout,
                self.request_timeout,
            )
            .await?,
        );
        let mut map = self.clients.lock().await;
        match map.get(addr) {
            Some(existing) if !existing.is_closed() => Ok(Arc::clone(existing)),
            _ => {
                map.insert(addr.to_string(), Arc::clone(&fresh));
                Ok(fresh)
            }
        }
    }

    async fn evict(&self, addr: &str, failed: &Arc<client::StreamClient>) {
        let mut map = self.clients.lock().await;
        if map.get(addr).is_some_and(|c| Arc::ptr_eq(c, failed)) {
            map.remove(addr);
        }
    }

    /// Send a request-response frame over a pooled connection, retrying once on
    /// stale pooled `StorageError::Network`.
    async fn send_request(&self, addr: &str, frame: Frame) -> Result<Frame, StorageError> {
        let had_pooled = self
            .clients
            .lock()
            .await
            .get(addr)
            .is_some_and(|c| !c.is_closed());
        let c = self.get(addr).await?;
        match c.send_frame(frame.clone()).await {
            Ok(resp) => Ok(resp),
            Err(e) if had_pooled && matches!(e, StorageError::Network { .. }) => {
                self.evict(addr, &c).await;
                let fresh = self.get(addr).await?;
                match fresh.send_frame(frame).await {
                    Ok(resp) => Ok(resp),
                    Err(retry_err) => {
                        if matches!(retry_err, StorageError::Network { .. }) {
                            self.evict(addr, &fresh).await;
                        }
                        Err(retry_err)
                    }
                }
            }
            Err(e) => {
                if matches!(e, StorageError::Network { .. }) {
                    self.evict(addr, &c).await;
                }
                Err(e)
            }
        }
    }
}

/// Sends SealExtentNodePrepare to the EN using a pooled connection and parses SealExtentNodeResp.
async fn seal_extent_node_pooled(
    pool: &EnClientPool,
    addr: &str,
    stream_id: StreamId,
    epoch: Epoch,
    extent_id_from: ExtentId,
    start_offset: u64,
) -> Result<SealPrepareReply, StorageError> {
    let resp = pool
        .send_request(
            addr,
            Frame::new(
                VariableHeader::SealExtentNodePrepare {
                    request_id: pool.alloc_request_id(),
                    stream_id,
                    epoch,
                    extent_id_from,
                    start_offset,
                },
                None,
            ),
        )
        .await
        .map_err(|e| {
            InternalSnafu {
                message: format!("Seal to ExtentNode {addr}: {e}"),
            }
            .build()
        })?;

    if resp.is_error_response() {
        let msg = resp.error_message().to_string();
        return Err(InternalSnafu {
            message: format!("ExtentNode {addr} rejected Seal: {msg}"),
        }
        .build());
    }

    match resp.variable_header {
        VariableHeader::SealExtentNodeResp {
            extent_id,
            start_offset: so,
            end_offset,
            predecessors,
            first_timestamp_ms,
            max_timestamp_ms,
            producer_state,
            ..
        } => Ok(SealPrepareReply {
            extent_id,
            start_offset: so,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            predecessors,
            producer_state,
        }),
        other => Err(InternalSnafu {
            message: format!(
                "ExtentNode {addr} returned unexpected response: {:?}",
                other.opcode()
            ),
        }
        .build()),
    }
}

/// Query an ExtentNode for all extents it holds for a stream (used during recovery/reconciliation).
async fn report_extents_from_node_pooled(
    pool: &EnClientPool,
    addr: &str,
    stream_id: StreamId,
    epoch: Epoch,
) -> Result<Vec<(ExtentId, u64, u64, common::types::ExtentState)>, StorageError> {
    let resp = pool
        .send_request(
            addr,
            Frame::new(
                VariableHeader::ReportExtents {
                    request_id: pool.alloc_request_id(),
                    stream_id,
                    epoch,
                },
                None,
            ),
        )
        .await
        .map_err(|e| {
            InternalSnafu {
                message: format!("ReportExtents to ExtentNode {addr}: {e}"),
            }
            .build()
        })?;

    if resp.is_error_response() {
        let msg = resp.error_message().to_string();
        return Err(InternalSnafu {
            message: format!("ExtentNode {addr} rejected ReportExtents: {msg}"),
        }
        .build());
    }

    match resp.variable_header {
        VariableHeader::ReportExtentsResp { extents, .. } => Ok(extents
            .into_iter()
            .map(|e| (e.extent_id, e.start_offset, e.end_offset, e.state))
            .collect()),
        other => Err(InternalSnafu {
            message: format!(
                "ExtentNode {addr} returned unexpected response to ReportExtents: {:?}",
                other.opcode()
            ),
        }
        .build()),
    }
}

/// Number of consecutive stale-flush cycles before an un-flushed Sealed extent is
/// escalated as unrecoverable (`CARBON-016`).
const UNRECOVERABLE_STALE_ATTEMPTS: u32 = 5;

/// Maximum exponential backoff between stale-flush scans for the same Sealed extent.
const MAX_STALE_FLUSH_BACKOFF: Duration = Duration::from_secs(300);

/// Per-extent retry & escalation state for [`StreamManagerStore::flush_stale_extents`].
#[derive(Debug, Clone)]
struct StaleFlushState {
    attempts: u32,
    next_retry_at: Instant,
    escalated: bool,
}

/// The Stream Manager's request handler.
pub struct StreamManagerStore {
    pub(crate) store: MetadataStore,
    allocator: Allocator,
    en_pool: EnClientPool,
    /// Per-`(StreamId, ExtentId)` backoff and escalation state for stale S3 flush
    /// recovery (`CARBON-016`).
    stale_flush_tracker: std::sync::Mutex<HashMap<(StreamId, ExtentId), StaleFlushState>>,
    /// Multi-SM-safe suspect registry shared with `Allocator` and
    /// `heartbeat_checker` (P2-1). Clearing is driven by fresh MySQL
    /// `NodeRow.incarnation_id` / `last_heartbeat_ms`.
    suspects: Arc<crate::allocator::SuspectRegistry>,
    /// Immediate wake-up signal for `run_heartbeat_checker` (fired when an
    /// ExtentNode reconnects with a new `incarnation_id` or sends `Disconnect`).
    heartbeat_wake: Arc<tokio::sync::Notify>,
    /// Lock-free control-plane metrics exposed via Prometheus `/metrics` & OTLP (`CARBON-015`).
    pub(crate) metrics: Arc<StreamManagerMetrics>,
}

impl StreamManagerStore {
    pub fn new(store: MetadataStore) -> Self {
        Self::with_timeouts(
            store,
            Duration::from_millis(common::config::DEFAULT_CONNECT_TIMEOUT_MS),
            Duration::from_millis(common::config::DEFAULT_SM_REQUEST_TIMEOUT_MS),
        )
    }

    pub fn with_timeouts(
        store: MetadataStore,
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Self {
        let suspects = Arc::new(crate::allocator::SuspectRegistry::default());
        let allocator = Allocator::with_suspects(store.clone(), Arc::clone(&suspects));
        Self {
            store,
            allocator,
            en_pool: EnClientPool::with_timeouts(connect_timeout, request_timeout),
            stale_flush_tracker: std::sync::Mutex::new(HashMap::new()),
            suspects,
            heartbeat_wake: Arc::new(tokio::sync::Notify::new()),
            metrics: Arc::new(StreamManagerMetrics::default()),
        }
    }

    /// Access the wake-up notifier for `run_heartbeat_checker`.
    pub fn heartbeat_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.heartbeat_wake)
    }

    /// Record ExtentNode addresses that just failed an RPC (Phase 1 seal,
    /// `RegisterExtent`, or pre-flight TCP probe) as suspect until MySQL
    /// observes a fresh `Connect` / `Heartbeat` (from any SM instance).
    pub fn mark_addrs_suspect(&self, addrs: &[String]) {
        self.suspects.mark(addrs);
    }

    /// Clear suspect status for an ExtentNode address that just connected.
    pub fn clear_addr_suspect(&self, addr: &str) {
        self.suspects.clear(addr);
    }

    /// Returns `true` if `node` is still suspect relative to its fresh MySQL
    /// `NodeRow` (`incarnation_id` and `last_heartbeat_ms`).
    pub fn is_node_suspect(&self, node: &crate::metadata::NodeRow) -> bool {
        self.suspects.is_suspect_for_node(node)
    }

    /// Access lock-free StreamManager metrics (`CARBON-015`).
    pub fn metrics(&self) -> &Arc<StreamManagerMetrics> {
        &self.metrics
    }

    /// Number of Sealed extents escalated as unrecoverable by `flush_stale_extents`
    /// (`CARBON-016`).
    pub fn unrecoverable_sealed_extents_count(&self) -> u64 {
        self.metrics
            .unrecoverable_sealed_extents_total
            .load(Ordering::Relaxed)
    }

    /// Access the underlying MetadataStore (e.g., for heartbeat checker).
    pub fn store(&self) -> &MetadataStore {
        &self.store
    }

    /// Reconcile SM metadata with EN state on startup.
    ///
    /// During SM downtime, Primary ENs may have autonomously created extents
    /// (extent-full within an epoch). The NOTIFY_SEALED_EXTENT fire-and-forget
    /// notifications would have been lost. This method queries each Primary EN
    /// for its extent state and updates MySQL metadata accordingly.
    ///
    /// For each stream with an active extent:
    /// 1. Find the Primary EN from replica metadata
    /// 2. Send REPORT_EXTENTS(epoch) to the Primary
    /// 3. Call reconcile_extents to upsert any missing extents into MySQL
    ///
    /// Best-effort: failures for individual streams are logged and skipped.
    pub async fn reconcile_on_startup(&self) {
        // First repair any active extents left unready (primary_ready = 0) by a
        // previous SM crash or transient RegisterExtent failure.
        let repaired = self.repair_unready_extents().await;
        if repaired > 0 {
            info!("startup reconciliation: repaired {repaired} unready active extent(s)");
        }

        // Also re-drive any interrupted Phase 2 SealExtentNodeCommit deliveries
        // whose `commit_pending` flag is still 1 (ISSUE5-001).
        let committed = self.repair_pending_seal_commits().await;
        if committed > 0 {
            info!("startup reconciliation: completed {committed} pending Phase 2 seal commit(s)");
        }

        let streams = match self.store.get_streams_with_active_extents().await {
            Ok(s) => s,
            Err(e) => {
                warn!("startup reconciliation: failed to get active streams: {e}");
                return;
            }
        };

        if streams.is_empty() {
            info!("startup reconciliation: no active streams to reconcile");
            return;
        }

        info!(
            "startup reconciliation: checking {} stream(s) for missed extent notifications",
            streams.len()
        );

        const MAX_CONCURRENT_RECONCILE: usize = 16;
        let mut reconciled = 0u32;
        let mut skipped = 0u32;

        for batch in streams.chunks(MAX_CONCURRENT_RECONCILE) {
            let futs = batch.iter().map(|&(stream_id, epoch)| async move {
                let active = match self.store.get_active_extent(stream_id).await {
                    Ok(Some(ext)) => ext,
                    Ok(None) => return None,
                    Err(e) => {
                        warn!(
                            "startup reconciliation: get_active_extent for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let replicas = match self.store.get_replicas(stream_id, active.epoch).await {
                    Ok(r) => r,
                    Err(e) => {
                        warn!(
                            "startup reconciliation: get_replicas for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let primary_addr = match replicas.iter().find(|r| r.role == 0) {
                    Some(r) => r.node_addr.clone(),
                    None => {
                        warn!(
                            "startup reconciliation: no primary replica for stream {:?}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let en_extents = match tokio::time::timeout(
                    Duration::from_secs(2),
                    report_extents_from_node_pooled(&self.en_pool, &primary_addr, stream_id, epoch),
                )
                .await
                {
                    Ok(Ok(extents)) => extents,
                    Ok(Err(e)) => {
                        warn!(
                            "startup reconciliation: REPORT_EXTENTS to {primary_addr} for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                    Err(_) => {
                        warn!(
                            "startup reconciliation: REPORT_EXTENTS to {primary_addr} timed out for stream {:?}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                if en_extents.is_empty() {
                    return None;
                }

                if let Err(e) = self
                    .store
                    .reconcile_extents(stream_id, epoch, &en_extents)
                    .await
                {
                    warn!(
                        "startup reconciliation: reconcile_extents for stream {:?}: {e}",
                        stream_id
                    );
                    return Some(false);
                }

                Some(true)
            });

            for res in future::join_all(futs).await {
                match res {
                    Some(true) => reconciled += 1,
                    Some(false) => skipped += 1,
                    None => {}
                }
            }
        }

        info!(
            "startup reconciliation complete: {reconciled} stream(s) reconciled, {skipped} skipped"
        );
    }

    /// Register the new extent on the Primary ExtentNode and wait for its ACK.
    ///
    /// This guarantees the Primary is ready to accept appends before any client
    /// learns about the new extent (via SealStreamManagerResp or DescribeStream).
    ///
    /// Uses a 1-second timeout covering both TCP connect and the RegisterExtent
    /// round-trip. On a healthy LAN this completes in sub-millisecond; a timeout
    /// indicates the Primary is likely dead or unreachable.
    /// Eagerly register an epoch's initial extent across Primary (`role == 0`)
    /// and all Secondaries (`role >= 1`) in parallel within a single 1s timeout.
    ///
    /// All replicas in `replicas` must acknowledge before SM flips
    /// `primary_ready = 1`, ensuring every replica recorded in `stream_replica`
    /// holds live RAM state for the epoch.
    async fn register_epoch_replicas(
        &self,
        config: StreamConfig,
        extent_id: ExtentId,
        start_offset: u64,
        replicas: &[(String, u8)],
    ) -> Result<(), StorageError> {
        let (timestamp_floor_ms, trim_offset, producer_state) = if start_offset > 0 {
            let (ts_floor, trim, ps) = self
                .store
                .get_stream_epoch_bootstrap(config.stream_id)
                .await?;
            let clamped_ps = match ps.as_deref() {
                Some(b) if !b.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(b, start_offset).map_err(
                        |e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt persisted producer_state for stream {}: {e}",
                                    config.stream_id
                                ),
                            }
                            .build()
                        },
                    )?
                }
                _ => None,
            };
            (ts_floor, trim, clamped_ps)
        } else {
            (0, 0, None)
        };
        let secondary_addrs: Vec<String> = replicas
            .iter()
            .filter(|(_, role)| *role != common::types::ROLE_PRIMARY)
            .map(|(addr, _)| addr.clone())
            .collect();

        let futures: Vec<_> = replicas
            .iter()
            .map(|(addr, role)| {
                let pool = self.en_pool.clone();
                let addr = addr.clone();
                let role = *role;
                let replica_addrs = if role == common::types::ROLE_PRIMARY {
                    secondary_addrs.clone()
                } else {
                    Vec::new()
                };
                let producer_state = producer_state.clone();
                async move {
                    let result = tokio::time::timeout(Duration::from_millis(1000), async {
                        let resp = pool
                            .send_request(
                                &addr,
                                Frame::new(
                                    VariableHeader::RegisterExtent {
                                        request_id: pool.alloc_request_id(),
                                        extent_id,
                                        role,
                                        start_offset: Offset(start_offset),
                                        config,
                                        replica_addrs,
                                        timestamp_floor_ms,
                                        trim_offset,
                                        producer_state,
                                    },
                                    None,
                                ),
                            )
                            .await
                            .map_err(|e| {
                                InternalSnafu {
                                    message: format!(
                                        "RegisterExtent to ExtentNode {addr} (role={role}): {e}"
                                    ),
                                }
                                .build()
                            })?;

                        if resp.is_error_response() {
                            let msg = resp.error_message().to_string();
                            return Err(InternalSnafu {
                                message: format!(
                                    "ExtentNode {addr} (role={role}) rejected RegisterExtent: {msg}"
                                ),
                            }
                            .build());
                        }
                        Ok(())
                    })
                    .await;

                    match result {
                        Ok(Ok(())) => Ok((addr, role)),
                        Ok(Err(e)) => Err((addr, e)),
                        Err(_) => Err((
                            addr.clone(),
                            InternalSnafu {
                                message: format!(
                                    "RegisterExtent to ExtentNode {addr} (role={role}) timed out (1s)"
                                ),
                            }
                            .build(),
                        )),
                    }
                }
            })
            .collect();

        let results = future::join_all(futures).await;
        for res in results {
            if let Err((failed_addr, err)) = res {
                self.mark_addrs_suspect(&[failed_addr]);
                return Err(err);
            }
        }

        info!(
            "RegisterExtent ACK from all {} replicas: stream={}, extent={}, epoch={}, secondaries=[{}]",
            replicas.len(),
            config.stream_id,
            extent_id,
            config.epoch,
            secondary_addrs.join(", "),
        );
        Ok(())
    }
}

impl RequestHandler for StreamManagerStore {
    async fn handle_frame(
        &self,
        frame: Frame,
        _response_tx: Option<&tokio::sync::mpsc::Sender<Frame>>,
    ) -> Option<Frame> {
        self.metrics
            .rpc_requests_total
            .fetch_add(1, Ordering::Relaxed);
        let response = match frame.opcode() {
            Opcode::Connect => self.handle_connect(frame).await,
            Opcode::Heartbeat => self.handle_heartbeat(frame).await,
            Opcode::Disconnect => self.handle_disconnect(frame).await,
            Opcode::CreateStream => self.handle_create_stream(frame).await,
            Opcode::SealStreamManager => self.handle_seal_stream_manager(frame).await,
            Opcode::QueryOffset => self.handle_query_offset(frame).await,
            Opcode::DescribeStream => self.handle_describe_stream(frame).await,
            Opcode::DescribeExtent => self.handle_describe_extent(frame).await,
            Opcode::Seek => self.handle_seek(frame).await,
            Opcode::SeekTimestamp => self.handle_seek_timestamp(frame).await,
            Opcode::DescribeNode => self.handle_describe_node(frame).await,
            Opcode::IsolateNode => self.handle_isolate_node(frame).await,
            Opcode::UnisolateNode => self.handle_unisolate_node(frame).await,
            Opcode::HealReplica => self.handle_heal_replica(frame).await,
            Opcode::DeleteStream => self.handle_delete_stream(frame).await,
            Opcode::UpdateExtent => self.handle_extent_update(frame).await,
            Opcode::ReportExtents
            | Opcode::RegisterExtent
            | Opcode::Watermark
            | Opcode::SealExtentNode => {
                warn!(
                    "SM received unexpected response/fire-and-forget opcode {:?}",
                    frame.opcode()
                );
                return None;
            }
            _ => Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
                &format!("StreamManager: unsupported opcode {:?}", frame.opcode()),
                ExtentId(0),
            ),
        };
        Some(response)
    }
}

impl StreamManagerStore {
    /// ExtentNode Connect: register node identity, process incarnation, and AZ / placement-group topology.
    async fn handle_connect(&self, frame: Frame) -> Frame {
        let (
            request_id,
            node_id,
            addr,
            interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
        ) = match &frame.variable_header {
            VariableHeader::Connect {
                request_id,
                node_id,
                addr,
                heartbeat_interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
            } if !node_id.is_empty() && !addr.is_empty() => (
                *request_id,
                node_id.as_str(),
                addr.as_str(),
                *heartbeat_interval_ms,
                availability_zone.as_str(),
                placement_group.as_str(),
                *incarnation_id,
            ),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Connect metadata: node_id and addr are required",
                    ExtentId(0),
                );
            }
        };

        match self
            .store
            .register_node_with_incarnation(
                node_id,
                addr,
                interval_ms,
                availability_zone,
                placement_group,
                incarnation_id,
            )
            .await
        {
            Ok(()) => {
                let incarnation_changed = self.en_pool.note_incarnation(addr, incarnation_id).await;
                self.clear_addr_suspect(addr);
                if incarnation_changed {
                    self.heartbeat_wake.notify_one();
                }
                info!(
                    "ExtentNode registered: node_id={node_id}, addr={addr}, incarnation={incarnation_id}, interval={interval_ms}ms, az={availability_zone}, pg={placement_group}"
                );
                Frame::new(VariableHeader::ConnectAck { request_id }, None)
            }
            Err(e) => {
                error!("register_node failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// ExtentNode Heartbeat: update heartbeat timestamp and cache runtime metrics.
    async fn handle_heartbeat(&self, frame: Frame) -> Frame {
        let (request_id, node_id, metrics) = match &frame.variable_header {
            VariableHeader::Heartbeat {
                request_id,
                node_id,
                metrics,
            } if !node_id.is_empty() => (*request_id, node_id.as_str(), metrics),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Heartbeat metadata: node_id is required",
                    ExtentId(0),
                );
            }
        };

        match self.store.update_heartbeat(node_id).await {
            Ok(()) => {
                // Persist metrics to DB for load-aware placement (graceful on failure).
                if let Err(e) = self.store.persist_node_metrics(node_id, metrics).await {
                    warn!("failed to persist node metrics for {node_id}: {e}");
                }
                Frame::new(VariableHeader::HeartbeatAck { request_id }, None)
            }
            Err(e) => {
                error!("update_heartbeat failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// ExtentNode Disconnect: mark node as dead, clean up metrics, stop allocating.
    async fn handle_disconnect(&self, frame: Frame) -> Frame {
        let (request_id, node_id) = match &frame.variable_header {
            VariableHeader::Disconnect {
                request_id,
                node_id,
            } if !node_id.is_empty() => (*request_id, node_id.as_str()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid Disconnect metadata: node_id is required",
                    ExtentId(0),
                );
            }
        };

        match self.store.mark_node_dead(node_id).await {
            Ok(()) => {
                self.heartbeat_wake.notify_one();
                info!("ExtentNode disconnected: node_id={node_id}");
                Frame::new(VariableHeader::DisconnectAck { request_id }, None)
            }
            Err(e) => {
                error!("mark_node_dead on disconnect failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// CreateStream: create stream in metadata, allocate initial extent replica set, notify ExtentNodes.
    ///
    /// Variable header carries stream_name, replication_factor, and extent_capacity.
    /// `replication_factor` must be >= 1; a value of 0 is rejected with an error.
    /// If min_extent_capacity=0, the default of 8 MiB is used.
    /// If max_extent_capacity=0, the default of 256 MiB is used.
    ///
    /// Response variable header carries primary_addr.
    #[fastrace::trace(name = "sm.create_stream")]
    async fn handle_create_stream(&self, frame: Frame) -> Frame {
        let (stream_name, replication_factor, storage_class, timestamp_type, policy) =
            match &frame.variable_header {
                VariableHeader::CreateStream {
                    stream_name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    ..
                } => (
                    String::from_utf8_lossy(stream_name).to_string(),
                    *replication_factor,
                    *storage_class,
                    *timestamp_type,
                    *policy,
                ),
                _ => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        "invalid CreateStream frame",
                        ExtentId(0),
                    );
                }
            };

        // Streams must be created with a concrete replication factor. The
        // wire protocol reserves 0 as an error sentinel now that the server
        // no longer carries a default RF.
        if replication_factor == 0 {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
                "replication_factor must be >= 1",
                ExtentId(0),
            );
        }

        // Use defaults if client sends 0 values.
        let min_capacity = if policy.min_capacity == 0 {
            DEFAULT_MIN_EXTENT_CAPACITY
        } else {
            policy.min_capacity
        };
        let max_capacity = if policy.max_capacity == 0 {
            DEFAULT_MAX_EXTENT_CAPACITY
        } else {
            policy.max_capacity
        };
        if min_capacity < common::config::MIN_EXTENT_CAPACITY_FLOOR
            || max_capacity > DEFAULT_MAX_EXTENT_CAPACITY
            || min_capacity > max_capacity
        {
            return Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
                &format!(
                    "invalid extent capacity bounds: min={min_capacity}, max={max_capacity} (must satisfy {} <= min <= max <= {})",
                    common::config::MIN_EXTENT_CAPACITY_FLOOR,
                    DEFAULT_MAX_EXTENT_CAPACITY,
                ),
                ExtentId(0),
            );
        }
        let policy = ExtentPolicy {
            cache: if policy.cache == 0 {
                DEFAULT_CACHE_EXTENTS
            } else {
                policy.cache
            },
            min_capacity,
            max_capacity,
            scale_factor: if policy.scale_factor == 0 {
                DEFAULT_EXTENT_GROWTH_FACTOR
            } else {
                policy.scale_factor
            },
            enable_extent_pool: policy.enable_extent_pool,
        };

        let result = async {
            // 1. Pick nodes BEFORE touching MySQL so insufficient capacity never
            //    reserves a stream name.
            let rf = replication_factor as usize;
            let nodes = self.allocator.pick_nodes(rf, rf).await?;
            let replicas: Vec<(String, u8)> = nodes
                .iter()
                .enumerate()
                .map(|(i, n)| (n.addr.clone(), i as u8))
                .collect();
            let node_addrs: Vec<String> = replicas.iter().map(|(addr, _)| addr.clone()).collect();

            // 2. Atomically create stream + sequence + initial extent + replica rows.
            let (stream_id, extent_id) = self
                .store
                .create_stream_with_initial_extent(
                    &stream_name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    0,
                    &replicas,
                    INITIAL_STREAM_EPOCH,
                )
                .await?;

            info!(
                "extent {} allocated for stream {}: replicas={:?}",
                extent_id, stream_id, node_addrs
            );

            // 3. Eagerly register Primary + all Secondaries in parallel and wait for ACKs.
            //    If any replica registration fails, roll back the metadata so the
            //    stream name is not left orphaned without a ready replica set.
            let primary_addr = node_addrs[0].clone();
            let replicas: Vec<(String, u8)> = node_addrs
                .iter()
                .enumerate()
                .map(|(i, addr)| (addr.clone(), i as u8))
                .collect();
            let config = StreamConfig {
                stream_id,
                replication_factor: node_addrs.len() as u8,
                epoch: INITIAL_STREAM_EPOCH,
                storage_class,
                timestamp_type,
                policy,
            };

            if let Err(e) = self
                .register_epoch_replicas(config, extent_id, 0, &replicas)
                .await
            {
                warn!(
                    "register_epoch_replicas failed for initial extent {} of stream {}: {e}; cleaning up metadata",
                    extent_id, stream_id
                );
                if let Err(cleanup_err) = self.store.delete_stream(stream_id).await {
                    error!(
                        "failed to clean up stream {} after RegisterExtent failure: {cleanup_err}",
                        stream_id
                    );
                }
                return Err(e);
            }

            if let Err(e) = self
                .store
                .mark_extent_primary_ready(stream_id, extent_id)
                .await
            {
                warn!(
                    "mark_extent_primary_ready failed for initial extent {} of stream {}: {e}; cleaning up metadata",
                    extent_id, stream_id
                );
                if let Err(cleanup_err) = self.store.delete_stream(stream_id).await {
                    error!(
                        "failed to clean up stream {} after mark_extent_primary_ready failure: {cleanup_err}",
                        stream_id
                    );
                }
                return Err(e);
            }

            info!(
                "stream {stream_name} created: stream_id={}, extent_id={}, primary={primary_addr}, min_capacity={}, max_capacity={}, cache={}, scale_factor={}",
                stream_id, extent_id, policy.min_capacity, policy.max_capacity, policy.cache, policy.scale_factor
            );

            Ok::<(StreamId, ExtentId, String), StorageError>((stream_id, extent_id, primary_addr))
        }
        .await;

        match result {
            Ok((stream_id, extent_id, primary_addr)) => Frame::new(
                VariableHeader::CreateStreamResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extent_id,
                    epoch: INITIAL_STREAM_EPOCH,
                    primary_addr: Bytes::from(primary_addr),
                },
                None,
            ),
            Err(e) => {
                error!("create_stream failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// Seal an extent for a stream and allocate a new replica set.
    ///
    /// Receives SealStreamManagerRequest(stream_id, epoch) from the client.
    /// SM forwards seal to the Primary of that epoch and allocates a new extent.
    #[fastrace::trace(name = "sm.seal_stream_manager")]
    async fn handle_seal_stream_manager(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, epoch) = match &frame.variable_header {
            VariableHeader::SealStreamManagerRequest {
                request_id,
                stream_id,
                epoch,
            } => (*request_id, *stream_id, *epoch),
            _ => {
                return Frame::seal_stream_manager_resp_error(
                    frame.request_id(),
                    frame.stream_id(),
                    ErrorCode::InternalError,
                    "invalid SealStreamManagerRequest frame",
                );
            }
        };

        self.handle_epoch_seal(request_id, stream_id, epoch).await
    }

    /// Resolve the authoritative committed `(sealed_extent_id, sealed_start_offset, end_offset)`
    /// and any autonomous predecessor extents for a client-initiated or failover seal.
    ///
    /// **Phase 1** — Single bounded Primary probe (`PRIMARY_SEAL_PROBE_TIMEOUT = 100ms`
    /// for replicated streams `rf >= 2`, or standard RPC timeout for `rf == 1`).
    /// Because every replica is eagerly registered via `RegisterExtent`, an in-place
    /// restarted Primary returns `SealExtentNodeRespError(UnknownStream)` instead of
    /// fabricating `Ok(start_offset)`, cleanly triggering Secondary fallback.
    ///
    /// **Fallback** — If the Primary is unreachable, timed out, or returned an error,
    /// seal **Secondaries only** (never re-probing the failed Primary — ISSUE3-004)
    /// and require a strict intersecting seal quorum of
    /// `fallback_seal_quorum(rf) = rf - (rf / 2 + 1) + 1`.
    ///
    /// Reconciled extents are returned in [`SealResolution::reconciled_extents`] so the
    /// caller persists them atomically inside `bump_epoch_and_seal_allocate` (ISSUE3-002).
    pub async fn resolve_committed_offset(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: u64,
        epoch: Epoch,
    ) -> Result<SealResolution, StorageError> {
        let replicas = self.store.get_replicas(stream_id, epoch).await?;
        if replicas.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no replicas found for stream {} extent {}",
                    stream_id, extent_id
                ),
            }
            .build());
        }

        let rf = replicas.len();

        // Partition replicas into primary and secondaries.
        let mut primary_addr: Option<String> = None;
        let mut secondary_replicas: Vec<(String, u8)> = Vec::new();
        for replica in &replicas {
            if replica.role == 0 {
                primary_addr = Some(replica.node_addr.clone());
            } else {
                secondary_replicas.push((replica.node_addr.clone(), replica.role));
            }
        }

        // Phase 1: Single bounded Primary probe (100ms for RF>=2; standard timeout for RF=1).
        let primary_probe_timeout = if rf >= 2 {
            PRIMARY_SEAL_PROBE_TIMEOUT
        } else {
            Duration::from_millis(common::config::DEFAULT_SM_REQUEST_TIMEOUT_MS)
        };

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum PrimaryProbeFailure {
            Missing,
            ConnectOrRpcError,
            TimedOut,
        }

        let build_primary_resolution =
            |reply: SealPrepareReply| -> Result<SealResolution, StorageError> {
                let mut merged: std::collections::BTreeMap<u32, (u64, u64, u64, u64)> =
                    std::collections::BTreeMap::new();
                for p in &reply.predecessors {
                    if p.extent_id.0 <= reply.extent_id.0 {
                        merged.insert(
                            p.extent_id.0,
                            (
                                p.start_offset,
                                p.end_offset,
                                p.first_timestamp_ms,
                                p.max_timestamp_ms,
                            ),
                        );
                    }
                }
                if reply.extent_id.0 > extent_id.0 || !reply.predecessors.is_empty() {
                    merged.insert(
                        reply.extent_id.0,
                        (
                            reply.start_offset,
                            reply.end_offset,
                            reply.first_timestamp_ms,
                            reply.max_timestamp_ms,
                        ),
                    );
                }
                let reconciled_extents = merged
                    .into_iter()
                    .map(|(eid, (so, eo, min_ts, max_ts))| {
                        (
                            ExtentId(eid),
                            so,
                            eo,
                            common::types::ExtentState::Sealed,
                            min_ts,
                            max_ts,
                        )
                    })
                    .collect();
                // IDP-002: Distinguish corrupt blob (fail seal) vs truncated-to-empty / empty live
                // table (Replace(None) -> clears stale MySQL checkpoint to NULL).
                let producer_state = match reply.producer_state.as_deref() {
                    Some(blob) if !blob.is_empty() => {
                        let truncated =
                            common::producer_state::truncate_producer_state_blob(blob, reply.end_offset)
                                .map_err(|e| {
                                    InternalSnafu {
                                        message: format!(
                                            "corrupt producer_state from Primary seal for stream {stream_id}: {e}"
                                        ),
                                    }
                                    .build()
                                })?;
                        common::producer_state::ProducerStateUpdate::Replace(truncated)
                    }
                    _ => common::producer_state::ProducerStateUpdate::Replace(None),
                };
                Ok(SealResolution {
                    sealed_extent_id: reply.extent_id,
                    sealed_start_offset: reply.start_offset,
                    end_offset: reply.end_offset,
                    first_timestamp_ms: reply.first_timestamp_ms,
                    max_timestamp_ms: reply.max_timestamp_ms,
                    primary_lost_state: false,
                    reconciled_extents,
                    failed_addrs: Vec::new(),
                    producer_state,
                })
            };

        let mut failed_addrs: Vec<String> = Vec::new();
        let probe_failure = if let Some(ref addr) = primary_addr {
            match tokio::time::timeout(
                primary_probe_timeout,
                seal_extent_node_pooled(
                    &self.en_pool,
                    addr,
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                ),
            )
            .await
            {
                Ok(Ok(reply)) => {
                    info!(
                        "Primary {addr} reports committed extent={} offset={} for stream {} (fast path)",
                        reply.extent_id, reply.end_offset, stream_id
                    );
                    return build_primary_resolution(reply);
                }
                Ok(Err(e)) => {
                    warn!(
                        "Primary {addr} seal failed for stream {}, falling back to secondary quorum: {e}",
                        stream_id
                    );
                    failed_addrs.push(addr.clone());
                    PrimaryProbeFailure::ConnectOrRpcError
                }
                Err(_) => {
                    warn!(
                        "Primary {addr} seal timed out ({primary_probe_timeout:?}) for stream {}, falling back to secondary quorum",
                        stream_id
                    );
                    failed_addrs.push(addr.clone());
                    PrimaryProbeFailure::TimedOut
                }
            }
        } else {
            warn!(
                "No primary replica found for stream {} extent {}",
                stream_id, extent_id
            );
            PrimaryProbeFailure::Missing
        };

        // Fallback: Primary unreachable, timed out, or restarted without state —
        // seal Secondaries ONLY (never re-probe the failed Primary upfront — ISSUE3-004).
        let mut seal_futures = Vec::with_capacity(secondary_replicas.len());
        for (addr, role) in &secondary_replicas {
            let pool = self.en_pool.clone();
            let addr = addr.clone();
            let role = *role;
            seal_futures.push(async move {
                let result = seal_extent_node_pooled(
                    &pool,
                    &addr,
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                )
                .await;
                (addr, role, result)
            });
        }
        let seal_results = future::join_all(seal_futures).await;

        let mut secondary_resps: Vec<(ExtentId, u64, u64, u64, u64)> = Vec::new();
        let mut secondary_ps_candidates: Vec<(u64, Option<Bytes>)> = Vec::new();
        let mut merged_preds: std::collections::BTreeMap<u32, (u64, u64, u64, u64)> =
            std::collections::BTreeMap::new();

        for (addr, role, result) in &seal_results {
            match result {
                Ok(reply) => {
                    info!(
                        "Secondary {addr} reports extent={} offset={} for stream {:?}",
                        reply.extent_id, reply.end_offset, stream_id
                    );
                    secondary_resps.push((
                        reply.extent_id,
                        reply.start_offset,
                        reply.end_offset,
                        reply.first_timestamp_ms,
                        reply.max_timestamp_ms,
                    ));
                    secondary_ps_candidates.push((
                        reply.end_offset,
                        reply.producer_state.clone().filter(|b| !b.is_empty()),
                    ));
                    for p in &reply.predecessors {
                        merged_preds
                            .entry(p.extent_id.0)
                            .and_modify(|(so, eo, min_ts, max_ts)| {
                                if *so == 0 && p.start_offset > 0 {
                                    *so = p.start_offset;
                                }
                                if p.end_offset > *eo {
                                    *eo = p.end_offset;
                                    *min_ts = p.first_timestamp_ms;
                                    *max_ts = p.max_timestamp_ms;
                                }
                            })
                            .or_insert((
                                p.start_offset,
                                p.end_offset,
                                p.first_timestamp_ms,
                                p.max_timestamp_ms,
                            ));
                    }
                }
                Err(e) => {
                    warn!("Failed to seal Secondary ExtentNode {addr} (role={role}): {e}");
                    failed_addrs.push(addr.clone());
                }
            }
        }

        let (sealed_eid, sealed_start, committed, sealed_min_ts, sealed_max_ts) =
            match resolve_secondary_seal_quorum(rf, &secondary_resps) {
                Ok(res) => res,
                Err(quorum_err) => {
                    // ISSUE4-002: When Secondary quorum is unavailable (e.g. RF=2 with
                    // Secondary dead) and Phase 1 only hit the 100ms probe timeout, retry
                    // the Primary once with the full RPC timeout.
                    if probe_failure == PrimaryProbeFailure::TimedOut
                        && let Some(ref addr) = primary_addr
                    {
                        warn!(
                            "Secondary quorum unavailable for stream {} epoch {} after 100ms Primary probe timeout; \
                             retrying Primary {addr} with full RPC timeout",
                            stream_id, epoch
                        );
                        match seal_extent_node_pooled(
                            &self.en_pool,
                            addr,
                            stream_id,
                            epoch,
                            extent_id,
                            start_offset,
                        )
                        .await
                        {
                            Ok(reply) => {
                                info!(
                                    "Full-timeout Primary retry succeeded for stream {} epoch {}: extent={} offset={}",
                                    stream_id, epoch, reply.extent_id, reply.end_offset
                                );
                                return build_primary_resolution(reply);
                            }
                            Err(e) => {
                                warn!(
                                    "Full-timeout Primary retry to {addr} failed for stream {} epoch {}: {e}",
                                    stream_id, epoch
                                );
                            }
                        }
                    }
                    return Err(quorum_err);
                }
            };

        // Keep only predecessor extents at or before the quorum-resolved tail extent,
        // and include the tail extent itself with the exact quorum-resolved offsets.
        merged_preds.retain(|eid, _| *eid < sealed_eid.0);
        if sealed_eid.0 > extent_id.0 || !merged_preds.is_empty() {
            merged_preds.insert(
                sealed_eid.0,
                (sealed_start, committed, sealed_min_ts, sealed_max_ts),
            );
        }
        let reconciled_extents = merged_preds
            .into_iter()
            .map(|(eid, (so, eo, min_ts, max_ts))| {
                (
                    ExtentId(eid),
                    so,
                    eo,
                    common::types::ExtentState::Sealed,
                    min_ts,
                    max_ts,
                )
            })
            .collect();

        // Distinguish a slow live Primary (100ms probe timeout while still Alive at
        // the same process incarnation) from a Primary that died or restarted in-place.
        let primary_lost_state = match probe_failure {
            PrimaryProbeFailure::ConnectOrRpcError | PrimaryProbeFailure::Missing => true,
            PrimaryProbeFailure::TimedOut => {
                match self
                    .store
                    .get_replicas_with_liveness(stream_id, epoch)
                    .await
                {
                    Ok(latest_replicas) => {
                        !latest_replicas.iter().any(|r| r.role == 0 && r.is_alive)
                    }
                    Err(_) => true,
                }
            }
        };

        // IDP-002: Pick the highest-offset quorum Secondary's snapshot; fail closed on corrupt
        // blob and explicitly emit Replace(None) when empty or truncated to empty.
        let best_sec_ps = secondary_ps_candidates
            .into_iter()
            .filter(|(eo, _)| *eo >= committed)
            .max_by_key(|(eo, ps)| (*eo, ps.is_some()))
            .and_then(|(_, ps)| ps);
        let producer_state = match best_sec_ps.as_deref() {
            Some(blob) if !blob.is_empty() => {
                let truncated = common::producer_state::truncate_producer_state_blob(
                    blob, committed,
                )
                .map_err(|e| {
                    InternalSnafu {
                        message: format!(
                            "corrupt producer_state from Secondary seal for stream {stream_id}: {e}"
                        ),
                    }
                    .build()
                })?;
                common::producer_state::ProducerStateUpdate::Replace(truncated)
            }
            _ => common::producer_state::ProducerStateUpdate::Replace(None),
        };

        info!(
            "seal_extent: resolved committed offset via secondary quorum for extent {} stream {}: \
             committed={committed} (primary_lost_state={primary_lost_state})",
            sealed_eid, stream_id
        );
        Ok(SealResolution {
            sealed_extent_id: sealed_eid,
            sealed_start_offset: sealed_start,
            end_offset: committed,
            first_timestamp_ms: sealed_min_ts,
            max_timestamp_ms: sealed_max_ts,
            primary_lost_state,
            reconciled_extents,
            failed_addrs,
            producer_state,
        })
    }

    /// QueryOffset on StreamManager: return the total logical end offset for a stream.
    async fn handle_query_offset(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();

        match self.store.get_stream(stream_id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::UnknownStream,
                    &format!("stream {} not found", stream_id),
                    ExtentId(0),
                );
            }
            Err(e) => {
                error!("query_offset stream lookup failed: {e}");
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                );
            }
        }

        let result = async {
            let extents = self.store.get_extents(stream_id).await?;
            if extents.is_empty() {
                return Ok(Offset(0));
            }
            let last = &extents[extents.len() - 1];
            Ok::<Offset, StorageError>(Offset(last.end_offset))
        }
        .await;

        match result {
            Ok(offset) => Frame::new(
                VariableHeader::QueryOffsetResp {
                    request_id: frame.request_id(),
                    stream_id,
                    offset,
                },
                None,
            ),
            Err(e) => {
                error!("query_offset failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    // ── Management API handlers ──

    /// DeleteStream: evict replica RAM and flushed S3 objects across ExtentNodes, then remove metadata (`KB-004`).
    #[fastrace::trace(name = "sm.delete_stream")]
    async fn handle_delete_stream(&self, frame: Frame) -> Frame {
        let (request_id, stream_id) = match &frame.variable_header {
            VariableHeader::DeleteStream {
                request_id,
                stream_id,
                ..
            } => (*request_id, *stream_id),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid DeleteStream frame",
                    ExtentId(0),
                );
            }
        };

        match self.store.get_stream(stream_id).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                error!("delete_stream get_stream failed: {e}");
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                );
            }
        }

        // Collect all alive replica addresses and all flushed S3 keys across every extent.
        // KB2-003: Fail closed if describe fails so metadata is never deleted while S3 keys / arenas remain unknown.
        let extents = match self.store.describe_stream_extents(stream_id, 0).await {
            Ok(exts) => exts,
            Err(e) => {
                error!("delete_stream describe_stream_extents failed for stream {stream_id}: {e}");
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("failed to enumerate extents before delete: {e}"),
                );
            }
        };

        let mut alive_addrs: Vec<String> = Vec::new();
        let mut seen_addrs: HashSet<String> = HashSet::new();
        let mut s3_keys: Vec<String> = Vec::new();
        for ext in extents {
            if let Some(key) = ext.s3_key
                && !key.is_empty()
            {
                s3_keys.push(key);
            }
            for r in ext.replicas {
                if r.is_alive && seen_addrs.insert(r.node_addr.clone()) {
                    alive_addrs.push(r.node_addr);
                }
            }
        }

        // If S3 objects exist but no historical replica is alive, delegate S3 deletion to any alive EN.
        if !s3_keys.is_empty() && alive_addrs.is_empty() {
            match self.store.get_alive_nodes().await {
                Ok(nodes) if !nodes.is_empty() => {
                    alive_addrs.push(nodes[0].addr.clone());
                }
                Ok(_) => {
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InternalError,
                        "cannot delete flushed S3 objects: no alive ExtentNode available",
                    );
                }
                Err(e) => {
                    return Frame::delete_stream_resp_error(
                        request_id,
                        stream_id,
                        ErrorCode::InternalError,
                        &format!("failed to look up alive nodes for S3 delete: {e}"),
                    );
                }
            }
        }

        // Dispatch DeleteStream to every alive replica and verify ALL replicas & S3 deletes succeeded
        // BEFORE deleting MySQL metadata (`KB2-003`).
        if !alive_addrs.is_empty() {
            let pool = self.en_pool.clone();
            let futs: Vec<_> = alive_addrs
                .into_iter()
                .enumerate()
                .map(|(idx, addr)| {
                    let pool = pool.clone();
                    let keys_for_node = if idx == 0 {
                        s3_keys.clone()
                    } else {
                        Vec::new()
                    };
                    async move {
                        let req = Frame::new(
                            VariableHeader::DeleteStream {
                                request_id: pool.alloc_request_id(),
                                stream_id,
                                s3_keys: keys_for_node,
                            },
                            None,
                        );
                        match tokio::time::timeout(
                            Duration::from_secs(10),
                            pool.send_request(&addr, req),
                        )
                        .await
                        {
                            Ok(Ok(resp)) if !resp.is_error_response() => Ok(()),
                            Ok(Ok(resp)) => Err(format!(
                                "ExtentNode {addr} rejected DeleteStream: {}",
                                resp.error_message()
                            )),
                            Ok(Err(e)) => {
                                Err(format!("ExtentNode {addr} DeleteStream RPC failed: {e}"))
                            }
                            Err(_) => Err(format!("ExtentNode {addr} DeleteStream timed out")),
                        }
                    }
                })
                .collect();
            let outcomes = future::join_all(futs).await;
            if let Some(err_msg) = outcomes.into_iter().find_map(Result::err) {
                error!(
                    "delete_stream({stream_id}) replica/S3 cleanup failed (keeping MySQL metadata for retry): {err_msg}"
                );
                return Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &err_msg,
                );
            }
        }

        match self.store.delete_stream(stream_id).await {
            Ok(()) => {
                info!("deleted stream {stream_id}");
                Frame::new(
                    VariableHeader::DeleteStreamResp {
                        request_id,
                        stream_id,
                    },
                    None,
                )
            }
            Err(e) => {
                error!("delete_stream failed for stream {stream_id}: {e}");
                Frame::delete_stream_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                )
            }
        }
    }

    /// DescribeStream: return extent metadata with replica info and node liveness.
    ///
    /// When FLAG_DESCRIBE_STREAM_BY_NAME is set, resolves stream_name from the variable
    /// header to a StreamId first. Otherwise uses stream_id from the header directly.
    ///
    /// Response: DescribeStreamResp with encoded Vec<ExtentInfo>
    #[fastrace::trace(name = "sm.describe_stream")]
    async fn handle_describe_stream(&self, frame: Frame) -> Frame {
        let count = frame.count();

        // Resolve stream_id: by name if FLAG_DESCRIBE_STREAM_BY_NAME, else from header.
        let stream_id = if let VariableHeader::DescribeStream {
            stream_name: Some(ref name),
            ..
        } = frame.variable_header
        {
            let name_str = String::from_utf8_lossy(name);
            match self.store.get_stream_by_name(&name_str).await {
                Ok(Some(row)) => row.stream_id,
                Ok(None) => {
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::UnknownStream,
                        &format!("stream not found: {name_str}"),
                        ExtentId(0),
                    );
                }
                Err(e) => {
                    error!("get_stream_by_name failed: {e}");
                    return Frame::error_from_request(
                        &frame,
                        ErrorCode::InternalError,
                        &e.to_string(),
                        ExtentId(0),
                    );
                }
            }
        } else {
            frame.stream_id()
        };

        match self.store.describe_stream_extents(stream_id, count).await {
            Ok(extents) => Frame::new(
                VariableHeader::DescribeStreamResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extents,
                },
                None,
            ),
            Err(e) => {
                error!("describe_stream failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// DescribeExtent: return a single extent's metadata with replica info and node liveness.
    ///
    /// Payload: [extent_id:u32]
    /// Response: DescribeExtentResp with encoded Vec<ExtentInfo> (length 1)
    async fn handle_describe_extent(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let extent_id = frame.extent_id();

        match self.store.describe_extent(stream_id, extent_id).await {
            Ok(Some(info)) => Frame::new(
                VariableHeader::DescribeExtentResp {
                    request_id: frame.request_id(),
                    stream_id,
                    extents: vec![info],
                },
                None,
            ),
            Ok(None) => Frame::error_from_request(
                &frame,
                ErrorCode::UnknownStream,
                &format!(
                    "extent not found: stream={}, extent={}",
                    stream_id, extent_id
                ),
                ExtentId(0),
            ),
            Err(e) => {
                error!("describe_extent failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// Seek: resolve a logical offset to the extent that contains it.
    ///
    /// Uses the frame header's offset field as the target offset (no payload needed).
    /// Response: SeekResp with encoded Vec<ExtentInfo> (length 1).
    async fn handle_seek(&self, frame: Frame) -> Frame {
        let stream_id = frame.stream_id();
        let offset = frame.offset().0;

        match self.store.seek_extent(stream_id, offset).await {
            Ok(Some(info)) => Frame::new(
                VariableHeader::SeekResp {
                    request_id: frame.request_id(),
                    stream_id,
                    offset: Offset(offset),
                    extents: vec![info],
                },
                None,
            ),
            Ok(None) => Frame::error_from_request(
                &frame,
                ErrorCode::InvalidOffset,
                &format!(
                    "no extent contains offset {} for stream {:?}",
                    offset, stream_id
                ),
                ExtentId(0),
            ),
            Err(e) => {
                error!("seek failed: {e}");
                Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    &e.to_string(),
                    ExtentId(0),
                )
            }
        }
    }

    /// SeekTimestamp (0x36): resolve a target millisecond timestamp to either an
    /// immediate exact offset or the candidate `ExtentInfo` (sealed/flushed/active).
    #[fastrace::trace(name = "sm.seek_timestamp")]
    async fn handle_seek_timestamp(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, timestamp_ms) = match &frame.variable_header {
            VariableHeader::SeekTimestamp {
                request_id,
                stream_id,
                timestamp_ms,
            } => (*request_id, *stream_id, *timestamp_ms),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid SeekTimestamp frame",
                    ExtentId(0),
                );
            }
        };

        match self.store.seek_timestamp(stream_id, timestamp_ms).await {
            Ok(Some(res)) => Frame::new(
                VariableHeader::SeekTimestampResp {
                    request_id,
                    stream_id,
                    timestamp_ms,
                    trim_offset: res.trim_offset,
                    exact_match: res.exact_match,
                    extents: res.extents,
                },
                None,
            ),
            Ok(None) => Frame::seek_timestamp_resp_error(
                request_id,
                stream_id,
                timestamp_ms,
                ErrorCode::UnknownStream,
                &format!("stream {} not found", stream_id),
            ),
            Err(e) => {
                error!("seek_timestamp failed: {e}");
                Frame::seek_timestamp_resp_error(
                    request_id,
                    stream_id,
                    timestamp_ms,
                    ErrorCode::InternalError,
                    &e.to_string(),
                )
            }
        }
    }

    /// Deliver Phase 2 `SealExtentNodeCommit` to every live replica of a sealed
    /// extent with up to `max_attempts` inline retries, clearing
    /// `extent.commit_pending = 0` only once every still-live replica has
    /// acknowledged (ISSUE5-001).
    ///
    /// Returns `true` if commit delivery is complete (and `commit_pending` cleared).
    async fn deliver_seal_phase2_commits(
        store: MetadataStore,
        pool: EnClientPool,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    ) -> bool {
        Self::deliver_seal_phase2_commits_with_attempts(
            store,
            pool,
            stream_id,
            extent_id,
            epoch,
            start_offset,
            end_offset,
            3,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn deliver_seal_phase2_commits_with_attempts(
        store: MetadataStore,
        pool: EnClientPool,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        max_attempts: usize,
    ) -> bool {
        let max_attempts = max_attempts.max(1);
        let replicas = match store.get_replicas_with_liveness(stream_id, epoch).await {
            Ok(r) => r,
            Err(e) => {
                log::warn!(
                    "seal phase 2 commit: get_replicas_with_liveness({}, {}) failed: {e}",
                    stream_id,
                    epoch
                );
                return false;
            }
        };

        let alive_addrs: Vec<String> = replicas
            .iter()
            .filter(|r| r.is_alive)
            .map(|r| r.node_addr.clone())
            .collect();

        if alive_addrs.is_empty() {
            // No live replicas remain from that epoch/incarnation — nothing left to commit.
            let _ = store
                .clear_extent_commit_pending(stream_id, extent_id)
                .await;
            return true;
        }

        let futs = alive_addrs.into_iter().map(|addr| {
            let pool = pool.clone();
            async move {
                for attempt in 0..max_attempts {
                    let frame = rpc::frame::Frame::new(
                        rpc::frame::VariableHeader::SealExtentNodeCommit {
                            request_id: pool.alloc_request_id(),
                            stream_id,
                            extent_id,
                            epoch,
                            start_offset,
                            end_offset,
                        },
                        None,
                    );
                    match pool.send_request(&addr, frame).await {
                        Ok(resp) if !resp.is_error_response() => {
                            log::debug!(
                                "seal phase 2 commit to {addr} succeeded (stream={}, extent={}, end_offset={})",
                                stream_id,
                                extent_id,
                                end_offset
                            );
                            return (addr, true);
                        }
                        Ok(resp) => {
                            log::warn!(
                                "seal phase 2 commit to {addr} returned error (attempt {}/{}): {}",
                                attempt + 1,
                                max_attempts,
                                resp.error_message()
                            );
                        }
                        Err(e) => {
                            log::warn!(
                                "seal phase 2 commit to {addr} failed (attempt {}/{}): {e}",
                                attempt + 1,
                                max_attempts
                            );
                        }
                    }
                    if attempt + 1 < max_attempts {
                        tokio::time::sleep(Duration::from_millis(100 * (1u64 << attempt))).await;
                    }
                }
                (addr, false)
            }
        });

        let results = future::join_all(futs).await;
        let failed_addrs: Vec<String> = results
            .into_iter()
            .filter_map(|(addr, ok)| (!ok).then_some(addr))
            .collect();

        // If the old Primary (at its original incarnation) did NOT confirm
        // Phase 2 Commit — either because it is already Dead/restarted (`!is_alive`)
        // or because all 3 Commit attempts failed — immediately trigger DR
        // `FlushExtent` on surviving replicas so sealed extents from `epoch`
        // flush right away instead of pinning S3 backpressure on the new Primary
        // for `flush_staleness_threshold_ms` (300s).
        let primary_commit_succeeded = replicas.iter().any(|r| {
            r.role == common::types::ROLE_PRIMARY
                && r.is_alive
                && !failed_addrs.contains(&r.node_addr)
        });
        if !primary_commit_succeeded
            && let Ok(Some(stream_row)) = store.get_stream(stream_id).await
            && stream_row.storage_class == StorageClass::S3
        {
            let extents_to_flush: Vec<(ExtentId, u64, u64)> =
                match store.get_sealed_extents_for_epoch(stream_id, epoch).await {
                    Ok(rows) => rows
                        .into_iter()
                        .map(|r| (r.extent_id, r.start_offset, r.end_offset))
                        .collect(),
                    Err(_) => vec![(extent_id, start_offset, end_offset)],
                };
            for (eid, so, eo) in extents_to_flush {
                if eo > so {
                    for replica in &replicas {
                        if !replica.is_alive || failed_addrs.contains(&replica.node_addr) {
                            continue;
                        }
                        let pool = pool.clone();
                        let addr = replica.node_addr.clone();
                        tokio::spawn(async move {
                            let frame = rpc::frame::Frame::new(
                                rpc::frame::VariableHeader::FlushExtent {
                                    request_id: pool.alloc_request_id(),
                                    stream_id,
                                    extent_id: eid,
                                    epoch,
                                    start_offset: so,
                                    end_offset: eo,
                                },
                                None,
                            );
                            if let Err(e) = pool.send_request(&addr, frame).await {
                                log::warn!(
                                    "phase2_commit_fallback_dr: FlushExtent to {addr} failed: {e}"
                                );
                            }
                        });
                    }
                }
            }
        }

        if !failed_addrs.is_empty() {
            // Re-check liveness: if every failed replica is now Dead/restarted,
            // commit delivery to all surviving live replicas is complete.
            let still_alive_failed = match store.get_replicas_with_liveness(stream_id, epoch).await
            {
                Ok(latest) => failed_addrs
                    .iter()
                    .any(|addr| latest.iter().any(|r| r.node_addr == *addr && r.is_alive)),
                Err(_) => true,
            };
            if still_alive_failed {
                log::warn!(
                    "seal phase 2 commit still pending for stream={} extent={} epoch={} (unacked live replicas: {:?}); will retry",
                    stream_id,
                    extent_id,
                    epoch,
                    failed_addrs
                );
                return false;
            }
        }

        if let Err(e) = store
            .clear_extent_commit_pending(stream_id, extent_id)
            .await
        {
            log::warn!(
                "clear_extent_commit_pending failed for stream={} extent={}: {e}",
                stream_id,
                extent_id
            );
            return false;
        }
        true
    }

    /// Deliver Phase 2 `SealExtentNodeCommit` inline up to `inline_budget`,
    /// falling back to a detached background retry task if any live replica has
    /// not yet acknowledged within `inline_budget`.
    pub(crate) async fn deliver_seal_phase2_commits_bounded(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        inline_budget: Duration,
    ) {
        let store = self.store.clone();
        let pool = self.en_pool.clone();
        let completed = tokio::time::timeout(
            inline_budget,
            Self::deliver_seal_phase2_commits(
                store,
                pool,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            ),
        )
        .await
        .is_ok_and(|ok| ok);
        if !completed {
            self.spawn_seal_phase2_commits(
                &[],
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            );
        }
    }

    /// Spawn durable Phase 2 `SealExtentNodeCommit` delivery for a sealed extent.
    ///
    /// Runs inline retries and clears `extent.commit_pending = 0` once all live
    /// replicas acknowledge; any surviving failure stays `commit_pending = 1` and
    /// is automatically retried by [`repair_pending_seal_commits`].
    pub(crate) fn spawn_seal_phase2_commits(
        &self,
        _replicas: &[crate::metadata::StreamReplicaRow],
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    ) {
        let store = self.store.clone();
        let pool = self.en_pool.clone();
        tokio::spawn(async move {
            Self::deliver_seal_phase2_commits(
                store,
                pool,
                stream_id,
                extent_id,
                epoch,
                start_offset,
                end_offset,
            )
            .await;
        });
    }

    /// Re-drive Phase 2 `SealExtentNodeCommit` for every extent with
    /// `commit_pending = 1` until all live replicas acknowledge (ISSUE5-001).
    ///
    /// Runs in bounded concurrent batches with a single attempt per tick (the
    /// heartbeat checker itself provides the retry cadence) so unreachable nodes
    /// never block or drift the heartbeat checker loop.
    /// Returns the number of extents whose pending commit completed.
    pub async fn repair_pending_seal_commits(&self) -> usize {
        const MAX_CONCURRENT_PHASE2_REPAIRS: usize = 16;
        let pending = match self.store.get_commit_pending_extents().await {
            Ok(list) => list,
            Err(e) => {
                warn!("repair_pending_seal_commits: query failed: {e}");
                return 0;
            }
        };
        if pending.is_empty() {
            return 0;
        }
        let mut completed = 0usize;
        for chunk in pending.chunks(MAX_CONCURRENT_PHASE2_REPAIRS) {
            let futs = chunk.iter().map(|ext| {
                Self::deliver_seal_phase2_commits_with_attempts(
                    self.store.clone(),
                    self.en_pool.clone(),
                    ext.stream_id,
                    ext.extent_id,
                    ext.epoch,
                    ext.start_offset,
                    ext.end_offset,
                    1,
                )
            });
            let results = future::join_all(futs).await;
            completed += results.into_iter().filter(|ok| *ok).count();
        }
        completed
    }

    /// Classify a `register_epoch_replicas` failure for `(stream_id, epoch)` by
    /// inspecting authoritative metadata:
    /// - If `stream.epoch` already advanced past `epoch`, the caller should
    ///   confirm readiness on the newer epoch instead.
    /// - If `epoch` is still current in MySQL AND its extent is already marked
    ///   `primary_ready = 1`, another SM already finished registering all
    ///   replicas of `epoch` — our redundant `RegisterExtent` merely raced with
    ///   a subsequent Phase 1 `SealExtentNodePrepare` (which fenced `epoch` on
    ///   the EN before committing `epoch -> epoch + 1` in MySQL).
    /// - Otherwise, `epoch` is genuinely still unready and the error must be
    ///   propagated.
    async fn classify_register_failure(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<RegisterRecovery, StorageError> {
        let latest = self.store.get_stream_epoch(stream_id).await?;
        if latest.0 > epoch.0 {
            return Ok(RegisterRecovery::EpochAdvanced(latest));
        }
        if self
            .store
            .get_latest_extent_at_epoch(stream_id, epoch)
            .await?
            .is_some_and(|ext| ext.primary_ready)
        {
            return Ok(RegisterRecovery::AlreadyReady);
        }
        // Re-check stream epoch once in case a concurrent seal committed
        // `epoch -> epoch + 1` between the two queries above.
        let latest = self.store.get_stream_epoch(stream_id).await?;
        if latest.0 > epoch.0 {
            return Ok(RegisterRecovery::EpochAdvanced(latest));
        }
        Ok(RegisterRecovery::StillUnready)
    }

    /// Ensure the active extent at `epoch` (or a newer epoch if the stream
    /// advances concurrently) has been registered and acknowledged (`primary_ready = 1`)
    /// before returning the Primary address to any caller.
    ///
    /// Fast path: when `primary_ready == 1`, returns immediately with zero RPCs.
    /// Recovery path: when `primary_ready == 0` (e.g., winning manager crashed or
    /// hit a transient error between `bump_epoch_and_seal_allocate` and
    /// `register_primary`), idempotently re-drives Phase 2 `SealExtentNodeCommit`
    /// for the preceding epoch (if any), calls `register_primary`, and flips
    /// `primary_ready = 1` upon ACK.
    pub async fn ensure_epoch_primary_ready(
        &self,
        stream_id: StreamId,
        mut epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        for _ in 0..16 {
            let replicas = self.store.get_replicas(stream_id, epoch).await?;
            let primary_addr = replicas
                .iter()
                .find(|r| r.role == 0)
                .map(|r| r.node_addr.clone())
                .unwrap_or_default();

            let active = self.store.get_active_extent(stream_id).await?;
            match active {
                Some(ext) if ext.epoch == epoch => {
                    if ext.primary_ready {
                        return Ok((epoch, primary_addr));
                    }
                    if primary_addr.is_empty() {
                        return Err(InternalSnafu {
                            message: format!(
                                "no primary replica found for unready stream {stream_id} epoch {epoch}"
                            ),
                        }
                        .build());
                    }

                    // Best-effort repair of Phase 2 SealExtentNodeCommit for the
                    // immediately preceding sealed epoch in case the winning SM
                    // crashed between DB commit and Phase 2 commit.
                    if epoch.0 > 0 {
                        let prev_epoch = Epoch(epoch.0 - 1);
                        if let Ok(Some(prev_ext)) = self
                            .store
                            .get_latest_sealed_extent_for_epoch(stream_id, prev_epoch)
                            .await
                            && let Ok(prev_replicas) =
                                self.store.get_replicas(stream_id, prev_epoch).await
                        {
                            self.spawn_seal_phase2_commits(
                                &prev_replicas,
                                stream_id,
                                prev_ext.extent_id,
                                prev_epoch,
                                prev_ext.start_offset,
                                prev_ext.end_offset,
                            );
                        }
                    }

                    let stream_row = self.store.get_stream(stream_id).await?.ok_or_else(|| {
                        InternalSnafu {
                            message: format!("stream {stream_id} not found during primary repair"),
                        }
                        .build()
                    })?;
                    let replica_pairs: Vec<(String, u8)> = replicas
                        .iter()
                        .map(|r| (r.node_addr.clone(), r.role))
                        .collect();
                    let config = StreamConfig {
                        stream_id,
                        replication_factor: replicas.len() as u8,
                        epoch,
                        storage_class: stream_row.storage_class,
                        timestamp_type: stream_row.timestamp_type,
                        policy: ExtentPolicy {
                            cache: stream_row.cache_extents,
                            min_capacity: stream_row.min_extent_capacity,
                            max_capacity: stream_row.max_extent_capacity,
                            scale_factor: stream_row.extent_growth_factor,
                            enable_extent_pool: stream_row.enable_extent_pool,
                        },
                    };

                    if let Err(e) = self
                        .register_epoch_replicas(
                            config,
                            ext.extent_id,
                            ext.start_offset,
                            &replica_pairs,
                        )
                        .await
                    {
                        match self.classify_register_failure(stream_id, epoch).await? {
                            RegisterRecovery::EpochAdvanced(latest) => {
                                epoch = latest;
                                continue;
                            }
                            RegisterRecovery::AlreadyReady => {
                                return Ok((epoch, primary_addr));
                            }
                            RegisterRecovery::StillUnready => return Err(e),
                        }
                    }
                    if !self
                        .store
                        .mark_extent_primary_ready_if_current(stream_id, ext.extent_id, epoch)
                        .await?
                    {
                        let latest = self.store.get_stream_epoch(stream_id).await?;
                        if latest.0 > epoch.0 {
                            epoch = latest;
                            continue;
                        }
                    }
                    info!(
                        "primary readiness confirmed for stream {} epoch {} extent {} on {}",
                        stream_id, epoch, ext.extent_id, primary_addr
                    );
                    return Ok((epoch, primary_addr));
                }
                Some(ext) if ext.epoch.0 > epoch.0 => {
                    epoch = ext.epoch;
                    continue;
                }
                _ => {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > epoch.0 {
                        epoch = latest;
                        continue;
                    }
                    return Ok((epoch, primary_addr));
                }
            }
        }

        Err(InternalSnafu {
            message: format!(
                "stream {stream_id} advanced repeatedly while confirming primary readiness"
            ),
        }
        .build())
    }

    /// Scan for any active extents with `primary_ready = 0` and attempt to finish
    /// their Primary registration idempotently. Returns the count repaired.
    pub async fn repair_unready_extents(&self) -> usize {
        let unready = match self.store.get_unready_active_extents().await {
            Ok(list) => list,
            Err(e) => {
                warn!("repair_unready_extents: query failed: {e}");
                return 0;
            }
        };
        let mut repaired = 0usize;
        for ext in unready {
            // If any replica of this never-activated (`primary_ready = 0`) epoch
            // is currently `Draining`, reallocate onto `Alive` peers immediately
            // rather than activating an epoch on a node being decommissioned.
            let has_draining = match self
                .store
                .has_draining_replica(ext.stream_id, ext.epoch)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    warn!(
                        "repair_unready_extents: has_draining_replica({}, {}) failed: {e}",
                        ext.stream_id, ext.epoch
                    );
                    false
                }
            };
            if has_draining
                && self
                    .reallocate_unready_epoch(
                        ext.stream_id,
                        ext.epoch,
                        ext.extent_id,
                        ext.start_offset,
                    )
                    .await
                    .is_ok()
            {
                repaired += 1;
                continue;
            }
            match self
                .ensure_epoch_primary_ready(ext.stream_id, ext.epoch)
                .await
            {
                Ok((confirmed_epoch, primary_addr)) => {
                    info!(
                        "repair_unready_extents: stream {} epoch {} extent {} now ready on {}",
                        ext.stream_id, confirmed_epoch, ext.extent_id, primary_addr
                    );
                    repaired += 1;
                }
                Err(e) => {
                    warn!(
                        "repair_unready_extents: stream {} epoch {} extent {} still not ready: {e}",
                        ext.stream_id, ext.epoch, ext.extent_id
                    );
                    // If any replica of this never-activated (`primary_ready = 0`) epoch
                    // is Dead, reallocate onto surviving alive nodes instead of retrying
                    // RegisterExtent against a dead node indefinitely.
                    if let Ok(replicas) = self
                        .store
                        .get_replicas_with_liveness(ext.stream_id, ext.epoch)
                        .await
                        && replicas.iter().any(|r| !r.is_alive)
                        && self
                            .reallocate_unready_epoch(
                                ext.stream_id,
                                ext.epoch,
                                ext.extent_id,
                                ext.start_offset,
                            )
                            .await
                            .is_ok()
                    {
                        repaired += 1;
                    }
                }
            }
        }
        repaired
    }

    /// Replace an unready (`primary_ready = 0`) epoch that contains a dead replica
    /// by advancing to a fresh epoch on surviving alive nodes. Safe because
    /// `bump_epoch_if_unready` verifies `primary_ready = 0` atomically inside the
    /// MySQL transaction before advancing the epoch.
    async fn reallocate_unready_epoch(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
    ) -> Result<(), StorageError> {
        let _ = self
            .try_replace_unready_epoch(stream_id, expected_epoch, extent_id, start_offset)
            .await?;
        Ok(())
    }

    /// Atomically replace a never-activated (`primary_ready = 0`) epoch with a
    /// fresh successor epoch on surviving alive nodes without issuing Phase 1
    /// `SealExtentNodePrepare` against potentially uninitialized replicas.
    ///
    /// Returns `Ok(None)` if the target extent already flipped to
    /// `primary_ready = 1` concurrently (so `seal_and_advance_epoch` can fall
    /// through to normal Phase 1 sealing) or if the stream no longer exists.
    async fn try_replace_unready_epoch(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
    ) -> Result<Option<(Epoch, Offset, String)>, StorageError> {
        let Some(stream_row) = self.store.get_stream(stream_id).await? else {
            return Ok(None);
        };
        let rf = stream_row.replication_factor as usize;
        let quorum = rf / 2 + 1;
        let nodes = self.allocator.pick_nodes(rf, quorum).await?;
        let new_replicas: Vec<(String, u8)> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.addr.clone(), i as u8))
            .collect();

        let old_replicas = self
            .store
            .get_replicas(stream_id, expected_epoch)
            .await
            .unwrap_or_default();

        match self
            .store
            .bump_epoch_if_unready(
                stream_id,
                expected_epoch,
                extent_id,
                start_offset,
                &new_replicas,
            )
            .await?
        {
            EpochSealResult::ExtentAlreadyReady => Ok(None),
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                let (effective_epoch, primary_addr) = self
                    .ensure_epoch_primary_ready(stream_id, current_epoch)
                    .await?;
                Ok(Some((effective_epoch, Offset(0), primary_addr)))
            }
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id,
                effective_end_offset,
            } => {
                // CARBON-013: Fence surviving replicas of the replaced unready epoch
                // immediately via Phase 2 `SealExtentNodeCommit` instead of leaving
                // `commit_pending = 1` until SM restart.
                self.spawn_seal_phase2_commits(
                    &old_replicas,
                    stream_id,
                    effective_sealed_extent_id,
                    expected_epoch,
                    start_offset,
                    effective_end_offset,
                );
                let new_primary_addr = new_replicas[0].0.clone();
                let config = StreamConfig {
                    stream_id,
                    replication_factor: new_replicas.len() as u8,
                    epoch: new_epoch,
                    storage_class: stream_row.storage_class,
                    timestamp_type: stream_row.timestamp_type,
                    policy: ExtentPolicy {
                        cache: stream_row.cache_extents,
                        min_capacity: stream_row.min_extent_capacity,
                        max_capacity: stream_row.max_extent_capacity,
                        scale_factor: stream_row.extent_growth_factor,
                        enable_extent_pool: stream_row.enable_extent_pool,
                    },
                };
                if let Err(e) = self
                    .register_epoch_replicas(
                        config,
                        new_extent_id,
                        effective_end_offset,
                        &new_replicas,
                    )
                    .await
                {
                    match self.classify_register_failure(stream_id, new_epoch).await? {
                        RegisterRecovery::EpochAdvanced(latest) => {
                            let (confirmed_epoch, primary_addr) =
                                self.ensure_epoch_primary_ready(stream_id, latest).await?;
                            return Ok(Some((confirmed_epoch, Offset(0), primary_addr)));
                        }
                        RegisterRecovery::AlreadyReady => {
                            return Ok(Some((
                                new_epoch,
                                Offset(effective_end_offset),
                                new_primary_addr,
                            )));
                        }
                        RegisterRecovery::StillUnready => return Err(e),
                    }
                }
                if !self
                    .store
                    .mark_extent_primary_ready_if_current(stream_id, new_extent_id, new_epoch)
                    .await?
                {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > new_epoch.0 {
                        let (confirmed_epoch, primary_addr) =
                            self.ensure_epoch_primary_ready(stream_id, latest).await?;
                        return Ok(Some((confirmed_epoch, Offset(0), primary_addr)));
                    }
                }
                info!(
                    "try_replace_unready_epoch: replaced unready stream {} epoch {} with epoch {} extent {}",
                    stream_id, expected_epoch, new_epoch, new_extent_id
                );
                Ok(Some((
                    new_epoch,
                    Offset(effective_end_offset),
                    new_primary_addr,
                )))
            }
        }
    }

    /// Atomically seal a stream at `expected_epoch`, bump the epoch, allocate a
    /// successor extent on a healthy replica set, and register the new Primary.
    ///
    /// Shared by client-driven `handle_epoch_seal` and leader-driven proactive
    /// dead-node failover (`heartbeat_checker`).
    ///
    /// Guarantees:
    /// - Fences against `expected_epoch` inside the same MySQL transaction as
    ///   sealing, successor allocation, and replica insertion (Findings 5 & 6).
    /// - Reconciles any autonomous predecessor extents reported by the sealed EN.
    /// - Keeps the successor hidden (`primary_ready = 0`) until Primary
    ///   `RegisterExtent` ACKs, and ensures stale-seal / CAS-loser paths also
    ///   confirm Primary readiness before returning a route.
    /// - Dispatches Phase 2 `SealExtentNodeCommit` and immediate DR flush as soon
    ///   as metadata commits so a `RegisterExtent` failure never skips them.
    ///
    /// Returns `(effective_epoch, sealed_end_offset, primary_addr)`.
    pub async fn seal_and_advance_epoch(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<(Epoch, Offset, String), StorageError> {
        match self
            .seal_and_advance_epoch_with_mode(
                stream_id,
                expected_epoch,
                SealMode::FailureRecovery,
                &[],
                None,
            )
            .await?
        {
            PlannedSealOutcome::Sealed {
                new_epoch,
                end_offset,
                new_primary,
                ..
            } => Ok((new_epoch, end_offset, new_primary)),
            PlannedSealOutcome::SkippedInsufficientPeers { .. } => {
                unreachable!("FailureRecovery never skips before Phase 1")
            }
        }
    }

    /// Planned epoch migration (used by `isolate_node`, `heartbeat_checker` drain
    /// sweeps, and degraded-epoch re-expansion): pre-checks that at least
    /// `RF/2 + 1` strictly `Alive` peers exist **before** sending Phase 1
    /// `SealExtentNodePrepare`, so a healthy stream is never fenced without a
    /// viable successor replica set.
    pub async fn seal_and_advance_epoch_planned(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<PlannedSealOutcome, StorageError> {
        self.seal_and_advance_epoch_with_mode(
            stream_id,
            expected_epoch,
            SealMode::PlannedEvacuation,
            &[],
            None,
        )
        .await
    }

    async fn seal_and_advance_epoch_with_mode(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        mode: SealMode,
        extra_exclude_addrs: &[String],
        preserve_replicas: Option<&[(String, u8)]>,
    ) -> Result<PlannedSealOutcome, StorageError> {
        let seal_t0 = Instant::now();
        let current_epoch = self.store.get_stream_epoch(stream_id).await?;
        if expected_epoch.0 < current_epoch.0 {
            info!(
                "Epoch seal: requested epoch {} is stale (current={}), confirming primary readiness",
                expected_epoch, current_epoch
            );
            let (effective_epoch, primary_addr) = self
                .ensure_epoch_primary_ready(stream_id, current_epoch)
                .await?;
            return Ok(PlannedSealOutcome::Sealed {
                new_epoch: effective_epoch,
                end_offset: Offset(0),
                new_primary: primary_addr,
                degraded: false,
                already_advanced: true,
            });
        }
        if expected_epoch.0 > current_epoch.0 {
            return Err(common::errors::EpochStaleSnafu {
                stream_id,
                epoch: current_epoch,
            }
            .build());
        }

        // Look up the active extent (or latest extent at expected_epoch if an
        // autonomous or shutdown `SealedOnly` seal already sealed it without a
        // within-epoch successor) and replicas for expected_epoch.
        let (active, has_active_extent) = match self.store.get_active_extent(stream_id).await? {
            Some(ext) => (ext, true),
            None => {
                // Re-check epoch in case a concurrent seal just advanced it.
                let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
                if latest_epoch.0 > expected_epoch.0 {
                    let (effective_epoch, primary_addr) = self
                        .ensure_epoch_primary_ready(stream_id, latest_epoch)
                        .await?;
                    return Ok(PlannedSealOutcome::Sealed {
                        new_epoch: effective_epoch,
                        end_offset: Offset(0),
                        new_primary: primary_addr,
                        degraded: false,
                        already_advanced: true,
                    });
                }
                match self
                    .store
                    .get_latest_extent_at_epoch(stream_id, expected_epoch)
                    .await?
                {
                    Some(ext) => (ext, false),
                    None => {
                        return Err(InternalSnafu {
                            message: format!(
                                "no active extent for epoch seal on stream {stream_id}"
                            ),
                        }
                        .build());
                    }
                }
            }
        };

        if active.epoch != expected_epoch {
            // Active extent already belongs to a newer epoch; confirm readiness and return.
            let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
            if latest_epoch.0 > expected_epoch.0 {
                let (effective_epoch, primary_addr) = self
                    .ensure_epoch_primary_ready(stream_id, latest_epoch)
                    .await?;
                return Ok(PlannedSealOutcome::Sealed {
                    new_epoch: effective_epoch,
                    end_offset: Offset(0),
                    new_primary: primary_addr,
                    degraded: false,
                    already_advanced: true,
                });
            }
        } else if !active.primary_ready {
            // `expected_epoch` has never been published to clients (`primary_ready == 0`).
            // Replace it atomically under `primary_ready = 0` fencing rather than sending
            // `SealExtentNodePrepare` to replicas that may not have received `RegisterExtent`
            // yet (which would fence `expected_epoch` on the EN and wedge readiness if
            // Phase 1 fails with `UnknownStream`). If `primary_ready` flipped to `1`
            // concurrently, `try_replace_unready_epoch` returns `Ok(None)` and we fall
            // through to normal Phase 1 sealing.
            if let Some((new_epoch, end_offset, new_primary)) = self
                .try_replace_unready_epoch(
                    stream_id,
                    expected_epoch,
                    active.extent_id,
                    active.start_offset,
                )
                .await?
            {
                return Ok(PlannedSealOutcome::Sealed {
                    new_epoch,
                    end_offset,
                    new_primary,
                    degraded: false,
                    already_advanced: false,
                });
            }
        }

        let old_replicas = self.store.get_replicas(stream_id, expected_epoch).await?;
        let primary_addr = old_replicas
            .iter()
            .find(|r| r.role == 0)
            .map(|r| r.node_addr.clone())
            .unwrap_or_default();

        if primary_addr.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no primary replica found for stream {stream_id} epoch {expected_epoch}"
                ),
            }
            .build());
        }

        // Load stream configuration once (1 MySQL query instead of 5 separate
        // column lookups) and pre-select replacement candidates from strictly
        // `Alive` nodes BEFORE sending Phase 1 Prepare (R2-5):
        // - If fewer than `quorum` Alive nodes exist, skip cleanly without fencing.
        // - Retaining `planned_candidates` also closes the concurrent-isolation race
        //   where another node turns `Draining` mid-Phase-1: we still prefer fresh
        //   `Alive` candidates after Phase 1, but fall back to `planned_candidates`
        //   (excluding any Phase-1 failed addrs) so the fenced stream never wedges
        //   unwritable.
        let stream_row = self.store.get_stream(stream_id).await?.ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {stream_id} not found during epoch seal"),
            }
            .build()
        })?;
        let replication_factor = stream_row.replication_factor as usize;
        let cache_extents = stream_row.cache_extents;
        let min_extent_capacity = stream_row.min_extent_capacity;
        let max_extent_capacity = stream_row.max_extent_capacity;
        let extent_growth_factor = stream_row.extent_growth_factor;
        let storage_class = stream_row.storage_class;
        let timestamp_type = stream_row.timestamp_type;
        let enable_extent_pool = stream_row.enable_extent_pool;
        let quorum = replication_factor / 2 + 1;
        // ISO-10: Check `get_alive_nodes()` once before Phase 1 (skipping the
        // expensive load-scoring `allocator.pick_nodes()` DB queries on the common
        // path). Only lazily score `planned_alive_nodes` if concurrent isolation
        // drops fresh `Alive` nodes below quorum mid-Phase-1 (R2-5).
        let planned_alive_nodes = if mode == SealMode::PlannedEvacuation {
            let alive_nodes = self.store.get_alive_nodes().await?;
            if alive_nodes.len() < quorum {
                return Ok(PlannedSealOutcome::SkippedInsufficientPeers {
                    configured_rf: replication_factor,
                    required_quorum: quorum,
                    available_alive: alive_nodes.len(),
                });
            }
            Some(alive_nodes)
        } else {
            // ISO-8: When a stream is already paused `SealedOnly` (no Active extent)
            // and fewer than `quorum` Alive nodes exist, fail fast before Phase 1 so
            // repeated client retries never trigger wasted EN seal probes.
            if !has_active_extent {
                let alive_count = self.store.get_alive_nodes().await?.len();
                if alive_count < quorum {
                    return Err(InternalSnafu {
                        message: format!(
                            "need at least {quorum} alive ExtentNode nodes (desired {replication_factor}) to reopen SealedOnly stream {stream_id}, but only {alive_count} available"
                        ),
                    }
                    .build());
                }
            }
            None
        };

        // Phase 1 + Fallback: single bounded Primary probe (100ms for RF>=2) with
        // Primary continuity verification (ISSUE3-001) and Secondary-only fallback
        // (ISSUE3-004). Reconciled extents are persisted atomically inside
        // `bump_epoch_and_seal_allocate` below (ISSUE3-002).
        //
        // Fast path for durable `SealedOnly` epochs: when no `Active` extent exists
        // at `expected_epoch`, ZERO unflushed `Sealed` extents remain in `expected_epoch`
        // (so we never bypass Phase 1 / DR flush for an unflushed predecessor), and the
        // tail extent is already `Flushed` to S3 (or `StorageClass::Memory`, whose
        // volatile RAM state is ephemeral across full-cluster restarts), reopen
        // `Epoch(E + 1)` directly from durable metadata with a preserved timestamp floor.
        let can_reopen_from_metadata = if !has_active_extent {
            if storage_class == StorageClass::Memory {
                true
            } else if active.state == common::types::ExtentState::Flushed {
                !self
                    .store
                    .has_unflushed_sealed_extents_at_epoch(stream_id, expected_epoch)
                    .await?
            } else {
                false
            }
        } else {
            false
        };
        let phase1_t0 = Instant::now();
        let SealResolution {
            sealed_extent_id,
            sealed_start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            primary_lost_state,
            reconciled_extents,
            failed_addrs,
            producer_state,
        } = if can_reopen_from_metadata {
            info!(
                "Epoch seal: stream {} epoch {} has no active or unflushed Sealed extents (tail extent {} state={:?}, end_offset={}, first_ts={}, max_ts={}); reopening directly from durable metadata",
                stream_id,
                expected_epoch,
                active.extent_id,
                active.state,
                active.end_offset,
                active.first_timestamp_ms,
                active.max_timestamp_ms,
            );
            // Pass the tail extent's exact timestamps verbatim (never substituting an
            // earlier extent's timestamp when `active.max_timestamp_ms == 0`, which is
            // a legitimate `CreateTime == 0` extent). Cross-epoch `timestamp_floor_ms`
            // seeding is computed independently by `register_epoch_replicas` via
            // `get_stream_epoch_bootstrap`.
            SealResolution {
                sealed_extent_id: active.extent_id,
                sealed_start_offset: active.start_offset,
                end_offset: active.end_offset,
                first_timestamp_ms: active.first_timestamp_ms,
                max_timestamp_ms: active.max_timestamp_ms,
                primary_lost_state: false,
                reconciled_extents: Vec::new(),
                failed_addrs: Vec::new(),
                producer_state: common::producer_state::ProducerStateUpdate::Preserve,
            }
        } else {
            self.resolve_committed_offset(
                stream_id,
                active.extent_id,
                active.start_offset,
                expected_epoch,
            )
            .await?
        };
        self.metrics.record_seal_phase1(phase1_t0.elapsed());

        // Record failed Phase 1 replicas as suspect so background `ReexpandDegraded`
        // sweeps never re-allocate a degraded stream back onto a crashed node
        // before its heartbeat expires.
        self.mark_addrs_suspect(&failed_addrs);

        // Pick new replica set BEFORE touching the DB so an allocation error
        // never mutates stream.epoch. Exclude replicas that just failed/timed out
        // during Phase 1 (plus any caller-supplied `extra_exclude_addrs`, e.g.,
        // stalled minority secondaries on `N > RF` HealReplica) so a frozen or
        // asymmetrically partitioned node isn't picked before HB expiry.
        //
        // When `preserve_replicas` is provided (e.g. `HealReplica` Case 2 in-place
        // quarantine bump on `N == RF`) with contiguous roles `0..len` (Primary at
        // role 0 — M4) and none of those replicas failed Phase 1, keep the exact
        // preserved `(Primary, Secondaries)` placement so the healthy Primary does
        // not churn and the quarantined Secondary is not promoted (M3 / I1).
        let preserve_roles_valid = preserve_replicas.is_some_and(|preserved| {
            !preserved.is_empty()
                && preserved
                    .iter()
                    .enumerate()
                    .all(|(idx, (_, role))| *role == idx as u8)
        });
        debug_assert!(
            preserve_replicas.is_none() || preserve_roles_valid,
            "preserve_replicas must have contiguous roles 0..len with Primary at role 0"
        );
        let (new_replicas, degraded) = if let Some(preserved) = preserve_replicas
            && preserve_roles_valid
            && !preserved
                .iter()
                .any(|(addr, _)| failed_addrs.iter().any(|f| f == addr))
        {
            (preserved.to_vec(), preserved.len() < replication_factor)
        } else {
            let mut exclude_addrs = failed_addrs.clone();
            for addr in extra_exclude_addrs {
                if !exclude_addrs.iter().any(|existing| existing == addr) {
                    exclude_addrs.push(addr.clone());
                }
            }
            let nodes = match self
                .allocator
                .pick_nodes_excluding(replication_factor, quorum, &exclude_addrs)
                .await
            {
                Ok(fresh) => fresh,
                Err(alloc_err) => {
                    if let Some(prepicked_alive) = planned_alive_nodes {
                        // M2: Filter pre-Phase-1 fallback candidates on the full
                        // `exclude_addrs` (both `failed_addrs` and `extra_exclude_addrs`)
                        // so concurrent isolation never re-picks a stalled Secondary.
                        let surviving: Vec<_> = prepicked_alive
                            .into_iter()
                            .filter(|n| !exclude_addrs.iter().any(|ex| ex == &n.addr))
                            .collect();
                        if surviving.len() >= quorum {
                            warn!(
                                "seal_and_advance_epoch_planned: concurrent isolation reduced Alive peers below quorum ({quorum}) for stream {stream_id} during Phase 1; lazily selecting from {} pre-Phase-1 candidate(s) to keep stream writable",
                                surviving.len()
                            );
                            self.allocator
                                .select_from_candidates(
                                    surviving,
                                    replication_factor,
                                    quorum,
                                    &exclude_addrs,
                                )
                                .await
                                .map_err(|_| alloc_err)?
                        } else {
                            return Err(alloc_err);
                        }
                    } else {
                        return Err(alloc_err);
                    }
                }
            };
            let degraded = nodes.len() < replication_factor;
            let pairs: Vec<(String, u8)> = nodes
                .iter()
                .enumerate()
                .map(|(i, n)| (n.addr.clone(), i as u8))
                .collect();
            (pairs, degraded)
        };

        // Single atomic transaction: fence expected_epoch, bump epoch, reconcile
        // autonomous predecessor/sealed extents, seal target extent, allocate
        // successor extent, and persist new stream_replica rows.
        let tx_result = self
            .store
            .bump_epoch_and_seal_allocate(
                stream_id,
                expected_epoch,
                sealed_extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                &new_replicas,
                &reconciled_extents,
                &producer_state,
            )
            .await?;

        match tx_result {
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                info!(
                    "Epoch seal: stream {} already advanced to epoch {} (concurrent seal); confirming primary readiness",
                    stream_id, current_epoch
                );
                let (effective_epoch, primary_addr) = self
                    .ensure_epoch_primary_ready(stream_id, current_epoch)
                    .await?;
                Ok(PlannedSealOutcome::Sealed {
                    new_epoch: effective_epoch,
                    end_offset: Offset(0),
                    new_primary: primary_addr,
                    degraded: false,
                    already_advanced: true,
                })
            }
            EpochSealResult::ExtentAlreadyReady => {
                unreachable!("bump_epoch_and_seal_allocate never returns ExtentAlreadyReady")
            }
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id,
                effective_end_offset,
            } => {
                // Phase 2: broadcast SealExtentNodeCommit to old replicas immediately
                // after the authoritative seal commits so a RegisterExtent failure
                // never skips finalizing the old epoch's seal point.
                self.spawn_seal_phase2_commits(
                    &old_replicas,
                    stream_id,
                    effective_sealed_extent_id,
                    expected_epoch,
                    sealed_start_offset,
                    effective_end_offset,
                );

                // Immediate DR flush whenever the old Primary is unreachable OR restarted
                // in-place without state (`primary_lost_state`), regardless of whether its
                // node row is already Alive again (ISSUE3-001). Flush ALL sealed extents of
                // `expected_epoch` (including reconciled autonomous predecessors — ISSUE3-002).
                if primary_lost_state && storage_class == StorageClass::S3 {
                    self.flush_sealed_epoch_on_primary_loss(
                        &old_replicas,
                        stream_id,
                        expected_epoch,
                        effective_sealed_extent_id,
                        sealed_start_offset,
                        effective_end_offset,
                        "seal_and_advance_epoch",
                    )
                    .await;
                }

                let new_primary_addr = new_replicas[0].0.clone();
                let replica_pairs: Vec<(String, u8)> = new_replicas
                    .iter()
                    .enumerate()
                    .map(|(i, (addr, _))| (addr.clone(), i as u8))
                    .collect();
                let config = StreamConfig {
                    stream_id,
                    replication_factor: replica_pairs.len() as u8,
                    epoch: new_epoch,
                    storage_class,
                    timestamp_type,
                    policy: ExtentPolicy {
                        cache: cache_extents,
                        min_capacity: min_extent_capacity,
                        max_capacity: max_extent_capacity,
                        scale_factor: extent_growth_factor,
                        enable_extent_pool,
                    },
                };

                info!(
                    "new extent {} allocated for stream {} at epoch {}, primary={new_primary_addr} (pending eager replica registration)",
                    new_extent_id, stream_id, new_epoch
                );

                // Wait for RegisterExtent ACKs from Primary + all Secondaries before
                // marking the successor ready for client discovery. On failure,
                // primary_ready stays 0 and stale retries / leader repair re-drive it.
                if let Err(e) = self
                    .register_epoch_replicas(
                        config,
                        new_extent_id,
                        effective_end_offset,
                        &replica_pairs,
                    )
                    .await
                {
                    match self.classify_register_failure(stream_id, new_epoch).await? {
                        RegisterRecovery::EpochAdvanced(latest) => {
                            let (confirmed_epoch, primary_addr) =
                                self.ensure_epoch_primary_ready(stream_id, latest).await?;
                            return Ok(PlannedSealOutcome::Sealed {
                                new_epoch: confirmed_epoch,
                                end_offset: Offset(0),
                                new_primary: primary_addr,
                                degraded: false,
                                already_advanced: false,
                            });
                        }
                        RegisterRecovery::AlreadyReady => {
                            return Ok(PlannedSealOutcome::Sealed {
                                new_epoch,
                                end_offset: Offset(effective_end_offset),
                                new_primary: new_primary_addr,
                                degraded,
                                already_advanced: false,
                            });
                        }
                        RegisterRecovery::StillUnready => return Err(e),
                    }
                }

                if !self
                    .store
                    .mark_extent_primary_ready_if_current(stream_id, new_extent_id, new_epoch)
                    .await?
                {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > new_epoch.0 {
                        let (confirmed_epoch, primary_addr) =
                            self.ensure_epoch_primary_ready(stream_id, latest).await?;
                        return Ok(PlannedSealOutcome::Sealed {
                            new_epoch: confirmed_epoch,
                            end_offset: Offset(0),
                            new_primary: primary_addr,
                            degraded: false,
                            already_advanced: false,
                        });
                    }
                }

                self.metrics.record_seal_total(seal_t0.elapsed());
                Ok(PlannedSealOutcome::Sealed {
                    new_epoch,
                    end_offset: Offset(effective_end_offset),
                    new_primary: new_primary_addr,
                    degraded,
                    already_advanced: false,
                })
            }
        }
    }

    /// Handle epoch-based seal: SM forwards seal to the Primary of the given epoch.
    async fn handle_epoch_seal(&self, request_id: u32, stream_id: StreamId, epoch: Epoch) -> Frame {
        info!("Epoch-based seal: stream={}, epoch={}", stream_id, epoch);

        match self.seal_and_advance_epoch(stream_id, epoch).await {
            Ok((new_epoch, offset, primary_addr)) => {
                self.metrics
                    .client_seals_ok_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::SealStreamManagerResp {
                        request_id,
                        stream_id,
                        offset,
                        new_epoch,
                        primary_addr: Bytes::copy_from_slice(primary_addr.as_bytes()),
                    },
                    None,
                )
            }
            Err(StorageError::EpochStale { .. }) => {
                self.metrics
                    .client_seals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::seal_stream_manager_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::EpochStale,
                    &format!("requested epoch {} exceeds current stream epoch", epoch),
                )
            }
            Err(e) => {
                self.metrics
                    .client_seals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                if matches!(e, StorageError::Database { .. }) {
                    self.metrics
                        .mysql_errors_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                error!("epoch seal failed for stream {}: {e}", stream_id);
                Frame::seal_stream_manager_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("epoch seal: {e}"),
                )
            }
        }
    }

    /// Handle Primary-initiated proactive healing (`HealReplica`, `0x1D`) for
    /// stalled/quarantined minority Secondary replica(s) on `RF >= 3` streams:
    /// - Case 1 (`N > RF`): when `>= configured_rf` non-stalled, strictly-`Alive`,
    ///   non-suspect, TCP-reachable nodes exist, seal and reallocate excluding
    ///   `stalled_addrs` (routing around asymmetric partitions / pre-HB-expiry crashes).
    /// - Case 2 (`N == RF`): if at least one stalled Secondary is strictly `Alive`
    ///   (matching incarnation) AND TCP-reachable (i.e., quarantined on `epoch`),
    ///   bump `epoch -> epoch + 1` so `RegisterExtent` clears its quarantine in 1 RTT.
    /// - Otherwise (`Dead`, `Draining`, stale incarnation, or unreachable with no
    ///   spare node — e.g., Model 1 rolling restart): return `SkippedNoSpare`
    ///   without sealing (preserving 0-bump rolling restarts).
    async fn handle_heal_replica(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, epoch, stalled_addrs) = match &frame.variable_header {
            VariableHeader::HealReplica {
                request_id,
                stream_id,
                epoch,
                stalled_addrs,
            } => (*request_id, *stream_id, *epoch, stalled_addrs.clone()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid HealReplica frame",
                    ExtentId(0),
                );
            }
        };

        let current_epoch = match self.store.get_stream_epoch(stream_id).await {
            Ok(ep) => ep,
            Err(StorageError::UnknownStream { .. }) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_stream_epoch: {e}"),
                );
            }
        };

        if epoch.0 < current_epoch.0 {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedStaleEpoch,
                },
                None,
            );
        }
        if epoch.0 > current_epoch.0 {
            self.metrics
                .replica_heals_err_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::heal_replica_resp_error(
                request_id,
                stream_id,
                ErrorCode::EpochStale,
                &format!("requested epoch {epoch} exceeds current epoch {current_epoch}"),
            );
        }

        let stream_row = match self.store.get_stream(stream_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_stream: {e}"),
                );
            }
        };

        let configured_rf = stream_row.replication_factor as usize;
        if configured_rf < 2 {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedNoSpare,
                },
                None,
            );
        }

        let replicas = match self
            .store
            .get_replicas_with_node_state(stream_id, epoch)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_replicas_with_node_state: {e}"),
                );
            }
        };

        // Keep only addresses that actually belong to Secondary replicas of (stream, epoch).
        let mut valid_stalled: Vec<String> = Vec::new();
        for addr in &stalled_addrs {
            if replicas
                .iter()
                .any(|(r, _)| r.role >= 1 && r.node_addr == *addr)
                && !valid_stalled.iter().any(|existing| existing == addr)
            {
                valid_stalled.push(addr.clone());
            }
        }
        if valid_stalled.is_empty() {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedNoSpare,
                },
                None,
            );
        }

        let alive_nodes = match self.store.get_alive_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_alive_nodes: {e}"),
                );
            }
        };
        let alive_by_addr: std::collections::HashMap<&str, &crate::metadata::NodeRow> =
            alive_nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
        let probe_cache = tokio::sync::Mutex::new(std::collections::HashMap::<String, bool>::new());

        // L3: Fan out fast 150ms TCP reachability probes concurrently across all
        // strictly-`Alive` non-stalled candidate nodes so worst-case latency is
        // bounded to 1 × 150ms instead of O(nodes) × 150ms.
        let non_stalled_addrs: Vec<&str> = alive_nodes
            .iter()
            .filter(|n| !valid_stalled.iter().any(|s| s == &n.addr))
            .map(|n| n.addr.as_str())
            .collect();
        let non_stalled_reachable =
            future::join_all(non_stalled_addrs.iter().map(|&addr| {
                self.is_alive_peer_reachable_cached(addr, &alive_by_addr, &probe_cache)
            }))
            .await;
        let reachable_non_stalled = non_stalled_reachable.into_iter().filter(|&ok| ok).count();

        // Case 1 (`N > RF`): Deliberately require `>= configured_rf` non-stalled
        // reachable nodes before replacing `valid_stalled` (M1): replacing with
        // fewer than `configured_rf` nodes would degrade redundancy below RF,
        // whereas Case 2's in-place bump preserves full RF when the stalled peer
        // is merely quarantined.
        enum HealPlan<'a> {
            Replace { exclude: &'a [String] },
            BumpInPlace { preserved: Vec<(String, u8)> },
            Skip,
        }

        let quorum = configured_rf / 2 + 1;
        let plan = if reachable_non_stalled >= configured_rf {
            // Fire-and-forget reachability check on strictly-`Alive` stalled
            // secondaries so a crashed peer is marked suspect immediately for
            // subsequent allocations without delaying this heal path.
            let suspects = Arc::clone(&self.suspects);
            let probe_targets: Vec<String> = valid_stalled
                .iter()
                .filter(|addr| alive_by_addr.contains_key(addr.as_str()))
                .cloned()
                .collect();
            if !probe_targets.is_empty() {
                tokio::spawn(async move {
                    let futs = probe_targets.into_iter().map(|addr| {
                        let suspects = Arc::clone(&suspects);
                        async move {
                            let reachable = tokio::time::timeout(
                                Duration::from_millis(150),
                                tokio::net::TcpStream::connect(&addr),
                            )
                            .await
                            .is_ok_and(|res| res.is_ok());
                            if !reachable {
                                suspects.mark(&[addr]);
                            }
                        }
                    });
                    future::join_all(futs).await;
                });
            }
            info!(
                "handle_heal_replica: stream {} epoch {} (RF={}) has >= {configured_rf} healthy non-stalled Alive nodes; replacing stalled secondary(ies) {:?}",
                stream_id, epoch, configured_rf, valid_stalled
            );
            HealPlan::Replace {
                exclude: valid_stalled.as_slice(),
            }
        } else {
            // Case 2 (`N == RF` / no spare): concurrently probe matching-incarnation
            // strictly-`Alive` stalled Secondaries. Only bump if at least one is
            // TCP-reachable (quarantined on `epoch`); if `Dead`/`Draining`/unreachable
            // (e.g., Model 1 rolling restart), skip without sealing.
            let stalled_alive_addrs: Vec<&str> = valid_stalled
                .iter()
                .filter(|addr| {
                    replicas.iter().any(|(r, st)| {
                        r.role >= 1
                            && r.node_addr == **addr
                            && r.is_alive
                            && *st == common::types::NodeState::Alive
                    })
                })
                .map(String::as_str)
                .collect();
            let stalled_reachable = future::join_all(stalled_alive_addrs.iter().map(|&addr| {
                self.is_alive_peer_reachable_cached(addr, &alive_by_addr, &probe_cache)
            }))
            .await;
            let any_quarantined_reachable = stalled_reachable.into_iter().any(|ok| ok);

            if any_quarantined_reachable {
                // M2 + I1: All strictly-`Alive` current replicas (both non-stalled
                // and stalled) were already probed into `probe_cache` above. Build
                // a single-pass preserved replica list from reachable strictly-`Alive`
                // current replicas with the healthy Primary pinned at role 0,
                // non-stalled Secondaries next, and stalled Secondaries last — so
                // Primary never churns, dead/unreachable peers are excluded, and a
                // stalled Secondary is NEVER promoted to Primary.
                let cache = probe_cache.lock().await;
                let is_current_reachable =
                    |r: &common::types::ReplicaDetail, st: common::types::NodeState| {
                        r.is_alive
                            && st == common::types::NodeState::Alive
                            && cache.get(&r.node_addr).copied().unwrap_or(false)
                    };
                let primary_addr = replicas
                    .iter()
                    .find(|(r, st)| r.role == 0 && is_current_reachable(r, *st))
                    .map(|(r, _)| r.node_addr.clone());
                let mut ordered_addrs: Vec<String> = Vec::with_capacity(replicas.len());
                if let Some(pri) = primary_addr {
                    ordered_addrs.push(pri);
                    // Non-stalled reachable Secondaries first, then stalled reachable Secondaries.
                    for (r, st) in &replicas {
                        if r.role >= 1
                            && is_current_reachable(r, *st)
                            && !valid_stalled.iter().any(|s| s == &r.node_addr)
                        {
                            ordered_addrs.push(r.node_addr.clone());
                        }
                    }
                    for (r, st) in &replicas {
                        if r.role >= 1
                            && is_current_reachable(r, *st)
                            && valid_stalled.iter().any(|s| s == &r.node_addr)
                        {
                            ordered_addrs.push(r.node_addr.clone());
                        }
                    }
                }
                drop(cache);

                if ordered_addrs.len() >= quorum {
                    let preserved: Vec<(String, u8)> = ordered_addrs
                        .into_iter()
                        .enumerate()
                        .map(|(idx, addr)| (addr, idx as u8))
                        .collect();
                    info!(
                        "handle_heal_replica: stream {} epoch {} has reachable Alive stalled secondary(ies) {:?}; bumping epoch in-place preserving Primary (replicas={})",
                        stream_id,
                        epoch,
                        valid_stalled,
                        preserved.len()
                    );
                    HealPlan::BumpInPlace { preserved }
                } else if reachable_non_stalled >= quorum {
                    info!(
                        "handle_heal_replica: stream {} epoch {} primary unreachable; reallocating excluding stalled secondary(ies) {:?}",
                        stream_id, epoch, valid_stalled
                    );
                    HealPlan::Replace {
                        exclude: valid_stalled.as_slice(),
                    }
                } else {
                    HealPlan::Skip
                }
            } else {
                HealPlan::Skip
            }
        };

        let seal_res = match plan {
            HealPlan::Replace { exclude } => {
                self.seal_and_advance_epoch_with_mode(
                    stream_id,
                    epoch,
                    SealMode::PlannedEvacuation,
                    exclude,
                    None,
                )
                .await
            }
            HealPlan::BumpInPlace { ref preserved } => {
                self.seal_and_advance_epoch_with_mode(
                    stream_id,
                    epoch,
                    SealMode::PlannedEvacuation,
                    &[],
                    Some(preserved.as_slice()),
                )
                .await
            }
            HealPlan::Skip => {
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch: current_epoch,
                        action: common::types::HealReplicaAction::SkippedNoSpare,
                    },
                    None,
                );
            }
        };

        match seal_res {
            Ok(PlannedSealOutcome::Sealed {
                new_epoch,
                already_advanced: true,
                ..
            }) => {
                // I2: Another seal already advanced `epoch` concurrently; report
                // `SkippedStaleEpoch` instead of falsely counting `ok`, so callers
                // (including partitioned Primaries) immediately fence the stale epoch.
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch,
                        action: common::types::HealReplicaAction::SkippedStaleEpoch,
                    },
                    None,
                )
            }
            Ok(PlannedSealOutcome::Sealed {
                new_epoch,
                already_advanced: false,
                ..
            }) => {
                self.metrics
                    .replica_heals_ok_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch,
                        action: common::types::HealReplicaAction::Healed,
                    },
                    None,
                )
            }
            Ok(PlannedSealOutcome::SkippedInsufficientPeers { .. }) => {
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch: current_epoch,
                        action: common::types::HealReplicaAction::SkippedNoSpare,
                    },
                    None,
                )
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    "handle_heal_replica: seal failed for stream {} epoch {}: {e}",
                    stream_id, epoch
                );
                Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica seal: {e}"),
                )
            }
        }
    }

    /// UpdateExtent: ordered request-response lifecycle RPCs from EN.
    ///
    /// Dispatches on variant and returns `UpdateExtentAck` / `UpdateExtentError`:
    /// - Sealed: quorum-durable extent was sealed and (optionally) a successor created.
    /// - Progress: periodic offset update for an active extent (observability).
    /// - Flushed: extent was flushed to S3; SM transitions `Sealed -> Flushed` and
    ///   broadcasts ACKed `ForwardFlushed` to alive replicas.
    async fn handle_extent_update(&self, frame: Frame) -> Frame {
        match &frame.variable_header {
            VariableHeader::UpdateExtentSealed {
                request_id,
                stream_id,
                epoch,
                sealed_extent_id,
                start_offset,
                end_offset,
                new_extent_id,
                new_extent_capacity: _,
                first_timestamp_ms,
                max_timestamp_ms,
                producer_state,
            } => {
                info!(
                    "UpdateExtentSealed: stream={}, epoch={}, sealed_extent={}, range=[{}, {}), new_extent={}",
                    stream_id, epoch, sealed_extent_id, start_offset.0, end_offset.0, new_extent_id
                );
                match self
                    .store
                    .record_extent_sealed(
                        *stream_id,
                        *epoch,
                        *sealed_extent_id,
                        start_offset.0,
                        end_offset.0,
                        *first_timestamp_ms,
                        *max_timestamp_ms,
                        *new_extent_id,
                        producer_state.as_deref(),
                    )
                    .await
                {
                    Ok(epoch_active) => Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id: *request_id,
                            stream_id: *stream_id,
                            extent_id: *sealed_extent_id,
                            epoch_active,
                        },
                        None,
                    ),
                    Err(e) => {
                        warn!(
                            "Failed to record extent sealed for stream {:?}: {e}",
                            stream_id
                        );
                        let code = if matches!(e, StorageError::UnknownStream { .. }) {
                            ErrorCode::UnknownStream
                        } else {
                            ErrorCode::InternalError
                        };
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            code,
                            &format!("record_extent_sealed: {e}"),
                        )
                    }
                }
            }
            VariableHeader::UpdateExtentProgress {
                request_id,
                stream_id,
                epoch,
                extent_id,
                current_offset,
            } => {
                match self
                    .store
                    .record_extent_progress(*stream_id, *epoch, *extent_id, current_offset.0)
                    .await
                {
                    Ok(()) => Frame::new(
                        VariableHeader::UpdateExtentAck {
                            request_id: *request_id,
                            stream_id: *stream_id,
                            extent_id: *extent_id,
                            epoch_active: true,
                        },
                        None,
                    ),
                    Err(e) => {
                        warn!(
                            "Failed to record extent progress for stream {:?}: {e}",
                            stream_id
                        );
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            ErrorCode::InternalError,
                            &format!("record_extent_progress: {e}"),
                        )
                    }
                }
            }
            VariableHeader::UpdateExtentProgressBatch {
                request_id,
                entries,
            } => match self.store.record_extent_progress_batch(entries).await {
                Ok(()) => Frame::new(
                    VariableHeader::UpdateExtentAck {
                        request_id: *request_id,
                        stream_id: StreamId(0),
                        extent_id: ExtentId(0),
                        epoch_active: true,
                    },
                    None,
                ),
                Err(e) => {
                    warn!(
                        "Failed to record batched extent progress ({} entries): {e}",
                        entries.len()
                    );
                    Frame::update_extent_error(
                        *request_id,
                        StreamId(0),
                        ErrorCode::InternalError,
                        &format!("record_extent_progress_batch: {e}"),
                    )
                }
            },
            VariableHeader::UpdateExtentFlushed {
                request_id,
                stream_id,
                epoch,
                extent_id,
                start_offset,
                end_offset,
                s3_key,
                first_timestamp_ms,
                max_timestamp_ms,
            } => {
                info!(
                    "UpdateExtentFlushed: stream={}, epoch={}, extent={}, start_offset={}, end_offset={}",
                    stream_id, epoch, extent_id, start_offset.0, end_offset.0
                );
                match self
                    .store
                    .record_extent_flushed(
                        *stream_id,
                        *epoch,
                        *extent_id,
                        start_offset.0,
                        end_offset.0,
                        s3_key.as_deref(),
                        *first_timestamp_ms,
                        *max_timestamp_ms,
                    )
                    .await
                {
                    Ok(true) => {
                        // Authoritatively broadcast ACKed ForwardFlushed to all alive replicas
                        // ONLY when MySQL confirmed the extent is Flushed at the exact
                        // authoritative [start_offset, end_offset) for this epoch.
                        self.broadcast_forward_flushed(*stream_id, *epoch, *extent_id)
                            .await;
                        Frame::new(
                            VariableHeader::UpdateExtentAck {
                                request_id: *request_id,
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch_active: true,
                            },
                            None,
                        )
                    }
                    Ok(false) => {
                        warn!(
                            "Skipping ForwardFlushed broadcast for rejected/stale flush: stream={}, epoch={}, extent={}",
                            stream_id, epoch, extent_id
                        );
                        Frame::new(
                            VariableHeader::UpdateExtentAck {
                                request_id: *request_id,
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch_active: false,
                            },
                            None,
                        )
                    }
                    Err(e) => {
                        warn!(
                            "Failed to record extent flushed for stream {:?}: {e}",
                            stream_id
                        );
                        let code = if matches!(e, StorageError::UnknownStream { .. }) {
                            ErrorCode::UnknownStream
                        } else {
                            ErrorCode::InternalError
                        };
                        Frame::update_extent_error(
                            *request_id,
                            *stream_id,
                            code,
                            &format!("record_extent_flushed: {e}"),
                        )
                    }
                }
            }
            _ => {
                warn!(
                    "handle_extent_update called with unexpected header: {:?}",
                    frame.opcode()
                );
                Frame::update_extent_error(
                    frame.request_id(),
                    frame.stream_id(),
                    ErrorCode::InternalError,
                    "unexpected UpdateExtent variant",
                )
            }
        }
    }

    /// Deliver ACKed `ForwardFlushed` RPCs to all alive replicas for an extent
    /// with bounded retries (3 attempts, 100ms/200ms backoff).
    async fn broadcast_forward_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
    ) {
        let replicas = match self
            .store
            .get_replicas_with_liveness(stream_id, epoch)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!(
                    "broadcast_forward_flushed: failed to get replicas for stream={} epoch={}: {e}",
                    stream_id, epoch
                );
                return;
            }
        };
        for replica in replicas.into_iter().filter(|r| r.is_alive) {
            let pool = self.en_pool.clone();
            let addr = replica.node_addr;
            let sid = stream_id;
            let eid = extent_id;
            let ep = epoch;
            tokio::spawn(async move {
                let backoffs = [Duration::from_millis(100), Duration::from_millis(200)];
                for attempt in 0..3 {
                    let frame = Frame::new(
                        VariableHeader::ForwardFlushed {
                            request_id: pool.alloc_request_id(),
                            stream_id: sid,
                            extent_id: eid,
                            epoch: ep,
                        },
                        None,
                    );
                    match pool.send_request(&addr, frame).await {
                        Ok(resp) if !resp.is_error_response() => return,
                        Ok(resp) => {
                            log::warn!(
                                "broadcast_forward_flushed: {addr} error (attempt {}/3): {}",
                                attempt + 1,
                                resp.error_message(),
                            );
                        }
                        Err(e) => {
                            log::warn!(
                                "broadcast_forward_flushed: failed to deliver to {addr} (attempt {}/3): {e}",
                                attempt + 1,
                            );
                        }
                    }
                    if let Some(delay) = backoffs.get(attempt) {
                        tokio::time::sleep(*delay).await;
                    }
                }
            });
        }
    }

    /// Scan for sealed extents past the staleness threshold and delegate flush
    /// to ALL alive replicas with per-extent exponential backoff and
    /// unrecoverable-extent escalation (`CARBON-016`). Called by the heartbeat
    /// checker (leader only).
    pub async fn flush_stale_extents(&self, threshold_ms: u32) {
        let threshold_secs = (threshold_ms as u64).div_ceil(1000);
        let stale = match self.store.get_stale_sealed_extents(threshold_secs).await {
            Ok(s) => s,
            Err(e) => {
                log::warn!("flush_stale_extents: query failed: {e}");
                return;
            }
        };

        // Prune tracker entries for extents that have since transitioned to Flushed.
        {
            let active_keys: HashSet<(StreamId, ExtentId)> =
                stale.iter().map(|e| (e.stream_id, e.extent_id)).collect();
            let mut tracker = self
                .stale_flush_tracker
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            tracker.retain(|k, _| active_keys.contains(k));
        }

        if stale.is_empty() {
            return;
        }
        log::info!(
            "flush_stale_extents: found {} stale sealed extent(s)",
            stale.len()
        );

        let now = Instant::now();
        let base_backoff_ms = (threshold_ms as u64).clamp(1_000, 15_000);

        for extent in &stale {
            let key = (extent.stream_id, extent.extent_id);

            // Check per-extent backoff window before querying replicas / sending RPCs.
            {
                let tracker = self
                    .stale_flush_tracker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(state) = tracker.get(&key)
                    && now < state.next_retry_at
                {
                    continue;
                }
            }

            // Query replicas WITH liveness + incarnation check (`CARBON-016`) so dead
            // or in-place-restarted replicas are not dialed repeatedly.
            let replicas = match self
                .store
                .get_replicas_with_liveness(extent.stream_id, extent.epoch)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    log::warn!(
                        "flush_stale_extents: failed to get replicas for stream={} epoch={}: {e}",
                        extent.stream_id,
                        extent.epoch
                    );
                    continue;
                }
            };

            let alive_replicas: Vec<crate::metadata::StreamReplicaRow> = replicas
                .into_iter()
                .filter(|r| r.is_alive)
                .map(|r| crate::metadata::StreamReplicaRow {
                    stream_id: extent.stream_id,
                    epoch: extent.epoch,
                    node_addr: r.node_addr,
                    role: r.role,
                })
                .collect();

            // Update backoff & check unrecoverable escalation threshold.
            let (attempts, should_escalate) = {
                let mut tracker = self
                    .stale_flush_tracker
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let entry = tracker.entry(key).or_insert_with(|| StaleFlushState {
                    attempts: 0,
                    next_retry_at: now,
                    escalated: false,
                });
                entry.attempts = entry.attempts.saturating_add(1);
                let shift = entry.attempts.saturating_sub(1).min(8);
                let backoff = Duration::from_millis(base_backoff_ms.saturating_mul(1u64 << shift))
                    .min(MAX_STALE_FLUSH_BACKOFF);
                entry.next_retry_at = now + backoff;

                let is_unrecoverable =
                    alive_replicas.is_empty() || entry.attempts >= UNRECOVERABLE_STALE_ATTEMPTS;
                let escalate_now = is_unrecoverable && !entry.escalated;
                if escalate_now {
                    entry.escalated = true;
                }
                (entry.attempts, escalate_now)
            };

            if should_escalate {
                self.metrics
                    .unrecoverable_sealed_extents_total
                    .fetch_add(1, Ordering::Relaxed);
                error!(
                    "UNRECOVERABLE_SEALED_EXTENT: stream={} extent={} epoch={} range=[{}, {}) \
                     remains un-flushed after {} stale-flush attempt(s) with {} alive replica(s) — \
                     operator intervention / partial S3 DR inspection required",
                    extent.stream_id,
                    extent.extent_id,
                    extent.epoch,
                    extent.start_offset,
                    extent.end_offset,
                    attempts,
                    alive_replicas.len(),
                );
            }

            if alive_replicas.is_empty() {
                continue;
            }

            self.metrics
                .stale_flushes_delegated_total
                .fetch_add(1, Ordering::Relaxed);
            self.send_flush_extent_to_all_replicas(
                &alive_replicas,
                extent.stream_id,
                extent.extent_id,
                extent.epoch,
                extent.start_offset,
                extent.end_offset,
                "flush_stale_extents",
            )
            .await;
        }
    }

    /// Send FlushExtent to ALL alive replicas for a sealed extent.
    ///
    /// Primary outage is a data integrity emergency — all secondaries upload
    /// concurrently to maximize the chance that at least one completes before
    /// further failures. S3 PUT is idempotent so concurrent uploads to the
    /// same key are safe. Includes the dead Primary (best-effort, in case it
    /// recovered). Each send is request-response via `tokio::spawn`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn send_flush_extent_to_all_replicas(
        &self,
        replicas: &[crate::metadata::StreamReplicaRow],
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        caller: &str,
    ) {
        let mut sent_count = 0u32;
        for replica in replicas {
            let pool = self.en_pool.clone();
            let addr = replica.node_addr.clone();
            let sid = stream_id;
            let eid = extent_id;
            let ep = epoch;
            let so = start_offset;
            let eo = end_offset;
            let tag = caller.to_string();
            tokio::spawn(async move {
                let frame = rpc::frame::Frame::new(
                    rpc::frame::VariableHeader::FlushExtent {
                        request_id: pool.alloc_request_id(),
                        stream_id: sid,
                        extent_id: eid,
                        epoch: ep,
                        start_offset: so,
                        end_offset: eo,
                    },
                    None,
                );
                match pool.send_request(&addr, frame).await {
                    Ok(resp) => {
                        log::info!(
                            "{tag}: FlushExtent to {addr} for stream={sid} extent={eid} responded: {:?}",
                            resp.opcode(),
                        );
                    }
                    Err(e) => {
                        log::warn!("{tag}: FlushExtent send to {addr} failed: {e}",);
                    }
                }
            });
            sent_count += 1;
        }
        if sent_count > 0 {
            log::info!(
                "{caller}: dispatched FlushExtent to {sent_count} replica(s) for stream={stream_id} extent={extent_id}",
            );
        } else {
            log::warn!("{caller}: no replicas available for stream={stream_id} extent={extent_id}",);
        }
    }
}

/// Minimum number of replicas that must be sealed when the Primary is
/// unreachable to guarantee quorum intersection with EVERY possible write quorum.
///
/// Write quorum is `Q_w = rf / 2 + 1` (Primary + `rf / 2` secondaries).
/// By pigeonhole principle, sealing `Q_s = rf - Q_w + 1` replicas guarantees:
/// 1. No split-brain: remaining unsealed replicas (`Q_w - 1`) cannot form a
///    write quorum even if the Primary is partitioned rather than dead.
/// 2. Zero ACKed data loss: every ACKed record is on at least one sealed replica,
///    so `max(sealed_offsets)` recovers all committed data.
///
/// Examples: RF=1 -> 1, RF=2 -> 1, RF=3 -> 2, RF=4 -> 2, RF=5 -> 3.
pub(crate) fn fallback_seal_quorum(rf: usize) -> usize {
    let write_quorum = rf / 2 + 1;
    rf.saturating_sub(write_quorum) + 1
}

/// Resolve `(sealed_extent_id, sealed_start_offset, committed_end_offset, min_ts, max_ts)` from
/// secondary seal responses when the Primary is unreachable.
pub(crate) fn resolve_secondary_seal_quorum(
    rf: usize,
    secondary_responses: &[(ExtentId, u64, u64, u64, u64)],
) -> Result<(ExtentId, u64, u64, u64, u64), StorageError> {
    let required = fallback_seal_quorum(rf);
    if secondary_responses.len() < required {
        return Err(InternalSnafu {
            message: format!(
                "insufficient replicas for seal quorum (RF={rf}): need {required} sealed secondaries, got {}",
                secondary_responses.len()
            ),
        }
        .build());
    }
    secondary_responses
        .iter()
        .copied()
        .max_by_key(|&(eid, _, end_offset, _, _)| (eid.0, end_offset))
        .ok_or_else(|| {
            InternalSnafu {
                message: "no ExtentNodes responded to seal",
            }
            .build()
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_seal_quorum_intersects_every_write_quorum() {
        assert_eq!(fallback_seal_quorum(1), 1);
        assert_eq!(fallback_seal_quorum(2), 1);
        assert_eq!(fallback_seal_quorum(3), 2);
        assert_eq!(fallback_seal_quorum(4), 2);
        assert_eq!(fallback_seal_quorum(5), 3);
    }

    #[test]
    fn rf3_fallback_seal_rejects_single_secondary_to_prevent_split_brain() {
        // Under RF=3, sealing only 1 secondary leaves {Primary, Secondary2}
        // able to form a 2-node write quorum — must fail closed.
        let res = resolve_secondary_seal_quorum(3, &[(ExtentId(1), 0, 100, 1000, 1100)]);
        assert!(res.is_err());

        // Sealing both secondaries intersects every RF=3 write quorum and picks
        // the highest (extent_id, end_offset), preserving all ACKed writes and
        // autonomous extent rollovers.
        let picked = resolve_secondary_seal_quorum(
            3,
            &[
                (ExtentId(1), 0, 900, 1000, 1900),
                (ExtentId(2), 1000, 1050, 2000, 2050),
            ],
        )
        .expect("2 sealed secondaries satisfy RF=3 seal quorum");
        assert_eq!(picked, (ExtentId(2), 1000, 1050, 2000, 2050));
    }
}
