mod epoch_reconciler;
mod extent_updates_and_flush;
mod heal_replica;
mod node_and_stream_handlers;
mod repair_stream;
mod seal_advance;
mod seal_phase2;
mod seal_resolution;
mod startup_and_register;
pub(crate) mod stream_gate;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::allocator::Allocator;
use crate::metadata::MetadataStore;
use crate::metrics::StreamManagerMetrics;
use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ErrorCode, ExtentId, Offset, Opcode, StreamId};
use log::warn;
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
    /// Planned evacuation or SealedOnly reopening: pre-checks `Alive` peer capacity
    /// against the stream's configured `RF/2 + 1` quorum **before** Phase 1
    /// `SealExtentNodePrepare` so a healthy Primary is never fenced when no
    /// viable replacement replica set can be allocated.
    PlannedEvacuation,
    /// Planned degraded-RF re-expansion (`ReexpandDegraded`): pre-checks that at
    /// least `configured_rf` non-suspect `Alive` nodes exist **before** Phase 1
    /// so a concurrent `IsolateNode`/`Disconnect` can never turn a re-expansion
    /// into a pointless same-width epoch bump.
    PlannedReexpand,
    /// Operator-initiated force-seal (`RepairStream` with `accept_data_loss = true`):
    /// attempts normal Phase 1 + Secondary quorum first (zero data loss if possible),
    /// then falls back to best-effort surviving Secondary or durable metadata floor.
    ForceRepair,
}

/// How Phase 1 resolved the authoritative seal offset for an epoch bump.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealResolutionSource {
    /// Normal zero-loss resolution via Primary, intersecting Secondary quorum,
    /// `JournalS3` full-cluster journal recovery, or durable `SealedOnly` metadata.
    NormalQuorum,
    /// Automatic data-loss recovery for `Memory`/`S3` when every replica of the
    /// epoch affirmatively returned `UnknownStream` (confirmed full RAM wipe).
    AutoAllUnknownStream,
    /// Manual `RepairStream` force-seal resolved from `>= 1` surviving Secondary
    /// below `fallback_seal_quorum(rf)` (best-effort; triggers DR S3 flush).
    ManualSurvivor,
    /// Manual `RepairStream` force-seal resolved from durable metadata floor
    /// when zero replicas responded with extent state.
    ManualMetadataFloor,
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
        /// `true` when this seal accepted potential data loss.
        data_loss: bool,
        /// Provenance of the committed offset resolution.
        resolution_source: SealResolutionSource,
        /// Count of non-`Flushed` extents in the old epoch pruned/collapsed
        /// when resolved from the durable metadata floor.
        lost_unflushed_extents: u32,
    },
    /// Skipped before Phase 1 because fewer than `configured_rf / 2 + 1` Alive
    /// nodes were available to form a replacement write quorum.
    SkippedInsufficientPeers {
        configured_rf: usize,
        required_quorum: usize,
        available_alive: usize,
    },
}

#[derive(Debug)]
enum SealProbeError {
    Missing { previous_journal_owner: u64 },
    Failed(StorageError),
}

impl std::fmt::Display for SealProbeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing { .. } => f.write_str("unknown stream"),
            Self::Failed(e) => e.fmt(f),
        }
    }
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
    recovered_from_journal: bool,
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
    /// `true` when resolution fell back below quorum (potential data loss).
    pub data_loss: bool,
    /// Provenance of the resolved seal point.
    pub resolution_source: SealResolutionSource,
    /// Number of non-`Flushed` extents in `expected_epoch` lost when resolved from
    /// durable metadata floor.
    pub lost_unflushed_extents: u32,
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
    /// and return `true` so callers can wake the SM controller immediately.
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
) -> Result<SealPrepareReply, SealProbeError> {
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
        })
        .map_err(SealProbeError::Failed)?;

    if resp.is_error_response() {
        if let VariableHeader::SealExtentNodeRespError {
            stream_id: sid,
            error_code: ErrorCode::UnknownStream,
            previous_journal_owner,
            ..
        } = resp.variable_header
            && sid == stream_id
        {
            return Err(SealProbeError::Missing {
                previous_journal_owner,
            });
        }
        let msg = resp.error_message().to_string();
        return Err(SealProbeError::Failed(
            InternalSnafu {
                message: format!("ExtentNode {addr} rejected Seal: {msg}"),
            }
            .build(),
        ));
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
            recovered_from_journal,
            ..
        } => Ok(SealPrepareReply {
            extent_id,
            start_offset: so,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            predecessors,
            producer_state,
            recovered_from_journal,
        }),
        other => Err(InternalSnafu {
            message: format!(
                "ExtentNode {addr} returned unexpected response: {:?}",
                other.opcode()
            ),
        }
        .build()),
    }
    .map_err(SealProbeError::Failed)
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

/// Maximum non-terminal `epoch_transition` rows reconciled concurrently per
/// sweep wave (leaves headroom on the default 32-connection MySQL pool for
/// leadership lease renewal and client RPCs while letting OpenRaft group-commit
/// concurrent proposals into a single WAL sync).
pub(crate) const TRANSITION_SWEEP_BATCH_SIZE: u32 = 24;

/// The Stream Manager's request handler.
#[derive(Clone)]
pub struct StreamManagerStore {
    pub(crate) store: MetadataStore,
    allocator: Allocator,
    en_pool: EnClientPool,
    /// Per-`(StreamId, ExtentId)` backoff and escalation state for stale S3 flush
    /// recovery (`CARBON-016`).
    stale_flush_tracker: Arc<std::sync::Mutex<HashMap<(StreamId, ExtentId), StaleFlushState>>>,
    /// Leader-local suspect registry shared with `Allocator` and
    /// `controller`. Cleared directly on `Connect` / `Heartbeat` and
    /// reset via [`Self::on_became_leader`] on every `follower -> leader` transition.
    suspects: Arc<crate::allocator::SuspectRegistry>,
    /// Leader-local `node_id -> addr` cache updated on `Connect` so `Heartbeat`
    /// can clear suspect entries in O(1) without querying metadata.
    node_addrs: Arc<parking_lot::Mutex<HashMap<String, String>>>,
    /// Immediate wake-up signal for [`crate::controller::run_controller`]
    /// (fired when an ExtentNode connects, disconnects, is isolated, or is unisolated).
    controller_wake: Arc<tokio::sync::Notify>,
    /// Dedicated wake-up signal for `StreamController`'s non-terminal transition
    /// loop (`CreateStream` `Epoch(0)` placement and `Pending` activation) so new
    /// streams are never head-of-line blocked behind slow blackhole failovers or
    /// drains in `NodeController` / `GcController`.
    transition_wake: Arc<tokio::sync::Notify>,
    /// Single-flight turnstile serializing [`Self::reconcile_sweep`] across
    /// `spawn_transition_loop`, `reconcile_failures_and_transitions`, and
    /// `reconcile_on_startup` so overlapping sweeps never double-drive Phase 2
    /// rows, split `AllocationSnapshot` balancing, or exceed DB pool headroom.
    pub(crate) sweep_guard: Arc<tokio::sync::Mutex<()>>,
    /// Set whenever a concurrent caller bounces off `sweep_guard.try_lock()` so
    /// the active holder re-signals `transition_wake` upon release (preventing
    /// lost `CreateStream` wakeups when `controller_interval_ms` is large).
    pub(crate) sweep_rerun_requested: Arc<std::sync::atomic::AtomicBool>,
    /// Per-`StreamId` sequential serializer eliminating intra-Leader concurrency
    /// on mutating stream lifecycle operations.
    pub(crate) stream_gate: stream_gate::StreamGate,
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
            stale_flush_tracker: Arc::new(std::sync::Mutex::new(HashMap::new())),
            suspects,
            node_addrs: Arc::new(parking_lot::Mutex::new(HashMap::new())),
            controller_wake: Arc::new(tokio::sync::Notify::new()),
            transition_wake: Arc::new(tokio::sync::Notify::new()),
            sweep_guard: Arc::new(tokio::sync::Mutex::new(())),
            sweep_rerun_requested: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            stream_gate: stream_gate::StreamGate::new(),
            metrics: Arc::new(StreamManagerMetrics::default()),
        }
    }

    /// Access the wake-up notifier for [`crate::controller::run_controller`].
    pub fn controller_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.controller_wake)
    }

    /// Access the dedicated wake-up notifier for `StreamController`'s transition loop.
    pub fn transition_wake(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.transition_wake)
    }

    /// Record ExtentNode addresses that just failed an RPC (Phase 1 seal,
    /// `RegisterExtent`, or pre-flight TCP probe) as suspect until the Leader
    /// observes a fresh `Connect` / `Heartbeat` from that node.
    pub fn mark_addrs_suspect(&self, addrs: &[String]) {
        self.suspects.mark(addrs);
    }

    /// Clear suspect status for an ExtentNode address that just connected or heartbeated.
    pub fn clear_addr_suspect(&self, addr: &str) {
        self.suspects.clear(addr);
    }

    /// Reset leader-local ephemeral caches (`SuspectRegistry`, `node_addrs`, and
    /// `stale_flush_tracker`) upon transitioning `follower -> leader`.
    pub fn on_became_leader(&self) {
        self.suspects.clear_all();
        self.node_addrs.lock().clear();
        self.stale_flush_tracker.lock().unwrap().clear();
    }

    /// Returns `true` if `addr` is currently marked suspect on this Leader.
    pub fn is_node_suspect(&self, addr: &str) -> bool {
        self.suspects.is_suspect(addr)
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

    /// Access the underlying MetadataStore (e.g., for `ControllerManager`).
    pub fn store(&self) -> &MetadataStore {
        &self.store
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
            Opcode::DescribeTransitions => self.handle_describe_transitions(frame).await,
            Opcode::RepairStream => self.handle_repair_stream(frame).await,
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
                ErrorCode::InvalidRequest,
                &format!("StreamManager: unsupported opcode {:?}", frame.opcode()),
                ExtentId(0),
            ),
        };
        Some(response)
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
