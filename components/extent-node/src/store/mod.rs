mod append;
mod forward;
mod read;
mod register;
mod seal;
mod shutdown;
mod types;

#[cfg(test)]
mod tests;

pub(crate) use types::{AppendJob, ShardedRwLock};
pub use types::{ExtentUpdate, ReplicaInfo};

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use common::config::{
    DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS, DEFAULT_FLUSH_INTERVAL_SECS,
    DEFAULT_FLUSHED_CACHE_TTL_SECS, DEFAULT_IDLE_SHRINK_THRESHOLD_SECS,
    DEFAULT_PRODUCER_ID_EXPIRATION_MS, DEFAULT_S3_FAILOVER_ERROR_THRESHOLD,
};
use common::hasher::IdentityBuildHasher;
use common::types::{Epoch, ErrorCode, ExtentId, ExtentPolicy, Opcode, StorageClass, StreamId};
use log::warn;
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

use crate::ack_queue::DEFAULT_REPLICATION_TIMEOUT;
use crate::downstream::DownstreamPool;
use crate::extent::ArenaBudget;
use crate::metrics::{ExtentNodeMetrics, ResourceMetricsSnapshot, ResourceSampler};
use crate::s3::S3Client;
use crate::s3_flusher::FlushRequest;
use crate::s3_reader::S3ReadCache;
use crate::stream::Stream;

/// Urgent Primary-side trigger for quorum-blocking `RF = 2` Secondary failures.
///
/// Delivered off the hot path via a bounded non-blocking channel to the
/// ExtentNode heal sweeper task so `RF = 2` Secondary crashes (`Connection refused`)
/// and silent freezes (`replication_timeout`) invoke `HealReplica` (`0x1D`)
/// immediately instead of waiting `1.5 * heartbeat_interval_ms + check_interval`.
#[derive(Debug, Clone)]
pub(crate) enum UrgentHealEvent {
    /// Downstream TCP session to `secondary_addr` broke and the immediate
    /// reconnect attempt failed (e.g., peer crashed with `Connection refused`).
    PeerConnectFailed { secondary_addr: String },
    /// A replicated Primary stream (`RF >= 2`) expired at least one `PendingAck`
    /// after `replication_timeout` because write quorum could not be reached
    /// (e.g., `RF = 2` secondary lost or `RF >= 3` majority secondaries quarantined).
    QuorumTimeout {
        stream_id: StreamId,
        epoch: Epoch,
        secondary_addrs: Vec<String>,
    },
}

// ── ExtentNodeStore ──────────────────────────────────────────────────────────

/// The ExtentNode's in-memory store: holds all streams and their extents.
///
/// Uses per-stream fine-grained concurrency via `papaya::HashMap` instead of a single global
/// Mutex. This ensures:
/// - **Different streams are fully concurrent**: requests to Stream A and Stream B
///   never block each other.
/// - **Reads within a stream don't block other streams**: each Stream has
///   its own internal `RwLock` separating reads from lifecycle mutations.
/// - **Writes to the same extent** use the lock-free arena (atomic CAS), so even
///   within a stream, multiple appenders only synchronize on slot reservation.
pub struct ExtentNodeStore {
    /// Per-stream data with fine-grained locking.
    /// Uses `IdentityBuildHasher` — StreamId is a server-assigned u32, so the
    /// identity hash (no mixing) is safe and eliminates ~15 ns of SipHash per lookup.
    pub(crate) streams: papaya::HashMap<StreamId, Stream, IdentityBuildHasher>,
    /// Replication info per stream_id (registered via RegisterExtent).
    /// Immutable within an epoch — wrapped in Arc for cheap hot-path cloning.
    pub(crate) replicas: papaya::HashMap<StreamId, Arc<ReplicaInfo>, IdentityBuildHasher>,
    /// Epoch in which a Secondary rejected replication and must remain excluded.
    /// Lock-free `papaya::HashMap` with identity hashing so Secondary hot-path
    /// checks never contend on a global Mutex across streams/cores.
    pub(crate) forward_quarantine: papaya::HashMap<StreamId, Epoch, IdentityBuildHasher>,
    /// Store-level monotonic highest sealed epoch per stream (persisted even for
    /// absent streams so fallback seals on uninitialized Secondaries permanently
    /// fence delayed old-epoch `ForwardInitExtent` / `Forward*` frames).
    pub(crate) sealed_epochs: papaya::HashMap<StreamId, u64, IdentityBuildHasher>,
    /// Cold transitions take write ownership; runtime mutations take thread-sharded read ownership.
    pub(crate) role_transition: ShardedRwLock,
    /// Direct TCP connection pool for broadcast replication (None for standalone/test mode).
    /// Initialized via `set_downstream()` after construction (OnceLock breaks circular dep).
    pub(crate) downstream: OnceLock<Arc<DownstreamPool>>,
    /// Non-blocking channel notifying the heal sweeper of urgent quorum-blocking
    /// `RF = 2` Secondary failures (downstream disconnect + connect error or ACK timeout).
    pub(crate) urgent_heal_tx: OnceLock<Sender<UrgentHealEvent>>,
    /// S3 client for flushed extent storage (None when s3_bucket is empty).
    /// Initialized via `set_s3_client()` after construction (OnceLock for async init).
    pub(crate) s3_client: OnceLock<Arc<S3Client>>,
    /// Channel to send ExtentUpdate notifications to SM (Primary only).
    /// The SM connection task receives these and sends UPDATE_EXTENT frames.
    pub(crate) update_tx: Option<Sender<ExtentUpdate>>,
    /// Configurable timeout for replication quorum ACK expiry.
    pub(crate) replication_timeout: Duration,
    // -- Heartbeat delta snapshot watermarks (updated only on heartbeat ticks) --
    pub(crate) last_snapshot_appends: AtomicU64,
    pub(crate) last_snapshot_bytes: AtomicU64,
    /// Monotonic counters & gauges for OTLP / Prometheus resource metrics.
    pub(crate) metrics: ExtentNodeMetrics,
    /// Channel to send sealed extent flush requests to the S3 flusher task.
    /// None when S3 is not configured.
    pub(crate) flush_tx: Option<Sender<FlushRequest>>,
    /// Local bounded LRU read cache for cold reads of evicted S3 extents.
    pub(crate) s3_read_cache: S3ReadCache,
    /// Optional hard node-level arena memory budget in bytes (`0` = unlimited).
    pub(crate) max_memory_bytes: u64,
    /// Shared atomic arena capacity budget enforced across Primary, Secondary,
    /// rollover, and background standby allocations (ISSUE-004).
    pub(crate) arena_budget: Arc<ArenaBudget>,
    /// Threshold before an under-utilized active extent is shrunk.
    pub(crate) idle_shrink_threshold: Duration,
    /// Maximum age of a non-empty S3 active extent before time-based seal/flush (`0` = disabled).
    pub(crate) flush_interval: Duration,
    /// Memory TTL for retaining flushed S3 extents on idle streams (`0` = disabled).
    pub(crate) flushed_cache_ttl: Duration,
    /// Grace window during which a stream with a pending `deferred_successor` returns
    /// `ErrorCode::ResourceExhausted` before escalating to `ErrorCode::SealRequired`
    /// (`Duration::ZERO` = escalate immediately).
    pub(crate) backpressure_failover_grace: Duration,
    /// Consecutive S3 flush upload failures on this ExtentNode (reset to 0 on any success).
    /// When `>= DEFAULT_S3_FAILOVER_ERROR_THRESHOLD`, backpressured streams immediately
    /// escalate to `ErrorCode::SealRequired` and heartbeats report `available_memory_bytes = 0`.
    pub(crate) consecutive_s3_flush_errors: AtomicU64,
    /// Expiration window (ms) for idle per-stream idempotent producer state (`0` = disabled).
    pub(crate) producer_id_expiration_ms: u64,
    /// Set during graceful shutdown right before draining pending Phase 2 commits
    /// and closing TCP ingress so no late `SealExtentNodePrepare` can fence an
    /// epoch whose Phase 2 `SealExtentNodeCommit` can no longer arrive.
    pub(crate) rejecting_seal_prepare: AtomicBool,
    /// Number of currently admitted `SealExtentNodePrepare` handlers in flight
    /// (incremented atomically under `role_transition.write()` alongside
    /// `rejecting_seal_prepare` check — R2-1).
    pub(crate) active_seal_prepares: AtomicU64,
}

impl ExtentNodeStore {
    /// Create a new store in standalone mode (no replication) with default arena capacity.
    pub fn new() -> Self {
        Self {
            streams: papaya::HashMap::with_hasher(IdentityBuildHasher),
            replicas: papaya::HashMap::with_hasher(IdentityBuildHasher),
            forward_quarantine: papaya::HashMap::with_hasher(IdentityBuildHasher),
            sealed_epochs: papaya::HashMap::with_hasher(IdentityBuildHasher),
            role_transition: ShardedRwLock::new(),
            downstream: OnceLock::new(),
            urgent_heal_tx: OnceLock::new(),
            s3_client: OnceLock::new(),
            update_tx: None,
            replication_timeout: DEFAULT_REPLICATION_TIMEOUT,
            last_snapshot_appends: AtomicU64::new(0),
            last_snapshot_bytes: AtomicU64::new(0),
            metrics: ExtentNodeMetrics::default(),
            flush_tx: None,
            s3_read_cache: S3ReadCache::default(),
            max_memory_bytes: 0,
            arena_budget: Arc::new(ArenaBudget::new(0)),
            idle_shrink_threshold: Duration::from_secs(DEFAULT_IDLE_SHRINK_THRESHOLD_SECS),
            flush_interval: Duration::from_secs(DEFAULT_FLUSH_INTERVAL_SECS),
            flushed_cache_ttl: Duration::from_secs(DEFAULT_FLUSHED_CACHE_TTL_SECS),
            backpressure_failover_grace: Duration::from_secs(
                DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS,
            ),
            consecutive_s3_flush_errors: AtomicU64::new(0),
            producer_id_expiration_ms: DEFAULT_PRODUCER_ID_EXPIRATION_MS,
            rejecting_seal_prepare: AtomicBool::new(false),
            active_seal_prepares: AtomicU64::new(0),
        }
    }

    /// Configure the hard node-level arena memory budget in bytes (`0` = unlimited).
    pub fn set_max_memory_bytes(&mut self, max_bytes: u64) {
        self.max_memory_bytes = max_bytes;
        self.arena_budget.set_max_bytes(max_bytes);
    }

    /// Configure the memory TTL for flushed S3 extents (`Duration::ZERO` = disabled).
    pub fn set_flushed_cache_ttl(&mut self, ttl: Duration) {
        self.flushed_cache_ttl = ttl;
    }

    /// Configure the grace period for local backpressure (`ErrorCode::ResourceExhausted`)
    /// on streams with a pending `deferred_successor` before escalating to
    /// `ErrorCode::SealRequired` (`Duration::ZERO` = escalate immediately).
    pub fn set_backpressure_failover_grace(&mut self, grace: Duration) {
        self.backpressure_failover_grace = grace;
    }

    /// Record a successful S3 flush upload, clearing any S3 impairment streak.
    pub(crate) fn record_s3_flush_ok(&self) {
        self.consecutive_s3_flush_errors.store(0, Ordering::Relaxed);
    }

    /// Record a failed S3 flush upload attempt.
    pub(crate) fn record_s3_flush_err(&self) {
        self.consecutive_s3_flush_errors
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Whether this ExtentNode's S3 upload path is currently considered impaired
    /// (`consecutive_s3_flush_errors >= DEFAULT_S3_FAILOVER_ERROR_THRESHOLD`).
    pub(crate) fn is_s3_impaired(&self) -> bool {
        self.consecutive_s3_flush_errors.load(Ordering::Relaxed)
            >= DEFAULT_S3_FAILOVER_ERROR_THRESHOLD
    }

    /// Classify an immediate `SealOutcome::SealedOnly` backpressure rejection on an
    /// overflowing Primary append (`deferred_successor` was just installed):
    /// - **Stage 1 (`ErrorCode::ResourceExhausted`)**: when `backpressure_failover_grace > 0`
    ///   and this node's S3 upload path is healthy.
    /// - **Stage 2 (`ErrorCode::SealRequired`)**: when grace is disabled (`0`) or S3 is
    ///   already impaired, explicitly instructing `ClusterClient` to trigger `seal-and-new`
    ///   failover via StreamManager.
    pub(crate) fn sealed_only_append_error(&self) -> (ErrorCode, &'static str) {
        if !self.backpressure_failover_grace.is_zero() && !self.is_s3_impaired() {
            return (
                ErrorCode::ResourceExhausted,
                "extent full: stream backpressured waiting for S3 flush / memory budget",
            );
        }
        (
            ErrorCode::SealRequired,
            "extent full: backpressure failover seal required",
        )
    }

    /// Classify an `ExtentImmutable` rejection on a Primary append path into:
    /// - **Stage 1 (`ErrorCode::ResourceExhausted`)**: when `stream` has a pending
    ///   `deferred_successor` within `backpressure_failover_grace` and this node's
    ///   S3 upload path is healthy — paces clients locally without triggering an
    ///   unnecessary StreamManager epoch seal.
    /// - **Stage 2 (`ErrorCode::SealRequired`)**: when `stream` has a pending
    ///   `deferred_successor` whose grace window has elapsed, `grace == 0`, or S3
    ///   flushes are actively failing — explicitly instructing `ClusterClient` to
    ///   drive `seal-and-new` failover onto healthy ExtentNodes.
    /// - **Explicitly sealed (`ErrorCode::EpochSealed`)**: when no `deferred_successor`
    ///   is pending (e.g. an SM-fenced epoch).
    pub(crate) fn classify_immutable_append_error(
        &self,
        stream: &Stream,
    ) -> (ErrorCode, &'static str) {
        if let Some(elapsed) = stream.deferred_successor_elapsed() {
            if !self.backpressure_failover_grace.is_zero()
                && !self.is_s3_impaired()
                && elapsed < self.backpressure_failover_grace
            {
                return (
                    ErrorCode::ResourceExhausted,
                    "stream backpressured waiting for S3 flush / memory budget",
                );
            }
            return (
                ErrorCode::SealRequired,
                "stream backpressure failover: seal required",
            );
        }
        (ErrorCode::EpochSealed, "epoch is sealed")
    }

    /// Configure the idle-shrink threshold duration.
    pub fn set_idle_shrink_threshold(&mut self, threshold: Duration) {
        self.idle_shrink_threshold = threshold;
    }

    /// Configure the idle expiration window (ms) for per-stream idempotent producer state.
    pub fn set_producer_id_expiration_ms(&mut self, ms: u64) {
        self.producer_id_expiration_ms = ms;
    }

    #[inline]
    pub fn producer_id_expiration_ms(&self) -> u64 {
        self.producer_id_expiration_ms
    }

    /// Configure the time-based S3 flush interval (`Duration::ZERO` disables it).
    pub fn set_flush_interval(&mut self, interval: Duration) {
        self.flush_interval = interval;
    }

    /// Total arena bytes currently reserved across all streams on this node
    /// (active/cached extents, standby pools, and in-flight standby allocations).
    pub fn allocated_arena_bytes(&self) -> u64 {
        self.arena_budget.reserved_bytes()
    }

    /// Set the replication timeout (from config). Called once at startup.
    pub fn set_replication_timeout(&mut self, timeout: Duration) {
        self.replication_timeout = timeout;
    }

    /// Set the downstream connection pool for broadcast replication.
    /// Called once during ExtentNode bootstrap after the store is created.
    /// Uses OnceLock to break the circular dependency: store needs pool, pool needs store.
    pub fn set_downstream(&self, pool: Arc<DownstreamPool>) {
        self.downstream.set(pool).ok();
    }

    /// Ensure a stream exists, creating it if needed.
    ///
    /// Always applies all stream-level configs (cache, storage_class, capacity
    /// bounds) to the stream, whether existing or new.
    /// Returns `true` if the stream was just created.
    pub(crate) fn try_create_stream(
        &self,
        stream_id: StreamId,
        storage_class: StorageClass,
        timestamp_type: common::types::TimestampType,
        policy: &ExtentPolicy,
    ) -> bool {
        let guard = self.streams.pin();
        if let Some(stream) = guard.get(&stream_id) {
            if policy.cache > 0 {
                stream.set_max_extents(policy.cache as usize);
            }
            stream.set_storage_class(storage_class);
            stream.set_timestamp_type(timestamp_type);
            stream.set_enable_extent_pool(policy.enable_extent_pool);
            stream.set_capacity_bounds(
                policy.min_capacity,
                policy.max_capacity,
                policy.scale_factor,
            );
            false
        } else {
            let stream = Stream::with_budget(stream_id, Arc::clone(&self.arena_budget));
            if policy.cache > 0 {
                stream.set_max_extents(policy.cache as usize);
            }
            stream.set_storage_class(storage_class);
            stream.set_timestamp_type(timestamp_type);
            stream.set_enable_extent_pool(policy.enable_extent_pool);
            stream.set_capacity_bounds(
                policy.min_capacity,
                policy.max_capacity,
                policy.scale_factor,
            );
            guard.insert(stream_id, stream);
            true
        }
    }

    /// Set the S3 client for flushed extent storage.
    /// Called once during ExtentNode bootstrap after async initialization.
    pub fn set_s3_client(&self, client: Arc<S3Client>) {
        self.s3_client.set(client).ok();
    }

    /// Return the current Primary assignment only when it is valid for the
    /// expected epoch and agrees with the stream's current epoch.
    pub(crate) fn primary_replica_at(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Option<Arc<ReplicaInfo>> {
        let streams = self.streams.pin();
        let stream = streams.get(&stream_id)?;
        if stream.epoch() != expected_epoch {
            return None;
        }
        self.replicas
            .pin()
            .get(&stream_id)
            .filter(|replica| replica.is_primary_at(expected_epoch))
            .map(Arc::clone)
    }

    pub(crate) fn quarantine_forwarding(&self, stream_id: StreamId, epoch: Epoch) {
        self.forward_quarantine.pin().update_or_insert(
            stream_id,
            |current| Epoch(current.0.max(epoch.0)),
            epoch,
        );
    }

    pub(crate) fn forwarding_quarantined(&self, stream_id: StreamId, epoch: Epoch) -> bool {
        self.forward_quarantine
            .pin()
            .get(&stream_id)
            .is_some_and(|quarantined| *quarantined == epoch)
    }

    pub(crate) fn clear_older_forward_quarantine(&self, stream_id: StreamId, epoch: Epoch) {
        let _ = self
            .forward_quarantine
            .pin()
            .remove_if(&stream_id, |_, quarantined| quarantined.0 < epoch.0);
    }

    /// Monotonically fence `epoch` (and all lower epochs) for `stream_id` at the
    /// store level, even if `stream_id` has never been initialized locally.
    pub(crate) fn mark_epoch_sealed(&self, stream_id: StreamId, epoch: Epoch) {
        let ep = epoch.0 as u64;
        self.sealed_epochs
            .pin()
            .update_or_insert(stream_id, |current| (*current).max(ep), ep);
        if let Some(stream) = self.streams.pin().get(&stream_id) {
            stream.mark_epoch_sealed(epoch);
        }
    }

    /// Returns `true` if `epoch` (or any higher epoch) has been fenced by an
    /// explicit SM seal for `stream_id`.
    pub(crate) fn is_epoch_sealed(&self, stream_id: StreamId, epoch: Epoch) -> bool {
        if self
            .sealed_epochs
            .pin()
            .get(&stream_id)
            .is_some_and(|&sealed| (epoch.0 as u64) <= sealed)
        {
            return true;
        }
        self.streams
            .pin()
            .get(&stream_id)
            .is_some_and(|s| s.is_epoch_sealed(epoch))
    }

    /// Locally fence an epoch that StreamManager authoritatively reported as
    /// superseded (e.g., `HealReplicaAction::SkippedStaleEpoch` after a
    /// partitioned Primary missed Phase 1/2 seal RPCs while marked `Dead`).
    ///
    /// Marks `epoch` sealed and deactivates `ack_queue` only if the stream is
    /// still at `epoch` (race-safe if `RegisterExtent(epoch + 1)` already landed).
    /// Does not mutate extent bounds or authorize S3 flush uploads from this node.
    pub fn fence_stale_epoch(&self, stream_id: StreamId, epoch: Epoch) {
        let _transition = self.role_transition.write();
        self.mark_epoch_sealed(stream_id, epoch);
        if let Some(stream) = self.streams.pin().get(&stream_id)
            && stream.epoch() == epoch
        {
            stream.deactivate_ack_queue();
        }
    }

    /// Get a reference to the S3 client, if configured.
    pub fn s3_client(&self) -> Option<&Arc<S3Client>> {
        self.s3_client.get()
    }

    /// Set the seal request channel (called during ExtentNode bootstrap).
    pub fn set_update_tx(&mut self, update_tx: Sender<ExtentUpdate>) {
        self.update_tx = Some(update_tx);
    }

    /// Set the S3 flush request channel (called during ExtentNode bootstrap).
    pub fn set_flush_tx(&mut self, flush_tx: Sender<FlushRequest>) {
        self.flush_tx = Some(flush_tx);
    }

    /// Get the replication info for a stream, if registered via RegisterExtent.
    pub fn get_replica_info(&self, stream_id: StreamId) -> Option<ReplicaInfo> {
        self.replicas
            .pin()
            .get(&stream_id)
            .map(|arc| (**arc).clone())
    }

    /// Set the urgent heal event channel (called during ExtentNode bootstrap).
    pub(crate) fn set_urgent_heal_tx(&self, tx: Sender<UrgentHealEvent>) {
        self.urgent_heal_tx.set(tx).ok();
    }

    /// Notify the heal sweeper (non-blocking) that an established downstream
    /// session to `secondary_addr` broke and immediate reconnect failed.
    pub(crate) fn notify_downstream_peer_failed(&self, secondary_addr: &str) {
        if let Some(tx) = self.urgent_heal_tx.get() {
            let _ = tx.try_send(UrgentHealEvent::PeerConnectFailed {
                secondary_addr: secondary_addr.to_string(),
            });
        }
    }

    /// Collect all active, unsealed quorum-blocking Primary streams
    /// (`replica_addrs.len() == required_secondary_acks`, i.e., `RF = 2`) that
    /// replicate to `secondary_addr`.
    pub(crate) fn rf2_primary_streams_for_secondary(
        &self,
        secondary_addr: &str,
    ) -> Vec<(StreamId, Epoch, Vec<String>)> {
        let guard = self.streams.pin();
        let mut results = Vec::new();
        for (stream_id, stream) in guard.iter() {
            let _transition = self.role_transition.read();
            let epoch = stream.epoch();
            if self.is_epoch_sealed(*stream_id, epoch) {
                continue;
            }
            let Some(ri) = self.primary_replica_at(*stream_id, epoch) else {
                continue;
            };
            let req = ri.required_secondary_acks() as usize;
            if req == 0 || ri.replica_addrs.len() != req {
                continue;
            }
            if ri.replica_addrs.iter().any(|a| a == secondary_addr) {
                results.push((*stream_id, epoch, vec![secondary_addr.to_string()]));
            }
        }
        results
    }

    /// Expire stale PendingAcks across all streams by running the timeout sweep.
    ///
    /// Called periodically and when a downstream reader exits, so replication
    /// timeout progresses even when a lost init/gap yields no Watermark.
    pub fn expire_pending_acks(&self) {
        let mut urgent_timeouts: Vec<UrgentHealEvent> = Vec::new();
        {
            let _transition = self.role_transition.read();
            let guard = self.streams.pin();
            for (stream_id, stream) in guard.iter() {
                let epoch = stream.epoch();
                let Some(ri) = self.primary_replica_at(*stream_id, epoch) else {
                    continue;
                };
                if let Some(aq) = stream.ack_queue() {
                    let (expired, lagging_indices) = {
                        let mut inner = aq.lock_inner();
                        inner.receive_pending();
                        let (expired, max_expired_offset) = inner.drain_quorum_with_max_expired();
                        let lagging = match max_expired_offset {
                            Some(off) if expired > 0 => {
                                inner.lagging_secondaries(ri.replica_addrs.len(), off)
                            }
                            _ => smallvec::SmallVec::new(),
                        };
                        (expired, lagging)
                    };
                    if expired > 0 {
                        self.metrics
                            .ack_timeouts_total
                            .fetch_add(expired as u64, Ordering::Relaxed);
                        let req = ri.required_secondary_acks() as usize;
                        if req > 0
                            && !self.is_epoch_sealed(*stream_id, epoch)
                            && self.urgent_heal_tx.get().is_some()
                        {
                            let secondary_addrs: Vec<String> = if lagging_indices.is_empty() {
                                ri.replica_addrs.clone()
                            } else {
                                lagging_indices
                                    .into_iter()
                                    .filter_map(|idx| ri.replica_addrs.get(idx).cloned())
                                    .collect()
                            };
                            if !secondary_addrs.is_empty() {
                                urgent_timeouts.push(UrgentHealEvent::QuorumTimeout {
                                    stream_id: *stream_id,
                                    epoch,
                                    secondary_addrs,
                                });
                            }
                        }
                    }
                }
            }
        }
        if let Some(tx) = self.urgent_heal_tx.get() {
            for ev in urgent_timeouts {
                let _ = tx.try_send(ev);
            }
        }
    }

    /// Scan all Primary streams on this node for `RF >= 3` minority Secondaries
    /// whose watermark has remained frozen behind write quorum for at least `grace`.
    ///
    /// Returns `(stream_id, epoch, stalled_secondary_addrs)` for streams that
    /// should be reported to StreamManager via `HealReplica` (`0x1D`).
    pub fn detect_stalled_secondary_streams(
        &self,
        grace: Duration,
    ) -> Vec<(StreamId, Epoch, Vec<String>)> {
        let guard = self.streams.pin();
        let mut results = Vec::new();
        for (stream_id, stream) in guard.iter() {
            // Narrow `role_transition.read()` to one stream's role/epoch snapshot
            // rather than holding it across the entire scan (L2), and avoid cloning
            // `replica_addrs` unless a Secondary is actually stalled (M1).
            let (epoch, num_secondaries) = {
                let _transition = self.role_transition.read();
                let epoch = stream.epoch();
                if self.is_epoch_sealed(*stream_id, epoch) {
                    continue;
                }
                let Some(ri) = self.primary_replica_at(*stream_id, epoch) else {
                    continue;
                };
                if ri.replica_addrs.len() <= ri.required_secondary_acks() as usize {
                    continue;
                }
                (epoch, ri.replica_addrs.len())
            };
            let Some(aq) = stream.ack_queue() else {
                continue;
            };
            let stalled_indices = aq.detect_stalled_secondaries(epoch, num_secondaries, grace);
            if !stalled_indices.is_empty() {
                let stalled_addrs: Vec<String> = {
                    let _transition = self.role_transition.read();
                    if self.is_epoch_sealed(*stream_id, epoch) {
                        continue;
                    }
                    let Some(ri) = self.primary_replica_at(*stream_id, epoch) else {
                        continue;
                    };
                    stalled_indices
                        .into_iter()
                        .filter_map(|idx| ri.replica_addrs.get(idx as usize).cloned())
                        .collect()
                };
                if !stalled_addrs.is_empty() {
                    results.push((*stream_id, epoch, stalled_addrs));
                }
            }
        }
        results
    }

    /// Resolve the secondary index for the given addr within a stream's replica set.
    ///
    /// Returns `None` if the stream has no `ReplicaInfo` or the addr is not among
    /// the registered secondaries. The index is the position in
    /// `ReplicaInfo.replica_addrs` (0-based: secondary-1 → 0, secondary-2 → 1).
    ///
    /// Callers should cache the result per `(stream_id, addr)` pair — the mapping
    /// is immutable within an epoch.
    pub fn secondary_index(&self, stream_id: StreamId, addr: &str) -> Option<u8> {
        let guard = self.replicas.pin();
        let ri = guard.get(&stream_id)?;
        ri.replica_addrs
            .iter()
            .position(|a| a == addr)
            .map(|i| i as u8)
    }

    /// Snapshot current metrics delta since the previous snapshot.
    /// Returns (appends_since_last, bytes_written_since_last, active_extent_count).
    pub fn snapshot_metrics(&self) -> (u64, u64, u32) {
        let total_appends = self.metrics.primary_appends_total.load(Ordering::Relaxed)
            + self.metrics.secondary_appends_total.load(Ordering::Relaxed);
        let total_bytes = self
            .metrics
            .primary_append_bytes_total
            .load(Ordering::Relaxed)
            + self
                .metrics
                .secondary_append_bytes_total
                .load(Ordering::Relaxed);
        let prev_appends = self
            .last_snapshot_appends
            .fetch_max(total_appends, Ordering::Relaxed);
        let prev_bytes = self
            .last_snapshot_bytes
            .fetch_max(total_bytes, Ordering::Relaxed);
        let appends = total_appends.saturating_sub(prev_appends);
        let bytes = total_bytes.saturating_sub(prev_bytes);

        // Count active extents: streams whose last extent is active (mutable).
        let active_count = self
            .streams
            .pin()
            .iter()
            .filter(|entry| entry.1.is_mutable())
            .count() as u32;

        (appends, bytes, active_count)
    }

    /// Collect a complete point-in-time resource & utilization snapshot for
    /// Prometheus `/metrics` scraping and OTLP/HTTP export.
    ///
    /// Called off the hot path on periodic export/scrape ticks.
    pub fn collect_resource_metrics(&self, sampler: &ResourceSampler) -> ResourceMetricsSnapshot {
        let sys = sampler.sample();
        let mut snap = ResourceMetricsSnapshot {
            host_memory_total_bytes: sys.host_memory_total_bytes,
            host_memory_available_bytes: sys.host_memory_available_bytes,
            process_rss_bytes: sys.process_rss_bytes,
            memory_budget_bytes: self.max_memory_bytes,
            cpu_cores: sys.cpu_cores,
            host_cpu_usage_ratio: sys.host_cpu_usage_ratio,
            process_cpu_usage_ratio: sys.process_cpu_usage_ratio,
            streams_quarantined: self.forward_quarantine.len() as u64,
            primary_appends_total: self.metrics.primary_appends_total.load(Ordering::Relaxed),
            primary_append_bytes_total: self
                .metrics
                .primary_append_bytes_total
                .load(Ordering::Relaxed),
            idempotent_duplicates_total: self
                .metrics
                .idempotent_duplicates_total
                .load(Ordering::Relaxed),
            secondary_appends_total: self.metrics.secondary_appends_total.load(Ordering::Relaxed),
            secondary_append_bytes_total: self
                .metrics
                .secondary_append_bytes_total
                .load(Ordering::Relaxed),
            reads_memory_total: self.metrics.reads_memory_total.load(Ordering::Relaxed),
            reads_s3_total: self.metrics.reads_s3_total.load(Ordering::Relaxed),
            read_bytes_total: self.metrics.read_bytes_total.load(Ordering::Relaxed),
            ack_timeouts_total: self.metrics.ack_timeouts_total.load(Ordering::Relaxed),
            secondary_heals_triggered_total: self
                .metrics
                .secondary_heals_triggered_total
                .load(Ordering::Relaxed),
            secondary_heals_ok_total: self
                .metrics
                .secondary_heals_ok_total
                .load(Ordering::Relaxed),
            s3_flush_in_flight: self.metrics.s3_flushes_in_flight.load(Ordering::Relaxed),
            s3_flush_queued: self.flush_tx.as_ref().map_or(0, |tx| {
                (tx.max_capacity().saturating_sub(tx.capacity())) as u64
            }),
            s3_flushes_ok_total: self.metrics.s3_flushes_ok_total.load(Ordering::Relaxed),
            s3_flushes_err_total: self.metrics.s3_flushes_err_total.load(Ordering::Relaxed),
            s3_flushed_bytes_total: self.metrics.s3_flushed_bytes_total.load(Ordering::Relaxed),
            active_tcp_connections: self.metrics.active_tcp_connections.load(Ordering::Relaxed),
            ..Default::default()
        };

        // Stream & extent inventory
        {
            let streams_guard = self.streams.pin();
            let replicas_guard = self.replicas.pin();
            for (stream_id, stream) in streams_guard.iter() {
                if replicas_guard
                    .get(stream_id)
                    .is_some_and(|ri| ri.is_primary())
                {
                    snap.streams_primary += 1;
                } else {
                    snap.streams_secondary += 1;
                }
                let st = stream.resource_stats();
                snap.arena_active_bytes = snap
                    .arena_active_bytes
                    .saturating_add(st.arena_active_bytes);
                snap.arena_pool_bytes = snap.arena_pool_bytes.saturating_add(st.arena_pool_bytes);
                snap.arena_written_bytes = snap
                    .arena_written_bytes
                    .saturating_add(st.arena_written_bytes);
                snap.extents_mutable += st.mutable_extents;
                snap.extents_immutable += st.immutable_extents;
                snap.extents_flushed += st.flushed_extents;
                snap.extents_unflushed_sealed += st.unflushed_immutable_extents;
                snap.extents_pool += st.pool_extents;
                if st.backpressured {
                    snap.streams_backpressured += 1;
                }
            }
        }

        if self.max_memory_bytes > 0 {
            let total_arena = snap
                .arena_active_bytes
                .saturating_add(snap.arena_pool_bytes);
            snap.memory_budget_remaining_bytes = self.max_memory_bytes.saturating_sub(total_arena);
        }

        // Downstream replication pool stats
        if let Some(pool) = self.downstream.get() {
            let ds = pool.stats();
            snap.downstream_active_shards = ds.active_shards as u64;
            snap.downstream_queued_bytes = ds.queued_bytes;
            snap.downstream_budget_bytes = ds.max_bytes;
            snap.downstream_dropped_frames_total = ds.dropped_frames;
        }

        // S3 cold-read cache stats
        let cache_stats = self.s3_read_cache.stats();
        snap.s3_read_cache_headers = cache_stats.cached_footers as u64;
        snap.s3_read_cache_chunks = cache_stats.cached_chunks as u64;
        snap.s3_read_cache_bytes = cache_stats.cached_bytes + cache_stats.cached_footer_bytes;

        snap
    }

    /// Snapshot active Primary extent info for progress reporting to SM.
    ///
    /// Reports only Primary streams at their active unfenced epoch, bounded by
    /// the write-quorum committed offset so unacknowledged local appends never
    /// advance `extent.end_offset` in MySQL (`CARBON-001`).
    pub fn snapshot_active_extents(&self) -> Vec<(StreamId, ExtentId, u64, Epoch)> {
        let guard = self.streams.pin();
        guard
            .iter()
            .filter_map(|(k, stream)| {
                let epoch = stream.epoch();
                if self.is_epoch_sealed(*k, epoch) {
                    return None;
                }
                let replica = self.primary_replica_at(*k, epoch)?;
                let (extent_id, committed_offset) =
                    stream.mutable_extent_quorum_progress(epoch, replica.is_standalone())?;
                Some((*k, extent_id, committed_offset, epoch))
            })
            .collect()
    }

    /// Scan all streams for:
    /// 1. Active unfenced Primary epochs with quorum-sealed extents whose
    ///    `UpdateExtentSealed` was not yet ACKed by SM, re-emitting `ExtentUpdate::Sealed`.
    /// 2. Any S3 extent whose Primary upload was authoritatively authorized
    ///    (`FLAG_FLUSH_AUTHORIZED`, including sealed epochs where `flush_tx` was
    ///    transiently full during `SealExtentNodeCommit` — `CARBON-005`), enqueuing
    ///    any not already in progress.
    pub fn reconcile_unflushed_extents(&self) {
        let _transition = self.role_transition.read();
        let guard = self.streams.pin();
        for (stream_id, stream) in guard.iter() {
            let epoch = stream.epoch();
            if !self.is_epoch_sealed(*stream_id, epoch)
                && self.primary_replica_at(*stream_id, epoch).is_some()
                && let Some(ref update_tx) = self.update_tx
            {
                for (
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    new_extent_id,
                    new_extent_capacity,
                    first_timestamp_ms,
                    max_timestamp_ms,
                ) in stream.unacked_quorum_sealed_extents(epoch)
                {
                    let producer_state = stream.encode_producer_state_snapshot(
                        Some(end_offset),
                        crate::producer_state::unix_now_ms(),
                        self.producer_id_expiration_ms,
                    );
                    if update_tx
                        .try_send(ExtentUpdate::Sealed {
                            stream_id: *stream_id,
                            sealed_extent_id,
                            start_offset,
                            end_offset,
                            first_timestamp_ms,
                            max_timestamp_ms,
                            new_extent_id,
                            new_extent_capacity,
                            epoch,
                            producer_state,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            }
            let Some(ref tx) = self.flush_tx else {
                continue;
            };
            for (extent_id, start_offset, end_offset, ext_epoch) in
                stream.flush_authorized_extents()
            {
                if !stream.start_flush(extent_id) {
                    continue;
                }
                if tx
                    .try_send(FlushRequest {
                        stream_id: *stream_id,
                        extent_id,
                        start_offset,
                        end_offset,
                        epoch: ext_epoch,
                        check_exists_before_put: false,
                    })
                    .is_err()
                {
                    stream.finish_flush(extent_id);
                    break; // Channel still saturated — retry on next tick.
                }
            }
        }
    }

    /// Evict flushed S3 extents across all streams whose in-memory age exceeds
    /// `flushed_cache_ttl`, reclaiming arena memory on idle streams.
    pub fn evict_expired_flushed_extents(&self) -> usize {
        if self.flushed_cache_ttl.is_zero() {
            return 0;
        }
        let guard = self.streams.pin();
        let mut total = 0usize;
        for (_, stream) in guard.iter() {
            total += stream.evict_expired_flushed_extents(self.flushed_cache_ttl);
        }
        total
    }

    /// Lightweight iterator over (StreamId, Epoch) for all active streams.
    ///
    /// Used by the idle-shrink tick task to construct system tick frames.
    /// Pure read-only scan — no write guards, no idle-shrink checks.
    pub fn stream_epochs(&self) -> Vec<(StreamId, Epoch)> {
        let guard = self.streams.pin();
        guard.iter().map(|(k, v)| (*k, v.epoch())).collect()
    }
}

impl Default for ExtentNodeStore {
    fn default() -> Self {
        Self::new()
    }
}

impl RequestHandler for ExtentNodeStore {
    async fn handle_frame(
        &self,
        frame: Frame,
        response_tx: Option<&Sender<Frame>>,
    ) -> Option<Frame> {
        match frame.opcode() {
            Opcode::Append => self.handle_append(frame, response_tx).await,
            Opcode::Forward => {
                // Forward, ForwardBatch, ForwardInitExtent, ForwardChecksum, and ForwardFlushed share opcode 0x0B.
                match &frame.variable_header {
                    VariableHeader::ForwardBatch { .. } => self.handle_forward_batch_frame(frame),
                    VariableHeader::ForwardInitExtent { .. } => {
                        self.handle_forward_init_extent(frame);
                        None // fire-and-forget, no response
                    }
                    VariableHeader::ForwardChecksum { .. } => {
                        self.handle_forward_checksum(frame);
                        None // fire-and-forget, no response
                    }
                    VariableHeader::ForwardFlushed { .. } => {
                        Some(self.handle_forward_flushed(frame))
                    }
                    _ => self.handle_forward(frame),
                }
            }
            Opcode::Read => Some(self.handle_read(frame).await),
            Opcode::QueryOffset => Some(self.handle_query_offset(frame)),
            Opcode::LookupTimestamp => Some(self.handle_lookup_timestamp(frame).await),
            Opcode::SealExtentNode => match &frame.variable_header {
                VariableHeader::SealExtentNodeCommit { .. } => Some(self.handle_seal_commit(frame)),
                _ => Some(self.handle_seal(frame).await),
            },
            Opcode::RegisterExtent => Some(self.handle_register_extent(frame)),
            Opcode::Connect => Some(Frame::new(
                VariableHeader::ConnectAck {
                    request_id: frame.request_id(),
                },
                None,
            )),
            Opcode::Heartbeat => Some(Frame::new(
                VariableHeader::HeartbeatAck {
                    request_id: frame.request_id(),
                },
                None,
            )),
            Opcode::ReportExtents => Some(self.handle_report_extents(frame)),
            Opcode::FlushExtent => Some(self.handle_flush_extent(frame)),
            Opcode::DeleteStream => Some(self.handle_delete_stream(frame).await),
            Opcode::UpdateExtent | Opcode::Watermark | Opcode::SealStreamManager => {
                warn!(
                    "EN received unexpected opcode {:?} that should not be sent to ExtentNode",
                    frame.opcode()
                );
                None
            }
            _ => Some(Frame::error_from_request(
                &frame,
                ErrorCode::InvalidRequest,
                "unsupported opcode",
                ExtentId(0),
            )),
        }
    }

    /// Optimized batch append for consecutive same-epoch frames.
    ///
    /// All frames in the batch share the same stream_id/extent_id, so we:
    /// - Do a single streams.pin().get() instead of N
    /// - Do a single leader election (fetch_add(batch.len())) instead of N
    /// - Borrow ReplicaInfo once (no clone) instead of N clones
    /// - Enqueue all PendingAcks in a single loop instead of N separate lookups
    async fn handle_append_batch(
        &self,
        frames: &[Frame],
        response_tx: Option<&Sender<Frame>>,
    ) -> Vec<Frame> {
        if frames.is_empty() {
            return Vec::new();
        }
        // Single or heterogeneous batches use per-frame validation. The server
        // normally groups by stream+client epoch, but this boundary fails safe
        // for direct callers too.
        let first = &frames[0];
        if frames.len() == 1
            || frames.iter().any(|frame| {
                frame.opcode() != Opcode::Append
                    || frame.stream_id() != first.stream_id()
                    || frame.epoch() != first.epoch()
            })
        {
            let mut responses = Vec::new();
            for frame in frames {
                if let Some(response) = self.handle_append(frame.clone(), response_tx).await {
                    responses.push(response);
                }
            }
            return responses;
        }
        self.handle_append_batch_inner(frames, response_tx).await
    }

    async fn handle_forward_batch(&self, frames: &[Frame]) -> Option<Frame> {
        self.handle_forward_batch(frames)
    }
}
