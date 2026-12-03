mod append;
mod forward;
mod read;
mod register;
mod seal;
mod types;

#[cfg(test)]
mod tests;

pub(crate) use types::AppendJob;
pub use types::{ExtentUpdate, ReplicaInfo};

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{OnceLock, RwLock};
use std::time::Duration;

use common::config::{
    DEFAULT_FLUSH_INTERVAL_SECS, DEFAULT_FLUSHED_CACHE_TTL_SECS, DEFAULT_IDLE_SHRINK_THRESHOLD_SECS,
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
    /// Cold transitions take write ownership; runtime mutations take read ownership.
    pub(crate) role_transition: RwLock<()>,
    /// Direct TCP connection pool for broadcast replication (None for standalone/test mode).
    /// Initialized via `set_downstream()` after construction (OnceLock breaks circular dep).
    pub(crate) downstream: OnceLock<Arc<DownstreamPool>>,
    /// S3 client for flushed extent storage (None when s3_bucket is empty).
    /// Initialized via `set_s3_client()` after construction (OnceLock for async init).
    pub(crate) s3_client: OnceLock<Arc<S3Client>>,
    /// Channel to send ExtentUpdate notifications to SM (Primary only).
    /// The SM connection task receives these and sends UPDATE_EXTENT frames.
    pub(crate) update_tx: Option<Sender<ExtentUpdate>>,
    /// Configurable timeout for replication quorum ACK expiry.
    pub(crate) replication_timeout: Duration,
    // -- Metrics counters (reset on each heartbeat snapshot) --
    /// Total appends since last snapshot (atomic, no lock needed).
    pub(crate) append_count: AtomicU64,
    /// Total bytes written since last snapshot (atomic, no lock needed).
    pub(crate) bytes_written: AtomicU64,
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
            role_transition: RwLock::new(()),
            downstream: OnceLock::new(),
            s3_client: OnceLock::new(),
            update_tx: None,
            replication_timeout: DEFAULT_REPLICATION_TIMEOUT,
            append_count: AtomicU64::new(0),
            bytes_written: AtomicU64::new(0),
            metrics: ExtentNodeMetrics::default(),
            flush_tx: None,
            s3_read_cache: S3ReadCache::default(),
            max_memory_bytes: 0,
            arena_budget: Arc::new(ArenaBudget::new(0)),
            idle_shrink_threshold: Duration::from_secs(DEFAULT_IDLE_SHRINK_THRESHOLD_SECS),
            flush_interval: Duration::from_secs(DEFAULT_FLUSH_INTERVAL_SECS),
            flushed_cache_ttl: Duration::from_secs(DEFAULT_FLUSHED_CACHE_TTL_SECS),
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

    /// Configure the idle-shrink threshold duration.
    pub fn set_idle_shrink_threshold(&mut self, threshold: Duration) {
        self.idle_shrink_threshold = threshold;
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
        policy: &ExtentPolicy,
    ) -> bool {
        let guard = self.streams.pin();
        if let Some(stream) = guard.get(&stream_id) {
            if policy.cache > 0 {
                stream.set_max_extents(policy.cache as usize);
            }
            stream.set_storage_class(storage_class);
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

    /// Expire stale PendingAcks across all streams by running the timeout sweep.
    ///
    /// Called periodically and when a downstream reader exits, so replication
    /// timeout progresses even when a lost init/gap yields no Watermark.
    pub fn expire_pending_acks(&self) {
        let _transition = self.role_transition.read().unwrap();
        let guard = self.streams.pin();
        for (stream_id, stream) in guard.iter() {
            let epoch = stream.epoch();
            if self.primary_replica_at(*stream_id, epoch).is_none() {
                continue;
            }
            if let Some(aq) = stream.ack_queue() {
                let mut inner = aq.lock_inner();
                inner.receive_pending();
                let expired = inner.drain_quorum();
                if expired > 0 {
                    self.metrics
                        .ack_timeouts_total
                        .fetch_add(expired as u64, Ordering::Relaxed);
                }
            }
        }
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

    /// Snapshot current metrics and reset counters.
    /// Returns (appends_since_last, bytes_written_since_last, active_extent_count).
    pub fn snapshot_metrics(&self) -> (u64, u64, u32) {
        let appends = self.append_count.swap(0, Ordering::Relaxed);
        let bytes = self.bytes_written.swap(0, Ordering::Relaxed);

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
            secondary_appends_total: self.metrics.secondary_appends_total.load(Ordering::Relaxed),
            secondary_append_bytes_total: self
                .metrics
                .secondary_append_bytes_total
                .load(Ordering::Relaxed),
            reads_memory_total: self.metrics.reads_memory_total.load(Ordering::Relaxed),
            reads_s3_total: self.metrics.reads_s3_total.load(Ordering::Relaxed),
            read_bytes_total: self.metrics.read_bytes_total.load(Ordering::Relaxed),
            ack_timeouts_total: self.metrics.ack_timeouts_total.load(Ordering::Relaxed),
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
                snap.extents_active += st.active_extents;
                snap.extents_sealed += st.sealed_extents;
                snap.extents_flushed += st.flushed_extents;
                snap.extents_unflushed_sealed += st.unflushed_sealed_extents;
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
                    stream.active_extent_quorum_progress(epoch, replica.is_standalone())?;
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
        let _transition = self.role_transition.read().unwrap();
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
                    min_timestamp_ms,
                    max_timestamp_ms,
                ) in stream.unacked_quorum_sealed_extents(epoch)
                {
                    if update_tx
                        .try_send(ExtentUpdate::Sealed {
                            stream_id: *stream_id,
                            sealed_extent_id,
                            start_offset,
                            end_offset,
                            min_timestamp_ms,
                            max_timestamp_ms,
                            new_extent_id,
                            new_extent_capacity,
                            epoch,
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

    /// Stop accepting new Phase 1 `SealExtentNodePrepare` requests while still
    /// allowing in-flight Phase 2 `SealExtentNodeCommit` RPCs to complete during
    /// graceful shutdown. Acquires `role_transition.write()` so any Prepare
    /// admitted before this returns is guaranteed to be reflected in
    /// `active_seal_prepares` (R2-1).
    pub fn reject_new_seal_prepares(&self) {
        let _transition = self.role_transition.write().unwrap();
        self.rejecting_seal_prepare.store(true, Ordering::Release);
    }

    /// Return whether any admitted `SealExtentNodePrepare` handler is currently
    /// executing (e.g. draining in-flight writers before calling `stream.seal()`).
    pub fn has_active_seal_prepares(&self) -> bool {
        self.active_seal_prepares.load(Ordering::Acquire) > 0
    }

    /// Return whether any stream on this node has an extent awaiting SM Phase 2
    /// `SealExtentNodeCommit` to enqueue its S3 flush.
    pub fn has_seal_flush_pending(&self) -> bool {
        let guard = self.streams.pin();
        guard
            .iter()
            .any(|(_, stream)| stream.has_seal_flush_pending())
    }

    /// Post-ingress safety net for standalone (`RF = 1`) S3 Primary extents that
    /// were fenced by Phase 1 `SealExtentNodePrepare` (`FLAG_SEAL_FLUSH_PENDING`)
    /// across **any** epoch (including older epochs replaced by a newer
    /// `RegisterExtent` on this node — R2-2) and did not receive Phase 2
    /// `SealExtentNodeCommit` before TCP ingress closed.
    ///
    /// Returns the `ExtentUpdate::Sealed` notifications to be delivered to SM
    /// with awaited backpressure via [`Self::deliver_shutdown_sealed_updates`]
    /// (R2-3). Does NOT falsely mark `FLAG_SM_SEAL_ACKED` locally.
    pub fn promote_standalone_pending_seal_flushes_for_shutdown(&self) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }
        let _transition = self.role_transition.read().unwrap();
        let guard = self.streams.pin();
        let mut updates = Vec::new();
        for (stream_id, stream) in guard.iter() {
            if stream.storage_class() != StorageClass::S3 {
                continue;
            }
            let epoch = stream.epoch();
            let current_epoch_standalone = self
                .primary_replica_at(*stream_id, epoch)
                .is_some_and(|r| r.is_standalone());
            let promoted =
                stream.promote_pending_seal_flushes_for_shutdown(current_epoch_standalone);
            for (eid, start_offset, end_offset, min_ts, max_ts, ext_epoch) in promoted {
                updates.push(ExtentUpdate::Sealed {
                    stream_id: *stream_id,
                    sealed_extent_id: eid,
                    start_offset,
                    end_offset,
                    min_timestamp_ms: min_ts,
                    max_timestamp_ms: max_ts,
                    new_extent_id: ExtentId(0),
                    new_extent_capacity: 0,
                    epoch: ext_epoch,
                });
            }
        }
        updates
    }

    /// Locally seal all non-empty standalone (`RF = 1`) `StorageClass::S3` Primary
    /// active extents on graceful shutdown (`CARBON-004` + R2-1) — including any
    /// standalone RF=1 active extent whose epoch was fenced by an interrupted
    /// Phase 1 Prepare before ingress closed — and return their `ExtentUpdate::Sealed`
    /// notifications for backpressure-aware delivery to SM.
    pub fn seal_standalone_s3_active_extents_for_shutdown_updates(&self) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }
        let candidates: Vec<(StreamId, Epoch)> = {
            let _transition = self.role_transition.read().unwrap();
            let guard = self.streams.pin();
            guard
                .iter()
                .filter_map(|(stream_id, stream)| {
                    let epoch = stream.epoch();
                    let replica = self.primary_replica_at(*stream_id, epoch)?;
                    if !replica.is_standalone() || stream.storage_class() != StorageClass::S3 {
                        return None;
                    }
                    stream
                        .has_non_empty_active_extent_at_epoch(epoch)
                        .then_some((*stream_id, epoch))
                })
                .collect()
        };

        let mut updates = Vec::new();
        for (stream_id, epoch) in candidates {
            let outcome = {
                let _transition = self.role_transition.read().unwrap();
                if self
                    .primary_replica_at(stream_id, epoch)
                    .is_none_or(|r| !r.is_standalone())
                {
                    crate::stream::SealOutcome::Skipped
                } else if let Some(stream) = self.streams.pin().get(&stream_id) {
                    stream.seal_active_only()
                } else {
                    crate::stream::SealOutcome::Skipped
                }
            };
            if let crate::stream::SealOutcome::SealedOnly {
                sealed_extent_id,
                start_offset,
                end_offset,
                min_timestamp_ms,
                max_timestamp_ms,
                epoch,
                ..
            } = outcome
            {
                if let Some(stream) = self.streams.pin().get(&stream_id) {
                    stream.mark_extent_quorum_sealed(sealed_extent_id);
                    if self.update_tx.is_none() {
                        stream.mark_extent_sm_seal_acked(sealed_extent_id);
                        stream.mark_extent_flush_authorized(sealed_extent_id);
                    }
                }
                updates.push(ExtentUpdate::Sealed {
                    stream_id,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    min_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id: ExtentId(0),
                    new_extent_capacity: 0,
                    epoch,
                });
            }
        }
        updates
    }

    /// Synchronous convenience wrapper over
    /// [`Self::seal_standalone_s3_active_extents_for_shutdown_updates`] that best-effort
    /// enqueues updates via `try_send` and returns the count sealed.
    pub fn seal_standalone_s3_active_extents_for_shutdown(&self) -> usize {
        let updates = self.seal_standalone_s3_active_extents_for_shutdown_updates();
        let count = updates.len();
        if let Some(ref update_tx) = self.update_tx {
            for upd in updates {
                let _ = update_tx.try_send(upd);
            }
        }
        count
    }

    /// Quorum-bounded `SealedOnly` shutdown seal for remaining `RF >= 2` S3
    /// Primary active extents that could not be evacuated during `isolate_self`
    /// because fewer than `RF/2 + 1` Alive peers remained (e.g., `N = 2, RF = 2`).
    ///
    /// Runs AFTER TCP ingress closes (no new appends can arrive) and WHILE
    /// `self.downstream` is still connected so in-flight secondary watermarks
    /// can finish settling:
    /// 1. Briefly awaits any unresolved `PendingAck`s up to `wait_budget`.
    /// 2. Seals each non-empty active extent strictly at its quorum-committed
    ///    frontier (`AckQueue::committed_end_offset`), fencing the epoch locally,
    ///    sending `ForwardChecksum` to Secondaries, and returning
    ///    `ExtentUpdate::Sealed { new_extent_id: 0 }` so SM transitions
    ///    `Active -> Sealed` and `s3_flusher` uploads `[start_offset, end_offset)`
    ///    to S3 before process exit — avoiding Secondary-only fallback seals and
    ///    eliminating single-RAM-copy exposure while this node is restarting.
    pub async fn seal_replicated_s3_primary_extents_for_shutdown(
        &self,
        wait_budget: Duration,
    ) -> Vec<ExtentUpdate> {
        if self.flush_tx.is_none() {
            return Vec::new();
        }

        // Step 1: Wait briefly for any already-forwarded appends to receive
        // secondary watermarks while downstream TCP sessions are still open.
        if !wait_budget.is_zero() {
            let deadline = tokio::time::Instant::now() + wait_budget;
            loop {
                let any_pending = {
                    let _transition = self.role_transition.read().unwrap();
                    let guard = self.streams.pin();
                    guard.iter().any(|(stream_id, stream)| {
                        let epoch = stream.epoch();
                        if self.is_epoch_sealed(*stream_id, epoch)
                            || stream.storage_class() != StorageClass::S3
                        {
                            return false;
                        }
                        let Some(replica) = self.primary_replica_at(*stream_id, epoch) else {
                            return false;
                        };
                        !replica.is_standalone()
                            && stream
                                .ack_queue()
                                .is_some_and(|aq| aq.has_pending_acks(epoch))
                    })
                };
                if !any_pending || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        // Step 2: Discover unfenced RF >= 2 S3 Primary streams with active extents.
        let candidates: Vec<(StreamId, Epoch)> = {
            let _transition = self.role_transition.read().unwrap();
            let guard = self.streams.pin();
            guard
                .iter()
                .filter_map(|(stream_id, stream)| {
                    let epoch = stream.epoch();
                    if self.is_epoch_sealed(*stream_id, epoch)
                        || stream.storage_class() != StorageClass::S3
                    {
                        return None;
                    }
                    let replica = self.primary_replica_at(*stream_id, epoch)?;
                    if replica.is_standalone() {
                        return None;
                    }
                    stream
                        .active_extent_bounds_at_epoch(epoch)
                        .filter(|(start, next)| next > start)
                        .map(|_| (*stream_id, epoch))
                })
                .collect()
        };

        let mut updates = Vec::new();
        for (stream_id, epoch) in candidates {
            let (sealed_outcome, crc_finalized) = {
                let _transition = self.role_transition.write().unwrap();
                if self.is_epoch_sealed(stream_id, epoch)
                    || self
                        .primary_replica_at(stream_id, epoch)
                        .is_none_or(|r| r.is_standalone())
                {
                    (crate::stream::SealOutcome::Skipped, false)
                } else if let Some(stream) = self.streams.pin().get(&stream_id) {
                    let bounds = stream.active_extent_bounds_at_epoch(epoch);
                    let committed = stream
                        .ack_queue()
                        .and_then(|aq| aq.committed_end_offset(epoch));
                    match (bounds, committed) {
                        (Some((start_offset, next_offset)), Some(committed_end))
                            if committed_end > start_offset =>
                        {
                            let target_end = committed_end.clamp(start_offset, next_offset);
                            let (outcome, full_match) =
                                stream.seal_active_only_at_offset(target_end);
                            if let crate::stream::SealOutcome::SealedOnly {
                                sealed_extent_id, ..
                            } = &outcome
                            {
                                // Do NOT call `mark_epoch_sealed` here: TCP ingress is
                                // already closed (no writers can enter), and leaving the
                                // epoch unfenced locally lets SM's `UpdateExtentAck`
                                // authorize & enqueue the S3 flush via `enqueue_acked_flush`.
                                stream.mark_extent_quorum_sealed(*sealed_extent_id);
                                if self.update_tx.is_none() {
                                    stream.mark_extent_sm_seal_acked(*sealed_extent_id);
                                    stream.mark_extent_flush_authorized(*sealed_extent_id);
                                }
                            }
                            (outcome, full_match)
                        }
                        _ => (crate::stream::SealOutcome::Skipped, false),
                    }
                } else {
                    (crate::stream::SealOutcome::Skipped, false)
                }
            };

            if let crate::stream::SealOutcome::SealedOnly {
                sealed_extent_id,
                start_offset,
                end_offset,
                min_timestamp_ms,
                max_timestamp_ms,
                epoch,
            } = sealed_outcome
            {
                if crc_finalized {
                    // Send finalized CRC32 to secondaries while downstream is still open.
                    self.send_forward_checksum(stream_id, sealed_extent_id);
                }
                updates.push(ExtentUpdate::Sealed {
                    stream_id,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    min_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id: ExtentId(0),
                    new_extent_capacity: 0,
                    epoch,
                });
            }
        }
        updates
    }

    /// Deliver shutdown `ExtentUpdate::Sealed` notifications to `update_tx` with
    /// awaited backpressure (never silently dropping on a full 1024-entry channel
    /// — R2-3). Returns `true` iff every update was enqueued before `deadline`.
    pub async fn deliver_shutdown_sealed_updates(
        &self,
        updates: Vec<ExtentUpdate>,
        deadline: tokio::time::Instant,
    ) -> bool {
        let Some(ref update_tx) = self.update_tx else {
            return true;
        };
        let mut all_sent = true;
        for update in updates {
            match tokio::time::timeout_at(deadline, update_tx.send(update)).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    warn!("deliver_shutdown_sealed_updates: update channel closed");
                    all_sent = false;
                    break;
                }
                Err(_) => {
                    warn!(
                        "deliver_shutdown_sealed_updates: timed out waiting for update queue capacity"
                    );
                    all_sent = false;
                    break;
                }
            }
        }
        all_sent
    }

    /// Enqueue every `FLAG_FLUSH_AUTHORIZED` unflushed S3 extent across all streams
    /// into `flush_tx` with awaited backpressure up to `deadline` (R2-4), ensuring
    /// shutdown S3 drain never silently drops authorized extents when `flush_tx` is
    /// full while S3 workers are draining.
    ///
    /// Returns the number of extents enqueued in this pass. Logs an error if any
    /// authorized extents could not be enqueued before `deadline`.
    pub async fn enqueue_all_authorized_flushes_for_shutdown(
        &self,
        deadline: tokio::time::Instant,
    ) -> usize {
        let Some(ref flush_tx) = self.flush_tx else {
            return 0;
        };

        let pending: Vec<FlushRequest> = {
            let _transition = self.role_transition.read().unwrap();
            let guard = self.streams.pin();
            let mut reqs = Vec::new();
            for (stream_id, stream) in guard.iter() {
                for (extent_id, start_offset, end_offset, ext_epoch) in
                    stream.flush_authorized_extents()
                {
                    if stream.start_flush(extent_id) {
                        reqs.push(FlushRequest {
                            stream_id: *stream_id,
                            extent_id,
                            start_offset,
                            end_offset,
                            epoch: ext_epoch,
                        });
                    }
                }
            }
            reqs
        };

        let total = pending.len();
        let mut enqueued = 0usize;
        let mut iter = pending.into_iter();
        while let Some(req) = iter.next() {
            let sid = req.stream_id;
            let eid = req.extent_id;
            match tokio::time::timeout_at(deadline, flush_tx.send(req)).await {
                Ok(Ok(())) => {
                    enqueued += 1;
                }
                Ok(Err(_)) => {
                    if let Some(stream) = self.streams.pin().get(&sid) {
                        stream.finish_flush(eid);
                    }
                    for rem in iter {
                        if let Some(stream) = self.streams.pin().get(&rem.stream_id) {
                            stream.finish_flush(rem.extent_id);
                        }
                    }
                    log::error!(
                        "enqueue_all_authorized_flushes_for_shutdown: flush channel closed with {}/{total} authorized extent(s) unqueued",
                        total - enqueued
                    );
                    break;
                }
                Err(_) => {
                    if let Some(stream) = self.streams.pin().get(&sid) {
                        stream.finish_flush(eid);
                    }
                    for rem in iter {
                        if let Some(stream) = self.streams.pin().get(&rem.stream_id) {
                            stream.finish_flush(rem.extent_id);
                        }
                    }
                    log::error!(
                        "enqueue_all_authorized_flushes_for_shutdown: timed out with {}/{total} authorized extent(s) still unqueued",
                        total - enqueued
                    );
                    break;
                }
            }
        }
        enqueued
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
            Opcode::UpdateExtent | Opcode::Watermark | Opcode::SealStreamManager => {
                warn!(
                    "EN received unexpected opcode {:?} that should not be sent to ExtentNode",
                    frame.opcode()
                );
                None
            }
            _ => Some(Frame::error_from_request(
                &frame,
                ErrorCode::InternalError,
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
