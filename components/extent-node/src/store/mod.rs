mod append;
mod forward;
mod journal_replay;
mod read;
mod register;
mod seal;
mod shutdown;
mod types;

#[cfg(test)]
mod tests;

use common::stats::StatsLevel;
use journal::{JournalError, JournalRecord, JournalReservation};
use papaya::HashMap;
use parking_lot::Mutex;
use tokio::sync::Notify;
pub(crate) use types::PrimaryWriteReplica;
pub(crate) use types::{AppendJob, ForwardJob, StreamJob, StreamOps, UrgentHealEvent};
pub use types::{ExtentUpdate, ReplicaInfo};

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{OnceLock, Weak};
use std::time::Duration;

use bytes::Bytes;
use common::config::{
    DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS, DEFAULT_FLUSH_INTERVAL_SECS,
    DEFAULT_FLUSHED_CACHE_TTL_SECS, DEFAULT_IDLE_SHRINK_THRESHOLD_SECS,
    DEFAULT_PRODUCER_ID_EXPIRATION_MS, DEFAULT_S3_FAILOVER_ERROR_THRESHOLD,
};
use common::hasher::IdentityBuildHasher;
use common::types::{
    EntrySequence, Epoch, ErrorCode, ExtentId, ExtentPolicy, ExtentState, Opcode, StreamId,
};
use log::warn;
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

use crate::ack_queue::DEFAULT_REPLICATION_TIMEOUT;
use crate::downstream::DownstreamPool;
use crate::extent::{ArenaBudget, ENTRY_HEADER_SIZE, decode_entry_header};
use crate::metrics::{ExtentNodeMetrics, ResourceMetricsSnapshot, ResourceSampler};
use crate::s3::S3Client;
use crate::s3_flusher::FlushRequest;
use crate::s3_reader::S3ReadCache;
use crate::stream::SealReason::JournalReclaim;
use crate::stream::{SealOutcome, Stream, StreamView, StreamWriterState};

// ── ExtentNodeStore ──────────────────────────────────────────────────────────

/// The ExtentNode's in-memory store: holds all streams and their extents.
///
/// Uses lock-free `papaya::HashMap` per-stream dispatch, per-stream single-writer
/// `StreamWriterCell` (`in_flight`) pipelines, and unified `ArcSwap<StreamView>`
/// snapshots so hot data paths run with zero `Mutex`/`RwLock` synchronization.
pub struct ExtentNodeStore {
    /// Per-stream data with fine-grained locking.
    /// Uses `IdentityBuildHasher` — StreamId is a server-assigned u32, so the
    /// identity hash (no mixing) is safe and eliminates ~15 ns of SipHash per lookup.
    pub(crate) streams: HashMap<StreamId, Arc<Stream>, IdentityBuildHasher>,
    /// Epoch in which a Secondary rejected replication and must remain excluded.
    /// Lock-free `papaya::HashMap` with identity hashing so Secondary hot-path
    /// checks never contend on a global Mutex across streams/cores.
    pub(crate) forward_quarantine: HashMap<StreamId, Epoch, IdentityBuildHasher>,
    /// Store-level monotonic highest sealed epoch per stream (persisted even for
    /// absent streams so fallback seals on uninitialized Secondaries permanently
    /// fence delayed old-epoch `ForwardInitExtent` / `Forward*` frames).
    pub(crate) sealed_epochs: HashMap<StreamId, u64, IdentityBuildHasher>,
    /// Cold-path store mutex guarding stream-table creation/removal, absent-stream
    /// `sealed_epochs` fencing, and graceful-shutdown `rejecting_seal_prepare` admission.
    /// NEVER acquired by hot data paths (`handle_append`, `handle_read`, `handle_forward*`,
    /// or `drain_follower_jobs`).
    pub(crate) control_lock: Mutex<()>,
    /// Direct TCP connection pool for broadcast replication (None for standalone/test mode).
    /// Initialized via `set_downstream()` after construction (OnceLock breaks circular dep).
    pub(crate) downstream: OnceLock<Arc<DownstreamPool>>,
    /// Non-blocking channel notifying the heal sweeper of urgent quorum-blocking
    /// `RF = 2` Secondary failures (downstream disconnect + connect error or ACK timeout).
    pub(crate) urgent_heal_tx: OnceLock<Sender<UrgentHealEvent>>,
    /// S3 client for flushed extent storage (None when s3_bucket is empty).
    /// Initialized via `set_s3_client()` after construction (OnceLock for async init).
    pub(crate) s3_client: OnceLock<Arc<S3Client>>,
    /// Optional local `io_uring` ring-buffer journal engine for `StorageClass::JournalS3` Primaries.
    pub(crate) journal: OnceLock<Arc<journal::JournalEngine>>,
    // Cold path only. Every waiter for a duplicate registration shares the
    // original marker, including retries through the ordered update worker.
    pending_inits: Mutex<
        std::collections::HashMap<(StreamId, Epoch, ExtentId), tokio::sync::watch::Sender<bool>>,
    >,
    /// Non-blocking channel carrying proactive journal tail-reclamation `(StreamId, ExtentId)`
    /// requests from `en-journal-uring` to the ExtentNode reclaim task.
    pub(crate) reclaim_tx: OnceLock<Sender<(StreamId, ExtentId)>>,
    /// Streams whose startup journal reconstruction failed (e.g. arena OOM or
    /// replication error). Their journal pins are preserved rather than unpinned
    /// by `handle_journal_reclaim` until resolved.
    pub(crate) corrupt_journal_streams: Mutex<HashSet<StreamId>>,
    /// Signaled when the local journal suffers a fatal disk I/O error so
    /// `StreamManagerClient` immediately re-sends `Connect(journal_enabled = false)`
    /// to withdraw `JournalS3` Primary placement eligibility.
    pub(crate) journal_impaired_notify: Arc<Notify>,
    /// Channel to send ExtentUpdate notifications to SM (Primary only).
    /// The SM connection task receives these and sends UPDATE_EXTENT frames.
    pub(crate) update_tx: Option<Sender<ExtentUpdate>>,
    /// Configurable timeout for replication quorum ACK expiry.
    pub(crate) replication_timeout: Duration,
    // -- Heartbeat delta snapshot watermarks (updated only on heartbeat ticks) --
    pub(crate) last_snapshot_appends: AtomicU64,
    pub(crate) last_snapshot_bytes: AtomicU64,
    /// Monotonic counters & gauges for OTLP / Prometheus resource metrics.
    pub(crate) scheduling: std::sync::atomic::AtomicBool,
    /// Dedicated always-on scheduler byte counters (updated whenever `scheduling`
    /// is enabled, independent of `StatsLevel::DisableAll`).
    pub(crate) schedule_primary_bytes: AtomicU64,
    pub(crate) schedule_secondary_bytes: AtomicU64,
    pub(crate) schedule_fanout_bytes: AtomicU64,
    pub(crate) schedule_read_bytes: AtomicU64,
    /// Sustainable NIC bandwidth in bytes/s (configured or auto-detected at startup).
    pub(crate) nic_bandwidth_bytes_per_sec: u64,
    /// Optional explicit per-node ingest budget (bytes/s) for ScheduleController.
    pub(crate) schedule_ingest_bytes_per_sec: u64,
    /// Optional explicit per-node outbound budget (bytes/s) for ScheduleController.
    pub(crate) schedule_outbound_bytes_per_sec: u64,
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
    /// (incremented atomically under `control_lock` alongside
    /// `rejecting_seal_prepare` check — R2-1).
    pub(crate) active_seal_prepares: AtomicU64,
    /// Weak self-reference wired when the store is wrapped in `Arc<ExtentNodeStore>`
    /// (propagated to each created `Stream` so abnormal `LeaderGuard` /
    /// `OwnedLeaderGuard` drops can spawn the real follower drainer).
    pub(crate) self_ref: OnceLock<Weak<Self>>,
}

/// Pending marker registration; cancellation before submission closes all waiters.
struct PendingInit<'a> {
    store: &'a ExtentNodeStore,
    reservation: Option<JournalReservation<'a>>,
    key: (StreamId, Epoch, ExtentId),
}

impl PendingInit<'_> {
    fn submit(mut self, stream: &Stream) -> Result<(), (ErrorCode, String)> {
        let (stream_id, epoch, extent_id) = self.key;
        let view = stream.view();
        let ext = view.find_extent(extent_id).expect("new primary extent");
        let replica = view.primary_replica_at(epoch).expect("current primary");
        let record = JournalRecord::InitExtent {
            stream_id,
            epoch,
            extent_id,
            start_offset: ext.start_offset.0,
            extent_capacity: ext.capacity(),
            replication_factor: replica.replication_factor,
            timestamp_type: view.timestamp_type,
            policy: ExtentPolicy {
                cache: view.max_extents as u16,
                min_capacity: view.min_extent_capacity,
                max_capacity: view.max_extent_capacity,
                scale_factor: view.growth_factor,
                enable_extent_pool: view.enable_extent_pool,
            },
        };
        if let Err(e) = self
            .store
            .submit_journal_reserved(self.reservation.take().unwrap(), vec![record])
        {
            stream.mark_epoch_sealed(epoch);
            self.store.mark_epoch_sealed(stream_id, epoch);
            self.store.pending_inits.lock().remove(&self.key);
            return Err(e);
        }
        Ok(())
    }
}

impl Drop for PendingInit<'_> {
    fn drop(&mut self) {
        if self.reservation.is_some() {
            self.store.pending_inits.lock().remove(&self.key);
        }
    }
}

/// Bridges contiguous durable completions from `components/journal` back into
/// `ExtentNodeStore` without creating an `Arc` cycle or coupling `journal` to `extent-node`.
pub(crate) struct ExtentNodeJournalSink {
    store: Weak<ExtentNodeStore>,
}

impl ExtentNodeJournalSink {
    pub(crate) fn new(store: &Arc<ExtentNodeStore>) -> Self {
        Self {
            store: Arc::downgrade(store),
        }
    }
}

impl journal::CompletionSink for ExtentNodeJournalSink {
    fn on_stream_durable(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        max_offset: u64,
    ) {
        if let Some(store) = self.store.upgrade() {
            store.on_journal_durable(stream_id, epoch, extent_id, max_offset);
        }
    }

    fn on_init_durable(&self, sid: StreamId, epoch: Epoch, eid: ExtentId) {
        if let Some(store) = self.store.upgrade()
            && let Some(done) = store.pending_inits.lock().remove(&(sid, epoch, eid))
        {
            done.send_replace(true);
        }
    }

    fn on_fatal_io_error(&self, message: &str) {
        if let Some(store) = self.store.upgrade() {
            store.on_journal_fatal_error(message);
        }
    }

    fn on_reclaim_needed(&self, extents: &[(StreamId, ExtentId)]) {
        if let Some(store) = self.store.upgrade() {
            store.on_journal_reclaim_needed(extents);
        }
    }
}

/// Contiguous slice of already-framed 16-byte arena entries to split into journal records.
#[derive(Clone, Copy)]
pub(crate) struct JournalAppendSlice<'a> {
    pub(crate) stream_id: StreamId,
    pub(crate) epoch: Epoch,
    pub(crate) extent_id: ExtentId,
    pub(crate) base_offset: u64,
    pub(crate) base_byte_pos: u64,
    pub(crate) raw_arena_slice: &'a Bytes,
    pub(crate) entry_count: u32,
    pub(crate) sequences: &'a [EntrySequence],
}

impl ExtentNodeStore {
    /// Create a new store in standalone mode (no replication) with default arena capacity.
    pub fn new() -> Self {
        Self {
            streams: HashMap::with_hasher(IdentityBuildHasher),
            forward_quarantine: HashMap::with_hasher(IdentityBuildHasher),
            sealed_epochs: HashMap::with_hasher(IdentityBuildHasher),
            control_lock: Mutex::new(()),
            downstream: OnceLock::new(),
            urgent_heal_tx: OnceLock::new(),
            s3_client: OnceLock::new(),
            journal: OnceLock::new(),
            pending_inits: Mutex::default(),
            reclaim_tx: OnceLock::new(),
            corrupt_journal_streams: Mutex::new(HashSet::new()),
            journal_impaired_notify: Arc::new(Notify::new()),
            update_tx: None,
            replication_timeout: DEFAULT_REPLICATION_TIMEOUT,
            last_snapshot_appends: AtomicU64::new(0),
            last_snapshot_bytes: AtomicU64::new(0),
            scheduling: Default::default(),
            schedule_primary_bytes: AtomicU64::new(0),
            schedule_secondary_bytes: AtomicU64::new(0),
            schedule_fanout_bytes: AtomicU64::new(0),
            schedule_read_bytes: AtomicU64::new(0),
            nic_bandwidth_bytes_per_sec: 0,
            schedule_ingest_bytes_per_sec: 0,
            schedule_outbound_bytes_per_sec: 0,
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
            self_ref: OnceLock::new(),
        }
    }

    /// Set the runtime statistics level for append latency histograms.
    pub fn set_stats_level(&self, level: StatsLevel) {
        self.metrics.latency.set_level(level);
    }

    /// Bind a weak self-reference once this store is wrapped in `Arc<ExtentNodeStore>`.
    ///
    /// Propagated to newly created and already-registered streams so abnormal
    /// `LeaderGuard` / `OwnedLeaderGuard` drops recover by running the real
    /// follower drainer instead of discarding queued work.
    pub fn bind_self_arc(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        let _ = self.self_ref.set(weak.clone());
        let guard = self.streams.pin();
        for (_, stream) in guard.iter() {
            stream.set_recovery_store(weak.clone());
        }
    }

    /// Attach the local ring-buffer [`journal::JournalEngine`] for `StorageClass::JournalS3`.
    pub fn set_journal(&self, engine: Arc<journal::JournalEngine>) {
        let _ = self.journal.set(engine);
    }

    /// Attach the non-blocking reclaim worker channel for proactive journal tail reclamation.
    pub(crate) fn set_reclaim_tx(&self, tx: Sender<(StreamId, ExtentId)>) {
        let _ = self.reclaim_tx.set(tx);
    }

    /// The reservation precedes stream mutation. The marker is enqueued
    /// before releasing the single writer, so all subsequent data follows it.
    fn reserve_init(
        &self,
        sid: StreamId,
        epoch: Epoch,
        eid: ExtentId,
    ) -> Result<PendingInit<'_>, (ErrorCode, String)> {
        let size = JournalRecord::INIT_EXTENT_ENCODED_LEN;
        let reservation = self.reserve_journal_bytes(size, size)?;
        let key = (sid, epoch, eid);
        let (tx, _) = tokio::sync::watch::channel(false);
        self.pending_inits.lock().insert(key, tx);
        Ok(PendingInit {
            store: self,
            reservation: Some(reservation),
            key,
        })
    }

    pub(crate) fn init_pending(&self, sid: StreamId, epoch: Epoch, eid: ExtentId) -> bool {
        self.pending_inits.lock().contains_key(&(sid, epoch, eid))
    }

    pub(crate) async fn wait_init(&self, sid: StreamId, epoch: Epoch, eid: ExtentId) -> bool {
        let rx = self
            .pending_inits
            .lock()
            .get(&(sid, epoch, eid))
            .map(|tx| tx.subscribe());
        if let Some(mut rx) = rx {
            // A stalled reactor must not strand the ordered SM retry worker.
            if !matches!(
                tokio::time::timeout(self.replication_timeout, rx.wait_for(|ready| *ready)).await,
                Ok(Ok(_))
            ) {
                return false;
            }
        }
        !self.is_journal_impaired()
    }

    /// Non-blocking handoff called by `en-journal-uring` when ring usage crosses the
    /// high watermark, enqueuing oldest pinned `(StreamId, ExtentId)` entries for
    /// proactive seal and S3 flush.
    pub(crate) fn on_journal_reclaim_needed(&self, extents: &[(StreamId, ExtentId)]) {
        if let Some(tx) = self.reclaim_tx.get() {
            for &item in extents {
                let _ = tx.try_send(item);
            }
        }
    }

    /// Execute one proactive journal tail-reclamation seal under exclusive
    /// single-writer ownership of `stream`.
    pub(crate) fn execute_journal_reclaim_seal(
        &self,
        stream: &Stream,
        state: &mut StreamWriterState,
        target_extent_id: ExtentId,
    ) -> SealOutcome {
        let is_target_mutable_non_empty = stream
            .with_extent(target_extent_id, |ext| {
                ext.state() == ExtentState::Mutable && ext.bytes_written() > 0
            })
            .unwrap_or(false);
        if !is_target_mutable_non_empty {
            return SealOutcome::Skipped;
        }
        self.seal_and_create_on_stream(stream, state, JournalReclaim)
    }

    /// Process a single proactive journal tail-reclamation target off the reactor thread.
    pub(crate) async fn handle_journal_reclaim(&self, stream_id: StreamId, extent_id: ExtentId) {
        if self.is_corrupt_journal_stream(stream_id) {
            // Preserve journal pins for streams that failed startup reconstruction
            // rather than releasing un-reconstructed data on disk.
            return;
        }
        // Absence from RAM is not an authorization to reclaim a replay
        // fragment. Deletes, SM reconciliation and committed truncation
        // release their own pins explicitly.
        let Some(stream) = self.streams.pin().get(&stream_id).cloned() else {
            return;
        };
        let ext_state = stream.with_extent(extent_id, |ext| {
            (ext.state(), ext.is_flushed(), ext.bytes_written())
        });
        match ext_state {
            None => {}
            Some((_, true, _)) => self.unpin_journal_extent(stream_id, extent_id),
            Some((ExtentState::Mutable, false, 0)) => {
                // The reactor owns marker relocation; an empty extent still
                // needs its durable initialization to survive a restart.
            }
            Some((ExtentState::Mutable, false, _)) => {
                let outcome = self
                    .submit_stream_op_inline(
                        &stream,
                        |state| self.execute_journal_reclaim_seal(&stream, state, extent_id),
                        |reply| StreamOps::JournalReclaim { extent_id, reply },
                    )
                    .await;
                if let Some(outcome) = outcome
                    && !matches!(
                        outcome,
                        crate::stream::SealOutcome::Skipped
                            | crate::stream::SealOutcome::DownstreamBusy
                    )
                {
                    self.dispatch_seal_outcome(stream_id, &outcome);
                }
            }
            Some((ExtentState::Immutable, false, _)) => {
                // Already sealed; ensure S3 flush is enqueued if a prior try_send was dropped.
                self.reconcile_unflushed_extents();
            }
            Some(_) => {}
        }
    }

    /// Finalize local RAM/journal state for an extent **after** StreamManager
    /// confirms `UpdateExtentFlushed` (or directly in standalone unit tests with
    /// no SM update channel): marks the extent `Flushed` (making it evictable),
    /// releases its local journal pin, and resumes any waiting deferred successors.
    pub(crate) async fn confirm_extent_flushed(&self, stream_id: StreamId, extent_id: ExtentId) {
        let stream_for_mark = self.streams.pin().get(&stream_id).cloned();
        if let Some(stream) = stream_for_mark {
            stream.clear_partial_flushed(extent_id);
            let _ = self
                .submit_stream_op_inline(
                    &stream,
                    |state| stream.mark_extent_flushed_with_state(state, extent_id, None),
                    |reply| StreamOps::MarkExtentFlushed {
                        extent_id,
                        expected_epoch: None,
                        reply,
                    },
                )
                .await;
        }
        self.unpin_journal_extent(stream_id, extent_id);
        self.try_resume_deferred_successors_after_flush(stream_id)
            .await;
    }

    #[inline]
    pub fn journal(&self) -> Option<&Arc<journal::JournalEngine>> {
        self.journal.get()
    }

    #[inline]
    pub fn has_journal(&self) -> bool {
        self.journal.get().is_some()
    }

    /// True iff a local journal is configured AND healthy (not impaired by disk I/O failure).
    #[inline]
    pub fn has_healthy_journal(&self) -> bool {
        self.journal.get().is_some_and(|j| !j.is_impaired())
    }

    /// Return `(journal_available, capacity_bytes, utilization_bps)` for live
    /// scheduling resource reports.
    pub(crate) fn journal_resource_status(&self) -> (bool, u64, u16) {
        match self.journal.get() {
            Some(j) if !j.is_impaired() => (
                true,
                j.capacity_bytes(),
                (j.utilization_ratio() * 10_000.0)
                    .round()
                    .clamp(0.0, 10_000.0) as u16,
            ),
            _ => (false, 0, 0),
        }
    }

    #[inline]
    pub(crate) fn journal_impaired_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.journal_impaired_notify)
    }

    #[inline]
    pub(crate) fn mark_corrupt_journal_stream(&self, stream_id: StreamId) {
        self.corrupt_journal_streams.lock().insert(stream_id);
    }

    #[inline]
    pub(crate) fn is_corrupt_journal_stream(&self, stream_id: StreamId) -> bool {
        self.corrupt_journal_streams.lock().contains(&stream_id)
    }

    #[inline]
    pub fn is_journal_impaired(&self) -> bool {
        self.journal.get().is_some_and(|j| j.is_impaired())
    }

    /// Unpin a flushed extent from the local journal ring-buffer (no-op if unconfigured).
    #[inline]
    pub(crate) fn unpin_journal_extent(&self, stream_id: StreamId, extent_id: ExtentId) {
        if let Some(j) = self.journal.get() {
            self.pending_inits
                .lock()
                .retain(|(sid, _, eid), _| *sid != stream_id || *eid != extent_id);
            j.unpin_extent(stream_id, extent_id);
        }
    }

    /// Unpin all extents belonging to `stream_id` from the local journal ring-buffer.
    #[inline]
    pub(crate) fn unpin_journal_stream(&self, stream_id: StreamId) {
        if let Some(j) = self.journal.get() {
            self.pending_inits
                .lock()
                .retain(|(sid, _, _), _| *sid != stream_id);
            j.unpin_stream(stream_id);
        }
    }

    /// Atomically reserve journal ring capacity in `queued_bytes` BEFORE mutating
    /// a `JournalS3` Primary's RAM arena.
    #[inline]
    pub(crate) fn reserve_journal_bytes(
        &self,
        total_encoded_bytes: usize,
        max_single_record_bytes: usize,
    ) -> Result<JournalReservation<'_>, (ErrorCode, String)> {
        let Some(j) = self.journal.get() else {
            return Err((
                ErrorCode::ResourceExhausted,
                "JournalS3 stream requires local journal (journal_path not configured)".to_string(),
            ));
        };
        j.reserve(total_encoded_bytes, max_single_record_bytes)
            .map_err(|e| match e {
                JournalError::RecordTooLarge { .. } => (ErrorCode::PayloadTooLarge, e.to_string()),
                JournalError::RingFull { .. } => (ErrorCode::ResourceExhausted, e.to_string()),
                other => (ErrorCode::InternalError, other.to_string()),
            })
    }

    /// Submit pre-reserved Primary journal records, propagating any error explicitly
    /// so callers never park a `PendingAck` for un-journaled data.
    #[inline]
    pub(crate) fn submit_journal_reserved(
        &self,
        reservation: JournalReservation<'_>,
        records: Vec<JournalRecord>,
    ) -> Result<(), (ErrorCode, String)> {
        let Some(j) = self.journal.get() else {
            return Err((
                ErrorCode::ResourceExhausted,
                "JournalS3 stream requires local journal (journal_path not configured)".to_string(),
            ));
        };
        j.submit_reserved_batch(reservation, records)
            .map_err(|e| match e {
                JournalError::RecordTooLarge { .. } => (ErrorCode::PayloadTooLarge, e.to_string()),
                JournalError::RingFull { .. } => (ErrorCode::ResourceExhausted, e.to_string()),
                other => (ErrorCode::InternalError, other.to_string()),
            })
    }

    /// Maximum serialized byte size of a single `JournalRecord` that fits in one
    /// journal DMA batch buffer.
    #[inline]
    pub(crate) fn journal_max_record_bytes(&self) -> usize {
        self.journal
            .get()
            .map_or(0, |j| j.max_record_encoded_bytes())
    }

    /// Visit the same chunk boundaries for raw-batch admission and journal encoding.
    /// Coalesced single appends have already reserved each entry independently:
    /// a fresh chunk must therefore cost exactly its standalone reservation.
    fn visit_journal_chunks(
        &self,
        raw: &[u8],
        entry_count: u32,
        sequences: &[common::types::EntrySequence],
        mut visit: impl FnMut(std::ops::Range<usize>, u32, u32, &[common::types::EntrySequence]),
    ) -> Result<(), (ErrorCode, String)> {
        let limit = self.journal_max_record_bytes();
        if limit == 0 {
            return Err((
                ErrorCode::ResourceExhausted,
                "JournalS3 stream requires local journal (journal_path not configured)".to_string(),
            ));
        }
        debug_assert!(sequences.is_empty() || sequences.len() == entry_count as usize);
        let mut idx = 0;
        let mut pos = 0;
        while idx < entry_count as usize {
            let first = idx;
            let start = pos;
            let mut span = 0u32;
            let mut sequenced = false;
            while idx < entry_count as usize {
                let (len, _, entry_span) = decode_entry_header(&raw[pos..]);
                let end = pos + ENTRY_HEADER_SIZE + len;
                // The first enabled sequence adds placeholders for earlier entries
                // only if this entry actually fits in the current chunk.
                let next_sequenced =
                    sequenced || sequences.get(idx).is_some_and(|s| s.is_enabled());
                let slots = if next_sequenced { idx + 1 - first } else { 0 };
                let encoded = JournalRecord::append_entries_encoded_len(end - start, slots);
                if encoded > limit {
                    if idx == first {
                        return Err((
                            ErrorCode::PayloadTooLarge,
                            format!(
                                "single journal record ({encoded} bytes) exceeds max batch payload ({limit} bytes)"
                            ),
                        ));
                    }
                    break;
                }
                sequenced = next_sequenced;
                span = span.saturating_add(entry_span);
                pos = end;
                idx += 1;
            }
            let seqs = if sequenced {
                &sequences[first..idx]
            } else {
                &[]
            };
            visit(start..pos, (idx - first) as u32, span, seqs);
        }
        Ok(())
    }

    fn estimate_chunked_journal_batch(
        &self,
        raw: &[u8],
        entry_count: u32,
        sequences: &[common::types::EntrySequence],
    ) -> Result<(usize, usize), (ErrorCode, String)> {
        let mut total = 0;
        let mut largest = 0;
        self.visit_journal_chunks(raw, entry_count, sequences, |range, _, _, seqs| {
            let encoded = JournalRecord::append_entries_encoded_len(range.len(), seqs.len());
            total += encoded;
            largest = largest.max(encoded);
        })?;
        Ok((total, largest))
    }

    /// Split a contiguous slice of already-framed 16-byte arena entries into one or
    /// more `JournalRecord::AppendEntries` records, each guaranteed to fit within
    /// `journal.max_record_encoded_bytes()`.
    pub(crate) fn push_chunked_journal_append_records(
        &self,
        out: &mut Vec<JournalRecord>,
        slice: JournalAppendSlice<'_>,
    ) -> Result<(), (ErrorCode, String)> {
        let JournalAppendSlice {
            stream_id,
            epoch,
            extent_id,
            base_offset,
            base_byte_pos,
            raw_arena_slice,
            entry_count,
            sequences,
        } = slice;
        let mut offset = base_offset;
        self.visit_journal_chunks(
            raw_arena_slice,
            entry_count,
            sequences,
            |range, count, span, seqs| {
                out.push(JournalRecord::AppendEntries {
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset: offset,
                    max_offset: offset + u64::from(span).saturating_sub(1),
                    start_byte_pos: base_byte_pos + range.start as u64,
                    entry_count: count,
                    offset_span: span,
                    sequences: seqs.to_vec(),
                    raw_entries: raw_arena_slice.slice(range),
                });
                offset += u64::from(span);
            },
        )
    }

    /// Submit a best-effort non-blocking metadata record (e.g. `SealExtent`) to the
    /// local `io_uring` reactor. Data records must use [`Self::reserve_journal_bytes`]
    /// + [`Self::submit_journal_reserved`].
    #[inline]
    pub(crate) fn submit_journal_record(&self, record: JournalRecord) {
        if let Some(j) = self.journal.get()
            && let Err(e) = j.submit(record)
        {
            warn!("journal metadata submit failed: {e}");
        }
    }

    /// Called by [`ExtentNodeJournalSink`] when the journal reactor advances contiguous
    /// durability for `(stream_id, epoch, extent_id, max_offset)`.
    pub(crate) fn on_journal_durable(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        max_offset: u64,
    ) {
        let ready_seals = {
            let guard = self.streams.pin();
            let Some(stream) = guard.get(&stream_id) else {
                return;
            };
            let Some(aq) = stream.ack_queue() else {
                return;
            };
            let (expired, ready_seals) = aq.update_journal_durable(epoch, extent_id, max_offset);
            if expired > 0 {
                self.metrics
                    .ack_timeouts_total
                    .fetch_add(expired as u64, Ordering::Relaxed);
            }
            ready_seals
        };
        for barrier in ready_seals {
            self.complete_quorum_seal(barrier);
        }
    }

    /// Called by [`ExtentNodeJournalSink`] if the underlying disk reports a fatal I/O error:
    /// immediately fence local `JournalS3` Primary epochs, fail pending ACKs so clients
    /// fail over cleanly to healthy peers, and wake `StreamManagerClient` to re-register
    /// with `journal_enabled = false`.
    pub(crate) fn on_journal_fatal_error(&self, message: &str) {
        self.pending_inits.lock().clear();
        common::fault_point!(observe "journal.fatal", 1);
        let guard = self.streams.pin();
        for (&sid, stream) in guard.iter() {
            if stream.storage_class().uses_journal() {
                let ep = stream.epoch();
                if stream.view().primary_replica_at(ep).is_some() {
                    stream.mark_epoch_sealed(ep);
                    self.mark_epoch_sealed(sid, ep);
                }
                if let Some(aq) = stream.ack_queue() {
                    aq.fail_all_pending_with_code(ErrorCode::EpochSealed, message);
                }
            }
        }
        self.journal_impaired_notify.notify_waiters();
    }

    /// Configure the hard node-level arena memory budget in bytes (`0` = unlimited).
    pub fn set_max_memory_bytes(&mut self, max_bytes: u64) {
        self.max_memory_bytes = max_bytes;
        self.arena_budget.set_max_bytes(max_bytes);
    }

    /// Configure reported NIC bandwidth and optional explicit scheduling budgets.
    pub fn set_schedule_resource_limits(
        &mut self,
        nic_bandwidth_bytes_per_sec: u64,
        ingest_bytes_per_sec: u64,
        outbound_bytes_per_sec: u64,
    ) {
        self.nic_bandwidth_bytes_per_sec = nic_bandwidth_bytes_per_sec;
        self.schedule_ingest_bytes_per_sec = ingest_bytes_per_sec;
        self.schedule_outbound_bytes_per_sec = outbound_bytes_per_sec;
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
    pub(crate) fn classify_immutable_append_error_view(
        &self,
        view: &StreamView,
    ) -> (ErrorCode, &'static str) {
        if let Some(d) = view.deferred_successor {
            if !self.backpressure_failover_grace.is_zero()
                && !self.is_s3_impaired()
                && d.deferred_at.elapsed() < self.backpressure_failover_grace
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
        stream.view().primary_replica_at(expected_epoch).cloned()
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
    /// Marks `epoch` sealed immediately and routes `AckQueue` deactivation through
    /// the stream's single-writer admin pipeline (race-safe if `RegisterExtent(epoch + 1)`
    /// already landed). Does not mutate extent bounds or authorize S3 flush uploads.
    pub async fn fence_stale_epoch(&self, stream_id: StreamId, epoch: Epoch) {
        let stream = {
            let _control = self.control_lock.lock();
            self.mark_epoch_sealed(stream_id, epoch);
            self.streams.pin().get(&stream_id).cloned()
        };
        if let Some(stream) = stream {
            self.submit_stream_op_inline(
                &stream,
                |_state| {
                    stream.mark_epoch_sealed(epoch);
                    if stream.epoch() == epoch {
                        stream.deactivate_ack_queue();
                    }
                },
                |reply| StreamOps::FenceStaleEpoch { epoch, reply },
            )
            .await;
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
        self.streams
            .pin()
            .get(&stream_id)?
            .view()
            .replica
            .as_deref()
            .cloned()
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
            let role = stream.view();
            let epoch = role.epoch;
            if role.is_epoch_sealed(epoch) || self.is_epoch_sealed(*stream_id, epoch) {
                continue;
            }
            let Some(ri) = role.primary_replica_at(epoch) else {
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
            let guard = self.streams.pin();
            for (stream_id, stream) in guard.iter() {
                let role = stream.view();
                let epoch = role.epoch;
                let Some(ri) = role.primary_replica_at(epoch) else {
                    continue;
                };
                if let Some(aq) = stream.ack_queue() {
                    let (expired, lagging_indices) =
                        aq.sweep_expired_nonblocking(ri.replica_addrs.len());
                    if expired > 0 {
                        self.metrics
                            .ack_timeouts_total
                            .fetch_add(expired as u64, Ordering::Relaxed);
                        let req = ri.required_secondary_acks() as usize;
                        if req > 0
                            && !role.is_epoch_sealed(epoch)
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
            let role = stream.view();
            let epoch = role.epoch;
            if role.is_epoch_sealed(epoch) || self.is_epoch_sealed(*stream_id, epoch) {
                continue;
            }
            let Some(ri) = role.primary_replica_at(epoch) else {
                continue;
            };
            if ri.replica_addrs.len() <= ri.required_secondary_acks() as usize {
                continue;
            }
            let num_secondaries = ri.replica_addrs.len();
            let Some(aq) = stream.ack_queue() else {
                continue;
            };
            let stalled_indices = aq.detect_stalled_secondaries(epoch, num_secondaries, grace);
            if !stalled_indices.is_empty() {
                let fresh_role = stream.view();
                if fresh_role.is_epoch_sealed(epoch) || self.is_epoch_sealed(*stream_id, epoch) {
                    continue;
                }
                let Some(fresh_ri) = fresh_role.primary_replica_at(epoch) else {
                    continue;
                };
                let stalled_addrs: Vec<String> = stalled_indices
                    .into_iter()
                    .filter_map(|idx| fresh_ri.replica_addrs.get(idx as usize).cloned())
                    .collect();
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
        let guard = self.streams.pin();
        let role = guard.get(&stream_id)?.view();
        let ri = role.replica.as_ref()?;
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
            for (_stream_id, stream) in streams_guard.iter() {
                if stream
                    .view()
                    .replica
                    .as_ref()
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

        // Includes in-flight warmups and buffers that outlive the published view.
        snap.arena_reserved_bytes = self.arena_budget.reserved_bytes();
        snap.memory_budget_remaining_bytes = self
            .max_memory_bytes
            .saturating_sub(snap.arena_reserved_bytes);
        snap.arena_demand_denials = self.arena_budget.demand_denials.load(Ordering::Relaxed);
        snap.arena_standby_denials = self.arena_budget.standby_denials.load(Ordering::Relaxed);

        // Downstream replication pool stats
        if let Some(pool) = self.downstream.get() {
            let ds = pool.stats();
            snap.downstream_active_shards = ds.active_shards as u64;
            snap.downstream_queued_bytes = ds.queued_bytes;
            snap.downstream_budget_bytes = ds.max_bytes;
            snap.downstream_denials_total = ds.denials;
            snap.downstream_throttled_shards = ds.throttled_shards;
            snap.downstream_max_shard_frames = ds.max_shard_frames;
            snap.downstream_max_shard_bytes = ds.max_shard_bytes;
            snap.downstream_dropped_frames_total = ds.dropped_frames;
        }

        // S3 cold-read cache stats
        let cache_stats = self.s3_read_cache.stats();
        snap.s3_read_cache_headers = cache_stats.cached_footers as u64;
        snap.s3_read_cache_chunks = cache_stats.cached_chunks as u64;
        snap.s3_read_cache_bytes = cache_stats.cached_bytes + cache_stats.cached_footer_bytes;

        // Local io_uring journal stats (`StorageClass::JournalS3`)
        if let Some(j) = self.journal.get() {
            let js = j.stats();
            snap.journal_writes_total = js.writes_total.load(Ordering::Relaxed);
            snap.journal_bytes_written_total = js.bytes_written_total.load(Ordering::Relaxed);
            snap.journal_batches_total = js.batches_total.load(Ordering::Relaxed);
            snap.journal_inflight_io = js.inflight_io.load(Ordering::Relaxed);
            snap.journal_used_bytes = js.used_bytes.load(Ordering::Relaxed);
            snap.journal_capacity_bytes = js.capacity_bytes.load(Ordering::Relaxed);
            snap.journal_sync_duration_us_max = js.sync_duration_us_max.load(Ordering::Relaxed);
            snap.journal_reclaim_triggers_total = js.reclaim_triggers_total.load(Ordering::Relaxed);
        }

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
                let role = stream.view();
                let epoch = role.epoch;
                if role.is_epoch_sealed(epoch) || self.is_epoch_sealed(*k, epoch) {
                    return None;
                }
                let replica = role.primary_replica_at(epoch)?;
                let is_unreplicated_no_journal =
                    replica.is_standalone() && !role.storage_class.uses_journal();
                let (extent_id, committed_offset) =
                    stream.mutable_extent_quorum_progress(epoch, is_unreplicated_no_journal)?;
                if role.storage_class.uses_journal() && self.init_pending(*k, epoch, extent_id) {
                    return None;
                }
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
        let guard = self.streams.pin();
        for (stream_id, stream) in guard.iter() {
            let view = stream.view();
            let epoch = view.epoch;
            if !view.is_epoch_sealed(epoch)
                && !self.is_epoch_sealed(*stream_id, epoch)
                && view.primary_replica_at(epoch).is_some()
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
                    let producer_state = stream
                        .cached_sealed_producer_state(sealed_extent_id, end_offset)
                        .flatten();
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
    ///
    /// Pre-checks each stream lock-free via [`Stream::has_expired_flushed_extent`]
    /// (0 ns for active/unexpired streams) and routes actual evictions through
    /// each candidate stream's single-writer `in_flight` pipeline.
    pub async fn evict_expired_flushed_extents(&self) -> usize {
        if self.flushed_cache_ttl.is_zero() {
            return 0;
        }
        let now = std::time::Instant::now();
        let candidates: Vec<Arc<Stream>> = {
            let guard = self.streams.pin();
            guard
                .iter()
                .filter(|(_, stream)| {
                    stream.has_expired_flushed_extent(self.flushed_cache_ttl, now)
                })
                .map(|(_, stream)| Arc::clone(stream))
                .collect()
        };
        let ttl = self.flushed_cache_ttl;
        let mut total = 0usize;
        for stream in candidates {
            total += self
                .submit_stream_op_inline(
                    &stream,
                    |state| stream.evict_expired_flushed_extents_with_state(state, ttl),
                    |reply| StreamOps::EvictExpiredFlushed { ttl, reply },
                )
                .await
                .unwrap_or(0);
        }
        total
    }

    /// Run outside append ownership. Never hold a map guard across an await.
    pub(crate) async fn reclaim_spares(&self) {
        if !self.arena_budget.take_reclaim_request() {
            return;
        }
        let streams: Vec<_> = self
            .streams
            .pin()
            .iter()
            .filter(|(_, stream)| stream.has_spares())
            .map(|(_, stream)| Arc::clone(stream))
            .collect();
        for stream in streams {
            self.submit_stream_op_inline(
                &stream,
                |state| stream.release_spares(state),
                |reply| StreamOps::ReleaseSpares { reply },
            )
            .await;
        }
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
                    VariableHeader::ForwardBatch { .. } => {
                        self.handle_forward_batch_frame(frame).await
                    }
                    VariableHeader::ForwardInitExtent { .. } => {
                        self.handle_forward_init_extent(frame).await;
                        None // fire-and-forget, no response
                    }
                    VariableHeader::ForwardChecksum { .. } => {
                        self.handle_forward_checksum(frame).await;
                        None // fire-and-forget, no response
                    }
                    VariableHeader::ForwardFlushed { .. } => {
                        Some(self.handle_forward_flushed(frame).await)
                    }
                    _ => self.handle_forward(frame).await,
                }
            }
            Opcode::Read => Some(self.handle_read(frame).await),
            Opcode::QueryOffset => Some(self.handle_query_offset(frame)),
            Opcode::LookupTimestamp => Some(self.handle_lookup_timestamp(frame).await),
            Opcode::SealExtentNode => match &frame.variable_header {
                VariableHeader::SealExtentNodeCommit { .. } => {
                    Some(self.handle_seal_commit(frame).await)
                }
                _ => Some(self.handle_seal(frame).await),
            },
            Opcode::RegisterExtent => Some(self.handle_register_extent(frame).await),
            Opcode::Connect => Some(Frame::new(
                VariableHeader::ConnectAck {
                    request_id: frame.request_id(),
                },
                None,
            )),
            Opcode::Heartbeat => Some(Frame::new(
                VariableHeader::HeartbeatAck {
                    request_id: frame.request_id(),
                    arena_hints: Vec::new(),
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
        // Single, heterogeneous, or span-overflowing batches run per-frame.
        // Same-stream/same-epoch `Append` frames (including sequenced
        // idempotent Kafka batches) coalesce into one `ForwardBatch` via a
        // per-turn speculative producer overlay in `handle_append_batch_inner`.
        let first = &frames[0];
        if frames.len() == 1
            || frames.iter().any(|frame| {
                frame.opcode() != Opcode::Append
                    || frame.stream_id() != first.stream_id()
                    || frame.epoch() != first.epoch()
            })
            || frames
                .iter()
                .try_fold(0u32, |acc, frame| acc.checked_add(frame.offset_span()))
                .is_none()
        {
            let mut responses = Vec::new();
            let mut denied_streams: smallvec::SmallVec<[StreamId; 2]> = smallvec::SmallVec::new();
            for frame in frames {
                let sid = frame.stream_id();
                if denied_streams.contains(&sid) {
                    let err = {
                        let guard = self.streams.pin();
                        if let Some(stream) = guard.get(&sid) {
                            let epoch = if frame.epoch() == Epoch(0) {
                                stream.view().epoch
                            } else {
                                frame.epoch()
                            };
                            Self::admission_error(stream, frame.request_id(), epoch)
                        } else {
                            Frame::append_ack_error(
                                frame.request_id(),
                                sid,
                                frame.epoch(),
                                ExtentId(0),
                                ErrorCode::ResourceExhausted,
                                "downstream replication backpressure",
                            )
                        }
                    };
                    if let Some(tx) = response_tx {
                        let _ = tx.try_send(err);
                    } else {
                        responses.push(err);
                    }
                    continue;
                }
                let (resp, outcome) = self
                    .handle_append_with_outcome(frame.clone(), response_tx)
                    .await;
                if let Some(response) = resp {
                    responses.push(response);
                }
                if outcome == append::AppendOutcome::DownstreamDenied {
                    denied_streams.push(sid);
                }
            }
            return responses;
        }
        self.handle_append_batch_inner(frames, response_tx).await
    }

    async fn handle_forward_batch(&self, frames: &[Frame]) -> Option<Frame> {
        self.handle_forward_batch(frames).await
    }
}
