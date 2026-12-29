use std::collections::HashSet;
use std::sync::atomic::Ordering;

use common::errors::{InternalSnafu, StorageError, UnknownStreamSnafu};
use common::types::{
    Epoch, EpochTransitionEventInfo, EpochTransitionInfo, ErrorCode, ExtentId, ExtentPolicy,
    StreamConfig, StreamId,
};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::StreamManagerStore;
use super::stream_gate::StreamPermit;
use crate::metadata::{
    ActivationState, EpochBootstrap, EpochTransitionRow, ExtentTarget, InitialExtentAllocation,
    Phase2State, SealedExtentSpan, StreamRow, TransitionKind,
};

/// Pre-planned `Epoch(0)` placement computed from a shared wave
/// [`AllocationSnapshot`] inside [`StreamManagerStore::reconcile_sweep`].
pub(super) struct PreplannedInitialPlacement {
    pub(super) stream_row: StreamRow,
    pub(super) replicas: Vec<(String, u8)>,
}

/// Work item prepared for a single [`StreamManagerStore::reconcile_sweep`] wave.
enum SweepItem {
    /// Terminal-activation row (`Ready`, `NotApplicable`, or `Superseded`) with
    /// pending Phase 2 commit delivery; does not acquire `StreamGate`.
    Phase2(EpochTransitionRow),
    /// `ActivationState::Pending` row whose non-blocking `StreamPermit` has
    /// already been acquired prior to wave pre-planning so busy streams never
    /// consume `AllocationSnapshot::primary_counts`.
    Activation {
        row: EpochTransitionRow,
        permit: StreamPermit,
        preplanned: Option<PreplannedInitialPlacement>,
    },
}

/// In-memory registration inputs carried directly from an atomic allocation
/// (`create_stream` / `bump_epoch_*`) into
/// [`StreamManagerStore::drive_transition_locked`], bypassing redundant
/// metadata reads before `RegisterExtent`.
pub(super) struct RegInputs {
    pub config: StreamConfig,
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub replicas: Vec<(String, u8)>,
    pub bootstrap: EpochBootstrap,
}

/// How far one `drive_transition_locked` call progressed.
#[derive(Debug)]
pub enum DriveOutcome {
    /// Activation reached a terminal-for-writes state (`Ready`, or
    /// `NotApplicable` for `SealOnly` rows). Phase 2 delivery has been spawned
    /// when the row's phase2 axis was `Pending`.
    Activated(EpochTransitionRow),
    /// Registration or initial placement failed; the row remains `Pending` with
    /// incremented `register_attempts` and recorded `last_error` for sweep retry.
    Failed { err: StorageError },
    /// The stream epoch advanced past this transition.
    Superseded(Epoch),
}

fn mark_row_ready_locally(row: &EpochTransitionRow) -> EpochTransitionRow {
    let mut ready = row.clone();
    ready.activation = ActivationState::Ready;
    ready.activation_version = ready.activation_version.saturating_add(1);
    ready.version = ready.version.saturating_add(1);
    ready.register_attempts = ready.register_attempts.saturating_add(1);
    ready.owner = None;
    ready.last_error = None;
    ready
}

fn prev_epoch_of(row: &EpochTransitionRow) -> Option<Epoch> {
    match row.kind {
        TransitionKind::SealOnly => Some(row.epoch),
        TransitionKind::Advance => row.epoch.0.checked_sub(1).map(Epoch),
    }
}

type Admission = std::collections::HashMap<String, u64>;

fn window_cost(row: &StreamRow) -> u64 {
    if row.storage_class != common::types::StorageClass::Memory {
        return 0;
    }
    u64::from(row.min_extent_capacity) * u64::from(row.cache_extents)
}

fn excluded_nodes(remaining: &Admission, cost: u64) -> Vec<String> {
    remaining
        .iter()
        .filter(|(_, bytes)| **bytes < cost)
        .map(|(addr, _)| addr.clone())
        .collect()
}

impl StreamManagerStore {
    fn pick_initial_nodes(
        &self,
        snapshot: &mut crate::metadata::AllocationSnapshot,
        remaining: &mut Admission,
        row: &StreamRow,
    ) -> Result<Vec<crate::metadata::NodeRow>, StorageError> {
        let rf = usize::from(row.replication_factor);
        let cost = window_cost(row);
        let excluded = excluded_nodes(remaining, cost);
        // Allocator exclusions alone are best-effort in degraded clusters.
        // Require enough eligible nodes before it can fall back to all alive ENs.
        if !excluded.is_empty()
            && snapshot
                .alive_nodes
                .iter()
                .filter(|n| !excluded.contains(&n.addr))
                .count()
                < rf
        {
            return Err(common::errors::ResourceExhaustedSnafu {
                message: "insufficient replica capacity for Memory retention window",
            }
            .build());
        }
        let nodes = self.allocator.pick_from_snapshot_for_storage_class(
            snapshot,
            rf,
            rf,
            &excluded,
            row.storage_class,
        )?;
        for node in &nodes {
            if let Some(bytes) = remaining.get_mut(&node.addr) {
                *bytes = bytes.saturating_sub(cost);
            }
        }
        Ok(nodes)
    }

    fn admission_snapshot(&self) -> Admission {
        self.arena_reports
            .lock()
            .iter()
            .filter(|(_, (at, _))| at.elapsed() < std::time::Duration::from_secs(30))
            .map(|(addr, (_, report))| (addr.clone(), report.remaining()))
            .collect()
    }

    /// Register all replicas for a `Pending` transition, loading stream/replica/extent
    /// metadata when the caller did not supply in-memory `RegInputs`.
    async fn register_transition_replicas(
        &self,
        row: &EpochTransitionRow,
    ) -> Result<(), StorageError> {
        let replicas = self.store.get_replicas(row.stream_id, row.epoch).await?;
        if replicas.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no replicas found for transition stream {} epoch {}",
                    row.stream_id, row.epoch
                ),
            }
            .build());
        }
        let stream_row = self.store.get_stream(row.stream_id).await?.ok_or_else(|| {
            InternalSnafu {
                message: format!(
                    "stream {} not found during transition registration",
                    row.stream_id
                ),
            }
            .build()
        })?;
        let ext = self
            .store
            .get_latest_extent_at_epoch(row.stream_id, row.epoch)
            .await?
            .ok_or_else(|| {
                InternalSnafu {
                    message: format!(
                        "no extent at epoch {} for stream {} transition registration",
                        row.epoch, row.stream_id
                    ),
                }
                .build()
            })?;
        let replica_pairs: Vec<(String, u8)> = replicas
            .iter()
            .map(|r| (r.node_addr.clone(), r.role))
            .collect();
        let config = StreamConfig {
            stream_id: row.stream_id,
            replication_factor: replica_pairs.len() as u8,
            epoch: row.epoch,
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
        let new_extent = row.new_extent_id.unwrap_or(ext.extent_id);
        self.register_epoch_replicas(config, new_extent, ext.start_offset, &replica_pairs)
            .await
    }

    /// Drive only the activation axis of a transition while holding `StreamPermit`.
    /// Because `StreamGate` serializes all mutating stream operations on this Leader,
    /// no intra-SM claim/lease contention exists; metadata CAS guards remain strictly
    /// for cross-crash / leadership-handoff safety.
    async fn drive_activation_locked(
        &self,
        permit: &StreamPermit,
        row: &EpochTransitionRow,
        reg_inputs: Option<RegInputs>,
        preplanned: Option<PreplannedInitialPlacement>,
        actor: &str,
    ) -> Result<DriveOutcome, StorageError> {
        debug_assert_eq!(permit.stream_id(), row.stream_id);
        match row.activation {
            ActivationState::Ready | ActivationState::NotApplicable => {
                return Ok(DriveOutcome::Activated(row.clone()));
            }
            ActivationState::Superseded => {
                let latest = self.store.get_stream_epoch(row.stream_id).await?;
                return Ok(DriveOutcome::Superseded(latest));
            }
            ActivationState::Pending => {}
        }

        // Declarative stream creation: Epoch(0) with no extent yet. Reconciler
        // picks initial replicas via Allocator (or reuses wave pre-planned picks
        // when none of the planned replicas has since become suspect), atomically
        // allocates Epoch(1) + ExtentId(1), and immediately drives Epoch(1)
        // registration under `permit`.
        if row.epoch == Epoch(0) && row.new_extent_id.is_none() {
            let preplanned = preplanned.filter(|plan| {
                !plan
                    .replicas
                    .iter()
                    .any(|(addr, _)| self.is_node_suspect(addr))
            });
            let (stream_row, replicas) = match preplanned {
                Some(plan) => (plan.stream_row, plan.replicas),
                None => {
                    let Some(stream_row) = self.store.get_stream(row.stream_id).await? else {
                        return Err(UnknownStreamSnafu {
                            stream_id: row.stream_id,
                        }
                        .build());
                    };
                    let mut snapshot = self.store.get_allocation_snapshot().await?;
                    let mut admission = self.admission_snapshot();
                    let nodes =
                        match self.pick_initial_nodes(&mut snapshot, &mut admission, &stream_row) {
                            Ok(n) => n,
                            Err(e) => {
                                let _ = self
                                    .store
                                    .record_activation_failure(
                                        row,
                                        &e.to_string(),
                                        "placement_failed",
                                        actor,
                                    )
                                    .await;
                                return Ok(DriveOutcome::Failed { err: e });
                            }
                        };
                    let replicas: Vec<(String, u8)> = nodes
                        .iter()
                        .enumerate()
                        .map(|(i, n)| (n.addr.clone(), i as u8))
                        .collect();
                    (stream_row, replicas)
                }
            };

            match self
                .store
                .allocate_initial_extent(row.stream_id, &replicas)
                .await?
            {
                InitialExtentAllocation::AlreadyAllocated { current_epoch } => {
                    let _ = self
                        .store
                        .supersede_activation(row, "initial_extent_allocated", actor)
                        .await;
                    return Ok(DriveOutcome::Superseded(current_epoch));
                }
                InitialExtentAllocation::Allocated {
                    epoch,
                    extent_id,
                    allocated,
                } => {
                    let config = StreamConfig {
                        stream_id: row.stream_id,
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
                    let inp = RegInputs {
                        config,
                        extent_id,
                        start_offset: 0,
                        replicas,
                        bootstrap: allocated.bootstrap,
                    };
                    return self
                        .drive_allocated_activation_locked(
                            permit,
                            &allocated.transition,
                            Some(inp),
                            actor,
                        )
                        .await;
                }
            }
        }

        self.drive_allocated_activation_locked(permit, row, reg_inputs, actor)
            .await
    }

    async fn drive_allocated_activation_locked(
        &self,
        permit: &StreamPermit,
        row: &EpochTransitionRow,
        reg_inputs: Option<RegInputs>,
        actor: &str,
    ) -> Result<DriveOutcome, StorageError> {
        debug_assert_eq!(permit.stream_id(), row.stream_id);
        let reg_res = match reg_inputs {
            Some(inp) => {
                self.register_epoch_replicas_with_bootstrap(
                    inp.config,
                    inp.extent_id,
                    inp.start_offset,
                    &inp.replicas,
                    Some(inp.bootstrap),
                )
                .await
            }
            None => self.register_transition_replicas(row).await,
        };

        match reg_res {
            Ok(()) => {
                if self.store.mark_ready_if_current(row).await? {
                    info!(
                        "epoch transition ready: stream {} epoch {} kind {:?} extent {:?} actor={}",
                        row.stream_id, row.epoch, row.kind, row.new_extent_id, actor
                    );
                    return Ok(DriveOutcome::Activated(mark_row_ready_locally(row)));
                }
                // Cross-handoff or pre-gate sweep CAS miss: re-read authoritative state.
                self.metrics
                    .epoch_transition_cas_miss_activation_total
                    .fetch_add(1, Ordering::Relaxed);
                if let Some(after) = self
                    .store
                    .get_transition(row.stream_id, row.epoch, row.kind)
                    .await?
                {
                    if after.is_ready() {
                        return Ok(DriveOutcome::Activated(after));
                    }
                    if after.activation == ActivationState::Superseded {
                        let latest = self.store.get_stream_epoch(row.stream_id).await?;
                        return Ok(DriveOutcome::Superseded(latest));
                    }
                    // Still Pending at a newer activation_version while our
                    // RegisterExtent already ACKed on all replicas: complete
                    // Ready flip against the fresh version.
                    if after.activation == ActivationState::Pending
                        && self.store.mark_ready_if_current(&after).await?
                    {
                        info!(
                            "epoch transition ready (reconciled version): stream {} epoch {} kind {:?} extent {:?} actor={}",
                            after.stream_id, after.epoch, after.kind, after.new_extent_id, actor
                        );
                        return Ok(DriveOutcome::Activated(mark_row_ready_locally(&after)));
                    }
                }
                let latest = self.store.get_stream_epoch(row.stream_id).await?;
                if latest.0 > row.epoch.0 {
                    return Ok(DriveOutcome::Superseded(latest));
                }
                Ok(DriveOutcome::Failed {
                    err: InternalSnafu {
                        message: format!(
                            "mark_ready_if_current missed for stream {} epoch {}",
                            row.stream_id, row.epoch
                        ),
                    }
                    .build(),
                })
            }
            Err(e) => {
                let latest = self.store.get_stream_epoch(row.stream_id).await?;
                if latest.0 > row.epoch.0 {
                    let _ = self
                        .store
                        .supersede_activation(row, "epoch_advanced", actor)
                        .await;
                    return Ok(DriveOutcome::Superseded(latest));
                }
                let recorded = self
                    .store
                    .record_activation_failure(row, &e.to_string(), "register_failed", actor)
                    .await?;
                if !recorded {
                    self.metrics
                        .epoch_transition_cas_miss_activation_total
                        .fetch_add(1, Ordering::Relaxed);
                    if let Some(after) = self
                        .store
                        .get_transition(row.stream_id, row.epoch, row.kind)
                        .await?
                    {
                        if after.is_ready() {
                            return Ok(DriveOutcome::Activated(after));
                        }
                        if after.activation == ActivationState::Superseded {
                            let cur = self.store.get_stream_epoch(row.stream_id).await?;
                            return Ok(DriveOutcome::Superseded(cur));
                        }
                    }
                }
                Ok(DriveOutcome::Failed { err: e })
            }
        }
    }

    /// Spawn detached Phase 2 delivery for a transition whose activation is
    /// terminal and whose phase2 axis is `Pending`.
    fn spawn_phase2_for_transition(&self, row: &EpochTransitionRow) {
        let (Some(prev_eid), Some(prev_epoch), Some(start), Some(end)) = (
            row.prev_extent_id,
            prev_epoch_of(row),
            row.prev_start_offset,
            row.prev_end_offset,
        ) else {
            return;
        };
        self.metrics
            .epoch_transition_phase2_spawned_total
            .fetch_add(1, Ordering::Relaxed);
        self.spawn_seal_phase2_commits(&[], row.stream_id, prev_eid, prev_epoch, start, end);
    }

    /// Whether clients can already be routed to a successor at or after this
    /// row's epoch. `SealCommit` deactivates the predecessor primary's ack
    /// queue and fails its blocked appends with `NotPrimary`; those appends
    /// only avoid a redundant `sm.seal()` when `DescribeStream` already
    /// returns the successor epoch.
    async fn successor_visible(&self, row: &EpochTransitionRow) -> bool {
        if row.kind == TransitionKind::SealOnly || row.is_ready() {
            return true;
        }
        match self.store.get_stream_epoch(row.stream_id).await {
            Ok(latest) if latest.0 > row.epoch.0 => self
                .store
                .is_epoch_ready(row.stream_id, latest)
                .await
                .unwrap_or(false),
            _ => false,
        }
    }

    async fn maybe_spawn_phase2(&self, row: &EpochTransitionRow) {
        if row.phase2 == Phase2State::Pending && self.successor_visible(row).await {
            self.spawn_phase2_for_transition(row);
        }
    }

    /// Best-effort: spawn Phase 2 owned by any superseded predecessor (or
    /// earlier `SealOnly` row) of a just-`Ready` epoch. Runs detached on a
    /// background task so predecessor sweeps never add latency to the active
    /// seal/create response path.
    fn spawn_ready_predecessor_phase2_bg(&self, ready_row: &EpochTransitionRow) {
        let store = self.store.clone();
        let pool = self.en_pool.clone();
        let metrics = self.metrics.clone();
        let stream_id = ready_row.stream_id;
        let ready_epoch = ready_row.epoch;
        let ready_id = ready_row.id;
        tokio::spawn(async move {
            if let Ok(pending) = store
                .list_pending_phase2_up_to_epoch(stream_id, ready_epoch)
                .await
            {
                for owner in pending {
                    if owner.id != ready_id
                        && owner.phase2 == Phase2State::Pending
                        && let (Some(prev_eid), Some(prev_epoch), Some(start), Some(end)) = (
                            owner.prev_extent_id,
                            prev_epoch_of(&owner),
                            owner.prev_start_offset,
                            owner.prev_end_offset,
                        )
                    {
                        metrics
                            .epoch_transition_phase2_spawned_total
                            .fetch_add(1, Ordering::Relaxed);
                        let st = store.clone();
                        let ep = pool.clone();
                        let mt = metrics.clone();
                        tokio::spawn(async move {
                            if Self::deliver_seal_phase2_commits(
                                st,
                                ep,
                                owner.stream_id,
                                prev_eid,
                                prev_epoch,
                                start,
                                end,
                            )
                            .await
                            {
                                mt.epoch_transition_phase2_completed_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        });
                    }
                }
            }
        });
    }

    /// Drive one awaited Phase 2 delivery attempt for a transition (sweep path).
    pub async fn drive_phase2_attempt(&self, row: &EpochTransitionRow) -> bool {
        if row.phase2 != Phase2State::Pending {
            return true;
        }
        let (Some(prev_eid), Some(prev_epoch), Some(start), Some(end)) = (
            row.prev_extent_id,
            prev_epoch_of(row),
            row.prev_start_offset,
            row.prev_end_offset,
        ) else {
            warn!(
                "epoch transition phase2 has no seal point: stream {} epoch {} kind {:?}; leaving Pending",
                row.stream_id, row.epoch, row.kind
            );
            return false;
        };
        let span = SealedExtentSpan {
            stream_id: row.stream_id,
            extent_id: prev_eid,
            epoch: prev_epoch,
            start_offset: start,
            end_offset: end,
        };
        let completed = Self::deliver_seal_phase2_commits_with_attempts(
            self.store.clone(),
            self.en_pool.clone(),
            span,
            1,
        )
        .await;
        if completed {
            self.metrics
                .epoch_transition_phase2_completed_total
                .fetch_add(1, Ordering::Relaxed);
            return true;
        }
        if let Ok(Some(fresh)) = self
            .store
            .get_transition(row.stream_id, row.epoch, row.kind)
            .await
            && fresh.phase2 == Phase2State::Pending
            && let Ok(false) = self
                .store
                .note_phase2_failure(&fresh, "phase2 delivery incomplete")
                .await
        {
            self.metrics
                .epoch_transition_cas_miss_phase2_total
                .fetch_add(1, Ordering::Relaxed);
        }
        false
    }

    /// Drive a transition under `StreamPermit`: activation first, then spawn
    /// Phase 2 delivery once a successor epoch is client-visible.
    pub(super) async fn drive_transition_locked(
        &self,
        permit: &StreamPermit,
        row: &EpochTransitionRow,
        reg_inputs: Option<RegInputs>,
        actor: &str,
    ) -> Result<DriveOutcome, StorageError> {
        self.drive_transition_with_plan_locked(permit, row, reg_inputs, None, actor)
            .await
    }

    pub(super) async fn drive_transition_with_plan_locked(
        &self,
        permit: &StreamPermit,
        row: &EpochTransitionRow,
        reg_inputs: Option<RegInputs>,
        preplanned: Option<PreplannedInitialPlacement>,
        actor: &str,
    ) -> Result<DriveOutcome, StorageError> {
        let outcome = match self
            .drive_activation_locked(permit, row, reg_inputs, preplanned, actor)
            .await
        {
            Ok(o) => o,
            Err(e) => {
                if let Ok(Some(fresh)) = self
                    .store
                    .get_transition(row.stream_id, row.epoch, row.kind)
                    .await
                {
                    self.maybe_spawn_phase2(&fresh).await;
                }
                return Err(e);
            }
        };
        match &outcome {
            DriveOutcome::Activated(ready_row) => {
                self.metrics
                    .epoch_transition_drives_activated_total
                    .fetch_add(1, Ordering::Relaxed);
                if ready_row.phase2 == Phase2State::Pending {
                    self.spawn_phase2_for_transition(ready_row);
                }
                if ready_row.is_ready() {
                    self.spawn_ready_predecessor_phase2_bg(ready_row);
                }
            }
            DriveOutcome::Failed { .. } => {
                self.metrics
                    .epoch_transition_drives_failed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
            DriveOutcome::Superseded(_) => {
                self.metrics
                    .epoch_transition_drives_superseded_total
                    .fetch_add(1, Ordering::Relaxed);
                if let Ok(Some(fresh)) = self
                    .store
                    .get_transition(row.stream_id, row.epoch, row.kind)
                    .await
                {
                    self.maybe_spawn_phase2(&fresh).await;
                    if fresh.is_ready() {
                        self.spawn_ready_predecessor_phase2_bg(&fresh);
                    }
                }
            }
        }
        Ok(outcome)
    }

    /// Sweep non-terminal transitions least-recently-updated first (`ORDER BY updated_at ASC`).
    ///
    /// Protected by a single-flight turnstile (`sweep_guard.try_lock()`) so
    /// overlapping callers (`spawn_transition_loop`, `reconcile_failures_and_transitions`,
    /// `reconcile_on_startup`) never double-drive Phase 2 rows, split wave
    /// balancing, or exceed DB pool headroom. Uses non-blocking
    /// `StreamGate::try_acquire` per stream prior to pre-planning so active
    /// `seal` RPCs are skipped without consuming `AllocationSnapshot` counts.
    pub async fn reconcile_sweep(&self, limit: u32) -> Result<usize, StorageError> {
        let Ok(sweep_guard) = self.sweep_guard.try_lock() else {
            self.sweep_rerun_requested.store(true, Ordering::SeqCst);
            // Dekker double-check: if the previous holder already dropped
            // `sweep_guard` and checked `sweep_rerun_requested == false` before
            // our store, re-arm `transition_wake` now so the wakeup is never lost.
            if let Ok(guard) = self.sweep_guard.try_lock() {
                drop(guard);
                if self.sweep_rerun_requested.swap(false, Ordering::SeqCst) {
                    self.transition_wake().notify_one();
                }
            }
            return Ok(0);
        };
        // Clear any stale rerun request captured before our `list_non_terminal_transitions`
        // snapshot; any caller bouncing *after* this point will re-set it to `true`.
        self.sweep_rerun_requested.store(false, Ordering::SeqCst);
        let result = self.reconcile_sweep_locked(limit).await;
        drop(sweep_guard);
        if self.sweep_rerun_requested.swap(false, Ordering::SeqCst) {
            self.transition_wake().notify_one();
        }
        result
    }

    async fn reconcile_sweep_locked(&self, limit: u32) -> Result<usize, StorageError> {
        let rows = self.store.list_non_terminal_transitions(limit).await?;
        let full_page = rows.len() >= limit as usize;
        const STUCK_THRESHOLD_SECS: i64 = 300;
        let (mut stuck_total, mut stuck_pending, mut stuck_phase2) = (0u64, 0u64, 0u64);
        for row in &rows {
            // Measure age from `created_at` (not `updated_at`) so periodic retry
            // failures (`record_activation_failure` bumping `updated_at`) never
            // mask a stream stuck unplaceable or unactivatable past the threshold.
            let created_age_secs = row.created_age_ms / 1000;
            if created_age_secs < STUCK_THRESHOLD_SECS {
                continue;
            }
            stuck_total += 1;
            if row.activation == ActivationState::Pending {
                stuck_pending += 1;
            }
            if row.phase2 == Phase2State::Pending {
                stuck_phase2 += 1;
            }
            warn!(
                "epoch transition stuck: stream {} epoch {} kind {:?} activation {:?} phase2 {:?} created_age={}s updated_age={}s attempts reg={} phase2={} last_error={:?}",
                row.stream_id,
                row.epoch,
                row.kind,
                row.activation,
                row.phase2,
                created_age_secs,
                row.updated_age_secs,
                row.register_attempts,
                row.phase2_attempts,
                row.last_error
            );
        }
        self.metrics
            .epoch_transition_stuck_total
            .store(stuck_total, Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_pending
            .store(stuck_pending, Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_phase2_pending
            .store(stuck_phase2, Ordering::Relaxed);

        // Deduplicate `ActivationState::Pending` rows by `stream_id`, keeping the
        // least-recently-updated row (`ORDER BY updated_at ASC`) so two activation
        // rows for the same stream never contend on `StreamGate` within one wave.
        // Terminal-activation rows with pending Phase 2 (`Superseded`/`Ready`/
        // `NotApplicable`) do not acquire `StreamGate` and must NEVER shadow a newer
        // `Pending` successor activation (e.g., superseded Epoch(2) waiting for
        // Epoch(3) to become Ready).
        //
        // Acquire non-blocking `StreamPermit`s before wave pre-planning so streams
        // currently owned by another mutator are skipped without consuming
        // `AllocationSnapshot::primary_counts`.
        let mut seen_activation_streams = HashSet::with_capacity(rows.len());
        let mut items: Vec<Option<SweepItem>> = Vec::with_capacity(rows.len());
        for row in rows {
            if matches!(
                row.activation,
                ActivationState::NotApplicable
                    | ActivationState::Ready
                    | ActivationState::Superseded
            ) {
                if row.phase2 == Phase2State::Pending {
                    items.push(Some(SweepItem::Phase2(row)));
                }
                continue;
            }
            if row.activation != ActivationState::Pending {
                continue;
            }
            if !seen_activation_streams.insert(row.stream_id) {
                continue;
            }
            let Some(permit) = self.stream_gate.try_acquire(row.stream_id) else {
                continue;
            };
            items.push(Some(SweepItem::Activation {
                row,
                permit,
                preplanned: None,
            }));
        }

        // Pre-plan balanced Epoch(0) placements from a single AllocationSnapshot
        // so concurrent tasks in this wave spread Primaries evenly across nodes
        // while enabling OpenRaft WAL group-commit and MySQL pool pipelining.
        let epoch0_indices: Vec<usize> = items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| match item {
                Some(SweepItem::Activation { row, .. })
                    if row.epoch == Epoch(0) && row.new_extent_id.is_none() =>
                {
                    Some(i)
                }
                _ => None,
            })
            .collect();

        let mut sequential_fallback = false;
        if !epoch0_indices.is_empty() {
            match self.store.get_allocation_snapshot().await {
                Ok(mut snapshot) => {
                    let stream_rows = future::join_all(epoch0_indices.iter().map(|&i| {
                        let sid = match items[i].as_ref() {
                            Some(SweepItem::Activation { row, .. }) => row.stream_id,
                            _ => unreachable!(),
                        };
                        self.store.get_stream(sid)
                    }))
                    .await;

                    let mut admission = self.admission_snapshot();
                    for (idx, stream_res) in epoch0_indices.into_iter().zip(stream_rows) {
                        match stream_res {
                            Ok(Some(stream_row)) => {
                                match self.pick_initial_nodes(
                                    &mut snapshot,
                                    &mut admission,
                                    &stream_row,
                                ) {
                                    Ok(nodes) => {
                                        let replicas = nodes
                                            .into_iter()
                                            .enumerate()
                                            .map(|(role, n)| (n.addr, role as u8))
                                            .collect();
                                        if let Some(SweepItem::Activation { preplanned, .. }) =
                                            items[idx].as_mut()
                                        {
                                            *preplanned = Some(PreplannedInitialPlacement {
                                                stream_row,
                                                replicas,
                                            });
                                        }
                                    }
                                    Err(e @ StorageError::ResourceExhausted { .. }) => {
                                        // Preserve wave charges and rotate an unplaceable row out of the oldest page.
                                        if let Some(SweepItem::Activation { row, .. }) =
                                            items[idx].as_ref()
                                        {
                                            let _ = self
                                                .store
                                                .record_activation_failure(
                                                    row,
                                                    &e.to_string(),
                                                    "placement_failed",
                                                    "reconcile_sweep",
                                                )
                                                .await;
                                        }
                                        items[idx] = None;
                                    }
                                    Err(_) => {} // Use the normal sequential placement error path.
                                }
                            }
                            Ok(None) => {
                                // Stream deleted concurrently; leave for normal handling.
                            }
                            Err(e) => {
                                // Defer this stream to the next sweep instead of placing it
                                // uncoordinated alongside in-memory primary_counts reservations.
                                let sid = match items[idx].as_ref() {
                                    Some(SweepItem::Activation { row, .. }) => row.stream_id,
                                    _ => unreachable!(),
                                };
                                warn!(
                                    "reconcile_sweep: get_stream({sid}) failed during wave pre-planning (deferring): {e}"
                                );
                                items[idx] = None;
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        "reconcile_sweep: get_allocation_snapshot failed ({e}); driving wave sequentially to preserve primary balance"
                    );
                    sequential_fallback = true;
                }
            }
        }

        let ready_items: Vec<SweepItem> = items.into_iter().flatten().collect();
        let repaired = if sequential_fallback {
            let mut count = 0usize;
            for item in ready_items {
                if self.reconcile_sweep_item(item).await {
                    count += 1;
                }
            }
            count
        } else {
            let results = future::join_all(
                ready_items
                    .into_iter()
                    .map(|item| self.reconcile_sweep_item(item)),
            )
            .await;
            results.into_iter().filter(|ok| *ok).count()
        };

        // If the page was full and we made progress, re-wake the controller
        // immediately so burst stream creations (> `limit`) drain without waiting
        // for the next periodic tick (without busy-spinning when `repaired == 0`).
        if full_page && repaired > 0 {
            self.transition_wake().notify_one();
        }
        Ok(repaired)
    }

    async fn reconcile_sweep_item(&self, item: SweepItem) -> bool {
        let (row, permit, preplanned) = match item {
            // Terminal-activation rows with pending Phase 2 (`SealOnly`, `Ready`,
            // or `Superseded`): drive Phase 2 inline (one attempt) without needing
            // `StreamGate`, since Phase 2 only touches an already-sealed `prev_epoch`.
            SweepItem::Phase2(row) => {
                if self.successor_visible(&row).await && self.drive_phase2_attempt(&row).await {
                    self.metrics
                        .phase2_commits_repaired_total
                        .fetch_add(1, Ordering::Relaxed);
                    return true;
                }
                return false;
            }
            SweepItem::Activation {
                row,
                permit,
                preplanned,
            } => (row, permit, preplanned),
        };

        // Re-read under `permit` so we never act on a stale snapshot taken
        // before the prior mutator completed.
        let Ok(Some(fresh)) = self
            .store
            .get_transition(row.stream_id, row.epoch, row.kind)
            .await
        else {
            return false;
        };
        if fresh.activation != ActivationState::Pending {
            return false;
        }

        // Never activate an unready epoch onto a Draining or Dead replica set —
        // supersede it onto surviving Alive nodes instead, and never fall back
        // to registering the unhealthy placement if replacement cannot proceed.
        // Skip for Epoch(0) declarative specs (which have no replicas yet and
        // are placed by `drive_transition_with_plan_locked`).
        if fresh.kind == TransitionKind::Advance && fresh.epoch.0 >= 1 {
            let has_draining = self
                .store
                .has_draining_replica(fresh.stream_id, fresh.epoch)
                .await
                .unwrap_or(false);
            let replicas_with_liveness = self
                .store
                .get_replicas_with_liveness(fresh.stream_id, fresh.epoch)
                .await
                .unwrap_or_default();
            let has_dead = replicas_with_liveness.iter().any(|r| !r.is_alive);
            if has_draining || has_dead {
                let replace_res = match self
                    .store
                    .get_latest_extent_at_epoch(fresh.stream_id, fresh.epoch)
                    .await
                {
                    Ok(Some(ext)) => {
                        self.try_replace_unready_epoch_locked(
                            &permit,
                            fresh.stream_id,
                            fresh.epoch,
                            ext.extent_id,
                            ext.start_offset,
                        )
                        .await
                    }
                    Ok(None) => Ok(None),
                    Err(e) => Err(e),
                };
                return match replace_res {
                    Ok(Some(_)) => true,
                    Ok(None) => false,
                    Err(e) => {
                        warn!(
                            "reconcile_sweep: cannot replace unready stream {} epoch {} on draining/dead replica(s): {e}",
                            fresh.stream_id, fresh.epoch
                        );
                        let _ = self
                            .store
                            .record_activation_failure(
                                &fresh,
                                &e.to_string(),
                                "replacement_failed",
                                "reconcile_sweep",
                            )
                            .await;
                        false
                    }
                };
            }

            // If all replicas are still marked Alive but one or more failed a
            // recent RPC (`Suspect`), proactively replace onto a distinct
            // non-suspect replica set when healthy alternatives exist; otherwise
            // fall through and retry RegisterExtent without churning epochs.
            let suspect_addrs: Vec<String> = replicas_with_liveness
                .iter()
                .filter(|r| self.is_node_suspect(&r.node_addr))
                .map(|r| r.node_addr.clone())
                .collect();
            if !suspect_addrs.is_empty()
                && let Ok(Some(ext)) = self
                    .store
                    .get_latest_extent_at_epoch(fresh.stream_id, fresh.epoch)
                    .await
            {
                match self
                    .try_replace_unready_epoch_excluding_locked(
                        &permit,
                        ExtentTarget {
                            stream_id: fresh.stream_id,
                            extent_id: ext.extent_id,
                            start_offset: ext.start_offset,
                            epoch: fresh.epoch,
                        },
                        &suspect_addrs,
                        true,
                    )
                    .await
                {
                    Ok(Some(_)) => return true,
                    Ok(None) => {}
                    Err(e) => {
                        warn!(
                            "reconcile_sweep: suspect replacement unavailable for stream {} epoch {} (retrying current replicas): {e}",
                            fresh.stream_id, fresh.epoch
                        );
                    }
                }
            }
        }

        match self
            .drive_transition_with_plan_locked(&permit, &fresh, None, preplanned, "reconcile_sweep")
            .await
        {
            Ok(DriveOutcome::Activated(activated)) => activated.is_ready(),
            Ok(DriveOutcome::Superseded(_)) => true,
            Ok(DriveOutcome::Failed { err: e, .. }) => {
                warn!(
                    "reconcile_sweep: transition stream {} epoch {} kind {:?} still not ready: {e}",
                    fresh.stream_id, fresh.epoch, fresh.kind
                );
                false
            }
            Err(e) => {
                warn!(
                    "reconcile_sweep: transition stream {} epoch {} kind {:?} drive error: {e}",
                    fresh.stream_id, fresh.epoch, fresh.kind
                );
                false
            }
        }
    }

    fn primary_addr_for_transition(replicas: &[crate::metadata::StreamReplicaRow]) -> String {
        replicas
            .iter()
            .find(|r| r.role == 0)
            .map(|r| r.node_addr.clone())
            .unwrap_or_default()
    }

    /// Ensure `epoch`'s `Advance` transition is `Ready` (driving it if `Pending`),
    /// following supersession to newer epochs. Acquires `StreamGate` for `stream_id`.
    pub async fn ensure_epoch_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        let permit = self.stream_gate.acquire(stream_id).await;
        self.ensure_epoch_ready_locked(&permit, stream_id, epoch)
            .await
    }

    /// Locked variant of [`Self::ensure_epoch_ready`] when caller already
    /// holds `StreamPermit` for `stream_id`.
    pub(super) async fn ensure_epoch_ready_locked(
        &self,
        permit: &StreamPermit,
        stream_id: StreamId,
        mut epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        for _ in 0..8 {
            let row = self.store.get_advance_transition(stream_id, epoch).await?;
            match row {
                Some(row) if row.is_ready() => {
                    self.spawn_ready_predecessor_phase2_bg(&row);
                    let replicas = self.store.get_replicas(stream_id, epoch).await?;
                    return Ok((epoch, Self::primary_addr_for_transition(&replicas)));
                }
                Some(row) if row.activation == ActivationState::Superseded => {
                    epoch = self.store.get_stream_epoch(stream_id).await?;
                }
                Some(row) => {
                    match self
                        .drive_transition_locked(permit, &row, None, "ensure_epoch_ready")
                        .await?
                    {
                        DriveOutcome::Activated(activated) => {
                            let effective = activated.epoch;
                            let replicas = self.store.get_replicas(stream_id, effective).await?;
                            return Ok((effective, Self::primary_addr_for_transition(&replicas)));
                        }
                        DriveOutcome::Superseded(latest) => {
                            epoch = latest;
                        }
                        DriveOutcome::Failed { err: e, .. } => return Err(e),
                    }
                }
                None => {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > epoch.0 {
                        epoch = latest;
                        continue;
                    }
                    let replicas = self.store.get_replicas(stream_id, epoch).await?;
                    return Ok((epoch, Self::primary_addr_for_transition(&replicas)));
                }
            }
        }
        Err(InternalSnafu {
            message: format!(
                "stream {stream_id} epoch {epoch} transition did not converge to Ready"
            ),
        }
        .build())
    }

    /// `DescribeTransitions`: return a stream's persisted epoch-transition
    /// rows (newest first) with their event timelines for diagnosis.
    pub(crate) async fn handle_describe_transitions(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, limit) = match &frame.variable_header {
            VariableHeader::DescribeTransitions {
                request_id,
                stream_id,
                limit,
            } => (*request_id, *stream_id, *limit),
            _ => {
                return Frame::describe_transitions_resp_error(
                    frame.request_id(),
                    frame.stream_id(),
                    ErrorCode::InternalError,
                    "invalid DescribeTransitions frame",
                );
            }
        };
        let limit = if limit == 0 { 10 } else { limit.min(100) };
        let rows = match self
            .store
            .list_transitions_for_stream(stream_id, limit)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                warn!("describe_transitions for stream {stream_id} failed: {e}");
                return Frame::describe_transitions_resp_error(
                    request_id,
                    stream_id,
                    e.wire_error_code(),
                    &format!("describe_transitions: {e}"),
                );
            }
        };
        let mut transitions = Vec::with_capacity(rows.len());
        for row in rows {
            let events = self
                .store
                .get_transition_events(stream_id, row.epoch, row.kind, 20)
                .await
                .unwrap_or_default()
                .into_iter()
                .map(|ev| EpochTransitionEventInfo {
                    axis: format!("{:?}", ev.axis),
                    from_state: state_name(ev.axis, ev.from_state),
                    to_state: state_name(ev.axis, ev.to_state),
                    reason: ev.reason,
                    actor: ev.actor,
                    age_secs: ev.created_age_secs,
                })
                .collect();
            transitions.push(EpochTransitionInfo {
                stream_id: row.stream_id.0,
                epoch: row.epoch.0,
                kind: format!("{:?}", row.kind),
                activation: format!("{:?}", row.activation),
                phase2: format!("{:?}", row.phase2),
                prev_extent_id: row.prev_extent_id.map(|e| e.0),
                prev_start_offset: row.prev_start_offset,
                prev_end_offset: row.prev_end_offset,
                new_extent_id: row.new_extent_id.map(|e| e.0),
                register_attempts: row.register_attempts,
                phase2_attempts: row.phase2_attempts,
                last_error: row.last_error,
                owner: row.owner,
                version: row.version,
                updated_age_secs: row.updated_age_secs,
                events,
            });
        }
        Frame::new(
            VariableHeader::DescribeTransitionsResp {
                request_id,
                stream_id,
                transitions,
            },
            None,
        )
    }
}

fn state_name(axis: crate::metadata::TransitionAxis, v: u8) -> String {
    use crate::metadata::{ActivationState, Phase2State, TransitionAxis};
    match axis {
        TransitionAxis::Activation => ActivationState::from_u8(v)
            .map(|s| format!("{s:?}"))
            .unwrap_or_else(|| format!("Unknown({v})")),
        TransitionAxis::Phase2 => Phase2State::from_u8(v)
            .map(|s| format!("{s:?}"))
            .unwrap_or_else(|| format!("Unknown({v})")),
    }
}
