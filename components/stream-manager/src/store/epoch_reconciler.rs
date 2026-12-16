use std::time::{Duration, Instant};

use common::errors::{InternalSnafu, StorageError};
use common::types::{
    Epoch, EpochTransitionEventInfo, EpochTransitionInfo, ErrorCode, ExtentId, ExtentPolicy,
    StreamConfig, StreamId,
};
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::StreamManagerStore;
use crate::metadata::{
    ActivationState, EpochBootstrap, EpochTransitionRow, Phase2State, TransitionKind,
};

/// In-memory registration inputs carried directly from an atomic `*_claimed`
/// allocation (`create_stream` / `bump_epoch_*`) into
/// [`StreamManagerStore::drive_preclaimed_transition_until`], bypassing all
/// redundant metadata reads before `RegisterExtent`.
pub(super) struct PreclaimedRegInputs {
    pub config: StreamConfig,
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub replicas: Vec<(String, u8)>,
    pub bootstrap: EpochBootstrap,
}

fn mark_row_ready_locally(claimed: &EpochTransitionRow) -> EpochTransitionRow {
    let mut ready = claimed.clone();
    ready.activation = ActivationState::Ready;
    ready.activation_version = ready.activation_version.saturating_add(1);
    ready.version = ready.version.saturating_add(1);
    ready.owner = None;
    ready.last_error = None;
    ready
}

/// How far one `drive_transition` call progressed.
#[derive(Debug)]
pub enum DriveOutcome {
    /// Activation reached a terminal-for-writes state (`Ready`, or
    /// `NotApplicable` for SealOnly rows). Phase 2 delivery has been spawned
    /// when the row's phase2 axis was `Pending`.
    Activated(EpochTransitionRow),
    /// Registration failed; the row is back in `RegisterFailed` for retry.
    Failed(StorageError),
    /// The stream epoch advanced past this transition (winner/reallocation).
    Superseded(Epoch),
    /// Another concurrent driver holds a fresh `Registering` claim; try again later.
    Waiting,
}

/// GRACE period after which a `Registering` claim is considered abandoned.
/// The register RPC itself times out at 1 s, and stale-seal callers are bound
/// by the 2 s SM request timeout, so the lease must expire shortly after a
/// legitimate claim would have finished registering. The same window is the
/// minimum lifetime of a freshly allocated epoch: it gets one eager
/// registration attempt before it may be sealed/superseded again.
pub(super) const REGISTERING_LEASE_MS: i64 = 1200;

fn prev_epoch_of(row: &EpochTransitionRow) -> Option<Epoch> {
    match row.kind {
        TransitionKind::SealOnly => Some(row.epoch),
        TransitionKind::Advance => row.epoch.0.checked_sub(1).map(Epoch),
    }
}

impl StreamManagerStore {
    /// Register all replicas for a claimed transition and return the fresh
    /// stream config inputs. Replica set and extent are re-read from metadata
    /// so recovery drivers do not need the original seal call's locals.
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

    /// Drive only the activation axis of a transition: wait on a fresh claim
    /// until `deadline` (an already-past deadline returns `Waiting` at once,
    /// which is how the heartbeat sweep skips claims another driver owns),
    /// reclaim an expired one, claim + register + mark Ready otherwise.
    pub async fn drive_activation(
        &self,
        row: &EpochTransitionRow,
        actor: &str,
        deadline: Instant,
    ) -> Result<DriveOutcome, StorageError> {
        loop {
            let fresh = match self
                .store
                .get_transition(row.stream_id, row.epoch, row.kind)
                .await?
            {
                Some(f) => f,
                None => {
                    return Ok(DriveOutcome::Failed(
                        InternalSnafu {
                            message: format!(
                                "epoch transition row missing for stream {} epoch {} kind {:?}",
                                row.stream_id, row.epoch, row.kind
                            ),
                        }
                        .build(),
                    ));
                }
            };
            match fresh.activation {
                ActivationState::Ready | ActivationState::NotApplicable => {
                    return Ok(DriveOutcome::Activated(fresh));
                }
                ActivationState::Superseded => {
                    let latest = self.store.get_stream_epoch(fresh.stream_id).await?;
                    return Ok(DriveOutcome::Superseded(latest));
                }
                ActivationState::Registering => {
                    if fresh.lease_age_ms >= REGISTERING_LEASE_MS {
                        warn!(
                            "epoch transition lease expired: stream {} epoch {} kind {:?} owner {:?} age {}ms; reclaiming",
                            fresh.stream_id,
                            fresh.epoch,
                            fresh.kind,
                            fresh.owner,
                            fresh.lease_age_ms
                        );
                        if !self
                            .store
                            .fail_activation(
                                &fresh,
                                "register lease expired",
                                "lease_expired",
                                actor,
                            )
                            .await?
                        {
                            self.metrics
                                .epoch_transition_cas_miss_activation_total
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        }
                        continue;
                    }
                    if Instant::now() >= deadline {
                        return Ok(DriveOutcome::Waiting);
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                ActivationState::Allocated | ActivationState::RegisterFailed => {
                    let Some(claimed) = self.store.claim_activation(&fresh, actor).await? else {
                        // Lost the claim race; re-read and react to the winner.
                        self.metrics
                            .epoch_transition_cas_miss_activation_total
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if Instant::now() >= deadline {
                            return Ok(DriveOutcome::Waiting);
                        }
                        continue;
                    };
                    match self.register_transition_replicas(&claimed).await {
                        Ok(()) => {
                            if self.store.mark_ready_if_current(&claimed).await? {
                                info!(
                                    "epoch transition ready: stream {} epoch {} kind {:?} extent {:?} actor={}",
                                    claimed.stream_id,
                                    claimed.epoch,
                                    claimed.kind,
                                    claimed.new_extent_id,
                                    actor
                                );
                                return Ok(DriveOutcome::Activated(mark_row_ready_locally(
                                    &claimed,
                                )));
                            }
                            // CAS miss: another driver finished or superseded it.
                            self.metrics
                                .epoch_transition_cas_miss_activation_total
                                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if let Some(after) = self
                                .store
                                .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                                .await?
                            {
                                if after.is_ready() {
                                    return Ok(DriveOutcome::Activated(after));
                                }
                                if after.activation == ActivationState::Superseded {
                                    let latest =
                                        self.store.get_stream_epoch(claimed.stream_id).await?;
                                    return Ok(DriveOutcome::Superseded(latest));
                                }
                            }
                            if Instant::now() >= deadline {
                                return Ok(DriveOutcome::Waiting);
                            }
                        }
                        Err(e) => {
                            if let Some(after) = self
                                .store
                                .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                                .await?
                                && after.is_ready()
                            {
                                return Ok(DriveOutcome::Activated(after));
                            }
                            let latest = self.store.get_stream_epoch(claimed.stream_id).await?;
                            let after = self
                                .store
                                .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                                .await?;
                            if latest.0 > claimed.epoch.0
                                || after
                                    .as_ref()
                                    .is_some_and(|r| r.activation == ActivationState::Superseded)
                            {
                                let _ = self
                                    .store
                                    .supersede_activation(&claimed, "epoch_advanced", actor)
                                    .await;
                                return Ok(DriveOutcome::Superseded(latest));
                            }
                            if !self
                                .store
                                .fail_activation(&claimed, &e.to_string(), "register_failed", actor)
                                .await?
                            {
                                self.metrics
                                    .epoch_transition_cas_miss_activation_total
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                // Another driver took ownership (e.g. reclaimed after
                                // lease expiry and may have already activated or
                                // superseded this row). Re-check before surfacing our
                                // stale error.
                                if let Some(after) = self
                                    .store
                                    .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                                    .await?
                                {
                                    if after.is_ready() {
                                        return Ok(DriveOutcome::Activated(after));
                                    }
                                    let latest =
                                        self.store.get_stream_epoch(claimed.stream_id).await?;
                                    if latest.0 > claimed.epoch.0
                                        || after.activation == ActivationState::Superseded
                                    {
                                        return Ok(DriveOutcome::Superseded(latest));
                                    }
                                    if after.activation == ActivationState::Registering
                                        && Instant::now() < deadline
                                    {
                                        continue;
                                    }
                                }
                            }
                            return Ok(DriveOutcome::Failed(e));
                        }
                    }
                }
            }
        }
    }

    /// Spawn detached Phase 2 delivery for a transition whose activation is
    /// terminal and whose phase2 axis is `Pending`. Completion is recorded by
    /// the delivery path itself (`complete_phase2_for_extent`); on failure the
    /// row stays `Pending` for the sweep.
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
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.spawn_seal_phase2_commits(&[], row.stream_id, prev_eid, prev_epoch, start, end);
    }

    /// Whether clients can already be routed to a successor at or after this
    /// row's epoch. `SealCommit` deactivates the predecessor primary's ack
    /// queue and fails its blocked appends with `NotPrimary`; those appends
    /// only avoid a redundant `sm.seal()` when `DescribeStream` already
    /// returns the successor epoch. `SealOnly` rows have no successor and
    /// always qualify. For `Advance` rows that is this epoch `Ready`, or a
    /// later epoch `Ready` (the row was superseded by an empty epoch chain
    /// whose final successor is now published).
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

    /// Spawn Phase 2 delivery iff it is still `Pending` and a successor is
    /// client-visible (see `successor_visible`). Otherwise the row stays
    /// `Pending` for the sweep/ensure path that publishes the successor.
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
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
                                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
            // No seal point to deliver: report incomplete so the sweep does
            // not count the row as repaired while it stays Pending.
            warn!(
                "epoch transition phase2 has no seal point: stream {} epoch {} kind {:?}; leaving Pending",
                row.stream_id, row.epoch, row.kind
            );
            return false;
        };
        let completed = Self::deliver_seal_phase2_commits_with_attempts(
            self.store.clone(),
            self.en_pool.clone(),
            row.stream_id,
            prev_eid,
            prev_epoch,
            start,
            end,
            1,
        )
        .await;
        if completed {
            self.metrics
                .epoch_transition_phase2_completed_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        } else if let Ok(Some(fresh)) = self
            .store
            .get_transition(row.stream_id, row.epoch, row.kind)
            .await
            && fresh.phase2 == Phase2State::Pending
        {
            match self
                .store
                .note_phase2_failure(&fresh, "phase2 delivery incomplete")
                .await
            {
                Ok(true) => {}
                Ok(false) | Err(_) => {
                    self.metrics
                        .epoch_transition_cas_miss_phase2_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
        }
        completed
    }

    /// Drive a transition as far as possible right now, waiting on a fresh
    /// claim for up to 700 ms. See `drive_transition_until` for the ordering
    /// guarantees.
    pub async fn drive_transition(
        &self,
        row: &EpochTransitionRow,
        actor: &str,
    ) -> Result<DriveOutcome, StorageError> {
        self.drive_transition_until(row, actor, Instant::now() + Duration::from_millis(700))
            .await
    }

    /// Drive a transition as far as possible right now: activation first,
    /// then spawn Phase 2 delivery — but only once a successor epoch is
    /// client-visible (`successor_visible`).
    ///
    /// `SealCommit` fails the predecessor primary's blocked appends; if no
    /// successor is `Ready` yet those appends merely issue redundant
    /// `sm.seal()` calls. So `Waiting` and `Failed` never spawn, and
    /// `Superseded` / DB-error exits spawn only when a later epoch is already
    /// `Ready`. Rows that stay `Pending` are driven again by the sweep (and
    /// by `ensure_epoch_primary_ready`, which also spawns a superseded
    /// predecessor's Phase 2 once its successor publishes).
    pub async fn drive_transition_until(
        &self,
        row: &EpochTransitionRow,
        actor: &str,
        deadline: Instant,
    ) -> Result<DriveOutcome, StorageError> {
        let outcome = match self.drive_activation(row, actor, deadline).await {
            Ok(o) => o,
            Err(e) => {
                // Best-effort spawn on DB-error exits too, but only under the
                // same visibility gate; a fresh `Registering` claim (or any
                // not-yet-visible successor) must not wake appends early.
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
            DriveOutcome::Activated(_) => {
                self.metrics
                    .epoch_transition_drives_activated_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            DriveOutcome::Failed(_) => {
                self.metrics
                    .epoch_transition_drives_failed_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            DriveOutcome::Superseded(_) => {
                self.metrics
                    .epoch_transition_drives_superseded_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            DriveOutcome::Waiting => {
                self.metrics
                    .epoch_transition_drives_waiting_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
        // Activated (successor visible by construction) and Superseded
        // (visible iff a later epoch is Ready) may spawn; Waiting/Failed
        // leave Phase 2 Pending for the next driver.
        match &outcome {
            DriveOutcome::Activated(ready_row) => {
                if ready_row.phase2 == Phase2State::Pending {
                    self.spawn_phase2_for_transition(ready_row);
                }
                if ready_row.is_ready() {
                    self.spawn_ready_predecessor_phase2_bg(ready_row);
                }
            }
            DriveOutcome::Superseded(_) => {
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
            DriveOutcome::Waiting | DriveOutcome::Failed(_) => {}
        }
        Ok(outcome)
    }

    /// Fast-path transition driver when the transition row was already
    /// atomically created in `ActivationState::Registering` (`*_claimed`):
    /// skips `claim_activation` and all pre-registration metadata reads,
    /// dispatches `RegisterExtent` immediately from in-memory inputs, and
    /// marks activation `Ready` with a single metadata write.
    pub(super) async fn drive_preclaimed_transition_until(
        &self,
        claimed: &EpochTransitionRow,
        inputs: PreclaimedRegInputs,
        actor: &str,
        deadline: Instant,
    ) -> Result<DriveOutcome, StorageError> {
        let reg_res = self
            .register_epoch_replicas_with_bootstrap(
                inputs.config,
                inputs.extent_id,
                inputs.start_offset,
                &inputs.replicas,
                Some(inputs.bootstrap),
            )
            .await;

        match reg_res {
            Ok(()) => {
                if self.store.mark_ready_if_current(claimed).await? {
                    info!(
                        "epoch transition ready: stream {} epoch {} kind {:?} extent {:?} actor={}",
                        claimed.stream_id,
                        claimed.epoch,
                        claimed.kind,
                        claimed.new_extent_id,
                        actor
                    );
                    let ready_row = mark_row_ready_locally(claimed);
                    self.metrics
                        .epoch_transition_drives_activated_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if ready_row.phase2 == Phase2State::Pending {
                        self.spawn_phase2_for_transition(&ready_row);
                    }
                    self.spawn_ready_predecessor_phase2_bg(&ready_row);
                    return Ok(DriveOutcome::Activated(ready_row));
                }
                // Rare CAS miss (e.g., lease expired and another driver took over):
                // fall back to the full reconciler loop.
                self.metrics
                    .epoch_transition_cas_miss_activation_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.drive_transition_until(claimed, actor, deadline).await
            }
            Err(e) => {
                if let Some(after) = self
                    .store
                    .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                    .await?
                    && after.is_ready()
                {
                    self.metrics
                        .epoch_transition_drives_activated_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if after.phase2 == Phase2State::Pending {
                        self.spawn_phase2_for_transition(&after);
                    }
                    self.spawn_ready_predecessor_phase2_bg(&after);
                    return Ok(DriveOutcome::Activated(after));
                }
                let latest = self.store.get_stream_epoch(claimed.stream_id).await?;
                let after = self
                    .store
                    .get_transition(claimed.stream_id, claimed.epoch, claimed.kind)
                    .await?;
                if latest.0 > claimed.epoch.0
                    || after
                        .as_ref()
                        .is_some_and(|r| r.activation == ActivationState::Superseded)
                {
                    let _ = self
                        .store
                        .supersede_activation(claimed, "epoch_advanced", actor)
                        .await;
                    self.metrics
                        .epoch_transition_drives_superseded_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if let Some(row_after) = after {
                        self.maybe_spawn_phase2(&row_after).await;
                    }
                    return Ok(DriveOutcome::Superseded(latest));
                }
                if !self
                    .store
                    .fail_activation(claimed, &e.to_string(), "register_failed", actor)
                    .await?
                {
                    self.metrics
                        .epoch_transition_cas_miss_activation_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return self.drive_transition_until(claimed, actor, deadline).await;
                }
                self.metrics
                    .epoch_transition_drives_failed_total
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(DriveOutcome::Failed(e))
            }
        }
    }

    /// Sweep non-terminal transitions oldest-first, driving each one step
    /// (or to completion). Replaces the former separate unready-extent repair
    /// and pending-Phase2 repair scans. Returns how many transitions reached
    /// a_repairable terminal/waiting-free state during this sweep.
    pub async fn reconcile_sweep(&self, limit: u32) -> usize {
        let rows = match self.store.list_non_terminal_transitions(limit).await {
            Ok(r) => r,
            Err(e) => {
                warn!("epoch transition sweep: list query failed: {e}");
                return 0;
            }
        };
        // Stuck-transition gauges: non-terminal rows untouched for >= 300 s in
        // this batch, by activation state (+ phase2-pending axis count).
        const STUCK_THRESHOLD_SECS: i64 = 300;
        let (
            mut stuck_total,
            mut stuck_allocated,
            mut stuck_registering,
            mut stuck_failed,
            mut stuck_phase2,
        ) = (0u64, 0u64, 0u64, 0u64, 0u64);
        for row in &rows {
            if row.updated_age_secs < STUCK_THRESHOLD_SECS {
                continue;
            }
            stuck_total += 1;
            match row.activation {
                ActivationState::Allocated => stuck_allocated += 1,
                ActivationState::Registering => stuck_registering += 1,
                ActivationState::RegisterFailed => stuck_failed += 1,
                _ => {}
            }
            if row.phase2 == Phase2State::Pending {
                stuck_phase2 += 1;
            }
            warn!(
                "epoch transition stuck: stream {} epoch {} kind {:?} activation {:?} phase2 {:?} age {}s attempts reg={} phase2={} owner={:?} last_error={:?}",
                row.stream_id,
                row.epoch,
                row.kind,
                row.activation,
                row.phase2,
                row.updated_age_secs,
                row.register_attempts,
                row.phase2_attempts,
                row.owner,
                row.last_error
            );
        }
        self.metrics
            .epoch_transition_stuck_total
            .store(stuck_total, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_allocated
            .store(stuck_allocated, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_registering
            .store(stuck_registering, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_register_failed
            .store(stuck_failed, std::sync::atomic::Ordering::Relaxed);
        self.metrics
            .epoch_transition_stuck_phase2_pending
            .store(stuck_phase2, std::sync::atomic::Ordering::Relaxed);

        let mut repaired = 0usize;
        for row in rows {
            // `Allocated` rows are driven immediately. A creator that is about
            // to register loses or wins the claim CAS; the loser observes
            // `Registering` and returns without a second register. Skipping
            // young `Allocated` rows made startup repair and failover wait out
            // `REGISTERING_LEASE_MS` for a bump whose driver had already exited
            // (or never started). A live `Registering` claim is left alone:
            // `drive_transition_until` with deadline = now returns `Waiting`.
            // Pre-step (from the former repair_unready_extents): never activate
            // an epoch onto a draining/dead replica set — supersede it onto
            // surviving nodes via try_replace_unready_epoch instead. A freshly
            // allocated epoch first gets its grace window (one eager
            // registration attempt, REGISTERING_LEASE_MS since created_at);
            // once an attempt has failed (`RegisterFailed`), or once the
            // allocation window expires, supersede immediately so a short
            // heartbeat interval cannot livelock retrying a dead/draining node.
            let grace_expired = row.activation == ActivationState::RegisterFailed
                || row.created_age_ms >= REGISTERING_LEASE_MS;
            if row.kind == TransitionKind::Advance
                && grace_expired
                && matches!(
                    row.activation,
                    ActivationState::Allocated | ActivationState::RegisterFailed
                )
            {
                let has_draining = self
                    .store
                    .has_draining_replica(row.stream_id, row.epoch)
                    .await
                    .unwrap_or(false);
                let has_dead_after_failure = row.activation == ActivationState::RegisterFailed
                    && matches!(
                        self.store.get_replicas_with_liveness(row.stream_id, row.epoch).await,
                        Ok(replicas) if replicas.iter().any(|r| !r.is_alive)
                    );
                if (has_draining || has_dead_after_failure)
                    && let Ok(Some(ext)) = self
                        .store
                        .get_latest_extent_at_epoch(row.stream_id, row.epoch)
                        .await
                    && self
                        .try_replace_unready_epoch(
                            row.stream_id,
                            row.epoch,
                            ext.extent_id,
                            ext.start_offset,
                        )
                        .await
                        .is_ok()
                {
                    repaired += 1;
                    continue;
                }
            }

            // Terminal-activation rows with pending Phase 2 (`SealOnly`,
            // `Ready`, or `Superseded`): drive Phase 2 inline (one attempt) so
            // failures record `phase2_attempts` and bump `updated_at` (rotating
            // them behind newer work in the sweep) without spawning duplicate
            // detached tasks or falsely incrementing `repaired`.
            if matches!(
                row.activation,
                ActivationState::NotApplicable
                    | ActivationState::Ready
                    | ActivationState::Superseded
            ) && row.phase2 == Phase2State::Pending
            {
                if self.successor_visible(&row).await && self.drive_phase2_attempt(&row).await {
                    self.metrics
                        .phase2_commits_repaired_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    repaired += 1;
                }
                continue;
            }

            // Non-waiting drive: a fresh claim owned by a seal/create driver
            // is skipped at once instead of polling it inside the heartbeat
            // tick (which would delay the next dead-node sweep).
            match self
                .drive_transition_until(&row, "reconcile_sweep", Instant::now())
                .await
            {
                Ok(DriveOutcome::Activated(activated)) => {
                    if activated.is_ready() {
                        repaired += 1;
                    }
                }
                Ok(DriveOutcome::Superseded(_)) => {
                    repaired += 1;
                }
                Ok(DriveOutcome::Failed(e)) => {
                    warn!(
                        "reconcile_sweep: transition stream {} epoch {} kind {:?} still not ready: {e}",
                        row.stream_id, row.epoch, row.kind
                    );
                }
                Ok(DriveOutcome::Waiting) => {}
                Err(e) => {
                    warn!(
                        "reconcile_sweep: transition stream {} epoch {} kind {:?} drive error: {e}",
                        row.stream_id, row.epoch, row.kind
                    );
                }
            }
        }
        repaired
    }

    fn primary_addr_for_transition(replicas: &[crate::metadata::StreamReplicaRow]) -> String {
        replicas
            .iter()
            .find(|r| r.role == 0)
            .map(|r| r.node_addr.clone())
            .unwrap_or_default()
    }

    /// Wait until `epoch`'s `Advance` transition is `Ready` (driving it if
    /// needed), following supersession to newer epochs. Replaces the former
    /// `ensure_epoch_primary_ready` re-register-on-sight loop: a fresh claim
    /// by another concurrent driver is waited on, not duplicated.
    pub async fn ensure_epoch_primary_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        // Bounded inside the 2 s SM request timeout: stale-seal RPC callers
        // must get an answer (Ready route or a retryable error) within it.
        self.ensure_epoch_primary_ready_until(
            stream_id,
            epoch,
            Instant::now() + Duration::from_millis(1800),
        )
        .await
    }

    /// `ensure_epoch_primary_ready` against a caller-supplied deadline, so a
    /// seal RPC that already spent time driving a transition shares one
    /// budget instead of stacking a fresh one per helper.
    pub(super) async fn ensure_epoch_primary_ready_until(
        &self,
        stream_id: StreamId,
        mut epoch: Epoch,
        deadline: Instant,
    ) -> Result<(Epoch, String), StorageError> {
        loop {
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
                        .drive_transition_until(&row, "ensure_epoch_primary_ready", deadline)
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
                        DriveOutcome::Failed(e) => return Err(e),
                        DriveOutcome::Waiting => {
                            if Instant::now() >= deadline {
                                return Err(InternalSnafu {
                                    message: format!(
                                        "epoch transition for stream {stream_id} epoch {epoch} did not reach Ready before deadline"
                                    ),
                                }
                                .build());
                            }
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
                None => {
                    // No transition row (legacy/manual metadata): preserve the
                    // former fallback of returning the current epoch's primary.
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > epoch.0 {
                        epoch = latest;
                        continue;
                    }
                    let replicas = self.store.get_replicas(stream_id, epoch).await?;
                    return Ok((epoch, Self::primary_addr_for_transition(&replicas)));
                }
            }
            if Instant::now() >= deadline {
                return Err(InternalSnafu {
                    message: format!(
                        "stream {stream_id} epoch {epoch} transition did not reach Ready before deadline"
                    ),
                }
                .build());
            }
        }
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
