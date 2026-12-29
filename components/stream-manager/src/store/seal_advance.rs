use std::sync::atomic::Ordering;
use std::time::Instant;

use bytes::Bytes;
use common::errors::{
    EpochStaleSnafu, InternalSnafu, InvalidRequestSnafu, ResourceExhaustedSnafu, StorageError,
    UnknownStreamSnafu, WriterFencedSnafu,
};
use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ErrorCode, ExtentPolicy, ExtentState, Offset, StorageClass, StreamConfig, StreamId,
};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::epoch_reconciler::{DriveOutcome, RegInputs};
use super::stream_gate::StreamPermit;
use super::{
    PlannedSealOutcome, SealMode, SealResolution, SealResolutionSource, StreamManagerStore,
};
use crate::controller::schedule_controller;
use crate::metadata::schedule::{self, CommitGuard, Fence, Member};
use crate::metadata::types::WalFenceCommit;
use crate::metadata::{
    EpochSealOptions, EpochSealResult, ExtentTarget, InitialActivation, SealedEpochData,
    SealedExtentSpan,
};

#[derive(Default, Clone, Copy)]
struct SealAdvanceOptions<'a> {
    extra_exclude_addrs: &'a [String],
    preserve_replicas: Option<&'a [(String, u8)]>,
    schedule: Option<&'a Fence>,
    wal_fence_token: Option<u64>,
}

impl StreamManagerStore {
    /// Atomically seal a stream at `expected_epoch`, bump the epoch, allocate a
    /// successor extent on a healthy replica set, and register the new Primary.
    ///
    /// Shared by client-driven `handle_epoch_seal` and leader-driven proactive
    /// dead-node failover (`StreamController`).
    ///
    /// Guarantees:
    /// - Fences against `expected_epoch` inside the same metadata transaction as
    ///   sealing, successor allocation, and replica insertion (Findings 5 & 6).
    /// - Reconciles any autonomous predecessor extents reported by the sealed EN.
    /// - Keeps the successor hidden (transition activation != Ready) until
    ///   Primary `RegisterExtent` ACKs, and ensures stale-seal / CAS-loser paths
    ///   also confirm Primary readiness before returning a route.
    /// - Drives the epoch transition (`Pending -> Ready / Superseded`) and only then
    ///   dispatches Phase 2 `SealExtentNodeCommit`, so in-flight appends wake
    ///   after the new route is visible; on failure the transition row stays
    ///   non-terminal for `StreamController` sweep retry (Phase 2 stays `Pending`).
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

    /// Planned epoch migration (used by `NodeController` drain sweeps and
    /// `StreamController` degraded-epoch re-expansion / sealed-only reopening):
    /// pre-checks that at least `RF/2 + 1` strictly `Alive` peers exist **before**
    /// sending Phase 1 `SealExtentNodePrepare`, so a healthy stream is never fenced
    /// without a viable successor replica set.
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

    /// Planned degraded-RF re-expansion: pre-checks that at least `configured_rf`
    /// non-suspect strictly-`Alive` peers exist **before** Phase 1 so a concurrent
    /// node drain/disconnect never causes a spurious same-width epoch bump.
    pub async fn seal_and_advance_epoch_for_reexpand(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<PlannedSealOutcome, StorageError> {
        self.seal_and_advance_epoch_with_mode(
            stream_id,
            expected_epoch,
            SealMode::PlannedReexpand,
            &[],
            None,
        )
        .await
    }

    /// Confirm primary readiness for an already-advanced epoch and compute
    /// whether the winning epoch is running degraded (`replicas.len() < configured_rf`).
    async fn confirm_already_advanced_epoch_locked(
        &self,
        permit: &StreamPermit,
        stream_id: StreamId,
        current_epoch: Epoch,
    ) -> Result<PlannedSealOutcome, StorageError> {
        let (effective_epoch, primary_addr) = self
            .ensure_epoch_ready_locked(permit, stream_id, current_epoch)
            .await?;
        let degraded = match (
            self.store.get_stream(stream_id).await,
            self.store.get_replicas(stream_id, effective_epoch).await,
        ) {
            (Ok(Some(stream_row)), Ok(replicas)) => {
                replicas.len() < stream_row.replication_factor as usize
            }
            _ => false,
        };
        Ok(PlannedSealOutcome::Sealed {
            new_epoch: effective_epoch,
            end_offset: Offset(0),
            new_primary: primary_addr,
            degraded,
            already_advanced: true,
            data_loss: false,
            resolution_source: SealResolutionSource::NormalQuorum,
            lost_unflushed_extents: 0,
        })
    }

    pub(super) async fn seal_and_advance_epoch_with_mode(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        mode: SealMode,
        extra_exclude_addrs: &[String],
        preserve_replicas: Option<&[(String, u8)]>,
    ) -> Result<PlannedSealOutcome, StorageError> {
        let permit = self.stream_gate.acquire(stream_id).await;
        self.seal_and_advance_epoch_locked(
            &permit,
            stream_id,
            expected_epoch,
            mode,
            extra_exclude_addrs,
            preserve_replicas,
        )
        .await
    }

    pub(crate) async fn seal_and_advance_epoch_locked(
        &self,
        permit: &StreamPermit,
        stream_id: StreamId,
        expected_epoch: Epoch,
        mode: SealMode,
        extra_exclude_addrs: &[String],
        preserve_replicas: Option<&[(String, u8)]>,
    ) -> Result<PlannedSealOutcome, StorageError> {
        self.advance_locked(
            permit,
            stream_id,
            expected_epoch,
            mode,
            SealAdvanceOptions {
                extra_exclude_addrs,
                preserve_replicas,
                schedule: None,
                wal_fence_token: None,
            },
        )
        .await
    }

    pub(crate) async fn schedule_locked(
        &self,
        permit: &StreamPermit,
        fence: &Fence,
    ) -> Result<PlannedSealOutcome, StorageError> {
        self.advance_locked(
            permit,
            StreamId(fence.intent.stream),
            Epoch(fence.intent.epoch),
            SealMode::PlannedRebalance,
            SealAdvanceOptions {
                schedule: Some(fence),
                ..SealAdvanceOptions::default()
            },
        )
        .await
    }

    /// Compare-and-advance a managed WAL stream's durable `writer_token`, sealing the prior
    /// stream epoch under strict authoritative quorum (no silent loss) and waiting until all
    /// successor replicas have been registered with the new `writer_token` (`ActivationState::Ready`).
    pub(crate) async fn fence_wal_writer(
        &self,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
    ) -> Result<(Epoch, Epoch, u64, String), StorageError> {
        if writer_token == 0 {
            return Err(InvalidRequestSnafu {
                message: "FenceWalWriter requires writer_token >= 1",
            }
            .build());
        }
        let permit = self.stream_gate.acquire(stream_id).await;
        let stream = self
            .store
            .get_stream(stream_id)
            .await?
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;
        if stream.writer_token == 0 {
            return Err(InvalidRequestSnafu {
                message: format!("stream {stream_id} is not a managed WAL stream"),
            }
            .build());
        }
        if stream.storage_class == StorageClass::Memory {
            return Err(InvalidRequestSnafu {
                message: format!("managed WAL stream {stream_id} cannot use Memory storage class"),
            }
            .build());
        }
        if stream.wal_data_loss {
            return Err(InvalidRequestSnafu {
                message: format!(
                    "managed WAL stream {stream_id} has recorded data loss; automatic takeover blocked"
                ),
            }
            .build());
        }
        if writer_token < stream.writer_token {
            return Err(WriterFencedSnafu {
                stream_id,
                message: format!(
                    "stale writer token {writer_token} < current {}",
                    stream.writer_token
                ),
            }
            .build());
        }

        let current_epoch = self.store.get_stream_epoch(stream_id).await?;
        if current_epoch == Epoch(0) {
            return Err(InvalidRequestSnafu {
                message: format!("managed WAL stream {stream_id} has no active epoch"),
            }
            .build());
        }

        if writer_token == stream.writer_token {
            if stream.last_fenced_sealed_epoch == 0
                || stream.last_fenced_sealed_epoch <= stream.last_fenced_prev_epoch
            {
                return Err(InvalidRequestSnafu {
                    message: format!(
                        "managed WAL stream {stream_id} token {writer_token} has no prior fence proof"
                    ),
                }
                .build());
            }
            if stream.last_fenced_committed_end < expected_min_committed_end {
                return Err(InvalidRequestSnafu {
                    message: format!(
                        "managed WAL stream {stream_id} committed_end {} < expected floor {expected_min_committed_end}",
                        stream.last_fenced_committed_end
                    ),
                }
                .build());
            }
            let PlannedSealOutcome::Sealed { new_primary, .. } = self
                .confirm_already_advanced_epoch_locked(&permit, stream_id, current_epoch)
                .await?
            else {
                unreachable!("confirm_already_advanced_epoch_locked always returns Sealed");
            };
            return Ok((
                Epoch(stream.last_fenced_prev_epoch),
                Epoch(stream.last_fenced_sealed_epoch),
                stream.last_fenced_committed_end,
                new_primary,
            ));
        }

        let PlannedSealOutcome::Sealed { new_primary, .. } = self
            .advance_locked(
                &permit,
                stream_id,
                current_epoch,
                SealMode::FailureRecovery,
                SealAdvanceOptions {
                    wal_fence_token: Some(writer_token),
                    ..SealAdvanceOptions::default()
                },
            )
            .await?
        else {
            unreachable!("FailureRecovery never skips before Phase 1");
        };

        let refreshed = self
            .store
            .get_stream(stream_id)
            .await?
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;
        if refreshed.wal_data_loss {
            return Err(InvalidRequestSnafu {
                message: format!(
                    "managed WAL stream {stream_id} recorded data loss during fence; blocking takeover"
                ),
            }
            .build());
        }
        if refreshed.writer_token != writer_token {
            return Err(WriterFencedSnafu {
                stream_id,
                message: format!(
                    "concurrent writer token advance: expected {writer_token}, current {}",
                    refreshed.writer_token
                ),
            }
            .build());
        }
        if refreshed.last_fenced_committed_end < expected_min_committed_end {
            return Err(InvalidRequestSnafu {
                message: format!(
                    "managed WAL stream {stream_id} sealed committed_end {} < expected floor {expected_min_committed_end}",
                    refreshed.last_fenced_committed_end
                ),
            }
            .build());
        }
        Ok((
            Epoch(refreshed.last_fenced_prev_epoch),
            Epoch(refreshed.last_fenced_sealed_epoch),
            refreshed.last_fenced_committed_end,
            new_primary,
        ))
    }

    async fn select_rebalance_successor(
        &self,
        fence: &Fence,
        replication_factor: usize,
        quorum: usize,
        failed_addrs: &[String],
        storage_class: StorageClass,
        prefer_desired: bool,
    ) -> Result<(Vec<Member>, Vec<(String, u8)>, bool), StorageError> {
        let alive = self.store.get_alive_nodes().await?;
        let desired_valid = if prefer_desired && fence.intent.desired.len() == replication_factor {
            let mut desired_nodes = Vec::with_capacity(replication_factor);
            let mut ok = true;
            for (i, m) in fence.intent.desired.iter().enumerate() {
                let duplicate = fence.intent.desired[..i]
                    .iter()
                    .any(|prev| prev.addr == m.addr || prev.id == m.id);
                let matched = alive.iter().find(|n| {
                    n.incarnation_id != 0
                        && !failed_addrs.contains(&n.addr)
                        && !self.is_node_suspect(&n.addr)
                        && Member::from(*n) == *m
                });
                match (duplicate, matched) {
                    (false, Some(node)) => desired_nodes.push(node),
                    _ => {
                        ok = false;
                        break;
                    }
                }
            }
            if ok {
                let old_nodes: Vec<_> = fence
                    .intent
                    .old
                    .iter()
                    .filter_map(|m| alive.iter().find(|n| n.node_id == m.id && n.addr == m.addr))
                    .collect();
                if old_nodes.len() == fence.intent.old.len() {
                    let before = schedule_controller::collisions(&old_nodes);
                    let after = schedule_controller::collisions(&desired_nodes);
                    if after.iter().zip(before).any(|(a, b)| *a > b) {
                        ok = false;
                    }
                }
            }
            ok
        } else {
            false
        };

        let members = if desired_valid {
            fence.intent.desired.clone()
        } else {
            // Phase 1 may already have fenced the old epoch, or leadership
            // changed since planning. Discard stale placement preferences and
            // hand off to ordinary availability recovery (`select_from_candidates`
            // prefers non-excluded, non-suspect nodes first and falls back to
            // `alive` only when needed to maintain quorum).
            let available: Vec<_> = alive
                .into_iter()
                .filter(|n| n.incarnation_id != 0)
                .collect();
            self.allocator
                .select_from_candidates_for_storage_class(
                    available,
                    replication_factor,
                    quorum,
                    failed_addrs,
                    storage_class,
                )
                .await?
                .iter()
                .map(Member::from)
                .collect()
        };
        let replicas = members
            .iter()
            .enumerate()
            .map(|(i, m)| (m.addr.clone(), i as u8))
            .collect();
        let degraded = members.len() < replication_factor;
        Ok((members, replicas, degraded))
    }

    async fn advance_locked(
        &self,
        permit: &StreamPermit,
        stream_id: StreamId,
        expected_epoch: Epoch,
        mode: SealMode,
        opts: SealAdvanceOptions<'_>,
    ) -> Result<PlannedSealOutcome, StorageError> {
        let SealAdvanceOptions {
            extra_exclude_addrs,
            preserve_replicas,
            schedule,
            wal_fence_token,
        } = opts;
        debug_assert_eq!(permit.stream_id(), stream_id);
        let seal_t0 = Instant::now();

        // Bundled pre-seal lookup: 1 RocksDB snapshot on Raft (or concurrent
        // MySQL pool queries) instead of 6 serialized round-trips.
        let ctx = self
            .store
            .get_seal_context(stream_id, expected_epoch)
            .await?
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;

        if let Some(f) = schedule {
            let (term, intent) = self.store.schedule_state(&f.leader).await?;
            if term != f.generation
                || !intent
                    .as_ref()
                    .is_some_and(|i| i.attempt_id == f.intent.attempt_id)
                || ctx.stream.storage_class != StorageClass::S3
            {
                return Err(InternalSnafu {
                    message: "stale or inactive scheduling intent",
                }
                .build());
            }
            if ctx.current_epoch == expected_epoch
                && (!ctx.is_epoch_ready || !ctx.has_active_extent)
            {
                return Err(InternalSnafu {
                    message: "scheduled epoch is no longer ready and active",
                }
                .build());
            }
        }
        let current_epoch = ctx.current_epoch;
        if current_epoch == Epoch(0) && ctx.active_extent.is_none() {
            if expected_epoch.0 > 0 {
                return Err(EpochStaleSnafu {
                    stream_id,
                    epoch: current_epoch,
                }
                .build());
            }
            let (effective_epoch, primary_addr) = self
                .ensure_epoch_ready_locked(permit, stream_id, Epoch(0))
                .await?;
            let degraded = match (
                self.store.get_stream(stream_id).await,
                self.store.get_replicas(stream_id, effective_epoch).await,
            ) {
                (Ok(Some(stream_row)), Ok(replicas)) => {
                    replicas.len() < stream_row.replication_factor as usize
                }
                _ => false,
            };
            return Ok(PlannedSealOutcome::Sealed {
                new_epoch: effective_epoch,
                end_offset: Offset(0),
                new_primary: primary_addr,
                degraded,
                already_advanced: false,
                data_loss: false,
                resolution_source: SealResolutionSource::NormalQuorum,
                lost_unflushed_extents: 0,
            });
        }
        if expected_epoch.0 < current_epoch.0 {
            info!(
                "Epoch seal: requested epoch {} is stale (current={}), confirming primary readiness",
                expected_epoch, current_epoch
            );
            return self
                .confirm_already_advanced_epoch_locked(permit, stream_id, current_epoch)
                .await;
        }
        if expected_epoch.0 > current_epoch.0 {
            return Err(EpochStaleSnafu {
                stream_id,
                epoch: current_epoch,
            }
            .build());
        }

        let (active, has_active_extent) = match ctx.active_extent {
            Some(ext) => (ext, ctx.has_active_extent),
            None => {
                let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
                if latest_epoch.0 > expected_epoch.0 {
                    return self
                        .confirm_already_advanced_epoch_locked(permit, stream_id, latest_epoch)
                        .await;
                }
                return Err(InternalSnafu {
                    message: format!("no active extent for epoch seal on stream {stream_id}"),
                }
                .build());
            }
        };

        if active.epoch != expected_epoch {
            let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
            if latest_epoch.0 > expected_epoch.0 {
                return self
                    .confirm_already_advanced_epoch_locked(permit, stream_id, latest_epoch)
                    .await;
            }
        } else if !ctx.is_epoch_ready {
            // `expected_epoch` was never activated (`Pending`). Because we hold
            // `StreamPermit` for `stream_id`, no active creator is registering it
            // concurrently on this Leader — replace it atomically onto surviving
            // healthy nodes rather than sending Phase 1 Prepare to uninitialized
            // replicas.
            if let Some((new_epoch, end_offset, new_primary)) = self
                .try_replace_unready_epoch_locked(
                    permit,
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
                    data_loss: false,
                    resolution_source: SealResolutionSource::NormalQuorum,
                    lost_unflushed_extents: 0,
                });
            }
        }

        let old_replicas = ctx.old_replicas;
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

        let stream_row = ctx.stream;
        let replication_factor = stream_row.replication_factor as usize;
        let storage_class = stream_row.storage_class;
        let quorum = replication_factor / 2 + 1;
        // ISO-10: Check `get_alive_nodes()` once before Phase 1 (skipping the
        // expensive load-scoring `allocator.pick_nodes()` DB queries on the common
        // path). Only lazily score `planned_alive_nodes` if concurrent isolation
        // drops fresh `Alive` nodes below quorum mid-Phase-1 (R2-5).
        let planned_alive_nodes = if matches!(
            mode,
            SealMode::PlannedEvacuation | SealMode::PlannedReexpand
        ) {
            let alive_nodes = self.store.get_alive_nodes().await?;
            let min_required = if mode == SealMode::PlannedReexpand {
                replication_factor
            } else {
                quorum
            };
            let eligible_nodes: Vec<&crate::metadata::NodeRow> =
                if mode == SealMode::PlannedReexpand {
                    alive_nodes
                        .iter()
                        .filter(|n| !self.is_node_suspect(&n.addr))
                        .collect()
                } else {
                    alive_nodes.iter().collect()
                };
            let has_eligible_primary =
                !storage_class.uses_journal() || eligible_nodes.iter().any(|n| n.journal_enabled);
            if eligible_nodes.len() < min_required || !has_eligible_primary {
                return Ok(PlannedSealOutcome::SkippedInsufficientPeers {
                    configured_rf: replication_factor,
                    required_quorum: min_required,
                    available_alive: if has_eligible_primary {
                        eligible_nodes.len()
                    } else {
                        0
                    },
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
                    return Err(ResourceExhaustedSnafu {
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
            } else if active.state == ExtentState::Flushed {
                !ctx.has_unflushed_immutable_at_epoch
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
            data_loss,
            resolution_source,
            lost_unflushed_extents,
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
                producer_state: ProducerStateUpdate::Preserve,
                data_loss: false,
                resolution_source: SealResolutionSource::NormalQuorum,
                lost_unflushed_extents: 0,
            }
        } else {
            // Final leadership & intent check immediately before sending Phase 1
            // prepare so a stale leader cannot fence a healthy epoch after losing
            // leadership during pre-prepare reads.
            if let Some(f) = schedule {
                let (term, intent) = self.store.schedule_state(&f.leader).await?;
                if term != f.generation
                    || !intent
                        .as_ref()
                        .is_some_and(|i| i.attempt_id == f.intent.attempt_id)
                {
                    return Err(InternalSnafu {
                        message: "stale or inactive scheduling intent before prepare",
                    }
                    .build());
                }
            }
            self.resolve_committed_offset_with_replicas(
                ExtentTarget {
                    stream_id,
                    extent_id: active.extent_id,
                    start_offset: active.start_offset,
                    epoch: expected_epoch,
                },
                storage_class,
                &old_replicas,
                mode == SealMode::ForceRepair,
                stream_row.writer_token > 0,
            )
            .await?
        };
        self.metrics.record_seal_phase1(phase1_t0.elapsed());

        if wal_fence_token.is_some()
            && (data_loss || resolution_source != SealResolutionSource::NormalQuorum)
        {
            return Err(InvalidRequestSnafu {
                message: "managed WAL writer fence requires authoritative quorum with zero data loss",
            }
            .build());
        }
        if schedule.is_some()
            && (data_loss || resolution_source != SealResolutionSource::NormalQuorum)
        {
            return Err(InternalSnafu {
                message: "scheduled seal requires an authoritative quorum",
            }
            .build());
        }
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
        let mut guard = None;
        let (mut new_replicas, mut degraded) = if let Some(f) = schedule {
            let (members, replicas, degraded) = self
                .select_rebalance_successor(
                    f,
                    replication_factor,
                    quorum,
                    &failed_addrs,
                    storage_class,
                    !f.intent.is_takeover(&f.leader, f.generation),
                )
                .await?;
            guard = Some(CommitGuard {
                fence: f.clone(),
                members,
            });
            (replicas, degraded)
        } else if let Some(preserved) = preserve_replicas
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
                .pick_nodes_excluding_for_storage_class(
                    replication_factor,
                    quorum,
                    &exclude_addrs,
                    storage_class,
                )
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
                                .select_from_candidates_for_storage_class(
                                    surviving,
                                    replication_factor,
                                    quorum,
                                    &exclude_addrs,
                                    storage_class,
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
        // successor extent, persist new stream_replica rows, and create the
        // `Pending` epoch_transition row + bootstrap atomically.
        common::fault_point!(
            asynchronous "seal.before-commit",
            return Err(InternalSnafu { message: "injected seal failure" }.build())
        );
        let wal_fence = WalFenceCommit {
            new_writer_token: wal_fence_token.unwrap_or(0),
            mark_data_loss: data_loss && stream_row.writer_token > 0,
        };
        let sealed = SealedEpochData {
            extent_id: sealed_extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            reconciled_extents: &reconciled_extents,
            producer_state: &producer_state,
        };
        let (tx_result, allocated) = match self
            .store
            .commit_seal(
                stream_id,
                expected_epoch,
                &sealed,
                &new_replicas,
                EpochSealOptions {
                    require_unready: false,
                    initial_activation: InitialActivation::Pending,
                    schedule: guard.as_ref(),
                    wal_fence,
                },
            )
            .await
        {
            Ok(res) => res,
            Err(err) if schedule.is_some() && schedule::is_guard_error(&err) => {
                // §5.1 step 5: if atomic target validation failed after Phase 1
                // fenced the old epoch, re-select a fresh recovery placement
                // under the same expected_epoch rather than abandoning the seal.
                let f = schedule.expect("checked is_some");
                let (term, intent) = self.store.schedule_state(&f.leader).await?;
                if term != f.generation
                    || !intent
                        .as_ref()
                        .is_some_and(|i| i.attempt_id == f.intent.attempt_id)
                {
                    return Err(err);
                }
                warn!(
                    "scheduled commit guard rejected target for stream {} epoch {} ({err}); retrying with fresh recovery selection",
                    stream_id, expected_epoch
                );
                let (members, replicas, is_degraded) = self
                    .select_rebalance_successor(
                        f,
                        replication_factor,
                        quorum,
                        &failed_addrs,
                        storage_class,
                        false,
                    )
                    .await?;
                new_replicas = replicas;
                degraded = is_degraded;
                let retry_guard = CommitGuard {
                    fence: f.clone(),
                    members,
                };
                self.store
                    .commit_seal(
                        stream_id,
                        expected_epoch,
                        &sealed,
                        &new_replicas,
                        EpochSealOptions {
                            require_unready: false,
                            initial_activation: InitialActivation::Pending,
                            schedule: Some(&retry_guard),
                            wal_fence,
                        },
                    )
                    .await?
            }
            Err(err) => return Err(err),
        };

        common::fault_point!(
            asynchronous "seal.after-commit",
            return Err(InternalSnafu { message: "injected seal failure" }.build()),
            if matches!(&tx_result, EpochSealResult::Sealed { .. })
        );
        match tx_result {
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                info!(
                    "Epoch seal: stream {} already advanced to epoch {} (concurrent seal); confirming primary readiness",
                    stream_id, current_epoch
                );
                self.confirm_already_advanced_epoch_locked(permit, stream_id, current_epoch)
                    .await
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
                if primary_lost_state && storage_class.uses_s3() {
                    let fallback = SealedExtentSpan {
                        stream_id,
                        extent_id: effective_sealed_extent_id,
                        epoch: expected_epoch,
                        start_offset: sealed_start_offset,
                        end_offset: effective_end_offset,
                    };
                    self.flush_sealed_epoch_on_primary_loss(
                        &old_replicas,
                        fallback,
                        "seal_and_advance_epoch",
                    )
                    .await;
                }

                let new_primary_addr = new_replicas[0].0.clone();

                info!(
                    "new extent {} allocated for stream {} at epoch {}, primary={new_primary_addr} (pending eager replica registration)",
                    new_extent_id, stream_id, new_epoch
                );

                let (transition, reg_inputs) = if let Some(alloc) = allocated {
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
                    (
                        alloc.transition,
                        Some(RegInputs {
                            config,
                            extent_id: new_extent_id,
                            start_offset: effective_end_offset,
                            replicas: new_replicas,
                            bootstrap: alloc.bootstrap,
                        }),
                    )
                } else {
                    let transition = self
                        .store
                        .get_advance_transition(stream_id, new_epoch)
                        .await?
                        .ok_or_else(|| InternalSnafu {
                            message: format!(
                                "missing epoch transition for stream {stream_id} epoch {new_epoch} after bump"
                            ),
                        }
                        .build())?;
                    (transition, None)
                };
                let actor = match resolution_source {
                    SealResolutionSource::NormalQuorum if schedule.is_some() => {
                        "scheduled_rebalance"
                    }
                    SealResolutionSource::AutoAllUnknownStream => "auto_seal_all_unknown_stream",
                    SealResolutionSource::ManualSurvivor
                    | SealResolutionSource::ManualMetadataFloor => "repair_stream_force_seal",
                    SealResolutionSource::NormalQuorum if mode == SealMode::ForceRepair => {
                        "repair_stream_zero_loss"
                    }
                    SealResolutionSource::NormalQuorum => "seal_and_advance_epoch",
                };
                if data_loss {
                    match resolution_source {
                        SealResolutionSource::AutoAllUnknownStream => {
                            self.metrics
                                .data_loss_seals_auto_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        SealResolutionSource::ManualSurvivor
                        | SealResolutionSource::ManualMetadataFloor => {
                            self.metrics
                                .data_loss_seals_manual_total
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        SealResolutionSource::NormalQuorum => {}
                    }
                }
                match self
                    .drive_transition_locked(permit, &transition, reg_inputs, actor)
                    .await?
                {
                    DriveOutcome::Activated(_) => {}
                    DriveOutcome::Superseded(latest) => {
                        let (confirmed_epoch, primary_addr) = self
                            .ensure_epoch_ready_locked(permit, stream_id, latest)
                            .await?;
                        return Ok(PlannedSealOutcome::Sealed {
                            new_epoch: confirmed_epoch,
                            end_offset: Offset(0),
                            new_primary: primary_addr,
                            degraded: false,
                            already_advanced: false,
                            data_loss,
                            resolution_source,
                            lost_unflushed_extents,
                        });
                    }
                    DriveOutcome::Failed { err: e, .. } => return Err(e),
                }

                self.metrics.record_seal_total(seal_t0.elapsed());
                Ok(PlannedSealOutcome::Sealed {
                    new_epoch,
                    end_offset: Offset(effective_end_offset),
                    new_primary: new_primary_addr,
                    degraded,
                    already_advanced: false,
                    data_loss,
                    resolution_source,
                    lost_unflushed_extents,
                })
            }
        }
    }

    /// Handle epoch-based seal: SM forwards seal to the Primary of the given epoch.
    pub(super) async fn handle_epoch_seal(
        &self,
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Frame {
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
                let wire_code = e.wire_error_code();
                if matches!(
                    wire_code,
                    ErrorCode::ResourceExhausted | ErrorCode::NodeShuttingDown
                ) {
                    warn!(
                        "epoch seal transiently rejected for stream {}: {e}",
                        stream_id
                    );
                } else {
                    error!("epoch seal failed for stream {}: {e}", stream_id);
                }
                Frame::seal_stream_manager_resp_error(
                    request_id,
                    stream_id,
                    wire_code,
                    &format!("epoch seal: {e}"),
                )
            }
        }
    }
}
