use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::errors::{InternalSnafu, ResourceExhaustedSnafu, StorageError, UnknownStreamSnafu};
use common::types::{Epoch, ErrorCode, Offset, StorageClass, StreamId};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::epoch_reconciler::{DriveOutcome, REGISTERING_LEASE_MS};
use super::{PlannedSealOutcome, SealMode, SealResolution, StreamManagerStore};
use crate::metadata::{ActivationState, EpochSealResult};

impl StreamManagerStore {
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
    /// - Keeps the successor hidden (transition activation != Ready) until
    ///   Primary `RegisterExtent` ACKs, and ensures stale-seal / CAS-loser paths
    ///   also confirm Primary readiness before returning a route.
    /// - Drives the epoch transition (claim → register → Ready) and only then
    ///   dispatches Phase 2 `SealExtentNodeCommit`, so in-flight appends wake
    ///   after the new route is visible; on failure the transition row stays
    ///   non-terminal for the reconciler sweep (Phase 2 stays `Pending`).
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

    /// Confirm primary readiness for an already-advanced epoch and compute
    /// whether the winning epoch is running degraded (`replicas.len() < configured_rf`).
    async fn confirm_already_advanced_epoch_until(
        &self,
        stream_id: StreamId,
        current_epoch: Epoch,
        deadline: Instant,
    ) -> Result<PlannedSealOutcome, StorageError> {
        let (effective_epoch, primary_addr) = self
            .ensure_epoch_primary_ready_until(stream_id, current_epoch, deadline)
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
        let seal_t0 = Instant::now();
        let seal_deadline = seal_t0 + Duration::from_millis(1800);

        // Bundled pre-seal lookup: 1 RocksDB snapshot on Raft (or concurrent
        // MySQL pool queries) instead of 6 serialized round-trips.
        let ctx = self
            .store
            .get_seal_context(stream_id, expected_epoch)
            .await?
            .ok_or_else(|| UnknownStreamSnafu { stream_id }.build())?;

        let current_epoch = ctx.current_epoch;
        if expected_epoch.0 < current_epoch.0 {
            info!(
                "Epoch seal: requested epoch {} is stale (current={}), confirming primary readiness",
                expected_epoch, current_epoch
            );
            return self
                .confirm_already_advanced_epoch_until(stream_id, current_epoch, seal_deadline)
                .await;
        }
        if expected_epoch.0 > current_epoch.0 {
            return Err(common::errors::EpochStaleSnafu {
                stream_id,
                epoch: current_epoch,
            }
            .build());
        }

        let (active, has_active_extent) = match ctx.active_extent {
            Some(ext) => (ext, ctx.has_active_extent),
            None => {
                // Re-check epoch in case a concurrent seal just advanced it.
                let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
                if latest_epoch.0 > expected_epoch.0 {
                    return self
                        .confirm_already_advanced_epoch_until(
                            stream_id,
                            latest_epoch,
                            seal_deadline,
                        )
                        .await;
                }
                return Err(InternalSnafu {
                    message: format!("no active extent for epoch seal on stream {stream_id}"),
                }
                .build());
            }
        };

        if active.epoch != expected_epoch {
            // Active extent already belongs to a newer epoch; confirm readiness and return.
            let latest_epoch = self.store.get_stream_epoch(stream_id).await?;
            if latest_epoch.0 > expected_epoch.0 {
                return self
                    .confirm_already_advanced_epoch_until(stream_id, latest_epoch, seal_deadline)
                    .await;
            }
        } else if !ctx.is_epoch_ready {
            // `expected_epoch` has never been published to clients (activation != Ready).
            //
            // Grace first (non-evacuation paths): a freshly allocated epoch
            // gets one eager registration attempt (REGISTERING_LEASE_MS since
            // created_at) before it may be sealed again. Once an attempt has
            // failed (`RegisterFailed`) or during planned evacuation off a
            // draining node, replace it directly rather than retrying the same
            // replica set or publishing onto a draining node.
            let grace_row = self
                .store
                .get_advance_transition(stream_id, expected_epoch)
                .await?;
            let within_grace = mode != SealMode::PlannedEvacuation
                && grace_row.as_ref().is_some_and(|r| {
                    r.activation != ActivationState::RegisterFailed
                        && r.created_age_ms < REGISTERING_LEASE_MS
                });
            let mut became_ready = false;
            if within_grace {
                match self
                    .ensure_epoch_primary_ready_until(stream_id, expected_epoch, seal_deadline)
                    .await
                {
                    Ok((epoch, _primary_addr)) if epoch == expected_epoch => {
                        // Became Ready: fall through to normal Phase 1 sealing.
                        became_ready = true;
                    }
                    Ok((epoch, _primary_addr)) => {
                        return self
                            .confirm_already_advanced_epoch_until(stream_id, epoch, seal_deadline)
                            .await;
                    }
                    Err(_) => {}
                }
            }
            if !became_ready {
                // The grace attempt finished (or expired) without reaching
                // Ready. Replace it atomically under not-Ready fencing rather
                // than sending `SealExtentNodePrepare` to replicas that may
                // not have received `RegisterExtent` yet (which would fence
                // `expected_epoch` on the EN and wedge readiness if Phase 1
                // fails with `UnknownStream`). If activation flipped to Ready
                // concurrently, `try_replace_unready_epoch_until` returns
                // `Ok(None)` and we fall through to normal Phase 1 sealing.
                if let Some((new_epoch, end_offset, new_primary)) = self
                    .try_replace_unready_epoch_until(
                        stream_id,
                        expected_epoch,
                        active.extent_id,
                        active.start_offset,
                        seal_deadline,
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
            } else if active.state == common::types::ExtentState::Flushed {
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
            self.resolve_committed_offset_with_replicas(
                stream_id,
                active.extent_id,
                active.start_offset,
                expected_epoch,
                &old_replicas,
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
        // successor extent, persist new stream_replica rows, and pre-claim the
        // epoch_transition row in `Registering` so we skip a second commit and
        // all intermediate reads before `RegisterExtent`.
        let (tx_result, preclaimed) = self
            .store
            .bump_epoch_and_seal_allocate_claimed(
                stream_id,
                expected_epoch,
                sealed_extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                &new_replicas,
                &reconciled_extents,
                &producer_state,
                "seal_and_advance_epoch",
            )
            .await?;

        match tx_result {
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                info!(
                    "Epoch seal: stream {} already advanced to epoch {} (concurrent seal); confirming primary readiness",
                    stream_id, current_epoch
                );
                self.confirm_already_advanced_epoch_until(stream_id, current_epoch, seal_deadline)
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

                info!(
                    "new extent {} allocated for stream {} at epoch {}, primary={new_primary_addr} (pending eager replica registration)",
                    new_extent_id, stream_id, new_epoch
                );

                // Drive the pre-claimed transition directly: RegisterExtent ACKs
                // from Primary + all Secondaries → activation Ready, and only
                // then Phase 2. Falls back to the full reconciler path if no
                // pre-claimed row was returned.
                let outcome = if let Some(pc) = preclaimed {
                    let config = common::types::StreamConfig {
                        stream_id,
                        replication_factor: new_replicas.len() as u8,
                        epoch: new_epoch,
                        storage_class: stream_row.storage_class,
                        timestamp_type: stream_row.timestamp_type,
                        policy: common::types::ExtentPolicy {
                            cache: stream_row.cache_extents,
                            min_capacity: stream_row.min_extent_capacity,
                            max_capacity: stream_row.max_extent_capacity,
                            scale_factor: stream_row.extent_growth_factor,
                            enable_extent_pool: stream_row.enable_extent_pool,
                        },
                    };
                    self.drive_preclaimed_transition_until(
                        &pc.transition,
                        super::epoch_reconciler::PreclaimedRegInputs {
                            config,
                            extent_id: new_extent_id,
                            start_offset: effective_end_offset,
                            replicas: new_replicas,
                            bootstrap: pc.bootstrap,
                        },
                        "seal_and_advance_epoch",
                        seal_deadline,
                    )
                    .await?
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
                    self.drive_transition_until(
                        &transition,
                        "seal_and_advance_epoch",
                        seal_deadline,
                    )
                    .await?
                };
                match outcome {
                    DriveOutcome::Activated(_) => {}
                    DriveOutcome::Superseded(latest) => {
                        let (confirmed_epoch, primary_addr) = self
                            .ensure_epoch_primary_ready_until(stream_id, latest, seal_deadline)
                            .await?;
                        return Ok(PlannedSealOutcome::Sealed {
                            new_epoch: confirmed_epoch,
                            end_offset: Offset(0),
                            new_primary: primary_addr,
                            degraded: false,
                            already_advanced: false,
                        });
                    }
                    DriveOutcome::Failed(e) => return Err(e),
                    DriveOutcome::Waiting => {
                        // Another concurrent driver holds the registration claim;
                        // wait for its Ready flip instead of duplicating work.
                        let (confirmed_epoch, primary_addr) = self
                            .ensure_epoch_primary_ready_until(stream_id, new_epoch, seal_deadline)
                            .await?;
                        return Ok(PlannedSealOutcome::Sealed {
                            new_epoch: confirmed_epoch,
                            end_offset: if confirmed_epoch == new_epoch {
                                Offset(effective_end_offset)
                            } else {
                                Offset(0)
                            },
                            new_primary: primary_addr,
                            degraded: confirmed_epoch == new_epoch && degraded,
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
