//! Stream replication & transition controller (`StreamController`).
//!
//! Single responsibility: keep every stream's desired replica set healthy,
//! placed, activated, and converged to `Ready`:
//! 1. Proactive failover of active streams whose Primary died or whose live
//!    replicas dropped below write quorum (`Failure`).
//! 2. Non-terminal `epoch_transition` reconciliation (`reconcile_sweep`):
//!    declarative `Epoch(0)` initial placement, `Pending` `RegisterExtent`
//!    retries, `Dead`/`Draining`/`Suspect` unready-epoch replacement, and
//!    Phase 2 `SealCommit` finalization.
//! 3. Degraded-RF re-expansion (`ReexpandDegraded`) once full RF of reachable
//!    strictly-`Alive` nodes is available.
//! 4. Reopening `SealedOnly` streams (`ReopenSealedOnly`) once write quorum
//!    capacity returns.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::errors::StorageError;
use common::types::{Epoch, StreamId};
use futures_util::future;
use log::{info, warn};

use super::{MAX_CONCURRENT_FAILOVERS, ReconcileContext};
use crate::metadata::SealedOnlyStreamInfo;
use crate::router::LeaderLeaseState;
use crate::store::{StreamManagerStore, TRANSITION_SWEEP_BATCH_SIZE};

/// Cap degraded-RF re-expansions per pass to avoid cluster-wide failover bursts.
const MAX_REEXPANSIONS_PER_TICK: usize = 4;

/// Safety-net grace window (seconds) before `StreamController` proactively
/// reopens an un-fenced (`epoch_sealed == false`) stream with healthy replicas
/// whose latest extent has already transitioned to `Flushed` without an active
/// successor. Set generously above `DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS`
/// (10s) so healthy Primaries resuming `deferred_successor` in-place never race
/// with the controller or suffer MySQL 1213 deadlocks.
const HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS: i64 = 30;

/// Decide whether `StreamController` should proactively reopen a stream with
/// no `Active` extent once `cluster_alive_nodes >= rf_quorum`.
pub(crate) fn should_reopen_sealed_only(
    info: &SealedOnlyStreamInfo,
    primary_alive: bool,
    alive_count: usize,
    epoch_quorum: usize,
) -> bool {
    if info.epoch_sealed {
        // SM explicitly fenced this epoch via `seal_epoch_only` (e.g. Panic isolation):
        // it cannot resume in-place and must reopen immediately once quorum returns.
        return true;
    }
    if !primary_alive || alive_count < epoch_quorum {
        // Current epoch's replica set is unhealthy (e.g. SIGTERM SealedOnly shutdown
        // or node crash): reopen immediately on surviving/fresh Alive nodes.
        return true;
    }
    if info.has_immutable_s3 {
        // Healthy Primary still has unflushed Sealed S3 extent(s) (active COS flush or
        // CARBON-016 unrecoverable lagging-replica guard).
        return false;
    }
    // Healthy Primary whose latest extent just flipped Sealed -> Flushed: skip during
    // grace window while Primary resumes `deferred_successor` in-place; reopen only as
    // a safety net if the stream remains without an Active extent past the threshold.
    info.last_activity_age_secs >= HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS
}

pub struct StreamController;

#[derive(Clone, Copy)]
struct FailureItem {
    stream_id: StreamId,
    epoch: Epoch,
    primary_alive: bool,
    alive_count: usize,
    target_rf: usize,
    quorum: usize,
}

#[derive(Clone, Copy)]
enum CapacityReason {
    ReexpandDegraded,
    ReopenSealedOnly,
}

#[derive(Clone, Copy)]
struct CapacityItem {
    stream_id: StreamId,
    epoch: Epoch,
    alive_count: usize,
    target_rf: usize,
    quorum: usize,
    reason: CapacityReason,
}

impl StreamController {
    /// Dedicated leadership-fenced loop for non-terminal `epoch_transition`
    /// reconciliation (`CreateStream` `Epoch(0)` placement, `Pending` activation,
    /// and Phase 2 delivery). Running on its own controller task prevents slow
    /// blackhole failovers or drains in `NodeController` / `reconcile_failures`
    /// from head-of-line blocking newly created streams, while still terminating
    /// immediately on leadership loss or SM shutdown.
    pub(crate) fn spawn_transition_loop(
        sm_store: Arc<StreamManagerStore>,
        leader_lease: Arc<LeaderLeaseState>,
        is_raft: bool,
        resync_interval: Duration,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let wake = sm_store.transition_wake();
            let mut ticker = tokio::time::interval(resync_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                let still_leader = if is_raft {
                    leader_lease.is_leader()
                } else {
                    leader_lease.has_valid_mysql_lease()
                };
                if !still_leader {
                    break;
                }
                match sm_store.reconcile_sweep(TRANSITION_SWEEP_BATCH_SIZE).await {
                    Ok(repaired) if repaired > 0 => {
                        sm_store
                            .metrics()
                            .unready_extents_repaired_total
                            .fetch_add(repaired as u64, Ordering::Relaxed);
                        info!(
                            "stream controller: transition loop repaired {repaired} epoch transition(s)"
                        );
                    }
                    Ok(_) => {}
                    Err(e) => {
                        sm_store
                            .metrics()
                            .mysql_errors_total
                            .fetch_add(1, Ordering::Relaxed);
                        warn!("stream controller: transition loop sweep failed: {e}");
                    }
                }
                tokio::select! {
                    _ = wake.notified() => {}
                    _ = ticker.tick() => {}
                }
            }
        })
    }

    /// Step 2: Drive non-terminal `epoch_transition` rows first (initial `Epoch(0)`
    /// placement, `Pending` registration retries, and Phase 2 commits) so newly
    /// created streams are never head-of-line blocked behind a blackhole failover
    /// timeout on an unrelated stream, then recover active streams with dead
    /// primaries / lost quorum.
    pub(crate) async fn reconcile_failures_and_transitions(
        ctx: &ReconcileContext<'_>,
    ) -> Result<(usize, usize), StorageError> {
        let repaired_count = ctx
            .sm_store
            .reconcile_sweep(TRANSITION_SWEEP_BATCH_SIZE)
            .await?;
        if repaired_count > 0 {
            ctx.sm_store
                .metrics()
                .unready_extents_repaired_total
                .fetch_add(repaired_count as u64, Ordering::Relaxed);
            info!("stream controller: repaired {repaired_count} epoch transition(s)");
        }
        if ctx.is_lease_lost() {
            return Ok((0, repaired_count));
        }

        let store = ctx.sm_store.store();
        let active_streams = store.get_streams_with_mutable_extents_and_rf().await?;

        let mut failures: Vec<FailureItem> = Vec::new();
        for (stream_id, epoch, _configured_rf_u8) in active_streams {
            if ctx.is_lease_lost() {
                return Ok((0, repaired_count));
            }
            let replicas = match store.get_replicas_with_liveness(stream_id, epoch).await {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        "stream controller: get_replicas_with_liveness({}, {}) failed: {e}",
                        stream_id, epoch
                    );
                    continue;
                }
            };
            if replicas.is_empty() {
                continue;
            }
            let primary_alive = replicas.iter().any(|r| r.role == 0 && r.is_alive);
            let alive_count = replicas.iter().filter(|r| r.is_alive).count();
            let epoch_quorum = replicas.len() / 2 + 1;
            if !primary_alive || alive_count < epoch_quorum {
                failures.push(FailureItem {
                    stream_id,
                    epoch,
                    primary_alive,
                    alive_count,
                    target_rf: replicas.len(),
                    quorum: epoch_quorum,
                });
            }
        }

        if !failures.is_empty() {
            ctx.note_backlog();
        }
        let mut recovered_count = 0usize;
        for batch in failures.chunks(MAX_CONCURRENT_FAILOVERS) {
            if ctx.is_lease_lost() {
                return Ok((recovered_count, repaired_count));
            }
            let futs = batch.iter().map(|&item| {
                let sm = Arc::clone(ctx.sm_store);
                let lost = Arc::clone(ctx.lease_lost);
                async move {
                    if lost.load(Ordering::Acquire) {
                        return false;
                    }
                    warn!(
                        "stream controller: triggering proactive failover for stream {} epoch {} \
                         (primary_alive={}, alive={}/{}, quorum={})",
                        item.stream_id,
                        item.epoch,
                        item.primary_alive,
                        item.alive_count,
                        item.target_rf,
                        item.quorum,
                    );
                    match sm.seal_and_advance_epoch(item.stream_id, item.epoch).await {
                        Ok((new_epoch, end_offset, new_primary)) => {
                            sm.metrics()
                                .proactive_failovers_ok_total
                                .fetch_add(1, Ordering::Relaxed);
                            info!(
                                "stream controller: failed over stream {} from epoch {} to {} \
                                 (end_offset={}, new_primary={new_primary})",
                                item.stream_id, item.epoch, new_epoch, end_offset.0
                            );
                            true
                        }
                        Err(e) => {
                            sm.metrics()
                                .proactive_failovers_err_total
                                .fetch_add(1, Ordering::Relaxed);
                            warn!(
                                "stream controller: proactive failover failed for stream {} epoch {} (will retry): {e}",
                                item.stream_id, item.epoch
                            );
                            false
                        }
                    }
                }
            });
            let results = future::join_all(futs).await;
            recovered_count += results.into_iter().filter(|ok| *ok).count();
        }

        Ok((recovered_count, repaired_count))
    }

    /// Step 4: Gently re-expand healthy degraded epochs back to full `RF` and
    /// reopen `SealedOnly` streams once write-quorum capacity returns.
    pub(crate) async fn reconcile_capacity(
        ctx: &ReconcileContext<'_>,
    ) -> Result<usize, StorageError> {
        if ctx.is_lease_lost() {
            return Ok(0);
        }

        let store = ctx.sm_store.store();
        let cluster_alive_nodes = ctx.cluster_alive_nodes();
        let alive_by_addr = ctx.alive_by_addr();

        let active_streams = store.get_streams_with_mutable_extents_and_rf().await?;
        let draining_streams: HashSet<(StreamId, Epoch)> = store
            .get_active_streams_on_draining_nodes()
            .await?
            .into_iter()
            .collect();

        let mut work: Vec<CapacityItem> = Vec::new();
        let mut reexpansions_queued = 0usize;

        for (stream_id, epoch, configured_rf_u8) in active_streams {
            if ctx.is_lease_lost() {
                return Ok(0);
            }
            if reexpansions_queued >= MAX_REEXPANSIONS_PER_TICK {
                break;
            }
            let configured_rf = configured_rf_u8 as usize;
            if cluster_alive_nodes < configured_rf || draining_streams.contains(&(stream_id, epoch))
            {
                continue;
            }

            let replicas = match store.get_replicas_with_liveness(stream_id, epoch).await {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        "stream controller: get_replicas_with_liveness({}, {}) failed: {e}",
                        stream_id, epoch
                    );
                    continue;
                }
            };
            if replicas.is_empty() {
                continue;
            }

            let primary_alive = replicas.iter().any(|r| r.role == 0 && r.is_alive);
            let alive_count = replicas.iter().filter(|r| r.is_alive).count();
            let epoch_quorum = replicas.len() / 2 + 1;
            if !primary_alive || alive_count < epoch_quorum || alive_count >= configured_rf {
                continue;
            }
            ctx.note_backlog();

            let mut reachable_for_reexpand = alive_count;
            for node in &ctx.alive_nodes {
                if replicas
                    .iter()
                    .any(|r| r.is_alive && r.node_addr == node.addr)
                {
                    continue;
                }
                if ctx
                    .sm_store
                    .is_alive_peer_reachable_cached(&node.addr, &alive_by_addr, &ctx.probe_cache)
                    .await
                {
                    reachable_for_reexpand += 1;
                    if reachable_for_reexpand >= configured_rf {
                        break;
                    }
                }
            }
            if reachable_for_reexpand >= configured_rf {
                reexpansions_queued += 1;
                work.push(CapacityItem {
                    stream_id,
                    epoch,
                    alive_count,
                    target_rf: configured_rf,
                    quorum: configured_rf / 2 + 1,
                    reason: CapacityReason::ReexpandDegraded,
                });
            }
        }

        let sealed_only_streams = store.get_streams_without_mutable_extent().await?;
        if !sealed_only_streams.is_empty() {
            ctx.note_backlog();
        }
        for info in sealed_only_streams {
            if ctx.is_lease_lost() {
                return Ok(0);
            }
            let configured_rf = info.replication_factor as usize;
            let rf_quorum = configured_rf / 2 + 1;
            if cluster_alive_nodes < rf_quorum {
                continue;
            }
            if !info.epoch_sealed {
                let replicas = match store
                    .get_replicas_with_liveness(info.stream_id, info.epoch)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        warn!(
                            "stream controller: get_replicas_with_liveness({}, {}) failed for sealed-only check: {e}",
                            info.stream_id, info.epoch
                        );
                        continue;
                    }
                };
                if replicas.is_empty() {
                    continue;
                }
                let primary_alive = replicas.iter().any(|r| r.role == 0 && r.is_alive);
                let alive_count = replicas.iter().filter(|r| r.is_alive).count();
                let epoch_quorum = replicas.len() / 2 + 1;
                if !should_reopen_sealed_only(&info, primary_alive, alive_count, epoch_quorum) {
                    continue;
                }
            }
            work.push(CapacityItem {
                stream_id: info.stream_id,
                epoch: info.epoch,
                alive_count: 0,
                target_rf: configured_rf,
                quorum: rf_quorum,
                reason: CapacityReason::ReopenSealedOnly,
            });
        }

        let mut converged_count = 0usize;
        for batch in work.chunks(MAX_CONCURRENT_FAILOVERS) {
            if ctx.is_lease_lost() {
                break;
            }
            let futs = batch.iter().map(|&item| {
                let sm = Arc::clone(ctx.sm_store);
                let lost = Arc::clone(ctx.lease_lost);
                async move {
                    if lost.load(Ordering::Acquire) {
                        return false;
                    }
                    let label = match item.reason {
                        CapacityReason::ReexpandDegraded => "degraded-RF re-expansion",
                        CapacityReason::ReopenSealedOnly => "sealed-only stream reopen",
                    };
                    info!(
                        "stream controller: triggering {label} for stream {} epoch {} \
                         (alive={}, target_rf={}, quorum={})",
                        item.stream_id, item.epoch, item.alive_count, item.target_rf, item.quorum,
                    );
                    let seal_res = match item.reason {
                        CapacityReason::ReexpandDegraded => {
                            sm.seal_and_advance_epoch_for_reexpand(item.stream_id, item.epoch)
                                .await
                        }
                        CapacityReason::ReopenSealedOnly => {
                            sm.seal_and_advance_epoch_planned(item.stream_id, item.epoch)
                                .await
                        }
                    };
                    match seal_res {
                        Ok(crate::store::PlannedSealOutcome::Sealed {
                            new_epoch,
                            end_offset,
                            new_primary,
                            degraded,
                            ..
                        }) => {
                            sm.metrics()
                                .proactive_failovers_ok_total
                                .fetch_add(1, Ordering::Relaxed);
                            info!(
                                "stream controller: {label} moved stream {} from epoch {} to {} \
                                 (end_offset={}, new_primary={new_primary}, degraded={degraded})",
                                item.stream_id, item.epoch, new_epoch, end_offset.0
                            );
                            true
                        }
                        Ok(crate::store::PlannedSealOutcome::SkippedInsufficientPeers {
                            configured_rf,
                            required_quorum,
                            available_alive,
                        }) => {
                            warn!(
                                "stream controller: skipped {label} for stream {} epoch {} — need >= {required_quorum} Alive nodes (RF={configured_rf}), only {available_alive} available",
                                item.stream_id, item.epoch
                            );
                            false
                        }
                        Err(e) => {
                            sm.metrics()
                                .proactive_failovers_err_total
                                .fetch_add(1, Ordering::Relaxed);
                            warn!(
                                "stream controller: {label} failed for stream {} epoch {} (will retry): {e}",
                                item.stream_id, item.epoch
                            );
                            false
                        }
                    }
                }
            });
            let results = future::join_all(futs).await;
            converged_count += results.into_iter().filter(|ok| *ok).count();
        }

        Ok(converged_count)
    }
}

#[cfg(test)]
mod tests {
    use common::types::{Epoch, StreamId};

    use super::*;

    fn sample_info(
        epoch_sealed: bool,
        has_immutable_s3: bool,
        last_activity_age_secs: i64,
    ) -> SealedOnlyStreamInfo {
        SealedOnlyStreamInfo {
            stream_id: StreamId(7),
            epoch: Epoch(3),
            replication_factor: 3,
            epoch_sealed,
            has_immutable_s3,
            last_activity_age_secs,
        }
    }

    #[test]
    fn reopens_immediately_when_sm_fenced_epoch_sealed_even_with_healthy_replicas() {
        let info = sample_info(true, false, 0);
        assert!(should_reopen_sealed_only(&info, true, 3, 2));
    }

    #[test]
    fn reopens_immediately_when_current_epoch_replicas_are_unhealthy() {
        let info = sample_info(false, false, 0);
        assert!(should_reopen_sealed_only(&info, false, 1, 2));
        assert!(should_reopen_sealed_only(&info, true, 1, 2));
    }

    #[test]
    fn skips_healthy_stream_with_unflushed_immutable_s3_extent() {
        let info = sample_info(false, true, 120);
        assert!(!should_reopen_sealed_only(&info, true, 3, 2));
    }

    #[test]
    fn skips_healthy_just_flushed_backpressure_stream_within_grace_window() {
        assert!(!should_reopen_sealed_only(
            &sample_info(false, false, 0),
            true,
            3,
            2
        ));
        assert!(!should_reopen_sealed_only(
            &sample_info(false, false, HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS - 1),
            true,
            3,
            2
        ));
    }

    #[test]
    fn reopens_healthy_flushed_stream_as_safety_net_after_grace_window() {
        let info = sample_info(false, false, HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS);
        assert!(should_reopen_sealed_only(&info, true, 3, 2));
    }
}
