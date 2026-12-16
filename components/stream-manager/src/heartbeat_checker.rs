use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures_util::future;
use log::{error, info, warn};
use tokio::sync::{broadcast, oneshot};

use crate::metadata::SealedOnlyStreamInfo;
use crate::router::LeaderLeaseState;
use crate::store::StreamManagerStore;

/// Maximum number of unhealthy streams failed over concurrently per batch
/// during a leader maintenance pass (ISSUE3-003).
const MAX_CONCURRENT_FAILOVERS: usize = 16;

/// Safety-net grace window (seconds) before `heartbeat_checker` proactively
/// reopens an un-fenced (`epoch_sealed == 0`) stream with healthy replicas
/// whose latest extent has already transitioned to `Flushed` without an active
/// successor. Set generously above `DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS`
/// (10s) so healthy Primaries resuming `deferred_successor` in-place never race
/// with `heartbeat_checker` or suffer MySQL 1213 deadlocks.
const HEALTHY_BACKPRESSURE_REOPEN_GRACE_SECS: i64 = 30;

/// Decide whether `heartbeat_checker` should proactively reopen a stream with
/// no `Active` extent once `cluster_alive_nodes >= rf_quorum`.
fn should_reopen_sealed_only(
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

/// Metadata retention GC configuration for the leader maintenance loop (`CARBON-015`).
#[derive(Debug, Clone, Copy)]
pub struct MetadataGcConfig {
    /// Retention TTL in seconds (`0` disables metadata pruning).
    pub retention_secs: u64,
    /// Minimum interval between retention GC passes.
    pub interval: Duration,
    /// Maximum expired extent rows pruned per pass.
    pub batch_size: u32,
}

/// Background task that manages SM leadership lease and checks for expired ExtentNode nodes.
///
/// Only the lease holder (leader) runs failover. All SM instances compete for
/// the lease on each check interval. For each expired node the leader:
/// 1. Marks the node as DEAD in metadata.
/// 2. Scans all active streams and fails over unhealthy streams with bounded
///    concurrency while renewing its leadership lease continuously on a scoped
///    background task (stopping immediately if leadership is lost — ISSUE4-004).
/// 3. Drives any non-terminal epoch transitions (registration / Phase 2).
/// 4. Scans for stale sealed extents and delegates DR flush to secondaries.
/// 5. Periodically runs metadata retention GC (`CARBON-015`) when configured.
///
/// Returns when the shutdown signal is received.
#[allow(clippy::too_many_arguments)]
pub async fn run_heartbeat_checker(
    sm_store: Arc<StreamManagerStore>,
    node_id: String,
    peer_addr: String,
    leader_lease: Arc<LeaderLeaseState>,
    check_interval: Duration,
    lease_duration_secs: u32,
    flush_staleness_threshold_ms: u32,
    gc_config: MetadataGcConfig,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    use openraft::async_runtime::WatchReceiver;

    info!("heartbeat checker started, interval={check_interval:?}");
    let mut is_leader = leader_lease.is_leader();
    let mut last_gc_at: Option<Instant> = None;
    let mut reconcile_handle: Option<tokio::task::JoinHandle<()>> = None;
    let wake = sm_store.heartbeat_wake();
    let mut ticker = tokio::time::interval(check_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Consume the immediate first tick so iteration 1 runs right away and
    // subsequent ticks maintain a fixed cadence even if a pass takes work.
    ticker.tick().await;

    let mut raft_metrics_rx = sm_store
        .store()
        .raft_backend()
        .map(|rb| (rb.node_id(), rb.raft().metrics()));

    loop {
        // Acquire or renew leadership (OpenRaft quorum ReadIndex in Raft mode,
        // or `stream_manager_leadership` lease with `peer_addr` in MySQL mode).
        let store = sm_store.store();
        let metrics = sm_store.metrics();

        if let Some(rb) = store.raft_backend() {
            let (term, applied) = rb.raft_term_and_applied();
            metrics.set_raft_state(term, applied);
            metrics.update_rocksdb_metrics_cache(rb.rocksdb_metrics_snapshot());
        }

        let attempt_started = Instant::now();
        let lease_result = if is_leader {
            store
                .renew_leadership(&node_id, &peer_addr, lease_duration_secs)
                .await
        } else {
            store
                .try_acquire_leadership(&node_id, &peer_addr, lease_duration_secs)
                .await
        };

        let became_leader = match lease_result {
            Ok(true) => {
                let gained = !is_leader;
                if gained {
                    info!("acquired SM leadership (node_id={node_id}, peer_addr={peer_addr})");
                }
                if store.is_raft() {
                    leader_lease.mark_raft_leader(true);
                } else {
                    leader_lease.mark_mysql_lease_acquired(attempt_started, lease_duration_secs);
                }
                is_leader = true;
                gained
            }
            Ok(false) => {
                if is_leader {
                    info!("lost SM leadership");
                }
                leader_lease.clear();
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                is_leader = false;
                false
            }
            Err(e) => {
                warn!("leadership lease operation failed: {e}");
                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                leader_lease.clear();
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                is_leader = false;
                false
            }
        };
        metrics.set_leader(is_leader);

        if became_leader {
            sm_store.on_became_leader();
            if let Some(handle) = reconcile_handle.take() {
                handle.abort();
            }
            let reconcile_sm = Arc::clone(&sm_store);
            let reconcile_lease = Arc::clone(&leader_lease);
            let is_raft = store.is_raft();
            reconcile_handle = Some(tokio::spawn(async move {
                reconcile_sm
                    .reconcile_on_startup_while(move || {
                        if is_raft {
                            reconcile_lease.is_leader()
                        } else {
                            reconcile_lease.has_valid_mysql_lease()
                        }
                    })
                    .await;
            }));
        }

        // Refresh cached cluster inventory for non-blocking OTLP metrics export.
        match store.get_inventory_metrics().await {
            Ok(inv) => metrics.update_inventory_cache(inv),
            Err(e) => {
                warn!("heartbeat checker: inventory metrics query failed: {e}");
                metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
            }
        }

        // Only check expired nodes and recover unhealthy/unready streams if we
        // hold leadership. Renew continuously across the ENTIRE maintenance pass
        // (including the pre-failover stream scan, failover batches, reconciler
        // sweep, stale-flush delegation, and retention GC) and clear
        // `leader_lease` immediately on any renewal failure.
        if is_leader {
            let lease_lost = Arc::new(AtomicBool::new(false));
            let (stop_renew_tx, mut stop_renew_rx) = oneshot::channel::<()>();
            let renew_store = store.clone();
            let renew_id = node_id.clone();
            let renew_peer = peer_addr.clone();
            let renew_flag = Arc::clone(&lease_lost);
            let renew_lease_state = Arc::clone(&leader_lease);
            let renew_metrics = Arc::clone(metrics);
            let renew_interval = Duration::from_millis(
                ((lease_duration_secs as u64).saturating_mul(1000) / 3).clamp(250, 3_000),
            );
            let renew_handle = tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = &mut stop_renew_rx => break,
                        _ = tokio::time::sleep(renew_interval) => {
                            let t0 = Instant::now();
                            match renew_store
                                .renew_leadership(&renew_id, &renew_peer, lease_duration_secs)
                                .await
                            {
                                Ok(true) => {
                                    if !renew_store.is_raft() {
                                        renew_lease_state
                                            .mark_mysql_lease_acquired(t0, lease_duration_secs);
                                    }
                                }
                                Ok(false) => {
                                    renew_lease_state.clear();
                                    renew_metrics.set_leader(false);
                                    renew_flag.store(true, Ordering::Release);
                                    break;
                                }
                                Err(e) => {
                                    warn!("heartbeat checker: background lease renewal failed: {e}");
                                    renew_lease_state.clear();
                                    renew_metrics.set_leader(false);
                                    renew_flag.store(true, Ordering::Release);
                                    break;
                                }
                            }
                        }
                    }
                }
            });

            let pass_result = check_expired_and_recover_fenced(&sm_store, &lease_lost).await;
            let mut still_leader = !lease_lost.load(Ordering::Acquire);

            match pass_result {
                Ok((dead_count, recovered_count, repaired_count, pass_still_leader)) => {
                    still_leader = still_leader && pass_still_leader;
                    if !still_leader {
                        warn!("lost SM leadership mid-failover pass; aborting remaining work");
                    } else {
                        if dead_count > 0 || recovered_count > 0 || repaired_count > 0 {
                            info!(
                                "heartbeat checker tick: marked {dead_count} dead node(s), \
                                 failed over {recovered_count} stream(s), repaired {repaired_count} unready extent(s)"
                            );
                        }
                        if !lease_lost.load(Ordering::Acquire) {
                            // Scan for stale sealed extents and delegate flush to secondaries.
                            sm_store
                                .flush_stale_extents(flush_staleness_threshold_ms)
                                .await;
                        }

                        // Periodic metadata retention GC (`CARBON-015`).
                        if !lease_lost.load(Ordering::Acquire)
                            && gc_config.retention_secs > 0
                            && last_gc_at.is_none_or(|t| t.elapsed() >= gc_config.interval)
                        {
                            last_gc_at = Some(Instant::now());
                            match store
                                .prune_expired_metadata(
                                    gc_config.retention_secs,
                                    gc_config.batch_size,
                                )
                                .await
                            {
                                Ok(gc) => {
                                    metrics.gc_runs_ok_total.fetch_add(1, Ordering::Relaxed);
                                    if gc.extents_pruned > 0 || gc.replicas_pruned > 0 {
                                        metrics
                                            .gc_extents_pruned_total
                                            .fetch_add(gc.extents_pruned, Ordering::Relaxed);
                                        metrics
                                            .gc_replicas_pruned_total
                                            .fetch_add(gc.replicas_pruned, Ordering::Relaxed);
                                        info!(
                                            "metadata retention GC pruned {} extent(s) and {} orphaned replica(s) across {} stream(s)",
                                            gc.extents_pruned,
                                            gc.replicas_pruned,
                                            gc.streams_trimmed
                                        );
                                    }
                                }
                                Err(e) => {
                                    metrics.gc_runs_err_total.fetch_add(1, Ordering::Relaxed);
                                    metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                                    warn!("metadata retention GC error: {e}");
                                }
                            }
                        }
                    }
                }
                Err(e) => {
                    metrics.mysql_errors_total.fetch_add(1, Ordering::Relaxed);
                    error!("heartbeat checker error: {e}");
                }
            }

            let _ = stop_renew_tx.send(());
            let _ = renew_handle.await;

            if lease_lost.load(Ordering::Acquire) || !still_leader {
                is_leader = false;
                leader_lease.clear();
                metrics.set_leader(false);
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
            }
        }

        // Wait for next check interval, an urgent node incarnation/disconnect
        // wake-up, a Raft leadership change, or shutdown signal.
        let raft_leader_changed = async {
            match &mut raft_metrics_rx {
                Some((my_id, rx)) => loop {
                    if rx.changed().await.is_err() {
                        std::future::pending::<()>().await;
                    }
                    let m = rx.borrow_watched().clone();
                    metrics
                        .set_raft_state(m.current_term, m.last_applied.map_or(0, |id| id.index()));
                    let now_leader = m.current_leader == Some(*my_id);
                    if now_leader != is_leader {
                        break;
                    }
                },
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = ticker.tick() => {}
            _ = wake.notified() => {}
            _ = raft_leader_changed => {}
            _ = shutdown_rx.recv() => {
                info!("heartbeat checker received shutdown signal");
                if let Some(handle) = reconcile_handle.take() {
                    handle.abort();
                }
                if is_leader {
                    leader_lease.clear();
                    metrics.set_leader(false);
                    if let Err(e) = sm_store.store().release_leadership(&node_id).await {
                        warn!("failed to release leadership on shutdown: {e}");
                    }
                }
                break;
            }
        }
    }

    info!("heartbeat checker stopped");
}

/// Run one leader maintenance pass without mid-pass lease renewal (test helper).
///
/// Returns `(dead_nodes_marked, streams_failed_over, unready_extents_repaired)`.
pub async fn check_expired_and_recover(
    sm_store: &Arc<StreamManagerStore>,
) -> Result<(usize, usize, usize), common::errors::StorageError> {
    let (dead, recovered, repaired, _) =
        check_expired_and_recover_with_lease(sm_store, None).await?;
    Ok((dead, recovered, repaired))
}

/// Run one leader maintenance pass with bounded failover concurrency and
/// continuous background leadership lease renewal across the ENTIRE pass
/// (ISSUE3-003 / ISSUE4-004).
///
/// Returns `(dead_nodes_marked, streams_failed_over, unready_extents_repaired, still_leader)`.
pub async fn check_expired_and_recover_with_lease(
    sm_store: &Arc<StreamManagerStore>,
    leader_lease: Option<(&str, &str, u32)>,
) -> Result<(usize, usize, usize, bool), common::errors::StorageError> {
    let lease_lost = Arc::new(AtomicBool::new(false));
    let mut stop_renew_tx: Option<oneshot::Sender<()>> = None;
    let mut renew_handle: Option<tokio::task::JoinHandle<()>> = None;

    if let Some((leader_id, peer_addr, lease_secs)) = leader_lease {
        let (tx, mut rx) = oneshot::channel::<()>();
        let renew_store = sm_store.store().clone();
        let renew_id = leader_id.to_string();
        let renew_peer = peer_addr.to_string();
        let renew_flag = Arc::clone(&lease_lost);
        let interval =
            Duration::from_millis(((lease_secs as u64).saturating_mul(1000) / 3).clamp(250, 3_000));
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    _ = tokio::time::sleep(interval) => {
                        match renew_store
                            .renew_leadership(&renew_id, &renew_peer, lease_secs)
                            .await
                        {
                            Ok(true) => {}
                            Ok(false) => {
                                renew_flag.store(true, Ordering::Release);
                                break;
                            }
                            Err(e) => {
                                warn!("heartbeat checker: background lease renewal failed: {e}");
                                renew_flag.store(true, Ordering::Release);
                                break;
                            }
                        }
                    }
                }
            }
        });
        stop_renew_tx = Some(tx);
        renew_handle = Some(handle);
    }

    let res = check_expired_and_recover_fenced(sm_store, &lease_lost).await;

    if let Some(tx) = stop_renew_tx {
        let _ = tx.send(());
    }
    if let Some(handle) = renew_handle {
        let _ = handle.await;
    }

    res
}

async fn check_expired_and_recover_fenced(
    sm_store: &Arc<StreamManagerStore>,
    lease_lost: &Arc<AtomicBool>,
) -> Result<(usize, usize, usize, bool), common::errors::StorageError> {
    let store = sm_store.store();
    if lease_lost.load(Ordering::Acquire) {
        return Ok((0, 0, 0, false));
    }
    let expired = store.get_expired_nodes().await?;
    let mut dead_count = 0usize;

    // Step 1: Mark all expired nodes DEAD first so placement during failover
    // excludes every newly-dead node.
    for node in &expired {
        if lease_lost.load(Ordering::Acquire) {
            return Ok((dead_count, 0, 0, false));
        }
        info!(
            "node {} (addr={}) expired, marking DEAD",
            node.node_id, node.addr
        );
        store.mark_node_dead(&node.node_id).await?;
        dead_count += 1;
    }

    // Step 2: Scan ALL streams with an active extent, regardless of whether any
    // node expired on this tick. Also:
    // - Include healthy streams hosting a replica on a `Draining` node when enough
    //   strictly `Alive` peers exist for the stream's configured `RF/2 + 1` quorum
    //   (C2: never use degraded epoch's replica count as the quorum threshold).
    // - Gently auto-re-expand degraded epochs (`alive_count < configured_rf`) back
    //   to full `RF` once `cluster_alive_nodes >= configured_rf` (capped per tick
    //   to avoid failover bursts). Placement strictly uses `NodeState::Alive` nodes,
    //   so an unrelated `Draining` node never blocks cluster-wide re-expansion (ISO-6).
    const MAX_REEXPANSIONS_PER_TICK: usize = 4;

    // Batch-load `(stream_id, epoch, replication_factor)` in a single query (`R2-7`)
    // so steady-state ticks never issue per-stream `get_stream_replication_factor` lookups.
    let active_streams = store.get_streams_with_mutable_extents_and_rf().await?;
    let draining_streams: std::collections::HashSet<_> =
        match store.get_active_streams_on_draining_nodes().await {
            Ok(list) => list.into_iter().collect(),
            Err(e) => {
                warn!("heartbeat checker: get_active_streams_on_draining_nodes failed: {e}");
                std::collections::HashSet::new()
            }
        };
    let alive_nodes = match store.get_alive_nodes().await {
        Ok(nodes) => nodes,
        Err(e) => {
            warn!("heartbeat checker: get_alive_nodes failed: {e}");
            Vec::new()
        }
    };
    let cluster_alive_nodes = alive_nodes.len();
    let alive_by_addr: std::collections::HashMap<&str, &crate::metadata::NodeRow> =
        alive_nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
    // Per-tick cache of fast TCP reachability probes for strictly-`Alive` nodes
    // used by both `DrainEvacuation` (Model 1 Secondary skip verification) and
    // `ReexpandDegraded` (preventing sealing a healthy degraded epoch onto a
    // recently crashed node whose heartbeat has not yet expired).
    let probe_cache = tokio::sync::Mutex::new(std::collections::HashMap::<String, bool>::new());

    #[derive(Clone, Copy)]
    enum SweepReason {
        Failure,
        DrainEvacuation,
        ReexpandDegraded,
        ReopenSealedOnly,
    }

    #[derive(Clone, Copy)]
    struct SweepItem {
        stream_id: common::types::StreamId,
        epoch: common::types::Epoch,
        primary_alive: bool,
        alive_count: usize,
        target_rf: usize,
        quorum: usize,
        reason: SweepReason,
    }

    let mut work: Vec<SweepItem> = Vec::new();
    let mut reexpansions_queued = 0usize;

    for (stream_id, epoch, configured_rf_u8) in active_streams {
        if lease_lost.load(Ordering::Acquire) {
            return Ok((dead_count, 0, 0, false));
        }
        let configured_rf = configured_rf_u8 as usize;
        let replicas = match store.get_replicas_with_liveness(stream_id, epoch).await {
            Ok(r) => r,
            Err(e) => {
                warn!(
                    "heartbeat checker: get_replicas_with_liveness({}, {}) failed: {e}",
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
            work.push(SweepItem {
                stream_id,
                epoch,
                primary_alive,
                alive_count,
                target_rf: replicas.len(),
                quorum: epoch_quorum,
                reason: SweepReason::Failure,
            });
            continue;
        }

        // Healthy stream on a `Draining` node: use configured RF quorum (C2).
        // Unified Model 1 rule (ISO-5): share the same RF >= 3 Secondary skip
        // predicate (+ suspect/TCP reachability check) with `IsolateNode`
        // (`Planned` and `Panic`) so background ticks never degrade quorum-safe
        // `RF >= 3` Secondaries when no spare `Alive` node exists.
        if draining_streams.contains(&(stream_id, epoch)) {
            let rf_quorum = configured_rf / 2 + 1;
            if cluster_alive_nodes >= rf_quorum {
                let replicas_with_state = match store
                    .get_replicas_with_node_state(stream_id, epoch)
                    .await
                {
                    Ok(r) => Some(r),
                    Err(e) => {
                        warn!(
                            "heartbeat checker: get_replicas_with_node_state({}, {}) failed during drain check: {e}",
                            stream_id, epoch
                        );
                        None
                    }
                };
                // Re-verify that at least one live replica is still `Draining`.
                // `unisolate_node` may have flipped a Secondary back to `Alive`
                // between `get_active_streams_on_draining_nodes()` and
                // `get_alive_nodes()`; without this check `cluster_alive_nodes >= rf`
                // would spuriously evacuate an already-healthy stream.
                let still_has_draining_replica = replicas_with_state.as_ref().is_none_or(|list| {
                    list.iter()
                        .any(|(r, st)| r.is_alive && *st == common::types::NodeState::Draining)
                });
                if still_has_draining_replica {
                    let skip_secondary = if cluster_alive_nodes < configured_rf {
                        match replicas_with_state.as_deref() {
                            Some(list) => {
                                sm_store
                                    .should_skip_draining_secondary_evacuation_verified(
                                        list,
                                        configured_rf,
                                        &alive_nodes,
                                        &alive_by_addr,
                                        &probe_cache,
                                        None,
                                    )
                                    .await
                            }
                            None => false,
                        }
                    } else {
                        false
                    };
                    if !skip_secondary {
                        work.push(SweepItem {
                            stream_id,
                            epoch,
                            primary_alive,
                            alive_count,
                            target_rf: configured_rf,
                            quorum: rf_quorum,
                            reason: SweepReason::DrainEvacuation,
                        });
                    }
                    continue;
                }
            } else {
                continue;
            }
        }

        // Healthy degraded epoch (`alive_count < configured_rf` — covering both
        // degraded replica lists `replicas.len() < configured_rf` and in-place
        // Secondary restarts whose old incarnation is dead while the node rejoined
        // with a new incarnation, P1-6): when full RF capacity of strictly-`Alive`
        // nodes is genuinely available (even if an unrelated node is `Draining`,
        // ISO-6), gently re-expand. Guard against sealing a healthy degraded stream
        // onto a node that just crashed and has not yet expired its heartbeat
        // (`is_node_suspect` + fast cached TCP probe).
        if reexpansions_queued < MAX_REEXPANSIONS_PER_TICK
            && alive_count < configured_rf
            && cluster_alive_nodes >= configured_rf
        {
            let mut reachable_for_reexpand = alive_count;
            for node in &alive_nodes {
                if replicas
                    .iter()
                    .any(|r| r.is_alive && r.node_addr == node.addr)
                {
                    continue;
                }
                if sm_store
                    .is_alive_peer_reachable_cached(&node.addr, &alive_by_addr, &probe_cache)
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
                work.push(SweepItem {
                    stream_id,
                    epoch,
                    primary_alive,
                    alive_count,
                    target_rf: configured_rf,
                    quorum: configured_rf / 2 + 1,
                    reason: SweepReason::ReexpandDegraded,
                });
            }
        }
    }

    // Also reopen any stream with NO active extent (e.g., sealed as `SealedOnly`
    // via `IsolateMode::Panic` or graceful `SIGTERM` on `N = 2, RF = 2`) as soon
    // as `cluster_alive_nodes >= RF/2 + 1` write-quorum capacity returns.
    //
    // Distinguish SM-fenced epochs (`epoch_sealed == true`) from healthy Primary
    // Stage 1 backpressure `SealedOnly` streams (`epoch_sealed == false`), whose
    // latest extent may have just flipped `Sealed -> Flushed` seconds before the
    // Primary's proactive `deferred_successor` resume delivers `UpdateExtentSealed`.
    match store.get_streams_without_mutable_extent().await {
        Ok(sealed_only_streams) => {
            for info in sealed_only_streams {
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
                                "heartbeat checker: get_replicas_with_liveness({}, {}) failed for sealed-only check: {e}",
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
                work.push(SweepItem {
                    stream_id: info.stream_id,
                    epoch: info.epoch,
                    primary_alive: false,
                    alive_count: 0,
                    target_rf: configured_rf,
                    quorum: rf_quorum,
                    reason: SweepReason::ReopenSealedOnly,
                });
            }
        }
        Err(e) => {
            warn!("heartbeat checker: get_streams_without_mutable_extent failed: {e}");
        }
    }

    // Step 3: Fail over / evacuate / re-expand streams in bounded-concurrency
    // batches, aborting immediately if the pass-wide renewer observed lease loss
    // (ISSUE4-004) so overlapping failover passes never run across Stream Managers.
    let mut recovered_count = 0usize;
    for batch in work.chunks(MAX_CONCURRENT_FAILOVERS) {
        if lease_lost.load(Ordering::Acquire) {
            break;
        }

        let futs = batch.iter().map(|&item| {
            let SweepItem {
                stream_id,
                epoch,
                primary_alive,
                alive_count,
                target_rf: rf,
                quorum,
                reason,
            } = item;
            let sm = Arc::clone(sm_store);
            let lost = Arc::clone(lease_lost);
            async move {
                    if lost.load(Ordering::Acquire) {
                        return false;
                    }
                    match reason {
                        SweepReason::Failure => {
                            warn!(
                                "heartbeat checker: triggering proactive failover for stream {} epoch {} \
                                 (primary_alive={primary_alive}, alive={alive_count}/{rf}, quorum={quorum})",
                                stream_id, epoch,
                            );
                            match sm.seal_and_advance_epoch(stream_id, epoch).await {
                                Ok((new_epoch, end_offset, new_primary)) => {
                                    sm.metrics()
                                        .proactive_failovers_ok_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    info!(
                                        "heartbeat checker: failed over stream {} from epoch {} to {} \
                                         (end_offset={}, new_primary={new_primary})",
                                        stream_id, epoch, new_epoch, end_offset.0
                                    );
                                    true
                                }
                                Err(e) => {
                                    sm.metrics()
                                        .proactive_failovers_err_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    warn!(
                                        "heartbeat checker: proactive failover failed for stream {} epoch {} (will retry): {e}",
                                        stream_id, epoch
                                    );
                                    false
                                }
                            }
                        }
                        SweepReason::DrainEvacuation
                        | SweepReason::ReexpandDegraded
                        | SweepReason::ReopenSealedOnly => {
                            let label = match reason {
                                SweepReason::DrainEvacuation => "drain evacuation",
                                SweepReason::ReexpandDegraded => "degraded-RF re-expansion",
                                SweepReason::ReopenSealedOnly => "sealed-only stream reopen",
                                SweepReason::Failure => unreachable!(),
                            };
                            info!(
                                "heartbeat checker: triggering {label} for stream {} epoch {} \
                                 (alive={alive_count}, target_rf={rf}, quorum={quorum})",
                                stream_id, epoch,
                            );
                            match sm.seal_and_advance_epoch_planned(stream_id, epoch).await {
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
                                        "heartbeat checker: {label} moved stream {} from epoch {} to {} \
                                         (end_offset={}, new_primary={new_primary}, degraded={degraded})",
                                        stream_id, epoch, new_epoch, end_offset.0
                                    );
                                    true
                                }
                                Ok(crate::store::PlannedSealOutcome::SkippedInsufficientPeers {
                                    configured_rf,
                                    required_quorum,
                                    available_alive,
                                }) => {
                                    warn!(
                                        "heartbeat checker: skipped {label} for stream {} epoch {} — need >= {required_quorum} Alive nodes (RF={configured_rf}), only {available_alive} available",
                                        stream_id, epoch
                                    );
                                    false
                                }
                                Err(e) => {
                                    sm.metrics()
                                        .proactive_failovers_err_total
                                        .fetch_add(1, Ordering::Relaxed);
                                    warn!(
                                        "heartbeat checker: {label} failed for stream {} epoch {} (will retry): {e}",
                                        stream_id, epoch
                                    );
                                    false
                                }
                            }
                        }
                    }
                }
            },
        );

        let results = future::join_all(futs).await;
        recovered_count += results.into_iter().filter(|ok| *ok).count();
    }

    if lease_lost.load(Ordering::Acquire) {
        return Ok((dead_count, recovered_count, 0, false));
    }

    // Step 4: Drive any non-terminal epoch transitions (registration claims,
    // ready flips, pending Phase 2 deliveries) oldest-first (ISSUE5-001).
    let repaired_count = sm_store.reconcile_sweep(16).await;
    if repaired_count > 0 {
        sm_store
            .metrics()
            .unready_extents_repaired_total
            .fetch_add(repaired_count as u64, Ordering::Relaxed);
        info!("heartbeat checker: repaired {repaired_count} epoch transition(s)");
    }

    Ok((
        dead_count,
        recovered_count,
        repaired_count,
        !lease_lost.load(Ordering::Acquire),
    ))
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
        // Panic isolation (`seal_epoch_only`) + UnisolateNode on the same nodes:
        // replicas are all Alive and flush happened 0s ago, yet SM MUST reopen immediately.
        let info = sample_info(true, false, 0);
        assert!(should_reopen_sealed_only(&info, true, 3, 2));
    }

    #[test]
    fn reopens_immediately_when_current_epoch_replicas_are_unhealthy() {
        // Graceful SIGTERM SealedOnly on N=2/RF=2 or node crash: primary is dead.
        let info = sample_info(false, false, 0);
        assert!(should_reopen_sealed_only(&info, false, 1, 2));
        // Primary alive, but quorum lost (1 of 3 alive < quorum 2).
        assert!(should_reopen_sealed_only(&info, true, 1, 2));
    }

    #[test]
    fn skips_healthy_stream_with_unflushed_immutable_s3_extent() {
        let info = sample_info(false, true, 120);
        assert!(!should_reopen_sealed_only(&info, true, 3, 2));
    }

    #[test]
    fn skips_healthy_just_flushed_backpressure_stream_within_grace_window() {
        // Primary Stage 1 backpressure: E1 just transitioned Sealed -> Flushed (age 0..29s)
        // while Primary is resuming `deferred_successor` in-place.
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
