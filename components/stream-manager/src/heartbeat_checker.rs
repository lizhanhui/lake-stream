use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::future;
use log::{error, info, warn};
use tokio::sync::broadcast;

use crate::store::StreamManagerStore;

/// Maximum number of unhealthy streams failed over concurrently per batch
/// during a leader maintenance pass (ISSUE3-003).
const MAX_CONCURRENT_FAILOVERS: usize = 16;

/// Background task that manages SM leadership lease and checks for expired ExtentNode nodes.
///
/// Only the lease holder (leader) runs failover. All SM instances compete for
/// the lease on each check interval. For each expired node the leader:
/// 1. Marks the node as DEAD in metadata.
/// 2. Scans all active streams and fails over unhealthy streams with bounded
///    concurrency while renewing its leadership lease mid-pass (stopping
///    immediately if leadership is lost).
/// 3. Repairs any unready active extents (`primary_ready = 0`).
/// 4. Scans for stale sealed extents and delegates DR flush to secondaries.
///
/// Returns when the shutdown signal is received.
pub async fn run_heartbeat_checker(
    sm_store: Arc<StreamManagerStore>,
    node_id: String,
    check_interval: Duration,
    lease_duration_secs: u32,
    flush_staleness_threshold_ms: u32,
    mut shutdown_rx: broadcast::Receiver<()>,
) {
    info!("heartbeat checker started, interval={check_interval:?}");
    let mut is_leader = false;

    loop {
        // Acquire or renew leadership lease (runs immediately on first iteration
        // so the SM doesn't wait a full check_interval before competing).
        let store = sm_store.store();
        let lease_result = if is_leader {
            store.renew_leadership(&node_id, lease_duration_secs).await
        } else {
            store
                .try_acquire_leadership(&node_id, lease_duration_secs)
                .await
        };

        match lease_result {
            Ok(true) => {
                if !is_leader {
                    info!("acquired SM leadership lease");
                }
                is_leader = true;
            }
            Ok(false) => {
                if is_leader {
                    info!("lost SM leadership lease");
                }
                is_leader = false;
            }
            Err(e) => {
                warn!("leadership lease operation failed: {e}");
                is_leader = false;
            }
        }

        // Only check expired nodes and recover unhealthy/unready streams if we
        // hold the leadership lease.
        if is_leader {
            match check_expired_and_recover_with_lease(
                &sm_store,
                Some((node_id.as_str(), lease_duration_secs)),
            )
            .await
            {
                Ok((dead_count, recovered_count, repaired_count, still_leader)) => {
                    if !still_leader {
                        warn!(
                            "lost SM leadership lease mid-failover pass; aborting remaining work"
                        );
                        is_leader = false;
                    } else {
                        if dead_count > 0 || recovered_count > 0 || repaired_count > 0 {
                            info!(
                                "heartbeat checker tick: marked {dead_count} dead node(s), \
                                 failed over {recovered_count} stream(s), repaired {repaired_count} unready extent(s)"
                            );
                        }
                        // Scan for stale sealed extents and delegate flush to secondaries.
                        sm_store
                            .flush_stale_extents(flush_staleness_threshold_ms)
                            .await;
                    }
                }
                Err(e) => {
                    error!("heartbeat checker error: {e}");
                }
            }
        }

        // Wait for next check interval or shutdown signal.
        tokio::select! {
            _ = tokio::time::sleep(check_interval) => {}
            _ = shutdown_rx.recv() => {
                info!("heartbeat checker received shutdown signal");
                if is_leader
                    && let Err(e) = sm_store.store().release_leadership(&node_id).await
                {
                    warn!("failed to release leadership on shutdown: {e}");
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

/// Run one leader maintenance pass with bounded failover concurrency and mid-pass
/// leadership lease renewal (ISSUE3-003):
///
/// 1. Mark all heartbeat-expired `Alive` nodes as `Dead`.
/// 2. Scan **every** active stream independently of whether any node transitioned
///    on this tick (ISSUE-007). Collect streams whose Primary is not `Alive`
///    (including in-place restarts detected via `incarnation_id`, ISSUE3-001) OR
///    whose surviving replica count is below quorum.
/// 3. Fail over unhealthy streams in concurrent batches of `MAX_CONCURRENT_FAILOVERS`,
///    renewing the leadership lease whenever `lease_duration / 3` has elapsed and
///    stopping immediately if leadership is lost.
/// 4. Re-drive Primary `RegisterExtent` for any active extent still stuck at
///    `primary_ready = 0` (ISSUE-003).
///
/// Returns `(dead_nodes_marked, streams_failed_over, unready_extents_repaired, still_leader)`.
pub async fn check_expired_and_recover_with_lease(
    sm_store: &Arc<StreamManagerStore>,
    leader_lease: Option<(&str, u32)>,
) -> Result<(usize, usize, usize, bool), common::errors::StorageError> {
    let store = sm_store.store();
    let expired = store.get_expired_nodes().await?;
    let dead_count = expired.len();

    // Step 1: Mark all expired nodes DEAD first so placement during failover
    // excludes every newly-dead node.
    for node in &expired {
        info!(
            "node {} (addr={}) expired, marking DEAD",
            node.node_id, node.addr
        );
        store.mark_node_dead(&node.node_id).await?;
    }

    // Step 2: Scan ALL streams with an active extent, regardless of whether any
    // node expired on this tick.
    let active_streams = store.get_streams_with_active_extents().await?;
    let mut unhealthy = Vec::new();

    for (stream_id, epoch) in active_streams {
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
        let quorum = replicas.len() / 2 + 1;

        if primary_alive && alive_count >= quorum {
            continue;
        }

        unhealthy.push((
            stream_id,
            epoch,
            primary_alive,
            alive_count,
            replicas.len(),
            quorum,
        ));
    }

    // Step 3: Fail over unhealthy streams in bounded-concurrency batches,
    // renewing the leadership lease mid-pass and stopping if leadership is lost.
    let mut recovered_count = 0usize;
    let mut last_lease_renew = Instant::now();
    let renew_interval = leader_lease
        .map(|(_, secs)| Duration::from_secs(((secs / 3).max(1)) as u64))
        .unwrap_or(Duration::from_secs(3));

    for batch in unhealthy.chunks(MAX_CONCURRENT_FAILOVERS) {
        if let Some((leader_id, lease_secs)) = leader_lease
            && last_lease_renew.elapsed() >= renew_interval
        {
            match store.renew_leadership(leader_id, lease_secs).await {
                Ok(true) => {
                    last_lease_renew = Instant::now();
                }
                Ok(false) => {
                    return Ok((dead_count, recovered_count, 0, false));
                }
                Err(e) => {
                    warn!("heartbeat checker: mid-pass lease renewal failed: {e}");
                    return Ok((dead_count, recovered_count, 0, false));
                }
            }
        }

        let futs = batch.iter().map(
            |&(stream_id, epoch, primary_alive, alive_count, rf, quorum)| {
                let sm = Arc::clone(sm_store);
                async move {
                    warn!(
                        "heartbeat checker: triggering proactive failover for stream {} epoch {} \
                         (primary_alive={primary_alive}, alive={alive_count}/{rf}, quorum={quorum})",
                        stream_id, epoch,
                    );
                    match sm.seal_and_advance_epoch(stream_id, epoch).await {
                        Ok((new_epoch, end_offset, new_primary)) => {
                            info!(
                                "heartbeat checker: failed over stream {} from epoch {} to {} \
                                 (end_offset={}, new_primary={new_primary})",
                                stream_id, epoch, new_epoch, end_offset.0
                            );
                            true
                        }
                        Err(e) => {
                            warn!(
                                "heartbeat checker: proactive failover failed for stream {} epoch {} (will retry): {e}",
                                stream_id, epoch
                            );
                            false
                        }
                    }
                }
            },
        );

        let results = future::join_all(futs).await;
        recovered_count += results.into_iter().filter(|ok| *ok).count();
    }

    // Step 4: Re-drive Primary registration for any active extent whose metadata
    // committed but whose Primary has not yet acknowledged RegisterExtent.
    let repaired_count = sm_store.repair_unready_extents().await;

    Ok((dead_count, recovered_count, repaired_count, true))
}
