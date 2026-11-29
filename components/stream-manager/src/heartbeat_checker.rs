use std::sync::Arc;
use std::time::Duration;

use log::{error, info, warn};
use tokio::sync::broadcast;

use crate::store::StreamManagerStore;

/// Background task that manages SM leadership lease and checks for expired ExtentNode nodes.
///
/// Only the lease holder (leader) runs failover. All SM instances compete for
/// the lease on each check interval. For each expired node the leader:
/// 1. Marks the node as DEAD in metadata.
/// 2. Resolves the true committed offset from surviving replicas.
/// 3. Seals and allocates replacement extents with proper RF and RegisterExtent.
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
            match check_expired_and_recover(&sm_store).await {
                Ok((dead_count, recovered_count, repaired_count)) => {
                    if dead_count > 0 || recovered_count > 0 || repaired_count > 0 {
                        info!(
                            "heartbeat checker tick: marked {dead_count} dead node(s), \
                             failed over {recovered_count} stream(s), repaired {repaired_count} unready extent(s)"
                        );
                    }
                }
                Err(e) => {
                    error!("heartbeat checker error: {e}");
                }
            }

            // Scan for stale sealed extents and delegate flush to secondaries.
            sm_store
                .flush_stale_extents(flush_staleness_threshold_ms)
                .await;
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

/// Run one leader maintenance pass:
///
/// 1. Mark all heartbeat-expired `Alive` nodes as `Dead`.
/// 2. Scan **every** active stream independently of whether any node transitioned
///    on this tick (ISSUE-007). Any stream whose Primary is not `Alive` OR whose
///    surviving replica count is below quorum is proactively failed over via
///    `seal_and_advance_epoch`. Failed attempts are retried on subsequent ticks,
///    and streams affected by explicit `Disconnect` are recovered automatically.
/// 3. Re-drive Primary `RegisterExtent` for any active extent still stuck at
///    `primary_ready = 0` (ISSUE-003).
///
/// Returns `(dead_nodes_marked, streams_failed_over, unready_extents_repaired)`.
pub async fn check_expired_and_recover(
    sm_store: &Arc<StreamManagerStore>,
) -> Result<(usize, usize, usize), common::errors::StorageError> {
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
    // node expired on this tick. This guarantees:
    // - Transient failover failures (e.g. insufficient healthy nodes, DB hiccup,
    //   temporary quorum loss) are automatically retried on subsequent ticks.
    // - Nodes marked Dead via explicit `Disconnect` are recovered proactively.
    let active_streams = store.get_streams_with_active_extents().await?;
    let mut recovered_count = 0usize;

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

        warn!(
            "heartbeat checker: triggering proactive failover for stream {} epoch {} \
             (primary_alive={primary_alive}, alive={alive_count}/{}, quorum={quorum})",
            stream_id,
            epoch,
            replicas.len(),
        );
        match sm_store.seal_and_advance_epoch(stream_id, epoch).await {
            Ok((new_epoch, end_offset, new_primary)) => {
                info!(
                    "heartbeat checker: failed over stream {} from epoch {} to {} \
                     (end_offset={}, new_primary={new_primary})",
                    stream_id, epoch, new_epoch, end_offset.0
                );
                recovered_count += 1;
            }
            Err(e) => {
                warn!(
                    "heartbeat checker: proactive failover failed for stream {} epoch {} (will retry): {e}",
                    stream_id, epoch
                );
            }
        }
    }

    // Step 3: Re-drive Primary registration for any active extent whose metadata
    // committed but whose Primary has not yet acknowledged RegisterExtent.
    let repaired_count = sm_store.repair_unready_extents().await;

    Ok((dead_count, recovered_count, repaired_count))
}
