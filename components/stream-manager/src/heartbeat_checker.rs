use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use tracing::{error, info, warn};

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

        // Only check expired nodes if we hold the leadership lease.
        if is_leader {
            match check_expired_nodes(&sm_store).await {
                Ok(dead_count) => {
                    if dead_count > 0 {
                        warn!("heartbeat checker: handled {dead_count} dead node(s)");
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

/// Check for expired nodes and handle proactive failover. Returns the number of dead nodes found.
///
/// 1. Mark all expired nodes as DEAD so the allocator immediately excludes them.
/// 2. For each active extent residing on a dead node, inspect its replica set:
///    - If the dead node was the Primary OR fewer than quorum replicas remain alive,
///      proactively seal and advance the stream's epoch on healthy nodes.
///    - If the Primary is still alive AND quorum is preserved (e.g. RF=3 with one
///      dead Secondary), leave the active extent undisturbed so writes continue
///      without an unnecessary epoch bump.
async fn check_expired_nodes(
    sm_store: &Arc<StreamManagerStore>,
) -> Result<usize, common::errors::StorageError> {
    let store = sm_store.store();
    let expired = store.get_expired_nodes().await?;
    let dead_count = expired.len();

    if expired.is_empty() {
        return Ok(0);
    }

    // Step 1: Mark all expired nodes DEAD first so placement during failover
    // excludes every newly-dead node.
    for node in &expired {
        info!(
            "node {} (addr={}) expired, marking DEAD",
            node.node_id, node.addr
        );
        store.mark_node_dead(&node.node_id).await?;
    }

    // Step 2: Collect unique (stream_id, epoch) pairs whose active extent had
    // a replica on any newly-dead node.
    let mut candidates = std::collections::HashSet::new();
    for node in &expired {
        match store.get_active_extents_on_node(&node.addr).await {
            Ok(extents) => {
                for ext in extents {
                    candidates.insert((ext.stream_id, ext.epoch));
                }
            }
            Err(e) => {
                warn!(
                    "heartbeat checker: get_active_extents_on_node({}) failed: {e}",
                    node.addr
                );
            }
        }
    }

    // Step 3: Proactively fail over any stream whose Primary died or whose
    // surviving replica count fell below quorum.
    for (stream_id, epoch) in candidates {
        let replicas = match store.get_replicas(stream_id, epoch).await {
            Ok(r) => r,
            Err(e) => {
                warn!(
                    "heartbeat checker: get_replicas({}, {}) failed: {e}",
                    stream_id, epoch
                );
                continue;
            }
        };
        if replicas.is_empty() {
            continue;
        }

        let mut primary_alive = false;
        let mut alive_count = 0usize;
        for replica in &replicas {
            let alive = store
                .is_node_alive_by_addr(&replica.node_addr)
                .await
                .unwrap_or(false);
            if alive {
                alive_count += 1;
                if replica.role == 0 {
                    primary_alive = true;
                }
            }
        }

        let quorum = replicas.len() / 2 + 1;
        if primary_alive && alive_count >= quorum {
            info!(
                "heartbeat checker: stream {} epoch {} retains live primary and quorum ({alive_count}/{}), skipping proactive seal",
                stream_id,
                epoch,
                replicas.len(),
            );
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
            }
            Err(e) => {
                warn!(
                    "heartbeat checker: proactive failover failed for stream {} epoch {}: {e}",
                    stream_id, epoch
                );
            }
        }
    }

    info!("heartbeat checker: marked {dead_count} dead node(s)");
    Ok(dead_count)
}
