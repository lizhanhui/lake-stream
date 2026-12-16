//! Node lifecycle & drain controller (`NodeController`).
//!
//! Single responsibility:
//! 1. Mark heartbeat-expired `Alive` / `Draining` nodes as `Dead` so subsequent
//!    placements exclude them immediately.
//! 2. Reconcile every `Draining` node's persisted desired `drain_mode`
//!    (`Planned` or `Panic`):
//!    - Evacuate Primaries and eligible Secondaries onto strictly-`Alive` peers
//!      while respecting Model 1's 0-bump Secondary skip rule when no spare node
//!      exists and surviving strictly-`Alive` peers satisfy write quorum.
//!    - In `IsolateMode::Panic`, seal under-quorum active streams in place as
//!      `SealedOnly` so their extents flush durably to S3 immediately.
//!    - Trigger DR / peer S3 offload for unflushed sealed S3 extents hosted on
//!      `Draining` nodes.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::errors::StorageError;
use common::types::{Epoch, IsolateMode, NodeState, StreamId};
use futures_util::future;
use log::{info, warn};

use super::{MAX_CONCURRENT_FAILOVERS, ReconcileContext};
use crate::store::StreamManagerStore;

pub struct NodeController;

#[derive(Clone, Copy)]
enum DrainAction {
    Evacuate { panic_fallback: bool },
    PanicSealOnly,
}

#[derive(Clone, Copy)]
struct DrainWorkItem {
    stream_id: StreamId,
    epoch: Epoch,
    configured_rf: usize,
    rf_quorum: usize,
    action: DrainAction,
}

impl NodeController {
    /// Step 1: Mark all expired `Alive` / `Draining` nodes as `Dead`.
    pub(crate) async fn reconcile_liveness(
        sm_store: &Arc<StreamManagerStore>,
        lease_lost: &Arc<AtomicBool>,
    ) -> Result<usize, StorageError> {
        let store = sm_store.store();
        let expired = store.get_expired_nodes().await?;
        let mut dead_count = 0usize;

        for node in &expired {
            if lease_lost.load(Ordering::Acquire) {
                return Ok(dead_count);
            }
            info!(
                "node controller: node {} (addr={}) expired, marking DEAD",
                node.node_id, node.addr
            );
            store.mark_node_dead(&node.node_id).await?;
            dead_count += 1;
        }
        Ok(dead_count)
    }

    /// Step 3: Reconcile all `Draining` nodes according to their persisted `drain_mode`
    /// (`Planned` or `Panic`), then offload unflushed sealed S3 extents as needed.
    pub(crate) async fn reconcile_drains(
        ctx: &ReconcileContext<'_>,
    ) -> Result<usize, StorageError> {
        if ctx.is_lease_lost() {
            return Ok(0);
        }

        let store = ctx.sm_store.store();
        let draining_nodes = match store.get_draining_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                warn!("node controller: get_draining_nodes failed: {e}");
                return Ok(0);
            }
        };
        if draining_nodes.is_empty() {
            return Ok(0);
        }

        let draining_mode_by_addr: HashMap<&str, IsolateMode> = draining_nodes
            .iter()
            .map(|n| {
                (
                    n.addr.as_str(),
                    n.drain_mode.unwrap_or(IsolateMode::Planned),
                )
            })
            .collect();

        let draining_streams: HashSet<(StreamId, Epoch)> =
            match store.get_active_streams_on_draining_nodes().await {
                Ok(list) => list.into_iter().collect(),
                Err(e) => {
                    warn!("node controller: get_active_streams_on_draining_nodes failed: {e}");
                    HashSet::new()
                }
            };

        let mut drained_count = 0usize;

        if !draining_streams.is_empty() {
            let rf_by_stream: HashMap<(StreamId, Epoch), usize> = store
                .get_streams_with_mutable_extents_and_rf()
                .await?
                .into_iter()
                .map(|(sid, ep, rf)| ((sid, ep), rf as usize))
                .collect();

            let cluster_alive_nodes = ctx.cluster_alive_nodes();
            let alive_by_addr = ctx.alive_by_addr();
            let mut work: Vec<DrainWorkItem> = Vec::new();

            let mut sorted_streams: Vec<(StreamId, Epoch)> = draining_streams.into_iter().collect();
            sorted_streams.sort_by_key(|(sid, ep)| (sid.0, ep.0));

            for (stream_id, epoch) in sorted_streams {
                if ctx.is_lease_lost() {
                    return Ok(drained_count);
                }
                let Some(&configured_rf) = rf_by_stream.get(&(stream_id, epoch)) else {
                    continue;
                };
                let replicas_with_state = match store
                    .get_replicas_with_node_state(stream_id, epoch)
                    .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        warn!(
                            "node controller: get_replicas_with_node_state({}, {}) failed during drain check: {e}",
                            stream_id, epoch
                        );
                        continue;
                    }
                };
                if replicas_with_state.is_empty() {
                    continue;
                }

                // Re-verify that at least one live replica is still `Draining`
                // (a concurrent `UnisolateNode` may have restored it to `Alive`).
                let mut still_has_draining = false;
                let mut has_panic_draining = false;
                for (r, st) in &replicas_with_state {
                    if r.is_alive && *st == NodeState::Draining {
                        still_has_draining = true;
                        if draining_mode_by_addr.get(r.node_addr.as_str())
                            == Some(&IsolateMode::Panic)
                        {
                            has_panic_draining = true;
                        }
                    }
                }
                if !still_has_draining {
                    continue;
                }

                // Unified Model 1 Secondary skip rule (ISO-2 / ISO-5): keep quorum-safe
                // RF >= 3 Secondaries intact when no spare strictly-Alive node exists.
                if cluster_alive_nodes < configured_rf
                    && ctx
                        .sm_store
                        .should_skip_draining_secondary_evacuation_verified(
                            &replicas_with_state,
                            configured_rf,
                            &ctx.alive_nodes,
                            &alive_by_addr,
                            &ctx.probe_cache,
                            None,
                        )
                        .await
                {
                    continue;
                }

                let rf_quorum = configured_rf / 2 + 1;
                if cluster_alive_nodes >= rf_quorum {
                    work.push(DrainWorkItem {
                        stream_id,
                        epoch,
                        configured_rf,
                        rf_quorum,
                        action: DrainAction::Evacuate {
                            panic_fallback: has_panic_draining,
                        },
                    });
                } else if has_panic_draining {
                    work.push(DrainWorkItem {
                        stream_id,
                        epoch,
                        configured_rf,
                        rf_quorum,
                        action: DrainAction::PanicSealOnly,
                    });
                }
            }

            for batch in work.chunks(MAX_CONCURRENT_FAILOVERS) {
                if ctx.is_lease_lost() {
                    return Ok(drained_count);
                }
                let futs = batch.iter().map(|&item| {
                    let sm = Arc::clone(ctx.sm_store);
                    let lost = Arc::clone(ctx.lease_lost);
                    async move {
                        if lost.load(Ordering::Acquire) {
                            return false;
                        }
                        match item.action {
                            DrainAction::Evacuate { panic_fallback } => {
                                info!(
                                    "node controller: evacuating stream {} epoch {} (target_rf={}, quorum={})",
                                    item.stream_id, item.epoch, item.configured_rf, item.rf_quorum
                                );
                                match sm
                                    .seal_and_advance_epoch_planned(item.stream_id, item.epoch)
                                    .await
                                {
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
                                            "node controller: evacuated stream {} epoch {} -> {} (end_offset={}, new_primary={new_primary}, degraded={degraded})",
                                            item.stream_id, item.epoch, new_epoch, end_offset.0
                                        );
                                        true
                                    }
                                    Ok(
                                        crate::store::PlannedSealOutcome::SkippedInsufficientPeers {
                                            configured_rf,
                                            required_quorum,
                                            available_alive,
                                        },
                                    ) => {
                                        if panic_fallback {
                                            warn!(
                                                "node controller: insufficient Alive peers ({available_alive}/{required_quorum}, RF={configured_rf}) for stream {} epoch {} under Panic drain; sealing SealedOnly",
                                                item.stream_id, item.epoch
                                            );
                                            match sm
                                                .seal_only_for_panic(item.stream_id, item.epoch)
                                                .await
                                            {
                                                Ok(sealed) => sealed,
                                                Err(e) => {
                                                    sm.metrics()
                                                        .proactive_failovers_err_total
                                                        .fetch_add(1, Ordering::Relaxed);
                                                    warn!(
                                                        "node controller: seal_only_for_panic failed for stream {} epoch {}: {e}",
                                                        item.stream_id, item.epoch
                                                    );
                                                    false
                                                }
                                            }
                                        } else {
                                            warn!(
                                                "node controller: skipped Planned drain for stream {} epoch {} — need >= {required_quorum} Alive nodes (RF={configured_rf}), only {available_alive} available",
                                                item.stream_id, item.epoch
                                            );
                                            false
                                        }
                                    }
                                    Err(e) => {
                                        sm.metrics()
                                            .proactive_failovers_err_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "node controller: drain evacuation failed for stream {} epoch {} (will retry): {e}",
                                            item.stream_id, item.epoch
                                        );
                                        false
                                    }
                                }
                            }
                            DrainAction::PanicSealOnly => {
                                warn!(
                                    "node controller: sealing under-quorum stream {} epoch {} as SealedOnly under Panic drain (RF={}, quorum={})",
                                    item.stream_id, item.epoch, item.configured_rf, item.rf_quorum
                                );
                                match sm.seal_only_for_panic(item.stream_id, item.epoch).await {
                                    Ok(sealed) => {
                                        if sealed {
                                            sm.metrics()
                                                .proactive_failovers_ok_total
                                                .fetch_add(1, Ordering::Relaxed);
                                        }
                                        sealed
                                    }
                                    Err(e) => {
                                        sm.metrics()
                                            .proactive_failovers_err_total
                                            .fetch_add(1, Ordering::Relaxed);
                                        warn!(
                                            "node controller: seal_only_for_panic failed for stream {} epoch {}: {e}",
                                            item.stream_id, item.epoch
                                        );
                                        false
                                    }
                                }
                            }
                        }
                    }
                });
                let results = future::join_all(futs).await;
                drained_count += results.into_iter().filter(|ok| *ok).count();
            }
        }

        // Offload unflushed sealed S3 extents on Draining nodes (dead-primary DR
        // flushes and Panic primary-to-secondary S3 offload).
        for node in &draining_nodes {
            if ctx.is_lease_lost() {
                break;
            }
            let mode = node.drain_mode.unwrap_or(IsolateMode::Planned);
            if let Err(e) = ctx
                .sm_store
                .offload_sealed_s3_extents_for_node(node, mode)
                .await
            {
                warn!(
                    "node controller: offload_sealed_s3_extents_for_node({}) failed: {e}",
                    node.node_id
                );
            }
        }

        Ok(drained_count)
    }
}
