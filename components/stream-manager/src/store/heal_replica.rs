use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use common::errors::StorageError;
use common::types::{ErrorCode, ExtentId};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{PlannedSealOutcome, SealMode, StreamManagerStore};

impl StreamManagerStore {
    /// Handle Primary-initiated proactive healing (`HealReplica`, `0x1D`) for
    /// stalled/quarantined minority Secondary replica(s) on `RF >= 3` streams:
    /// - Case 1 (`N > RF`): when `>= configured_rf` non-stalled, strictly-`Alive`,
    ///   non-suspect, TCP-reachable nodes exist, seal and reallocate excluding
    ///   `stalled_addrs` (routing around asymmetric partitions / pre-HB-expiry crashes).
    /// - Case 2 (`N == RF`): if at least one stalled Secondary is strictly `Alive`
    ///   (matching incarnation) AND TCP-reachable (i.e., quarantined on `epoch`),
    ///   bump `epoch -> epoch + 1` so `RegisterExtent` clears its quarantine in 1 RTT.
    /// - Otherwise (`Dead`, `Draining`, stale incarnation, or unreachable with no
    ///   spare node — e.g., Model 1 rolling restart): return `SkippedNoSpare`
    ///   without sealing (preserving 0-bump rolling restarts).
    pub(super) async fn handle_heal_replica(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, epoch, stalled_addrs) = match &frame.variable_header {
            VariableHeader::HealReplica {
                request_id,
                stream_id,
                epoch,
                stalled_addrs,
            } => (*request_id, *stream_id, *epoch, stalled_addrs.clone()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InternalError,
                    "invalid HealReplica frame",
                    ExtentId(0),
                );
            }
        };

        let permit = self.stream_gate.acquire(stream_id).await;

        let current_epoch = match self.store.get_stream_epoch(stream_id).await {
            Ok(ep) => ep,
            Err(StorageError::UnknownStream { .. }) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_stream_epoch: {e}"),
                );
            }
        };

        if epoch.0 < current_epoch.0 {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedStaleEpoch,
                },
                None,
            );
        }
        if epoch.0 > current_epoch.0 {
            self.metrics
                .replica_heals_err_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::heal_replica_resp_error(
                request_id,
                stream_id,
                ErrorCode::EpochStale,
                &format!("requested epoch {epoch} exceeds current epoch {current_epoch}"),
            );
        }

        let stream_row = match self.store.get_stream(stream_id).await {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::UnknownStream,
                    &format!("stream {stream_id} not found"),
                );
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_stream: {e}"),
                );
            }
        };

        let configured_rf = stream_row.replication_factor as usize;
        if configured_rf < 2 {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedNoSpare,
                },
                None,
            );
        }

        let replicas = match self
            .store
            .get_replicas_with_node_state(stream_id, epoch)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_replicas_with_node_state: {e}"),
                );
            }
        };

        // Keep only addresses that actually belong to Secondary replicas of (stream, epoch).
        let mut valid_stalled: Vec<String> = Vec::new();
        for addr in &stalled_addrs {
            if replicas
                .iter()
                .any(|(r, _)| r.role >= 1 && r.node_addr == *addr)
                && !valid_stalled.iter().any(|existing| existing == addr)
            {
                valid_stalled.push(addr.clone());
            }
        }
        if valid_stalled.is_empty() {
            self.metrics
                .replica_heals_skipped_total
                .fetch_add(1, Ordering::Relaxed);
            return Frame::new(
                VariableHeader::HealReplicaResp {
                    request_id,
                    stream_id,
                    new_epoch: current_epoch,
                    action: common::types::HealReplicaAction::SkippedNoSpare,
                },
                None,
            );
        }

        let alive_nodes = match self.store.get_alive_nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    ErrorCode::InternalError,
                    &format!("heal_replica get_alive_nodes: {e}"),
                );
            }
        };
        let alive_by_addr: std::collections::HashMap<&str, &crate::metadata::NodeRow> =
            alive_nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
        let probe_cache = tokio::sync::Mutex::new(std::collections::HashMap::<String, bool>::new());

        // L3: Fan out fast 150ms TCP reachability probes concurrently across all
        // strictly-`Alive` non-stalled candidate nodes so worst-case latency is
        // bounded to 1 × 150ms instead of O(nodes) × 150ms.
        let non_stalled_addrs: Vec<&str> = alive_nodes
            .iter()
            .filter(|n| !valid_stalled.iter().any(|s| s == &n.addr))
            .map(|n| n.addr.as_str())
            .collect();
        let non_stalled_reachable =
            future::join_all(non_stalled_addrs.iter().map(|&addr| {
                self.is_alive_peer_reachable_cached(addr, &alive_by_addr, &probe_cache)
            }))
            .await;
        let reachable_non_stalled = non_stalled_reachable.into_iter().filter(|&ok| ok).count();

        // Case 1 (`N > RF`): Deliberately require `>= configured_rf` non-stalled
        // reachable nodes before replacing `valid_stalled` (M1): replacing with
        // fewer than `configured_rf` nodes would degrade redundancy below RF,
        // whereas Case 2's in-place bump preserves full RF when the stalled peer
        // is merely quarantined.
        enum HealPlan<'a> {
            Replace { exclude: &'a [String] },
            BumpInPlace { preserved: Vec<(String, u8)> },
            Skip,
        }

        let quorum = configured_rf / 2 + 1;
        let plan = if reachable_non_stalled >= configured_rf {
            // Fire-and-forget reachability check on strictly-`Alive` stalled
            // secondaries so a crashed peer is marked suspect immediately for
            // subsequent allocations without delaying this heal path.
            let suspects = Arc::clone(&self.suspects);
            let probe_targets: Vec<String> = valid_stalled
                .iter()
                .filter(|addr| alive_by_addr.contains_key(addr.as_str()))
                .cloned()
                .collect();
            if !probe_targets.is_empty() {
                tokio::spawn(async move {
                    let futs = probe_targets.into_iter().map(|addr| {
                        let suspects = Arc::clone(&suspects);
                        async move {
                            let reachable = tokio::time::timeout(
                                Duration::from_millis(150),
                                tokio::net::TcpStream::connect(&addr),
                            )
                            .await
                            .is_ok_and(|res| res.is_ok());
                            if !reachable {
                                suspects.mark(&[addr]);
                            }
                        }
                    });
                    future::join_all(futs).await;
                });
            }
            info!(
                "handle_heal_replica: stream {} epoch {} (RF={}) has >= {configured_rf} healthy non-stalled Alive nodes; replacing stalled secondary(ies) {:?}",
                stream_id, epoch, configured_rf, valid_stalled
            );
            HealPlan::Replace {
                exclude: valid_stalled.as_slice(),
            }
        } else {
            // Case 2 (`N == RF` / no spare): concurrently probe matching-incarnation
            // strictly-`Alive` stalled Secondaries. Only bump if at least one is
            // TCP-reachable (quarantined on `epoch`); if `Dead`/`Draining`/unreachable
            // (e.g., Model 1 rolling restart), skip without sealing.
            let stalled_alive_addrs: Vec<&str> = valid_stalled
                .iter()
                .filter(|addr| {
                    replicas.iter().any(|(r, st)| {
                        r.role >= 1
                            && r.node_addr == **addr
                            && r.is_alive
                            && *st == common::types::NodeState::Alive
                    })
                })
                .map(String::as_str)
                .collect();
            let stalled_reachable = future::join_all(stalled_alive_addrs.iter().map(|&addr| {
                self.is_alive_peer_reachable_cached(addr, &alive_by_addr, &probe_cache)
            }))
            .await;
            let any_quarantined_reachable = stalled_reachable.into_iter().any(|ok| ok);

            if any_quarantined_reachable {
                // M2 + I1: All strictly-`Alive` current replicas (both non-stalled
                // and stalled) were already probed into `probe_cache` above. Build
                // a single-pass preserved replica list from reachable strictly-`Alive`
                // current replicas with the healthy Primary pinned at role 0,
                // non-stalled Secondaries next, and stalled Secondaries last — so
                // Primary never churns, dead/unreachable peers are excluded, and a
                // stalled Secondary is NEVER promoted to Primary.
                let cache = probe_cache.lock().await;
                let is_current_reachable =
                    |r: &common::types::ReplicaDetail, st: common::types::NodeState| {
                        r.is_alive
                            && st == common::types::NodeState::Alive
                            && cache.get(&r.node_addr).copied().unwrap_or(false)
                    };
                let primary_addr = replicas
                    .iter()
                    .find(|(r, st)| r.role == 0 && is_current_reachable(r, *st))
                    .map(|(r, _)| r.node_addr.clone());
                let mut ordered_addrs: Vec<String> = Vec::with_capacity(replicas.len());
                if let Some(pri) = primary_addr {
                    ordered_addrs.push(pri);
                    // Non-stalled reachable Secondaries first, then stalled reachable Secondaries.
                    for (r, st) in &replicas {
                        if r.role >= 1
                            && is_current_reachable(r, *st)
                            && !valid_stalled.iter().any(|s| s == &r.node_addr)
                        {
                            ordered_addrs.push(r.node_addr.clone());
                        }
                    }
                    for (r, st) in &replicas {
                        if r.role >= 1
                            && is_current_reachable(r, *st)
                            && valid_stalled.iter().any(|s| s == &r.node_addr)
                        {
                            ordered_addrs.push(r.node_addr.clone());
                        }
                    }
                }
                drop(cache);

                if ordered_addrs.len() >= quorum {
                    let preserved: Vec<(String, u8)> = ordered_addrs
                        .into_iter()
                        .enumerate()
                        .map(|(idx, addr)| (addr, idx as u8))
                        .collect();
                    info!(
                        "handle_heal_replica: stream {} epoch {} has reachable Alive stalled secondary(ies) {:?}; bumping epoch in-place preserving Primary (replicas={})",
                        stream_id,
                        epoch,
                        valid_stalled,
                        preserved.len()
                    );
                    HealPlan::BumpInPlace { preserved }
                } else if reachable_non_stalled >= quorum {
                    info!(
                        "handle_heal_replica: stream {} epoch {} primary unreachable; reallocating excluding stalled secondary(ies) {:?}",
                        stream_id, epoch, valid_stalled
                    );
                    HealPlan::Replace {
                        exclude: valid_stalled.as_slice(),
                    }
                } else {
                    HealPlan::Skip
                }
            } else if replicas.len().saturating_sub(valid_stalled.len()) < quorum
                && reachable_non_stalled >= quorum
            {
                // Majority secondaries are unreachable (write quorum is actively lost,
                // not a minority Model 1 rolling restart), and at least `quorum` healthy
                // non-stalled nodes remain (e.g., 4-node RF=3 cluster with 2 secondaries
                // down). Degrade/reallocate onto the surviving quorum immediately so
                // writes resume instead of stalling until heartbeat expiry.
                info!(
                    "handle_heal_replica: stream {} epoch {} lost write quorum (stalled {:?} unreachable) with {} >= {} reachable non-stalled nodes; reallocating",
                    stream_id, epoch, valid_stalled, reachable_non_stalled, quorum
                );
                HealPlan::Replace {
                    exclude: valid_stalled.as_slice(),
                }
            } else {
                HealPlan::Skip
            }
        };

        let seal_res = match plan {
            HealPlan::Replace { exclude } => {
                self.seal_and_advance_epoch_locked(
                    &permit,
                    stream_id,
                    epoch,
                    SealMode::PlannedEvacuation,
                    exclude,
                    None,
                )
                .await
            }
            HealPlan::BumpInPlace { ref preserved } => {
                self.seal_and_advance_epoch_locked(
                    &permit,
                    stream_id,
                    epoch,
                    SealMode::PlannedEvacuation,
                    &[],
                    Some(preserved.as_slice()),
                )
                .await
            }
            HealPlan::Skip => {
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                return Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch: current_epoch,
                        action: common::types::HealReplicaAction::SkippedNoSpare,
                    },
                    None,
                );
            }
        };

        match seal_res {
            Ok(PlannedSealOutcome::Sealed {
                new_epoch,
                already_advanced: true,
                ..
            }) => {
                // I2: Another seal already advanced `epoch` concurrently; report
                // `SkippedStaleEpoch` instead of falsely counting `ok`, so callers
                // (including partitioned Primaries) immediately fence the stale epoch.
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch,
                        action: common::types::HealReplicaAction::SkippedStaleEpoch,
                    },
                    None,
                )
            }
            Ok(PlannedSealOutcome::Sealed {
                new_epoch,
                already_advanced: false,
                ..
            }) => {
                self.metrics
                    .replica_heals_ok_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch,
                        action: common::types::HealReplicaAction::Healed,
                    },
                    None,
                )
            }
            Ok(PlannedSealOutcome::SkippedInsufficientPeers { .. }) => {
                self.metrics
                    .replica_heals_skipped_total
                    .fetch_add(1, Ordering::Relaxed);
                Frame::new(
                    VariableHeader::HealReplicaResp {
                        request_id,
                        stream_id,
                        new_epoch: current_epoch,
                        action: common::types::HealReplicaAction::SkippedNoSpare,
                    },
                    None,
                )
            }
            Err(e) => {
                self.metrics
                    .replica_heals_err_total
                    .fetch_add(1, Ordering::Relaxed);
                warn!(
                    "handle_heal_replica: seal failed for stream {} epoch {}: {e}",
                    stream_id, epoch
                );
                Frame::heal_replica_resp_error(
                    request_id,
                    stream_id,
                    e.wire_error_code(),
                    &format!("heal_replica seal: {e}"),
                )
            }
        }
    }
}
