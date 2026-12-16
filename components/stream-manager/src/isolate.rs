//! Node administration & scheduled decommissioning (`DescribeNode`, `IsolateNode`,
//! `UnisolateNode`, `Panic` `SealedOnly` durability seals, and targeted peer S3 offload).

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, IsolateMode, IsolateNodeResult, NodeState, ReplicaDetail, StreamId,
};
use futures_util::future;
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use crate::metadata::{NodeRow, StreamReplicaRow};
use crate::store::{PlannedSealOutcome, SealResolution, StreamManagerStore};

/// Maximum number of active streams evacuated concurrently per batch in `isolate_node`.
const ISOLATE_CONCURRENT_FAILOVERS: usize = 16;
/// Batch-start cutoff for one `IsolateNode` RPC pass: checked *before* starting
/// each new batch so in-flight seal futures are never cancelled mid-way between
/// Phase 1 Prepare and MySQL / Phase 2 Commit (P2-2).
const ISOLATE_BATCH_START_CUTOFF: Duration = Duration::from_secs(3);
/// Soft budget for post-evacuation DR S3 offload scanning in a single pass.
const ISOLATE_PASS_BUDGET: Duration = Duration::from_secs(5);

#[derive(Default)]
struct EvacuationCounts {
    sealed: u32,
    sealed_only: u32,
    degraded: u32,
    skipped: u32,
    failed: u32,
}

impl StreamManagerStore {
    /// Shared predicate (ISO-2 / ISO-5) deciding whether an active stream hosting
    /// a `Draining` Secondary on an `N <= RF` cluster should be left intact
    /// (0 epoch bumps, 0 ms write pause) rather than degraded to `RF - 1`:
    /// - No spare strictly-`Alive` node exists (`cluster_alive_nodes < configured_rf`).
    /// - The stream's Primary is strictly `NodeState::Alive` (never `Draining` or `exclude_addr`).
    /// - Surviving strictly-`Alive` replicas (excluding `Draining` peers and
    ///   `exclude_addr`) still satisfy write quorum (`>= configured_rf / 2 + 1`).
    pub(crate) fn should_skip_draining_secondary_evacuation(
        replicas: &[(ReplicaDetail, NodeState)],
        configured_rf: usize,
        cluster_alive_nodes: usize,
        exclude_addr: Option<&str>,
    ) -> bool {
        if cluster_alive_nodes >= configured_rf {
            return false;
        }
        let quorum = configured_rf / 2 + 1;
        let primary_strictly_alive = replicas.iter().any(|(r, st)| {
            r.role == 0
                && r.is_alive
                && *st == NodeState::Alive
                && exclude_addr.is_none_or(|ex| r.node_addr != ex)
        });
        let remaining_strictly_alive = replicas
            .iter()
            .filter(|(r, st)| {
                r.is_alive
                    && *st == NodeState::Alive
                    && exclude_addr.is_none_or(|ex| r.node_addr != ex)
            })
            .count();
        primary_strictly_alive && remaining_strictly_alive >= quorum
    }

    /// Cached fast (150ms) TCP reachability check against a strictly-`Alive`
    /// node, honoring `SuspectRegistry` and marking newly unreachable peers
    /// suspect immediately (Subcase 3: pre-heartbeat-expiry dead peer).
    pub(crate) async fn is_alive_peer_reachable_cached(
        &self,
        addr: &str,
        alive_by_addr: &HashMap<&str, &NodeRow>,
        probe_cache: &tokio::sync::Mutex<HashMap<String, bool>>,
    ) -> bool {
        if !alive_by_addr.contains_key(addr) {
            return false;
        }
        if self.is_node_suspect(addr) {
            return false;
        }
        {
            let cache = probe_cache.lock().await;
            if let Some(&cached) = cache.get(addr) {
                return cached;
            }
        }
        let ok = tokio::time::timeout(
            Duration::from_millis(150),
            tokio::net::TcpStream::connect(addr),
        )
        .await
        .is_ok_and(|res| res.is_ok());
        if !ok {
            self.mark_addrs_suspect(&[addr.to_string()]);
        }
        probe_cache.lock().await.insert(addr.to_string(), ok);
        ok
    }

    /// Unified Model 1 skip check (ISO-2 / ISO-5 + pre-HB-expiry reachability):
    /// returns `true` iff `should_skip_draining_secondary_evacuation` holds AND
    /// the surviving Primary plus `>= quorum` surviving strictly-`Alive` peers
    /// are non-suspect and TCP-reachable.
    pub(crate) async fn should_skip_draining_secondary_evacuation_verified(
        &self,
        replicas: &[(ReplicaDetail, NodeState)],
        configured_rf: usize,
        alive_nodes: &[NodeRow],
        alive_by_addr: &HashMap<&str, &NodeRow>,
        probe_cache: &tokio::sync::Mutex<HashMap<String, bool>>,
        exclude_addr: Option<&str>,
    ) -> bool {
        if !Self::should_skip_draining_secondary_evacuation(
            replicas,
            configured_rf,
            alive_nodes.len(),
            exclude_addr,
        ) {
            return false;
        }
        let quorum = configured_rf / 2 + 1;
        let mut primary_reachable = false;
        let mut reachable_count = 0usize;
        for (r, st) in replicas {
            if !r.is_alive
                || *st != NodeState::Alive
                || exclude_addr.is_some_and(|ex| r.node_addr == ex)
            {
                continue;
            }
            if self
                .is_alive_peer_reachable_cached(&r.node_addr, alive_by_addr, probe_cache)
                .await
            {
                if r.role == 0 {
                    primary_reachable = true;
                }
                reachable_count += 1;
            }
        }
        primary_reachable && reachable_count >= quorum
    }

    /// DescribeNode: inspect one ExtentNode (by `node_id` or `addr`) or list all nodes.
    pub(crate) async fn handle_describe_node(&self, frame: Frame) -> Frame {
        let (request_id, target) = match &frame.variable_header {
            VariableHeader::DescribeNode { request_id, target } => (*request_id, target.clone()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidRequest,
                    "invalid DescribeNode frame",
                    ExtentId(0),
                );
            }
        };

        match self.store.describe_nodes(target.as_deref()).await {
            Ok(nodes) => {
                if let Some(ref t) = target
                    && !t.is_empty()
                    && nodes.is_empty()
                {
                    return Frame::describe_node_resp_error(
                        request_id,
                        ErrorCode::UnknownNode,
                        &format!("extent node '{t}' not found"),
                    );
                }
                Frame::new(VariableHeader::DescribeNodeResp { request_id, nodes }, None)
            }
            Err(e) => {
                error!("describe_nodes failed: {e}");
                Frame::describe_node_resp_error(
                    request_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                )
            }
        }
    }

    /// Dispatch immediate DR `FlushExtent` to all `old_replicas` for every non-empty
    /// sealed S3 extent in `epoch` when the old Primary is unreachable or restarted
    /// in-place without state (`primary_lost_state`, ISSUE3-001/002).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn flush_sealed_epoch_on_primary_loss(
        &self,
        old_replicas: &[StreamReplicaRow],
        stream_id: StreamId,
        expected_epoch: Epoch,
        effective_sealed_eid: ExtentId,
        sealed_start_offset: u64,
        effective_end_offset: u64,
        caller: &str,
    ) {
        let extents_to_flush: Vec<(ExtentId, u64, u64)> = match self
            .store
            .get_immutable_extents_for_epoch(stream_id, expected_epoch)
            .await
        {
            Ok(rows) => rows
                .into_iter()
                .map(|r| (r.extent_id, r.start_offset, r.end_offset))
                .collect(),
            Err(_) => vec![(
                effective_sealed_eid,
                sealed_start_offset,
                effective_end_offset,
            )],
        };
        for (eid, so, eo) in extents_to_flush {
            if eo > so {
                self.send_flush_extent_to_all_replicas(
                    old_replicas,
                    stream_id,
                    eid,
                    expected_epoch,
                    so,
                    eo,
                    caller,
                )
                .await;
            }
        }
    }

    /// Seal an active stream's current epoch in place (`SealedOnly`, no new epoch
    /// allocated) during `IsolateMode::Panic` when fewer than `RF/2 + 1` Alive
    /// peers remain. Runs Phase 1 Prepare, commits `Active -> Sealed` in MySQL,
    /// and dispatches Phase 2 Commit so Primary immediately uploads to S3 (even
    /// if the isolating Spot node is a Secondary!).
    async fn seal_only_for_panic_locked(
        &self,
        _permit: &crate::store::stream_gate::StreamPermit,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let current_epoch = self.store.get_stream_epoch(stream_id).await?;
        if current_epoch != expected_epoch {
            return Ok(false);
        }
        let Some(active) = self.store.get_mutable_extent(stream_id).await? else {
            return Ok(false);
        };
        if active.epoch != expected_epoch {
            return Ok(false);
        }
        let old_replicas = self.store.get_replicas(stream_id, expected_epoch).await?;
        if old_replicas.is_empty() {
            return Ok(false);
        }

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
        } = self
            .resolve_committed_offset(
                stream_id,
                active.extent_id,
                active.start_offset,
                expected_epoch,
            )
            .await?;

        self.mark_addrs_suspect(&failed_addrs);

        let Some((effective_sealed_eid, effective_end_offset)) = self
            .store
            .seal_epoch_only(
                stream_id,
                expected_epoch,
                sealed_extent_id,
                end_offset,
                first_timestamp_ms,
                max_timestamp_ms,
                &reconciled_extents,
                &producer_state,
            )
            .await?
        else {
            return Ok(false);
        };

        // Deliver Phase 2 SealExtentNodeCommit inline (bounded 250ms) so the
        // Primary and Secondaries settle before `offload_sealed_s3_extents_pass`
        // dispatches DR `FlushExtent` (P2-3); spawn background retries if needed.
        self.deliver_seal_phase2_commits_bounded(
            stream_id,
            effective_sealed_eid,
            expected_epoch,
            sealed_start_offset,
            effective_end_offset,
            Duration::from_millis(250),
        )
        .await;

        if primary_lost_state {
            self.flush_sealed_epoch_on_primary_loss(
                &old_replicas,
                stream_id,
                expected_epoch,
                effective_sealed_eid,
                sealed_start_offset,
                effective_end_offset,
                "seal_only_for_panic",
            )
            .await;
        }

        info!(
            "seal_only_for_panic: sealed stream {} epoch {} extent {} at [{}..{}) (no successor; will reopen when quorum returns)",
            stream_id,
            expected_epoch,
            effective_sealed_eid,
            sealed_start_offset,
            effective_end_offset
        );
        Ok(true)
    }

    /// Isolate an ExtentNode (`Alive -> Draining`) and trigger scheduled seal-and-new
    /// failover of active streams hosted on that node (Primary and Secondary).
    ///
    /// Both `Planned` and `Panic` share the unified 0-bump Secondary rule (Model 1):
    /// - Evacuate Primaries and Secondaries whenever a spare `Alive` node exists
    ///   (`cluster_alive_nodes >= configured_rf`).
    /// - Leave quorum-safe `RF >= 3` Secondaries intact when no spare node exists
    ///   (`cluster_alive_nodes < configured_rf`) and surviving strictly-`Alive`,
    ///   TCP-reachable peers (including Primary) still satisfy write quorum.
    ///
    /// They differ strictly on under-quorum streams (`cluster_alive_nodes < RF/2 + 1`):
    /// - `IsolateMode::Planned`: skips under-quorum streams without fencing (`streams_skipped`).
    /// - `IsolateMode::Panic`: seals under-quorum streams in place as `SealedOnly`
    ///   (`streams_sealed_only`) so they flush to S3 immediately, and offloads
    ///   unflushed sealed S3 extents where the target node is Primary to all
    ///   strictly-`Alive` Secondary peers.
    pub async fn isolate_node(
        &self,
        target: &str,
        mode: IsolateMode,
    ) -> Result<IsolateNodeResult, StorageError> {
        let trimmed = target.trim();
        if trimmed.is_empty() {
            return Err(common::errors::InvalidRequestSnafu {
                message: "isolate_node target must not be empty",
            }
            .build());
        }

        let resolved = self.store.resolve_node(trimmed).await?.ok_or_else(|| {
            common::errors::UnknownNodeSnafu {
                message: format!("extent node '{trimmed}' not found"),
            }
            .build()
        })?;

        let node = self.store.mark_node_draining(&resolved.node_id).await?;
        info!(
            "isolate_node: marked node {} (addr={}) as Draining (mode={})",
            node.node_id, node.addr, mode
        );

        let pass_start = Instant::now();
        let batch_start_cutoff = pass_start + ISOLATE_BATCH_START_CUTOFF;
        let pass_deadline = pass_start + ISOLATE_PASS_BUDGET;
        let counts = self
            .evacuate_active_streams_pass(&node, mode, batch_start_cutoff)
            .await?;
        self.offload_sealed_s3_extents_pass(&node, mode, pass_deadline)
            .await?;
        self.build_isolate_result(node, counts).await
    }

    /// Run one time-bounded evacuation pass across active streams hosted on `node`.
    async fn evacuate_active_streams_pass(
        &self,
        node: &NodeRow,
        mode: IsolateMode,
        batch_start_cutoff: Instant,
    ) -> Result<EvacuationCounts, StorageError> {
        let active_streams = self.store.get_active_streams_on_node(&node.addr).await?;
        let mut counts = EvacuationCounts::default();
        let node_id_ref = node.node_id.as_str();
        let node_addr_ref = node.addr.as_str();
        let alive_nodes = self.store.get_alive_nodes().await.unwrap_or_default();
        let alive_by_addr: HashMap<&str, &NodeRow> =
            alive_nodes.iter().map(|n| (n.addr.as_str(), n)).collect();
        let probe_cache = tokio::sync::Mutex::new(HashMap::<String, bool>::new());
        let alive_nodes_ref = &alive_nodes;
        let alive_by_addr_ref = &alive_by_addr;
        let probe_cache_ref = &probe_cache;

        enum BatchOutcome {
            Sealed { degraded: bool },
            SealedOnly,
            Skipped,
            Failed,
        }

        for (batch_idx, batch) in active_streams
            .chunks(ISOLATE_CONCURRENT_FAILOVERS)
            .enumerate()
        {
            if batch_idx > 0 {
                if Instant::now() >= batch_start_cutoff {
                    info!(
                        "isolate_node({}): batch-start cutoff ({:?}) reached after sealing {} stream(s); remaining streams will continue via caller/heartbeat_checker",
                        node.node_id, ISOLATE_BATCH_START_CUTOFF, counts.sealed
                    );
                    break;
                }
                match self.store.is_node_draining(&node.node_id).await {
                    Ok(true) => {}
                    Ok(false) => {
                        info!(
                            "isolate_node({}): node is no longer Draining (unisolated mid-evacuation); stopping remaining batches",
                            node.node_id
                        );
                        break;
                    }
                    Err(e) => {
                        warn!(
                            "isolate_node({}): failed to re-check Draining state between batches: {e}",
                            node.node_id
                        );
                    }
                }
            }

            let futs = batch.iter().map(|&(stream_id, epoch)| async move {
                let permit = self.stream_gate.acquire(stream_id).await;
                // Unified Model 1 rule (both `Planned` and `Panic`): if this node is
                // only a Secondary on an `RF >= 3` stream whose remaining strictly-
                // `Alive`, TCP-reachable replicas already satisfy write quorum
                // (Primary + >= RF/2 Secondaries) AND no spare `Alive` node exists
                // to maintain full RF (`cluster_alive_nodes < configured_rf`), leave
                // the epoch intact instead of sealing to degrade `RF=3 -> RF=2`.
                if let Ok(Some(stream_row)) = self.store.get_stream(stream_id).await {
                    let configured_rf = stream_row.replication_factor as usize;
                    if alive_nodes_ref.len() < configured_rf
                        && let Ok(replicas) = self
                            .store
                            .get_replicas_with_node_state(stream_id, epoch)
                            .await
                        && self
                            .should_skip_draining_secondary_evacuation_verified(
                                &replicas,
                                configured_rf,
                                alive_nodes_ref,
                                alive_by_addr_ref,
                                probe_cache_ref,
                                Some(node_addr_ref),
                            )
                            .await
                    {
                        info!(
                            "isolate_node({}, {}): skipping Secondary evacuation for stream {} epoch {} (RF={configured_rf}, cluster_alive={}, no spare node to preserve full RF)",
                            node_id_ref,
                            mode,
                            stream_id,
                            epoch,
                            alive_nodes_ref.len()
                        );
                        return BatchOutcome::Skipped;
                    }
                }

                match self
                    .seal_and_advance_epoch_locked(
                        &permit,
                        stream_id,
                        epoch,
                        crate::store::SealMode::PlannedEvacuation,
                        &[],
                        None,
                    )
                    .await
                {
                    Ok(PlannedSealOutcome::Sealed {
                        new_epoch,
                        end_offset,
                        new_primary,
                        degraded,
                        ..
                    }) => {
                        self.metrics
                            .proactive_failovers_ok_total
                            .fetch_add(1, Ordering::Relaxed);
                        info!(
                            "isolate_node({}): evacuated stream {} epoch {} -> {} (end_offset={}, new_primary={}, degraded={})",
                            node_id_ref, stream_id, epoch, new_epoch, end_offset.0, new_primary, degraded
                        );
                        BatchOutcome::Sealed { degraded }
                    }
                    Ok(PlannedSealOutcome::SkippedInsufficientPeers {
                        configured_rf,
                        required_quorum,
                        available_alive,
                    }) => {
                        if mode == IsolateMode::Panic {
                            warn!(
                                "isolate_node({}, Panic): insufficient Alive peers ({available_alive}/{required_quorum}, RF={configured_rf}) for stream {} epoch {}; sealing SealedOnly for S3 durability",
                                node_id_ref, stream_id, epoch
                            );
                            match self
                                .seal_only_for_panic_locked(&permit, stream_id, epoch)
                                .await
                            {
                                Ok(true) => BatchOutcome::SealedOnly,
                                Ok(false) => BatchOutcome::Skipped,
                                Err(e) => {
                                    warn!(
                                        "isolate_node({}, Panic): seal_only_for_panic failed for stream {} epoch {}: {e}",
                                        node_id_ref, stream_id, epoch
                                    );
                                    BatchOutcome::Failed
                                }
                            }
                        } else {
                            warn!(
                                "isolate_node({}): skipping stream {} epoch {} — need at least {} Alive node(s) for write quorum (RF={}), only {} available",
                                node_id_ref, stream_id, epoch, required_quorum, configured_rf, available_alive
                            );
                            BatchOutcome::Skipped
                        }
                    }
                    Err(e) => {
                        self.metrics
                            .proactive_failovers_err_total
                            .fetch_add(1, Ordering::Relaxed);
                        warn!(
                            "isolate_node({}): failed to evacuate stream {} epoch {}: {e}",
                            node_id_ref, stream_id, epoch
                        );
                        BatchOutcome::Failed
                    }
                }
            });

            // Await the entire started batch to completion rather than cancelling
            // mid-batch via `timeout_at` (P2-2), so no future is dropped between
            // Phase 1 `SealExtentNodePrepare` and MySQL / Phase 2 Commit.
            for outcome in future::join_all(futs).await {
                match outcome {
                    BatchOutcome::Sealed { degraded } => {
                        counts.sealed += 1;
                        if degraded {
                            counts.degraded += 1;
                        }
                    }
                    BatchOutcome::SealedOnly => counts.sealed_only += 1,
                    BatchOutcome::Skipped => counts.skipped += 1,
                    BatchOutcome::Failed => counts.failed += 1,
                }
            }
        }

        Ok(counts)
    }

    /// Proactively delegate `FlushExtent` for unflushed sealed S3 extents on `node`:
    /// - Always delegate to all surviving alive replicas if Primary is unreachable.
    /// - In `IsolateMode::Panic`, when `node` IS the Primary of an `RF >= 2` sealed
    ///   S3 extent, offload `FlushExtent` to all strictly-`Alive` Secondary peers.
    async fn offload_sealed_s3_extents_pass(
        &self,
        node: &NodeRow,
        mode: IsolateMode,
        pass_deadline: Instant,
    ) -> Result<(), StorageError> {
        let unflushed = self
            .store
            .get_unflushed_sealed_s3_extents_on_node(&node.addr)
            .await?;
        for ext in &unflushed {
            if Instant::now() >= pass_deadline {
                warn!(
                    "isolate_node({}): pass budget reached during DR flush scan; remaining sealed extents will be handled by flush_stale_extents",
                    node.node_id
                );
                break;
            }
            let replicas = match self
                .store
                .get_replicas_with_node_state(ext.stream_id, ext.epoch)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        "isolate_node({}): get_replicas_with_node_state({}, {}) failed during DR flush check: {e}",
                        node.node_id, ext.stream_id, ext.epoch
                    );
                    continue;
                }
            };

            let primary_alive = replicas.iter().any(|(r, _)| r.role == 0 && r.is_alive);
            let primary_is_target = replicas
                .iter()
                .any(|(r, _)| r.role == 0 && r.node_addr == node.addr);

            if !primary_alive {
                let alive_replicas: Vec<StreamReplicaRow> = replicas
                    .into_iter()
                    .filter(|(r, _)| r.is_alive)
                    .map(|(r, _)| StreamReplicaRow {
                        stream_id: ext.stream_id,
                        epoch: ext.epoch,
                        node_addr: r.node_addr,
                        role: r.role,
                    })
                    .collect();
                if !alive_replicas.is_empty() {
                    self.send_flush_extent_to_all_replicas(
                        &alive_replicas,
                        ext.stream_id,
                        ext.extent_id,
                        ext.epoch,
                        ext.start_offset,
                        ext.end_offset,
                        "isolate_node",
                    )
                    .await;
                }
            } else if mode == IsolateMode::Panic && primary_is_target {
                // Fan out `FlushExtent` to ALL strictly-`Alive` Secondaries so a
                // lagging `role = 1` on `RF >= 3` never strands a canonical `role = 2`
                // peer; Secondaries run an S3 `exists` HEAD check before uploading (P2-3).
                let target_peers: Vec<StreamReplicaRow> = replicas
                    .into_iter()
                    .filter(|(r, st)| {
                        r.role >= 1
                            && r.is_alive
                            && *st == NodeState::Alive
                            && r.node_addr != node.addr
                    })
                    .map(|(r, _)| StreamReplicaRow {
                        stream_id: ext.stream_id,
                        epoch: ext.epoch,
                        node_addr: r.node_addr,
                        role: r.role,
                    })
                    .collect();
                if !target_peers.is_empty() {
                    self.send_flush_extent_to_all_replicas(
                        &target_peers,
                        ext.stream_id,
                        ext.extent_id,
                        ext.epoch,
                        ext.start_offset,
                        ext.end_offset,
                        "isolate_node(panic-offload)",
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    /// Snapshot post-pass node state, remaining counts, and drain safety for `IsolateNodeResp`
    /// using the exact same `describe_nodes` computation so `IsolateNodeResp.drain_safe` and
    /// `DescribeNodeResp.drain_safe` are always identical.
    async fn build_isolate_result(
        &self,
        node: NodeRow,
        counts: EvacuationCounts,
    ) -> Result<IsolateNodeResult, StorageError> {
        let detail = self
            .store
            .describe_nodes(Some(&node.node_id))
            .await?
            .into_iter()
            .next();
        match detail {
            Some(d) => Ok(IsolateNodeResult {
                node_id: d.node_id,
                addr: d.addr,
                state: d.state,
                streams_sealed: counts.sealed,
                streams_failed: counts.failed,
                streams_skipped: counts.skipped,
                streams_degraded: counts.degraded,
                streams_sealed_only: counts.sealed_only,
                remaining_active_extents: d.active_primary_count + d.active_secondary_count,
                unflushed_sealed_s3_extents: d.unflushed_immutable_s3_count,
                at_risk_sealed_s3_extents: d.at_risk_immutable_s3_count,
                drain_safe: d.drain_safe,
            }),
            None => Ok(IsolateNodeResult {
                node_id: node.node_id,
                addr: node.addr,
                state: NodeState::Dead,
                streams_sealed: counts.sealed,
                streams_failed: counts.failed,
                streams_skipped: counts.skipped,
                streams_degraded: counts.degraded,
                streams_sealed_only: counts.sealed_only,
                remaining_active_extents: 0,
                unflushed_sealed_s3_extents: 0,
                at_risk_sealed_s3_extents: 0,
                drain_safe: false,
            }),
        }
    }

    /// IsolateNode RPC handler.
    pub(crate) async fn handle_isolate_node(&self, frame: Frame) -> Frame {
        let (request_id, target, mode) = match &frame.variable_header {
            VariableHeader::IsolateNode {
                request_id,
                target,
                mode,
            } => (*request_id, target.clone(), *mode),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidRequest,
                    "invalid IsolateNode frame",
                    ExtentId(0),
                );
            }
        };

        match self.isolate_node(&target, mode).await {
            Ok(result) => Frame::new(VariableHeader::IsolateNodeResp { request_id, result }, None),
            Err(e) => {
                warn!("isolate_node('{target}', {mode}) failed: {e}");
                Frame::isolate_node_resp_error(request_id, e.wire_error_code(), &e.to_string())
            }
        }
    }

    /// UnisolateNode RPC handler: transition a `Draining` node back to `Alive`.
    pub(crate) async fn handle_unisolate_node(&self, frame: Frame) -> Frame {
        let (request_id, target) = match &frame.variable_header {
            VariableHeader::UnisolateNode { request_id, target } => (*request_id, target.clone()),
            _ => {
                return Frame::error_from_request(
                    &frame,
                    ErrorCode::InvalidRequest,
                    "invalid UnisolateNode frame",
                    ExtentId(0),
                );
            }
        };

        let trimmed = target.trim();
        if trimmed.is_empty() {
            return Frame::unisolate_node_resp_error(
                request_id,
                ErrorCode::InvalidRequest,
                "unisolate_node target must not be empty",
            );
        }

        let resolved = match self.store.resolve_node(trimmed).await {
            Ok(Some(n)) => n,
            Ok(None) => {
                return Frame::unisolate_node_resp_error(
                    request_id,
                    ErrorCode::UnknownNode,
                    &format!("extent node '{trimmed}' not found"),
                );
            }
            Err(e) => {
                error!("unisolate_node resolve_node failed: {e}");
                return Frame::unisolate_node_resp_error(
                    request_id,
                    ErrorCode::InternalError,
                    &e.to_string(),
                );
            }
        };

        if let Err(e) = self
            .store
            .mark_node_alive_from_draining(&resolved.node_id)
            .await
        {
            warn!("unisolate_node('{}') failed: {e}", resolved.node_id);
            return Frame::unisolate_node_resp_error(
                request_id,
                ErrorCode::InternalError,
                &e.to_string(),
            );
        }

        info!(
            "unisolate_node: restored node {} (addr={}) to Alive",
            resolved.node_id, resolved.addr
        );
        self.clear_addr_suspect(&resolved.addr);
        self.heartbeat_wake().notify_one();

        match self.store.describe_nodes(Some(&resolved.node_id)).await {
            Ok(mut nodes) if !nodes.is_empty() => Frame::new(
                VariableHeader::UnisolateNodeResp {
                    request_id,
                    node: nodes.remove(0),
                },
                None,
            ),
            Ok(_) => Frame::unisolate_node_resp_error(
                request_id,
                ErrorCode::InternalError,
                &format!("node '{}' disappeared after unisolate", resolved.node_id),
            ),
            Err(e) => Frame::unisolate_node_resp_error(
                request_id,
                ErrorCode::InternalError,
                &e.to_string(),
            ),
        }
    }
}
