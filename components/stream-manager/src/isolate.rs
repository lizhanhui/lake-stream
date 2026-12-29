//! Node administration RPC handlers (`DescribeNode`, `IsolateNode`,
//! `UnisolateNode`) and shared drain helpers invoked by [`crate::controller::node_controller::NodeController`].
//!
//! Both `IsolateNode` and `UnisolateNode` follow the Kubernetes declarative
//! controller model: they validate and persist desired node state (`Draining`
//! with `drain_mode`, or `Alive`), wake `controller_wake`, and return `NodeDetail`
//! immediately. All stream evacuation, `Panic` `SealedOnly` durability seals,
//! and peer S3 offload run inside [`crate::controller::node_controller::NodeController`].

use std::collections::HashMap;
use std::time::Duration;

use common::errors::StorageError;
use common::types::{
    Epoch, ErrorCode, ExtentId, IsolateMode, NodeDetail, NodeState, ReplicaDetail, StreamId,
};
use log::{error, info, warn};
use rpc::frame::{Frame, VariableHeader};

use crate::metadata::{NodeRow, SealedEpochData, SealedExtentSpan, StreamReplicaRow};
use crate::store::{SealResolution, StreamManagerStore};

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
    pub(crate) async fn flush_sealed_epoch_on_primary_loss(
        &self,
        old_replicas: &[StreamReplicaRow],
        fallback: SealedExtentSpan,
        caller: &str,
    ) {
        let extents_to_flush: Vec<(ExtentId, u64, u64)> = match self
            .store
            .get_immutable_extents_for_epoch(fallback.stream_id, fallback.epoch)
            .await
        {
            Ok(rows) => rows
                .into_iter()
                .map(|r| (r.extent_id, r.start_offset, r.end_offset))
                .collect(),
            Err(_) => vec![(
                fallback.extent_id,
                fallback.start_offset,
                fallback.end_offset,
            )],
        };
        for (eid, so, eo) in extents_to_flush {
            if eo > so {
                self.send_flush_extent_to_all_replicas(
                    old_replicas,
                    SealedExtentSpan {
                        stream_id: fallback.stream_id,
                        extent_id: eid,
                        epoch: fallback.epoch,
                        start_offset: so,
                        end_offset: eo,
                    },
                    caller,
                )
                .await;
            }
        }
    }

    /// Seal an active stream's current epoch in place (`SealedOnly`, no new epoch
    /// allocated) during `IsolateMode::Panic` when fewer than `RF/2 + 1` Alive
    /// peers remain. Runs Phase 1 Prepare, commits `Active -> Sealed` in metadata,
    /// and dispatches Phase 2 Commit so Primary immediately uploads to S3 (even
    /// if the isolating Spot node is a Secondary!).
    pub(crate) async fn seal_only_for_panic(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let permit = self.stream_gate.acquire(stream_id).await;
        self.seal_only_for_panic_locked(&permit, stream_id, expected_epoch)
            .await
    }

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
            ..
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
                &SealedEpochData {
                    extent_id: sealed_extent_id,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    reconciled_extents: &reconciled_extents,
                    producer_state: &producer_state,
                },
            )
            .await?
        else {
            return Ok(false);
        };

        // Deliver Phase 2 SealExtentNodeCommit inline (bounded 250ms) so the
        // Primary and Secondaries settle before `offload_sealed_s3_extents_for_node`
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
                SealedExtentSpan {
                    stream_id,
                    extent_id: effective_sealed_eid,
                    epoch: expected_epoch,
                    start_offset: sealed_start_offset,
                    end_offset: effective_end_offset,
                },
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

    /// Scan unflushed sealed S3 extents on a `Draining` node and dispatch targeted
    /// DR `FlushExtent` RPCs:
    /// - If the extent's Primary is dead, broadcast to all surviving live replicas.
    /// - In `IsolateMode::Panic`, when `node` IS the Primary of an `RF >= 2` sealed
    ///   S3 extent, fan out `FlushExtent` to all strictly-`Alive` Secondary peers so
    ///   S3 upload offloads off the dying Spot node immediately.
    pub(crate) async fn offload_sealed_s3_extents_for_node(
        &self,
        node: &NodeRow,
        mode: IsolateMode,
    ) -> Result<(), StorageError> {
        let unflushed = self
            .store
            .get_unflushed_sealed_s3_extents_on_node(&node.addr)
            .await?;
        for ext in &unflushed {
            let replicas = match self
                .store
                .get_replicas_with_node_state(ext.stream_id, ext.epoch)
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    warn!(
                        "node controller({}): get_replicas_with_node_state({}, {}) failed during DR flush check: {e}",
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
                        SealedExtentSpan {
                            stream_id: ext.stream_id,
                            extent_id: ext.extent_id,
                            epoch: ext.epoch,
                            start_offset: ext.start_offset,
                            end_offset: ext.end_offset,
                        },
                        "node_controller",
                    )
                    .await;
                }
            } else if mode == IsolateMode::Panic && primary_is_target {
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
                        SealedExtentSpan {
                            stream_id: ext.stream_id,
                            extent_id: ext.extent_id,
                            epoch: ext.epoch,
                            start_offset: ext.start_offset,
                            end_offset: ext.end_offset,
                        },
                        "node_controller(panic-offload)",
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    /// Declaratively mark an ExtentNode `Draining` with desired `mode`, wake
    /// [`crate::controller::node_controller::NodeController`], and return its
    /// current [`NodeDetail`] immediately.
    pub async fn isolate_node(
        &self,
        target: &str,
        mode: IsolateMode,
    ) -> Result<NodeDetail, StorageError> {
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

        let node = self
            .store
            .mark_node_draining(&resolved.node_id, mode)
            .await?;
        info!(
            "isolate_node: marked node {} (addr={}) as Draining (mode={mode}); waking NodeController",
            node.node_id, node.addr
        );
        self.controller_wake().notify_one();

        self.store
            .describe_nodes(Some(&node.node_id))
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| {
                common::errors::InternalSnafu {
                    message: format!("node '{}' vanished after mark_node_draining", node.node_id),
                }
                .build()
            })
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
            Ok(node) => Frame::new(VariableHeader::IsolateNodeResp { request_id, node }, None),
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
        self.controller_wake().notify_one();
        self.transition_wake().notify_one();

        match self.store.describe_nodes(Some(&resolved.node_id)).await {
            Ok(mut nodes) => match nodes.try_remove(0) {
                Some(node) => {
                    Frame::new(VariableHeader::UnisolateNodeResp { request_id, node }, None)
                }
                None => Frame::unisolate_node_resp_error(
                    request_id,
                    ErrorCode::InternalError,
                    &format!("node '{}' vanished after unisolate", resolved.node_id),
                ),
            },
            Err(e) => Frame::unisolate_node_resp_error(
                request_id,
                ErrorCode::InternalError,
                &e.to_string(),
            ),
        }
    }
}
