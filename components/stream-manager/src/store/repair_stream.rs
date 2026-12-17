//! Operator force-seal / stream repair handler (`Opcode::RepairStream`, `0x42`).
//!
//! Recovers streams that lost both Primary and intersecting Secondary seal quorum:
//! - `dry_run = true`: side-effect-free metadata inspection (no EN seal probes, no fencing).
//! - `dry_run = false` with `accept_data_loss = true`: runs `SealMode::ForceRepair`,
//!   which attempts normal zero-loss Phase 1 + Secondary quorum first, then falls back
//!   to best-effort surviving Secondary (with immediate DR S3 flush) or durable metadata
//!   floor (pruning lost unflushed extents and truncating `producer_state`).

use std::collections::BTreeMap;
use std::time::Duration;

use common::types::{
    Epoch, ErrorCode, ExtentState, RepairOutcome, RepairStreamItem, StorageClass, StreamId,
};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{
    PlannedSealOutcome, SealMode, SealResolutionSource, StreamManagerStore, fallback_seal_quorum,
};
use crate::controller::MAX_CONCURRENT_FAILOVERS;
use crate::metadata::StreamRow;

impl StreamManagerStore {
    /// Handle `RepairStream` (`0x42`): single stream (by ID or name) or bulk `--all`
    /// stuck streams, supporting `--dry-run` and `--accept-data-loss`.
    pub(super) async fn handle_repair_stream(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, stream_name, all_stuck, dry_run, accept_data_loss) =
            match &frame.variable_header {
                VariableHeader::RepairStream {
                    request_id,
                    stream_id,
                    stream_name,
                    all_stuck,
                    dry_run,
                    accept_data_loss,
                } => (
                    *request_id,
                    *stream_id,
                    stream_name.clone(),
                    *all_stuck,
                    *dry_run,
                    *accept_data_loss,
                ),
                _ => {
                    return Frame::repair_stream_resp_error(
                        frame.request_id(),
                        ErrorCode::InvalidRequest,
                        "invalid RepairStream frame",
                    );
                }
            };

        let has_explicit_target = stream_id.0 > 0 || stream_name.is_some();
        if all_stuck && has_explicit_target {
            return Frame::repair_stream_resp_error(
                request_id,
                ErrorCode::InvalidRequest,
                "cannot specify both all_stuck and a specific stream_id/stream_name",
            );
        }
        if !all_stuck && !has_explicit_target {
            return Frame::repair_stream_resp_error(
                request_id,
                ErrorCode::InvalidRequest,
                "must specify stream_id, stream_name, or all_stuck",
            );
        }
        if !dry_run && !accept_data_loss {
            return Frame::repair_stream_resp_error(
                request_id,
                ErrorCode::InvalidRequest,
                "refusing destructive stream repair without accept_data_loss=true; run with --dry-run first",
            );
        }

        let targets: Vec<StreamRow> = if all_stuck {
            match self.find_stuck_streams().await {
                Ok(rows) => rows,
                Err(e) => {
                    warn!("repair_stream: find_stuck_streams failed: {e}");
                    return Frame::repair_stream_resp_error(
                        request_id,
                        e.wire_error_code(),
                        &format!("repair_stream: {e}"),
                    );
                }
            }
        } else {
            let row_res = if stream_id.0 > 0 {
                self.store.get_stream(stream_id).await
            } else if let Some(ref name) = stream_name {
                self.store.get_stream_by_name(name).await
            } else {
                Ok(None)
            };
            match row_res {
                Ok(Some(row)) => vec![row],
                Ok(None) => {
                    let label = if stream_id.0 > 0 {
                        format!("stream {stream_id}")
                    } else {
                        format!("stream '{}'", stream_name.as_deref().unwrap_or(""))
                    };
                    return Frame::repair_stream_resp_error(
                        request_id,
                        ErrorCode::UnknownStream,
                        &format!("{label} not found"),
                    );
                }
                Err(e) => {
                    warn!("repair_stream: target lookup failed: {e}");
                    return Frame::repair_stream_resp_error(
                        request_id,
                        e.wire_error_code(),
                        &format!("repair_stream lookup: {e}"),
                    );
                }
            }
        };

        let mut results = Vec::with_capacity(targets.len());
        if dry_run {
            let alive_nodes = match self.store.get_alive_nodes().await {
                Ok(nodes) => nodes,
                Err(e) => {
                    return Frame::repair_stream_resp_error(
                        request_id,
                        e.wire_error_code(),
                        &format!("repair_stream alive nodes: {e}"),
                    );
                }
            };
            for stream in targets {
                results.push(self.inspect_stream_for_repair(&stream, &alive_nodes).await);
            }
        } else {
            for batch in targets.chunks(MAX_CONCURRENT_FAILOVERS) {
                let futs = batch
                    .iter()
                    .map(|stream| self.execute_stream_repair(stream));
                results.extend(future::join_all(futs).await);
            }
        }

        Frame::new(
            VariableHeader::RepairStreamResp {
                request_id,
                results,
            },
            None,
        )
    }

    /// Discover all streams that currently lack both an alive Primary and an
    /// intersecting Secondary seal quorum (`alive_secondaries < fallback_seal_quorum(rf)`).
    async fn find_stuck_streams(&self) -> Result<Vec<StreamRow>, common::errors::StorageError> {
        // Deduplicate candidates across Mutable and SealedOnly streams, ordered by stream_id.
        let mut candidates: BTreeMap<u32, (Epoch, bool)> = BTreeMap::new();
        for (sid, epoch, _rf) in self.store.get_streams_with_mutable_extents_and_rf().await? {
            candidates.insert(sid.0, (epoch, true));
        }
        for info in self.store.get_streams_without_mutable_extent().await? {
            if info.has_immutable_s3 {
                candidates
                    .entry(info.stream_id.0)
                    .or_insert((info.epoch, false));
            }
        }

        let mut stuck = Vec::new();
        for (sid_raw, (epoch, _has_mutable)) in candidates {
            let sid = StreamId(sid_raw);
            let replicas = self.store.get_replicas_with_liveness(sid, epoch).await?;
            let is_stuck = if replicas.is_empty() {
                true
            } else {
                let rf = replicas.len();
                let required_sec = fallback_seal_quorum(rf);
                let primary_alive = replicas
                    .iter()
                    .any(|r| r.role == 0 && r.is_alive && !self.is_node_suspect(&r.node_addr));
                let alive_secondaries = replicas
                    .iter()
                    .filter(|r| r.role != 0 && r.is_alive && !self.is_node_suspect(&r.node_addr))
                    .count();
                !primary_alive && alive_secondaries < required_sec
            };
            if is_stuck && let Some(stream) = self.store.get_stream(sid).await? {
                stuck.push(stream);
            }
        }
        Ok(stuck)
    }

    /// Side-effect-free metadata inspection for `--dry-run` (no EN seal probes,
    /// no epoch fencing, no DB mutation).
    async fn inspect_stream_for_repair(
        &self,
        stream: &StreamRow,
        alive_nodes: &[crate::metadata::NodeRow],
    ) -> RepairStreamItem {
        let stream_id = stream.stream_id;
        let current_epoch = match self.store.get_stream_epoch(stream_id).await {
            Ok(ep) => ep,
            Err(e) => {
                return RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: 0,
                    new_epoch: 0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: format!("failed to load stream epoch: {e}"),
                };
            }
        };

        let ctx = match self.store.get_seal_context(stream_id, current_epoch).await {
            Ok(Some(c)) => c,
            Ok(None) => {
                return RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: current_epoch.0,
                    new_epoch: current_epoch.0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: "stream disappeared during inspection".to_string(),
                };
            }
            Err(e) => {
                return RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: current_epoch.0,
                    new_epoch: current_epoch.0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: format!("failed to load seal context: {e}"),
                };
            }
        };

        let configured_rf = stream.replication_factor as usize;
        let write_quorum = configured_rf / 2 + 1;
        let eligible_alive = alive_nodes
            .iter()
            .filter(|n| !self.is_node_suspect(&n.addr))
            .count();
        let has_journal_primary = !stream.storage_class.uses_journal()
            || alive_nodes
                .iter()
                .any(|n| n.journal_enabled && !self.is_node_suspect(&n.addr));

        if ctx.current_epoch == Epoch(0) || !ctx.is_epoch_ready {
            return RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: ctx.current_epoch.0,
                new_epoch: ctx.current_epoch.0,
                sealed_end_offset: ctx.active_extent.as_ref().map_or(0, |e| e.start_offset),
                new_primary_addr: String::new(),
                outcome: if eligible_alive >= write_quorum && has_journal_primary {
                    RepairOutcome::WouldRepairZeroLoss
                } else {
                    RepairOutcome::Failed
                },
                data_loss: false,
                detail: if eligible_alive >= write_quorum && has_journal_primary {
                    "epoch not yet activated; replaceable without data loss".to_string()
                } else {
                    format!(
                        "insufficient alive nodes: need >= {write_quorum} (journal_ok={has_journal_primary}), have {eligible_alive}"
                    )
                },
            };
        }

        let can_reopen_from_metadata = if !ctx.has_active_extent {
            if stream.storage_class == StorageClass::Memory {
                true
            } else if let Some(ref ext) = ctx.active_extent {
                ext.state == ExtentState::Flushed && !ctx.has_unflushed_immutable_at_epoch
            } else {
                false
            }
        } else {
            false
        };
        if can_reopen_from_metadata {
            let tail_end = ctx.active_extent.as_ref().map_or(0, |e| e.end_offset);
            return RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: ctx.current_epoch.0,
                new_epoch: ctx.current_epoch.0,
                sealed_end_offset: tail_end,
                new_primary_addr: String::new(),
                outcome: if eligible_alive >= write_quorum && has_journal_primary {
                    RepairOutcome::WouldRepairZeroLoss
                } else {
                    RepairOutcome::Failed
                },
                data_loss: false,
                detail: if eligible_alive >= write_quorum && has_journal_primary {
                    "no active or unflushed extents; reopenable from metadata without data loss"
                        .to_string()
                } else {
                    format!(
                        "insufficient alive nodes to reopen: need >= {write_quorum} (journal_ok={has_journal_primary}), have {eligible_alive}"
                    )
                },
            };
        }

        let replicas = match self
            .store
            .get_replicas_with_liveness(stream_id, ctx.current_epoch)
            .await
        {
            Ok(r) => r,
            Err(e) => {
                return RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: ctx.current_epoch.0,
                    new_epoch: ctx.current_epoch.0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: format!("failed to load replica liveness: {e}"),
                };
            }
        };

        let rf = replicas.len().max(1);
        let required_sec = fallback_seal_quorum(rf);
        let primary_alive = replicas
            .iter()
            .any(|r| r.role == 0 && r.is_alive && !self.is_node_suspect(&r.node_addr));
        let alive_secondaries = replicas
            .iter()
            .filter(|r| r.role != 0 && r.is_alive && !self.is_node_suspect(&r.node_addr))
            .count();
        let total_alive = usize::from(primary_alive) + alive_secondaries;

        if primary_alive && total_alive >= (rf / 2 + 1) && ctx.has_active_extent {
            return RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: ctx.current_epoch.0,
                new_epoch: ctx.current_epoch.0,
                sealed_end_offset: ctx.active_extent.as_ref().map_or(0, |e| e.end_offset),
                new_primary_addr: replicas
                    .iter()
                    .find(|r| r.role == 0)
                    .map(|r| r.node_addr.clone())
                    .unwrap_or_default(),
                outcome: RepairOutcome::HealthySkipped,
                data_loss: false,
                detail: format!("healthy: primary alive, {total_alive}/{rf} replicas alive"),
            };
        }

        if eligible_alive < write_quorum || !has_journal_primary {
            return RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: ctx.current_epoch.0,
                new_epoch: ctx.current_epoch.0,
                sealed_end_offset: ctx.active_extent.as_ref().map_or(0, |e| e.start_offset),
                new_primary_addr: String::new(),
                outcome: RepairOutcome::Failed,
                data_loss: false,
                detail: format!(
                    "insufficient alive nodes for replacement: need >= {write_quorum} (journal_ok={has_journal_primary}), have {eligible_alive}"
                ),
            };
        }

        if primary_alive || alive_secondaries >= required_sec {
            return RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: ctx.current_epoch.0,
                new_epoch: ctx.current_epoch.0,
                sealed_end_offset: ctx.active_extent.as_ref().map_or(0, |e| e.end_offset),
                new_primary_addr: String::new(),
                outcome: RepairOutcome::WouldRepairZeroLoss,
                data_loss: false,
                detail: format!(
                    "recoverable without data loss (primary_alive={primary_alive}, alive_secondaries={alive_secondaries}/{required_sec})"
                ),
            };
        }

        let floor = self
            .store
            .get_epoch_durable_floor(stream_id, ctx.current_epoch)
            .await
            .ok()
            .flatten();
        let (floor_end, lost_unflushed) = match floor {
            Some(f) => (f.end_offset, f.lost_unflushed_extents),
            None => (ctx.active_extent.as_ref().map_or(0, |e| e.start_offset), 0),
        };
        let detail = if alive_secondaries > 0 {
            format!(
                "stuck (primary dead, {alive_secondaries}/{required_sec} alive secondary); force-repair would recover from surviving secondary (potential data loss, durable_floor={floor_end}, alive_cluster_nodes={eligible_alive})"
            )
        } else {
            format!(
                "stuck (0/{rf} replicas alive); force-repair would truncate to durable floor offset={floor_end} (lost_unflushed_extents={lost_unflushed}, alive_cluster_nodes={eligible_alive})"
            )
        };
        RepairStreamItem {
            stream_id: stream_id.0,
            stream_name: stream.stream_name.clone(),
            storage_class: stream.storage_class,
            old_epoch: ctx.current_epoch.0,
            new_epoch: ctx.current_epoch.0,
            sealed_end_offset: floor_end,
            new_primary_addr: String::new(),
            outcome: RepairOutcome::WouldRepairDataLoss,
            data_loss: true,
            detail,
        }
    }

    /// Non-fencing Primary liveness check used before `ForceRepair`: if metadata
    /// reports an active, ready epoch with live Primary and quorum, confirm with a
    /// bounded `QueryOffset { require_active_primary: true }` probe so genuinely
    /// healthy streams return `HealthySkipped` without bumping epoch, while
    /// pre-heartbeat-expiry crashed/restarted Primaries still proceed to repair.
    async fn probe_healthy_active_stream(
        &self,
        stream: &StreamRow,
        epoch: Epoch,
    ) -> Option<RepairStreamItem> {
        if epoch == Epoch(0) {
            return None;
        }
        let ctx = self
            .store
            .get_seal_context(stream.stream_id, epoch)
            .await
            .ok()??;
        if ctx.current_epoch != epoch || !ctx.is_epoch_ready || !ctx.has_active_extent {
            return None;
        }
        let replicas = self
            .store
            .get_replicas_with_liveness(stream.stream_id, epoch)
            .await
            .ok()?;
        let rf = replicas.len();
        if rf == 0 {
            return None;
        }
        let primary_addr = replicas
            .iter()
            .find(|r| r.role == 0 && r.is_alive && !self.is_node_suspect(&r.node_addr))
            .map(|r| r.node_addr.clone())?;
        let total_alive = replicas
            .iter()
            .filter(|r| r.is_alive && !self.is_node_suspect(&r.node_addr))
            .count();
        if total_alive < (rf / 2 + 1) {
            return None;
        }

        let probe_frame = Frame::new(
            VariableHeader::QueryOffset {
                request_id: self.en_pool.alloc_request_id(),
                stream_id: stream.stream_id,
                require_active_primary: true,
            },
            None,
        );
        let resp = tokio::time::timeout(
            Duration::from_millis(250),
            self.en_pool.send_request(&primary_addr, probe_frame),
        )
        .await
        .ok()?
        .ok()?;

        if let VariableHeader::QueryOffsetResp { offset, .. } = resp.variable_header {
            return Some(RepairStreamItem {
                stream_id: stream.stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: epoch.0,
                new_epoch: epoch.0,
                sealed_end_offset: offset.0,
                new_primary_addr: primary_addr,
                outcome: RepairOutcome::HealthySkipped,
                data_loss: false,
                detail: format!(
                    "healthy: primary alive and serving active epoch ({total_alive}/{rf} replicas alive)"
                ),
            });
        }
        None
    }

    async fn execute_stream_repair(&self, stream: &StreamRow) -> RepairStreamItem {
        let stream_id = stream.stream_id;
        let old_epoch = match self.store.get_stream_epoch(stream_id).await {
            Ok(ep) => ep,
            Err(e) => {
                return RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: 0,
                    new_epoch: 0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: format!("failed to load stream epoch: {e}"),
                };
            }
        };

        if let Some(skipped) = self.probe_healthy_active_stream(stream, old_epoch).await {
            info!(
                "RepairStream: skipping healthy stream {} ('{}', epoch={}, primary={})",
                stream_id, stream.stream_name, old_epoch, skipped.new_primary_addr
            );
            return skipped;
        }

        info!(
            "RepairStream: executing ForceRepair for stream {} ('{}', storage_class={}, epoch={})",
            stream_id,
            stream.stream_name,
            stream.storage_class.as_str(),
            old_epoch,
        );

        match self
            .seal_and_advance_epoch_with_mode(
                stream_id,
                old_epoch,
                SealMode::ForceRepair,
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
                already_advanced,
                data_loss,
                resolution_source,
                lost_unflushed_extents,
            }) => {
                let outcome = match resolution_source {
                    SealResolutionSource::NormalQuorum => RepairOutcome::RepairedZeroLoss,
                    SealResolutionSource::ManualSurvivor => RepairOutcome::RepairedFromSurvivor,
                    SealResolutionSource::AutoAllUnknownStream
                    | SealResolutionSource::ManualMetadataFloor => {
                        RepairOutcome::RepairedFromMetadataFloor
                    }
                };
                let detail = if already_advanced {
                    format!("epoch already advanced concurrently to {new_epoch}")
                } else {
                    match resolution_source {
                        SealResolutionSource::NormalQuorum => {
                            format!("sealed via normal quorum (degraded={degraded})")
                        }
                        SealResolutionSource::ManualSurvivor => format!(
                            "force-sealed from surviving secondary below quorum (degraded={degraded}, potential data loss)"
                        ),
                        SealResolutionSource::AutoAllUnknownStream
                        | SealResolutionSource::ManualMetadataFloor => format!(
                            "force-sealed to durable metadata floor (lost_unflushed_extents={lost_unflushed_extents}, degraded={degraded})"
                        ),
                    }
                };
                RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: old_epoch.0,
                    new_epoch: new_epoch.0,
                    sealed_end_offset: end_offset.0,
                    new_primary_addr: new_primary,
                    outcome,
                    data_loss,
                    detail,
                }
            }
            Ok(PlannedSealOutcome::SkippedInsufficientPeers {
                configured_rf,
                required_quorum,
                available_alive,
            }) => RepairStreamItem {
                stream_id: stream_id.0,
                stream_name: stream.stream_name.clone(),
                storage_class: stream.storage_class,
                old_epoch: old_epoch.0,
                new_epoch: old_epoch.0,
                sealed_end_offset: 0,
                new_primary_addr: String::new(),
                outcome: RepairOutcome::Failed,
                data_loss: false,
                detail: format!(
                    "insufficient alive peers: need >= {required_quorum} (RF={configured_rf}), available={available_alive}"
                ),
            },
            Err(e) => {
                warn!("RepairStream failed for stream {stream_id} epoch {old_epoch}: {e}");
                RepairStreamItem {
                    stream_id: stream_id.0,
                    stream_name: stream.stream_name.clone(),
                    storage_class: stream.storage_class,
                    old_epoch: old_epoch.0,
                    new_epoch: old_epoch.0,
                    sealed_end_offset: 0,
                    new_primary_addr: String::new(),
                    outcome: RepairOutcome::Failed,
                    data_loss: false,
                    detail: e.to_string(),
                }
            }
        }
    }
}
