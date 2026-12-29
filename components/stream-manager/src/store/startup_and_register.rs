use std::time::Duration;

use common::errors::{
    EpochSealedSnafu, EpochStaleSnafu, InternalSnafu, InvalidRequestSnafu, NetworkSnafu,
    NodeShuttingDownSnafu, NotPrimarySnafu, PayloadTooLargeSnafu, ReplicationTimeoutSnafu,
    ResourceExhaustedSnafu, StorageError, UnknownNodeSnafu, UnknownStreamSnafu,
};
use common::types::{Epoch, ErrorCode, ExtentId, Offset, StreamConfig, StreamId};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::epoch_reconciler::{DriveOutcome, RegInputs};
use super::stream_gate::StreamPermit;
use super::{StreamManagerStore, report_extents_from_node_pooled};
use crate::metadata::{EpochSealResult, ExtentTarget};

impl StreamManagerStore {
    /// Reconcile SM metadata with EN state on startup.
    ///
    /// During SM downtime, Primary ENs may have autonomously created extents
    /// (extent-full within an epoch). The NOTIFY_SEALED_EXTENT fire-and-forget
    /// notifications would have been lost. This method queries each Primary EN
    /// for its extent state and updates MySQL metadata accordingly.
    ///
    /// For each stream with an active extent:
    /// 1. Find the Primary EN from replica metadata
    /// 2. Send REPORT_EXTENTS(epoch) to the Primary
    /// 3. Call reconcile_extents to upsert any missing extents into MySQL
    ///
    /// Best-effort: failures for individual streams are logged and skipped.
    pub async fn reconcile_on_startup(&self) {
        self.reconcile_on_startup_while(|| true).await;
    }

    /// Leadership-fenced variant of [`Self::reconcile_on_startup`] that stops
    /// immediately if `still_leader()` returns `false` (preventing concurrent
    /// startup reconciliation across a leadership handoff).
    pub async fn reconcile_on_startup_while<F>(&self, still_leader: F)
    where
        F: Fn() -> bool + Sync,
    {
        if !still_leader() {
            return;
        }
        // First drive any non-terminal epoch transitions left behind by a
        // previous SM crash or transient registration/Phase 2 failures.
        match self
            .reconcile_sweep(crate::store::TRANSITION_SWEEP_BATCH_SIZE)
            .await
        {
            Ok(repaired) if repaired > 0 => {
                info!("startup reconciliation: repaired {repaired} epoch transition(s)");
            }
            Ok(_) => {}
            Err(e) => {
                warn!("startup reconciliation: transition sweep failed: {e}");
            }
        }
        if !still_leader() {
            return;
        }

        let streams = match self.store.get_streams_with_mutable_extents().await {
            Ok(s) => s,
            Err(e) => {
                warn!("startup reconciliation: failed to get active streams: {e}");
                return;
            }
        };

        if streams.is_empty() {
            info!("startup reconciliation: no active streams to reconcile");
            return;
        }

        info!(
            "startup reconciliation: checking {} stream(s) for missed extent notifications",
            streams.len()
        );

        const MAX_CONCURRENT_RECONCILE: usize = 16;
        let mut reconciled = 0u32;
        let mut skipped = 0u32;
        let still_leader_ref = &still_leader;

        for batch in streams.chunks(MAX_CONCURRENT_RECONCILE) {
            if !still_leader_ref() {
                info!("startup reconciliation aborted: lost SM leadership");
                return;
            }
            let futs = batch.iter().map(|&(stream_id, epoch)| async move {
                if !still_leader_ref() {
                    return None;
                }
                let _permit = self.stream_gate.acquire(stream_id).await;
                let active = match self.store.get_mutable_extent(stream_id).await {
                    Ok(Some(ext)) => ext,
                    Ok(None) => return None,
                    Err(e) => {
                        warn!(
                            "startup reconciliation: get_mutable_extent for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let replicas = match self.store.get_replicas(stream_id, active.epoch).await {
                    Ok(r) => r,
                    Err(e) => {
                        warn!(
                            "startup reconciliation: get_replicas for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let primary_addr = match replicas.iter().find(|r| r.role == 0) {
                    Some(r) => r.node_addr.clone(),
                    None => {
                        warn!(
                            "startup reconciliation: no primary replica for stream {:?}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                let en_extents = match tokio::time::timeout(
                    Duration::from_secs(2),
                    report_extents_from_node_pooled(&self.en_pool, &primary_addr, stream_id, epoch),
                )
                .await
                {
                    Ok(Ok(extents)) => extents,
                    Ok(Err(e)) => {
                        warn!(
                            "startup reconciliation: REPORT_EXTENTS to {primary_addr} for stream {:?}: {e}",
                            stream_id
                        );
                        return Some(false);
                    }
                    Err(_) => {
                        warn!(
                            "startup reconciliation: REPORT_EXTENTS to {primary_addr} timed out for stream {:?}",
                            stream_id
                        );
                        return Some(false);
                    }
                };

                if en_extents.is_empty() || !still_leader_ref() {
                    return None;
                }

                if let Err(e) = self
                    .store
                    .reconcile_extents(stream_id, epoch, &en_extents)
                    .await
                {
                    warn!(
                        "startup reconciliation: reconcile_extents for stream {:?}: {e}",
                        stream_id
                    );
                    return Some(false);
                }

                Some(true)
            });

            for res in future::join_all(futs).await {
                match res {
                    Some(true) => reconciled += 1,
                    Some(false) => skipped += 1,
                    None => {}
                }
            }
        }

        info!(
            "startup reconciliation complete: {reconciled} stream(s) reconciled, {skipped} skipped"
        );
    }

    /// Register the new extent on the Primary ExtentNode and wait for its ACK.
    ///
    /// This guarantees the Primary is ready to accept appends before any client
    /// learns about the new extent (via SealStreamManagerResp or DescribeStream).
    ///
    /// Uses a 1-second timeout covering both TCP connect and the RegisterExtent
    /// round-trip. On a healthy LAN this completes in sub-millisecond; a timeout
    /// indicates the Primary is likely dead or unreachable.
    /// Eagerly register an epoch's initial extent across Primary (`role == 0`)
    /// and all Secondaries (`role >= 1`) in parallel within a single 1s timeout.
    ///
    /// All replicas in `replicas` must acknowledge before SM flips activation
    /// to `Ready`, ensuring every replica recorded in `stream_replica`
    /// holds live RAM state for the epoch.
    pub(super) async fn register_epoch_replicas(
        &self,
        config: StreamConfig,
        extent_id: ExtentId,
        start_offset: u64,
        replicas: &[(String, u8)],
    ) -> Result<(), StorageError> {
        self.register_epoch_replicas_with_bootstrap(config, extent_id, start_offset, replicas, None)
            .await
    }

    pub(super) async fn register_epoch_replicas_with_bootstrap(
        &self,
        config: StreamConfig,
        extent_id: ExtentId,
        start_offset: u64,
        replicas: &[(String, u8)],
        preloaded_bootstrap: Option<crate::metadata::EpochBootstrap>,
    ) -> Result<(), StorageError> {
        let bootstrap = match preloaded_bootstrap {
            Some(b) => b,
            None => {
                self.store
                    .get_stream_epoch_bootstrap(config.stream_id)
                    .await?
            }
        };
        let writer_token = bootstrap.writer_token;
        let (timestamp_floor_ms, trim_offset, producer_state) = if start_offset > 0 {
            let clamped_ps = match bootstrap.producer_state.as_deref() {
                Some(b) if !b.is_empty() => {
                    common::producer_state::truncate_producer_state_blob(b, start_offset).map_err(
                        |e| {
                            InternalSnafu {
                                message: format!(
                                    "corrupt persisted producer_state for stream {}: {e}",
                                    config.stream_id
                                ),
                            }
                            .build()
                        },
                    )?
                }
                _ => None,
            };
            (
                bootstrap.timestamp_floor_ms,
                bootstrap.trim_offset,
                clamped_ps,
            )
        } else {
            (0, 0, None)
        };
        let secondary_addrs: Vec<String> = replicas
            .iter()
            .filter(|(_, role)| *role != common::types::ROLE_PRIMARY)
            .map(|(addr, _)| addr.clone())
            .collect();

        let futures: Vec<_> = replicas
            .iter()
            .map(|(addr, role)| {
                let pool = self.en_pool.clone();
                let addr = addr.clone();
                let role = *role;
                let replica_addrs = if role == common::types::ROLE_PRIMARY {
                    secondary_addrs.clone()
                } else {
                    Vec::new()
                };
                let producer_state = producer_state.clone();
                async move {
                    let result = tokio::time::timeout(Duration::from_millis(1000), async {
                        let resp = pool
                            .send_request(
                                &addr,
                                Frame::new(
                                    VariableHeader::RegisterExtent {
                                        request_id: pool.alloc_request_id(),
                                        extent_id,
                                        role,
                                        start_offset: Offset(start_offset),
                                        config,
                                        replica_addrs,
                                        timestamp_floor_ms,
                                        trim_offset,
                                        producer_state,
                                    },
                                    None,
                                )
                                .with_writer_token(writer_token),
                            )
                            .await
                            .map_err(|e| {
                                NetworkSnafu {
                                    message: format!(
                                        "RegisterExtent to ExtentNode {addr} (role={role}): {e}"
                                    ),
                                }
                                .build()
                            })?;

                        if resp.is_error_response() {
                            let detail = format!(
                                "ExtentNode {addr} (role={role}) rejected RegisterExtent: {}",
                                resp.error_message()
                            );
                            return Err(register_error_from_frame(&resp, config, extent_id, detail));
                        }
                        Ok(())
                    })
                    .await;

                    match result {
                        Ok(Ok(())) => Ok((addr, role)),
                        Ok(Err(e)) => Err((addr, e)),
                        Err(_) => Err((
                            addr.clone(),
                            NetworkSnafu {
                                message: format!(
                                    "RegisterExtent to ExtentNode {addr} (role={role}) timed out (1s)"
                                ),
                            }
                            .build(),
                        )),
                    }
                }
            })
            .collect();

        let results = future::join_all(futures).await;
        for res in results {
            if let Err((failed_addr, err)) = res {
                self.mark_addrs_suspect(&[failed_addr]);
                return Err(err);
            }
        }

        info!(
            "RegisterExtent ACK from all {} replicas: stream={}, extent={}, epoch={}, secondaries=[{}]",
            replicas.len(),
            config.stream_id,
            extent_id,
            config.epoch,
            secondary_addrs.join(", "),
        );
        Ok(())
    }

    /// Atomically replace a never-activated epoch (activation != Ready) with a
    /// fresh successor epoch on surviving alive nodes without issuing Phase 1
    /// `SealExtentNodePrepare` against potentially uninitialized replicas.
    /// Safe because `bump_epoch_if_unready` verifies activation != Ready
    /// atomically inside the MySQL transaction (and supersedes the old
    /// transition row there) before advancing the epoch.
    ///
    /// Returns `Ok(None)` if the target extent already became Ready
    /// concurrently (so `seal_and_advance_epoch` can fall through to normal
    /// Phase 1 sealing) or if the stream no longer exists.
    /// Atomically replace a never-activated epoch (`Pending`) with a fresh
    /// successor epoch on surviving alive nodes without issuing Phase 1
    /// `SealExtentNodePrepare` against potentially uninitialized replicas.
    pub(super) async fn try_replace_unready_epoch_locked(
        &self,
        permit: &StreamPermit,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
    ) -> Result<Option<(Epoch, Offset, String)>, StorageError> {
        self.try_replace_unready_epoch_excluding_locked(
            permit,
            ExtentTarget {
                stream_id,
                extent_id,
                start_offset,
                epoch: expected_epoch,
            },
            &[],
            false,
        )
        .await
    }

    pub(super) async fn try_replace_unready_epoch_excluding_locked(
        &self,
        permit: &StreamPermit,
        target: ExtentTarget,
        exclude_addrs: &[String],
        require_non_excluded: bool,
    ) -> Result<Option<(Epoch, Offset, String)>, StorageError> {
        let ExtentTarget {
            stream_id,
            extent_id,
            start_offset,
            epoch: expected_epoch,
        } = target;
        let Some(stream_row) = self.store.get_stream(stream_id).await? else {
            return Ok(None);
        };
        let rf = stream_row.replication_factor as usize;
        let quorum = rf / 2 + 1;
        let nodes = self
            .allocator
            .pick_nodes_excluding_for_storage_class(
                rf,
                quorum,
                exclude_addrs,
                stream_row.storage_class,
            )
            .await?;
        if require_non_excluded
            && nodes
                .iter()
                .any(|n| exclude_addrs.iter().any(|ex| ex == &n.addr))
        {
            return Ok(None);
        }
        let new_replicas: Vec<(String, u8)> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.addr.clone(), i as u8))
            .collect();

        let (seal_res, allocated) = self
            .store
            .bump_epoch_if_unready(
                stream_id,
                expected_epoch,
                extent_id,
                start_offset,
                &new_replicas,
            )
            .await?;
        match seal_res {
            EpochSealResult::ExtentAlreadyReady => Ok(None),
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                let (effective_epoch, primary_addr) = self
                    .ensure_epoch_ready_locked(permit, stream_id, current_epoch)
                    .await?;
                Ok(Some((effective_epoch, Offset(0), primary_addr)))
            }
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id: _,
                effective_end_offset,
            } => {
                let new_primary_addr = new_replicas[0].0.clone();
                let (row, reg_inputs) = if let Some(alloc) = allocated {
                    let config = StreamConfig {
                        stream_id,
                        replication_factor: new_replicas.len() as u8,
                        epoch: new_epoch,
                        storage_class: stream_row.storage_class,
                        timestamp_type: stream_row.timestamp_type,
                        policy: common::types::ExtentPolicy {
                            cache: stream_row.cache_extents,
                            min_capacity: stream_row.min_extent_capacity,
                            max_capacity: stream_row.max_extent_capacity,
                            scale_factor: stream_row.extent_growth_factor,
                            enable_extent_pool: stream_row.enable_extent_pool,
                        },
                    };
                    (
                        alloc.transition,
                        Some(RegInputs {
                            config,
                            extent_id: new_extent_id,
                            start_offset: effective_end_offset,
                            replicas: new_replicas,
                            bootstrap: alloc.bootstrap,
                        }),
                    )
                } else {
                    let row = self
                        .store
                        .get_advance_transition(stream_id, new_epoch)
                        .await?
                        .ok_or_else(|| InternalSnafu {
                            message: format!(
                                "missing epoch transition for stream {stream_id} epoch {new_epoch} after unready replacement"
                            ),
                        }
                        .build())?;
                    (row, None)
                };
                match self
                    .drive_transition_locked(permit, &row, reg_inputs, "try_replace_unready_epoch")
                    .await?
                {
                    DriveOutcome::Activated(_) => {
                        info!(
                            "try_replace_unready_epoch: replaced unready stream {} epoch {} with epoch {} extent {}",
                            stream_id, expected_epoch, new_epoch, new_extent_id
                        );
                        Ok(Some((
                            new_epoch,
                            Offset(effective_end_offset),
                            new_primary_addr,
                        )))
                    }
                    DriveOutcome::Superseded(latest) => {
                        let (confirmed_epoch, primary_addr) = self
                            .ensure_epoch_ready_locked(permit, stream_id, latest)
                            .await?;
                        Ok(Some((confirmed_epoch, Offset(0), primary_addr)))
                    }
                    DriveOutcome::Failed { err: e, .. } => Err(e),
                }
            }
        }
    }
}

/// Convert an error response frame returned by an ExtentNode's `RegisterExtent`
/// handler into the matching typed [`StorageError`], preserving its wire
/// [`ErrorCode`] (e.g. `ResourceExhausted` on memory-budget pressure) so
/// `StreamManager` propagates retriable codes intact instead of collapsing them
/// into `InternalError`.
fn register_error_from_frame(
    resp: &Frame,
    config: StreamConfig,
    extent_id: ExtentId,
    detail: String,
) -> StorageError {
    match ErrorCode::from_u16(resp.error_code()) {
        Some(ErrorCode::ResourceExhausted) => ResourceExhaustedSnafu { message: detail }.build(),
        Some(ErrorCode::NodeShuttingDown) => NodeShuttingDownSnafu { message: detail }.build(),
        Some(ErrorCode::InvalidRequest) => InvalidRequestSnafu { message: detail }.build(),
        Some(ErrorCode::PayloadTooLarge) => PayloadTooLargeSnafu { message: detail }.build(),
        Some(ErrorCode::UnknownNode) => UnknownNodeSnafu { message: detail }.build(),
        Some(ErrorCode::EpochStale) => EpochStaleSnafu {
            stream_id: config.stream_id,
            epoch: config.epoch,
        }
        .build(),
        Some(ErrorCode::UnknownStream) => UnknownStreamSnafu {
            stream_id: config.stream_id,
        }
        .build(),
        Some(ErrorCode::EpochSealed) => EpochSealedSnafu {
            stream_id: config.stream_id,
            epoch: config.epoch,
            extent_id,
        }
        .build(),
        Some(ErrorCode::NotPrimary) => NotPrimarySnafu {
            stream_id: config.stream_id,
            epoch: config.epoch,
        }
        .build(),
        Some(ErrorCode::ReplicationTimeout) => ReplicationTimeoutSnafu {
            stream_id: config.stream_id,
            epoch: config.epoch,
            extent_id,
        }
        .build(),
        Some(ErrorCode::SealRequired) => common::errors::SealRequiredSnafu {
            stream_id: config.stream_id,
            epoch: config.epoch,
            extent_id,
            message: detail,
        }
        .build(),
        _ => InternalSnafu { message: detail }.build(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::types::{ExtentPolicy, StorageClass, TimestampType};

    #[test]
    fn register_error_from_frame_preserves_typed_wire_error_codes() {
        let config = StreamConfig {
            stream_id: StreamId(9),
            replication_factor: 3,
            epoch: Epoch(12),
            storage_class: StorageClass::S3,
            timestamp_type: TimestampType::CreateTime,
            policy: ExtentPolicy::default(),
        };
        let req = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 42,
                extent_id: ExtentId(77),
                role: 0,
                start_offset: Offset(100),
                config,
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        );

        let resp_mem = Frame::error_from_request(
            &req,
            ErrorCode::ResourceExhausted,
            "extent node memory budget exceeded",
            ExtentId(77),
        );
        let err = register_error_from_frame(
            &resp_mem,
            config,
            ExtentId(77),
            "ExtentNode 172.17.0.5:9801 (role=0) rejected RegisterExtent: extent node memory budget exceeded".to_string(),
        );
        assert!(matches!(err, StorageError::ResourceExhausted { .. }));
        assert_eq!(err.wire_error_code(), ErrorCode::ResourceExhausted);
        assert!(
            err.to_string()
                .contains("extent node memory budget exceeded")
        );

        let resp_down = Frame::error_from_request(
            &req,
            ErrorCode::NodeShuttingDown,
            "extent node shutting down",
            ExtentId(77),
        );
        let err_down = register_error_from_frame(
            &resp_down,
            config,
            ExtentId(77),
            "shutting down".to_string(),
        );
        assert!(matches!(err_down, StorageError::NodeShuttingDown { .. }));
        assert_eq!(err_down.wire_error_code(), ErrorCode::NodeShuttingDown);

        let resp_stale = Frame::error_from_request(
            &req,
            ErrorCode::EpochStale,
            "epoch already sealed",
            ExtentId(77),
        );
        let err_stale =
            register_error_from_frame(&resp_stale, config, ExtentId(77), "epoch stale".to_string());
        assert!(matches!(err_stale, StorageError::EpochStale { .. }));
        assert_eq!(err_stale.wire_error_code(), ErrorCode::EpochStale);
    }
}
