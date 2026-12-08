use std::time::Duration;

use common::errors::{
    EpochSealedSnafu, EpochStaleSnafu, InternalSnafu, InvalidRequestSnafu, NetworkSnafu,
    NodeShuttingDownSnafu, NotPrimarySnafu, PayloadTooLargeSnafu, ReplicationTimeoutSnafu,
    ResourceExhaustedSnafu, StorageError, UnknownNodeSnafu, UnknownStreamSnafu,
};
use common::types::{Epoch, ErrorCode, ExtentId, ExtentPolicy, Offset, StreamConfig, StreamId};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{RegisterRecovery, StreamManagerStore, report_extents_from_node_pooled};
use crate::metadata::EpochSealResult;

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
        // First repair any active extents left unready (primary_ready = 0) by a
        // previous SM crash or transient RegisterExtent failure.
        let repaired = self.repair_unready_extents().await;
        if repaired > 0 {
            info!("startup reconciliation: repaired {repaired} unready active extent(s)");
        }

        // Also re-drive any interrupted Phase 2 SealExtentNodeCommit deliveries
        // whose `commit_pending` flag is still 1 (ISSUE5-001).
        let committed = self.repair_pending_seal_commits().await;
        if committed > 0 {
            info!("startup reconciliation: completed {committed} pending Phase 2 seal commit(s)");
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

        for batch in streams.chunks(MAX_CONCURRENT_RECONCILE) {
            let futs = batch.iter().map(|&(stream_id, epoch)| async move {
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

                if en_extents.is_empty() {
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
    /// All replicas in `replicas` must acknowledge before SM flips
    /// `primary_ready = 1`, ensuring every replica recorded in `stream_replica`
    /// holds live RAM state for the epoch.
    pub(super) async fn register_epoch_replicas(
        &self,
        config: StreamConfig,
        extent_id: ExtentId,
        start_offset: u64,
        replicas: &[(String, u8)],
    ) -> Result<(), StorageError> {
        let (timestamp_floor_ms, trim_offset, producer_state) = if start_offset > 0 {
            let (ts_floor, trim, ps) = self
                .store
                .get_stream_epoch_bootstrap(config.stream_id)
                .await?;
            let clamped_ps = match ps.as_deref() {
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
            (ts_floor, trim, clamped_ps)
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
                                ),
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

    /// Classify a `register_epoch_replicas` failure for `(stream_id, epoch)` by
    /// inspecting authoritative metadata:
    /// - If `stream.epoch` already advanced past `epoch`, the caller should
    ///   confirm readiness on the newer epoch instead.
    /// - If `epoch` is still current in MySQL AND its extent is already marked
    ///   `primary_ready = 1`, another SM already finished registering all
    ///   replicas of `epoch` — our redundant `RegisterExtent` merely raced with
    ///   a subsequent Phase 1 `SealExtentNodePrepare` (which fenced `epoch` on
    ///   the EN before committing `epoch -> epoch + 1` in MySQL).
    /// - Otherwise, `epoch` is genuinely still unready and the error must be
    ///   propagated.
    pub(super) async fn classify_register_failure(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<RegisterRecovery, StorageError> {
        let latest = self.store.get_stream_epoch(stream_id).await?;
        if latest.0 > epoch.0 {
            return Ok(RegisterRecovery::EpochAdvanced(latest));
        }
        if self
            .store
            .get_latest_extent_at_epoch(stream_id, epoch)
            .await?
            .is_some_and(|ext| ext.primary_ready)
        {
            return Ok(RegisterRecovery::AlreadyReady);
        }
        // Re-check stream epoch once in case a concurrent seal committed
        // `epoch -> epoch + 1` between the two queries above.
        let latest = self.store.get_stream_epoch(stream_id).await?;
        if latest.0 > epoch.0 {
            return Ok(RegisterRecovery::EpochAdvanced(latest));
        }
        Ok(RegisterRecovery::StillUnready)
    }

    /// Ensure the active extent at `epoch` (or a newer epoch if the stream
    /// advances concurrently) has been registered and acknowledged (`primary_ready = 1`)
    /// before returning the Primary address to any caller.
    ///
    /// Fast path: when `primary_ready == 1`, returns immediately with zero RPCs.
    /// Recovery path: when `primary_ready == 0` (e.g., winning manager crashed or
    /// hit a transient error between `bump_epoch_and_seal_allocate` and
    /// `register_primary`), idempotently re-drives Phase 2 `SealExtentNodeCommit`
    /// for the preceding epoch (if any), calls `register_primary`, and flips
    /// `primary_ready = 1` upon ACK.
    pub async fn ensure_epoch_primary_ready(
        &self,
        stream_id: StreamId,
        mut epoch: Epoch,
    ) -> Result<(Epoch, String), StorageError> {
        for _ in 0..16 {
            let replicas = self.store.get_replicas(stream_id, epoch).await?;
            let primary_addr = replicas
                .iter()
                .find(|r| r.role == 0)
                .map(|r| r.node_addr.clone())
                .unwrap_or_default();

            let active = self.store.get_mutable_extent(stream_id).await?;
            match active {
                Some(ext) if ext.epoch == epoch => {
                    if ext.primary_ready {
                        return Ok((epoch, primary_addr));
                    }
                    if primary_addr.is_empty() {
                        return Err(InternalSnafu {
                            message: format!(
                                "no primary replica found for unready stream {stream_id} epoch {epoch}"
                            ),
                        }
                        .build());
                    }

                    // Best-effort repair of Phase 2 SealExtentNodeCommit for the
                    // immediately preceding sealed epoch in case the winning SM
                    // crashed between DB commit and Phase 2 commit.
                    if epoch.0 > 0 {
                        let prev_epoch = Epoch(epoch.0 - 1);
                        if let Ok(Some(prev_ext)) = self
                            .store
                            .get_latest_immutable_extent_for_epoch(stream_id, prev_epoch)
                            .await
                            && let Ok(prev_replicas) =
                                self.store.get_replicas(stream_id, prev_epoch).await
                        {
                            self.spawn_seal_phase2_commits(
                                &prev_replicas,
                                stream_id,
                                prev_ext.extent_id,
                                prev_epoch,
                                prev_ext.start_offset,
                                prev_ext.end_offset,
                            );
                        }
                    }

                    let stream_row = self.store.get_stream(stream_id).await?.ok_or_else(|| {
                        InternalSnafu {
                            message: format!("stream {stream_id} not found during primary repair"),
                        }
                        .build()
                    })?;
                    let replica_pairs: Vec<(String, u8)> = replicas
                        .iter()
                        .map(|r| (r.node_addr.clone(), r.role))
                        .collect();
                    let config = StreamConfig {
                        stream_id,
                        replication_factor: replicas.len() as u8,
                        epoch,
                        storage_class: stream_row.storage_class,
                        timestamp_type: stream_row.timestamp_type,
                        policy: ExtentPolicy {
                            cache: stream_row.cache_extents,
                            min_capacity: stream_row.min_extent_capacity,
                            max_capacity: stream_row.max_extent_capacity,
                            scale_factor: stream_row.extent_growth_factor,
                            enable_extent_pool: stream_row.enable_extent_pool,
                        },
                    };

                    if let Err(e) = self
                        .register_epoch_replicas(
                            config,
                            ext.extent_id,
                            ext.start_offset,
                            &replica_pairs,
                        )
                        .await
                    {
                        match self.classify_register_failure(stream_id, epoch).await? {
                            RegisterRecovery::EpochAdvanced(latest) => {
                                epoch = latest;
                                continue;
                            }
                            RegisterRecovery::AlreadyReady => {
                                return Ok((epoch, primary_addr));
                            }
                            RegisterRecovery::StillUnready => return Err(e),
                        }
                    }
                    if !self
                        .store
                        .mark_extent_primary_ready_if_current(stream_id, ext.extent_id, epoch)
                        .await?
                    {
                        let latest = self.store.get_stream_epoch(stream_id).await?;
                        if latest.0 > epoch.0 {
                            epoch = latest;
                            continue;
                        }
                    }
                    info!(
                        "primary readiness confirmed for stream {} epoch {} extent {} on {}",
                        stream_id, epoch, ext.extent_id, primary_addr
                    );
                    return Ok((epoch, primary_addr));
                }
                Some(ext) if ext.epoch.0 > epoch.0 => {
                    epoch = ext.epoch;
                    continue;
                }
                _ => {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > epoch.0 {
                        epoch = latest;
                        continue;
                    }
                    return Ok((epoch, primary_addr));
                }
            }
        }

        Err(InternalSnafu {
            message: format!(
                "stream {stream_id} advanced repeatedly while confirming primary readiness"
            ),
        }
        .build())
    }

    /// Scan for any active extents with `primary_ready = 0` and attempt to finish
    /// their Primary registration idempotently. Returns the count repaired.
    pub async fn repair_unready_extents(&self) -> usize {
        let unready = match self.store.get_unready_mutable_extents().await {
            Ok(list) => list,
            Err(e) => {
                warn!("repair_unready_extents: query failed: {e}");
                return 0;
            }
        };
        let mut repaired = 0usize;
        for ext in unready {
            // If any replica of this never-activated (`primary_ready = 0`) epoch
            // is currently `Draining`, reallocate onto `Alive` peers immediately
            // rather than activating an epoch on a node being decommissioned.
            let has_draining = match self
                .store
                .has_draining_replica(ext.stream_id, ext.epoch)
                .await
            {
                Ok(v) => v,
                Err(e) => {
                    warn!(
                        "repair_unready_extents: has_draining_replica({}, {}) failed: {e}",
                        ext.stream_id, ext.epoch
                    );
                    false
                }
            };
            if has_draining
                && self
                    .reallocate_unready_epoch(
                        ext.stream_id,
                        ext.epoch,
                        ext.extent_id,
                        ext.start_offset,
                    )
                    .await
                    .is_ok()
            {
                repaired += 1;
                continue;
            }
            match self
                .ensure_epoch_primary_ready(ext.stream_id, ext.epoch)
                .await
            {
                Ok((confirmed_epoch, primary_addr)) => {
                    info!(
                        "repair_unready_extents: stream {} epoch {} extent {} now ready on {}",
                        ext.stream_id, confirmed_epoch, ext.extent_id, primary_addr
                    );
                    repaired += 1;
                }
                Err(e) => {
                    warn!(
                        "repair_unready_extents: stream {} epoch {} extent {} still not ready: {e}",
                        ext.stream_id, ext.epoch, ext.extent_id
                    );
                    // If any replica of this never-activated (`primary_ready = 0`) epoch
                    // is Dead, reallocate onto surviving alive nodes instead of retrying
                    // RegisterExtent against a dead node indefinitely.
                    if let Ok(replicas) = self
                        .store
                        .get_replicas_with_liveness(ext.stream_id, ext.epoch)
                        .await
                        && replicas.iter().any(|r| !r.is_alive)
                        && self
                            .reallocate_unready_epoch(
                                ext.stream_id,
                                ext.epoch,
                                ext.extent_id,
                                ext.start_offset,
                            )
                            .await
                            .is_ok()
                    {
                        repaired += 1;
                    }
                }
            }
        }
        repaired
    }

    /// Replace an unready (`primary_ready = 0`) epoch that contains a dead replica
    /// by advancing to a fresh epoch on surviving alive nodes. Safe because
    /// `bump_epoch_if_unready` verifies `primary_ready = 0` atomically inside the
    /// MySQL transaction before advancing the epoch.
    pub(super) async fn reallocate_unready_epoch(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
    ) -> Result<(), StorageError> {
        let _ = self
            .try_replace_unready_epoch(stream_id, expected_epoch, extent_id, start_offset)
            .await?;
        Ok(())
    }

    /// Atomically replace a never-activated (`primary_ready = 0`) epoch with a
    /// fresh successor epoch on surviving alive nodes without issuing Phase 1
    /// `SealExtentNodePrepare` against potentially uninitialized replicas.
    ///
    /// Returns `Ok(None)` if the target extent already flipped to
    /// `primary_ready = 1` concurrently (so `seal_and_advance_epoch` can fall
    /// through to normal Phase 1 sealing) or if the stream no longer exists.
    pub(super) async fn try_replace_unready_epoch(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
    ) -> Result<Option<(Epoch, Offset, String)>, StorageError> {
        let Some(stream_row) = self.store.get_stream(stream_id).await? else {
            return Ok(None);
        };
        let rf = stream_row.replication_factor as usize;
        let quorum = rf / 2 + 1;
        let nodes = self.allocator.pick_nodes(rf, quorum).await?;
        let new_replicas: Vec<(String, u8)> = nodes
            .iter()
            .enumerate()
            .map(|(i, n)| (n.addr.clone(), i as u8))
            .collect();

        let old_replicas = self
            .store
            .get_replicas(stream_id, expected_epoch)
            .await
            .unwrap_or_default();

        match self
            .store
            .bump_epoch_if_unready(
                stream_id,
                expected_epoch,
                extent_id,
                start_offset,
                &new_replicas,
            )
            .await?
        {
            EpochSealResult::ExtentAlreadyReady => Ok(None),
            EpochSealResult::EpochAlreadyAdvanced { current_epoch, .. } => {
                let (effective_epoch, primary_addr) = self
                    .ensure_epoch_primary_ready(stream_id, current_epoch)
                    .await?;
                Ok(Some((effective_epoch, Offset(0), primary_addr)))
            }
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id,
                effective_end_offset,
            } => {
                // CARBON-013: Fence surviving replicas of the replaced unready epoch
                // immediately via Phase 2 `SealExtentNodeCommit` instead of leaving
                // `commit_pending = 1` until SM restart.
                self.spawn_seal_phase2_commits(
                    &old_replicas,
                    stream_id,
                    effective_sealed_extent_id,
                    expected_epoch,
                    start_offset,
                    effective_end_offset,
                );
                let new_primary_addr = new_replicas[0].0.clone();
                let config = StreamConfig {
                    stream_id,
                    replication_factor: new_replicas.len() as u8,
                    epoch: new_epoch,
                    storage_class: stream_row.storage_class,
                    timestamp_type: stream_row.timestamp_type,
                    policy: ExtentPolicy {
                        cache: stream_row.cache_extents,
                        min_capacity: stream_row.min_extent_capacity,
                        max_capacity: stream_row.max_extent_capacity,
                        scale_factor: stream_row.extent_growth_factor,
                        enable_extent_pool: stream_row.enable_extent_pool,
                    },
                };
                if let Err(e) = self
                    .register_epoch_replicas(
                        config,
                        new_extent_id,
                        effective_end_offset,
                        &new_replicas,
                    )
                    .await
                {
                    match self.classify_register_failure(stream_id, new_epoch).await? {
                        RegisterRecovery::EpochAdvanced(latest) => {
                            let (confirmed_epoch, primary_addr) =
                                self.ensure_epoch_primary_ready(stream_id, latest).await?;
                            return Ok(Some((confirmed_epoch, Offset(0), primary_addr)));
                        }
                        RegisterRecovery::AlreadyReady => {
                            return Ok(Some((
                                new_epoch,
                                Offset(effective_end_offset),
                                new_primary_addr,
                            )));
                        }
                        RegisterRecovery::StillUnready => return Err(e),
                    }
                }
                if !self
                    .store
                    .mark_extent_primary_ready_if_current(stream_id, new_extent_id, new_epoch)
                    .await?
                {
                    let latest = self.store.get_stream_epoch(stream_id).await?;
                    if latest.0 > new_epoch.0 {
                        let (confirmed_epoch, primary_addr) =
                            self.ensure_epoch_primary_ready(stream_id, latest).await?;
                        return Ok(Some((confirmed_epoch, Offset(0), primary_addr)));
                    }
                }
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
    use common::types::{StorageClass, TimestampType};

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
