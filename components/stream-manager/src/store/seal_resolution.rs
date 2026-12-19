use std::time::Duration;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ErrorCode, ExtentId, StorageClass, StreamId};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{
    PRIMARY_SEAL_PROBE_TIMEOUT, SealPrepareReply, SealProbeError, SealResolution,
    SealResolutionSource, StreamManagerStore, resolve_secondary_seal_quorum,
    seal_extent_node_pooled,
};

impl StreamManagerStore {
    /// Seal an extent for a stream and allocate a new replica set.
    ///
    /// Receives SealStreamManagerRequest(stream_id, epoch) from the client.
    /// SM forwards seal to the Primary of that epoch and allocates a new extent.
    #[fastrace::trace(name = "sm.seal_stream_manager")]
    pub(super) async fn handle_seal_stream_manager(&self, frame: Frame) -> Frame {
        let (request_id, stream_id, epoch) = match &frame.variable_header {
            VariableHeader::SealStreamManagerRequest {
                request_id,
                stream_id,
                epoch,
            } => (*request_id, *stream_id, *epoch),
            _ => {
                return Frame::seal_stream_manager_resp_error(
                    frame.request_id(),
                    frame.stream_id(),
                    ErrorCode::InvalidRequest,
                    "invalid SealStreamManagerRequest frame",
                );
            }
        };

        self.handle_epoch_seal(request_id, stream_id, epoch).await
    }

    /// Resolve the authoritative committed `(sealed_extent_id, sealed_start_offset, end_offset)`
    /// and any autonomous predecessor extents for a client-initiated or failover seal.
    ///
    /// **Phase 1** — Single bounded Primary probe (`PRIMARY_SEAL_PROBE_TIMEOUT = 100ms`
    /// for replicated streams `rf >= 2`, or standard RPC timeout for `rf == 1`).
    /// Because every replica is eagerly registered via `RegisterExtent`, an in-place
    /// restarted Primary returns `SealExtentNodeRespError(UnknownStream)` instead of
    /// fabricating `Ok(start_offset)`, cleanly triggering Secondary fallback.
    ///
    /// **Fallback** — If the Primary is unreachable, timed out, or returned an error,
    /// seal **Secondaries only** (never re-probing the failed Primary — ISSUE3-004)
    /// and require a strict intersecting seal quorum of
    /// `fallback_seal_quorum(rf) = rf - (rf / 2 + 1) + 1`.
    ///
    /// Reconciled extents are returned in [`SealResolution::reconciled_extents`] so the
    /// caller persists them atomically inside `bump_epoch_and_seal_allocate` (ISSUE3-002).
    pub async fn resolve_committed_offset(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: u64,
        epoch: Epoch,
    ) -> Result<SealResolution, StorageError> {
        let storage_class = self
            .store
            .get_stream(stream_id)
            .await?
            .map_or(StorageClass::S3, |s| s.storage_class);
        let replicas = self.store.get_replicas(stream_id, epoch).await?;
        self.resolve_committed_offset_with_replicas(
            stream_id,
            extent_id,
            start_offset,
            epoch,
            storage_class,
            &replicas,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_committed_offset_with_replicas(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: u64,
        epoch: Epoch,
        storage_class: StorageClass,
        replicas: &[crate::metadata::StreamReplicaRow],
        allow_data_loss: bool,
    ) -> Result<SealResolution, StorageError> {
        if replicas.is_empty() {
            return Err(InternalSnafu {
                message: format!(
                    "no replicas found for stream {} extent {}",
                    stream_id, extent_id
                ),
            }
            .build());
        }

        let rf = replicas.len();

        // Partition replicas into primary and secondaries.
        let mut primary_addr: Option<String> = None;
        let mut assigned_owner = 0;
        let mut secondary_replicas: Vec<(String, u8)> = Vec::new();
        for replica in replicas {
            if replica.role == 0 {
                primary_addr = Some(replica.node_addr.clone());
                assigned_owner = replica.node_incarnation;
            } else {
                secondary_replicas.push((replica.node_addr.clone(), replica.role));
            }
        }

        // Phase 1: Single bounded Primary probe (100ms for RF>=2; standard timeout for RF=1).
        let primary_probe_timeout = if rf >= 2 {
            PRIMARY_SEAL_PROBE_TIMEOUT
        } else {
            Duration::from_millis(common::config::DEFAULT_SM_REQUEST_TIMEOUT_MS)
        };

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum PrimaryProbeFailure {
            Missing,
            UnknownStream,
            ConnectOrRpcError,
            TimedOut,
            RecoveredFromJournal,
        }

        let build_primary_resolution =
            |reply: SealPrepareReply| -> Result<SealResolution, StorageError> {
                let mut merged: std::collections::BTreeMap<u32, (u64, u64, u64, u64)> =
                    std::collections::BTreeMap::new();
                for p in &reply.predecessors {
                    if p.extent_id.0 <= reply.extent_id.0 {
                        merged.insert(
                            p.extent_id.0,
                            (
                                p.start_offset,
                                p.end_offset,
                                p.first_timestamp_ms,
                                p.max_timestamp_ms,
                            ),
                        );
                    }
                }
                if reply.extent_id.0 > extent_id.0 || !reply.predecessors.is_empty() {
                    merged.insert(
                        reply.extent_id.0,
                        (
                            reply.start_offset,
                            reply.end_offset,
                            reply.first_timestamp_ms,
                            reply.max_timestamp_ms,
                        ),
                    );
                }
                let reconciled_extents = merged
                    .into_iter()
                    .map(|(eid, (so, eo, min_ts, max_ts))| {
                        (
                            ExtentId(eid),
                            so,
                            eo,
                            common::types::ExtentState::Immutable,
                            min_ts,
                            max_ts,
                        )
                    })
                    .collect();
                // IDP-002: Distinguish corrupt blob (fail seal) vs truncated-to-empty / empty live
                // table (Replace(None) -> clears stale MySQL checkpoint to NULL).
                let producer_state = match reply.producer_state.as_deref() {
                    Some(blob) if !blob.is_empty() => {
                        let truncated =
                            common::producer_state::truncate_producer_state_blob(blob, reply.end_offset)
                                .map_err(|e| {
                                    InternalSnafu {
                                        message: format!(
                                            "corrupt producer_state from Primary seal for stream {stream_id}: {e}"
                                        ),
                                    }
                                    .build()
                                })?;
                        common::producer_state::ProducerStateUpdate::Replace(truncated)
                    }
                    _ => common::producer_state::ProducerStateUpdate::Replace(None),
                };
                Ok(SealResolution {
                    sealed_extent_id: reply.extent_id,
                    sealed_start_offset: reply.start_offset,
                    end_offset: reply.end_offset,
                    first_timestamp_ms: reply.first_timestamp_ms,
                    max_timestamp_ms: reply.max_timestamp_ms,
                    primary_lost_state: false,
                    reconciled_extents,
                    failed_addrs: Vec::new(),
                    producer_state,
                    data_loss: false,
                    resolution_source: SealResolutionSource::NormalQuorum,
                    lost_unflushed_extents: 0,
                })
            };

        let mut unreachable_addrs: Vec<String> = Vec::new();
        let mut unknown_stream_addrs: Vec<String> = Vec::new();
        let mut replayed_owner = 0;
        let mut journal_primary_fallback: Option<SealPrepareReply> = None;
        let mut probe_failure = if let Some(ref addr) = primary_addr {
            match tokio::time::timeout(
                primary_probe_timeout,
                seal_extent_node_pooled(
                    &self.en_pool,
                    addr,
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                ),
            )
            .await
            {
                Ok(Ok(reply)) if !reply.recovered_from_journal || rf == 1 => {
                    info!(
                        "Primary {addr} reports committed extent={} offset={} for stream {} (fast path, recovered_from_journal={})",
                        reply.extent_id, reply.end_offset, stream_id, reply.recovered_from_journal
                    );
                    return build_primary_resolution(reply);
                }
                Ok(Ok(reply)) => {
                    // Restarted RF>=2 Primary reconstructed this epoch from its local
                    // JournalS3 disk ring-buffer: check surviving Secondaries first so
                    // any un-replicated local tail is clamped on single-Primary restart,
                    // while retaining `reply` as full-cluster-reboot fallback (RPO = 0).
                    info!(
                        "Primary {addr} reports journal-recovered extent={} offset={} for RF={} stream {}; checking Secondary quorum first",
                        reply.extent_id, reply.end_offset, rf, stream_id
                    );
                    journal_primary_fallback = Some(reply);
                    PrimaryProbeFailure::RecoveredFromJournal
                }
                Ok(Err(e)) => {
                    warn!(
                        "Primary {addr} seal failed for stream {}, falling back to secondary quorum: {e}",
                        stream_id
                    );
                    if let SealProbeError::Missing {
                        previous_journal_owner,
                    } = e
                    {
                        replayed_owner = previous_journal_owner;
                        unknown_stream_addrs.push(addr.clone());
                        PrimaryProbeFailure::UnknownStream
                    } else {
                        unreachable_addrs.push(addr.clone());
                        PrimaryProbeFailure::ConnectOrRpcError
                    }
                }
                Err(_) => {
                    warn!(
                        "Primary {addr} seal timed out ({primary_probe_timeout:?}) for stream {}, falling back to secondary quorum",
                        stream_id
                    );
                    unreachable_addrs.push(addr.clone());
                    PrimaryProbeFailure::TimedOut
                }
            }
        } else {
            warn!(
                "No primary replica found for stream {} extent {}",
                stream_id, extent_id
            );
            PrimaryProbeFailure::Missing
        };

        // Fallback: Primary unreachable, timed out, or restarted without state —
        // seal Secondaries ONLY (never re-probe the failed Primary upfront — ISSUE3-004).
        let mut seal_futures = Vec::with_capacity(secondary_replicas.len());
        for (addr, role) in &secondary_replicas {
            let pool = self.en_pool.clone();
            let addr = addr.clone();
            let role = *role;
            seal_futures.push(async move {
                let result = seal_extent_node_pooled(
                    &pool,
                    &addr,
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                )
                .await;
                (addr, role, result)
            });
        }
        let seal_results = future::join_all(seal_futures).await;

        let mut secondary_resps: Vec<(ExtentId, u64, u64, u64, u64)> = Vec::new();
        let mut secondary_ps_candidates: Vec<(u64, Option<Bytes>)> = Vec::new();
        let mut merged_preds: std::collections::BTreeMap<u32, (u64, u64, u64, u64)> =
            std::collections::BTreeMap::new();
        // Track whether every Secondary affirmatively reported `UnknownStream`
        // (proving volatile RAM was lost across all Secondaries, i.e. full-cluster
        // power loss — not a transient RPC timeout or live partition). Vacuously
        // true for RF=1 (no secondaries).
        let mut all_secondaries_unknown_stream = true;

        for (addr, role, result) in &seal_results {
            match result {
                Ok(reply) => {
                    all_secondaries_unknown_stream = false;
                    info!(
                        "Secondary {addr} reports extent={} offset={} for stream {:?}",
                        reply.extent_id, reply.end_offset, stream_id
                    );
                    secondary_resps.push((
                        reply.extent_id,
                        reply.start_offset,
                        reply.end_offset,
                        reply.first_timestamp_ms,
                        reply.max_timestamp_ms,
                    ));
                    secondary_ps_candidates.push((
                        reply.end_offset,
                        reply.producer_state.clone().filter(|b| !b.is_empty()),
                    ));
                    for p in &reply.predecessors {
                        merged_preds
                            .entry(p.extent_id.0)
                            .and_modify(|(so, eo, min_ts, max_ts)| {
                                if *so == 0 && p.start_offset > 0 {
                                    *so = p.start_offset;
                                }
                                if p.end_offset > *eo {
                                    *eo = p.end_offset;
                                    *min_ts = p.first_timestamp_ms;
                                    *max_ts = p.max_timestamp_ms;
                                }
                            })
                            .or_insert((
                                p.start_offset,
                                p.end_offset,
                                p.first_timestamp_ms,
                                p.max_timestamp_ms,
                            ));
                    }
                }
                Err(e) => {
                    if matches!(e, SealProbeError::Missing { .. }) {
                        unknown_stream_addrs.push(addr.clone());
                    } else {
                        all_secondaries_unknown_stream = false;
                        unreachable_addrs.push(addr.clone());
                    }
                    warn!("Failed to seal Secondary ExtentNode {addr} (role={role}): {e}");
                }
            }
        }

        let (
            sealed_eid,
            sealed_start,
            committed,
            sealed_min_ts,
            sealed_max_ts,
            resolution_source,
            data_loss,
        ) = match resolve_secondary_seal_quorum(rf, &secondary_resps) {
            Ok((eid, so, eo, min_ts, max_ts)) => (
                eid,
                so,
                eo,
                min_ts,
                max_ts,
                SealResolutionSource::NormalQuorum,
                false,
            ),
            Err(quorum_err) => {
                if all_secondaries_unknown_stream
                    && let Some(reply) = journal_primary_fallback.take()
                {
                    info!(
                        "All Secondaries reported UnknownStream for RF={} stream {} epoch {} (full-cluster reboot); \
                         recovering authoritatively from Primary journal (extent={}, offset={})",
                        rf, stream_id, epoch, reply.extent_id, reply.end_offset
                    );
                    return build_primary_resolution(reply);
                }
                // ISSUE4-002: When Secondary quorum is unavailable (e.g. RF=2 with
                // Secondary dead) and Phase 1 only hit the 100ms probe timeout, retry
                // the Primary once with the full RPC timeout.
                if probe_failure == PrimaryProbeFailure::TimedOut
                    && let Some(ref addr) = primary_addr
                {
                    warn!(
                        "Secondary quorum unavailable for stream {} epoch {} after 100ms Primary probe timeout; \
                         retrying Primary {addr} with full RPC timeout",
                        stream_id, epoch
                    );
                    match seal_extent_node_pooled(
                        &self.en_pool,
                        addr,
                        stream_id,
                        epoch,
                        extent_id,
                        start_offset,
                    )
                    .await
                    {
                        Ok(reply) => {
                            if reply.recovered_from_journal
                                && rf >= 2
                                && !all_secondaries_unknown_stream
                            {
                                warn!(
                                    "Full-timeout Primary retry for RF={rf} stream {stream_id} epoch {epoch} \
                                     returned recovered_from_journal=true while Secondaries did not all confirm \
                                     UnknownStream; refusing un-replicated journal tail"
                                );
                            } else {
                                info!(
                                    "Full-timeout Primary retry succeeded for stream {} epoch {}: extent={} offset={} (recovered_from_journal={})",
                                    stream_id,
                                    epoch,
                                    reply.extent_id,
                                    reply.end_offset,
                                    reply.recovered_from_journal
                                );
                                return build_primary_resolution(reply);
                            }
                        }
                        Err(e) => {
                            warn!(
                                "Full-timeout Primary retry to {addr} failed for stream {} epoch {}: {e}",
                                stream_id, epoch
                            );
                            if let SealProbeError::Missing {
                                previous_journal_owner,
                            } = e
                            {
                                replayed_owner = previous_journal_owner;
                                unreachable_addrs.retain(|a| a != addr);
                                unknown_stream_addrs.push(addr.clone());
                                probe_failure = PrimaryProbeFailure::UnknownStream;
                            }
                        }
                    }
                }

                let all_replicas_unknown_stream = probe_failure
                    == PrimaryProbeFailure::UnknownStream
                    && all_secondaries_unknown_stream;

                // An unflushed JournalS3 append cannot be ACKed without a
                // pinned record on the assigned primary. Only a clean replay
                // of that very process's journal can attest to absence. Never
                // extrapolate from an unresponsive replica or a fresh disk.
                if storage_class.uses_journal()
                    && all_replicas_unknown_stream
                    && assigned_owner != 0
                    && replayed_owner == assigned_owner
                    && let Some(row) = self.store.get_advance_transition(stream_id, epoch).await?
                    && row.is_ready()
                    && row.new_extent_id == Some(extent_id)
                    && row.prev_end_offset == Some(start_offset)
                    && let Some(active) = self.store.get_mutable_extent(stream_id).await?
                    && active.epoch == epoch
                    && active.extent_id == extent_id
                    && active.start_offset == start_offset
                    && active.end_offset == start_offset
                {
                    info!(
                        "Sealing unwritten JournalS3 successor for stream {stream_id} epoch {epoch} at {start_offset} after verified primary replay"
                    );
                    return Ok(SealResolution {
                        sealed_extent_id: extent_id,
                        sealed_start_offset: start_offset,
                        end_offset: start_offset,
                        first_timestamp_ms: 0,
                        max_timestamp_ms: 0,
                        primary_lost_state: false,
                        reconciled_extents: Vec::new(),
                        failed_addrs: Vec::new(),
                        producer_state: common::producer_state::ProducerStateUpdate::Preserve,
                        data_loss: false,
                        resolution_source: SealResolutionSource::NormalQuorum,
                        lost_unflushed_extents: 0,
                    });
                }

                // Automatic recovery for Memory/S3 when every replica affirmatively
                // returned UnknownStream (confirmed full volatile RAM wipe; never
                // triggered by network partitions or unreachable nodes).
                if !allow_data_loss && !storage_class.uses_journal() && all_replicas_unknown_stream
                {
                    let res = self
                        .resolve_durable_metadata_floor(
                            stream_id,
                            epoch,
                            extent_id,
                            start_offset,
                            SealResolutionSource::AutoAllUnknownStream,
                            Vec::new(),
                        )
                        .await?;
                    warn!(
                        "Auto-recovering {} stream {} epoch {} after all {} replica(s) reported UnknownStream: \
                         truncating to durable floor extent={} end_offset={} (lost_unflushed_extents={})",
                        storage_class.as_str(),
                        stream_id,
                        epoch,
                        rf,
                        res.sealed_extent_id,
                        res.end_offset,
                        res.lost_unflushed_extents,
                    );
                    return Ok(res);
                }

                // Operator-authorized force-repair (`RepairStream` with `accept_data_loss`):
                // prefer best-effort max surviving Secondary if any replied Ok, otherwise
                // truncate cleanly to the durable metadata floor.
                if allow_data_loss {
                    if let Some(&(eid, so, eo, min_ts, max_ts)) = secondary_resps
                        .iter()
                        .max_by_key(|&&(eid, _, end_offset, _, _)| (eid.0, end_offset))
                    {
                        warn!(
                            "Force-repairing {} stream {} epoch {} (RF={}) from {} surviving Secondary replica(s) below quorum: \
                             sealing at extent={} end_offset={} (potential data loss)",
                            storage_class.as_str(),
                            stream_id,
                            epoch,
                            rf,
                            secondary_resps.len(),
                            eid,
                            eo,
                        );
                        (
                            eid,
                            so,
                            eo,
                            min_ts,
                            max_ts,
                            SealResolutionSource::ManualSurvivor,
                            true,
                        )
                    } else {
                        let res = self
                            .resolve_durable_metadata_floor(
                                stream_id,
                                epoch,
                                extent_id,
                                start_offset,
                                SealResolutionSource::ManualMetadataFloor,
                                unreachable_addrs,
                            )
                            .await?;
                        warn!(
                            "Force-repairing {} stream {} epoch {} (RF={}) with 0 surviving replicas: \
                             truncating to durable metadata floor extent={} end_offset={} (lost_unflushed_extents={})",
                            storage_class.as_str(),
                            stream_id,
                            epoch,
                            rf,
                            res.sealed_extent_id,
                            res.end_offset,
                            res.lost_unflushed_extents,
                        );
                        return Ok(res);
                    }
                } else {
                    return Err(quorum_err);
                }
            }
        };

        // Keep only predecessor extents at or before the quorum-resolved tail extent,
        // and include the tail extent itself with the exact quorum-resolved offsets.
        merged_preds.retain(|eid, _| *eid < sealed_eid.0);
        if sealed_eid.0 > extent_id.0 || !merged_preds.is_empty() {
            merged_preds.insert(
                sealed_eid.0,
                (sealed_start, committed, sealed_min_ts, sealed_max_ts),
            );
        }
        let reconciled_extents = merged_preds
            .into_iter()
            .map(|(eid, (so, eo, min_ts, max_ts))| {
                (
                    ExtentId(eid),
                    so,
                    eo,
                    common::types::ExtentState::Immutable,
                    min_ts,
                    max_ts,
                )
            })
            .collect();

        // Distinguish a slow live Primary (100ms probe timeout while still Alive at
        // the same process incarnation) from a Primary that died or restarted in-place.
        // For below-quorum `ManualSurvivor` force-repairs, always treat Primary state as
        // lost so `S3`/`JournalS3` immediately triggers DR S3 flush on the surviving Secondary
        // even if a frozen/blackholed Primary's heartbeat has not yet expired in metadata.
        let primary_lost_state = if resolution_source == SealResolutionSource::ManualSurvivor {
            true
        } else {
            match probe_failure {
                PrimaryProbeFailure::ConnectOrRpcError
                | PrimaryProbeFailure::UnknownStream
                | PrimaryProbeFailure::Missing
                | PrimaryProbeFailure::RecoveredFromJournal => true,
                PrimaryProbeFailure::TimedOut => {
                    match self
                        .store
                        .get_replicas_with_liveness(stream_id, epoch)
                        .await
                    {
                        Ok(latest_replicas) => {
                            !latest_replicas.iter().any(|r| r.role == 0 && r.is_alive)
                        }
                        Err(_) => true,
                    }
                }
            }
        };

        // IDP-002: Pick the highest-offset quorum Secondary's snapshot; fail closed on corrupt
        // blob and explicitly emit Replace(None) when empty or truncated to empty.
        let best_sec_ps = secondary_ps_candidates
            .into_iter()
            .filter(|(eo, _)| *eo >= committed)
            .max_by_key(|(eo, ps)| (*eo, ps.is_some()))
            .and_then(|(_, ps)| ps);
        let producer_state = match best_sec_ps.as_deref() {
            Some(blob) if !blob.is_empty() => {
                let truncated = common::producer_state::truncate_producer_state_blob(
                    blob, committed,
                )
                .map_err(|e| {
                    InternalSnafu {
                        message: format!(
                            "corrupt producer_state from Secondary seal for stream {stream_id}: {e}"
                        ),
                    }
                    .build()
                })?;
                common::producer_state::ProducerStateUpdate::Replace(truncated)
            }
            _ => common::producer_state::ProducerStateUpdate::Replace(None),
        };

        let mut failed_addrs = unreachable_addrs;
        if resolution_source == SealResolutionSource::NormalQuorum {
            failed_addrs.extend(unknown_stream_addrs);
        }

        info!(
            "seal_extent: resolved committed offset via {:?} for extent {} stream {}: \
             committed={committed} (primary_lost_state={primary_lost_state}, data_loss={data_loss})",
            resolution_source, sealed_eid, stream_id
        );
        Ok(SealResolution {
            sealed_extent_id: sealed_eid,
            sealed_start_offset: sealed_start,
            end_offset: committed,
            first_timestamp_ms: sealed_min_ts,
            max_timestamp_ms: sealed_max_ts,
            primary_lost_state,
            reconciled_extents,
            failed_addrs,
            producer_state,
            data_loss,
            resolution_source,
            lost_unflushed_extents: 0,
        })
    }

    async fn resolve_durable_metadata_floor(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        fallback_extent_id: ExtentId,
        fallback_start_offset: u64,
        source: SealResolutionSource,
        failed_addrs: Vec<String>,
    ) -> Result<SealResolution, StorageError> {
        let floor = self.store.get_epoch_durable_floor(stream_id, epoch).await?;
        let (
            sealed_extent_id,
            sealed_start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            lost_unflushed_extents,
            producer_state_blob,
        ) = match floor {
            Some(f) => (
                f.sealed_extent_id,
                f.sealed_start_offset,
                f.end_offset,
                f.first_timestamp_ms,
                f.max_timestamp_ms,
                f.lost_unflushed_extents,
                f.producer_state,
            ),
            None => (
                fallback_extent_id,
                fallback_start_offset,
                fallback_start_offset,
                0,
                0,
                0,
                None,
            ),
        };

        let producer_state = match producer_state_blob.as_deref() {
            Some(blob) if !blob.is_empty() => {
                match common::producer_state::truncate_producer_state_blob(blob, end_offset) {
                    Ok(truncated) => {
                        common::producer_state::ProducerStateUpdate::Replace(truncated)
                    }
                    Err(e) => {
                        warn!(
                            "resolve_durable_metadata_floor: dropping corrupt producer_state for stream {stream_id} epoch {epoch}: {e}"
                        );
                        common::producer_state::ProducerStateUpdate::Replace(None)
                    }
                }
            }
            _ => common::producer_state::ProducerStateUpdate::Preserve,
        };

        // Report potential data loss iff at least one unflushed (Mutable or Immutable)
        // extent existed in `expected_epoch`. For a Mutable extent, SM metadata cannot
        // prove 0 acknowledged records existed in lost RAM, so `lost_unflushed_extents > 0`
        // conservatively flags `data_loss = true`.
        let data_loss = lost_unflushed_extents > 0;

        Ok(SealResolution {
            sealed_extent_id,
            sealed_start_offset,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            primary_lost_state: false,
            reconciled_extents: Vec::new(),
            failed_addrs,
            producer_state,
            data_loss,
            resolution_source: source,
            lost_unflushed_extents,
        })
    }
}
