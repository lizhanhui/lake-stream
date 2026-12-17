use std::time::Duration;

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ErrorCode, ExtentId, StreamId};
use futures_util::future;
use log::{info, warn};
use rpc::frame::{Frame, VariableHeader};

use super::{
    PRIMARY_SEAL_PROBE_TIMEOUT, SealPrepareReply, SealResolution, StreamManagerStore,
    resolve_secondary_seal_quorum, seal_extent_node_pooled,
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
        let replicas = self.store.get_replicas(stream_id, epoch).await?;
        self.resolve_committed_offset_with_replicas(
            stream_id,
            extent_id,
            start_offset,
            epoch,
            &replicas,
        )
        .await
    }

    pub async fn resolve_committed_offset_with_replicas(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
        start_offset: u64,
        epoch: Epoch,
        replicas: &[crate::metadata::StreamReplicaRow],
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
        let mut secondary_replicas: Vec<(String, u8)> = Vec::new();
        for replica in replicas {
            if replica.role == 0 {
                primary_addr = Some(replica.node_addr.clone());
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
                })
            };

        let mut failed_addrs: Vec<String> = Vec::new();
        let mut journal_primary_fallback: Option<SealPrepareReply> = None;
        let probe_failure = if let Some(ref addr) = primary_addr {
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
                    failed_addrs.push(addr.clone());
                    PrimaryProbeFailure::ConnectOrRpcError
                }
                Err(_) => {
                    warn!(
                        "Primary {addr} seal timed out ({primary_probe_timeout:?}) for stream {}, falling back to secondary quorum",
                        stream_id
                    );
                    failed_addrs.push(addr.clone());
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
        // power loss — not a transient RPC timeout or live partition).
        let mut all_secondaries_unknown_stream = !secondary_replicas.is_empty();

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
                    if !matches!(e, StorageError::UnknownStream { .. }) {
                        all_secondaries_unknown_stream = false;
                    }
                    warn!("Failed to seal Secondary ExtentNode {addr} (role={role}): {e}");
                    failed_addrs.push(addr.clone());
                }
            }
        }

        let (sealed_eid, sealed_start, committed, sealed_min_ts, sealed_max_ts) =
            match resolve_secondary_seal_quorum(rf, &secondary_resps) {
                Ok(res) => res,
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
                            }
                        }
                    }
                    return Err(quorum_err);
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
        let primary_lost_state = match probe_failure {
            PrimaryProbeFailure::ConnectOrRpcError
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

        info!(
            "seal_extent: resolved committed offset via secondary quorum for extent {} stream {}: \
             committed={committed} (primary_lost_state={primary_lost_state})",
            sealed_eid, stream_id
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
        })
    }
}
