//! Startup replay of `StorageClass::JournalS3` records from `components/journal`
//! and post-`Connect` epoch-fenced reconciliation against `StreamManager`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::errors::StorageError;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentPolicy, ExtentState, Offset, ROLE_PRIMARY, StorageClass,
    StreamId,
};
use journal::{JournalRecord, ReplayedBatch};
use log::{error, info, warn};
use smallvec::SmallVec;

use super::{ExtentNodeStore, ReplicaInfo};
use crate::producer_state::{ProducerStateTable, unix_now_ms};
use crate::s3_flusher::FlushRequest;
use crate::stream::{ProducerBatchCommit, RegisterExtentSpec, Stream};

const RECONCILE_DESCRIBE_WINDOW: u32 = 10_000;

/// Summary of one `JournalS3` stream reconstructed on startup from the local ring-buffer.
#[derive(Debug, Clone)]
pub(crate) struct RecoveredJournalStream {
    pub(crate) stream_id: StreamId,
    pub(crate) epoch: Epoch,
    pub(crate) extent_ids: Vec<ExtentId>,
    /// Extents from older epochs (`< epoch`) alongside their original epoch so
    /// post-`Connect` reconciliation can enqueue S3 flushes if still `Immutable`
    /// in StreamManager or unpin once confirmed `Flushed`/absent.
    pub(crate) older_epoch_extents: Vec<(Epoch, ExtentId)>,
}

enum SmExtentResolution {
    Found(ExtentInfo),
    ConfirmedAbsent,
    TransientUnknown,
}

async fn resolve_sm_extent(
    sm: &StreamClient,
    stream_id: StreamId,
    eid: ExtentId,
    sm_by_eid: &BTreeMap<u32, &ExtentInfo>,
    window_truncated: bool,
) -> SmExtentResolution {
    if let Some(info) = sm_by_eid.get(&eid.0) {
        return SmExtentResolution::Found((*info).clone());
    }
    if !window_truncated {
        return SmExtentResolution::ConfirmedAbsent;
    }
    // Metadata list hit the 10,000-extent window cap: resolve this exact extent ID
    // directly so an unflushed extent outside the window is never prematurely unpinned.
    match sm.describe_extent(stream_id, eid).await {
        Ok(info) => SmExtentResolution::Found(info),
        Err(StorageError::UnknownStream { .. }) => SmExtentResolution::ConfirmedAbsent,
        Err(e) => {
            warn!(
                "journal reconcile: targeted DescribeExtent({}, {}) failed (keeping pin): {e}",
                stream_id, eid
            );
            SmExtentResolution::TransientUnknown
        }
    }
}

impl ExtentNodeStore {
    /// Reconstruct unflushed `JournalS3` Primary streams & extents from validated
    /// journal batches during `ExtentNode::start` (before serving RPCs or sending `Connect`).
    ///
    /// All recovered streams are fenced (`epoch_sealed = true`, `ExtentState::Immutable`,
    /// `recovered_journal_epoch = epoch`) so they never accept new appends at the old epoch
    /// and cleanly participate in StreamManager Phase 1 `SealExtentNodePrepare` or
    /// post-`Connect` `DescribeStream` reconciliation.
    pub(crate) fn apply_replayed_journal_batches(
        &self,
        batches: &[ReplayedBatch],
    ) -> Vec<RecoveredJournalStream> {
        if batches.is_empty() {
            return Vec::new();
        }

        // A copied initializer can appear after a newer extent in physical
        // order. Restore each logical extent once, in epoch/extent order,
        // retaining the original order of records *within* the extent.
        let mut records: BTreeMap<(u32, u32, u32), Vec<&JournalRecord>> = BTreeMap::new();
        for rec in batches.iter().flat_map(|b| &b.records) {
            let (sid, eid) = rec.stream_extent();
            let epoch = match rec {
                JournalRecord::InitExtent { epoch, .. }
                | JournalRecord::AppendEntries { epoch, .. }
                | JournalRecord::SealExtent { epoch, .. } => *epoch,
            };
            records
                .entry((sid.0, epoch.0, eid.0))
                .or_default()
                .push(rec);
        }
        let mut recovered_extents: BTreeMap<(u32, u32), BTreeSet<u32>> = BTreeMap::new();
        let mut latest_epoch_by_stream: BTreeMap<u32, u32> = BTreeMap::new();
        let mut corrupt_streams: BTreeSet<u32> = BTreeSet::new();

        for (&(sid, ep, eid), group) in &records {
            latest_epoch_by_stream
                .entry(sid)
                .and_modify(|v| *v = (*v).max(ep))
                .or_insert(ep);
            let first = group[0];
            if !matches!(first, JournalRecord::InitExtent { .. }) {
                // Tail is a batch boundary shared by unrelated streams. A
                // *retired* extent can have trailing records in this window
                // after its pin was released. Live data pins always include
                // the initializer. Never skip an orphan in a fresh journal.
                if batches[0].batch_lsn > 0
                    && !group
                        .iter()
                        .any(|r| matches!(r, JournalRecord::InitExtent { .. }))
                {
                    // Keep the physical pin for SM reconciliation. No RAM
                    // writer and no seal evidence are synthesized for it.
                    recovered_extents.entry((sid, ep)).or_default().insert(eid);
                    continue;
                }
                corrupt_streams.insert(sid);
                continue;
            }
            // Copies form an identical prefix. Any later init would
            // otherwise reset producer state and discard acknowledged data.
            let copies = group.iter().take_while(|r| **r == first).count();
            let changes = &group[copies..];
            if changes
                .iter()
                .any(|r| matches!(r, JournalRecord::InitExtent { .. }))
            {
                corrupt_streams.insert(sid);
                continue;
            }
            recovered_extents.entry((sid, ep)).or_default().insert(eid);
            let empty = !changes
                .iter()
                .any(|r| matches!(r, JournalRecord::AppendEntries { .. }));
            for record in std::iter::once(first).chain(changes.iter().copied()) {
                match record {
                    JournalRecord::InitExtent {
                        stream_id,
                        epoch,
                        extent_id,
                        start_offset,
                        extent_capacity,
                        replication_factor,
                        timestamp_type,
                        policy,
                    } => {
                        let stream = self.get_or_create_stream_for_replay(*stream_id);
                        stream.with_standalone_state(|state| {
                            let effective_policy = ExtentPolicy {
                                enable_extent_pool: !empty && policy.enable_extent_pool,
                                ..*policy
                            };
                            stream.apply_policy_with_state(
                                state,
                                StorageClass::JournalS3,
                                *timestamp_type,
                                &effective_policy,
                            );
                            let ri = Arc::new(ReplicaInfo {
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch: *epoch,
                                role: ROLE_PRIMARY,
                                replication_factor: *replication_factor,
                                replica_addrs: Vec::new(),
                            });
                            // Recovered writers are fenced. An init-only marker needs
                            // no payload arena or standby pool at its nominal capacity.
                            let cap = if empty {
                                crate::extent::ENTRY_HEADER_SIZE as u32
                            } else {
                                (*extent_capacity).max(policy.min_capacity)
                            };
                            if let Err(e) = stream.try_register_extent_with_role_with_state(
                                state,
                                RegisterExtentSpec {
                                    id: *extent_id,
                                    start_offset: Offset(*start_offset),
                                    epoch: *epoch,
                                    extent_capacity: cap,
                                    replica: ri,
                                    clear_init_forward: false,
                                    downstream_txs: Some(SmallVec::new()),
                                    timestamp_floor_ms: 0,
                                    trim_offset: 0,
                                },
                            ) {
                                error!(
                                    "journal replay: InitExtent registration stream={} epoch={} extent={} failed (failing closed): {e}",
                                    stream_id, epoch, extent_id
                                );
                                corrupt_streams.insert(stream_id.0);
                            }
                        });
                    }
                    JournalRecord::AppendEntries {
                        stream_id,
                        epoch,
                        extent_id,
                        start_offset,
                        start_byte_pos,
                        entry_count,
                        offset_span,
                        sequences,
                        raw_entries,
                        ..
                    } => {
                        let stream = self.get_or_create_stream_for_replay(*stream_id);
                        stream.with_standalone_state(|state| {
                            if let Some(writer) = state.find_writer_mut(*extent_id) {
                                if let Err(e) = writer.replicate_raw_batch(
                                    Offset(*start_offset),
                                    *start_byte_pos,
                                    *entry_count,
                                    *offset_span,
                                    raw_entries,
                                ) {
                                    error!(
                                        "journal replay: replicate_raw_batch stream={} extent={} start_offset={} failed (failing closed): {e}",
                                        stream_id, extent_id, start_offset
                                    );
                                    corrupt_streams.insert(stream_id.0);
                                } else if !sequences.is_empty()
                                    && sequences.iter().any(|s| s.is_enabled())
                                {
                                    let ts_type = stream.view().timestamp_type;
                                    stream.record_producer_batch_committed_with_state(
                                        state,
                                        ProducerBatchCommit {
                                            sequences,
                                            base_offset: *start_offset,
                                            raw_payload: raw_entries,
                                            entry_count: *entry_count,
                                            ts_type,
                                            log_append_ts: 0,
                                            now_ms: unix_now_ms(),
                                            expiration_ms: self.producer_id_expiration_ms,
                                        },
                                    );
                                }
                            } else {
                                error!(
                                    "journal replay: AppendEntries stream={} epoch={} extent={} has no initialized writer (failing closed)",
                                    stream_id, epoch, extent_id
                                );
                                corrupt_streams.insert(stream_id.0);
                            }
                        });
                    }
                    JournalRecord::SealExtent {
                        stream_id,
                        extent_id,
                        end_offset,
                        producer_state,
                        ..
                    } => {
                        let stream = self.get_or_create_stream_for_replay(*stream_id);
                        stream.with_standalone_state(|state| {
                            if let Some(ps_bytes) = producer_state
                                && let Ok(table) = ProducerStateTable::decode_snapshot(ps_bytes)
                            {
                                stream.set_producer_state_table_with_state(state, table);
                            }
                            let _ = stream.seal_with_state(
                                state,
                                *extent_id,
                                Some(*end_offset),
                                self.producer_id_expiration_ms,
                            );
                        });
                    }
                }
            }
        }

        // Fence every recovered stream/epoch and seal all recovered extents as Immutable
        // so live appends are rejected until SM seals & allocates Epoch(E + 1).
        // Streams that suffered a replay reconstruction error fail closed (removed from
        // `self.streams`, NOT marked recovered, and recorded in `corrupt_journal_streams`
        // so their on-disk journal pins are preserved rather than unpinned by reclaim).
        let mut summary = Vec::new();
        for (sid_u32, latest_ep) in latest_epoch_by_stream {
            let sid = StreamId(sid_u32);
            let epoch = Epoch(latest_ep);
            let latest_set: BTreeSet<u32> = recovered_extents
                .get(&(sid_u32, latest_ep))
                .cloned()
                .unwrap_or_default();
            let eids: Vec<ExtentId> = latest_set.iter().copied().map(ExtentId).collect();
            let mut older_by_eid: BTreeMap<u32, u32> = BTreeMap::new();
            for ((_, ep), set) in recovered_extents.range((sid_u32, 0)..(sid_u32, latest_ep)) {
                for &eid in set {
                    if !latest_set.contains(&eid) {
                        older_by_eid.insert(eid, *ep);
                    }
                }
            }
            let older_epoch_extents: Vec<(Epoch, ExtentId)> = older_by_eid
                .into_iter()
                .map(|(eid, ep)| (Epoch(ep), ExtentId(eid)))
                .collect();

            if corrupt_streams.contains(&sid_u32) {
                error!(
                    "journal replay: stream {} failed reconstruction at epoch {} — dropping partial state and preserving journal pins to fail closed",
                    sid, epoch
                );
                self.mark_corrupt_journal_stream(sid);
                let _ = self.streams.pin().remove(&sid);
                self.mark_epoch_sealed(sid, epoch);
                continue;
            }

            if let Some(stream) = self.streams.pin().get(&sid).cloned() {
                stream.set_recovered_journal_epoch(epoch);
                stream.mark_epoch_sealed(epoch);
                self.mark_epoch_sealed(sid, epoch);
                stream.with_standalone_state(|state| {
                    for &eid in &eids {
                        if stream.with_extent(eid, |_| ()).is_none() {
                            continue;
                        }
                        let _ = stream.seal_with_state(
                            state,
                            eid,
                            None,
                            self.producer_id_expiration_ms,
                        );
                        stream.with_extent(eid, |ext| {
                            if !ext.is_flushed() {
                                ext.mark_seal_flush_pending();
                            }
                        });
                    }
                    for &(_, eid) in &older_epoch_extents {
                        let _ = stream.seal_with_state(
                            state,
                            eid,
                            None,
                            self.producer_id_expiration_ms,
                        );
                    }
                });
            }

            info!(
                "journal replay restored stream {} at fenced epoch {} ({} latest extent(s), {} older-epoch extent(s))",
                sid,
                epoch,
                eids.len(),
                older_epoch_extents.len(),
            );
            summary.push(RecoveredJournalStream {
                stream_id: sid,
                epoch,
                extent_ids: eids,
                older_epoch_extents,
            });
        }

        summary
    }

    fn get_or_create_stream_for_replay(&self, stream_id: StreamId) -> Arc<Stream> {
        let guard = self.streams.pin();
        if let Some(existing) = guard.get(&stream_id) {
            return Arc::clone(existing);
        }
        drop(guard);
        let _control = self.control_lock.lock();
        let guard = self.streams.pin();
        if let Some(existing) = guard.get(&stream_id) {
            return Arc::clone(existing);
        }
        let s = Arc::new(Stream::with_budget(
            stream_id,
            Arc::clone(&self.arena_budget),
        ));
        s.set_latency_stats(Arc::clone(&self.metrics.latency));
        if let Some(weak) = self.self_ref.get() {
            s.set_recovery_store(weak.clone());
        }
        guard.insert(stream_id, Arc::clone(&s));
        s
    }

    /// Returns `true` if this extent's metadata reconciliation succeeded (no retry
    /// needed), or `false` if a transient lookup/enqueue failure requires retrying.
    async fn reconcile_one_recovered_extent(
        &self,
        stream_id: StreamId,
        recovered_epoch: Epoch,
        eid: ExtentId,
        resolution: SmExtentResolution,
        allow_unpin_absent: bool,
    ) -> bool {
        match resolution {
            SmExtentResolution::Found(sm_ext) if sm_ext.state == ExtentState::Flushed => {
                let stream_opt = { self.streams.pin().get(&stream_id).cloned() };
                if let Some(stream) = stream_opt {
                    let _ = self
                        .submit_stream_op_inline(
                            &stream,
                            |state| {
                                stream.mark_extent_flushed_with_state(
                                    state,
                                    eid,
                                    Some(recovered_epoch),
                                )
                            },
                            |reply| super::StreamOps::MarkExtentFlushed {
                                extent_id: eid,
                                expected_epoch: Some(recovered_epoch),
                                reply,
                            },
                        )
                        .await;
                }
                self.unpin_journal_extent(stream_id, eid);
                true
            }
            SmExtentResolution::Found(sm_ext)
                if sm_ext.state == ExtentState::Immutable
                    && sm_ext.start_offset < sm_ext.end_offset =>
            {
                // Clamp any un-committed tail above SM's quorum seal point and
                // upload to S3 (with check_exists_before_put = true) using the
                // extent's authoritative epoch so both older-epoch and latest-epoch
                // Immutable extents converge to Flushed and release their pins.
                let (has_local, should_enqueue) = self
                    .streams
                    .pin()
                    .get(&stream_id)
                    .map(|stream| {
                        let present = stream
                            .with_extent(eid, |ext| {
                                if ext.committed_offset() != sm_ext.end_offset {
                                    ext.correct_seal_offset(sm_ext.end_offset);
                                }
                                ext.mark_flush_authorized();
                            })
                            .is_some();
                        (present, present && stream.start_flush(eid))
                    })
                    .unwrap_or((false, false));
                if should_enqueue {
                    if let Some(ref tx) = self.flush_tx {
                        if tx
                            .try_send(FlushRequest {
                                stream_id,
                                extent_id: eid,
                                start_offset: sm_ext.start_offset,
                                end_offset: sm_ext.end_offset,
                                epoch: sm_ext.epoch,
                                check_exists_before_put: true,
                            })
                            .is_err()
                        {
                            if let Some(s) = self.streams.pin().get(&stream_id) {
                                s.finish_flush(eid);
                            }
                            return false;
                        }
                    } else {
                        if let Some(s) = self.streams.pin().get(&stream_id) {
                            s.finish_flush(eid);
                        }
                        return false;
                    }
                } else if !has_local {
                    // A suffix without an initializer proves neither an empty
                    // extent nor a successful upload. Wait for SM confirmation.
                    return false;
                }
                true
            }
            SmExtentResolution::Found(sm_ext)
                if sm_ext.state != ExtentState::Mutable
                    && sm_ext.start_offset >= sm_ext.end_offset =>
            {
                // The marker can be retired and its metadata-only writer evicted.
                self.confirm_extent_flushed(stream_id, eid).await;
                true
            }
            SmExtentResolution::ConfirmedAbsent if allow_unpin_absent => {
                // Confirmed absent/superseded in SM (not a truncated window).
                self.unpin_journal_extent(stream_id, eid);
                true
            }
            SmExtentResolution::TransientUnknown => {
                // Metadata lookup failed transiently — keep pin and retry on next wave.
                false
            }
            SmExtentResolution::Found(_) | SmExtentResolution::ConfirmedAbsent => {
                // Still Mutable in SM or waiting on Phase 1 SealPrepare — keep pin.
                false
            }
        }
    }

    /// Background reconciliation spawned after `Connect`: persistently queries
    /// `StreamManager` across reconnects with bounded backoff until every
    /// recovered extent is queued for upload or unpinned, or the node shuts down.
    /// Phase 1 alone does not guarantee delivery of a commit to a restarted node.
    pub(crate) async fn reconcile_recovered_journal_streams(
        store: Arc<Self>,
        sm_addrs: Vec<String>,
        recovered: Vec<RecoveredJournalStream>,
        mut shutdown_rx: tokio::sync::broadcast::Receiver<()>,
    ) {
        if sm_addrs.is_empty() || recovered.is_empty() {
            return;
        }
        // Brief pause to let initial Connect complete and SM observe our new incarnation.
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            _ = shutdown_rx.recv() => return,
        }

        let mut pending = recovered;
        let mut sm_client: Option<StreamClient> = None;
        let mut sm_addr_idx = 0usize;
        let mut backoff = Duration::from_millis(250);
        const MAX_BACKOFF: Duration = Duration::from_secs(5);

        while !pending.is_empty() {
            if sm_client.is_none() {
                let n = sm_addrs.len();
                for offset in 0..n {
                    let idx = (sm_addr_idx + offset) % n;
                    if let Ok(c) = StreamClient::connect(
                        &sm_addrs[idx],
                        DEFAULT_CONNECT_TIMEOUT,
                        DEFAULT_REQUEST_TIMEOUT,
                    )
                    .await
                    {
                        sm_client = Some(c);
                        sm_addr_idx = idx;
                        break;
                    }
                }
                if sm_client.is_none() {
                    warn!(
                        "journal post-connect reconciliation: unable to connect to StreamManager ({} stream(s) still pending); retrying in {backoff:?}",
                        pending.len()
                    );
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        _ = shutdown_rx.recv() => return,
                    }
                    backoff = (backoff * 2).min(MAX_BACKOFF);
                    continue;
                }
            }

            let sm = sm_client.as_ref().unwrap();
            let mut next_pending = Vec::new();
            let mut drop_conn = false;

            for item in std::mem::take(&mut pending) {
                match sm
                    .describe_stream(
                        item.stream_id,
                        RECONCILE_DESCRIBE_WINDOW,
                        sm.request_timeout(),
                    )
                    .await
                {
                    Err(StorageError::UnknownStream { .. }) => {
                        info!(
                            "journal reconcile: stream {} no longer exists in SM — dropping and unpinning",
                            item.stream_id
                        );
                        store.unpin_journal_stream(item.stream_id);
                    }
                    Ok(sm_extents) => {
                        let window_truncated =
                            sm_extents.len() >= RECONCILE_DESCRIBE_WINDOW as usize;
                        let max_sm_epoch = sm_extents.iter().map(|e| e.epoch.0).max().unwrap_or(0);
                        let sm_by_eid: BTreeMap<u32, &ExtentInfo> =
                            sm_extents.iter().map(|e| (e.extent_id, e)).collect();

                        let mut remaining_older = Vec::new();
                        for (older_epoch, eid) in item.older_epoch_extents {
                            let res = resolve_sm_extent(
                                sm,
                                item.stream_id,
                                eid,
                                &sm_by_eid,
                                window_truncated,
                            )
                            .await;
                            let resolved = store
                                .reconcile_one_recovered_extent(
                                    item.stream_id,
                                    older_epoch,
                                    eid,
                                    res,
                                    true,
                                )
                                .await;
                            if !resolved {
                                remaining_older.push((older_epoch, eid));
                            }
                        }

                        let mut remaining_latest = Vec::new();
                        if max_sm_epoch <= item.epoch.0 {
                            for eid in item.extent_ids {
                                let res = resolve_sm_extent(
                                    sm,
                                    item.stream_id,
                                    eid,
                                    &sm_by_eid,
                                    window_truncated,
                                )
                                .await;
                                match res {
                                    SmExtentResolution::Found(ref info)
                                        if info.state == ExtentState::Flushed =>
                                    {
                                        let _ = store
                                            .reconcile_one_recovered_extent(
                                                item.stream_id,
                                                item.epoch,
                                                eid,
                                                res,
                                                false,
                                            )
                                            .await;
                                    }
                                    // DescribeStream can race the seal transaction. Phase 2
                                    // skips restarted replicas, so keep polling until the
                                    // successor epoch is visible or this extent is Flushed.
                                    _ => remaining_latest.push(eid),
                                }
                            }
                        } else {
                            for eid in item.extent_ids {
                                let res = resolve_sm_extent(
                                    sm,
                                    item.stream_id,
                                    eid,
                                    &sm_by_eid,
                                    window_truncated,
                                )
                                .await;
                                let resolved = store
                                    .reconcile_one_recovered_extent(
                                        item.stream_id,
                                        item.epoch,
                                        eid,
                                        res,
                                        true,
                                    )
                                    .await;
                                if !resolved {
                                    remaining_latest.push(eid);
                                }
                            }
                        }

                        if !remaining_older.is_empty() || !remaining_latest.is_empty() {
                            next_pending.push(RecoveredJournalStream {
                                stream_id: item.stream_id,
                                epoch: item.epoch,
                                extent_ids: remaining_latest,
                                older_epoch_extents: remaining_older,
                            });
                        }
                    }
                    Err(e) => {
                        warn!(
                            "journal reconcile: DescribeStream({}) failed (will retry): {e}",
                            item.stream_id
                        );
                        drop_conn = true;
                        next_pending.push(item);
                    }
                }
            }

            if drop_conn {
                sm_client = None;
                sm_addr_idx = (sm_addr_idx + 1) % sm_addrs.len();
            }

            if next_pending.is_empty() {
                break;
            }
            pending = next_pending;
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = shutdown_rx.recv() => return,
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }
}
