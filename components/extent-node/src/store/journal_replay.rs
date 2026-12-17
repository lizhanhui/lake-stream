//! Startup replay of `StorageClass::JournalS3` records from `components/journal`
//! and post-`Connect` epoch-fenced reconciliation against `StreamManager`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use common::types::{Epoch, ExtentId, ExtentState, Offset, ROLE_PRIMARY, StorageClass, StreamId};
use journal::{JournalRecord, ReplayedBatch};
use log::{error, info, warn};
use smallvec::SmallVec;

use super::{ExtentNodeStore, ReplicaInfo};
use crate::producer_state::ProducerStateTable;
use crate::s3_flusher::FlushRequest;
use crate::stream::Stream;

/// Summary of one `JournalS3` stream reconstructed on startup from the local ring-buffer.
#[derive(Debug, Clone)]
pub(crate) struct RecoveredJournalStream {
    pub(crate) stream_id: StreamId,
    pub(crate) epoch: Epoch,
    pub(crate) extent_ids: Vec<ExtentId>,
    /// Extents from older epochs (`< epoch`) that also appeared in the replayed
    /// journal tail and therefore remain pinned in `ExtentPinTracker` until reconciled.
    pub(crate) older_epoch_extent_ids: Vec<ExtentId>,
}

impl ExtentNodeStore {
    /// Reconstruct unflushed `JournalS3` Primary streams & extents from validated
    /// journal batches during `ExtentNode::start` (before serving RPCs or sending `Connect`).
    ///
    /// All recovered streams are fenced (`epoch_sealed = true`, `ExtentState::Immutable`,
    /// `recovered_from_journal = true`) so they never accept new appends at the old epoch
    /// and cleanly participate in StreamManager Phase 1 `SealExtentNodePrepare` or
    /// post-`Connect` `DescribeStream` reconciliation.
    pub(crate) fn apply_replayed_journal_batches(
        &self,
        batches: &[ReplayedBatch],
    ) -> Vec<RecoveredJournalStream> {
        if batches.is_empty() {
            return Vec::new();
        }

        let mut recovered_extents: BTreeMap<(u32, u32), BTreeSet<u32>> = BTreeMap::new();
        let mut latest_epoch_by_stream: BTreeMap<u32, u32> = BTreeMap::new();
        let mut corrupt_streams: BTreeSet<u32> = BTreeSet::new();

        for batch in batches {
            for record in &batch.records {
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
                            stream.apply_policy_with_state(
                                state,
                                (policy.cache > 0).then_some(policy.cache as usize),
                                StorageClass::JournalS3,
                                *timestamp_type,
                                policy.enable_extent_pool,
                                policy.min_capacity,
                                policy.max_capacity,
                                policy.scale_factor,
                            );
                            let ri = Arc::new(ReplicaInfo {
                                stream_id: *stream_id,
                                extent_id: *extent_id,
                                epoch: *epoch,
                                role: ROLE_PRIMARY,
                                replication_factor: *replication_factor,
                                replica_addrs: Vec::new(),
                            });
                            let cap = (*extent_capacity).max(policy.min_capacity);
                            let _ = stream.try_register_extent_with_role_with_state(
                                state,
                                *extent_id,
                                Offset(*start_offset),
                                *epoch,
                                cap,
                                ri,
                                false,
                                Some(SmallVec::new()),
                                0,
                                0,
                            );
                        });
                        recovered_extents
                            .entry((stream_id.0, epoch.0))
                            .or_default()
                            .insert(extent_id.0);
                        latest_epoch_by_stream
                            .entry(stream_id.0)
                            .and_modify(|e| *e = (*e).max(epoch.0))
                            .or_insert(epoch.0);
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
                                        sequences,
                                        *start_offset,
                                        raw_entries,
                                        *entry_count,
                                        ts_type,
                                        0,
                                        crate::producer_state::unix_now_ms(),
                                        self.producer_id_expiration_ms,
                                    );
                                }
                            }
                        });
                        recovered_extents
                            .entry((stream_id.0, epoch.0))
                            .or_default()
                            .insert(extent_id.0);
                        latest_epoch_by_stream
                            .entry(stream_id.0)
                            .and_modify(|e| *e = (*e).max(epoch.0))
                            .or_insert(epoch.0);
                    }
                    JournalRecord::SealExtent {
                        stream_id,
                        epoch,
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
                        recovered_extents
                            .entry((stream_id.0, epoch.0))
                            .or_default()
                            .insert(extent_id.0);
                        latest_epoch_by_stream
                            .entry(stream_id.0)
                            .and_modify(|e| *e = (*e).max(epoch.0))
                            .or_insert(epoch.0);
                    }
                }
            }
        }

        // Fence every recovered stream/epoch and seal all recovered extents as Immutable
        // so live appends are rejected until SM seals & allocates Epoch(E + 1).
        // Streams that suffered a replay reconstruction error fail closed (removed from
        // `self.streams` and NOT marked `recovered_from_journal`).
        let mut summary = Vec::new();
        for (sid_u32, latest_ep) in latest_epoch_by_stream {
            let sid = StreamId(sid_u32);
            let epoch = Epoch(latest_ep);
            let latest_set: BTreeSet<u32> = recovered_extents
                .get(&(sid_u32, latest_ep))
                .cloned()
                .unwrap_or_default();
            let eids: Vec<ExtentId> = latest_set.iter().copied().map(ExtentId).collect();
            let mut older_set: BTreeSet<u32> = BTreeSet::new();
            for ((s, ep), set) in &recovered_extents {
                if *s == sid_u32 && *ep < latest_ep {
                    for &eid in set {
                        if !latest_set.contains(&eid) {
                            older_set.insert(eid);
                        }
                    }
                }
            }
            let older_epoch_extent_ids: Vec<ExtentId> =
                older_set.into_iter().map(ExtentId).collect();

            if corrupt_streams.contains(&sid_u32) {
                error!(
                    "journal replay: stream {} failed reconstruction at epoch {} — dropping partial state to fail closed",
                    sid, epoch
                );
                let _ = self.streams.pin().remove(&sid);
                self.mark_epoch_sealed(sid, epoch);
                continue;
            }

            if let Some(stream) = self.streams.pin().get(&sid).cloned() {
                stream.set_recovered_from_journal(true);
                stream.mark_epoch_sealed(epoch);
                self.mark_epoch_sealed(sid, epoch);
                stream.with_standalone_state(|state| {
                    for &eid in &eids {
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
                });
            }

            info!(
                "journal replay restored stream {} at fenced epoch {} ({} latest extent(s), {} older-epoch extent(s))",
                sid,
                epoch,
                eids.len(),
                older_epoch_extent_ids.len(),
            );
            summary.push(RecoveredJournalStream {
                stream_id: sid,
                epoch,
                extent_ids: eids,
                older_epoch_extent_ids,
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

    /// Background reconciliation spawned after `Connect`: queries `StreamManager`
    /// for each journal-recovered stream so extents from epochs SM has *already*
    /// sealed/flushed during downtime are clamped, uploaded to S3 if still
    /// `Immutable`, or unpinned immediately if already `Flushed` or deleted.
    pub(crate) async fn reconcile_recovered_journal_streams(
        store: Arc<Self>,
        sm_addrs: Vec<String>,
        recovered: Vec<RecoveredJournalStream>,
    ) {
        if sm_addrs.is_empty() || recovered.is_empty() {
            return;
        }
        // Brief pause to let initial Connect complete and SM observe our new incarnation.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let mut sm_client = None;
        for attempt in 0..10u32 {
            for addr in &sm_addrs {
                if let Ok(c) = client::StreamClient::connect(addr).await {
                    sm_client = Some(c);
                    break;
                }
            }
            if sm_client.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250 * (attempt as u64 + 1))).await;
        }
        let Some(sm) = sm_client else {
            warn!("journal post-connect reconciliation: unable to connect to StreamManager");
            return;
        };

        for item in recovered {
            match sm.describe_stream(item.stream_id, 10_000).await {
                Err(common::errors::StorageError::UnknownStream { .. }) => {
                    info!(
                        "journal reconcile: stream {} no longer exists in SM — dropping and unpinning",
                        item.stream_id
                    );
                    store.unpin_journal_stream(item.stream_id);
                }
                Ok(sm_extents) => {
                    let max_sm_epoch = sm_extents.iter().map(|e| e.epoch.0).max().unwrap_or(0);
                    let sm_by_eid: BTreeMap<u32, &common::types::ExtentInfo> =
                        sm_extents.iter().map(|e| (e.extent_id, e)).collect();

                    // Always unpin older-epoch extents that are already Flushed, empty,
                    // or superseded in SM so pins from behind a lagging superblock tail
                    // can never leak permanently.
                    for eid in item.older_epoch_extent_ids {
                        match sm_by_eid.get(&eid.0) {
                            Some(sm_ext)
                                if sm_ext.state == ExtentState::Immutable
                                    && sm_ext.start_offset < sm_ext.end_offset =>
                            {
                                // Still Immutable in SM: only keep pinned if we have it
                                // in RAM to upload, otherwise unpin immediately.
                                let has_local =
                                    store.streams.pin().get(&item.stream_id).is_some_and(|s| {
                                        s.with_extent(eid, |_| true).unwrap_or(false)
                                    });
                                if !has_local {
                                    store.unpin_journal_extent(item.stream_id, eid);
                                }
                            }
                            _ => {
                                store.unpin_journal_extent(item.stream_id, eid);
                            }
                        }
                    }

                    if max_sm_epoch <= item.epoch.0 {
                        // SM has not yet advanced past our recovered epoch: unpin any
                        // earlier extents that SM ALREADY marked Flushed before the crash,
                        // while keeping unflushed extents intact for Phase 1 SealPrepare.
                        for eid in item.extent_ids {
                            if let Some(sm_ext) = sm_by_eid.get(&eid.0)
                                && sm_ext.state == ExtentState::Flushed
                            {
                                let stream_opt =
                                    { store.streams.pin().get(&item.stream_id).cloned() };
                                if let Some(stream) = stream_opt {
                                    let _ = store
                                        .submit_stream_op_inline(
                                            &stream,
                                            |state| {
                                                stream.mark_extent_flushed_with_state(
                                                    state,
                                                    eid,
                                                    Some(item.epoch),
                                                )
                                            },
                                            |reply| super::StreamOps::MarkExtentFlushed {
                                                extent_id: eid,
                                                expected_epoch: Some(item.epoch),
                                                reply,
                                            },
                                        )
                                        .await;
                                }
                                store.unpin_journal_extent(item.stream_id, eid);
                            }
                        }
                        continue;
                    }

                    for eid in item.extent_ids {
                        match sm_by_eid.get(&eid.0) {
                            Some(sm_ext) if sm_ext.state == ExtentState::Flushed => {
                                let stream_opt =
                                    { store.streams.pin().get(&item.stream_id).cloned() };
                                if let Some(stream) = stream_opt {
                                    let _ = store
                                        .submit_stream_op_inline(
                                            &stream,
                                            |state| {
                                                stream.mark_extent_flushed_with_state(
                                                    state,
                                                    eid,
                                                    Some(item.epoch),
                                                )
                                            },
                                            |reply| super::StreamOps::MarkExtentFlushed {
                                                extent_id: eid,
                                                expected_epoch: Some(item.epoch),
                                                reply,
                                            },
                                        )
                                        .await;
                                }
                                store.unpin_journal_extent(item.stream_id, eid);
                            }
                            Some(sm_ext)
                                if sm_ext.state == ExtentState::Immutable
                                    && sm_ext.start_offset < sm_ext.end_offset =>
                            {
                                // Clamp any un-committed tail above SM's quorum seal point
                                // and upload to S3 (with check_exists_before_put = true).
                                let should_enqueue = store
                                    .streams
                                    .pin()
                                    .get(&item.stream_id)
                                    .map(|stream| {
                                        stream.with_extent(eid, |ext| {
                                            if ext.committed_offset() != sm_ext.end_offset {
                                                ext.correct_seal_offset(sm_ext.end_offset);
                                            }
                                            ext.mark_flush_authorized();
                                        });
                                        stream.start_flush(eid)
                                    })
                                    .unwrap_or(false);
                                if should_enqueue
                                    && let Some(ref tx) = store.flush_tx
                                    && tx
                                        .try_send(FlushRequest {
                                            stream_id: item.stream_id,
                                            extent_id: eid,
                                            start_offset: sm_ext.start_offset,
                                            end_offset: sm_ext.end_offset,
                                            epoch: item.epoch,
                                            check_exists_before_put: true,
                                        })
                                        .is_err()
                                    && let Some(s) = store.streams.pin().get(&item.stream_id)
                                {
                                    s.finish_flush(eid);
                                }
                            }
                            _ => {
                                // Extent was empty or beyond SM's sealed epoch boundary: safe to unpin.
                                store.unpin_journal_extent(item.stream_id, eid);
                            }
                        }
                    }
                }
                Err(e) => {
                    warn!(
                        "journal reconcile: DescribeStream({}) failed: {e}",
                        item.stream_id
                    );
                }
            }
        }
    }
}
