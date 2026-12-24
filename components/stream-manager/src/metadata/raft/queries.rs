use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use common::errors::{InternalSnafu, StorageError};
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentState, NodeDetail, NodeMetrics, NodeState, Offset,
    ReplicaDetail, StreamId,
};
use rocksdb::{DB, Direction, IteratorMode, Snapshot};

use super::schema::{
    CF_EXTENTS, CF_HOT_EXTENTS, CF_NODE_METRICS, CF_NODES, CF_REPLICAS, CF_SM_METADATA,
    CF_STREAM_NAMES, CF_STREAMS, CF_TRANSITION_EVENTS, CF_TRANSITIONS, CF_TRANSITIONS_NON_TERMINAL,
    ExtentRecord, HotExtentRecord, KEY_SM_INVENTORY, NodeMetricsRecord, NodeRecord, ReplicaRecord,
    StreamRecord, TransitionEventRecord, TransitionRecord, cf, decode_inventory,
    decode_stream_id_bytes, decode_transition_non_terminal_key, extent_key, extent_stream_prefix,
    hot_extent_state_prefix, hot_extent_state_stream_prefix, prefix_upper_bound,
    replica_epoch_prefix, replica_stream_prefix, stream_key, transition_event_prefix,
    transition_key, transition_stream_prefix,
};
use crate::metadata::types::{
    ActivationState, AllocationSnapshot, ClusterInventorySnapshot, DrainSafetyStatus,
    EpochTransitionEventRow, EpochTransitionRow, ExtentRow, NodeRow, Phase2State, SealContext,
    SealedOnlyStreamInfo, SeekTimestampDbResult, StaleExtentRow, StreamCleanupTargets,
    StreamReplicaRow, StreamRow, TransitionKind,
};

fn db_err(ctx: &str, e: impl std::fmt::Display) -> StorageError {
    InternalSnafu {
        message: format!("RocksDB {ctx}: {e}"),
    }
    .build()
}

pub fn wall_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Point-in-time read view over a single `rocksdb::Snapshot`.
pub struct SnapReader<'a> {
    db: &'a DB,
    snap: Snapshot<'a>,
    now_ms: u64,
}

impl<'a> SnapReader<'a> {
    pub fn new(db: &'a DB) -> Self {
        let snap = db.snapshot();
        Self {
            db,
            snap,
            now_ms: wall_now_ms(),
        }
    }

    fn get_stream_rec(&self, id: StreamId) -> Result<Option<StreamRecord>, StorageError> {
        let raw = self
            .snap
            .get_cf(cf(self.db, CF_STREAMS), stream_key(id))
            .map_err(|e| db_err("get_stream", e))?;
        raw.map(|b| StreamRecord::decode(&b)).transpose()
    }

    fn require_stream_rec(&self, id: StreamId) -> Result<StreamRecord, StorageError> {
        self.get_stream_rec(id)?.ok_or_else(|| {
            InternalSnafu {
                message: format!("stream {id} not found"),
            }
            .build()
        })
    }

    pub(super) fn schedule_intent(
        &self,
    ) -> Result<Option<crate::metadata::schedule::Intent>, StorageError> {
        let bytes = self
            .snap
            .get_cf(cf(self.db, CF_SM_METADATA), super::SCHEDULE_KEY)
            .map_err(crate::metadata::schedule::invalid)?;
        bytes
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(crate::metadata::schedule::invalid)
    }

    pub fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        Ok(self.get_stream_rec(id)?.map(|r| r.to_stream_row()))
    }

    pub fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        let Some(id_bytes) = self
            .snap
            .get_cf(cf(self.db, CF_STREAM_NAMES), name.as_bytes())
            .map_err(|e| db_err("get_stream_by_name", e))?
        else {
            return Ok(None);
        };
        let Some(sid) = decode_stream_id_bytes(&id_bytes) else {
            return Ok(None);
        };
        self.get_stream(sid)
    }

    pub fn get_stream_epoch(&self, stream_id: StreamId) -> Result<Epoch, StorageError> {
        Ok(self.require_stream_rec(stream_id)?.epoch)
    }

    pub fn get_stream_replication_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        Ok(self.require_stream_rec(stream_id)?.replication_factor)
    }

    pub fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        Ok(self.require_stream_rec(stream_id)?.cache_extents)
    }

    pub fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        let s = self.require_stream_rec(stream_id)?;
        Ok((s.min_extent_capacity, s.max_extent_capacity))
    }

    pub fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        Ok(self.require_stream_rec(stream_id)?.extent_growth_factor)
    }

    fn list_all_nodes(&self) -> Result<Vec<NodeRecord>, StorageError> {
        let mut out = Vec::new();
        for item in self
            .snap
            .iterator_cf(cf(self.db, CF_NODES), IteratorMode::Start)
        {
            let (_, v) = item.map_err(|e| db_err("scan nodes", e))?;
            out.push(NodeRecord::decode(&v)?);
        }
        Ok(out)
    }

    /// Map `addr -> live NodeRecord` (Alive or Draining).
    fn live_nodes_by_addr(&self) -> Result<HashMap<String, NodeRecord>, StorageError> {
        let mut map = HashMap::new();
        for n in self.list_all_nodes()? {
            if matches!(n.state, NodeState::Alive | NodeState::Draining) {
                map.insert(n.addr.clone(), n);
            }
        }
        Ok(map)
    }

    pub fn get_alive_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        Ok(self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.state == NodeState::Alive)
            .map(|n| n.to_node_row())
            .collect())
    }

    pub fn get_draining_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        Ok(self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.state == NodeState::Draining)
            .map(|n| n.to_node_row())
            .collect())
    }

    pub fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        let now = self.now_ms;
        let mut out = Vec::new();
        for n in self.list_all_nodes()? {
            if matches!(n.state, NodeState::Alive | NodeState::Draining) {
                let threshold_ms = ((n.heartbeat_interval_ms.max(0) as u64) * 3) / 2;
                if now.saturating_sub(n.last_heartbeat_ms) > threshold_ms {
                    out.push(n.to_node_row());
                }
            }
        }
        Ok(out)
    }

    pub fn resolve_node(&self, target: &str) -> Result<Option<NodeRow>, StorageError> {
        if let Some(bytes) = self
            .snap
            .get_cf(cf(self.db, CF_NODES), target.as_bytes())
            .map_err(|e| db_err("resolve_node by id", e))?
        {
            return Ok(Some(NodeRecord::decode(&bytes)?.to_node_row()));
        }

        let mut by_addr: Vec<NodeRecord> = self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.addr == target)
            .collect();
        by_addr.sort_by(|a, b| {
            let rank = |st: NodeState| {
                if matches!(st, NodeState::Alive | NodeState::Draining) {
                    0u8
                } else {
                    1u8
                }
            };
            rank(a.state)
                .cmp(&rank(b.state))
                .then_with(|| b.last_heartbeat_ms.cmp(&a.last_heartbeat_ms))
        });

        let live_matches: Vec<NodeRow> = by_addr
            .iter()
            .filter(|n| matches!(n.state, NodeState::Alive | NodeState::Draining))
            .map(|n| NodeRow {
                incarnation_id: 0,
                ..n.to_node_row()
            })
            .collect();
        if live_matches.len() > 1 {
            return Err(InternalSnafu {
                message: format!(
                    "ambiguous node address '{target}' matched {} active registrations; specify node_id",
                    live_matches.len()
                ),
            }
            .build());
        }
        if let Some(first) = live_matches.into_iter().next() {
            return Ok(Some(first));
        }
        Ok(by_addr.into_iter().next().map(|n| n.to_node_row()))
    }

    pub fn is_node_draining(&self, node_id: &str) -> Result<bool, StorageError> {
        let Some(bytes) = self
            .snap
            .get_cf(cf(self.db, CF_NODES), node_id.as_bytes())
            .map_err(|e| db_err("is_node_draining", e))?
        else {
            return Ok(false);
        };
        Ok(NodeRecord::decode(&bytes)?.state == NodeState::Draining)
    }

    pub fn has_any_draining_node(&self) -> Result<bool, StorageError> {
        Ok(self
            .list_all_nodes()?
            .into_iter()
            .any(|n| n.state == NodeState::Draining))
    }

    pub fn is_node_alive_by_addr(&self, addr: &str) -> Result<bool, StorageError> {
        Ok(self
            .list_all_nodes()?
            .into_iter()
            .any(|n| n.addr == addr && n.state == NodeState::Alive))
    }

    pub fn get_all_node_metrics(&self) -> Result<HashMap<String, NodeMetrics>, StorageError> {
        let mut out = HashMap::new();
        for item in self
            .snap
            .iterator_cf(cf(self.db, CF_NODE_METRICS), IteratorMode::Start)
        {
            let (_, v) = item.map_err(|e| db_err("scan node_metrics", e))?;
            let rec = NodeMetricsRecord::decode(&v)?;
            out.insert(rec.node_id, rec.metrics);
        }
        Ok(out)
    }

    fn list_replicas_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaRecord>, StorageError> {
        let prefix = replica_epoch_prefix(stream_id, epoch);
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_REPLICAS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("scan replicas", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(ReplicaRecord::decode(&v)?);
        }
        Ok(out)
    }

    pub fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        Ok(self
            .list_replicas_for_epoch(stream_id, epoch)?
            .into_iter()
            .map(|r| r.to_replica_row())
            .collect())
    }

    pub fn get_replicas_with_node_state(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        let live_by_addr = self.live_nodes_by_addr()?;
        self.replicas_with_node_state_using(stream_id, epoch, &live_by_addr)
    }

    fn replicas_with_node_state_using(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        live_by_addr: &HashMap<String, NodeRecord>,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        let reps = self.list_replicas_for_epoch(stream_id, epoch)?;
        let mut out = Vec::with_capacity(reps.len());
        for r in reps {
            let (node_state, current_inc) = match live_by_addr.get(&r.node_addr) {
                Some(n) => (n.state, n.incarnation_id),
                None => (NodeState::Unspecified, 0),
            };
            let inc_matches = r.node_incarnation == 0 || r.node_incarnation == current_inc;
            let reachable = matches!(node_state, NodeState::Alive | NodeState::Draining);
            out.push((
                ReplicaDetail {
                    node_addr: r.node_addr,
                    role: r.role,
                    is_alive: reachable && inc_matches,
                },
                node_state,
            ));
        }
        Ok(out)
    }

    pub fn get_replicas_with_liveness(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        Ok(self
            .get_replicas_with_node_state(stream_id, epoch)?
            .into_iter()
            .map(|(d, _)| d)
            .collect())
    }

    pub fn get_primary_counts_by_addr(&self) -> Result<HashMap<String, u32>, StorageError> {
        let mut counts: HashMap<String, u32> = HashMap::new();
        for item in self
            .snap
            .iterator_cf(cf(self.db, CF_STREAMS), IteratorMode::Start)
        {
            let (_, v) = item.map_err(|e| db_err("scan streams for primary counts", e))?;
            let s = StreamRecord::decode(&v)?;
            for r in self.list_replicas_for_epoch(s.stream_id, s.epoch)? {
                if r.role == 0 {
                    *counts.entry(r.node_addr).or_insert(0) += 1;
                }
            }
        }
        Ok(counts)
    }

    pub fn is_epoch_ready(&self, stream_id: StreamId, epoch: Epoch) -> Result<bool, StorageError> {
        let Some(bytes) = self
            .snap
            .get_cf(
                cf(self.db, CF_TRANSITIONS),
                transition_key(stream_id, epoch, TransitionKind::Advance),
            )
            .map_err(|e| db_err("is_epoch_ready", e))?
        else {
            return Ok(false);
        };
        Ok(TransitionRecord::decode(&bytes)?.activation == ActivationState::Ready)
    }

    pub fn has_seal_only_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let exists = self
            .snap
            .get_cf(
                cf(self.db, CF_TRANSITIONS),
                transition_key(stream_id, epoch, TransitionKind::SealOnly),
            )
            .map_err(|e| db_err("has_seal_only_transition", e))?
            .is_some();
        Ok(exists)
    }

    pub fn get_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let Some(bytes) = self
            .snap
            .get_cf(
                cf(self.db, CF_TRANSITIONS),
                transition_key(stream_id, epoch, kind),
            )
            .map_err(|e| db_err("get_transition", e))?
        else {
            return Ok(None);
        };
        Ok(Some(TransitionRecord::decode(&bytes)?.to_row(self.now_ms)))
    }

    pub fn get_transition_by_new_extent(
        &self,
        stream_id: StreamId,
        new_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let prefix = transition_stream_prefix(stream_id);
        let mut best: Option<TransitionRecord> = None;
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("scan transitions by new extent", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            let rec = TransitionRecord::decode(&v)?;
            if rec.kind == TransitionKind::Advance
                && rec.new_extent_id == Some(new_extent_id)
                && best.as_ref().is_none_or(|b| rec.epoch.0 > b.epoch.0)
            {
                best = Some(rec);
            }
        }
        Ok(best.map(|r| r.to_row(self.now_ms)))
    }

    pub fn list_non_terminal_transitions(
        &self,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS_NON_TERMINAL),
            IteratorMode::Start,
        ) {
            if out.len() >= limit as usize {
                break;
            }
            let (k, _) = item.map_err(|e| db_err("scan non_terminal transitions", e))?;
            let Some((_, sid, ep, kind)) = decode_transition_non_terminal_key(&k) else {
                continue;
            };
            if let Some(row) = self.get_transition(sid, ep, kind)? {
                out.push(row);
            }
        }
        Ok(out)
    }

    pub fn list_transitions_for_stream(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let prefix = transition_stream_prefix(stream_id);
        let mut all = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("list transitions for stream", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            all.push(TransitionRecord::decode(&v)?);
        }
        all.sort_by(|a, b| {
            b.epoch
                .0
                .cmp(&a.epoch.0)
                .then_with(|| a.kind.as_u8().cmp(&b.kind.as_u8()))
        });
        all.truncate(limit as usize);
        Ok(all.into_iter().map(|r| r.to_row(self.now_ms)).collect())
    }

    pub fn get_transition_events(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
        limit: u32,
    ) -> Result<Vec<EpochTransitionEventRow>, StorageError> {
        let prefix = transition_event_prefix(stream_id, epoch, kind);
        let mut events = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITION_EVENTS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("get_transition_events", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            events.push(TransitionEventRecord::decode(&v)?);
        }
        events.reverse();
        events.truncate(limit as usize);
        Ok(events.into_iter().map(|e| e.to_row(self.now_ms)).collect())
    }

    pub fn list_pending_phase2_up_to_epoch(
        &self,
        stream_id: StreamId,
        max_epoch: Epoch,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        let prefix = transition_stream_prefix(stream_id);
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("list_pending_phase2_up_to_epoch", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            let rec = TransitionRecord::decode(&v)?;
            if rec.epoch.0 <= max_epoch.0 && rec.phase2 == Phase2State::Pending {
                out.push(rec.to_row(self.now_ms));
            }
        }
        out.sort_by(|a, b| {
            a.epoch
                .0
                .cmp(&b.epoch.0)
                .then_with(|| a.kind.as_u8().cmp(&b.kind.as_u8()))
        });
        Ok(out)
    }

    pub fn get_pending_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        let prefix = transition_stream_prefix(stream_id);
        let mut best: Option<TransitionRecord> = None;
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("get_pending_phase2_for_extent", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            let rec = TransitionRecord::decode(&v)?;
            if rec.prev_extent_id == Some(prev_extent_id)
                && rec.phase2 == Phase2State::Pending
                && best.as_ref().is_none_or(|b| rec.epoch.0 > b.epoch.0)
            {
                best = Some(rec);
            }
        }
        Ok(best.map(|r| r.to_row(self.now_ms)))
    }

    pub fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_TRANSITIONS_NON_TERMINAL),
            IteratorMode::Start,
        ) {
            let (k, _) = item.map_err(|e| db_err("get_commit_pending_extents", e))?;
            let Some((_, sid, ep, kind)) = decode_transition_non_terminal_key(&k) else {
                continue;
            };
            let Some(bytes) = self
                .snap
                .get_cf(cf(self.db, CF_TRANSITIONS), transition_key(sid, ep, kind))
                .map_err(|e| db_err("get_commit_pending_extents row", e))?
            else {
                continue;
            };
            let rec = TransitionRecord::decode(&bytes)?;
            if rec.phase2 == Phase2State::Pending
                && let Some(prev_eid) = rec.prev_extent_id
            {
                let sealed_epoch = if rec.kind == TransitionKind::SealOnly {
                    rec.epoch
                } else {
                    Epoch(rec.epoch.0.saturating_sub(1))
                };
                out.push(StaleExtentRow {
                    stream_id: rec.stream_id,
                    extent_id: prev_eid,
                    epoch: sealed_epoch,
                    start_offset: rec.prev_start_offset.unwrap_or(0),
                    end_offset: rec.prev_end_offset.unwrap_or(0),
                });
            }
        }
        out.sort_by_key(|r| (r.stream_id.0, r.extent_id.0));
        Ok(out)
    }

    // ── Hot extent scans (O(active / immutable), never scanning Flushed) ──

    fn scan_hot_extents(&self, state: ExtentState) -> Result<Vec<HotExtentRecord>, StorageError> {
        let prefix = hot_extent_state_prefix(state);
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_HOT_EXTENTS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("scan hot_extents", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(HotExtentRecord::decode(&v)?);
        }
        Ok(out)
    }

    fn scan_hot_extents_for_stream(
        &self,
        state: ExtentState,
        stream_id: StreamId,
    ) -> Result<Vec<HotExtentRecord>, StorageError> {
        let prefix = hot_extent_state_stream_prefix(state, stream_id);
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_HOT_EXTENTS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("scan hot_extents_for_stream", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(HotExtentRecord::decode(&v)?);
        }
        Ok(out)
    }

    pub fn get_streams_with_mutable_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            if !seen.insert(hot.stream_id) {
                continue;
            }
            if let Some(s) = self.get_stream_rec(hot.stream_id)? {
                out.push((s.stream_id, s.epoch, s.replication_factor));
            }
        }
        Ok(out)
    }

    pub fn get_streams_without_mutable_extent(
        &self,
    ) -> Result<Vec<SealedOnlyStreamInfo>, StorageError> {
        let mutable_streams: HashSet<StreamId> = self
            .scan_hot_extents(ExtentState::Mutable)?
            .into_iter()
            .map(|h| h.stream_id)
            .collect();
        let immutable_s3_streams: HashSet<StreamId> = self
            .scan_hot_extents(ExtentState::Immutable)?
            .into_iter()
            .filter(|h| h.storage_class.uses_s3())
            .map(|h| h.stream_id)
            .collect();

        let mut out = Vec::new();
        for item in self
            .snap
            .iterator_cf(cf(self.db, CF_STREAMS), IteratorMode::Start)
        {
            let (_, v) = item.map_err(|e| db_err("scan streams without mutable", e))?;
            let s = StreamRecord::decode(&v)?;
            if s.epoch.0 == 0 || mutable_streams.contains(&s.stream_id) {
                continue;
            }
            let epoch_sealed = self.has_seal_only_transition(s.stream_id, s.epoch)?;
            let has_immutable_s3 =
                s.storage_class.uses_s3() && immutable_s3_streams.contains(&s.stream_id);

            let mut latest_ts = 0u64;
            for ext in self.list_stream_extents(s.stream_id)? {
                let ts = ext
                    .immutable_at_ms
                    .unwrap_or(ext.created_at_ms)
                    .max(ext.flushed_at_ms.unwrap_or(ext.created_at_ms));
                if ts > latest_ts {
                    latest_ts = ts;
                }
            }
            if latest_ts == 0 {
                latest_ts = s.updated_at_ms;
            }
            let age_secs = (self.now_ms.saturating_sub(latest_ts) / 1000) as i64;
            out.push(SealedOnlyStreamInfo {
                stream_id: s.stream_id,
                epoch: s.epoch,
                replication_factor: s.replication_factor,
                epoch_sealed,
                has_immutable_s3,
                last_activity_age_secs: age_secs,
            });
        }
        out.sort_by_key(|info| info.stream_id.0);
        Ok(out)
    }

    pub fn has_unflushed_immutable_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        Ok(self
            .scan_hot_extents_for_stream(ExtentState::Immutable, stream_id)?
            .into_iter()
            .any(|h| h.epoch == epoch))
    }

    pub fn get_active_streams_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let live_by_addr = self.live_nodes_by_addr()?;
        let Some(target_node) = live_by_addr.get(node_addr) else {
            return Ok(Vec::new());
        };
        let mut pairs: BTreeSet<(u32, u32)> = BTreeSet::new();
        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            for r in self.list_replicas_for_epoch(hot.stream_id, hot.epoch)? {
                if r.node_addr == node_addr
                    && (r.node_incarnation == 0 || r.node_incarnation == target_node.incarnation_id)
                {
                    pairs.insert((hot.stream_id.0, hot.epoch.0));
                }
            }
        }
        Ok(pairs
            .into_iter()
            .map(|(sid, ep)| (StreamId(sid), Epoch(ep)))
            .collect())
    }

    pub fn get_active_streams_on_draining_nodes(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        let draining_by_addr: HashMap<String, u64> = self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.state == NodeState::Draining)
            .map(|n| (n.addr, n.incarnation_id))
            .collect();
        if draining_by_addr.is_empty() {
            return Ok(Vec::new());
        }
        let mut pairs: BTreeSet<(u32, u32)> = BTreeSet::new();
        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            for r in self.list_replicas_for_epoch(hot.stream_id, hot.epoch)? {
                if let Some(&inc) = draining_by_addr.get(&r.node_addr)
                    && (r.node_incarnation == 0 || r.node_incarnation == inc)
                {
                    pairs.insert((hot.stream_id.0, hot.epoch.0));
                }
            }
        }
        Ok(pairs
            .into_iter()
            .map(|(sid, ep)| (StreamId(sid), Epoch(ep)))
            .collect())
    }

    pub fn has_draining_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        let draining_addrs: HashSet<String> = self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.state == NodeState::Draining)
            .map(|n| n.addr)
            .collect();
        if draining_addrs.is_empty() {
            return Ok(false);
        }
        Ok(self
            .list_replicas_for_epoch(stream_id, epoch)?
            .into_iter()
            .any(|r| draining_addrs.contains(&r.node_addr)))
    }

    pub fn get_unflushed_sealed_s3_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let live_by_addr = self.live_nodes_by_addr()?;
        let Some(target_node) = live_by_addr.get(node_addr) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for hot in self.scan_hot_extents(ExtentState::Immutable)? {
            if !hot.storage_class.uses_s3() || hot.start_offset >= hot.end_offset {
                continue;
            }
            let hosted = self
                .list_replicas_for_epoch(hot.stream_id, hot.epoch)?
                .into_iter()
                .any(|r| {
                    r.node_addr == node_addr
                        && (r.node_incarnation == 0
                            || r.node_incarnation == target_node.incarnation_id)
                });
            if hosted {
                out.push(StaleExtentRow {
                    stream_id: hot.stream_id,
                    extent_id: hot.extent_id,
                    epoch: hot.epoch,
                    start_offset: hot.start_offset,
                    end_offset: hot.end_offset,
                });
            }
        }
        out.sort_by_key(|r| (r.stream_id.0, r.extent_id.0));
        Ok(out)
    }

    pub fn get_stale_immutable_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        let cutoff_ms = self
            .now_ms
            .saturating_sub(threshold_secs.saturating_mul(1000));
        let mut rows: Vec<(u64, StaleExtentRow)> = Vec::new();
        for hot in self.scan_hot_extents(ExtentState::Immutable)? {
            if !hot.storage_class.uses_s3() || hot.start_offset >= hot.end_offset {
                continue;
            }
            let Some(imm_at) = hot.immutable_at_ms else {
                continue;
            };
            if imm_at < cutoff_ms {
                let Some(s) = self.get_stream_rec(hot.stream_id)? else {
                    continue;
                };
                if s.replication_factor >= 1 {
                    rows.push((
                        imm_at,
                        StaleExtentRow {
                            stream_id: hot.stream_id,
                            extent_id: hot.extent_id,
                            epoch: hot.epoch,
                            start_offset: hot.start_offset,
                            end_offset: hot.end_offset,
                        },
                    ));
                }
            }
        }
        rows.sort_by_key(|(ts, _)| *ts);
        Ok(rows.into_iter().map(|(_, r)| r).collect())
    }

    pub fn get_mutable_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let mut out = Vec::new();
        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            let hosted = self
                .list_replicas_for_epoch(hot.stream_id, hot.epoch)?
                .into_iter()
                .any(|r| r.node_addr == node_addr);
            if hosted && let Some(ext) = self.get_extent_rec(hot.stream_id, hot.extent_id)? {
                out.push(ext.to_extent_row());
            }
        }
        Ok(out)
    }

    // ── Extent queries ──

    fn get_extent_rec(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentRecord>, StorageError> {
        let raw = self
            .snap
            .get_cf(cf(self.db, CF_EXTENTS), extent_key(stream_id, extent_id))
            .map_err(|e| db_err("get_extent_rec", e))?;
        raw.map(|b| ExtentRecord::decode(&b)).transpose()
    }

    fn list_stream_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRecord>, StorageError> {
        let prefix = extent_stream_prefix(stream_id);
        let mut out = Vec::new();
        for item in self.snap.iterator_cf(
            cf(self.db, CF_EXTENTS),
            IteratorMode::From(&prefix, Direction::Forward),
        ) {
            let (k, v) = item.map_err(|e| db_err("list_stream_extents", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(ExtentRecord::decode(&v)?);
        }
        Ok(out)
    }

    pub fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        Ok(self
            .list_stream_extents(stream_id)?
            .into_iter()
            .map(|e| e.to_extent_row())
            .collect())
    }

    pub fn get_mutable_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        let hot = self.scan_hot_extents_for_stream(ExtentState::Mutable, stream_id)?;
        let Some(latest) = hot.into_iter().max_by_key(|h| h.extent_id.0) else {
            return Ok(None);
        };
        Ok(self
            .get_extent_rec(stream_id, latest.extent_id)?
            .map(|e| e.to_extent_row()))
    }

    pub fn get_immutable_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        let mut out = Vec::new();
        for hot in self.scan_hot_extents_for_stream(ExtentState::Immutable, stream_id)? {
            if hot.epoch == epoch
                && let Some(ext) = self.get_extent_rec(stream_id, hot.extent_id)?
            {
                out.push(ext.to_extent_row());
            }
        }
        out.sort_by_key(|e| e.extent_id.0);
        Ok(out)
    }

    pub fn get_latest_immutable_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        Ok(self
            .list_stream_extents(stream_id)?
            .into_iter()
            .rev()
            .find(|e| {
                e.epoch == epoch && matches!(e.state, ExtentState::Immutable | ExtentState::Flushed)
            })
            .map(|e| e.to_extent_row()))
    }

    pub fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        Ok(self
            .list_stream_extents(stream_id)?
            .into_iter()
            .rev()
            .find(|e| e.epoch == epoch)
            .map(|e| e.to_extent_row()))
    }

    pub fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        Ok(self
            .list_stream_extents(stream_id)?
            .into_iter()
            .filter(|e| {
                e.epoch.0 <= epoch.0
                    && matches!(e.state, ExtentState::Immutable | ExtentState::Flushed)
            })
            .map(|e| e.max_timestamp_ms)
            .max()
            .unwrap_or(0))
    }

    pub fn get_stream_epoch_bootstrap(
        &self,
        stream_id: StreamId,
    ) -> Result<crate::metadata::types::EpochBootstrap, StorageError> {
        let Some(s) = self.get_stream_rec(stream_id)? else {
            return Ok(crate::metadata::types::EpochBootstrap::default());
        };
        let ts_floor = self
            .list_stream_extents(stream_id)?
            .into_iter()
            .filter(|e| matches!(e.state, ExtentState::Immutable | ExtentState::Flushed))
            .map(|e| e.max_timestamp_ms)
            .max()
            .unwrap_or(0);
        let ps = s.producer_state.filter(|v| !v.is_empty()).map(Bytes::from);
        Ok(crate::metadata::types::EpochBootstrap {
            timestamp_floor_ms: ts_floor,
            trim_offset: s.trim_offset,
            producer_state: ps,
            writer_token: s.writer_token,
        })
    }

    fn resolve_seek_replicas(
        &self,
        replicas_with_state: Vec<(ReplicaDetail, NodeState)>,
        is_flushed_with_key: bool,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        if !is_flushed_with_key {
            return Ok(replicas_with_state.into_iter().map(|(r, _)| r).collect());
        }
        let mut strictly_alive = Vec::new();
        let mut draining = Vec::new();
        let mut dead = Vec::new();
        for (rep, st) in replicas_with_state {
            if rep.is_alive && st == NodeState::Alive {
                strictly_alive.push(rep);
            } else if rep.is_alive && st == NodeState::Draining {
                draining.push(rep);
            } else {
                dead.push(rep);
            }
        }
        if !strictly_alive.is_empty() {
            for r in &mut draining {
                r.is_alive = false;
            }
            strictly_alive.extend(draining);
            strictly_alive.extend(dead);
            return Ok(strictly_alive);
        }
        let alive_nodes = self.get_alive_nodes()?;
        if !alive_nodes.is_empty() {
            let mut result = Vec::with_capacity(alive_nodes.len() + draining.len() + dead.len());
            for node in alive_nodes {
                result.push(ReplicaDetail {
                    node_addr: node.addr,
                    role: 1,
                    is_alive: true,
                });
            }
            for mut r in draining {
                if !result.iter().any(|ex| ex.node_addr == r.node_addr) {
                    r.is_alive = false;
                    result.push(r);
                }
            }
            for r in dead {
                if !result.iter().any(|ex| ex.node_addr == r.node_addr) {
                    result.push(r);
                }
            }
            return Ok(result);
        }
        draining.extend(dead);
        Ok(draining)
    }

    pub fn get_stream_cleanup_targets(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamCleanupTargets, StorageError> {
        let mut s3_keys = Vec::new();
        for ext in self.list_stream_extents(stream_id)? {
            if let Some(key) = ext.s3_key
                && !key.is_empty()
            {
                s3_keys.push(key);
            }
        }

        let live_by_addr = self.live_nodes_by_addr()?;
        let mut alive_replica_addrs = Vec::new();
        let mut seen_addrs = HashSet::new();
        let prefix = replica_stream_prefix(stream_id);
        let iter = self.snap.iterator_cf(
            cf(self.db, CF_REPLICAS),
            IteratorMode::From(&prefix, Direction::Forward),
        );
        for item in iter {
            let (k, v) = item.map_err(|e| db_err("get_stream_cleanup_targets", e))?;
            if !k.starts_with(&prefix) {
                break;
            }
            let r = ReplicaRecord::decode(&v)?;
            let is_live = match live_by_addr.get(&r.node_addr) {
                Some(n) => {
                    matches!(n.state, NodeState::Alive | NodeState::Draining)
                        && (r.node_incarnation == 0 || r.node_incarnation == n.incarnation_id)
                }
                None => false,
            };
            if is_live && seen_addrs.insert(r.node_addr.clone()) {
                alive_replica_addrs.push(r.node_addr);
            }
        }

        Ok(StreamCleanupTargets {
            alive_replica_addrs,
            s3_keys,
        })
    }

    pub fn describe_stream_extents(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        let prefix = extent_stream_prefix(stream_id);
        let iter = match prefix_upper_bound(&prefix) {
            Some(upper) => self.snap.iterator_cf(
                cf(self.db, CF_EXTENTS),
                IteratorMode::From(&upper, Direction::Reverse),
            ),
            None => self
                .snap
                .iterator_cf(cf(self.db, CF_EXTENTS), IteratorMode::End),
        };

        let mut ready_cache: HashMap<Epoch, bool> = HashMap::new();
        let mut selected = Vec::new();
        for item in iter {
            let (k, v) = item.map_err(|e| db_err("describe_stream_extents", e))?;
            if k.as_ref() > &prefix[..] && !k.starts_with(&prefix) {
                continue;
            }
            if !k.starts_with(&prefix) {
                break;
            }
            let ext = ExtentRecord::decode(&v)?;
            let ready = match ready_cache.get(&ext.epoch) {
                Some(&r) => r,
                None => {
                    let r = self.is_epoch_ready(stream_id, ext.epoch)?;
                    ready_cache.insert(ext.epoch, r);
                    r
                }
            };
            if !ready {
                continue;
            }
            selected.push(ext);
            if count > 0 && selected.len() >= count as usize {
                break;
            }
        }

        if selected.is_empty() {
            return Ok(Vec::new());
        }

        let live_by_addr = self.live_nodes_by_addr()?;
        let mut replicas_by_epoch: HashMap<Epoch, Vec<ReplicaDetail>> = HashMap::new();
        for ext in &selected {
            if let std::collections::hash_map::Entry::Vacant(e) = replicas_by_epoch.entry(ext.epoch)
            {
                let reps = self
                    .replicas_with_node_state_using(stream_id, ext.epoch, &live_by_addr)?
                    .into_iter()
                    .map(|(d, _)| d)
                    .collect();
                e.insert(reps);
            }
        }

        Ok(selected
            .into_iter()
            .map(|ext| ExtentInfo {
                extent_id: ext.extent_id.0,
                start_offset: ext.start_offset,
                end_offset: ext.end_offset,
                epoch: ext.epoch,
                state: ext.state,
                replicas: replicas_by_epoch
                    .get(&ext.epoch)
                    .cloned()
                    .unwrap_or_default(),
                s3_key: ext.s3_key,
                first_timestamp_ms: ext.first_timestamp_ms,
                max_timestamp_ms: ext.max_timestamp_ms,
            })
            .collect())
    }

    pub fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        let Some(ext) = self.get_extent_rec(stream_id, extent_id)? else {
            return Ok(None);
        };
        if !self.is_epoch_ready(stream_id, ext.epoch)? {
            return Ok(None);
        }
        let replicas = self.get_replicas_with_liveness(stream_id, ext.epoch)?;
        Ok(Some(ExtentInfo {
            extent_id: ext.extent_id.0,
            start_offset: ext.start_offset,
            end_offset: ext.end_offset,
            epoch: ext.epoch,
            state: ext.state,
            replicas,
            s3_key: ext.s3_key,
            first_timestamp_ms: ext.first_timestamp_ms,
            max_timestamp_ms: ext.max_timestamp_ms,
        }))
    }

    pub fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: u64,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        let Some(stream) = self.get_stream_rec(stream_id)? else {
            return Ok(None);
        };
        if offset < stream.trim_offset {
            return Ok(None);
        }

        let extents = self.list_stream_extents(stream_id)?;
        let mut ready_cache: HashMap<Epoch, bool> = HashMap::new();
        let mut is_ready = |ep: Epoch| -> Result<bool, StorageError> {
            if let Some(&r) = ready_cache.get(&ep) {
                return Ok(r);
            }
            let r = self.is_epoch_ready(stream_id, ep)?;
            ready_cache.insert(ep, r);
            Ok(r)
        };

        // 1. Sealed/Flushed extent where start_offset <= offset < end_offset (extent_id ASC).
        for ext in &extents {
            if matches!(ext.state, ExtentState::Immutable | ExtentState::Flushed)
                && ext.start_offset <= offset
                && offset < ext.end_offset
                && is_ready(ext.epoch)?
            {
                let rws = self.get_replicas_with_node_state(stream_id, ext.epoch)?;
                let is_flushed = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
                let replicas = self.resolve_seek_replicas(rws, is_flushed)?;
                return Ok(Some(ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key.clone(),
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                }));
            }
        }

        // 2. Mutable extent where start_offset <= offset (extent_id DESC).
        for ext in extents.iter().rev() {
            if ext.state == ExtentState::Mutable
                && ext.start_offset <= offset
                && is_ready(ext.epoch)?
            {
                let replicas = self.get_replicas_with_liveness(stream_id, ext.epoch)?;
                return Ok(Some(ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key.clone(),
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                }));
            }
        }

        // 3. SealedOnly EOF fallback when NO Mutable extent exists (even unready).
        let has_any_mutable = extents.iter().any(|e| e.state == ExtentState::Mutable);
        if !has_any_mutable {
            for ext in extents.iter().rev() {
                if matches!(ext.state, ExtentState::Immutable | ExtentState::Flushed)
                    && is_ready(ext.epoch)?
                {
                    if ext.end_offset == offset {
                        let rws = self.get_replicas_with_node_state(stream_id, ext.epoch)?;
                        let is_flushed = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
                        let replicas = self.resolve_seek_replicas(rws, is_flushed)?;
                        return Ok(Some(ExtentInfo {
                            extent_id: ext.extent_id.0,
                            start_offset: ext.start_offset,
                            end_offset: ext.end_offset,
                            epoch: ext.epoch,
                            state: ext.state,
                            replicas,
                            s3_key: ext.s3_key.clone(),
                            first_timestamp_ms: ext.first_timestamp_ms,
                            max_timestamp_ms: ext.max_timestamp_ms,
                        }));
                    }
                    break;
                }
            }
        }

        Ok(None)
    }

    /// Evaluate `seek_timestamp` from a single consistent RocksDB `Snapshot`.
    /// Returns `(result, should_invoke_after_sealed_hook)` so `seek_timestamp_with_hook`
    /// achieves exact `REPEATABLE READ` snapshot parity (`RB-002`) without holding
    /// `!Send` snapshot references across `.await`.
    pub fn seek_timestamp_snapshot(
        &self,
        stream_id: StreamId,
        target_ts: u64,
    ) -> Result<(Option<SeekTimestampDbResult>, bool), StorageError> {
        let Some(stream) = self.get_stream_rec(stream_id)? else {
            return Ok((None, false));
        };
        let trim_offset = stream.trim_offset;
        let extents = self.list_stream_extents(stream_id)?;

        let mut ready_cache: HashMap<Epoch, bool> = HashMap::new();
        let mut is_ready = |ep: Epoch| -> Result<bool, StorageError> {
            if let Some(&r) = ready_cache.get(&ep) {
                return Ok(r);
            }
            let r = self.is_epoch_ready(stream_id, ep)?;
            ready_cache.insert(ep, r);
            Ok(r)
        };

        // 1. Earliest retained non-empty Sealed/Flushed extent with max_timestamp >= target_ts.
        for ext in &extents {
            if matches!(ext.state, ExtentState::Immutable | ExtentState::Flushed)
                && ext.end_offset > ext.start_offset
                && ext.end_offset > trim_offset
                && ext.max_timestamp_ms >= target_ts
                && is_ready(ext.epoch)?
            {
                let rws = self.get_replicas_with_node_state(stream_id, ext.epoch)?;
                let is_flushed = ext.state == ExtentState::Flushed && ext.s3_key.is_some();
                let replicas = self.resolve_seek_replicas(rws, is_flushed)?;
                let exact_match =
                    if target_ts <= ext.first_timestamp_ms && ext.start_offset >= trim_offset {
                        Some((Offset(ext.start_offset), Some(ext.first_timestamp_ms)))
                    } else {
                        None
                    };
                let info = ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key.clone(),
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                };
                return Ok((
                    Some(SeekTimestampDbResult {
                        trim_offset,
                        exact_match,
                        extents: vec![info],
                    }),
                    false,
                ));
            }
        }

        // 2. Fall back to the current Active extent from the same consistent snapshot.
        for ext in extents.iter().rev() {
            if ext.state == ExtentState::Mutable && is_ready(ext.epoch)? {
                let replicas = self.get_replicas_with_liveness(stream_id, ext.epoch)?;
                let info = ExtentInfo {
                    extent_id: ext.extent_id.0,
                    start_offset: ext.start_offset,
                    end_offset: ext.end_offset,
                    epoch: ext.epoch,
                    state: ext.state,
                    replicas,
                    s3_key: ext.s3_key.clone(),
                    first_timestamp_ms: ext.first_timestamp_ms,
                    max_timestamp_ms: ext.max_timestamp_ms,
                };
                return Ok((
                    Some(SeekTimestampDbResult {
                        trim_offset,
                        exact_match: None,
                        extents: vec![info],
                    }),
                    true,
                ));
            }
        }

        // 3. No active extent: resolve tail offset from the same snapshot.
        let mut max_end = 0u64;
        for ext in &extents {
            if is_ready(ext.epoch)? {
                max_end = max_end.max(ext.end_offset);
            }
        }
        Ok((
            Some(SeekTimestampDbResult {
                trim_offset,
                exact_match: Some((Offset(max_end.max(trim_offset)), None)),
                extents: Vec::new(),
            }),
            true,
        ))
    }

    // ── Metrics, Drain Safety & DescribeNodes ──

    pub fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        let Some(bytes) = self
            .snap
            .get_cf(cf(self.db, CF_SM_METADATA), KEY_SM_INVENTORY)
            .map_err(|e| db_err("get_inventory_metrics", e))?
        else {
            return Ok(ClusterInventorySnapshot::default());
        };
        decode_inventory(&bytes)
    }

    pub fn get_cluster_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        let exclude = exclude_node_id.unwrap_or("");
        let sealed_threshold: u64 = if exclude.is_empty() { 1 } else { 0 };

        let alive_by_addr: HashMap<String, NodeRecord> = self
            .list_all_nodes()?
            .into_iter()
            .filter(|n| n.state == NodeState::Alive)
            .map(|n| (n.addr.clone(), n))
            .collect();

        let mut at_risk_sealed = 0u64;
        for hot in self.scan_hot_extents(ExtentState::Immutable)? {
            if !hot.storage_class.uses_s3() || hot.start_offset >= hot.end_offset {
                continue;
            }
            let mut alive_copies = 0u64;
            for r in self.list_replicas_for_epoch(hot.stream_id, hot.epoch)? {
                if let Some(n) = alive_by_addr.get(&r.node_addr)
                    && (r.node_incarnation == 0 || r.node_incarnation == n.incarnation_id)
                    && (exclude.is_empty() || n.node_id != exclude)
                {
                    alive_copies += 1;
                }
            }
            if alive_copies <= sealed_threshold {
                at_risk_sealed += 1;
            }
        }

        let mut under_replicated_active = 0u64;
        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            if !hot.storage_class.uses_s3() {
                continue;
            }
            let Some(stream) = self.get_stream_rec(hot.stream_id)? else {
                continue;
            };
            let ready = self.is_epoch_ready(hot.stream_id, hot.epoch)?;
            let mut alive_copies = 0u64;
            for r in self.list_replicas_for_epoch(hot.stream_id, hot.epoch)? {
                if let Some(n) = alive_by_addr.get(&r.node_addr)
                    && (r.node_incarnation == 0 || r.node_incarnation == n.incarnation_id)
                    && (exclude.is_empty() || n.node_id != exclude)
                {
                    alive_copies += 1;
                }
            }
            let rf = stream.replication_factor as u64;
            if !ready || (rf >= 2 && alive_copies < (rf / 2) + 1) {
                under_replicated_active += 1;
            }
        }

        Ok(DrainSafetyStatus {
            at_risk_sealed_s3_extents: at_risk_sealed,
            under_replicated_active_s3_extents: under_replicated_active,
        })
    }

    pub fn describe_nodes(&self, target: Option<&str>) -> Result<Vec<NodeDetail>, StorageError> {
        let target_id: Option<String> = match target.filter(|t| !t.is_empty()) {
            Some(t) => match self.resolve_node(t)? {
                Some(n) => Some(n.node_id),
                None => return Ok(Vec::new()),
            },
            None => None,
        };

        let all_nodes = self.list_all_nodes()?;
        let mut selected_nodes: Vec<NodeRecord> = match &target_id {
            Some(nid) => all_nodes
                .iter()
                .filter(|n| &n.node_id == nid)
                .cloned()
                .collect(),
            None => all_nodes.clone(),
        };
        selected_nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
        if selected_nodes.is_empty() {
            return Ok(Vec::new());
        }

        let all_metrics = self.get_all_node_metrics()?;
        let total_alive_nodes: i64 = all_nodes
            .iter()
            .filter(|n| n.state == NodeState::Alive)
            .count() as i64;
        let live_by_addr: HashMap<String, NodeRecord> = all_nodes
            .iter()
            .filter(|n| matches!(n.state, NodeState::Alive | NodeState::Draining))
            .map(|n| (n.addr.clone(), n.clone()))
            .collect();

        // Active Primary / Secondary counts, blocking secondaries, and global degraded active S3.
        let mut active_counts: HashMap<String, (u32, u32)> = HashMap::new();
        let mut blocking_secondary_counts: HashMap<String, u32> = HashMap::new();
        let mut global_degraded_active = 0u64;

        for hot in self.scan_hot_extents(ExtentState::Mutable)? {
            let Some(stream) = self.get_stream_rec(hot.stream_id)? else {
                continue;
            };
            let reps = self.list_replicas_for_epoch(hot.stream_id, hot.epoch)?;
            let mut strictly_alive_copies = 0i64;
            let mut strictly_alive_primary = false;
            let mut matched_live: Vec<(&NodeRecord, u8)> = Vec::new();

            for r in &reps {
                if let Some(n) = live_by_addr.get(&r.node_addr)
                    && (r.node_incarnation == 0 || r.node_incarnation == n.incarnation_id)
                {
                    let entry = active_counts.entry(n.node_id.clone()).or_insert((0, 0));
                    if r.role == 0 {
                        entry.0 += 1;
                    } else {
                        entry.1 += 1;
                    }
                    if n.state == NodeState::Alive {
                        strictly_alive_copies += 1;
                        if r.role == 0 {
                            strictly_alive_primary = true;
                        }
                    }
                    matched_live.push((n, r.role));
                }
            }

            let rf = stream.replication_factor as i64;
            let quorum = (rf / 2) + 1;
            if hot.storage_class.uses_s3() {
                let ready = self.is_epoch_ready(hot.stream_id, hot.epoch)?;
                if !ready || (rf >= 2 && strictly_alive_copies < quorum) {
                    global_degraded_active += 1;
                }
            }

            for (n, role) in matched_live {
                if role == 0 {
                    continue;
                }
                let self_alive = i64::from(n.state == NodeState::Alive);
                let non_blocking = (total_alive_nodes - self_alive) < rf
                    && strictly_alive_primary
                    && (strictly_alive_copies - self_alive) >= quorum;
                if !non_blocking {
                    *blocking_secondary_counts
                        .entry(n.node_id.clone())
                        .or_insert(0) += 1;
                }
            }
        }

        // Unflushed non-empty Sealed S3 extents per node + at-risk sole-owner counts.
        let mut sealed_counts: HashMap<String, (u32, u32)> = HashMap::new();
        let mut global_zero_copy_sealed = 0u64;
        let mut sole_owner_sealed: HashMap<String, u64> = HashMap::new();

        for hot in self.scan_hot_extents(ExtentState::Immutable)? {
            if !hot.storage_class.uses_s3() || hot.start_offset >= hot.end_offset {
                continue;
            }
            let reps = self.list_replicas_for_epoch(hot.stream_id, hot.epoch)?;
            let mut strictly_alive_nodes: BTreeMap<String, &NodeRecord> = BTreeMap::new();
            let mut matched_live: HashMap<String, (&NodeRecord, bool)> = HashMap::new();

            for r in &reps {
                if let Some(n) = live_by_addr.get(&r.node_addr)
                    && (r.node_incarnation == 0 || r.node_incarnation == n.incarnation_id)
                {
                    if n.state == NodeState::Alive {
                        strictly_alive_nodes.insert(n.node_id.clone(), n);
                    }
                    let entry = matched_live.entry(n.node_id.clone()).or_insert((n, false));
                    if r.role == 0 {
                        entry.1 = true;
                    }
                }
            }

            let strictly_alive_copies = strictly_alive_nodes.len() as i64;
            if strictly_alive_copies == 0 {
                global_zero_copy_sealed += 1;
            } else if strictly_alive_copies == 1
                && let Some((sole_id, _)) = strictly_alive_nodes.into_iter().next()
            {
                *sole_owner_sealed.entry(sole_id).or_insert(0) += 1;
            }

            for (nid, (n, is_primary)) in matched_live {
                let entry = sealed_counts.entry(nid).or_insert((0, 0));
                entry.0 += 1;
                let self_alive = i64::from(n.state == NodeState::Alive);
                if is_primary || (strictly_alive_copies - self_alive) < 2 {
                    entry.1 += 1;
                }
            }
        }

        let mut details = Vec::with_capacity(selected_nodes.len());
        for n in selected_nodes {
            let (active_primary_count, active_secondary_count) =
                active_counts.get(&n.node_id).copied().unwrap_or((0, 0));
            let blocking_secondary_count = blocking_secondary_counts
                .get(&n.node_id)
                .copied()
                .unwrap_or(0);
            let (unflushed_immutable_s3_count, blocking_sealed_s3_count) =
                sealed_counts.get(&n.node_id).copied().unwrap_or((0, 0));

            let (at_risk_immutable_s3_count, drain_safe) = if n.state == NodeState::Dead {
                (global_zero_copy_sealed, false)
            } else {
                let at_risk = global_zero_copy_sealed
                    + sole_owner_sealed.get(&n.node_id).copied().unwrap_or(0);
                let safe = at_risk == 0
                    && global_degraded_active == 0
                    && active_primary_count == 0
                    && blocking_secondary_count == 0
                    && blocking_sealed_s3_count == 0;
                (at_risk, safe)
            };

            let last_heartbeat_age_ms = self.now_ms.saturating_sub(n.last_heartbeat_ms);
            details.push(NodeDetail {
                metrics: all_metrics.get(&n.node_id).copied(),
                node_id: n.node_id,
                addr: n.addr,
                state: n.state,
                drain_mode: n.drain_mode,
                availability_zone: n.availability_zone,
                placement_group: n.placement_group,
                incarnation_id: n.incarnation_id,
                heartbeat_interval_ms: n.heartbeat_interval_ms.max(0) as u32,
                last_heartbeat_age_ms,
                active_primary_count,
                active_secondary_count,
                unflushed_immutable_s3_count,
                at_risk_immutable_s3_count,
                drain_safe,
                journal_enabled: n.journal_enabled,
            });
        }

        Ok(details)
    }

    /// Bundled pre-seal snapshot: fetches stream config, active/latest extent,
    /// epoch readiness, old replica set, and unflushed-S3 flag in a single
    /// RocksDB point-in-time snapshot.
    pub fn get_seal_context(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<SealContext>, StorageError> {
        let Some(stream_rec) = self.get_stream_rec(stream_id)? else {
            return Ok(None);
        };
        let current_epoch = stream_rec.epoch;
        let (active_extent, has_active_extent) = match self.get_mutable_extent(stream_id)? {
            Some(ext) => (Some(ext), true),
            None => (
                self.get_latest_extent_at_epoch(stream_id, expected_epoch)?,
                false,
            ),
        };
        let is_epoch_ready = self.is_epoch_ready(stream_id, expected_epoch)?;
        let old_replicas = self.get_replicas(stream_id, expected_epoch)?;
        let has_unflushed_immutable_at_epoch =
            if !has_active_extent && stream_rec.storage_class.uses_s3() {
                self.has_unflushed_immutable_extents_at_epoch(stream_id, expected_epoch)?
            } else {
                false
            };
        Ok(Some(SealContext {
            stream: stream_rec.to_stream_row(),
            current_epoch,
            active_extent,
            has_active_extent,
            is_epoch_ready,
            old_replicas,
            has_unflushed_immutable_at_epoch,
        }))
    }

    /// Compute the durable metadata floor for `(stream_id, expected_epoch)` when
    /// zero replicas can supply in-memory extent state.
    pub fn get_epoch_durable_floor(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<super::super::EpochDurableFloor>, StorageError> {
        let Some(stream_rec) = self.get_stream_rec(stream_id)? else {
            return Ok(None);
        };
        let trim_offset = stream_rec.trim_offset;
        let producer_state = stream_rec
            .producer_state
            .filter(|v| !v.is_empty())
            .map(Bytes::from);

        let all_extents = self.list_stream_extents(stream_id)?;
        let prior_epoch_floor: u64 = all_extents
            .iter()
            .filter(|e| e.epoch.0 < expected_epoch.0)
            .map(|e| e.end_offset)
            .max()
            .unwrap_or(0);

        let mut epoch_extents: Vec<_> = all_extents
            .into_iter()
            .filter(|e| e.epoch == expected_epoch)
            .collect();
        if epoch_extents.is_empty() {
            return Ok(None);
        }
        epoch_extents.sort_by_key(|e| e.extent_id.0);

        let lost_unflushed_extents = epoch_extents
            .iter()
            .filter(|e| e.state != ExtentState::Flushed)
            .count() as u32;

        let best_flushed = epoch_extents
            .iter()
            .filter(|e| e.state == ExtentState::Flushed && e.end_offset > e.start_offset)
            .max_by_key(|e| (e.end_offset, e.extent_id.0));

        if let Some(flushed) = best_flushed {
            let floor_end = flushed.end_offset.max(prior_epoch_floor).max(trim_offset);
            Ok(Some(super::super::EpochDurableFloor {
                sealed_extent_id: flushed.extent_id,
                sealed_start_offset: flushed.start_offset,
                end_offset: floor_end,
                first_timestamp_ms: flushed.first_timestamp_ms,
                max_timestamp_ms: flushed.max_timestamp_ms,
                lost_unflushed_extents,
                producer_state,
            }))
        } else {
            let first = &epoch_extents[0];
            let floor_end = first.start_offset.max(prior_epoch_floor).max(trim_offset);
            Ok(Some(super::super::EpochDurableFloor {
                sealed_extent_id: first.extent_id,
                sealed_start_offset: first.start_offset,
                end_offset: floor_end,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                lost_unflushed_extents,
                producer_state,
            }))
        }
    }

    /// Bundled allocator state: fetches alive nodes, node metrics, and active
    /// primary counts in a single RocksDB point-in-time snapshot.
    pub fn get_allocation_snapshot(&self) -> Result<AllocationSnapshot, StorageError> {
        Ok(AllocationSnapshot {
            alive_nodes: self.get_alive_nodes()?,
            node_metrics: self.get_all_node_metrics()?,
            primary_counts: self.get_primary_counts_by_addr()?,
        })
    }
}
