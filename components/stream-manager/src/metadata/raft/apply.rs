use std::collections::{BTreeMap, HashSet};

use common::types::{
    Epoch, ExtentId, ExtentState, NodeMetrics, NodeState, StorageClass, StreamId, TimestampType,
};
use rocksdb::{DB, Direction, IteratorMode, WriteBatch};

use super::fb::lake_stream::sm_raft as fb;
use super::schema::{
    CF_EXTENTS, CF_GC_EXPIRY, CF_HOT_EXTENTS, CF_NODE_METRICS, CF_NODES, CF_REPLICAS,
    CF_SM_METADATA, CF_STREAM_NAMES, CF_STREAMS, CF_TRANSITION_EVENTS, CF_TRANSITIONS,
    CF_TRANSITIONS_NON_TERMINAL, CountersRecord, ExtentRecord, HotExtentRecord, KEY_SM_COUNTERS,
    KEY_SM_INVENTORY, NodeMetricsRecord, NodeRecord, ReplicaRecord, StreamRecord,
    TransitionEventRecord, TransitionRecord, cf, decode_gc_expiry_key, decode_inventory,
    encode_inventory, extent_key, extent_stream_prefix, gc_expiry_key, hot_extent_key,
    replica_epoch_prefix, replica_key, replica_stream_prefix, stream_key, transition_event_key,
    transition_event_prefix, transition_key, transition_non_terminal_key, transition_stream_prefix,
};
use super::types::{
    AllocatedTransitionWire, EpochSealResultWire, EpochTransitionRowWire,
    InitialExtentAllocationWire, MetadataGcStatsWire, NodeRowWire, RaftResponse,
};
use crate::metadata::schedule::Intent;
use crate::metadata::types::{
    ActivationCas, ActivationState, ClusterInventorySnapshot, Phase2State, TransitionAxis,
    TransitionEvent, TransitionKind, TransitionSpec, can_transition_activation,
    can_transition_phase2,
};

fn truncate_to_chars(value: &str, max_chars: usize) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    value.chars().take(max_chars).collect()
}

/// Mutable state loaded at the start of applying one committed log entry and
/// written back atomically in the same `WriteBatch`.
pub(super) struct ApplyCtx<'a> {
    db: &'a DB,
    batch: &'a mut WriteBatch,
    counters: CountersRecord,
    inventory: ClusterInventorySnapshot,
    // Memory extent changes in this command are not yet visible to RocksDB iterators.
    memory_starts: BTreeMap<(u32, u32), Option<u64>>,
    now_ms: u64,
}

struct RaftSealTarget<'a> {
    extent_id: ExtentId,
    end_offset: u64,
    first_timestamp_ms: u64,
    max_timestamp_ms: u64,
    reconciled_extents: &'a [(ExtentId, u64, u64, u64, u64)],
}

impl<'a> ApplyCtx<'a> {
    fn load(db: &'a DB, batch: &'a mut WriteBatch, now_ms: u64) -> Result<Self, String> {
        let sm_cf = cf(db, CF_SM_METADATA);
        let counters = match db
            .get_cf(sm_cf, KEY_SM_COUNTERS)
            .map_err(|e| format!("read counters: {e}"))?
        {
            Some(bytes) => CountersRecord::decode(&bytes).map_err(|e| e.to_string())?,
            None => CountersRecord::default(),
        };
        let inventory = match db
            .get_cf(sm_cf, KEY_SM_INVENTORY)
            .map_err(|e| format!("read inventory: {e}"))?
        {
            Some(bytes) => decode_inventory(&bytes).map_err(|e| e.to_string())?,
            None => ClusterInventorySnapshot::default(),
        };
        let effective_now_ms = now_ms.max(counters.last_stamped_ms);
        let mut ctx = Self {
            db,
            batch,
            counters,
            inventory,
            memory_starts: BTreeMap::new(),
            now_ms: effective_now_ms,
        };
        ctx.counters.last_stamped_ms = effective_now_ms;
        Ok(ctx)
    }

    fn flush_meta(&mut self) {
        let sm_cf = cf(self.db, CF_SM_METADATA);
        self.batch
            .put_cf(sm_cf, KEY_SM_COUNTERS, self.counters.encode());
        self.batch
            .put_cf(sm_cf, KEY_SM_INVENTORY, encode_inventory(&self.inventory));
    }

    // ── Low-level helpers maintaining secondary indices & inventory ──

    fn adjust_node_inv(&mut self, state: NodeState, delta: i64) {
        let slot = match state {
            NodeState::Alive => &mut self.inventory.nodes_alive,
            NodeState::Draining => &mut self.inventory.nodes_draining,
            NodeState::Dead | NodeState::Unspecified => &mut self.inventory.nodes_dead,
        };
        *slot = (*slot as i64 + delta).max(0) as u64;
    }

    fn adjust_extent_inv(&mut self, state: ExtentState, delta: i64) {
        let slot = match state {
            ExtentState::Mutable => &mut self.inventory.extents_mutable,
            ExtentState::Immutable => &mut self.inventory.extents_immutable,
            ExtentState::Flushed => &mut self.inventory.extents_flushed,
            ExtentState::Unspecified => return,
        };
        *slot = (*slot as i64 + delta).max(0) as u64;
    }

    fn get_stream(&self, sid: StreamId) -> Result<Option<StreamRecord>, String> {
        let raw = self
            .db
            .get_cf(cf(self.db, CF_STREAMS), stream_key(sid))
            .map_err(|e| format!("get_stream: {e}"))?;
        raw.map(|b| StreamRecord::decode(&b).map_err(|e| e.to_string()))
            .transpose()
    }

    fn put_stream(&mut self, rec: &StreamRecord, is_new: bool) {
        self.batch.put_cf(
            cf(self.db, CF_STREAMS),
            stream_key(rec.stream_id),
            rec.encode(),
        );
        if is_new {
            self.batch.put_cf(
                cf(self.db, CF_STREAM_NAMES),
                rec.stream_name.as_bytes(),
                stream_key(rec.stream_id),
            );
            self.inventory.streams_total += 1;
        }
    }

    fn get_extent(&self, sid: StreamId, eid: ExtentId) -> Result<Option<ExtentRecord>, String> {
        let raw = self
            .db
            .get_cf(cf(self.db, CF_EXTENTS), extent_key(sid, eid))
            .map_err(|e| format!("get_extent: {e}"))?;
        raw.map(|b| ExtentRecord::decode(&b).map_err(|e| e.to_string()))
            .transpose()
    }

    fn list_stream_extents(&self, sid: StreamId) -> Result<Vec<ExtentRecord>, String> {
        let prefix = extent_stream_prefix(sid);
        let mut out = Vec::new();
        let iter = self.db.iterator_cf(
            cf(self.db, CF_EXTENTS),
            IteratorMode::From(&prefix, Direction::Forward),
        );
        for item in iter {
            let (k, v) = item.map_err(|e| format!("scan extents: {e}"))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(ExtentRecord::decode(&v).map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    /// Count actual rows, not extent IDs: epoch changes can leave gaps. Merge
    /// this command's writes with only the newest retained rows from the DB.
    fn advance_memory_trim(&self, stream: &mut StreamRecord) -> Result<bool, String> {
        if stream.storage_class != StorageClass::Memory || stream.cache_extents == 0 {
            return Ok(false);
        }
        let sid = stream.stream_id;
        let slots = usize::from(stream.cache_extents);
        let mut starts = BTreeMap::new();
        for (&(_, eid), &start) in self.memory_starts.range((sid.0, 0)..=(sid.0, u32::MAX)) {
            if let Some(start) = start {
                starts.insert(eid, start);
            }
        }
        let last = extent_key(sid, ExtentId(u32::MAX));
        let iter = self.db.iterator_cf(
            cf(self.db, CF_EXTENTS),
            IteratorMode::From(&last, Direction::Reverse),
        );
        let mut remaining = slots;
        for item in iter {
            let (key, value) = item.map_err(|e| format!("read Memory window: {e}"))?;
            if !key.starts_with(&extent_stream_prefix(sid)) {
                break;
            }
            let ext = ExtentRecord::decode(&value).map_err(|e| e.to_string())?;
            if !self.memory_starts.contains_key(&(sid.0, ext.extent_id.0)) {
                starts.insert(ext.extent_id.0, ext.start_offset);
                remaining -= 1;
                if remaining == 0 {
                    break;
                }
            }
        }
        if let Some(&start) = starts.values().rev().nth(slots - 1)
            && start > stream.trim_offset
        {
            stream.trim_offset = start;
            return Ok(true);
        }
        Ok(false)
    }

    fn put_extent(
        &mut self,
        old_opt: Option<&ExtentRecord>,
        new_ext: &ExtentRecord,
        storage_class: StorageClass,
    ) {
        if storage_class == StorageClass::Memory {
            self.memory_starts.insert(
                (new_ext.stream_id.0, new_ext.extent_id.0),
                Some(new_ext.start_offset),
            );
        }
        if let Some(old) = old_opt {
            self.adjust_extent_inv(old.state, -1);
            if matches!(old.state, ExtentState::Mutable | ExtentState::Immutable)
                && old.state != new_ext.state
            {
                self.batch.delete_cf(
                    cf(self.db, CF_HOT_EXTENTS),
                    hot_extent_key(old.state, old.stream_id, old.extent_id),
                );
            }
            if let Some(old_ts) = old.gc_eligible_ts(storage_class) {
                let new_ts = new_ext.gc_eligible_ts(storage_class);
                if new_ts != Some(old_ts) {
                    self.batch.delete_cf(
                        cf(self.db, CF_GC_EXPIRY),
                        gc_expiry_key(old_ts, old.stream_id, old.extent_id),
                    );
                }
            }
        }

        self.batch.put_cf(
            cf(self.db, CF_EXTENTS),
            extent_key(new_ext.stream_id, new_ext.extent_id),
            new_ext.encode(),
        );
        self.adjust_extent_inv(new_ext.state, 1);

        if matches!(new_ext.state, ExtentState::Mutable | ExtentState::Immutable) {
            let hot = HotExtentRecord::from_extent(new_ext, storage_class);
            self.batch.put_cf(
                cf(self.db, CF_HOT_EXTENTS),
                hot_extent_key(new_ext.state, new_ext.stream_id, new_ext.extent_id),
                hot.encode(),
            );
        }

        if let Some(ts) = new_ext.gc_eligible_ts(storage_class) {
            self.batch.put_cf(
                cf(self.db, CF_GC_EXPIRY),
                gc_expiry_key(ts, new_ext.stream_id, new_ext.extent_id),
                [],
            );
        }
    }

    fn delete_extent(&mut self, old: &ExtentRecord, storage_class: StorageClass) {
        if storage_class == StorageClass::Memory {
            self.memory_starts
                .insert((old.stream_id.0, old.extent_id.0), None);
        }
        self.batch.delete_cf(
            cf(self.db, CF_EXTENTS),
            extent_key(old.stream_id, old.extent_id),
        );
        self.adjust_extent_inv(old.state, -1);
        if matches!(old.state, ExtentState::Mutable | ExtentState::Immutable) {
            self.batch.delete_cf(
                cf(self.db, CF_HOT_EXTENTS),
                hot_extent_key(old.state, old.stream_id, old.extent_id),
            );
        }
        if let Some(ts) = old.gc_eligible_ts(storage_class) {
            self.batch.delete_cf(
                cf(self.db, CF_GC_EXPIRY),
                gc_expiry_key(ts, old.stream_id, old.extent_id),
            );
        }
    }

    fn get_all_nodes(&self) -> Result<Vec<NodeRecord>, String> {
        let mut out = Vec::new();
        let iter = self
            .db
            .iterator_cf(cf(self.db, CF_NODES), IteratorMode::Start);
        for item in iter {
            let (_, v) = item.map_err(|e| format!("scan nodes: {e}"))?;
            out.push(NodeRecord::decode(&v).map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    fn get_node(&self, node_id: &str) -> Result<Option<NodeRecord>, String> {
        let raw = self
            .db
            .get_cf(cf(self.db, CF_NODES), node_id.as_bytes())
            .map_err(|e| format!("get_node: {e}"))?;
        raw.map(|b| NodeRecord::decode(&b).map_err(|e| e.to_string()))
            .transpose()
    }

    fn put_node(&mut self, old_state: Option<NodeState>, node: &NodeRecord) {
        if let Some(prev) = old_state {
            if prev != node.state {
                self.adjust_node_inv(prev, -1);
                self.adjust_node_inv(node.state, 1);
            }
        } else {
            self.adjust_node_inv(node.state, 1);
        }
        self.batch.put_cf(
            cf(self.db, CF_NODES),
            node.node_id.as_bytes(),
            node.encode(),
        );
    }

    fn lookup_node_incarnation(&self, addr: &str, include_draining: bool) -> Result<u64, String> {
        for n in self.get_all_nodes()? {
            if n.addr == addr
                && (n.state == NodeState::Alive
                    || (include_draining && n.state == NodeState::Draining))
            {
                return Ok(n.incarnation_id);
            }
        }
        Ok(0)
    }

    fn put_replicas(
        &mut self,
        sid: StreamId,
        epoch: Epoch,
        nodes: &[(String, u8)],
        include_draining: bool,
    ) -> Result<(), String> {
        let mut seen_addrs = HashSet::new();
        for (addr, role) in nodes {
            if !seen_addrs.insert(addr.as_str()) {
                continue;
            }
            let inc = self.lookup_node_incarnation(addr, include_draining)?;
            let rep = ReplicaRecord {
                stream_id: sid,
                epoch,
                node_addr: addr.clone(),
                role: *role,
                node_incarnation: inc,
            };
            self.batch.put_cf(
                cf(self.db, CF_REPLICAS),
                replica_key(sid, epoch, *role, addr),
                rep.encode(),
            );
        }
        Ok(())
    }

    fn find_primary_addr(&self, sid: StreamId, epoch: Epoch) -> Result<String, String> {
        let prefix = replica_epoch_prefix(sid, epoch);
        let iter = self.db.iterator_cf(
            cf(self.db, CF_REPLICAS),
            IteratorMode::From(&prefix, Direction::Forward),
        );
        for item in iter {
            let (k, v) = item.map_err(|e| format!("scan replicas: {e}"))?;
            if !k.starts_with(&prefix) {
                break;
            }
            let rep = ReplicaRecord::decode(&v).map_err(|e| e.to_string())?;
            if rep.role == 0 {
                return Ok(rep.node_addr);
            }
        }
        Ok(String::new())
    }

    fn get_transition(
        &self,
        sid: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<TransitionRecord>, String> {
        let raw = self
            .db
            .get_cf(
                cf(self.db, CF_TRANSITIONS),
                transition_key(sid, epoch, kind),
            )
            .map_err(|e| format!("get_transition: {e}"))?;
        raw.map(|b| TransitionRecord::decode(&b).map_err(|e| e.to_string()))
            .transpose()
    }

    fn list_stream_transitions(&self, sid: StreamId) -> Result<Vec<TransitionRecord>, String> {
        let prefix = transition_stream_prefix(sid);
        let mut out = Vec::new();
        let iter = self.db.iterator_cf(
            cf(self.db, CF_TRANSITIONS),
            IteratorMode::From(&prefix, Direction::Forward),
        );
        for item in iter {
            let (k, v) = item.map_err(|e| format!("scan transitions: {e}"))?;
            if !k.starts_with(&prefix) {
                break;
            }
            out.push(TransitionRecord::decode(&v).map_err(|e| e.to_string())?);
        }
        Ok(out)
    }

    fn put_transition(&mut self, old: Option<&TransitionRecord>, new_rec: &TransitionRecord) {
        if let Some(prev) = old
            && !prev.is_terminal()
        {
            self.batch.delete_cf(
                cf(self.db, CF_TRANSITIONS_NON_TERMINAL),
                transition_non_terminal_key(
                    prev.updated_at_ms,
                    prev.stream_id,
                    prev.epoch,
                    prev.kind,
                ),
            );
        }
        self.batch.put_cf(
            cf(self.db, CF_TRANSITIONS),
            transition_key(new_rec.stream_id, new_rec.epoch, new_rec.kind),
            new_rec.encode(),
        );
        if !new_rec.is_terminal() {
            self.batch.put_cf(
                cf(self.db, CF_TRANSITIONS_NON_TERMINAL),
                transition_non_terminal_key(
                    new_rec.updated_at_ms,
                    new_rec.stream_id,
                    new_rec.epoch,
                    new_rec.kind,
                ),
                [],
            );
        }
    }

    fn insert_event(&mut self, event: &TransitionEvent<'_>) {
        let id = self.counters.next_event_id;
        self.counters.next_event_id += 1;
        let ev = TransitionEventRecord {
            id,
            stream_id: event.stream_id,
            epoch: event.epoch,
            kind: event.kind,
            axis: event.axis,
            from_state: event.from_state,
            to_state: event.to_state,
            reason: Some(truncate_to_chars(event.reason, 512)),
            actor: Some(truncate_to_chars(event.actor, 256)),
            created_at_ms: self.now_ms,
        };
        self.batch.put_cf(
            cf(self.db, CF_TRANSITION_EVENTS),
            transition_event_key(event.stream_id, event.epoch, event.kind, id),
            ev.encode(),
        );
    }

    fn insert_transition(
        &mut self,
        spec: &TransitionSpec<'_>,
    ) -> Result<Option<TransitionRecord>, String> {
        let TransitionSpec {
            stream_id: sid,
            epoch,
            kind,
            prev,
            new_extent_id,
            activation,
            phase2,
            actor,
        } = *spec;
        if self.get_transition(sid, epoch, kind)?.is_some() {
            return Ok(None);
        }
        let mut effective_phase2 = phase2;
        if phase2 == Phase2State::Pending
            && let Some((prev_eid, _, _)) = prev
        {
            let owned = self
                .list_stream_transitions(sid)?
                .into_iter()
                .any(|t| t.prev_extent_id == Some(prev_eid) && t.phase2 == Phase2State::Pending);
            if owned {
                effective_phase2 = Phase2State::NotApplicable;
            }
        }
        let id = self.counters.next_transition_id;
        self.counters.next_transition_id += 1;
        let rec = TransitionRecord {
            id,
            stream_id: sid,
            epoch,
            kind,
            prev_extent_id: prev.map(|(e, _, _)| e),
            prev_start_offset: prev.map(|(_, s, _)| s),
            prev_end_offset: prev.map(|(_, _, e)| e),
            new_extent_id,
            activation,
            phase2: effective_phase2,
            register_attempts: 0,
            phase2_attempts: 0,
            last_error: None,
            owner: None,
            version: 0,
            activation_version: 0,
            phase2_version: 0,
            lease_updated_at_ms: self.now_ms,
            created_at_ms: self.now_ms,
            updated_at_ms: self.now_ms,
        };
        self.put_transition(None, &rec);
        let activation_ev = TransitionEvent {
            stream_id: sid,
            epoch,
            kind,
            axis: TransitionAxis::Activation,
            from_state: activation.as_u8(),
            to_state: activation.as_u8(),
            reason: "created",
            actor,
        };
        self.insert_event(&activation_ev);
        if effective_phase2 != Phase2State::NotApplicable {
            let phase2_ev = TransitionEvent {
                stream_id: sid,
                epoch,
                kind,
                axis: TransitionAxis::Phase2,
                from_state: effective_phase2.as_u8(),
                to_state: effective_phase2.as_u8(),
                reason: "created",
                actor,
            };
            self.insert_event(&phase2_ev);
        }
        Ok(Some(rec))
    }

    fn apply_activation_cas(
        &mut self,
        locked: &TransitionRecord,
        cas: &ActivationCas<'_>,
    ) -> Option<TransitionRecord> {
        let to = cas.to;
        if !can_transition_activation(locked.activation, to) {
            return None;
        }
        let mut updated = locked.clone();
        updated.activation = to;
        updated.activation_version += 1;
        updated.version += 1;
        updated.updated_at_ms = self.now_ms;
        if let Some(o) = &cas.owner {
            updated.owner = o.as_deref().map(|s| truncate_to_chars(s, 256));
        }
        if let Some(e) = &cas.last_error {
            updated.last_error = e.as_deref().map(|s| truncate_to_chars(s, 1024));
        }
        updated.register_attempts = updated
            .register_attempts
            .saturating_add(cas.register_attempt_inc);
        self.put_transition(Some(locked), &updated);
        let event = TransitionEvent {
            stream_id: locked.stream_id,
            epoch: locked.epoch,
            kind: locked.kind,
            axis: TransitionAxis::Activation,
            from_state: locked.activation.as_u8(),
            to_state: to.as_u8(),
            reason: cas.reason,
            actor: cas.actor,
        };
        self.insert_event(&event);
        Some(updated)
    }

    fn apply_phase2_cas(
        &mut self,
        locked: &TransitionRecord,
        to: Phase2State,
        last_error: Option<Option<String>>,
        attempt_inc: u32,
        reason: &str,
        actor: &str,
    ) -> Option<TransitionRecord> {
        if locked.phase2 != to && !can_transition_phase2(locked.phase2, to) {
            return None;
        }
        let mut updated = locked.clone();
        updated.phase2 = to;
        updated.phase2_version += 1;
        updated.version += 1;
        updated.updated_at_ms = self.now_ms;
        updated.phase2_attempts = updated.phase2_attempts.saturating_add(attempt_inc);
        if let Some(e) = last_error {
            updated.last_error = e.map(|s| truncate_to_chars(&s, 1024));
        }
        self.put_transition(Some(locked), &updated);
        let event = TransitionEvent {
            stream_id: locked.stream_id,
            epoch: locked.epoch,
            kind: locked.kind,
            axis: TransitionAxis::Phase2,
            from_state: locked.phase2.as_u8(),
            to_state: to.as_u8(),
            reason,
            actor,
        };
        self.insert_event(&event);
        Some(updated)
    }

    /// Shared extent-sealing core matching `MySqlMetadataBackend::seal_epoch_extents_tx`
    /// (`CARBON-001` & `ISO-4`). Returns
    /// `(effective_sealed_eid, effective_end_offset, max_reconciled_eid, prev_start_offset, timestamp_floor_ms)`.
    fn seal_epoch_extents(
        &mut self,
        stream_id: StreamId,
        storage_class: StorageClass,
        expected_epoch: Epoch,
        trim_offset: u64,
        target: &RaftSealTarget<'_>,
    ) -> Result<(ExtentId, u64, u32, u64, u64), String> {
        let RaftSealTarget {
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            reconciled_extents,
        } = *target;
        let existing_extents = self.list_stream_extents(stream_id)?;
        // Working map of extents for this stream so Steps 2b & 3a-3d compose cleanly
        // without re-reading RocksDB mid-WriteBatch.
        let mut ext_map: std::collections::BTreeMap<
            u32,
            (Option<ExtentRecord>, Option<ExtentRecord>),
        > = existing_extents
            .into_iter()
            .map(|e| (e.extent_id.0, (Some(e.clone()), Some(e))))
            .collect();

        let prior_epoch_floor: u64 = ext_map
            .values()
            .filter_map(|(_, cur)| cur.as_ref())
            .filter(|e| e.epoch.0 < expected_epoch.0)
            .map(|e| e.end_offset)
            .max()
            .unwrap_or(0);

        let flushed_floor: Option<(ExtentId, u64)> = ext_map
            .values()
            .filter_map(|(_, cur)| cur.as_ref())
            .filter(|e| {
                e.epoch == expected_epoch
                    && e.state == ExtentState::Flushed
                    && e.end_offset > e.start_offset
            })
            .max_by_key(|e| (e.end_offset, e.extent_id.0))
            .map(|e| (e.extent_id, e.end_offset));

        let existing_max_eid: u32 = ext_map.keys().copied().max().unwrap_or(0);

        let clamped_end = end_offset.max(prior_epoch_floor).max(trim_offset);
        let max_flushed_end = flushed_floor.map_or(0, |(_, eo)| eo);
        let (effective_sealed_eid, effective_end_offset) = match flushed_floor {
            Some((flushed_eid, flushed_end)) if flushed_end > clamped_end => {
                (ExtentId(flushed_eid.0.max(extent_id.0)), flushed_end)
            }
            _ => (extent_id, clamped_end),
        };

        // ISO-4: never advance past an already-Flushed target extent.
        let target_flushed_end = ext_map
            .get(&effective_sealed_eid.0)
            .and_then(|(_, cur)| cur.as_ref())
            .filter(|e| e.epoch == expected_epoch && e.state == ExtentState::Flushed)
            .map(|e| e.end_offset);

        let effective_end_offset = match target_flushed_end {
            Some(flushed_end) if effective_end_offset > flushed_end => flushed_end
                .max(max_flushed_end)
                .max(prior_epoch_floor)
                .max(trim_offset),
            _ => effective_end_offset,
        };
        let clamped_end = clamped_end.min(effective_end_offset);

        // Step 2b: Reconcile autonomous predecessor/sealed extents at or before effective_sealed_eid.
        let mut max_reconciled_eid = effective_sealed_eid.0.max(existing_max_eid);
        for &(rec_eid, rec_start, rec_end, rec_min_ts, rec_max_ts) in reconciled_extents {
            if rec_eid.0 > effective_sealed_eid.0 {
                continue;
            }
            if rec_eid != effective_sealed_eid && rec_start >= effective_end_offset {
                continue;
            }
            if rec_eid.0 > max_reconciled_eid {
                max_reconciled_eid = rec_eid.0;
            }
            let clamped_rec_end = if rec_eid == effective_sealed_eid {
                effective_end_offset
            } else {
                rec_end.min(effective_end_offset)
            };
            let (eff_min_ts, eff_max_ts) = if clamped_rec_end > rec_start {
                (rec_min_ts, rec_max_ts)
            } else {
                (0, 0)
            };

            let entry = ext_map.entry(rec_eid.0).or_insert((None, None));
            match &mut entry.1 {
                Some(cur) => {
                    if rec_start > 0 {
                        cur.start_offset = rec_start;
                    }
                    if cur.state != ExtentState::Flushed {
                        cur.end_offset = cur.start_offset.max(clamped_rec_end);
                        if clamped_rec_end > rec_start {
                            cur.first_timestamp_ms = eff_min_ts;
                            cur.max_timestamp_ms = eff_max_ts;
                        }
                    }
                    if cur.state == ExtentState::Mutable {
                        if cur.immutable_at_ms.is_none() {
                            cur.immutable_at_ms = Some(self.now_ms);
                        }
                        cur.state = ExtentState::Immutable;
                    }
                }
                None => {
                    entry.1 = Some(ExtentRecord {
                        stream_id,
                        extent_id: rec_eid,
                        epoch: expected_epoch,
                        start_offset: rec_start,
                        end_offset: clamped_rec_end,
                        first_timestamp_ms: eff_min_ts,
                        max_timestamp_ms: eff_max_ts,
                        state: ExtentState::Immutable,
                        s3_key: None,
                        created_at_ms: self.now_ms,
                        immutable_at_ms: Some(self.now_ms),
                        flushed_at_ms: None,
                    });
                }
            }
        }

        // Step 3a: Prune non-Flushed phantom/superseded extents in expected_epoch.
        for (_, cur_opt) in ext_map.values_mut() {
            if let Some(cur) = cur_opt.as_ref()
                && cur.epoch == expected_epoch
                && cur.state != ExtentState::Flushed
                && (cur.extent_id.0 > effective_sealed_eid.0
                    || cur.start_offset > effective_end_offset
                    || (cur.extent_id != effective_sealed_eid
                        && cur.start_offset == effective_end_offset))
            {
                *cur_opt = None;
            }
        }

        // Step 3b: Seal target extent_id at clamped_end (if Mutable or Immutable).
        if let Some((_, Some(cur))) = ext_map.get_mut(&extent_id.0)
            && matches!(cur.state, ExtentState::Mutable | ExtentState::Immutable)
        {
            let new_end = cur.start_offset.max(clamped_end);
            cur.state = ExtentState::Immutable;
            cur.end_offset = new_end;
            if new_end > cur.start_offset {
                cur.first_timestamp_ms = first_timestamp_ms;
                cur.max_timestamp_ms = max_timestamp_ms;
            }
            if cur.immutable_at_ms.is_none() {
                cur.immutable_at_ms = Some(self.now_ms);
            }
        }

        // Step 3c: Seal any remaining Mutable extents in expected_epoch and clamp all
        // non-Flushed extents in expected_epoch to <= effective_end_offset.
        for (_, cur_opt) in ext_map.values_mut() {
            if let Some(cur) = cur_opt.as_mut()
                && cur.epoch == expected_epoch
                && matches!(cur.state, ExtentState::Mutable | ExtentState::Immutable)
            {
                cur.state = ExtentState::Immutable;
                cur.end_offset = cur
                    .start_offset
                    .max(cur.end_offset.min(effective_end_offset));
                if cur.immutable_at_ms.is_none() {
                    cur.immutable_at_ms = Some(self.now_ms);
                }
            }
        }

        // Step 3d: Mark empty (0-record) sealed extents Flushed directly (s3_key = None).
        for (_, cur_opt) in ext_map.values_mut() {
            if let Some(cur) = cur_opt.as_mut()
                && cur.epoch == expected_epoch
                && cur.state == ExtentState::Immutable
                && cur.start_offset == cur.end_offset
            {
                cur.state = ExtentState::Flushed;
                if cur.flushed_at_ms.is_none() {
                    cur.flushed_at_ms = Some(self.now_ms);
                }
            }
        }

        let prev_start_offset = ext_map
            .get(&effective_sealed_eid.0)
            .and_then(|(_, cur)| cur.as_ref())
            .map_or(effective_end_offset, |e| e.start_offset)
            .min(effective_end_offset);

        let timestamp_floor_ms = ext_map
            .values()
            .filter_map(|(_, cur)| cur.as_ref())
            .filter(|e| matches!(e.state, ExtentState::Immutable | ExtentState::Flushed))
            .map(|e| e.max_timestamp_ms)
            .max()
            .unwrap_or(0);

        // Flush only changed/deleted extents into WriteBatch (avoid rewriting
        // untouched historical Flushed extents on every epoch seal).
        for (_, (old_opt, new_opt)) in ext_map {
            match (old_opt, new_opt) {
                (Some(old_ext), Some(new_ext)) if old_ext == new_ext => {}
                (old, Some(new_ext)) => self.put_extent(old.as_ref(), &new_ext, storage_class),
                (Some(old_ext), None) => self.delete_extent(&old_ext, storage_class),
                (None, None) => {}
            }
        }

        Ok((
            effective_sealed_eid,
            effective_end_offset,
            max_reconciled_eid,
            prev_start_offset,
            timestamp_floor_ms,
        ))
    }

    fn apply_producer_state_update(
        stream: &mut StreamRecord,
        mode: u8,
        bytes: Option<&[u8]>,
        effective_end_offset: u64,
    ) -> Result<(), String> {
        match mode {
            0 => Ok(()), // Preserve
            1 => {
                stream.producer_state = None;
                Ok(())
            }
            2 => {
                let truncated = match bytes {
                    Some(blob) if !blob.is_empty() => {
                        common::producer_state::truncate_producer_state_blob(
                            blob,
                            effective_end_offset,
                        )
                        .map_err(|e| {
                            format!(
                                "corrupt producer_state during epoch seal for stream {}: {e}",
                                stream.stream_id
                            )
                        })?
                        .map(|b| b.to_vec())
                    }
                    _ => None,
                };
                stream.producer_state = truncated;
                Ok(())
            }
            other => Err(format!("unknown producer_state_mode {other}")),
        }
    }
}

/// Apply one committed FlatBuffers `StampedCommand` into `batch`.
pub(super) fn apply_stamped_command(
    db: &DB,
    batch: &mut WriteBatch,
    cmd_bytes: &[u8],
    term: u64,
) -> RaftResponse {
    let stamped = match flatbuffers::root::<fb::StampedCommand>(cmd_bytes) {
        Ok(s) => s,
        Err(e) => return RaftResponse::ErrInternal(format!("decode StampedCommand: {e}")),
    };
    let now_ms = stamped.now_ms();
    let mut ctx = match ApplyCtx::load(db, batch, now_ms) {
        Ok(c) => c,
        Err(e) => return RaftResponse::ErrInternal(e),
    };
    let orig_counters = ctx.counters;

    let resp = match dispatch_command(&mut ctx, stamped, term) {
        Ok(r) => r,
        Err(e) => RaftResponse::ErrInternal(e),
    };
    if matches!(
        resp,
        RaftResponse::ErrInternal(_)
            | RaftResponse::ErrStreamAlreadyExists(_)
            | RaftResponse::ErrUnknownStream(_)
    ) {
        // Roll back any partial mutations queued in the WriteBatch so failed
        // commands have strict all-or-nothing transactional semantics matching MySQL.
        ctx.batch.clear();
        ctx.batch.put_cf(
            cf(db, CF_SM_METADATA),
            KEY_SM_COUNTERS,
            orig_counters.encode(),
        );
    } else {
        ctx.flush_meta();
    }
    resp
}

fn dispatch_command(
    ctx: &mut ApplyCtx<'_>,
    stamped: fb::StampedCommand<'_>,
    term: u64,
) -> Result<RaftResponse, String> {
    match stamped.payload_type() {
        fb::RaftCommandPayload::CmdCreateStream => {
            let cmd = stamped
                .payload_as_cmd_create_stream()
                .ok_or("missing CmdCreateStream")?;
            apply_create_stream(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdDeclareStream => {
            let cmd = stamped
                .payload_as_cmd_declare_stream()
                .ok_or("missing CmdDeclareStream")?;
            apply_declare_stream(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdCloseTopicCreates => {
            let cmd = stamped
                .payload_as_cmd_close_topic_creates()
                .ok_or("missing CmdCloseTopicCreates")?;
            apply_close_topic_creates(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdAllocateInitialExtent => {
            let cmd = stamped
                .payload_as_cmd_allocate_initial_extent()
                .ok_or("missing CmdAllocateInitialExtent")?;
            apply_allocate_initial_extent(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdDeleteStream => {
            let cmd = stamped
                .payload_as_cmd_delete_stream()
                .ok_or("missing CmdDeleteStream")?;
            apply_delete_stream(ctx, StreamId(cmd.stream_id()))
        }
        fb::RaftCommandPayload::CmdRegisterNode => {
            let cmd = stamped
                .payload_as_cmd_register_node()
                .ok_or("missing CmdRegisterNode")?;
            apply_register_node(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdHeartbeatNode => {
            let cmd = stamped
                .payload_as_cmd_heartbeat_node()
                .ok_or("missing CmdHeartbeatNode")?;
            apply_heartbeat_node(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdPersistNodeMetrics => {
            let cmd = stamped
                .payload_as_cmd_persist_node_metrics()
                .ok_or("missing CmdPersistNodeMetrics")?;
            apply_persist_node_metrics(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdMarkNodeDead => {
            let cmd = stamped
                .payload_as_cmd_mark_node_dead()
                .ok_or("missing CmdMarkNodeDead")?;
            apply_mark_node_dead(ctx, cmd.node_id().unwrap_or_default())
        }
        fb::RaftCommandPayload::CmdMarkNodeDraining => {
            let cmd = stamped
                .payload_as_cmd_mark_node_draining()
                .ok_or("missing CmdMarkNodeDraining")?;
            let mode = common::types::IsolateMode::from_u8(cmd.mode())
                .unwrap_or(common::types::IsolateMode::Planned);
            apply_mark_node_draining(ctx, cmd.node_id().unwrap_or_default(), mode)
        }
        fb::RaftCommandPayload::CmdMarkNodeAliveFromDraining => {
            let cmd = stamped
                .payload_as_cmd_mark_node_alive_from_draining()
                .ok_or("missing CmdMarkNodeAliveFromDraining")?;
            apply_mark_node_alive_from_draining(ctx, cmd.node_id().unwrap_or_default())
        }
        fb::RaftCommandPayload::CmdScheduleIntent => {
            let cmd = stamped
                .payload_as_cmd_schedule_intent()
                .ok_or("missing schedule intent")?;
            let f: crate::metadata::schedule::Fence =
                serde_json::from_slice(cmd.fence().ok_or("missing fence")?.bytes())
                    .map_err(|e| e.to_string())?;
            if f.intent.attempt_id == 0 {
                return Ok(RaftResponse::Bool(false));
            }
            let key = super::SCHEDULE_KEY;
            let cf = cf(ctx.db, CF_SM_METADATA);
            let existing: Option<Intent> = ctx
                .db
                .get_cf(cf, key)
                .map_err(|e| e.to_string())?
                .as_deref()
                .map(serde_json::from_slice)
                .transpose()
                .map_err(|e| e.to_string())?;
            let same_epoch = ctx
                .get_stream(StreamId(f.intent.stream))?
                .is_some_and(|s| s.epoch.0 == f.intent.epoch);
            let slot_matches = if cmd.clear() {
                existing.is_some_and(|e| e.attempt_id == f.intent.attempt_id)
            } else {
                existing.is_none()
            };
            let epoch_invalid = if cmd.clear() { same_epoch } else { !same_epoch };
            if f.generation != term || epoch_invalid || !slot_matches {
                return Ok(RaftResponse::Bool(false));
            }
            if cmd.clear() {
                ctx.batch.delete_cf(cf, key);
            } else {
                let bytes = serde_json::to_vec(&f.intent).map_err(|e| e.to_string())?;
                ctx.batch.put_cf(cf, key, bytes);
            }
            Ok(RaftResponse::Bool(true))
        }
        fb::RaftCommandPayload::CmdBumpEpochAndSealAllocate => {
            let cmd = stamped
                .payload_as_cmd_bump_epoch_and_seal_allocate()
                .ok_or("missing CmdBumpEpochAndSealAllocate")?;
            apply_bump_epoch_and_seal_allocate(ctx, cmd, term)
        }
        fb::RaftCommandPayload::CmdSealEpochOnly => {
            let cmd = stamped
                .payload_as_cmd_seal_epoch_only()
                .ok_or("missing CmdSealEpochOnly")?;
            apply_seal_epoch_only(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdRecordExtentSealed => {
            let cmd = stamped
                .payload_as_cmd_record_extent_sealed()
                .ok_or("missing CmdRecordExtentSealed")?;
            apply_record_extent_sealed(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdRecordExtentProgressBatch => {
            let cmd = stamped
                .payload_as_cmd_record_extent_progress_batch()
                .ok_or("missing CmdRecordExtentProgressBatch")?;
            apply_record_extent_progress_batch(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdRecordExtentFlushed => {
            let cmd = stamped
                .payload_as_cmd_record_extent_flushed()
                .ok_or("missing CmdRecordExtentFlushed")?;
            apply_record_extent_flushed(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdReconcileExtents => {
            let cmd = stamped
                .payload_as_cmd_reconcile_extents()
                .ok_or("missing CmdReconcileExtents")?;
            apply_reconcile_extents(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdPruneExpiredMetadata => {
            let cmd = stamped
                .payload_as_cmd_prune_expired_metadata()
                .ok_or("missing CmdPruneExpiredMetadata")?;
            apply_prune_expired_metadata(ctx, cmd.retention_secs(), cmd.batch_size())
        }
        fb::RaftCommandPayload::CmdRecordActivationFailure => {
            let cmd = stamped
                .payload_as_cmd_record_activation_failure()
                .ok_or("missing CmdRecordActivationFailure")?;
            apply_record_activation_failure(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdSupersedeActivation => {
            let cmd = stamped
                .payload_as_cmd_supersede_activation()
                .ok_or("missing CmdSupersedeActivation")?;
            apply_supersede_activation(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdMarkReadyIfCurrent => {
            let cmd = stamped
                .payload_as_cmd_mark_ready_if_current()
                .ok_or("missing CmdMarkReadyIfCurrent")?;
            apply_mark_ready_if_current(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdCompletePhase2 => {
            let cmd = stamped
                .payload_as_cmd_complete_phase_2()
                .ok_or("missing CmdCompletePhase2")?;
            apply_complete_phase2(ctx, cmd)
        }
        fb::RaftCommandPayload::CmdNotePhase2Failure => {
            let cmd = stamped
                .payload_as_cmd_note_phase_2_failure()
                .ok_or("missing CmdNotePhase2Failure")?;
            apply_note_phase2_failure(ctx, cmd)
        }
        other => Err(format!("unsupported RaftCommandPayload: {other:?}")),
    }
}

fn apply_create_stream(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdCreateStream<'_>,
) -> Result<RaftResponse, String> {
    let name = cmd.name().unwrap_or_default();
    let nodes: Vec<(String, u8)> = cmd
        .nodes()
        .map(|v| {
            v.iter()
                .map(|n| (n.addr().unwrap_or_default().to_string(), n.role()))
                .collect()
        })
        .unwrap_or_default();
    if nodes.is_empty() {
        return Ok(RaftResponse::ErrInternal(
            "create_stream_with_initial_extent: empty node list".to_string(),
        ));
    }

    if ctx
        .db
        .get_cf(cf(ctx.db, CF_STREAM_NAMES), name.as_bytes())
        .map_err(|e| format!("check stream name: {e}"))?
        .is_some()
    {
        return Ok(RaftResponse::ErrStreamAlreadyExists(name.to_string()));
    }

    let stream_id = StreamId(ctx.counters.next_stream_id);
    ctx.counters.next_stream_id += 1;
    let initial_extent_id = ExtentId(1);
    let epoch = Epoch(cmd.epoch());
    let storage_class = StorageClass::from_u8(cmd.storage_class()).unwrap_or(StorageClass::S3);
    let timestamp_type =
        TimestampType::from_u8(cmd.timestamp_type()).unwrap_or(TimestampType::LogAppendTime);

    let stream = StreamRecord {
        stream_id,
        stream_name: name.to_string(),
        replication_factor: cmd.replication_factor(),
        min_extent_capacity: cmd.min_capacity(),
        max_extent_capacity: cmd.max_capacity(),
        extent_growth_factor: cmd.scale_factor(),
        cache_extents: cmd.cache(),
        enable_extent_pool: cmd.enable_extent_pool(),
        storage_class,
        timestamp_type,
        epoch,
        trim_offset: 0,
        next_extent_id: 1,
        producer_state: None,
        created_at_ms: ctx.now_ms,
        updated_at_ms: ctx.now_ms,
        writer_token: cmd.writer_token(),
        wal_data_loss: false,
        last_fenced_prev_epoch: 0,
        last_fenced_sealed_epoch: 0,
        last_fenced_committed_end: 0,
        topic_token: None,
    };
    ctx.put_stream(&stream, true);

    let ext = ExtentRecord {
        stream_id,
        extent_id: initial_extent_id,
        epoch,
        start_offset: cmd.start_offset(),
        end_offset: cmd.start_offset(),
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        state: ExtentState::Mutable,
        s3_key: None,
        created_at_ms: ctx.now_ms,
        immutable_at_ms: None,
        flushed_at_ms: None,
    };
    ctx.put_extent(None, &ext, storage_class);
    ctx.put_replicas(stream_id, epoch, &nodes, false)?;
    let initial_activation = if cmd.initial_ready() {
        ActivationState::Ready
    } else {
        ActivationState::Pending
    };
    let spec = TransitionSpec {
        stream_id,
        epoch,
        kind: TransitionKind::Advance,
        prev: None,
        new_extent_id: Some(initial_extent_id),
        activation: initial_activation,
        phase2: Phase2State::NotApplicable,
        actor: "create_stream",
    };
    let inserted = ctx.insert_transition(&spec)?;
    let transition =
        inserted.map(|rec| Box::new(EpochTransitionRowWire::from(rec.to_row(ctx.now_ms))));

    Ok(RaftResponse::StreamCreated {
        stream_id: stream_id.0,
        extent_id: initial_extent_id.0,
        transition,
    })
}

fn delete_stream_rows(ctx: &mut ApplyCtx<'_>, sid: StreamId) -> Result<bool, String> {
    let Some(stream) = ctx.get_stream(sid)? else {
        return Ok(false);
    };

    // Delete events
    let ev_prefix = stream_key(sid);
    let iter = ctx.db.iterator_cf(
        cf(ctx.db, CF_TRANSITION_EVENTS),
        IteratorMode::From(&ev_prefix, Direction::Forward),
    );
    for item in iter {
        let (k, _) = item.map_err(|e| format!("scan events for delete: {e}"))?;
        if !k.starts_with(&ev_prefix) {
            break;
        }
        ctx.batch.delete_cf(cf(ctx.db, CF_TRANSITION_EVENTS), k);
    }

    // Delete transitions (+ non-terminal index)
    for t in ctx.list_stream_transitions(sid)? {
        if !t.is_terminal() {
            ctx.batch.delete_cf(
                cf(ctx.db, CF_TRANSITIONS_NON_TERMINAL),
                transition_non_terminal_key(t.updated_at_ms, t.stream_id, t.epoch, t.kind),
            );
        }
        ctx.batch.delete_cf(
            cf(ctx.db, CF_TRANSITIONS),
            transition_key(t.stream_id, t.epoch, t.kind),
        );
    }

    // Delete replicas
    let rep_prefix = replica_stream_prefix(sid);
    let iter = ctx.db.iterator_cf(
        cf(ctx.db, CF_REPLICAS),
        IteratorMode::From(&rep_prefix, Direction::Forward),
    );
    for item in iter {
        let (k, _) = item.map_err(|e| format!("scan replicas for delete: {e}"))?;
        if !k.starts_with(&rep_prefix) {
            break;
        }
        ctx.batch.delete_cf(cf(ctx.db, CF_REPLICAS), k);
    }

    // Delete extents (+ hot + gc_expiry + inventory)
    for ext in ctx.list_stream_extents(sid)? {
        ctx.delete_extent(&ext, stream.storage_class);
    }

    ctx.batch
        .delete_cf(cf(ctx.db, CF_STREAM_NAMES), stream.stream_name.as_bytes());
    ctx.batch.delete_cf(cf(ctx.db, CF_STREAMS), stream_key(sid));
    ctx.inventory.streams_total = ctx.inventory.streams_total.saturating_sub(1);

    Ok(true)
}

fn apply_declare_stream(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdDeclareStream<'_>,
) -> Result<RaftResponse, String> {
    let name = cmd.name().unwrap_or_default();
    let topic_token = cmd.topic_namespace_id().and_then(|ns| {
        let arr: [u8; 16] = ns.bytes().try_into().ok()?;
        let seq = cmd.topic_provision_seq();
        (seq > 0).then_some(common::topic_fence::TopicCreateToken {
            namespace_id: arr,
            provision_seq: seq,
        })
    });
    if common::topic_fence::is_topic_stream_name(name) {
        let Some(tok) = topic_token else {
            return Ok(RaftResponse::ErrInternal(
                "reserved t/ stream creation requires a topic provisioning token".to_string(),
            ));
        };
        let fk = super::schema::topic_fence_key(&tok.namespace_id);
        if let Some(raw) = ctx
            .db
            .get_cf(cf(ctx.db, CF_SM_METADATA), &fk)
            .map_err(|e| format!("read topic_fence: {e}"))?
        {
            let set: common::topic_fence::ClosedSeqSet =
                serde_json::from_slice(&raw).map_err(|e| format!("decode topic_fence: {e}"))?;
            if set.contains(tok.provision_seq) {
                return Ok(RaftResponse::ErrInternal(format!(
                    "topic provisioning token {} is closed",
                    tok.provision_seq
                )));
            }
        }
    }

    if ctx
        .db
        .get_cf(cf(ctx.db, CF_STREAM_NAMES), name.as_bytes())
        .map_err(|e| format!("check stream name: {e}"))?
        .is_some()
    {
        return Ok(RaftResponse::ErrStreamAlreadyExists(name.to_string()));
    }

    let stream_id = StreamId(ctx.counters.next_stream_id);
    ctx.counters.next_stream_id += 1;
    let storage_class = StorageClass::from_u8(cmd.storage_class()).unwrap_or(StorageClass::S3);
    let timestamp_type =
        TimestampType::from_u8(cmd.timestamp_type()).unwrap_or(TimestampType::LogAppendTime);

    let stream = StreamRecord {
        stream_id,
        stream_name: name.to_string(),
        replication_factor: cmd.replication_factor(),
        min_extent_capacity: cmd.min_capacity(),
        max_extent_capacity: cmd.max_capacity(),
        extent_growth_factor: cmd.scale_factor(),
        cache_extents: cmd.cache(),
        enable_extent_pool: cmd.enable_extent_pool(),
        storage_class,
        timestamp_type,
        epoch: Epoch(0),
        trim_offset: 0,
        next_extent_id: 0,
        producer_state: None,
        created_at_ms: ctx.now_ms,
        updated_at_ms: ctx.now_ms,
        writer_token: cmd.writer_token(),
        wal_data_loss: false,
        last_fenced_prev_epoch: 0,
        last_fenced_sealed_epoch: 0,
        last_fenced_committed_end: 0,
        topic_token,
    };
    ctx.put_stream(&stream, true);

    let spec = TransitionSpec {
        stream_id,
        epoch: Epoch(0),
        kind: TransitionKind::Advance,
        prev: None,
        new_extent_id: None,
        activation: ActivationState::Pending,
        phase2: Phase2State::NotApplicable,
        actor: "create_stream",
    };
    let inserted = ctx
        .insert_transition(&spec)?
        .ok_or("failed to insert Epoch(0) initial Advance transition")?;

    Ok(RaftResponse::StreamDeclared {
        stream_id: stream_id.0,
        transition: Box::new(EpochTransitionRowWire::from(inserted.to_row(ctx.now_ms))),
    })
}

fn apply_close_topic_creates(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdCloseTopicCreates<'_>,
) -> Result<RaftResponse, String> {
    let ns_bytes = cmd.namespace_id().map(|v| v.bytes()).unwrap_or_default();
    let ns: [u8; 16] = ns_bytes
        .try_into()
        .map_err(|_| "CmdCloseTopicCreates.namespace_id must be 16 bytes".to_string())?;
    let seq = cmd.provision_seq();
    if seq == 0 {
        return Ok(RaftResponse::ErrInternal(
            "provision_seq must be >= 1".to_string(),
        ));
    }
    let fk = super::schema::topic_fence_key(&ns);
    let mut set: common::topic_fence::ClosedSeqSet = match ctx
        .db
        .get_cf(cf(ctx.db, CF_SM_METADATA), &fk)
        .map_err(|e| format!("read topic_fence: {e}"))?
    {
        Some(raw) => {
            serde_json::from_slice(&raw).map_err(|e| format!("decode topic_fence: {e}"))?
        }
        None => common::topic_fence::ClosedSeqSet::default(),
    };
    if set.insert(seq) {
        let encoded = serde_json::to_vec(&set).map_err(|e| format!("encode topic_fence: {e}"))?;
        ctx.batch.put_cf(cf(ctx.db, CF_SM_METADATA), fk, encoded);
    }
    Ok(RaftResponse::Unit)
}

fn apply_allocate_initial_extent(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdAllocateInitialExtent<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let nodes: Vec<(String, u8)> = cmd
        .nodes()
        .map(|v| {
            v.iter()
                .map(|n| (n.addr().unwrap_or_default().to_string(), n.role()))
                .collect()
        })
        .unwrap_or_default();
    if nodes.is_empty() {
        return Ok(RaftResponse::ErrInternal(
            "allocate_initial_extent: empty node list".to_string(),
        ));
    }

    let Some(mut stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::ErrUnknownStream(sid.0));
    };
    if stream.epoch != Epoch(0) {
        return Ok(RaftResponse::InitialExtentAllocated(
            InitialExtentAllocationWire::AlreadyAllocated {
                current_epoch: stream.epoch.0,
            },
        ));
    }

    if let Some(old) = ctx.get_transition(sid, Epoch(0), TransitionKind::Advance)? {
        if old.activation != ActivationState::Pending || old.new_extent_id.is_some() {
            return Ok(RaftResponse::InitialExtentAllocated(
                InitialExtentAllocationWire::AlreadyAllocated {
                    current_epoch: stream.epoch.0,
                },
            ));
        }
        let cas = ActivationCas {
            to: ActivationState::Superseded,
            owner: Some(None),
            last_error: None,
            register_attempt_inc: 0,
            reason: "initial_extent_allocated",
            actor: "allocate_initial_extent",
        };
        let _ = ctx.apply_activation_cas(&old, &cas);
    }

    let new_epoch = Epoch(1);
    let initial_extent_id = ExtentId(1);
    stream.epoch = new_epoch;
    stream.next_extent_id = 1;
    stream.updated_at_ms = ctx.now_ms;
    ctx.put_stream(&stream, false);

    let ext = ExtentRecord {
        stream_id: sid,
        extent_id: initial_extent_id,
        epoch: new_epoch,
        start_offset: 0,
        end_offset: 0,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        state: ExtentState::Mutable,
        s3_key: None,
        created_at_ms: ctx.now_ms,
        immutable_at_ms: None,
        flushed_at_ms: None,
    };
    ctx.put_extent(None, &ext, stream.storage_class);
    ctx.put_replicas(sid, new_epoch, &nodes, true)?;

    let spec = TransitionSpec {
        stream_id: sid,
        epoch: new_epoch,
        kind: TransitionKind::Advance,
        prev: None,
        new_extent_id: Some(initial_extent_id),
        activation: ActivationState::Pending,
        phase2: Phase2State::NotApplicable,
        actor: "allocate_initial_extent",
    };
    let inserted = ctx
        .insert_transition(&spec)?
        .ok_or("failed to insert Epoch(1) initial Advance transition")?;

    Ok(RaftResponse::InitialExtentAllocated(
        InitialExtentAllocationWire::Allocated {
            epoch: new_epoch.0,
            extent_id: initial_extent_id.0,
            allocated: Box::new(AllocatedTransitionWire {
                transition: EpochTransitionRowWire::from(inserted.to_row(ctx.now_ms)),
                timestamp_floor_ms: 0,
                trim_offset: stream.trim_offset,
                producer_state: stream.producer_state.clone().filter(|v| !v.is_empty()),
                writer_token: stream.writer_token,
            }),
        },
    ))
}

fn apply_delete_stream(ctx: &mut ApplyCtx<'_>, sid: StreamId) -> Result<RaftResponse, String> {
    let _ = delete_stream_rows(ctx, sid)?;
    Ok(RaftResponse::Unit)
}

fn apply_register_node(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdRegisterNode<'_>,
) -> Result<RaftResponse, String> {
    let node_id = cmd.node_id().unwrap_or_default();
    let addr = cmd.addr().unwrap_or_default();
    let az = cmd.availability_zone().unwrap_or_default();
    let pg = cmd.placement_group().unwrap_or_default();
    let inc = cmd.incarnation_id();

    // Mark any other Alive/Draining node_id sharing this exact addr as Dead.
    for mut peer in ctx.get_all_nodes()? {
        if peer.addr == addr
            && peer.node_id != node_id
            && matches!(peer.state, NodeState::Alive | NodeState::Draining)
        {
            let prev = peer.state;
            peer.state = NodeState::Dead;
            peer.drain_mode = None;
            ctx.put_node(Some(prev), &peer);
        }
    }

    let existing = ctx.get_node(node_id)?;
    let (old_state, new_state, drain_mode) = match &existing {
        Some(prev) => {
            let preserved_draining = prev.state == NodeState::Draining
                && prev.incarnation_id != 0
                && prev.incarnation_id == inc;
            if preserved_draining {
                (Some(prev.state), NodeState::Draining, prev.drain_mode)
            } else {
                (Some(prev.state), NodeState::Alive, None)
            }
        }
        None => (None, NodeState::Alive, None),
    };

    let node = NodeRecord {
        node_id: node_id.to_string(),
        addr: addr.to_string(),
        heartbeat_interval_ms: cmd.heartbeat_interval_ms() as i32,
        last_heartbeat_ms: ctx.now_ms,
        state: new_state,
        drain_mode,
        availability_zone: az.to_string(),
        placement_group: pg.to_string(),
        incarnation_id: inc,
        journal_enabled: cmd.journal_enabled(),
    };
    ctx.put_node(old_state, &node);
    Ok(RaftResponse::Unit)
}

fn apply_heartbeat_node(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdHeartbeatNode<'_>,
) -> Result<RaftResponse, String> {
    let node_id = cmd.node_id().unwrap_or_default();
    if let Some(mut node) = ctx.get_node(node_id)? {
        let old_state = node.state;
        match node.state {
            NodeState::Alive | NodeState::Draining => {
                node.last_heartbeat_ms = ctx.now_ms;
                ctx.put_node(Some(old_state), &node);
            }
            NodeState::Dead => {
                let active_peer_exists = ctx.get_all_nodes()?.into_iter().any(|p| {
                    p.node_id != node_id
                        && p.addr == node.addr
                        && matches!(p.state, NodeState::Alive | NodeState::Draining)
                });
                if !active_peer_exists {
                    node.state = NodeState::Alive;
                    node.last_heartbeat_ms = ctx.now_ms;
                    ctx.put_node(Some(old_state), &node);
                }
            }
            NodeState::Unspecified => {}
        }
    }

    if cmd.has_metrics() {
        let m = NodeMetricsRecord {
            node_id: node_id.to_string(),
            metrics: NodeMetrics {
                available_memory_bytes: cmd.available_memory_bytes(),
                total_memory_bytes: cmd.total_memory_bytes(),
                appends_per_sec: cmd.appends_per_sec(),
                active_extent_count: cmd.active_extent_count(),
                bytes_written_per_sec: cmd.bytes_written_per_sec(),
            },
            updated_at_ms: ctx.now_ms,
        };
        ctx.batch
            .put_cf(cf(ctx.db, CF_NODE_METRICS), node_id.as_bytes(), m.encode());
    }
    Ok(RaftResponse::Unit)
}

fn apply_persist_node_metrics(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdPersistNodeMetrics<'_>,
) -> Result<RaftResponse, String> {
    let node_id = cmd.node_id().unwrap_or_default();
    let m = NodeMetricsRecord {
        node_id: node_id.to_string(),
        metrics: NodeMetrics {
            available_memory_bytes: cmd.available_memory_bytes(),
            total_memory_bytes: cmd.total_memory_bytes(),
            appends_per_sec: cmd.appends_per_sec(),
            active_extent_count: cmd.active_extent_count(),
            bytes_written_per_sec: cmd.bytes_written_per_sec(),
        },
        updated_at_ms: ctx.now_ms,
    };
    ctx.batch
        .put_cf(cf(ctx.db, CF_NODE_METRICS), node_id.as_bytes(), m.encode());
    Ok(RaftResponse::Unit)
}

fn apply_mark_node_dead(ctx: &mut ApplyCtx<'_>, node_id: &str) -> Result<RaftResponse, String> {
    if let Some(mut node) = ctx.get_node(node_id)? {
        let prev = node.state;
        node.state = NodeState::Dead;
        node.drain_mode = None;
        ctx.put_node(Some(prev), &node);
    }
    Ok(RaftResponse::Unit)
}

fn apply_mark_node_draining(
    ctx: &mut ApplyCtx<'_>,
    node_id: &str,
    mode: common::types::IsolateMode,
) -> Result<RaftResponse, String> {
    let Some(mut node) = ctx.get_node(node_id)? else {
        return Ok(RaftResponse::ErrInternal(format!(
            "extent node '{node_id}' not found"
        )));
    };
    match node.state {
        NodeState::Alive | NodeState::Draining => {
            let prev = node.state;
            node.state = NodeState::Draining;
            node.drain_mode = Some(mode);
            ctx.put_node(Some(prev), &node);
            Ok(RaftResponse::Node(Box::new(NodeRowWire::from(
                node.to_node_row(),
            ))))
        }
        other => Ok(RaftResponse::ErrInternal(format!(
            "cannot isolate node '{node_id}' in state {other} (expected Alive or Draining)"
        ))),
    }
}

fn apply_mark_node_alive_from_draining(
    ctx: &mut ApplyCtx<'_>,
    node_id: &str,
) -> Result<RaftResponse, String> {
    let Some(mut node) = ctx.get_node(node_id)? else {
        return Ok(RaftResponse::ErrInternal(format!(
            "extent node '{node_id}' not found"
        )));
    };
    match node.state {
        NodeState::Alive => Ok(RaftResponse::Node(Box::new(NodeRowWire::from(
            node.to_node_row(),
        )))),
        NodeState::Draining => {
            let peer_conflict = ctx.get_all_nodes()?.into_iter().any(|p| {
                p.node_id != node_id
                    && p.addr == node.addr
                    && matches!(p.state, NodeState::Alive | NodeState::Draining)
            });
            if peer_conflict {
                return Ok(RaftResponse::ErrInternal(format!(
                    "cannot unisolate node '{node_id}': another active node already owns addr {}",
                    node.addr
                )));
            }
            node.state = NodeState::Alive;
            node.drain_mode = None;
            node.last_heartbeat_ms = ctx.now_ms;
            ctx.put_node(Some(NodeState::Draining), &node);
            Ok(RaftResponse::Node(Box::new(NodeRowWire::from(
                node.to_node_row(),
            ))))
        }
        other => Ok(RaftResponse::ErrInternal(format!(
            "cannot unisolate node '{node_id}' in state {other} (expected Draining or Alive)"
        ))),
    }
}

fn apply_bump_epoch_and_seal_allocate(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdBumpEpochAndSealAllocate<'_>,
    term: u64,
) -> Result<RaftResponse, String> {
    let nodes: Vec<(String, u8)> = cmd
        .nodes()
        .map(|v| {
            v.iter()
                .map(|n| (n.addr().unwrap_or_default().to_string(), n.role()))
                .collect()
        })
        .unwrap_or_default();
    if nodes.is_empty() {
        return Ok(RaftResponse::ErrInternal(
            "bump_epoch_and_seal_allocate: empty node list".to_string(),
        ));
    }

    let sid = StreamId(cmd.stream_id());
    let expected_epoch = Epoch(cmd.expected_epoch());
    let Some(mut stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::ErrInternal(format!("stream {sid} not found")));
    };

    if stream.epoch != expected_epoch {
        let primary_addr = ctx.find_primary_addr(sid, stream.epoch)?;
        return Ok(RaftResponse::EpochSeal(
            EpochSealResultWire::EpochAlreadyAdvanced {
                current_epoch: stream.epoch.0,
                primary_addr,
            },
        ));
    }
    let wal_writer_token = cmd.wal_writer_token();
    if wal_writer_token > 0 {
        if stream.writer_token == 0 {
            return Ok(RaftResponse::ErrInternal(format!(
                "stream {sid} is not a managed WAL stream"
            )));
        }
        if stream.wal_data_loss {
            return Ok(RaftResponse::ErrInternal(format!(
                "managed WAL stream {sid} has recorded data loss"
            )));
        }
        if wal_writer_token <= stream.writer_token {
            return Ok(RaftResponse::ErrWriterFenced {
                stream_id: sid.0,
                message: format!(
                    "stale writer token {wal_writer_token} <= current {}",
                    stream.writer_token
                ),
            });
        }
    }

    let mut schedule_attempt_id: Option<u64> = None;
    if let Some(raw) = cmd.schedule_guard() {
        let g: crate::metadata::schedule::CommitGuard =
            serde_json::from_slice(raw.bytes()).map_err(|e| e.to_string())?;
        schedule_attempt_id = Some(g.fence.intent.attempt_id);
        let marker: Option<Intent> = ctx
            .db
            .get_cf(cf(ctx.db, CF_SM_METADATA), super::SCHEDULE_KEY)
            .map_err(|e| e.to_string())?
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()
            .map_err(|e| e.to_string())?;
        if g.fence.generation != term
            || !g.matches(sid.0, expected_epoch.0, &nodes)
            || !marker.is_some_and(|m| {
                m.attempt_id == g.fence.intent.attempt_id
                    && m.stream == sid.0
                    && m.epoch == expected_epoch.0
            })
        {
            return Err(format!(
                "{} stale scheduled epoch",
                crate::metadata::schedule::SCHEDULE_GUARD_ERR_PREFIX
            ));
        }
        for m in &g.members {
            if !ctx.get_node(&m.id)?.is_some_and(|n| {
                let threshold_ms = ((n.heartbeat_interval_ms.max(0) as u64) * 3) / 2;
                n.addr == m.addr
                    && n.incarnation_id == m.incarnation
                    && n.state == NodeState::Alive
                    && ctx.now_ms.saturating_sub(n.last_heartbeat_ms) <= threshold_ms
            }) {
                return Err(format!(
                    "{} scheduled target changed",
                    crate::metadata::schedule::SCHEDULE_GUARD_ERR_PREFIX
                ));
            }
        }
    }
    let old_advance = if cmd.require_unready() {
        let adv = ctx.get_transition(sid, expected_epoch, TransitionKind::Advance)?;
        let unready = adv
            .as_ref()
            .is_some_and(|t| t.activation == ActivationState::Pending);
        if !unready {
            return Ok(RaftResponse::EpochSeal(
                EpochSealResultWire::ExtentAlreadyReady,
            ));
        }
        adv
    } else {
        None
    };

    let reconciled: Vec<(ExtentId, u64, u64, u64, u64)> = cmd
        .reconciled_extents()
        .map(|v| {
            v.iter()
                .map(|r| {
                    (
                        ExtentId(r.extent_id()),
                        r.start_offset(),
                        r.end_offset(),
                        r.first_timestamp_ms(),
                        r.max_timestamp_ms(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    let target = RaftSealTarget {
        extent_id: ExtentId(cmd.extent_id()),
        end_offset: cmd.end_offset(),
        first_timestamp_ms: cmd.first_timestamp_ms(),
        max_timestamp_ms: cmd.max_timestamp_ms(),
        reconciled_extents: &reconciled,
    };
    let (
        effective_sealed_eid,
        effective_end_offset,
        max_reconciled_eid,
        prev_start_offset,
        timestamp_floor_ms,
    ) = ctx.seal_epoch_extents(
        sid,
        stream.storage_class,
        expected_epoch,
        stream.trim_offset,
        &target,
    )?;

    if let Err(msg) = ApplyCtx::apply_producer_state_update(
        &mut stream,
        cmd.producer_state_mode(),
        cmd.producer_state().map(|v| v.bytes()),
        effective_end_offset,
    ) {
        return Ok(RaftResponse::ErrInternal(msg));
    }

    let new_epoch = Epoch(expected_epoch.0 + 1);
    stream.epoch = new_epoch;
    if wal_writer_token > 0 {
        stream.writer_token = wal_writer_token;
        stream.last_fenced_prev_epoch = expected_epoch.0;
        stream.last_fenced_sealed_epoch = new_epoch.0;
        stream.last_fenced_committed_end = effective_end_offset;
    }
    if cmd.wal_mark_data_loss() && stream.writer_token > 0 {
        stream.wal_data_loss = true;
    }
    stream.next_extent_id = stream.next_extent_id.max(max_reconciled_eid) + 1;
    stream.updated_at_ms = ctx.now_ms;
    let new_extent_id = ExtentId(stream.next_extent_id);

    let successor = ExtentRecord {
        stream_id: sid,
        extent_id: new_extent_id,
        epoch: new_epoch,
        start_offset: effective_end_offset,
        end_offset: effective_end_offset,
        first_timestamp_ms: 0,
        max_timestamp_ms: 0,
        state: ExtentState::Mutable,
        s3_key: None,
        created_at_ms: ctx.now_ms,
        immutable_at_ms: None,
        flushed_at_ms: None,
    };
    ctx.put_extent(None, &successor, stream.storage_class);
    ctx.advance_memory_trim(&mut stream)?;
    ctx.put_stream(&stream, false);
    ctx.put_replicas(sid, new_epoch, &nodes, true)?;

    if let Some(old) = old_advance {
        let cas = ActivationCas {
            to: ActivationState::Superseded,
            owner: Some(None),
            last_error: None,
            register_attempt_inc: 0,
            reason: "replaced_unready",
            actor: "bump_epoch_if_unready",
        };
        let _ = ctx.apply_activation_cas(&old, &cas);
    }

    let initial_activation = if cmd.initial_ready() {
        ActivationState::Ready
    } else {
        ActivationState::Pending
    };
    let transition_actor = match schedule_attempt_id {
        Some(attempt_id) => format!("schedule:{attempt_id}"),
        None => "bump_epoch_and_seal_allocate".to_owned(),
    };
    let spec = TransitionSpec {
        stream_id: sid,
        epoch: new_epoch,
        kind: TransitionKind::Advance,
        prev: Some((
            effective_sealed_eid,
            prev_start_offset,
            effective_end_offset,
        )),
        new_extent_id: Some(new_extent_id),
        activation: initial_activation,
        phase2: Phase2State::Pending,
        actor: &transition_actor,
    };
    let inserted = ctx.insert_transition(&spec)?;
    let allocated = inserted.map(|rec| {
        Box::new(AllocatedTransitionWire {
            transition: EpochTransitionRowWire::from(rec.to_row(ctx.now_ms)),
            timestamp_floor_ms,
            trim_offset: stream.trim_offset,
            producer_state: stream.producer_state.clone().filter(|v| !v.is_empty()),
            writer_token: stream.writer_token,
        })
    });

    Ok(RaftResponse::EpochSeal(EpochSealResultWire::Sealed {
        new_epoch: new_epoch.0,
        new_extent_id: new_extent_id.0,
        effective_sealed_extent_id: effective_sealed_eid.0,
        effective_end_offset,
        allocated,
    }))
}

fn apply_seal_epoch_only(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdSealEpochOnly<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let expected_epoch = Epoch(cmd.expected_epoch());
    let Some(mut stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::ErrUnknownStream(sid.0));
    };
    if stream.epoch != expected_epoch {
        return Ok(RaftResponse::SealEpochOnly(None));
    }

    let reconciled: Vec<(ExtentId, u64, u64, u64, u64)> = cmd
        .reconciled_extents()
        .map(|v| {
            v.iter()
                .map(|r| {
                    (
                        ExtentId(r.extent_id()),
                        r.start_offset(),
                        r.end_offset(),
                        r.first_timestamp_ms(),
                        r.max_timestamp_ms(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();

    let target = RaftSealTarget {
        extent_id: ExtentId(cmd.sealed_extent_id()),
        end_offset: cmd.end_offset(),
        first_timestamp_ms: cmd.first_timestamp_ms(),
        max_timestamp_ms: cmd.max_timestamp_ms(),
        reconciled_extents: &reconciled,
    };
    let (effective_sealed_eid, effective_end_offset, _max_reconciled, prev_start_offset, _ts_floor) =
        ctx.seal_epoch_extents(
            sid,
            stream.storage_class,
            expected_epoch,
            stream.trim_offset,
            &target,
        )?;

    if let Err(msg) = ApplyCtx::apply_producer_state_update(
        &mut stream,
        cmd.producer_state_mode(),
        cmd.producer_state().map(|v| v.bytes()),
        effective_end_offset,
    ) {
        return Ok(RaftResponse::ErrInternal(msg));
    }
    ctx.advance_memory_trim(&mut stream)?;
    stream.updated_at_ms = ctx.now_ms;
    ctx.put_stream(&stream, false);

    let spec = TransitionSpec {
        stream_id: sid,
        epoch: expected_epoch,
        kind: TransitionKind::SealOnly,
        prev: Some((
            effective_sealed_eid,
            prev_start_offset,
            effective_end_offset,
        )),
        new_extent_id: None,
        activation: ActivationState::NotApplicable,
        phase2: Phase2State::Pending,
        actor: "seal_epoch_only",
    };
    ctx.insert_transition(&spec)?;

    Ok(RaftResponse::SealEpochOnly(Some((
        effective_sealed_eid.0,
        effective_end_offset,
    ))))
}

fn apply_record_extent_sealed(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdRecordExtentSealed<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(mut stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::ErrUnknownStream(sid.0));
    };
    if stream.epoch != epoch {
        return Ok(RaftResponse::Bool(false));
    }

    let sealed_eid = ExtentId(cmd.sealed_extent_id());
    let start_offset = cmd.start_offset();
    let end_offset = cmd.end_offset();
    let (eff_min_ts, eff_max_ts) = if end_offset > start_offset {
        (cmd.first_timestamp_ms(), cmd.max_timestamp_ms())
    } else {
        (0, 0)
    };

    let existing_sealed = ctx.get_extent(sid, sealed_eid)?;
    let updated_sealed = match &existing_sealed {
        Some(old) => {
            let mut cur = old.clone();
            cur.start_offset = start_offset;
            if cur.state != ExtentState::Flushed {
                cur.end_offset = end_offset;
                if end_offset > start_offset {
                    cur.first_timestamp_ms = eff_min_ts;
                    cur.max_timestamp_ms = eff_max_ts;
                }
            }
            if cur.immutable_at_ms.is_none() {
                cur.immutable_at_ms = Some(ctx.now_ms);
            }
            if cur.state == ExtentState::Mutable {
                cur.state = ExtentState::Immutable;
            }
            cur
        }
        None => ExtentRecord {
            stream_id: sid,
            extent_id: sealed_eid,
            epoch,
            start_offset,
            end_offset,
            first_timestamp_ms: eff_min_ts,
            max_timestamp_ms: eff_max_ts,
            state: ExtentState::Immutable,
            s3_key: None,
            created_at_ms: ctx.now_ms,
            immutable_at_ms: Some(ctx.now_ms),
            flushed_at_ms: None,
        },
    };
    ctx.put_extent(
        existing_sealed.as_ref(),
        &updated_sealed,
        stream.storage_class,
    );

    let new_eid = ExtentId(cmd.new_extent_id());
    let mut stream_dirty = false;
    if new_eid.0 > 0 {
        if ctx.get_extent(sid, new_eid)?.is_none() && new_eid != sealed_eid {
            let successor = ExtentRecord {
                stream_id: sid,
                extent_id: new_eid,
                epoch,
                start_offset: end_offset,
                end_offset,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                state: ExtentState::Mutable,
                s3_key: None,
                created_at_ms: ctx.now_ms,
                immutable_at_ms: None,
                flushed_at_ms: None,
            };
            ctx.put_extent(None, &successor, stream.storage_class);
        }
        let min_next = new_eid.0 + 1;
        if min_next > stream.next_extent_id {
            stream.next_extent_id = min_next;
            stream_dirty = true;
        }
    }

    if cmd.has_producer_state()
        && let Some(ps) = cmd.producer_state()
        && !ps.bytes().is_empty()
    {
        stream.producer_state = Some(ps.bytes().to_vec());
        stream_dirty = true;
    }

    if ctx.advance_memory_trim(&mut stream)? || stream_dirty {
        stream.updated_at_ms = ctx.now_ms;
        ctx.put_stream(&stream, false);
    }

    Ok(RaftResponse::Bool(true))
}

fn apply_record_extent_progress_batch(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdRecordExtentProgressBatch<'_>,
) -> Result<RaftResponse, String> {
    let Some(entries) = cmd.entries() else {
        return Ok(RaftResponse::Unit);
    };
    // Deduplicate by `(stream_id, extent_id, epoch)` keeping max `current_offset`
    // so duplicate entries in one batch never regress `end_offset` or double-write.
    let mut grouped: BTreeMap<(u32, u32), Vec<(Epoch, u64)>> = BTreeMap::new();
    for e in entries.iter() {
        grouped
            .entry((e.stream_id(), e.extent_id()))
            .or_default()
            .push((Epoch(e.epoch()), e.current_offset()));
    }
    for ((sid_raw, eid_raw), updates) in grouped {
        let sid = StreamId(sid_raw);
        let eid = ExtentId(eid_raw);
        let Some(old) = ctx.get_extent(sid, eid)? else {
            continue;
        };
        if old.state != ExtentState::Mutable {
            continue;
        }
        let best_offset = updates
            .into_iter()
            .filter(|(ep, _)| *ep == old.epoch)
            .map(|(_, off)| off)
            .max()
            .unwrap_or(0);
        if best_offset > old.end_offset {
            let storage_class = ctx
                .get_stream(sid)?
                .map_or(StorageClass::S3, |s| s.storage_class);
            let mut updated = old.clone();
            updated.end_offset = best_offset;
            ctx.put_extent(Some(&old), &updated, storage_class);
        }
    }
    Ok(RaftResponse::Unit)
}

fn apply_record_extent_flushed(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdRecordExtentFlushed<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let eid = ExtentId(cmd.extent_id());
    let start_offset = cmd.start_offset();
    let end_offset = cmd.end_offset();
    let s3_key = cmd.s3_key().unwrap_or_default();

    let Some(stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::ErrUnknownStream(sid.0));
    };
    let Some(old) = ctx.get_extent(sid, eid)? else {
        return Ok(RaftResponse::Bool(false));
    };

    if old.epoch != epoch || old.start_offset != start_offset || old.end_offset != end_offset {
        return Ok(RaftResponse::Bool(false));
    }

    let is_non_empty = end_offset > start_offset;
    match old.state {
        ExtentState::Immutable => {
            let mut updated = old.clone();
            updated.state = ExtentState::Flushed;
            updated.s3_key = Some(s3_key.to_string());
            updated.flushed_at_ms = Some(ctx.now_ms);
            if is_non_empty {
                updated.first_timestamp_ms = cmd.first_timestamp_ms();
                updated.max_timestamp_ms = cmd.max_timestamp_ms();
            }
            ctx.put_extent(Some(&old), &updated, stream.storage_class);
            Ok(RaftResponse::Bool(true))
        }
        ExtentState::Flushed => {
            let mut updated = old.clone();
            if updated.s3_key.is_none() {
                updated.s3_key = Some(s3_key.to_string());
            }
            if updated.flushed_at_ms.is_none() {
                updated.flushed_at_ms = Some(ctx.now_ms);
            }
            if is_non_empty {
                updated.first_timestamp_ms = cmd.first_timestamp_ms();
                updated.max_timestamp_ms = cmd.max_timestamp_ms();
            }
            ctx.put_extent(Some(&old), &updated, stream.storage_class);
            Ok(RaftResponse::Bool(true))
        }
        ExtentState::Mutable | ExtentState::Unspecified => Ok(RaftResponse::Bool(false)),
    }
}

fn apply_reconcile_extents(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdReconcileExtents<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(mut stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::Unit);
    };
    if stream.epoch != epoch {
        return Ok(RaftResponse::Unit);
    }

    let Some(extents) = cmd.extents() else {
        return Ok(RaftResponse::Unit);
    };
    let mut max_extent_id: u32 = 0;
    // Track per-extent working state in memory so duplicate `extent_id` entries
    // within a single command compose cleanly and never double-count inventory.
    let mut working: BTreeMap<u32, (Option<ExtentRecord>, ExtentRecord)> = BTreeMap::new();
    for e in extents.iter() {
        let eid = ExtentId(e.extent_id());
        if eid.0 > max_extent_id {
            max_extent_id = eid.0;
        }
        let db_state = if ExtentState::from_u8(e.state()) == Some(ExtentState::Mutable) {
            ExtentState::Mutable
        } else {
            ExtentState::Immutable
        };
        if let Some((_, cur)) = working.get_mut(&eid.0) {
            if cur.start_offset == 0 && e.start_offset() > 0 {
                cur.start_offset = e.start_offset();
            }
            if cur.state == ExtentState::Mutable && db_state == ExtentState::Immutable {
                cur.end_offset = e.end_offset();
                cur.immutable_at_ms = Some(ctx.now_ms);
                cur.state = ExtentState::Immutable;
            } else if db_state == ExtentState::Immutable && cur.immutable_at_ms.is_none() {
                cur.immutable_at_ms = Some(ctx.now_ms);
            }
        } else {
            let existing = ctx.get_extent(sid, eid)?;
            let updated = match &existing {
                Some(old) => {
                    let mut cur = old.clone();
                    if cur.start_offset == 0 && e.start_offset() > 0 {
                        cur.start_offset = e.start_offset();
                    }
                    if cur.state == ExtentState::Mutable && db_state == ExtentState::Immutable {
                        cur.end_offset = e.end_offset();
                        cur.immutable_at_ms = Some(ctx.now_ms);
                        cur.state = ExtentState::Immutable;
                    } else if db_state == ExtentState::Immutable && cur.immutable_at_ms.is_none() {
                        cur.immutable_at_ms = Some(ctx.now_ms);
                    }
                    cur
                }
                None => ExtentRecord {
                    stream_id: sid,
                    extent_id: eid,
                    epoch,
                    start_offset: e.start_offset(),
                    end_offset: e.end_offset(),
                    first_timestamp_ms: 0,
                    max_timestamp_ms: 0,
                    state: db_state,
                    s3_key: None,
                    created_at_ms: ctx.now_ms,
                    immutable_at_ms: (db_state == ExtentState::Immutable).then_some(ctx.now_ms),
                    flushed_at_ms: None,
                },
            };
            working.insert(eid.0, (existing, updated));
        }
    }

    for (_, (orig, updated)) in working {
        ctx.put_extent(orig.as_ref(), &updated, stream.storage_class);
    }

    let advanced = max_extent_id > 0 && max_extent_id + 1 > stream.next_extent_id;
    if ctx.advance_memory_trim(&mut stream)? || advanced {
        stream.next_extent_id = stream.next_extent_id.max(max_extent_id + 1);
        stream.updated_at_ms = ctx.now_ms;
        ctx.put_stream(&stream, false);
    }

    Ok(RaftResponse::Unit)
}

fn apply_prune_expired_metadata(
    ctx: &mut ApplyCtx<'_>,
    retention_secs: u64,
    batch_size: u32,
) -> Result<RaftResponse, String> {
    const MAX_PRUNED_STREAMS_PER_PASS: usize = 64;
    const MAX_GC_SCAN_KEYS: usize = 65_536;

    if retention_secs == 0 || batch_size == 0 {
        return Ok(RaftResponse::GcStats(MetadataGcStatsWire::default()));
    }

    let retention_ms = retention_secs.saturating_mul(1000);
    let cutoff_ms = ctx.now_ms.saturating_sub(retention_ms);

    let mut stats = MetadataGcStatsWire::default();
    let mut remaining_budget = batch_size as u64;
    let mut checked_streams: HashSet<u32> = HashSet::new();
    let mut pruned_streams_count = 0usize;
    let mut keys_scanned = 0usize;

    // Evaluate prunability while scanning `CF_GC_EXPIRY` so streams whose oldest
    // indexed extent is an unprunable anchor (`extent_id == max_eid`) or blocked
    // behind an unflushed predecessor never starve subsequent prunable streams.
    let iter = ctx
        .db
        .iterator_cf(cf(ctx.db, CF_GC_EXPIRY), IteratorMode::Start);
    for item in iter {
        if remaining_budget == 0
            || pruned_streams_count >= MAX_PRUNED_STREAMS_PER_PASS
            || keys_scanned >= MAX_GC_SCAN_KEYS
        {
            break;
        }
        let (k, _) = item.map_err(|e| format!("scan gc_expiry: {e}"))?;
        let Some((ts, sid, _eid)) = decode_gc_expiry_key(&k) else {
            continue;
        };
        if ts >= cutoff_ms {
            break;
        }
        keys_scanned += 1;
        if !checked_streams.insert(sid.0) {
            continue;
        }

        let Some(mut stream) = ctx.get_stream(sid)? else {
            continue;
        };
        let extents = ctx.list_stream_extents(sid)?;
        let Some(max_eid) = extents.last().map(|e| e.extent_id.0) else {
            continue;
        };

        let mut pruned: Vec<ExtentRecord> = Vec::new();
        let mut new_trim_offset = stream.trim_offset;
        for ext in &extents {
            if pruned.len() as u64 >= remaining_budget || ext.extent_id.0 >= max_eid {
                break;
            }
            let eligible = match ext.state {
                ExtentState::Flushed => ext.flushed_at_ms.is_some_and(|t| t < cutoff_ms),
                ExtentState::Immutable if stream.storage_class == StorageClass::Memory => {
                    ext.immutable_at_ms.is_some_and(|t| t < cutoff_ms)
                }
                _ => false,
            };
            if !eligible {
                break;
            }
            new_trim_offset = new_trim_offset.max(ext.end_offset);
            pruned.push(ext.clone());
        }

        if pruned.is_empty() {
            continue;
        }

        let cutoff_eid = pruned.last().unwrap().extent_id.0;
        let remaining_epochs: HashSet<u32> = extents
            .iter()
            .filter(|e| e.extent_id.0 > cutoff_eid)
            .map(|e| e.epoch.0)
            .collect();

        for ext in &pruned {
            ctx.delete_extent(ext, stream.storage_class);
        }

        stream.trim_offset = stream.trim_offset.max(new_trim_offset);
        stream.updated_at_ms = ctx.now_ms;
        ctx.put_stream(&stream, false);

        // Delete orphaned replicas with epoch < stream.epoch and no remaining extents.
        let rep_prefix = replica_stream_prefix(sid);
        let mut replicas_pruned = 0u64;
        let rep_iter = ctx.db.iterator_cf(
            cf(ctx.db, CF_REPLICAS),
            IteratorMode::From(&rep_prefix, Direction::Forward),
        );
        for item in rep_iter {
            let (rk, rv) = item.map_err(|e| format!("scan replicas for gc: {e}"))?;
            if !rk.starts_with(&rep_prefix) {
                break;
            }
            let rep = ReplicaRecord::decode(&rv).map_err(|e| e.to_string())?;
            if rep.epoch.0 < stream.epoch.0 && !remaining_epochs.contains(&rep.epoch.0) {
                ctx.batch.delete_cf(cf(ctx.db, CF_REPLICAS), rk);
                replicas_pruned += 1;
            }
        }

        // Delete orphaned terminal transitions & their events.
        for t in ctx.list_stream_transitions(sid)? {
            if t.epoch.0 < stream.epoch.0
                && t.is_terminal()
                && !remaining_epochs.contains(&t.epoch.0)
            {
                let ev_prefix = transition_event_prefix(t.stream_id, t.epoch, t.kind);
                let ev_iter = ctx.db.iterator_cf(
                    cf(ctx.db, CF_TRANSITION_EVENTS),
                    IteratorMode::From(&ev_prefix, Direction::Forward),
                );
                for ev_item in ev_iter {
                    let (ek, _) = ev_item.map_err(|e| format!("scan transition events gc: {e}"))?;
                    if !ek.starts_with(&ev_prefix) {
                        break;
                    }
                    ctx.batch.delete_cf(cf(ctx.db, CF_TRANSITION_EVENTS), ek);
                }
                ctx.batch.delete_cf(
                    cf(ctx.db, CF_TRANSITIONS),
                    transition_key(t.stream_id, t.epoch, t.kind),
                );
            }
        }

        let pruned_cnt = pruned.len() as u64;
        stats.extents_pruned += pruned_cnt;
        stats.replicas_pruned += replicas_pruned;
        stats.streams_trimmed += 1;
        pruned_streams_count += 1;
        remaining_budget = remaining_budget.saturating_sub(pruned_cnt);
    }

    Ok(RaftResponse::GcStats(stats))
}

fn apply_record_activation_failure(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdRecordActivationFailure<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(kind) = TransitionKind::from_u8(cmd.kind()) else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(locked) = ctx.get_transition(sid, epoch, kind)? else {
        return Ok(RaftResponse::Bool(false));
    };
    if locked.activation_version != cmd.expected_activation_version()
        || locked.activation != ActivationState::Pending
    {
        return Ok(RaftResponse::Bool(false));
    }
    let cas = ActivationCas {
        to: ActivationState::Pending,
        owner: Some(None),
        last_error: Some(Some(cmd.error().unwrap_or_default().to_string())),
        register_attempt_inc: 1,
        reason: cmd.reason().unwrap_or_default(),
        actor: cmd.actor().unwrap_or_default(),
    };
    let ok = ctx.apply_activation_cas(&locked, &cas).is_some();
    Ok(RaftResponse::Bool(ok))
}

fn apply_supersede_activation(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdSupersedeActivation<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(kind) = TransitionKind::from_u8(cmd.kind()) else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(locked) = ctx.get_transition(sid, epoch, kind)? else {
        return Ok(RaftResponse::Bool(false));
    };
    if locked.activation_version != cmd.expected_activation_version() {
        return Ok(RaftResponse::Bool(false));
    }
    let cas = ActivationCas {
        to: ActivationState::Superseded,
        owner: Some(None),
        last_error: None,
        register_attempt_inc: 0,
        reason: cmd.reason().unwrap_or_default(),
        actor: cmd.actor().unwrap_or_default(),
    };
    let ok = ctx.apply_activation_cas(&locked, &cas).is_some();
    Ok(RaftResponse::Bool(ok))
}

fn apply_mark_ready_if_current(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdMarkReadyIfCurrent<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(kind) = TransitionKind::from_u8(cmd.kind()) else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(stream) = ctx.get_stream(sid)? else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(locked) = ctx.get_transition(sid, epoch, kind)? else {
        return Ok(RaftResponse::Bool(false));
    };

    if stream.epoch != epoch {
        if locked.activation == ActivationState::Pending
            && locked.activation_version == cmd.expected_activation_version()
        {
            let cas = ActivationCas {
                to: ActivationState::Superseded,
                owner: Some(None),
                last_error: None,
                register_attempt_inc: 0,
                reason: "epoch_advanced",
                actor: "mark_ready_if_current",
            };
            let _ = ctx.apply_activation_cas(&locked, &cas);
        }
        return Ok(RaftResponse::Bool(false));
    }

    if locked.activation == ActivationState::Ready {
        return Ok(RaftResponse::Bool(true));
    }
    if locked.activation_version != cmd.expected_activation_version()
        || locked.activation != ActivationState::Pending
    {
        return Ok(RaftResponse::Bool(false));
    }

    let cas = ActivationCas {
        to: ActivationState::Ready,
        owner: Some(None),
        last_error: Some(None),
        register_attempt_inc: 1,
        reason: "register_acked",
        actor: "mark_ready_if_current",
    };
    let ok = ctx.apply_activation_cas(&locked, &cas).is_some();
    Ok(RaftResponse::Bool(ok))
}

fn apply_complete_phase2(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdCompletePhase2<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(kind) = TransitionKind::from_u8(cmd.kind()) else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(locked) = ctx.get_transition(sid, epoch, kind)? else {
        return Ok(RaftResponse::Bool(false));
    };
    if locked.phase2_version != cmd.expected_phase2_version()
        || locked.phase2 != Phase2State::Pending
    {
        return Ok(RaftResponse::Bool(false));
    }
    let ok = ctx
        .apply_phase2_cas(
            &locked,
            Phase2State::Committed,
            None,
            1,
            "delivered",
            "complete_phase2",
        )
        .is_some();
    Ok(RaftResponse::Bool(ok))
}

fn apply_note_phase2_failure(
    ctx: &mut ApplyCtx<'_>,
    cmd: fb::CmdNotePhase2Failure<'_>,
) -> Result<RaftResponse, String> {
    let sid = StreamId(cmd.stream_id());
    let epoch = Epoch(cmd.epoch());
    let Some(kind) = TransitionKind::from_u8(cmd.kind()) else {
        return Ok(RaftResponse::Bool(false));
    };
    let Some(locked) = ctx.get_transition(sid, epoch, kind)? else {
        return Ok(RaftResponse::Bool(false));
    };
    if locked.phase2_version != cmd.expected_phase2_version()
        || locked.phase2 != Phase2State::Pending
    {
        return Ok(RaftResponse::Bool(false));
    }
    let ok = ctx
        .apply_phase2_cas(
            &locked,
            Phase2State::Pending,
            Some(Some(cmd.error().unwrap_or_default().to_string())),
            1,
            "attempt_failed",
            "note_phase2_failure",
        )
        .is_some();
    Ok(RaftResponse::Bool(ok))
}
