//! Tier 1 node-local subscription trie (`LocalSubTrie`) and refcount bridge to Tier 2
//! (`ClusterSubRouter` + `BrokerMesh` + PS-KV `RouteCheckpointStore`).

mod delivery;
mod fanout;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::route_store::{OrdinaryRouteDelta, SharedRouteDelta};
use broker_core::route_sync::{LocalRouteOwner, LocalRouteSnapshot};
use broker_core::routing::{TopicFilter, parse_shared_subscription};
use broker_core::sub_router::compute_routes_crc32;
use bytes::{Bytes, BytesMut};
use log::warn;
use parking_lot::RwLock;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

use crate::codec::{
    Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, encode_packet_with_policy,
};

pub use self::delivery::{SessionDelivery, SharedPublication};

const RELIABLE_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// One local client subscription entry inside [`LocalSubTrie`].
#[derive(Clone)]
pub struct LocalSubscriber {
    pub client_id: String,
    pub session_epoch: u64,
    pub max_qos: QoS,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub sub_id: Option<u32>,
    pub tx: mpsc::Sender<SessionDelivery>,
}

#[derive(Default)]
struct LocalTrieNode {
    exact_subs: HashMap<String, LocalSubscriber>,
    hash_subs: HashMap<String, LocalSubscriber>,
    children: HashMap<String, LocalTrieNode>,
    plus_child: Option<Box<LocalTrieNode>>,
}

impl LocalTrieNode {
    fn insert(&mut self, levels: &[String], idx: usize, sub: LocalSubscriber) {
        if idx >= levels.len() {
            self.exact_subs.insert(sub.client_id.clone(), sub);
            return;
        }
        let lvl = levels[idx].as_str();
        if lvl == "#" {
            self.hash_subs.insert(sub.client_id.clone(), sub);
            return;
        }
        if lvl == "+" {
            self.plus_child
                .get_or_insert_with(|| Box::new(LocalTrieNode::default()))
                .insert(levels, idx + 1, sub);
            return;
        }
        self.children
            .entry(lvl.to_string())
            .or_default()
            .insert(levels, idx + 1, sub);
    }

    fn remove(&mut self, levels: &[String], idx: usize, client_id: &str) -> bool {
        if idx >= levels.len() {
            self.exact_subs.remove(client_id);
            return self.is_empty();
        }
        let lvl = levels[idx].as_str();
        if lvl == "#" {
            self.hash_subs.remove(client_id);
            return self.is_empty();
        }
        if lvl == "+" {
            if let Some(child) = self.plus_child.as_mut()
                && child.remove(levels, idx + 1, client_id)
            {
                self.plus_child = None;
            }
            return self.is_empty();
        }
        if let Some(child) = self.children.get_mut(lvl)
            && child.remove(levels, idx + 1, client_id)
        {
            self.children.remove(lvl);
        }
        self.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.exact_subs.is_empty()
            && self.hash_subs.is_empty()
            && self.children.is_empty()
            && self.plus_child.is_none()
    }

    fn collect_matching_maps<'a>(
        &'a self,
        segments: &[&str],
        idx: usize,
        out: &mut Vec<&'a HashMap<String, LocalSubscriber>>,
    ) {
        if !self.hash_subs.is_empty() {
            out.push(&self.hash_subs);
        }
        if idx >= segments.len() {
            if !self.exact_subs.is_empty() {
                out.push(&self.exact_subs);
            }
            return;
        }
        if let Some(child) = self.children.get(segments[idx]) {
            child.collect_matching_maps(segments, idx + 1, out);
        }
        if let Some(ref plus) = self.plus_child {
            plus.collect_matching_maps(segments, idx + 1, out);
        }
    }
}

fn preencode_v5_qos0(topic: &str, payload: &Bytes, meta: &MqttRecordMetadata) -> Option<Bytes> {
    if meta.expiry_at_ms.is_some() {
        return None;
    }
    let props = PublishProperties::from_record_metadata(meta, 0)?;
    let pkt = Packet::Publish(PublishPacket {
        dup: false,
        qos: QoS::AtMostOnce,
        retain: false,
        topic: topic.to_string(),
        packet_id: None,
        payload: payload.clone(),
        properties: props,
    });
    let mut buf = BytesMut::with_capacity(topic.len() + payload.len() + 32);
    encode_packet_with_policy(ProtocolVersion::V5, &pkt, true, None, &mut buf).ok()?;
    Some(buf.freeze())
}

pub struct MatchedLocalSub {
    pub sub: LocalSubscriber,
    pub max_qos: QoS,
    pub retain_as_published: bool,
    pub all_no_local: bool,
    pub sub_ids: Vec<u32>,
}

fn merge_matched(map: &mut HashMap<String, MatchedLocalSub>, sub: &LocalSubscriber) {
    if let Some(existing) = map.get_mut(&sub.client_id) {
        if sub.max_qos > existing.max_qos {
            existing.max_qos = sub.max_qos;
        }
        existing.retain_as_published |= sub.retain_as_published;
        existing.all_no_local &= sub.no_local;
        if let Some(id) = sub.sub_id
            && !existing.sub_ids.contains(&id)
        {
            existing.sub_ids.push(id);
        }
    } else {
        let mut sub_ids = Vec::new();
        if let Some(id) = sub.sub_id {
            sub_ids.push(id);
        }
        map.insert(
            sub.client_id.clone(),
            MatchedLocalSub {
                sub: sub.clone(),
                max_qos: sub.max_qos,
                retain_as_published: sub.retain_as_published,
                all_no_local: sub.no_local,
                sub_ids,
            },
        );
    }
}

#[derive(Default)]
struct SharedGroupEntry {
    members: Vec<LocalSubscriber>,
    rr_cursor: usize,
}

#[derive(Default)]
struct LocalSubState {
    standard_root: LocalTrieNode,
    dollar_root: LocalTrieNode,
    refcounts: HashMap<String, u32>,
    /// `client_id -> (raw_filter -> owning session_epoch)` so delayed teardown of a kicked
    /// session (`E1`) can never wipe out subscriptions owned by a newer takeover session (`E2`).
    by_client: HashMap<String, HashMap<String, u64>>,
    shared_groups: HashMap<(String, String), SharedGroupEntry>,
    /// Unified monotonic route sequence covering BOTH ordinary `0 <-> 1` transitions and `$share`
    /// weight mutations, allocated strictly under the write lock alongside non-blocking mesh FIFO enqueue.
    route_seq: u64,
    /// Filters whose `0 <-> 1` membership changed since the last PS-KV checkpoint.
    /// Reconciled against `refcounts` under the write lock at flush time so rapid
    /// `0 -> 1 -> 0 -> 1` churn never produces conflicting adds and removes.
    pending_route_dirty: HashSet<String>,
    /// `(share_group, inner_filter)` keys whose member count changed since the last PS-KV checkpoint.
    pending_shared_dirty: HashSet<(String, String)>,
}

impl LocalSubState {
    fn snapshot_routes(&self) -> (Vec<String>, Vec<(String, String, u32)>, u32) {
        let filters: Vec<String> = self.refcounts.keys().cloned().collect();
        let mut shared: Vec<(String, String, u32)> = self
            .shared_groups
            .iter()
            .filter_map(|((g, f), e)| {
                let len = e.members.len() as u32;
                (len > 0).then(|| (g.clone(), f.clone(), len))
            })
            .collect();
        shared.sort();
        let crc32 = compute_routes_crc32(&filters, &shared);
        (filters, shared, crc32)
    }

    fn next_seq(&mut self) -> u64 {
        self.route_seq = self.route_seq.saturating_add(1);
        self.route_seq
    }
}

/// Tier 1 node-local MQTT subscription trie bridged to Tier 2 (`ClusterSubRouter` + `BrokerMesh`).
pub struct LocalSubTrie {
    ctx: Arc<BrokerContext>,
    state: RwLock<LocalSubState>,
    route_flush: Mutex<()>,
}

impl LocalRouteOwner for LocalSubTrie {
    fn capture_proof(&self, requester_broker_id: i32) -> (u64, u32) {
        let st = self.state.read();
        let seq = st.route_seq;
        let (_, _, crc32) = st.snapshot_routes();
        if requester_broker_id != self.ctx.registry.local().broker_id {
            self.ctx
                .mesh
                .reset_peer_sequenced_for_repair(requester_broker_id, seq);
        }
        (seq, crc32)
    }

    fn capture_snapshot(&self, requester_broker_id: i32) -> LocalRouteSnapshot {
        let st = self.state.read();
        let seq = st.route_seq;
        let (filters, shared, crc32) = st.snapshot_routes();
        if requester_broker_id != self.ctx.registry.local().broker_id {
            self.ctx
                .mesh
                .reset_peer_sequenced_for_repair(requester_broker_id, seq);
        }
        LocalRouteSnapshot {
            seq,
            crc32,
            filters,
            shared,
        }
    }
}

impl LocalSubTrie {
    pub fn new(ctx: Arc<BrokerContext>) -> Arc<Self> {
        let trie = Arc::new(Self {
            ctx: ctx.clone(),
            state: RwLock::new(LocalSubState::default()),
            route_flush: Mutex::new(()),
        });
        ctx.route_sync.register_local_owner(trie.clone());
        trie
    }

    pub fn spawn_background(
        self: &Arc<Self>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let me = self.clone();
        tokio::spawn(async move {
            let mut flush_tick = tokio::time::interval(Duration::from_millis(5));
            flush_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            let mut digest_tick = tokio::time::interval(Duration::from_secs(5));
            digest_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            digest_tick.tick().await;
            loop {
                tokio::select! {
                    _ = flush_tick.tick() => {
                        me.flush_route_deltas().await;
                    }
                    _ = digest_tick.tick() => {
                        me.broadcast_route_digest();
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            me.flush_route_deltas().await;
                            break;
                        }
                    }
                }
            }
        })
    }

    /// Broadcast this broker's current authoritative route `(seq, crc32)` digest to peers.
    pub fn broadcast_route_digest(&self) {
        let local = self.ctx.registry.local();
        let (seq, crc32) = {
            let st = self.state.read();
            let (_, _, crc) = st.snapshot_routes();
            (st.route_seq, crc)
        };
        self.ctx.mesh.broadcast_peers(&MeshMsg::SubRouteDigest {
            broker_id: local.broker_id,
            incarnation_id: local.incarnation_id,
            seq,
            crc32,
        });
    }

    /// Persist pending `0 -> 1` / `1 -> 0` route deltas (and `$share` member-count updates) to
    /// PS-KV, reconciling against the authoritative in-memory state under the write lock.
    pub async fn flush_route_deltas(&self) {
        // Even an empty batch must wait for a previous flush to commit or requeue
        // its deltas. Keep the trie lock out of PS-KV awaits.
        let _flush = self.route_flush.lock().await;
        let (cut_seq, ordinary, shared) = {
            let mut st = self.state.write();
            if st.pending_route_dirty.is_empty() && st.pending_shared_dirty.is_empty() {
                return;
            }
            let cut_seq = st.route_seq;
            let dirty = std::mem::take(&mut st.pending_route_dirty);
            let mut ordinary = Vec::with_capacity(dirty.len());
            for filter in dirty {
                let present = st.refcounts.contains_key(&filter);
                ordinary.push(OrdinaryRouteDelta { filter, present });
            }
            let dirty_shared = std::mem::take(&mut st.pending_shared_dirty);
            let mut shared = Vec::with_capacity(dirty_shared.len());
            for key in dirty_shared {
                let local_members = st
                    .shared_groups
                    .get(&key)
                    .map(|e| e.members.len() as u32)
                    .unwrap_or(0);
                shared.push(SharedRouteDelta {
                    share_group: key.0,
                    filter: key.1,
                    local_members,
                });
            }
            (cut_seq, ordinary, shared)
        };
        let peer = self.ctx.registry.local_peer();
        let registry = self.ctx.registry.clone();
        if let Err(e) = self
            .ctx
            .route_store
            .flush_cut(peer, cut_seq, &ordinary, &shared, || {
                let registry = registry.clone();
                async move { registry.check_local_registration_live().await }
            })
            .await
        {
            warn!(
                "failed to flush {} MQTT route delta(s) to PS-KV (will retry): {e}",
                ordinary.len() + shared.len()
            );
            let mut st = self.state.write();
            for d in ordinary {
                st.pending_route_dirty.insert(d.filter);
            }
            for s in shared {
                st.pending_shared_dirty.insert((s.share_group, s.filter));
            }
        }
    }

    pub fn subscribe(
        &self,
        raw_filter: &str,
        sub: LocalSubscriber,
    ) -> Result<(), broker_core::errors::BrokerError> {
        let local = self.ctx.registry.local();
        if let Some((group, inner)) = parse_shared_subscription(raw_filter)? {
            let mut st = self.state.write();
            let new_count = {
                let entry = st
                    .shared_groups
                    .entry((group.to_string(), inner.to_string()))
                    .or_default();
                if let Some(slot) = entry
                    .members
                    .iter_mut()
                    .find(|m| m.client_id == sub.client_id)
                {
                    *slot = sub.clone();
                } else {
                    entry.members.push(sub.clone());
                }
                entry.members.len() as u32
            };
            let map = st.by_client.entry(sub.client_id.clone()).or_default();
            map.insert(raw_filter.to_string(), sub.session_epoch);
            st.pending_shared_dirty
                .insert((group.to_string(), inner.to_string()));
            let seq = st.next_seq();
            self.ctx
                .sub_router
                .set_live_incarnation(local.broker_id, local.incarnation_id);
            self.ctx.sub_router.update_shared_weight(
                local.broker_id,
                local.incarnation_id,
                group,
                inner,
                new_count,
            );
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SharedRouteUpdate {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    share_group: group.to_string(),
                    filter: inner.to_string(),
                    local_members: new_count,
                },
            );
            return Ok(());
        }

        let parsed = TopicFilter::parse(raw_filter)?;
        let mut st = self.state.write();
        let map = st.by_client.entry(sub.client_id.clone()).or_default();
        let already_present = map
            .insert(raw_filter.to_string(), sub.session_epoch)
            .is_some();
        if parsed.as_str().starts_with('$') {
            st.dollar_root.insert(parsed.levels(), 0, sub);
        } else {
            st.standard_root.insert(parsed.levels(), 0, sub);
        }
        let became_active = if !already_present {
            let count = st.refcounts.entry(raw_filter.to_string()).or_insert(0);
            *count += 1;
            if *count == 1 {
                st.pending_route_dirty.insert(raw_filter.to_string());
                true
            } else {
                false
            }
        } else {
            false
        };

        if became_active {
            let added = vec![raw_filter.to_string()];
            let seq = st.next_seq();
            self.ctx
                .sub_router
                .set_live_incarnation(local.broker_id, local.incarnation_id);
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &added, &[]);
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SubRouteDelta {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    added,
                    removed: Vec::new(),
                },
            );
        }
        Ok(())
    }

    pub fn unsubscribe(&self, client_id: &str, raw_filter: &str) -> bool {
        let local = self.ctx.registry.local();
        if let Ok(Some((group, inner))) = parse_shared_subscription(raw_filter) {
            let mut st = self.state.write();
            let mut existed = false;
            if let Some(map) = st.by_client.get_mut(client_id) {
                existed = map.remove(raw_filter).is_some();
            }
            let key = (group.to_string(), inner.to_string());
            let new_count = if let Some(entry) = st.shared_groups.get_mut(&key) {
                entry.members.retain(|m| m.client_id != client_id);
                let len = entry.members.len() as u32;
                if len == 0 {
                    st.shared_groups.remove(&key);
                }
                len
            } else {
                0
            };
            if !existed {
                return false;
            }
            st.pending_shared_dirty.insert(key);
            let seq = st.next_seq();
            self.ctx.sub_router.update_shared_weight(
                local.broker_id,
                local.incarnation_id,
                group,
                inner,
                new_count,
            );
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SharedRouteUpdate {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    share_group: group.to_string(),
                    filter: inner.to_string(),
                    local_members: new_count,
                },
            );
            return true;
        }

        let Ok(parsed) = TopicFilter::parse(raw_filter) else {
            return false;
        };
        let mut st = self.state.write();
        let mut found = false;
        if let Some(map) = st.by_client.get_mut(client_id) {
            found = map.remove(raw_filter).is_some();
        }
        if !found {
            return false;
        }
        if parsed.as_str().starts_with('$') {
            st.dollar_root.remove(parsed.levels(), 0, client_id);
        } else {
            st.standard_root.remove(parsed.levels(), 0, client_id);
        }
        let became_empty = if let Some(cnt) = st.refcounts.get_mut(raw_filter) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                st.refcounts.remove(raw_filter);
                st.pending_route_dirty.insert(raw_filter.to_string());
                true
            } else {
                false
            }
        } else {
            false
        };

        if became_empty {
            let removed = vec![raw_filter.to_string()];
            let seq = st.next_seq();
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &[], &removed);
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SubRouteDelta {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    added: Vec::new(),
                    removed,
                },
            );
        }
        true
    }

    pub fn unsubscribe_all(&self, client_id: &str) {
        self.unsubscribe_all_for_epoch(client_id, u64::MAX);
    }

    pub fn unsubscribe_all_for_epoch(&self, client_id: &str, session_epoch: u64) {
        let filters: Vec<String> = {
            let mut st = self.state.write();
            let mut removed = Vec::new();
            let mut empty_client = false;
            if let Some(map) = st.by_client.get_mut(client_id) {
                map.retain(|filter, ep| {
                    if *ep <= session_epoch {
                        removed.push(filter.clone());
                        false
                    } else {
                        true
                    }
                });
                empty_client = map.is_empty();
            }
            if empty_client {
                st.by_client.remove(client_id);
            }
            removed
        };
        for f in filters {
            self.remove_filter_entry_for_epoch(client_id, &f, session_epoch);
        }
    }

    fn remove_filter_entry_for_epoch(&self, client_id: &str, raw_filter: &str, session_epoch: u64) {
        let local = self.ctx.registry.local();
        if let Ok(Some((group, inner))) = parse_shared_subscription(raw_filter) {
            let mut st = self.state.write();
            if st
                .by_client
                .get(client_id)
                .and_then(|m| m.get(raw_filter))
                .is_some_and(|&ep| ep > session_epoch)
            {
                return;
            }
            let key = (group.to_string(), inner.to_string());
            let new_count = if let Some(entry) = st.shared_groups.get_mut(&key) {
                entry
                    .members
                    .retain(|m| m.client_id != client_id || m.session_epoch > session_epoch);
                let len = entry.members.len() as u32;
                if len == 0 {
                    st.shared_groups.remove(&key);
                }
                st.pending_shared_dirty.insert(key);
                len
            } else {
                0
            };
            let seq = st.next_seq();
            self.ctx.sub_router.update_shared_weight(
                local.broker_id,
                local.incarnation_id,
                group,
                inner,
                new_count,
            );
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SharedRouteUpdate {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    share_group: group.to_string(),
                    filter: inner.to_string(),
                    local_members: new_count,
                },
            );
            return;
        }
        let Ok(parsed) = TopicFilter::parse(raw_filter) else {
            return;
        };
        let mut st = self.state.write();
        if st
            .by_client
            .get(client_id)
            .and_then(|m| m.get(raw_filter))
            .is_some_and(|&ep| ep > session_epoch)
        {
            return;
        }
        if parsed.as_str().starts_with('$') {
            st.dollar_root.remove(parsed.levels(), 0, client_id);
        } else {
            st.standard_root.remove(parsed.levels(), 0, client_id);
        }
        let became_empty = if let Some(cnt) = st.refcounts.get_mut(raw_filter) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                st.refcounts.remove(raw_filter);
                st.pending_route_dirty.insert(raw_filter.to_string());
                true
            } else {
                false
            }
        } else {
            false
        };
        if became_empty {
            let removed = vec![raw_filter.to_string()];
            let seq = st.next_seq();
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &[], &removed);
            self.ctx.mesh.broadcast_sequenced_route(
                seq,
                &MeshMsg::SubRouteDelta {
                    broker_id: local.broker_id,
                    incarnation_id: local.incarnation_id,
                    seq,
                    added: Vec::new(),
                    removed,
                },
            );
        }
    }
}
