//! Tier 1 node-local subscription trie (`LocalSubTrie`) and refcount bridge to Tier 2
//! (`ClusterSubRouter` + `BrokerMesh` + MySQL `broker_sub_route`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::mesh::MeshMsg;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::{TopicFilter, parse_shared_subscription};
use common::types::StreamId;
use log::warn;
use parking_lot::RwLock;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinHandle;

use crate::codec::{
    Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS, encode_packet_with_policy,
};
use bytes::{Bytes, BytesMut};

const RELIABLE_DELIVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// Outbound delivery pushed to one local `SessionActor`.
#[derive(Debug, Clone)]
pub struct SessionDelivery {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMetadata,
    pub granted_qos: QoS,
    pub retain_as_published: bool,
    pub sub_ids: Vec<u32>,
    pub stream_origin: Option<(StreamId, u64)>,
    pub share_group: Option<(String, String)>,
    pub publisher_client_id: Option<String>,
    /// Optional pre-encoded MQTT v5 QoS 0 `PUBLISH` frame shared zero-copy across
    /// high-fanout local subscribers (used when `retain == false`, `sub_ids.is_empty()`,
    /// and no outbound topic alias applies).
    pub preencoded_v5_qos0: Option<Bytes>,
}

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
    /// Filters whose `0 <-> 1` membership changed since the last SQL checkpoint.
    /// Reconciled against `refcounts` under the write lock at flush time so rapid
    /// `0 -> 1 -> 0 -> 1` churn never produces conflicting adds and removes.
    pending_route_dirty: HashSet<String>,
    /// `(share_group, inner_filter)` keys whose member count changed since the last SQL checkpoint.
    pending_shared_dirty: HashSet<(String, String)>,
}

/// Tier 1 node-local MQTT subscription trie bridged to Tier 2 (`ClusterSubRouter` + `BrokerMesh`).
pub struct LocalSubTrie {
    ctx: Arc<BrokerContext>,
    state: RwLock<LocalSubState>,
    route_flush: Mutex<()>,
    route_seq: AtomicU64,
}

impl LocalSubTrie {
    pub fn new(ctx: Arc<BrokerContext>) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            state: RwLock::new(LocalSubState::default()),
            route_flush: Mutex::new(()),
            route_seq: AtomicU64::new(0),
        })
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

    /// Broadcast this broker's current authoritative route CRC32 digest to peers.
    pub fn broadcast_route_digest(&self) {
        let local = self.ctx.registry.local();
        let crc32 = self
            .ctx
            .sub_router
            .broker_route_digest(local.broker_id, local.incarnation_id);
        let seq = self.route_seq.load(Ordering::Relaxed);
        self.ctx.mesh.broadcast_peers(&MeshMsg::SubRouteDigest {
            broker_id: local.broker_id,
            incarnation_id: local.incarnation_id,
            seq,
            crc32,
        });
    }

    /// Persist pending `0 -> 1` / `1 -> 0` route deltas (and `$share` member-count updates) to
    /// MySQL, reconciling against the authoritative in-memory state under the write lock.
    pub async fn flush_route_deltas(&self) {
        // Even an empty batch must wait for a previous flush to commit or requeue
        // its deltas. Keep the trie lock out of the SQL awaits.
        let _flush = self.route_flush.lock().await;
        let (adds, removes, shared_updates) = {
            let mut st = self.state.write();
            if st.pending_route_dirty.is_empty() && st.pending_shared_dirty.is_empty() {
                return;
            }
            let dirty = std::mem::take(&mut st.pending_route_dirty);
            let mut adds = Vec::new();
            let mut removes = Vec::new();
            for f in dirty {
                if st.refcounts.contains_key(&f) {
                    adds.push(f);
                } else {
                    removes.push(f);
                }
            }
            let dirty_shared = std::mem::take(&mut st.pending_shared_dirty);
            let mut shared_updates = Vec::with_capacity(dirty_shared.len());
            for key in dirty_shared {
                let count = st
                    .shared_groups
                    .get(&key)
                    .map(|e| e.members.len() as u32)
                    .unwrap_or(0);
                shared_updates.push((key.0, key.1, count));
            }
            (adds, removes, shared_updates)
        };
        let local = self.ctx.registry.local();
        if (!adds.is_empty() || !removes.is_empty())
            && let Err(e) = self
                .ctx
                .store
                .apply_broker_route_deltas(local.broker_id, local.incarnation_id, &adds, &removes)
                .await
        {
            warn!(
                "failed to flush {} MQTT sub route delta(s) to MySQL (will retry): {e}",
                adds.len() + removes.len()
            );
            let mut st = self.state.write();
            for f in adds.into_iter().chain(removes) {
                st.pending_route_dirty.insert(f);
            }
        }
        if !shared_updates.is_empty()
            && let Err(e) = self
                .ctx
                .store
                .apply_broker_shared_route_deltas(
                    local.broker_id,
                    local.incarnation_id,
                    &shared_updates,
                )
                .await
        {
            warn!(
                "failed to flush {} MQTT shared sub route delta(s) to MySQL (will retry): {e}",
                shared_updates.len()
            );
            let mut st = self.state.write();
            for (g, f, _) in shared_updates {
                st.pending_shared_dirty.insert((g, f));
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
            let new_count = {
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
                new_count
            };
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
            self.ctx.mesh.broadcast_peers(&MeshMsg::SharedRouteUpdate {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                share_group: group.to_string(),
                filter: inner.to_string(),
                local_members: new_count,
            });
            return Ok(());
        }

        let parsed = TopicFilter::parse(raw_filter)?;
        let became_active = {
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
            if !already_present {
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
            }
        };

        if became_active {
            let added = vec![raw_filter.to_string()];
            self.ctx
                .sub_router
                .set_live_incarnation(local.broker_id, local.incarnation_id);
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &added, &[]);
            let seq = self.route_seq.fetch_add(1, Ordering::AcqRel) + 1;
            self.ctx.mesh.broadcast_peers(&MeshMsg::SubRouteDelta {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                seq,
                added,
                removed: Vec::new(),
            });
        }
        Ok(())
    }

    pub fn unsubscribe(&self, client_id: &str, raw_filter: &str) -> bool {
        let local = self.ctx.registry.local();
        if let Ok(Some((group, inner))) = parse_shared_subscription(raw_filter) {
            let new_count = {
                let mut st = self.state.write();
                let mut existed = false;
                if let Some(map) = st.by_client.get_mut(client_id) {
                    existed = map.remove(raw_filter).is_some();
                }
                let key = (group.to_string(), inner.to_string());
                let count = if let Some(entry) = st.shared_groups.get_mut(&key) {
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
                count
            };
            self.ctx.sub_router.update_shared_weight(
                local.broker_id,
                local.incarnation_id,
                group,
                inner,
                new_count,
            );
            self.ctx.mesh.broadcast_peers(&MeshMsg::SharedRouteUpdate {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                share_group: group.to_string(),
                filter: inner.to_string(),
                local_members: new_count,
            });
            return true;
        }

        let Ok(parsed) = TopicFilter::parse(raw_filter) else {
            return false;
        };
        let (existed, became_empty) = {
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
            let empty = if let Some(cnt) = st.refcounts.get_mut(raw_filter) {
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
            (true, empty)
        };

        if became_empty {
            let removed = vec![raw_filter.to_string()];
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &[], &removed);
            let seq = self.route_seq.fetch_add(1, Ordering::AcqRel) + 1;
            self.ctx.mesh.broadcast_peers(&MeshMsg::SubRouteDelta {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                seq,
                added: Vec::new(),
                removed,
            });
        }
        existed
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
            let new_count = {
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
                if let Some(entry) = st.shared_groups.get_mut(&key) {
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
                }
            };
            self.ctx.sub_router.update_shared_weight(
                local.broker_id,
                local.incarnation_id,
                group,
                inner,
                new_count,
            );
            self.ctx.mesh.broadcast_peers(&MeshMsg::SharedRouteUpdate {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                share_group: group.to_string(),
                filter: inner.to_string(),
                local_members: new_count,
            });
            return;
        }
        let Ok(parsed) = TopicFilter::parse(raw_filter) else {
            return;
        };
        let became_empty = {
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
            if let Some(cnt) = st.refcounts.get_mut(raw_filter) {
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
            }
        };
        if became_empty {
            let removed = vec![raw_filter.to_string()];
            self.ctx
                .sub_router
                .apply_delta(local.broker_id, local.incarnation_id, &[], &removed);
            let seq = self.route_seq.fetch_add(1, Ordering::AcqRel) + 1;
            self.ctx.mesh.broadcast_peers(&MeshMsg::SubRouteDelta {
                broker_id: local.broker_id,
                incarnation_id: local.incarnation_id,
                seq,
                added: Vec::new(),
                removed,
            });
        }
    }

    /// Best-effort non-blocking fan-out for QoS 0 (`DirectPublish`).
    pub fn fanout_local_qos0(
        &self,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        publisher_client_id: Option<&str>,
    ) {
        if topic.is_empty() {
            return;
        }
        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        let segments: Vec<&str> = topic.split('/').collect();
        let st = self.state.read();
        let mut maps = Vec::new();
        if topic.starts_with('$') {
            st.dollar_root
                .collect_matching_maps(&segments, 0, &mut maps);
        } else {
            st.standard_root
                .collect_matching_maps(&segments, 0, &mut maps);
        }
        if maps.is_empty() {
            return;
        }
        // Single-node fast path (zero HashMap allocation, zero client_id clones, shared pre-encoded
        // QoS 0 frame across all matching subscribers).
        if maps.len() == 1 {
            let map = maps[0];
            let preencoded = (msg_qos == QoS::AtMostOnce && map.len() >= 4)
                .then(|| preencode_v5_qos0(topic, &payload, meta))
                .flatten();
            for sub in map.values() {
                if sub.no_local
                    && publisher_client_id.is_some_and(|pub_cid| pub_cid == sub.client_id)
                {
                    continue;
                }
                let granted_qos = sub.max_qos.min_qos(msg_qos);
                let delivery = SessionDelivery {
                    topic: topic.to_string(),
                    payload: payload.clone(),
                    meta: meta.clone(),
                    granted_qos,
                    retain_as_published: sub.retain_as_published,
                    sub_ids: sub.sub_id.into_iter().collect(),
                    stream_origin: None,
                    share_group: None,
                    publisher_client_id: publisher_client_id.map(str::to_string),
                    preencoded_v5_qos0: (granted_qos == QoS::AtMostOnce)
                        .then(|| preencoded.clone())
                        .flatten(),
                };
                let _ = sub.tx.try_send(delivery);
            }
            return;
        }
        let mut matched = HashMap::new();
        for map in maps {
            for sub in map.values() {
                merge_matched(&mut matched, sub);
            }
        }
        drop(st);
        let preencoded = (msg_qos == QoS::AtMostOnce && matched.len() >= 4)
            .then(|| preencode_v5_qos0(topic, &payload, meta))
            .flatten();
        for (_, m) in matched {
            if m.all_no_local
                && publisher_client_id.is_some_and(|pub_cid| pub_cid == m.sub.client_id)
            {
                continue;
            }
            let granted_qos = m.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery {
                topic: topic.to_string(),
                payload: payload.clone(),
                meta: meta.clone(),
                granted_qos,
                retain_as_published: m.retain_as_published,
                sub_ids: m.sub_ids,
                stream_origin: None,
                share_group: None,
                publisher_client_id: publisher_client_id.map(str::to_string),
                preencoded_v5_qos0: (granted_qos == QoS::AtMostOnce)
                    .then(|| preencoded.clone())
                    .flatten(),
            };
            let _ = m.sub.tx.try_send(delivery);
        }
    }

    /// Backpressure-aware reliable fan-out for durable QoS 1/2 stream entries.
    ///
    /// Returns `true` if every active matching QoS 1/2 subscriber accepted the delivery (either
    /// immediately or after awaiting channel capacity), so the caller marks the offset seen ONLY
    /// AFTER delivery is queued (never dropping QoS 1/2 on a full channel!).
    pub async fn fanout_local_reliable(
        &self,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
        publisher_client_id: Option<&str>,
    ) -> bool {
        let matched = self.collect_matched(topic);
        if matched.is_empty() {
            return true;
        }
        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        let preencoded = (matched.len() >= 4)
            .then(|| preencode_v5_qos0(topic, &payload, meta))
            .flatten();
        let mut all_delivered = true;
        let mut backpressured = Vec::new();

        for (_, m) in matched {
            if m.all_no_local
                && publisher_client_id.is_some_and(|pub_cid| pub_cid == m.sub.client_id)
            {
                continue;
            }
            let granted = m.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery {
                topic: topic.to_string(),
                payload: payload.clone(),
                meta: meta.clone(),
                granted_qos: granted,
                retain_as_published: m.retain_as_published,
                sub_ids: m.sub_ids,
                stream_origin,
                share_group: None,
                publisher_client_id: publisher_client_id.map(str::to_string),
                preencoded_v5_qos0: (granted == QoS::AtMostOnce)
                    .then(|| preencoded.clone())
                    .flatten(),
            };
            match m.sub.tx.try_send(delivery) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(d)) => {
                    if granted != QoS::AtMostOnce {
                        backpressured.push((m.sub.tx, d));
                    }
                }
                Err(mpsc::error::TrySendError::Closed(_)) => {}
            }
        }

        for (tx, delivery) in backpressured {
            match tokio::time::timeout(RELIABLE_DELIVERY_TIMEOUT, tx.send(delivery)).await {
                Ok(Ok(())) => {}
                Ok(Err(_closed)) => {}
                Err(_timeout) => {
                    all_delivered = false;
                }
            }
        }
        all_delivered
    }

    fn collect_matched(&self, topic: &str) -> HashMap<String, MatchedLocalSub> {
        let mut matched = HashMap::new();
        if topic.is_empty() {
            return matched;
        }
        let segments: Vec<&str> = topic.split('/').collect();
        let st = self.state.read();
        let mut maps = Vec::new();
        if topic.starts_with('$') {
            st.dollar_root
                .collect_matching_maps(&segments, 0, &mut maps);
        } else {
            st.standard_root
                .collect_matching_maps(&segments, 0, &mut maps);
        }
        for map in maps {
            for sub in map.values() {
                merge_matched(&mut matched, sub);
            }
        }
        matched
    }

    /// Deliver one shared-subscription message to a single local group member via round-robin,
    /// applying backpressure for QoS 1/2 and failing over to another local member if a socket closed.
    pub async fn deliver_shared_local(
        &self,
        share_group: &str,
        filter: &str,
        topic: &str,
        payload: Bytes,
        meta: &MqttRecordMetadata,
        stream_origin: Option<(StreamId, u64)>,
    ) {
        let candidates: Vec<LocalSubscriber> = {
            let mut st = self.state.write();
            let key = (share_group.to_string(), filter.to_string());
            let Some(entry) = st.shared_groups.get_mut(&key) else {
                return;
            };
            if entry.members.is_empty() {
                return;
            }
            let n = entry.members.len();
            let start = entry.rr_cursor % n;
            entry.rr_cursor = entry.rr_cursor.wrapping_add(1);
            (0..n)
                .map(|i| entry.members[(start + i) % n].clone())
                .collect()
        };

        let msg_qos = QoS::from_u8(meta.qos).unwrap_or(QoS::AtMostOnce);
        for chosen in candidates {
            let granted = chosen.max_qos.min_qos(msg_qos);
            let delivery = SessionDelivery {
                topic: topic.to_string(),
                payload: payload.clone(),
                meta: meta.clone(),
                granted_qos: granted,
                retain_as_published: chosen.retain_as_published,
                sub_ids: chosen.sub_id.into_iter().collect(),
                stream_origin,
                share_group: Some((share_group.to_string(), filter.to_string())),
                publisher_client_id: meta.publisher_client_id.clone(),
                preencoded_v5_qos0: None,
            };
            if granted == QoS::AtMostOnce {
                if chosen.tx.try_send(delivery).is_ok() {
                    return;
                }
            } else if tokio::time::timeout(RELIABLE_DELIVERY_TIMEOUT, chosen.tx.send(delivery))
                .await
                .is_ok_and(|r| r.is_ok())
            {
                return;
            }
        }
    }
}
