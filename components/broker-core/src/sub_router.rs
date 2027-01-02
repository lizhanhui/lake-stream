//! Two-tier broker-aggregated subscription routing table (`ClusterSubRouter`).
//!
//! Replicates only `TopicFilter -> BrokerSet` (aggregated per broker via local `0 -> 1` and
//! `1 -> 0` refcount transitions, never per client) plus shared subscription weights
//! (`$share/{group}/{filter}`). Enforces `[MQTT-4.7.2-1]` `$`-prefix isolation and strictly
//! fences stale broker incarnations against overwriting live route sets.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use smallvec::SmallVec;

use crate::routing::TopicFilter;

/// Compact set of broker IDs matching a topic filter (inline for typical clusters).
pub type BrokerIdList = SmallVec<[i32; 8]>;

const MAX_RETIRED_INCARNATIONS: usize = 4096;

/// Empty-route canonical digest (0 ordinary filters and 0 shared weights).
pub const EMPTY_ROUTE_DIGEST: u32 = 0;

/// Compute the deterministic CRC32 digest over a slice of ordinary topic filter strings.
pub fn compute_filters_crc32(filters: &[String]) -> u32 {
    compute_routes_crc32(filters, &[])
}

/// Compute the deterministic canonical CRC32 digest covering **both** ordinary topic filters
/// and `$share` subscription weights `(share_group, filter, local_members)`.
pub fn compute_routes_crc32(filters: &[String], shared: &[(String, String, u32)]) -> u32 {
    let active_shared: Vec<(&str, &str, u32)> = shared
        .iter()
        .filter(|(_, _, m)| *m > 0)
        .map(|(g, f, m)| (g.as_str(), f.as_str(), *m))
        .collect();
    if filters.is_empty() && active_shared.is_empty() {
        return EMPTY_ROUTE_DIGEST;
    }
    let mut sorted_f: Vec<&str> = filters.iter().map(String::as_str).collect();
    sorted_f.sort_unstable();
    sorted_f.dedup();
    let mut sorted_s = active_shared;
    sorted_s.sort_unstable();
    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    for f in sorted_f {
        hasher.update(f.as_bytes());
        hasher.update(&[0]);
    }
    if !sorted_s.is_empty() {
        hasher.update(&[0xFF]);
        for (g, f, m) in sorted_s {
            hasher.update(g.as_bytes());
            hasher.update(&[0]);
            hasher.update(f.as_bytes());
            hasher.update(&[0]);
            hasher.update(&m.to_be_bytes());
        }
    }
    hasher.finalize() as u32
}

#[derive(Default)]
struct SubTrieNode {
    exact_brokers: HashSet<i32>,
    hash_brokers: HashSet<i32>,
    children: HashMap<String, SubTrieNode>,
    plus_child: Option<Box<SubTrieNode>>,
}

impl SubTrieNode {
    fn insert(&mut self, levels: &[String], idx: usize, broker_id: i32) {
        if idx >= levels.len() {
            self.exact_brokers.insert(broker_id);
            return;
        }
        let level = levels[idx].as_str();
        if level == "#" {
            self.hash_brokers.insert(broker_id);
            return;
        }
        if level == "+" {
            self.plus_child
                .get_or_insert_with(|| Box::new(SubTrieNode::default()))
                .insert(levels, idx + 1, broker_id);
            return;
        }
        self.children
            .entry(level.to_string())
            .or_default()
            .insert(levels, idx + 1, broker_id);
    }

    fn remove(&mut self, levels: &[String], idx: usize, broker_id: i32) -> bool {
        if idx >= levels.len() {
            self.exact_brokers.remove(&broker_id);
            return self.is_empty();
        }
        let level = levels[idx].as_str();
        if level == "#" {
            self.hash_brokers.remove(&broker_id);
            return self.is_empty();
        }
        if level == "+" {
            if let Some(child) = self.plus_child.as_mut()
                && child.remove(levels, idx + 1, broker_id)
            {
                self.plus_child = None;
            }
            return self.is_empty();
        }
        if let Some(child) = self.children.get_mut(level)
            && child.remove(levels, idx + 1, broker_id)
        {
            self.children.remove(level);
        }
        self.is_empty()
    }

    fn is_empty(&self) -> bool {
        self.exact_brokers.is_empty()
            && self.hash_brokers.is_empty()
            && self.children.is_empty()
            && self.plus_child.is_none()
    }

    fn match_segments(&self, segments: &[&str], idx: usize, out: &mut BrokerIdList) {
        for &b in &self.hash_brokers {
            if !out.contains(&b) {
                out.push(b);
            }
        }
        if idx >= segments.len() {
            for &b in &self.exact_brokers {
                if !out.contains(&b) {
                    out.push(b);
                }
            }
            return;
        }
        if let Some(child) = self.children.get(segments[idx]) {
            child.match_segments(segments, idx + 1, out);
        }
        if let Some(ref plus) = self.plus_child {
            plus.match_segments(segments, idx + 1, out);
        }
    }
}

#[derive(Default)]
struct RouterState {
    standard_root: SubTrieNode,
    dollar_root: SubTrieNode,
    by_broker: HashMap<(i32, u64), HashSet<String>>,
    live_incarnation: HashMap<i32, u64>,
    retired_incarnations: HashSet<(i32, u64)>,
    shared_weights: HashMap<(String, String), BTreeMap<(i32, u64), u32>>,
}

impl RouterState {
    fn root_mut(&mut self, filter: &TopicFilter) -> &mut SubTrieNode {
        if filter.as_str().starts_with('$') {
            &mut self.dollar_root
        } else {
            &mut self.standard_root
        }
    }

    fn is_incarnation_allowed(&self, broker_id: i32, incarnation_id: u64) -> bool {
        if self
            .retired_incarnations
            .contains(&(broker_id, incarnation_id))
        {
            return false;
        }
        match self.live_incarnation.get(&broker_id) {
            Some(&cur) => cur == incarnation_id,
            None => true,
        }
    }

    fn adopt_live_incarnation(&mut self, broker_id: i32, incarnation_id: u64) {
        if let Some(&old_inc) = self.live_incarnation.get(&broker_id) {
            if old_inc == incarnation_id {
                return;
            }
            self.purge_broker_incarnation(broker_id, old_inc);
        }
        self.retired_incarnations
            .remove(&(broker_id, incarnation_id));
        self.live_incarnation.insert(broker_id, incarnation_id);
    }

    fn add_filter(&mut self, broker_id: i32, incarnation_id: u64, filter_str: &str) {
        if !self.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        let Ok(parsed) = TopicFilter::parse(filter_str) else {
            return;
        };
        self.live_incarnation
            .entry(broker_id)
            .or_insert(incarnation_id);

        let entry = self
            .by_broker
            .entry((broker_id, incarnation_id))
            .or_default();
        if entry.insert(parsed.as_str().to_string()) {
            self.root_mut(&parsed).insert(parsed.levels(), 0, broker_id);
        }
    }

    fn remove_filter(&mut self, broker_id: i32, incarnation_id: u64, filter_str: &str) {
        if !self.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        let Ok(parsed) = TopicFilter::parse(filter_str) else {
            return;
        };
        let (removed, is_empty) = {
            let Some(entry) = self.by_broker.get_mut(&(broker_id, incarnation_id)) else {
                return;
            };
            (entry.remove(parsed.as_str()), entry.is_empty())
        };
        if removed {
            self.root_mut(&parsed).remove(parsed.levels(), 0, broker_id);
        }
        if is_empty {
            self.by_broker.remove(&(broker_id, incarnation_id));
        }
    }

    fn purge_broker_incarnation(&mut self, broker_id: i32, incarnation_id: u64) {
        if let Some(filters) = self.by_broker.remove(&(broker_id, incarnation_id)) {
            for f in filters {
                if let Ok(parsed) = TopicFilter::parse(&f) {
                    self.root_mut(&parsed).remove(parsed.levels(), 0, broker_id);
                }
            }
        }
        if self
            .live_incarnation
            .get(&broker_id)
            .is_some_and(|&inc| inc == incarnation_id)
        {
            self.live_incarnation.remove(&broker_id);
        }
        if self.retired_incarnations.len() >= MAX_RETIRED_INCARNATIONS {
            self.retired_incarnations.clear();
        }
        self.retired_incarnations
            .insert((broker_id, incarnation_id));
        self.shared_weights.retain(|_, brokers| {
            brokers.remove(&(broker_id, incarnation_id));
            !brokers.is_empty()
        });
    }
}

/// Cluster-wide broker-aggregated subscription routing trie (`TopicFilter -> BrokerIdList`).
pub struct ClusterSubRouter {
    state: RwLock<RouterState>,
    shared_rr_cursor: AtomicU64,
}

impl Default for ClusterSubRouter {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterSubRouter {
    pub fn new() -> Self {
        Self {
            state: RwLock::new(RouterState::default()),
            shared_rr_cursor: AtomicU64::new(0),
        }
    }

    pub fn set_live_incarnation(&self, broker_id: i32, incarnation_id: u64) {
        self.state
            .write()
            .adopt_live_incarnation(broker_id, incarnation_id);
    }

    pub fn apply_delta(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        added: &[String],
        removed: &[String],
    ) {
        let mut guard = self.state.write();
        if !guard.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        for f in added {
            guard.add_filter(broker_id, incarnation_id, f);
        }
        for f in removed {
            guard.remove_filter(broker_id, incarnation_id, f);
        }
    }

    pub fn replace_broker_routes(&self, broker_id: i32, incarnation_id: u64, filters: &[String]) {
        let mut guard = self.state.write();
        if !guard.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        if let Some(old_filters) = guard.by_broker.remove(&(broker_id, incarnation_id)) {
            for f in old_filters {
                if let Ok(parsed) = TopicFilter::parse(&f) {
                    guard
                        .root_mut(&parsed)
                        .remove(parsed.levels(), 0, broker_id);
                }
            }
        }
        guard
            .live_incarnation
            .entry(broker_id)
            .or_insert(incarnation_id);
        for f in filters {
            guard.add_filter(broker_id, incarnation_id, f);
        }
    }

    /// Atomically replace all `$share` subscription weights owned by `(broker_id, incarnation_id)`
    /// (clearing stale entries missed during mesh lag).
    pub fn replace_broker_shared_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        entries: &[(String, String, u32)],
    ) {
        let mut guard = self.state.write();
        if !guard.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        guard.shared_weights.retain(|_, brokers| {
            brokers.remove(&(broker_id, incarnation_id));
            !brokers.is_empty()
        });
        guard
            .live_incarnation
            .entry(broker_id)
            .or_insert(incarnation_id);
        for (share_group, filter, local_members) in entries {
            if *local_members == 0 {
                continue;
            }
            guard
                .shared_weights
                .entry((share_group.clone(), filter.clone()))
                .or_default()
                .insert((broker_id, incarnation_id), *local_members);
        }
    }

    pub fn remove_broker_incarnation(&self, broker_id: i32, incarnation_id: u64) {
        self.state
            .write()
            .purge_broker_incarnation(broker_id, incarnation_id);
    }

    pub fn match_brokers(&self, topic: &str) -> BrokerIdList {
        let mut out = BrokerIdList::new();
        if topic.is_empty() {
            return out;
        }
        let segments: SmallVec<[&str; 8]> = topic.split('/').collect();
        let guard = self.state.read();
        if topic.starts_with('$') {
            guard.dollar_root.match_segments(&segments, 0, &mut out);
        } else {
            guard.standard_root.match_segments(&segments, 0, &mut out);
        }
        out
    }

    pub fn update_shared_weight(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        share_group: &str,
        inner_filter: &str,
        local_members: u32,
    ) {
        let mut guard = self.state.write();
        if !guard.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        guard
            .live_incarnation
            .entry(broker_id)
            .or_insert(incarnation_id);
        let key = (share_group.to_string(), inner_filter.to_string());
        if local_members == 0 {
            if let Some(map) = guard.shared_weights.get_mut(&key) {
                map.remove(&(broker_id, incarnation_id));
                if map.is_empty() {
                    guard.shared_weights.remove(&key);
                }
            }
        } else {
            guard
                .shared_weights
                .entry(key)
                .or_default()
                .insert((broker_id, incarnation_id), local_members);
        }
    }

    pub fn match_shared_targets(&self, topic: &str) -> Vec<(String, String, i32)> {
        let guard = self.state.read();
        if guard.shared_weights.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for ((group, filter_str), weights) in &guard.shared_weights {
            let Ok(tf) = TopicFilter::parse(filter_str) else {
                continue;
            };
            if !tf.matches(topic) {
                continue;
            }
            let total_weight: u64 = weights.values().map(|&w| w as u64).sum();
            if total_weight == 0 {
                continue;
            }
            let tick = self.shared_rr_cursor.fetch_add(1, Ordering::Relaxed) % total_weight;
            let mut acc = 0u64;
            for (&(broker_id, _inc), &w) in weights {
                acc += w as u64;
                if tick < acc {
                    out.push((group.clone(), filter_str.clone(), broker_id));
                    break;
                }
            }
        }
        out
    }

    /// Atomically replace BOTH ordinary filters and `$share` weights owned by
    /// `(broker_id, incarnation_id)` under a single write lock.
    pub fn replace_broker_all_routes(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        filters: &[String],
        shared: &[(String, String, u32)],
    ) {
        let mut guard = self.state.write();
        if !guard.is_incarnation_allowed(broker_id, incarnation_id) {
            return;
        }
        if let Some(old_filters) = guard.by_broker.remove(&(broker_id, incarnation_id)) {
            for f in old_filters {
                if let Ok(parsed) = TopicFilter::parse(&f) {
                    guard
                        .root_mut(&parsed)
                        .remove(parsed.levels(), 0, broker_id);
                }
            }
        }
        guard.shared_weights.retain(|_, brokers| {
            brokers.remove(&(broker_id, incarnation_id));
            !brokers.is_empty()
        });
        guard
            .live_incarnation
            .entry(broker_id)
            .or_insert(incarnation_id);
        for f in filters {
            guard.add_filter(broker_id, incarnation_id, f);
        }
        for (share_group, filter, local_members) in shared {
            if *local_members == 0 {
                continue;
            }
            guard
                .shared_weights
                .entry((share_group.clone(), filter.clone()))
                .or_default()
                .insert((broker_id, incarnation_id), *local_members);
        }
    }

    pub fn broker_filters_snapshot(&self, broker_id: i32, incarnation_id: u64) -> Vec<String> {
        let guard = self.state.read();
        guard
            .by_broker
            .get(&(broker_id, incarnation_id))
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn broker_shared_snapshot(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Vec<(String, String, u32)> {
        let guard = self.state.read();
        let mut out = Vec::new();
        for ((g, f), brokers) in &guard.shared_weights {
            if let Some(&m) = brokers.get(&(broker_id, incarnation_id))
                && m > 0
            {
                out.push((g.clone(), f.clone(), m));
            }
        }
        out.sort();
        out
    }

    pub fn broker_route_digest(&self, broker_id: i32, incarnation_id: u64) -> u32 {
        let guard = self.state.read();
        let filters: Vec<String> = guard
            .by_broker
            .get(&(broker_id, incarnation_id))
            .map(|set| set.iter().cloned().collect())
            .unwrap_or_default();
        let mut shared = Vec::new();
        for ((g, f), brokers) in &guard.shared_weights {
            if let Some(&m) = brokers.get(&(broker_id, incarnation_id))
                && m > 0
            {
                shared.push((g.clone(), f.clone(), m));
            }
        }
        compute_routes_crc32(&filters, &shared)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_aggregation_wildcards_dollar_isolation_and_purge() {
        let router = ClusterSubRouter::new();
        router.set_live_incarnation(1, 100);
        router.set_live_incarnation(2, 200);
        router.apply_delta(
            1,
            100,
            &["sensors/+/temp".to_string(), "#".to_string()],
            &[],
        );
        router.apply_delta(
            2,
            200,
            &["sensors/room-1/temp".to_string(), "$SYS/#".to_string()],
            &[],
        );

        let mut matched = router.match_brokers("sensors/room-1/temp");
        matched.sort_unstable();
        assert_eq!(matched.as_slice(), &[1, 2]);

        let sys_matched = router.match_brokers("$SYS/broker/uptime");
        assert_eq!(sys_matched.as_slice(), &[2]);

        router.remove_broker_incarnation(1, 100);
        assert_eq!(router.match_brokers("sensors/room-1/temp").as_slice(), &[2]);
        assert!(router.match_brokers("other/topic").is_empty());
    }

    #[test]
    fn stale_incarnation_delta_and_replace_ignored() {
        let router = ClusterSubRouter::new();
        router.set_live_incarnation(2, 99_999);
        router.apply_delta(2, 99_999, &["old/#".to_string()], &[]);
        assert_eq!(router.match_brokers("old/a").as_slice(), &[2]);

        // New live incarnation has smaller numeric value than the previous one.
        router.set_live_incarnation(2, 42);
        router.apply_delta(2, 42, &["live/#".to_string()], &[]);
        assert!(router.match_brokers("old/a").is_empty());
        assert_eq!(router.match_brokers("live/x").as_slice(), &[2]);

        // Late TCP delta & replace for stale incarnation must not wipe live routes.
        router.apply_delta(2, 99_999, &["stale/#".to_string()], &["live/#".to_string()]);
        router.replace_broker_routes(2, 99_999, &["stale/#".to_string()]);
        router.apply_delta(2, 55_555, &["other/#".to_string()], &[]);

        assert_eq!(router.match_brokers("live/x").as_slice(), &[2]);
        assert!(router.match_brokers("stale/x").is_empty());
        assert!(router.match_brokers("other/x").is_empty());
    }

    #[test]
    fn shared_subscription_weighted_broker_selection() {
        let router = ClusterSubRouter::new();
        router.set_live_incarnation(1, 10);
        router.set_live_incarnation(2, 20);
        router.update_shared_weight(1, 10, "workers", "jobs/#", 1);
        router.update_shared_weight(2, 20, "workers", "jobs/#", 3);

        let mut b1 = 0;
        let mut b2 = 0;
        for _ in 0..40 {
            let targets = router.match_shared_targets("jobs/image/resize");
            assert_eq!(targets.len(), 1);
            if targets[0].2 == 1 {
                b1 += 1;
            } else if targets[0].2 == 2 {
                b2 += 1;
            }
        }
        assert_eq!(b1, 10);
        assert_eq!(b2, 30);
    }
}
