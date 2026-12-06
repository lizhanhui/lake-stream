//! Two-tier broker-aggregated subscription routing table (`ClusterSubRouter`).
//!
//! Replicates only `TopicFilter -> BrokerSet` (aggregated per broker via local `0 -> 1` and
//! `1 -> 0` refcount transitions, never per client) plus shared subscription weights
//! (`$share/{group}/{filter}`). Enforces `[MQTT-4.7.2-1]` `$`-prefix isolation.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use smallvec::SmallVec;

use crate::routing::TopicFilter;

/// Compact set of broker IDs matching a topic filter (inline for typical clusters).
pub type BrokerIdList = SmallVec<[i32; 8]>;

#[derive(Default)]
struct SubTrieNode {
    /// Brokers subscribed to the filter terminating at this exact node.
    exact_brokers: HashSet<i32>,
    /// Brokers subscribed to `#` terminating at this node.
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

    /// Remove `broker_id` from `levels[idx..]`. Returns `true` if this node is now completely empty.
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
    /// Per `(broker_id, incarnation_id)` set of currently active topic filters.
    by_broker: HashMap<(i32, u64), HashSet<String>>,
    /// Per `broker_id` active incarnation (prevents stale incarnations from clobbering newer ones).
    latest_incarnation: HashMap<i32, u64>,
    /// Shared subscription member counts: `(share_group, inner_filter) -> ((broker_id, incarnation) -> weight)`.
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

    fn add_filter(&mut self, broker_id: i32, incarnation_id: u64, filter_str: &str) {
        let Ok(parsed) = TopicFilter::parse(filter_str) else {
            return;
        };
        if self
            .latest_incarnation
            .get(&broker_id)
            .is_some_and(|&inc| inc != incarnation_id)
        {
            // Clear stale incarnation before adopting the new one.
            let stale_inc = self.latest_incarnation[&broker_id];
            self.purge_broker_incarnation(broker_id, stale_inc);
        }
        self.latest_incarnation.insert(broker_id, incarnation_id);

        let entry = self
            .by_broker
            .entry((broker_id, incarnation_id))
            .or_default();
        if entry.insert(parsed.as_str().to_string()) {
            self.root_mut(&parsed).insert(parsed.levels(), 0, broker_id);
        }
    }

    fn remove_filter(&mut self, broker_id: i32, incarnation_id: u64, filter_str: &str) {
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
            .latest_incarnation
            .get(&broker_id)
            .is_some_and(|&inc| inc == incarnation_id)
        {
            self.latest_incarnation.remove(&broker_id);
        }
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

    /// Apply a delta of added and removed topic filters for `(broker_id, incarnation_id)`.
    pub fn apply_delta(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        added: &[String],
        removed: &[String],
    ) {
        let mut guard = self.state.write();
        for f in added {
            guard.add_filter(broker_id, incarnation_id, f);
        }
        for f in removed {
            guard.remove_filter(broker_id, incarnation_id, f);
        }
    }

    /// Replace all routes for `(broker_id, incarnation_id)` with `filters` (used during startup
    /// hydration or anti-entropy reconciliation).
    pub fn replace_broker_routes(&self, broker_id: i32, incarnation_id: u64, filters: &[String]) {
        let mut guard = self.state.write();
        guard.purge_broker_incarnation(broker_id, incarnation_id);
        for f in filters {
            guard.add_filter(broker_id, incarnation_id, f);
        }
    }

    /// Purge all routes owned by an expired or restarted `(broker_id, incarnation_id)`.
    pub fn remove_broker_incarnation(&self, broker_id: i32, incarnation_id: u64) {
        self.state
            .write()
            .purge_broker_incarnation(broker_id, incarnation_id);
    }

    /// Fast hot-path lookup returning all `broker_id`s with at least one matching subscriber
    /// for concrete `topic` (enforcing `[MQTT-4.7.2-1]` `$` root isolation).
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

    /// Update active local member weight for a `$share/{group}/{filter}` subscription on a broker.
    pub fn update_shared_weight(
        &self,
        broker_id: i32,
        incarnation_id: u64,
        share_group: &str,
        inner_filter: &str,
        local_members: u32,
    ) {
        let mut guard = self.state.write();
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

    /// Return all `(share_group, inner_filter, chosen_broker_id)` targets for QoS 0 shared
    /// subscriptions whose `inner_filter` matches `topic`, choosing one broker per group via
    /// weighted round-robin.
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

    /// Compute a deterministic CRC32 digest over the active filter set for `(broker_id, incarnation_id)`
    /// for 5-second anti-entropy verification.
    pub fn broker_route_digest(&self, broker_id: i32, incarnation_id: u64) -> u32 {
        let guard = self.state.read();
        let Some(filters) = guard.by_broker.get(&(broker_id, incarnation_id)) else {
            return 0;
        };
        let mut sorted: Vec<&str> = filters.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        let mut hasher = crc32fast::Hasher::new();
        for f in sorted {
            hasher.update(f.as_bytes());
            hasher.update(&[0]);
        }
        hasher.finalize()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_aggregation_wildcards_dollar_isolation_and_purge() {
        let router = ClusterSubRouter::new();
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

        // `$SYS` must never match broker 1's `#`
        let sys_matched = router.match_brokers("$SYS/broker/uptime");
        assert_eq!(sys_matched.as_slice(), &[2]);

        // Purging broker 1 removes all its wildcard bits cleanly
        router.remove_broker_incarnation(1, 100);
        assert_eq!(router.match_brokers("sensors/room-1/temp").as_slice(), &[2]);
        assert!(router.match_brokers("other/topic").is_empty());
    }

    #[test]
    fn shared_subscription_weighted_broker_selection() {
        let router = ClusterSubRouter::new();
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
