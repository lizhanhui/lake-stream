//! Immutable RAM snapshot of the `AdaptiveTrieGeneralization` prefix trie.

use std::collections::{HashMap, HashSet};

use common::types::StreamId;
pub use partition_client::broker::algo::derive_atg_child_node_id as derive_child_node_id;
pub use partition_client::broker::{
    AtgBranchKind as BranchKind, AtgNamespaceRoot as NamespaceRoot, ROOT_DOLLAR, ROOT_STANDARD,
};

use crate::routing::TopicFilter;

#[derive(Debug, Clone, Default)]
pub(super) struct AtgNodeView {
    pub(super) exact_children: HashMap<Box<str>, u64>,
    pub(super) generalized_child: Option<u64>,
    pub(super) terminal_stream_id: Option<StreamId>,
}

/// Immutable RAM snapshot of the `AdaptiveTrieGeneralization` prefix trie.
#[derive(Debug, Clone, Default)]
pub struct AtgSnapshot {
    pub(super) max_epoch: u64,
    pub(super) nodes: HashMap<u64, AtgNodeView>,
}

impl AtgSnapshot {
    pub fn max_epoch(&self) -> u64 {
        self.max_epoch
    }

    /// Lock-free exact-before-generalized lookup for a concrete `/` topic.
    pub fn resolve_fast(&self, topic: &str) -> Option<StreamId> {
        if topic.is_empty() {
            return None;
        }
        let mut segments = topic.split('/');
        let first = segments.next()?;
        let mut cur = NamespaceRoot::for_first_segment(first).root_node_id();

        for seg in std::iter::once(first).chain(segments) {
            let node = self.nodes.get(&cur)?;
            if let Some(&exact_next) = node.exact_children.get(seg) {
                cur = exact_next;
            } else {
                cur = node.generalized_child?;
            }
        }
        self.nodes.get(&cur)?.terminal_stream_id
    }

    /// Expand a subscription [`TopicFilter`] (`+` / `#`) into all matching LakeStream `StreamId`s,
    /// enforcing `[MQTT-4.7.2-1]` `$`-prefix namespace isolation.
    pub fn match_streams(&self, filter: &TopicFilter) -> Vec<StreamId> {
        let levels = filter.levels();
        let Some(first) = levels.first() else {
            return Vec::new();
        };
        let root_id = NamespaceRoot::for_first_segment(first).root_node_id();
        let mut out = HashSet::new();
        self.match_recursive(root_id, levels, 0, &mut out);
        let mut res: Vec<StreamId> = out.into_iter().collect();
        res.sort_by_key(|s| s.0);
        res
    }

    fn match_recursive(
        &self,
        node_id: u64,
        levels: &[String],
        idx: usize,
        out: &mut HashSet<StreamId>,
    ) {
        let Some(node) = self.nodes.get(&node_id) else {
            return;
        };
        if idx >= levels.len() {
            if let Some(sid) = node.terminal_stream_id {
                out.insert(sid);
            }
            return;
        }

        let level = levels[idx].as_str();
        if level == "#" {
            self.collect_subtree_streams(node_id, out);
            return;
        }
        if level == "+" {
            for &child in node.exact_children.values() {
                self.match_recursive(child, levels, idx + 1, out);
            }
            if let Some(wild) = node.generalized_child {
                self.match_recursive(wild, levels, idx + 1, out);
            }
            return;
        }

        if let Some(&exact) = node.exact_children.get(level) {
            self.match_recursive(exact, levels, idx + 1, out);
        }
        if let Some(wild) = node.generalized_child {
            self.match_recursive(wild, levels, idx + 1, out);
        }
        if idx + 1 < levels.len() && levels[idx + 1] == "#" {
            if let Some(&exact) = node.exact_children.get(level) {
                self.collect_subtree_streams(exact, out);
            }
            if let Some(wild) = node.generalized_child {
                self.collect_subtree_streams(wild, out);
            }
        }
    }

    fn collect_subtree_streams(&self, node_id: u64, out: &mut HashSet<StreamId>) {
        let Some(node) = self.nodes.get(&node_id) else {
            return;
        };
        if let Some(sid) = node.terminal_stream_id {
            out.insert(sid);
        }
        for &child in node.exact_children.values() {
            self.collect_subtree_streams(child, out);
        }
        if let Some(wild) = node.generalized_child {
            self.collect_subtree_streams(wild, out);
        }
    }
}
