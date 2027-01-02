use std::collections::HashSet;

use super::*;

struct InMemoryAtgModel {
    thresholds: Vec<u32>,
    next_stream_id: u32,
    snap: AtgSnapshot,
    generalized: HashSet<u64>,
}

impl InMemoryAtgModel {
    fn new(thresholds: Vec<u32>) -> Self {
        Self {
            thresholds,
            next_stream_id: 1,
            snap: AtgSnapshot::default(),
            generalized: HashSet::new(),
        }
    }

    fn threshold(&self, depth: usize) -> u32 {
        partition_client::broker::algo::atg_threshold_for_depth(&self.thresholds, depth)
    }

    fn resolve_or_create(&mut self, topic: &str) -> StreamId {
        if let Some(sid) = self.snap.resolve_fast(topic) {
            return sid;
        }
        let segments: Vec<&str> = topic.split('/').collect();
        let ns = NamespaceRoot::for_first_segment(segments[0]);
        let mut cur = ns.root_node_id();
        for (depth, &seg) in segments.iter().enumerate() {
            let threshold = self.threshold(depth);
            let view = self.snap.nodes.entry(cur).or_default();
            if let Some(&exact_id) = view.exact_children.get(seg) {
                cur = exact_id;
                continue;
            }
            if self.generalized.contains(&cur) || threshold == 0 {
                let wild = derive_child_node_id(cur, BranchKind::GeneralizedWildcard, b"+");
                view.generalized_child = Some(wild);
                self.generalized.insert(cur);
                cur = wild;
                continue;
            }
            let exact = derive_child_node_id(cur, BranchKind::ExactSegment, seg.as_bytes());
            view.exact_children.insert(seg.into(), exact);
            if view.exact_children.len() as u32 >= threshold {
                let wild = derive_child_node_id(cur, BranchKind::GeneralizedWildcard, b"+");
                view.generalized_child = Some(wild);
                self.generalized.insert(cur);
            }
            cur = exact;
        }
        let view = self.snap.nodes.entry(cur).or_default();
        if let Some(sid) = view.terminal_stream_id {
            return sid;
        }
        let sid = StreamId(self.next_stream_id);
        self.next_stream_id += 1;
        view.terminal_stream_id = Some(sid);
        sid
    }
}

#[test]
fn atg_exact_before_generalized_and_dollar_isolation() {
    let mut model = InMemoryAtgModel::new(vec![2, 2]);
    let s_a = model.resolve_or_create("a/x");
    let s_b = model.resolve_or_create("b/x");
    let s_c = model.resolve_or_create("c/x");
    let s_d = model.resolve_or_create("d/x");
    assert_ne!(s_a, s_b);
    assert_ne!(s_a, s_c);
    assert_eq!(s_c, s_d); // generalized to +/x
    assert_eq!(model.resolve_or_create("a/x"), s_a); // exact-before-generalized preserved!

    let s_sys = model.resolve_or_create("$SYS/broker/uptime");
    let all_filter = TopicFilter::parse("#").unwrap();
    let matched = model.snap.match_streams(&all_filter);
    assert!(!matched.contains(&s_sys));
    assert!(matched.contains(&s_a));
    assert!(matched.contains(&s_c));
}
