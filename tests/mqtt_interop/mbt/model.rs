//! Reference broker model, OASIS §4.7 topic matcher, and deterministic SplitMix64 PRNG.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use protocol_mqtt::codec::QoS;

use super::will::ClosedSession;

pub(super) const TOPICS: &[&str] = &["mbt/a", "mbt/a/1", "mbt/a/2", "mbt/b/1", "$sys/mbt/1"];
pub(super) const FILTERS: &[&str] = &[
    "mbt/a",
    "mbt/a/+",
    "mbt/#",
    "+/a/+",
    "#",
    "$sys/mbt/+",
    "$share/g1/mbt/a/+",
];
pub(super) const CLIENT_IDS: &[&str] = &["mbt-c0", "mbt-c1", "mbt-c2"];

/// Deterministic SplitMix64 PRNG (zero extra crate dependencies).
pub(super) struct Rng(u64);

impl Rng {
    pub(super) fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub(super) fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(super) fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    pub(super) fn bool(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }

    pub(super) fn choose<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        &slice[self.usize(slice.len())]
    }
}

/// Independent OASIS MQTT §4.7 topic filter matcher (including `[MQTT-4.7.2-1]` `$`-isolation).
pub(super) fn parse_share(filter: &str) -> Option<(&str, &str)> {
    let rest = filter.strip_prefix("$share/")?;
    let (group, inner) = rest.split_once('/')?;
    if group.is_empty() || inner.is_empty() {
        return None;
    }
    Some((group, inner))
}

pub(super) fn topic_matches(filter: &str, topic: &str) -> bool {
    let inner = parse_share(filter).map(|(_, f)| f).unwrap_or(filter);
    // [MQTT-4.7.2-1]: Wildcard filter starting with '+' or '#' MUST NOT match '$'-prefixed topics.
    if topic.starts_with('$') && (inner.starts_with('+') || inner.starts_with('#')) {
        return false;
    }
    let f_levels: Vec<&str> = inner.split('/').collect();
    let t_levels: Vec<&str> = topic.split('/').collect();
    let mut fi = 0;
    let mut ti = 0;
    while fi < f_levels.len() {
        match f_levels[fi] {
            "#" => return true,
            "+" => {
                if ti >= t_levels.len() {
                    return false;
                }
                fi += 1;
                ti += 1;
            }
            lit => {
                if ti >= t_levels.len() || t_levels[ti] != lit {
                    return false;
                }
                fi += 1;
                ti += 1;
            }
        }
    }
    ti == t_levels.len()
}

#[derive(Clone, Debug)]
pub(super) struct ModelSub {
    pub(super) max_qos: QoS,
    pub(super) no_local: bool,
    pub(super) retain_as_published: bool,
    pub(super) sub_id: Option<u32>,
}

#[derive(Clone, Debug)]
pub(super) struct ModelWill {
    pub(super) topic: String,
    pub(super) payload: Bytes,
    pub(super) qos: QoS,
    pub(super) retain: bool,
    pub(super) delay_secs: u32,
    pub(super) user_properties: Vec<(String, String)>,
}

#[derive(Clone, Debug)]
pub(super) struct RetainedEntry {
    pub(super) publisher_id: String,
    pub(super) payload: Bytes,
    pub(super) qos: QoS,
    pub(super) user_properties: Vec<(String, String)>,
    pub(super) payload_format_indicator: Option<u8>,
    pub(super) content_type: Option<String>,
}

#[derive(Clone, Debug)]
pub(super) struct ExpectedMsg {
    pub(super) topic: String,
    pub(super) payload: Bytes,
    pub(super) max_expected_qos: QoS,
    pub(super) user_properties: Vec<(String, String)>,
    pub(super) payload_format_indicator: Option<u8>,
    pub(super) content_type: Option<String>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ModelSession {
    pub(super) subscriptions: BTreeMap<String, ModelSub>,
    pub(super) offline_expected: Vec<ExpectedMsg>,
    pub(super) closed: Option<ClosedSession<ModelWill>>,
}

/// Compute the merged non-shared subscription match for `session` on `topic` published by `publisher_id`.
pub(super) fn match_non_shared(
    session: &ModelSession,
    subscriber_id: &str,
    publisher_id: &str,
    topic: &str,
) -> Option<(QoS, bool /* retain_as_published */, BTreeSet<u32>)> {
    let mut matched = false;
    let mut max_qos = QoS::AtMostOnce;
    let mut any_rap = false;
    let mut all_no_local = true;
    let mut sub_ids = BTreeSet::new();
    for (filter, sub) in &session.subscriptions {
        if parse_share(filter).is_some() {
            continue;
        }
        if !topic_matches(filter, topic) {
            continue;
        }
        matched = true;
        if (sub.max_qos as u8) > (max_qos as u8) {
            max_qos = sub.max_qos;
        }
        any_rap |= sub.retain_as_published;
        all_no_local &= sub.no_local;
        if let Some(sid) = sub.sub_id {
            sub_ids.insert(sid);
        }
    }
    if !matched {
        return None;
    }
    if all_no_local && subscriber_id == publisher_id {
        return None;
    }
    Some((max_qos, any_rap, sub_ids))
}
