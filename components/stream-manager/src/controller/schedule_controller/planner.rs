//! Pure placement policy. Input is ordered by stable address, never hash iteration.
use crate::{allocator::Allocator, metadata::NodeRow};
use common::{
    schedule::{LoadReport, ScheduleConfig, StreamLoad},
    types::NodeState,
};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[derive(Clone)]
pub(super) struct Sample {
    pub at: Instant,
    pub load: LoadReport,
    pub windows: u32,
    pub ingest: u64,
}

impl Sample {
    pub fn next(old: Option<&Self>, mut load: LoadReport, at: Instant) -> Option<Self> {
        if load.incarnation == 0 || !(8_000..=20_000).contains(&load.elapsed_ms) {
            return None;
        }
        let mut ingest = load.primary.saturating_add(load.secondary);
        let mut windows = 1;
        if let Some(old) = old.filter(|o| {
            o.load.incarnation == load.incarnation
                && at.duration_since(o.at) <= Duration::from_secs(20)
        }) {
            if old.load.sequence >= load.sequence {
                return None;
            }
            if old.load.sequence.checked_add(1) == Some(load.sequence)
                && !old.load.impaired
                && !load.impaired
            {
                let weight = 1.0 - (-(load.elapsed_ms as f64) / 30_000.0).exp();
                let smooth = |prev: u64, next: u64| {
                    (prev as f64 * (1.0 - weight) + next as f64 * weight).round() as u64
                };
                ingest = smooth(old.ingest, ingest);
                windows = old.windows.saturating_add(1);
                for s in &mut load.streams {
                    if let Some(p) = old
                        .load
                        .streams
                        .iter()
                        .find(|p| (p.stream, p.epoch, p.role) == (s.stream, s.epoch, s.role))
                    {
                        s.rate = smooth(p.rate, s.rate);
                    }
                }
            }
        }
        Some(Self {
            at,
            load,
            windows,
            ingest,
        })
    }
}

pub(super) type Pool = BTreeMap<String, (NodeRow, Sample)>;
#[derive(Clone, Debug)]
pub(super) struct Candidate {
    pub source: String,
    pub target: String,
    pub row: StreamLoad,
    gain: u128,
    peak_drop: u64,
}

pub(super) fn candidates(cfg: &ScheduleConfig, pool: &Pool) -> Vec<Candidate> {
    let mut ranked: Vec<_> = pool.iter().collect();
    ranked.sort_by_key(|(_, (_, s))| s.ingest);
    let total: u128 = ranked.iter().map(|(_, (_, s))| s.ingest as u128).sum();
    let mean = total / (ranked.len().max(1) as u128);
    let mut result = Vec::new();
    for (source, (_, src)) in ranked.iter().rev().take(4).copied() {
        if src.ingest as u128 <= mean {
            continue;
        }
        for row in &src.load.streams {
            if row.epoch == 0
                || row.rate == 0
                || row.rate > src.ingest
                || row.capacity == 0
                || row.filled < u64::from(row.capacity).div_ceil(4)
                || row.filled > row.capacity as u64
                || (!cfg.stream_ids.is_empty() && !cfg.stream_ids.contains(&row.stream))
            {
                continue;
            }
            for (target, (_, dst)) in ranked.iter().take(8).copied() {
                if dst.ingest as u128 >= mean
                    || dst.load.streams.iter().any(|s| s.stream == row.stream)
                {
                    continue;
                }
                let after = dst.ingest.saturating_add(row.rate);
                let peak_drop = src.ingest.saturating_sub(after.max(src.ingest - row.rate));
                if after as u128 * 100 > cfg.ingest_bytes_per_sec as u128 * 75
                    || peak_drop as u128 * 100 < cfg.ingest_bytes_per_sec as u128 * 5
                {
                    continue;
                }
                result.push(Candidate {
                    source: source.clone(),
                    target: target.clone(),
                    row: row.clone(),
                    gain: row.rate as u128 * (src.ingest - after) as u128,
                    peak_drop,
                });
            }
        }
    }
    result.sort_by_key(|c| {
        (
            std::cmp::Reverse((c.gain, c.peak_drop)),
            c.row.stream,
            c.row.role,
            c.target.clone(),
        )
    });
    result
}

fn collisions(nodes: &[&NodeRow]) -> [usize; 3] {
    let mut counts = [0; 3];
    for (i, a) in nodes.iter().enumerate() {
        for b in &nodes[..i] {
            let az = a.availability_zone == b.availability_zone;
            counts[0] += usize::from(az);
            counts[1] += usize::from(az && a.placement_group == b.placement_group);
            counts[2] +=
                usize::from(Allocator::fault_domain(&a.addr) == Allocator::fault_domain(&b.addr));
        }
    }
    counts
}

pub(super) fn placement<'a>(
    cfg: &ScheduleConfig,
    pool: &'a Pool,
    c: &Candidate,
    old: &[String],
    extra_arena: u64,
) -> Option<Vec<&'a NodeRow>> {
    let role = c.row.role as usize;
    if old.len() < 2 || old.get(role)? != &c.source || old.contains(&c.target) || extra_arena == 0 {
        return None;
    }
    let mut nodes = Vec::new();
    for (i, addr) in old.iter().enumerate() {
        let (node, s) = pool.get(addr)?;
        if old[..i].contains(addr) || node.state != NodeState::Alive {
            return None;
        }
        let matching = s.load.streams.iter().find(|s| {
            s.stream == c.row.stream
                && s.epoch == c.row.epoch
                && s.role as usize == i
                && s.extent == c.row.extent
        })?;
        if matching.rate.abs_diff(c.row.rate) > c.row.rate / 4 {
            return None;
        }
        nodes.push(node);
    }
    let before = collisions(&nodes);
    nodes[role] = &pool.get(&c.target)?.0;
    if collisions(&nodes).iter().zip(before).any(|(a, b)| *a > b) {
        return None;
    }
    for (i, node) in nodes.iter().enumerate() {
        let r = &pool.get(&node.addr)?.1.load;
        let extra_out = if i == 0 && role == 0 {
            c.row.rate as u128 * (old.len() - 1) as u128
        } else {
            0
        };
        if node.state != NodeState::Alive
            || r.impaired
            || r.arena_limit == 0
            || (r.arena_used as u128 + extra_arena as u128) * 5 > r.arena_limit as u128 * 4
            || (r.outbound as u128 + extra_out) * 5 > cfg.outbound_bytes_per_sec as u128 * 4
        {
            return None;
        }
    }
    Some(nodes)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (ScheduleConfig, Pool) {
        let cfg = ScheduleConfig {
            ingest_bytes_per_sec: 100,
            outbound_bytes_per_sec: 100,
            ..Default::default()
        };
        let pool = [90, 80, 70, 0]
            .into_iter()
            .enumerate()
            .map(|(role, rate)| {
                let addr = format!("n{role}:1");
                let node = NodeRow {
                    node_id: addr.clone(),
                    addr: addr.clone(),
                    heartbeat_interval_ms: 1000,
                    state: NodeState::Alive,
                    drain_mode: None,
                    availability_zone: addr.clone(),
                    placement_group: String::new(),
                    incarnation_id: 1,
                    journal_enabled: false,
                };
                let mut load = LoadReport {
                    arena_limit: 1000,
                    elapsed_ms: 10_000,
                    primary: rate,
                    incarnation: 1,
                    sequence: 1,
                    ..Default::default()
                };
                if role != 3 {
                    load.streams.push(StreamLoad {
                        stream: 42,
                        epoch: 17,
                        extent: 1,
                        role: role as u8,
                        rate: 32,
                        filled: 50,
                        capacity: 100,
                    });
                }
                (
                    addr,
                    (node, Sample::next(None, load, Instant::now()).unwrap()),
                )
            })
            .collect();
        (cfg, pool)
    }
    #[test]
    fn scale_out_preserves_roles_domains_and_headroom() {
        let (cfg, mut pool) = fixture();
        let old = vec!["n0:1".to_string(), "n1:1".into(), "n2:1".into()];
        let ranked = candidates(&cfg, &pool);
        let c = &ranked[0];
        assert_eq!(c.row.role, 0);
        assert_eq!(
            placement(&cfg, &pool, c, &old, 100)
                .unwrap()
                .iter()
                .map(|n| n.addr.as_str())
                .collect::<Vec<_>>(),
            ["n3:1", "n1:1", "n2:1"]
        );
        assert!(placement(&cfg, &pool, c, &old, 801).is_none());
        pool.get_mut("n3:1").unwrap().1.load.outbound = 17;
        assert!(placement(&cfg, &pool, c, &old, 100).is_none());
        let secondary = ranked.iter().find(|c| c.row.role == 1).unwrap();
        assert_eq!(
            placement(&cfg, &pool, secondary, &old, 100).unwrap()[0].addr,
            "n0:1"
        );
        pool.get_mut("n3:1").unwrap().0.availability_zone = "n2:1".into();
        assert!(placement(&cfg, &pool, secondary, &old, 100).is_none());
    }
    #[test]
    fn duplicates_and_restarts_do_not_build_history() {
        let (_, pool) = fixture();
        let s = &pool["n0:1"].1;
        assert!(Sample::next(Some(s), s.load.clone(), s.at).is_none());
        let mut load = s.load.clone();
        load.incarnation += 1;
        assert_eq!(Sample::next(Some(s), load, s.at).unwrap().windows, 1);
    }
    #[test]
    fn no_gain_from_shifting_an_indivisible_hotspot() {
        let (cfg, mut pool) = fixture();
        for (_, s) in pool.values_mut() {
            for row in &mut s.load.streams {
                row.rate = s.ingest;
            }
        }
        assert!(candidates(&cfg, &pool).is_empty());
    }
}
