//! Pure placement policy. Input is ordered by stable address, never hash iteration.
use crate::{allocator::Allocator, metadata::NodeRow, metrics::ScheduleSkipReason};
use common::{
    schedule::{LoadReport, ScheduleConfig, StreamLoad},
    types::NodeState,
};
use std::{
    collections::{BTreeMap, HashMap},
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
        // Reject delayed/reordered reports from a superseded incarnation so they
        // never clobber a newer incarnation's sample cache.
        if let Some(old) = old
            && load.incarnation < old.load.incarnation
        {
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
                load.outbound = smooth(old.load.outbound, load.outbound);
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

/// Exact integer proxy for cluster write-ingest variance `N^2 * C^2 * V`:
/// `N * sum(b_i^2) - (sum(b_i))^2`.
/// Strictly monotonic with `V` for any homogeneous pool of fixed size `N`.
pub(super) fn variance_scaled(pool: &Pool) -> u128 {
    let n = pool.len() as u128;
    if n <= 1 {
        return 0;
    }
    let mut sum = 0u128;
    let mut sum_sq = 0u128;
    for (_, s) in pool.values() {
        let b = u128::from(s.ingest);
        sum = sum.saturating_add(b);
        sum_sq = sum_sq.saturating_add(b.saturating_mul(b));
    }
    n.saturating_mul(sum_sq)
        .saturating_sub(sum.saturating_mul(sum))
}

#[derive(Clone, Debug)]
pub(super) struct Candidate {
    pub source: String,
    pub target: String,
    pub row: StreamLoad,
    pub gain: u128,
    pub peak_drop: u64,
    pub fill_bps: u64,
    pub dst_flush_backlog: u32,
    pub projected_primaries: u32,
}

pub(super) fn candidates(
    cfg: &ScheduleConfig,
    pool: &Pool,
    primary_counts: &HashMap<String, u32>,
) -> (Vec<Candidate>, Option<ScheduleSkipReason>) {
    let mut ranked: Vec<_> = pool.iter().collect();
    ranked.sort_by_key(|(_, (_, s))| s.ingest);
    let global_max = ranked.last().map_or(0, |(_, (_, s))| s.ingest);
    let total: u128 = ranked.iter().map(|(_, (_, s))| u128::from(s.ingest)).sum();
    let mean = total / (ranked.len().max(1) as u128);
    let mut result = Vec::new();
    let mut saw_indivisible = false;
    let mut saw_headroom_reject = false;

    for (source, (_, src)) in ranked.iter().rev().take(4).copied() {
        if u128::from(src.ingest) <= mean {
            continue;
        }
        for row in &src.load.streams {
            if row.epoch == 0
                || row.rate == 0
                || row.rate > src.ingest
                || row.capacity == 0
                || row.filled < u64::from(row.capacity).div_ceil(4)
                || row.filled > u64::from(row.capacity)
                || (!cfg.stream_ids.is_empty() && !cfg.stream_ids.contains(&row.stream))
            {
                continue;
            }
            for (target, (_, dst)) in ranked.iter().take(8).copied() {
                if u128::from(dst.ingest) >= mean
                    || dst.load.streams.iter().any(|s| s.stream == row.stream)
                {
                    continue;
                }
                let after = dst.ingest.saturating_add(row.rate);
                let Some(headroom_gain) = src.ingest.checked_sub(after) else {
                    saw_indivisible = true;
                    continue;
                };
                if headroom_gain == 0 {
                    saw_indivisible = true;
                    continue;
                }
                if after > global_max
                    || u128::from(after) * 100 > u128::from(cfg.ingest_bytes_per_sec) * 75
                {
                    saw_headroom_reject = true;
                    continue;
                }
                let peak_drop = src.ingest.saturating_sub(after.max(src.ingest - row.rate));
                if u128::from(peak_drop) * 100 < u128::from(cfg.ingest_bytes_per_sec) * 5 {
                    continue;
                }
                let fill_bps = row.filled.saturating_mul(10_000) / u64::from(row.capacity);
                let base_primaries = primary_counts.get(target).copied().unwrap_or(0);
                let projected_primaries = base_primaries + u32::from(row.role == 0);
                result.push(Candidate {
                    source: source.clone(),
                    target: target.clone(),
                    row: row.clone(),
                    gain: u128::from(row.rate) * u128::from(headroom_gain),
                    peak_drop,
                    fill_bps,
                    dst_flush_backlog: dst.load.flush_backlog,
                    projected_primaries,
                });
            }
        }
    }
    result.sort_by_key(|c| {
        (
            std::cmp::Reverse(c.gain),
            std::cmp::Reverse(c.peak_drop),
            std::cmp::Reverse(c.fill_bps),
            c.dst_flush_backlog,
            c.projected_primaries,
            c.row.stream,
            c.row.role,
            c.target.clone(),
        )
    });
    let skip_reason = if result.is_empty() {
        Some(if saw_indivisible {
            ScheduleSkipReason::IndivisibleHotspot
        } else if saw_headroom_reject {
            ScheduleSkipReason::Headroom
        } else {
            ScheduleSkipReason::NoGain
        })
    } else {
        None
    };
    (result, skip_reason)
}

pub(crate) fn collisions(nodes: &[&NodeRow]) -> [usize; 3] {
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
) -> Result<Vec<&'a NodeRow>, ScheduleSkipReason> {
    let role = c.row.role as usize;
    if old.len() < 2 || extra_arena == 0 {
        return Err(ScheduleSkipReason::Unsupported);
    }
    if old.get(role) != Some(&c.source) || old.contains(&c.target) {
        return Err(ScheduleSkipReason::Stale);
    }
    let mut nodes = Vec::with_capacity(old.len());
    for (i, addr) in old.iter().enumerate() {
        let Some((node, s)) = pool.get(addr) else {
            return Err(ScheduleSkipReason::Stale);
        };
        if old[..i].contains(addr) || node.state != NodeState::Alive {
            return Err(ScheduleSkipReason::Stale);
        }
        let Some(matching) = s.load.streams.iter().find(|s| {
            s.stream == c.row.stream
                && s.epoch == c.row.epoch
                && s.role as usize == i
                && s.extent == c.row.extent
        }) else {
            return Err(ScheduleSkipReason::Stale);
        };
        if matching.rate.abs_diff(c.row.rate) > c.row.rate / 4 {
            return Err(ScheduleSkipReason::Stale);
        }
        nodes.push(node);
    }
    let before = collisions(&nodes);
    let Some((target_node, _)) = pool.get(&c.target) else {
        return Err(ScheduleSkipReason::Stale);
    };
    nodes[role] = target_node;
    if collisions(&nodes).iter().zip(before).any(|(a, b)| *a > b) {
        return Err(ScheduleSkipReason::Topology);
    }
    for (i, node) in nodes.iter().enumerate() {
        let Some((_, sample)) = pool.get(&node.addr) else {
            return Err(ScheduleSkipReason::Stale);
        };
        let r = &sample.load;
        let extra_out = if i == 0 && role == 0 {
            u128::from(c.row.rate) * (old.len() - 1) as u128
        } else {
            0
        };
        if node.state != NodeState::Alive
            || r.impaired
            || r.arena_limit == 0
            || (u128::from(r.arena_used) + u128::from(extra_arena)) * 5
                > u128::from(r.arena_limit) * 4
            || (u128::from(r.outbound) + extra_out) * 5 > u128::from(cfg.outbound_bytes_per_sec) * 4
        {
            return Err(ScheduleSkipReason::Headroom);
        }
    }
    Ok(nodes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_node(
        addr: &str,
        az: &str,
        rate: u64,
        stream: Option<(u32, u8, u64)>,
    ) -> (NodeRow, Sample) {
        let node = NodeRow {
            node_id: addr.to_string(),
            addr: addr.to_string(),
            heartbeat_interval_ms: 1000,
            state: NodeState::Alive,
            drain_mode: None,
            availability_zone: az.to_string(),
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
        if let Some((sid, role, srate)) = stream {
            load.streams.push(StreamLoad {
                stream: sid,
                epoch: 17,
                extent: 1,
                role,
                rate: srate,
                ops: 10,
                filled: 50,
                capacity: 100,
                age_secs: 700,
            });
        }
        (node, Sample::next(None, load, Instant::now()).unwrap())
    }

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
                let stream = (role != 3).then_some((42, role as u8, 32));
                (addr.clone(), mk_node(&addr, &addr, rate, stream))
            })
            .collect();
        (cfg, pool)
    }

    #[test]
    fn scale_out_preserves_roles_domains_and_headroom() {
        let (cfg, mut pool) = fixture();
        let old = vec!["n0:1".to_string(), "n1:1".into(), "n2:1".into()];
        let (ranked, skip) = candidates(&cfg, &pool, &HashMap::new());
        assert!(skip.is_none());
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
        assert_eq!(
            placement(&cfg, &pool, c, &old, 801).unwrap_err(),
            ScheduleSkipReason::Headroom
        );
        pool.get_mut("n3:1").unwrap().1.load.outbound = 17;
        assert_eq!(
            placement(&cfg, &pool, c, &old, 100).unwrap_err(),
            ScheduleSkipReason::Headroom
        );
        let secondary = ranked.iter().find(|c| c.row.role == 1).unwrap();
        assert_eq!(
            placement(&cfg, &pool, secondary, &old, 100).unwrap()[0].addr,
            "n0:1"
        );
        pool.get_mut("n3:1").unwrap().0.availability_zone = "n2:1".into();
        assert_eq!(
            placement(&cfg, &pool, secondary, &old, 100).unwrap_err(),
            ScheduleSkipReason::Topology
        );
    }

    #[test]
    fn duplicates_restarts_and_stale_incarnations_are_handled_safely() {
        let (_, pool) = fixture();
        let s = &pool["n0:1"].1;
        // Duplicate sequence rejected.
        assert!(Sample::next(Some(s), s.load.clone(), s.at).is_none());
        // New incarnation resets warmup windows to 1.
        let mut newer = s.load.clone();
        newer.incarnation = 2;
        let s2 = Sample::next(Some(s), newer, s.at).unwrap();
        assert_eq!(s2.windows, 1);
        // Delayed report from older incarnation is rejected (must not clobber).
        let mut stale = s.load.clone();
        stale.sequence = 99;
        assert!(Sample::next(Some(&s2), stale, s.at).is_none());
    }

    #[test]
    fn no_gain_from_shifting_an_indivisible_hotspot() {
        let (cfg, mut pool) = fixture();
        for (_, s) in pool.values_mut() {
            for row in &mut s.load.streams {
                row.rate = s.ingest;
            }
        }
        let (ranked, skip) = candidates(&cfg, &pool, &HashMap::new());
        assert!(ranked.is_empty());
        assert_eq!(skip, Some(ScheduleSkipReason::IndivisibleHotspot));
    }

    #[test]
    fn ties_prefer_higher_tail_fill_and_fewer_projected_primaries() {
        let cfg = ScheduleConfig {
            ingest_bytes_per_sec: 100,
            outbound_bytes_per_sec: 100,
            ..Default::default()
        };
        let mut pool = BTreeMap::new();
        let (n0, mut s0) = mk_node("n0:1", "az0", 90, Some((10, 0, 30)));
        s0.load.streams[0].filled = 30;
        s0.load.streams.push(StreamLoad {
            stream: 11,
            epoch: 17,
            extent: 1,
            role: 0,
            rate: 30,
            ops: 10,
            filled: 80, // higher fill = lower transition cost
            capacity: 100,
            age_secs: 700,
        });
        pool.insert("n0:1".into(), (n0, s0));
        pool.insert("n1:1".into(), mk_node("n1:1", "az1", 0, None));
        pool.insert("n2:1".into(), mk_node("n2:1", "az2", 0, None));

        let mut primaries = HashMap::new();
        primaries.insert("n1:1".into(), 5);
        primaries.insert("n2:1".into(), 1);

        let (ranked, _) = candidates(&cfg, &pool, &primaries);
        assert_eq!(ranked[0].row.stream, 11);
        assert_eq!(ranked[0].target, "n2:1");
    }

    #[test]
    fn variance_scaled_strictly_drops_on_multi_node_scale_out() {
        let before: Pool = [90, 90, 90, 0, 0, 0]
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                let a = format!("n{i}:1");
                (a.clone(), mk_node(&a, &a, r, None))
            })
            .collect();
        let after_move1: Pool = [58, 90, 90, 32, 0, 0]
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                let a = format!("n{i}:1");
                (a.clone(), mk_node(&a, &a, r, None))
            })
            .collect();
        let after_move2: Pool = [58, 58, 90, 32, 32, 0]
            .into_iter()
            .enumerate()
            .map(|(i, r)| {
                let a = format!("n{i}:1");
                (a.clone(), mk_node(&a, &a, r, None))
            })
            .collect();
        assert!(variance_scaled(&after_move1) < variance_scaled(&before));
        assert!(variance_scaled(&after_move2) < variance_scaled(&after_move1));
    }
}
