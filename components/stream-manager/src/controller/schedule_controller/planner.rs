//! Pure placement policy supporting both homogeneous and heterogeneous
//! (e.g., mixed Cloud Spot Instance) ExtentNode pools.
//! Input is ordered by stable address, never hash iteration.
use crate::{allocator::Allocator, metadata::NodeRow, metrics::ScheduleSkipReason};
use common::{
    schedule::{LoadReport, ScheduleConfig, StreamLoad},
    types::NodeState,
};
use std::{
    collections::{BTreeMap, HashMap},
    time::{Duration, Instant},
};

/// Fixed-point utilization scale: `1_000_000` = 100% (`10_000` = 1 percentage point).
pub(super) const UTIL_SCALE: u128 = 1_000_000;
/// Maximum target host CPU utilization (80% = 8,000 bps) for elective moves.
const MAX_TARGET_CPU_BPS: u16 = 8_000;
/// Maximum target Disk/EBS journal ring utilization (80% = 8,000 bps).
const MAX_TARGET_JOURNAL_BPS: u16 = 8_000;

/// Effective per-node sustainable network/ingest budgets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct NodeBudget {
    pub ingest: u64,
    pub outbound: u64,
    /// `true` when either budget fell back to `ScheduleConfig`'s cluster-wide default.
    pub used_cluster_fallback: bool,
}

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
                load.resources.cpu_utilization_bps = smooth(
                    u64::from(old.load.resources.cpu_utilization_bps),
                    u64::from(load.resources.cpu_utilization_bps),
                )
                .min(10_000) as u16;
                load.resources.journal_utilization_bps = smooth(
                    u64::from(old.load.resources.journal_utilization_bps),
                    u64::from(load.resources.journal_utilization_bps),
                )
                .min(10_000) as u16;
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

    /// Resolve this node's sustainable ingest & outbound budgets:
    /// 1. Explicit per-node `ingest_limit` / `outbound_limit` (if > 0)
    /// 2. Node-reported/auto-detected `nic_bandwidth_bytes_per_sec` (if > 0)
    /// 3. StreamManager `ScheduleConfig` cluster-wide fallback
    pub fn budget(&self, cfg: &ScheduleConfig) -> NodeBudget {
        let r = &self.load.resources;
        let (ingest, ingest_fb) = if r.ingest_limit_bytes_per_sec > 0 {
            (r.ingest_limit_bytes_per_sec, false)
        } else if r.nic_bandwidth_bytes_per_sec > 0 {
            (r.nic_bandwidth_bytes_per_sec, false)
        } else {
            (cfg.ingest_bytes_per_sec, true)
        };
        let (outbound, outbound_fb) = if r.outbound_limit_bytes_per_sec > 0 {
            (r.outbound_limit_bytes_per_sec, false)
        } else if r.nic_bandwidth_bytes_per_sec > 0 {
            (r.nic_bandwidth_bytes_per_sec, false)
        } else {
            (cfg.outbound_bytes_per_sec, true)
        };
        NodeBudget {
            ingest,
            outbound,
            used_cluster_fallback: ingest_fb || outbound_fb,
        }
    }

    /// Unclamped ingest utilization in PPM (`1_000_000` = 100%).
    pub fn utilization_ppm(&self, cfg: &ScheduleConfig) -> u128 {
        let cap = self.budget(cfg).ingest;
        if cap == 0 {
            return u128::MAX;
        }
        u128::from(self.ingest).saturating_mul(UTIL_SCALE) / u128::from(cap)
    }
}

pub(super) type Pool = BTreeMap<String, (NodeRow, Sample)>;

/// Validate that every node in `pool` has known positive budgets and that any
/// subset of nodes falling back to `ScheduleConfig`'s single cluster-wide
/// budget actually shares homogeneous hardware specs (arena limit, CPU cores,
/// and host memory within 10%). Nodes advertising their own NIC bandwidth or
/// explicit per-node limits may be arbitrarily heterogeneous (Spot Instances).
pub(super) fn validate_pool_budgets(
    pool: &Pool,
    cfg: &ScheduleConfig,
) -> Result<(), ScheduleSkipReason> {
    let mut fb_arena: Option<u64> = None;
    let mut fb_cpus: Option<u16> = None;
    let mut fb_mem_min: Option<u64> = None;
    let mut fb_mem_max: Option<u64> = None;

    for (_, s) in pool.values() {
        let b = s.budget(cfg);
        if b.ingest == 0 || b.outbound == 0 {
            return Err(ScheduleSkipReason::Headroom);
        }
        if b.used_cluster_fallback {
            if let Some(prev_arena) = fb_arena {
                if s.load.arena_limit != prev_arena {
                    return Err(ScheduleSkipReason::Unsupported);
                }
            } else {
                fb_arena = Some(s.load.arena_limit);
            }
            let cpus = s.load.resources.cpu_cores;
            if cpus > 0 {
                if let Some(prev_cpus) = fb_cpus {
                    if cpus != prev_cpus {
                        return Err(ScheduleSkipReason::Unsupported);
                    }
                } else {
                    fb_cpus = Some(cpus);
                }
            }
            let mem = s.load.resources.memory_total_bytes;
            if mem > 0 {
                fb_mem_min = Some(fb_mem_min.map_or(mem, |m| m.min(mem)));
                fb_mem_max = Some(fb_mem_max.map_or(mem, |m| m.max(mem)));
            }
        }
    }
    if let (Some(min_m), Some(max_m)) = (fb_mem_min, fb_mem_max)
        && u128::from(min_m) * 10 < u128::from(max_m) * 9
    {
        return Err(ScheduleSkipReason::Unsupported);
    }
    Ok(())
}

/// Capacity-weighted cluster utilization variance in `ppm^2`:
/// `V_w = sum_i C_i * (u_i - mean_u)^2 / sum_i C_i`, where
/// `mean_u = (sum_i b_i) / (sum_i C_i)` is invariant under every move.
/// Reduces identically to homogeneous variance when all `C_i` are equal.
pub(super) fn variance_weighted_ppm2(pool: &Pool, cfg: &ScheduleConfig) -> u128 {
    let mut total_cap = 0u128;
    let mut total_load = 0u128;
    for (_, s) in pool.values() {
        let cap = u128::from(s.budget(cfg).ingest);
        if cap == 0 {
            return 0;
        }
        total_cap = total_cap.saturating_add(cap);
        total_load = total_load.saturating_add(u128::from(s.ingest));
    }
    if total_cap == 0 || pool.len() <= 1 {
        return 0;
    }
    let mean_u = total_load.saturating_mul(UTIL_SCALE) / total_cap;
    let mut weighted_sq = 0u128;
    for (_, s) in pool.values() {
        let cap = u128::from(s.budget(cfg).ingest);
        let u = s.utilization_ppm(cfg);
        let diff = u.abs_diff(mean_u);
        weighted_sq = weighted_sq.saturating_add(cap.saturating_mul(diff.saturating_mul(diff)));
    }
    weighted_sq / total_cap
}

/// Return `(min_u_ppm, max_u_ppm, spread_u_ppm)` across the pool.
pub(super) fn utilization_extrema_ppm(pool: &Pool, cfg: &ScheduleConfig) -> (u128, u128, u128) {
    let min_u = pool
        .values()
        .map(|(_, s)| s.utilization_ppm(cfg))
        .min()
        .unwrap_or(0);
    let max_u = pool
        .values()
        .map(|(_, s)| s.utilization_ppm(cfg))
        .max()
        .unwrap_or(0);
    (min_u, max_u, max_u.saturating_sub(min_u))
}

#[derive(Clone, Debug)]
pub(super) struct Candidate {
    pub source: String,
    pub target: String,
    pub row: StreamLoad,
    /// Exact `C_tot * delta_V_w` scaled by `UTIL_SCALE`.
    pub gain: u128,
    /// Reduction in `max(u_source, u_target)` in PPM (`10_000` = 1 pp).
    pub peak_drop_ppm: u128,
    pub fill_bps: u64,
    pub dst_flush_backlog: u32,
    pub projected_primaries: u32,
    pub dst_has_journal: bool,
}

pub(super) fn candidates(
    cfg: &ScheduleConfig,
    pool: &Pool,
    primary_counts: &HashMap<String, u32>,
) -> (Vec<Candidate>, Option<ScheduleSkipReason>) {
    let mut ranked: Vec<_> = pool
        .iter()
        .map(|(addr, (node, sample))| {
            let budget = sample.budget(cfg);
            let util = sample.utilization_ppm(cfg);
            (addr, node, sample, budget, util)
        })
        .collect();
    ranked.sort_by_key(|(addr, _, _, _, util)| (*util, *addr));

    let total_cap: u128 = ranked
        .iter()
        .map(|(_, _, _, b, _)| u128::from(b.ingest))
        .sum();
    if total_cap == 0 {
        return (Vec::new(), Some(ScheduleSkipReason::Headroom));
    }
    let total_load: u128 = ranked
        .iter()
        .map(|(_, _, s, _, _)| u128::from(s.ingest))
        .sum();
    let mean_u = total_load.saturating_mul(UTIL_SCALE) / total_cap;
    let global_max_u = ranked.last().map_or(0, |(_, _, _, _, u)| *u);

    let mut result = Vec::new();
    let mut saw_indivisible = false;
    let mut saw_headroom_reject = false;

    for &(source, _, src, src_budget, u_s) in ranked.iter().rev().take(4) {
        if u_s <= mean_u || src_budget.ingest == 0 {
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
            for &(target, _, dst, dst_budget, u_t) in ranked.iter().take(8) {
                if u_t >= mean_u
                    || dst_budget.ingest == 0
                    || dst.load.streams.iter().any(|s| s.stream == row.stream)
                {
                    continue;
                }
                let after_src = src.ingest - row.rate;
                let after_dst = dst.ingest.saturating_add(row.rate);
                let u_s_after = u128::from(after_src).saturating_mul(UTIL_SCALE)
                    / u128::from(src_budget.ingest);
                let u_t_after = u128::from(after_dst).saturating_mul(UTIL_SCALE)
                    / u128::from(dst_budget.ingest);

                // Exact heterogeneous capacity-weighted variance gain:
                // C_tot * delta_V_w = w * [(u_s - u_t) + (u_s_after - u_t_after)].
                let term = (u_s as i128 - u_t as i128) + (u_s_after as i128 - u_t_after as i128);
                if term <= 0 {
                    saw_indivisible = true;
                    continue;
                }
                if u_t_after > global_max_u
                    || u128::from(after_dst) * 100 > u128::from(dst_budget.ingest) * 75
                {
                    saw_headroom_reject = true;
                    continue;
                }
                let peak_drop_ppm = u_s.saturating_sub(u_s_after.max(u_t_after));
                if peak_drop_ppm < 50_000 {
                    continue;
                }
                let fill_bps = row.filled.saturating_mul(10_000) / u64::from(row.capacity);
                let base_primaries = primary_counts.get(target).copied().unwrap_or(0);
                let projected_primaries = base_primaries + u32::from(row.role == 0);
                result.push(Candidate {
                    source: source.clone(),
                    target: target.clone(),
                    row: row.clone(),
                    gain: u128::from(row.rate).saturating_mul(term as u128),
                    peak_drop_ppm,
                    fill_bps,
                    dst_flush_backlog: dst.load.flush_backlog,
                    projected_primaries,
                    dst_has_journal: dst.load.resources.journal_available,
                });
            }
        }
    }
    result.sort_by_key(|c| {
        (
            std::cmp::Reverse(c.gain),
            std::cmp::Reverse(c.peak_drop_ppm),
            std::cmp::Reverse(c.fill_bps),
            c.dst_flush_backlog,
            c.projected_primaries,
            // For plain S3 moves, preserve scarce Disk/EBS-journal spot nodes on exact ties.
            c.dst_has_journal,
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
    require_journal_primary: bool,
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
        let res = &r.resources;
        let budget = sample.budget(cfg);
        let extra_out = if i == 0 && role == 0 {
            u128::from(c.row.rate) * (old.len() - 1) as u128
        } else {
            0
        };
        let low_host_mem = res.memory_total_bytes > 0
            && u128::from(res.memory_available_bytes) * 10 < u128::from(res.memory_total_bytes);
        let journal_blocked = require_journal_primary
            && i == 0
            && (!res.journal_available
                || !node.journal_enabled
                || res.journal_utilization_bps > MAX_TARGET_JOURNAL_BPS);
        if journal_blocked {
            return Err(ScheduleSkipReason::Unsupported);
        }
        if node.state != NodeState::Alive
            || r.impaired
            || r.arena_limit == 0
            || budget.outbound == 0
            || low_host_mem
            || res.cpu_utilization_bps > MAX_TARGET_CPU_BPS
            || (u128::from(r.arena_used) + u128::from(extra_arena)) * 5
                > u128::from(r.arena_limit) * 4
            || (u128::from(r.outbound) + extra_out) * 5 > u128::from(budget.outbound) * 4
        {
            return Err(ScheduleSkipReason::Headroom);
        }
    }
    Ok(nodes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::schedule::NodeResources;

    fn mk_node_with_spec(
        addr: &str,
        az: &str,
        rate: u64,
        arena_limit: u64,
        resources: NodeResources,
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
            journal_enabled: resources.journal_available,
        };
        let mut load = LoadReport {
            arena_limit,
            elapsed_ms: 10_000,
            primary: rate,
            incarnation: 1,
            sequence: 1,
            resources,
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

    fn mk_node(
        addr: &str,
        az: &str,
        rate: u64,
        stream: Option<(u32, u8, u64)>,
    ) -> (NodeRow, Sample) {
        mk_node_with_spec(addr, az, rate, 1000, NodeResources::default(), stream)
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
            placement(&cfg, &pool, c, &old, 100, false)
                .unwrap()
                .iter()
                .map(|n| n.addr.as_str())
                .collect::<Vec<_>>(),
            ["n3:1", "n1:1", "n2:1"]
        );
        assert_eq!(
            placement(&cfg, &pool, c, &old, 801, false).unwrap_err(),
            ScheduleSkipReason::Headroom
        );
        pool.get_mut("n3:1").unwrap().1.load.outbound = 17;
        assert_eq!(
            placement(&cfg, &pool, c, &old, 100, false).unwrap_err(),
            ScheduleSkipReason::Headroom
        );
        let secondary = ranked.iter().find(|c| c.row.role == 1).unwrap();
        assert_eq!(
            placement(&cfg, &pool, secondary, &old, 100, false).unwrap()[0].addr,
            "n0:1"
        );
        pool.get_mut("n3:1").unwrap().0.availability_zone = "n2:1".into();
        assert_eq!(
            placement(&cfg, &pool, secondary, &old, 100, false).unwrap_err(),
            ScheduleSkipReason::Topology
        );
    }

    #[test]
    fn heterogeneous_spot_instances_respect_per_node_budgets_cpu_and_journal() {
        // SM has zero fallback budgets: every spot EN reports its own NIC/specs.
        let cfg = ScheduleConfig::default();
        let large_spec = NodeResources {
            memory_total_bytes: 64 * 1024,
            memory_available_bytes: 48 * 1024,
            cpu_cores: 16,
            cpu_utilization_bps: 3_000,
            nic_bandwidth_bytes_per_sec: 400,
            ..Default::default()
        };
        let small_spec = NodeResources {
            memory_total_bytes: 16 * 1024,
            memory_available_bytes: 12 * 1024,
            cpu_cores: 4,
            cpu_utilization_bps: 2_000,
            nic_bandwidth_bytes_per_sec: 100,
            ..Default::default()
        };

        // Case 1: Large node at 300/400 (75%) has a 150 MiB/s stream (too big
        // for small 100 MiB/s spot node) and a 60 MiB/s stream (fits small node
        // cleanly, landing both at 60% utilization!).
        let mut pool = BTreeMap::new();
        let (n0, mut s0) = mk_node_with_spec(
            "big0:1",
            "az0",
            300,
            4000,
            large_spec.clone(),
            Some((1, 0, 150)),
        );
        s0.load.streams.push(StreamLoad {
            stream: 2,
            epoch: 17,
            extent: 1,
            role: 0,
            rate: 60,
            ops: 10,
            filled: 50,
            capacity: 100,
            age_secs: 700,
        });
        pool.insert("big0:1".into(), (n0, s0));
        let (n1, mut s1) = mk_node_with_spec(
            "big1:1",
            "az1",
            260,
            4000,
            large_spec.clone(),
            Some((1, 1, 150)),
        );
        s1.load.streams.push(StreamLoad {
            stream: 2,
            epoch: 17,
            extent: 1,
            role: 1,
            rate: 60,
            ops: 10,
            filled: 50,
            capacity: 100,
            age_secs: 700,
        });
        pool.insert("big1:1".into(), (n1, s1));
        pool.insert(
            "small2:1".into(),
            mk_node_with_spec("small2:1", "az2", 0, 1000, small_spec.clone(), None),
        );

        assert_eq!(validate_pool_budgets(&pool, &cfg), Ok(()));
        let (ranked, skip) = candidates(&cfg, &pool, &HashMap::new());
        assert!(skip.is_none());
        // Stream 1 (150 MiB/s) MUST NOT be scheduled onto small2 (100 MiB/s);
        // stream 2 (60 MiB/s) IS selected!
        assert!(ranked.iter().all(|c| c.row.stream != 1));
        assert_eq!(ranked[0].row.stream, 2);
        assert_eq!(ranked[0].target, "small2:1");

        let old = vec!["big0:1".to_string(), "big1:1".into()];
        assert!(placement(&cfg, &pool, &ranked[0], &old, 100, false).is_ok());

        // High CPU (>80%) on target small2 blocks placement with Headroom.
        pool.get_mut("small2:1")
            .unwrap()
            .1
            .load
            .resources
            .cpu_utilization_bps = 8_500;
        assert_eq!(
            placement(&cfg, &pool, &ranked[0], &old, 100, false).unwrap_err(),
            ScheduleSkipReason::Headroom
        );
        pool.get_mut("small2:1")
            .unwrap()
            .1
            .load
            .resources
            .cpu_utilization_bps = 2_000;

        // Requiring a Disk/EBS journal primary rejects small2 (no journal).
        assert_eq!(
            placement(&cfg, &pool, &ranked[0], &old, 100, true).unwrap_err(),
            ScheduleSkipReason::Unsupported
        );

        // Case 2: Offloading a single 80 MiB/s stream from an overloaded small
        // 100 MiB/s spot node (80% util) onto an empty 400 MiB/s spot node
        // (20% util) IS a valid improving move (not indivisible on mixed SKUs!).
        let mut offload_pool = BTreeMap::new();
        offload_pool.insert(
            "small0:1".into(),
            mk_node_with_spec(
                "small0:1",
                "az0",
                80,
                1000,
                small_spec.clone(),
                Some((9, 0, 80)),
            ),
        );
        offload_pool.insert(
            "small1:1".into(),
            mk_node_with_spec("small1:1", "az1", 80, 1000, small_spec, Some((9, 1, 80))),
        );
        offload_pool.insert(
            "big2:1".into(),
            mk_node_with_spec("big2:1", "az2", 0, 4000, large_spec, None),
        );
        let (offload_ranked, _) = candidates(&cfg, &offload_pool, &HashMap::new());
        // Secondary move ranks first on tie (fewer projected primaries on big2),
        // and both primary & secondary moves yield a 60pp (80% -> 20%) peak drop!
        assert_eq!(offload_ranked[0].source, "small1:1");
        assert_eq!(offload_ranked[0].target, "big2:1");
        assert_eq!(offload_ranked[0].peak_drop_ppm, 600_000);
        assert!(
            offload_ranked.iter().any(|c| c.source == "small0:1"
                && c.target == "big2:1"
                && c.peak_drop_ppm == 600_000)
        );
    }

    #[test]
    fn fallback_budget_rejects_mismatched_hardware_without_per_node_limits() {
        let cfg = ScheduleConfig {
            ingest_bytes_per_sec: 100,
            outbound_bytes_per_sec: 100,
            ..Default::default()
        };
        let mut pool = BTreeMap::new();
        pool.insert(
            "a:1".into(),
            mk_node_with_spec("a:1", "az0", 90, 4000, NodeResources::default(), None),
        );
        pool.insert(
            "b:1".into(),
            mk_node_with_spec("b:1", "az1", 0, 1000, NodeResources::default(), None),
        );
        assert_eq!(
            validate_pool_budgets(&pool, &cfg),
            Err(ScheduleSkipReason::Unsupported)
        );
    }

    #[test]
    fn duplicates_restarts_and_stale_incarnations_are_handled_safely() {
        let (_, pool) = fixture();
        let s = &pool["n0:1"].1;
        assert!(Sample::next(Some(s), s.load.clone(), s.at).is_none());
        let mut newer = s.load.clone();
        newer.incarnation = 2;
        let s2 = Sample::next(Some(s), newer, s.at).unwrap();
        assert_eq!(s2.windows, 1);
        let mut stale = s.load.clone();
        stale.sequence = 99;
        assert!(Sample::next(Some(&s2), stale, s.at).is_none());
    }

    #[test]
    fn no_gain_from_shifting_an_indivisible_hotspot_on_equal_nodes() {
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
    fn ties_prefer_higher_tail_fill_fewer_primaries_and_preserve_journal_nodes() {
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
        let journal_spec = NodeResources {
            journal_available: true,
            journal_capacity_bytes: 10_000,
            ..Default::default()
        };
        pool.insert(
            "n1:1".into(),
            mk_node_with_spec("n1:1", "az1", 0, 1000, journal_spec, None),
        );
        pool.insert("n2:1".into(), mk_node("n2:1", "az2", 0, None));

        let (ranked, _) = candidates(&cfg, &pool, &HashMap::new());
        assert_eq!(ranked[0].row.stream, 11);
        // On equal primaries/gain/fill, n2 (no journal) beats n1 (EBS journal).
        assert_eq!(ranked[0].target, "n2:1");
    }

    #[test]
    fn variance_weighted_strictly_drops_on_multi_node_scale_out() {
        let cfg = ScheduleConfig {
            ingest_bytes_per_sec: 100,
            outbound_bytes_per_sec: 100,
            ..Default::default()
        };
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
        assert!(variance_weighted_ppm2(&after_move1, &cfg) < variance_weighted_ppm2(&before, &cfg));
        assert!(
            variance_weighted_ppm2(&after_move2, &cfg) < variance_weighted_ppm2(&after_move1, &cfg)
        );
    }
}
