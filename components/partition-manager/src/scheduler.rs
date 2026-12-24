//! Load-driven whole-range reassignment planner (`RangeBalancer`).
//!
//! Emits standard [`Change::BeginMove`] commands so every load-driven move goes through the
//! same conditional PM catalog update, draining, WAL seal, and isolation checks as manual moves.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use partition_api::{PartitionId, control::Change};
use uuid::Uuid;

use crate::Catalog;

/// Observed load for one actively served range partition (telemetry only, never persisted on writes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeLoad {
    pub partition_id: u64,
    pub ops_per_sec: u64,
    pub pending_bytes: u64,
    pub throttles: u64,
}

/// Observed aggregate load for one Partition Server incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerLoad {
    pub server_id: u64,
    pub incarnation: Uuid,
    pub failure_domain: String,
    pub ranges: Vec<RangeLoad>,
}

impl ServerLoad {
    fn total_ops(&self) -> u64 {
        self.ranges
            .iter()
            .fold(0u64, |acc, r| acc.saturating_add(r.ops_per_sec))
    }

    fn total_throttles(&self) -> u64 {
        self.ranges
            .iter()
            .fold(0u64, |acc, r| acc.saturating_add(r.throttles))
    }
}

/// Guardrails governing load-driven whole-range moves (section 10 of `docs/plan/partition-layer.md`).
#[derive(Debug, Clone)]
pub struct BalancerConfig {
    /// Maximum concurrent in-flight transfers / pending loads across the cluster.
    pub max_concurrent_moves: usize,
    /// Per-range cooldown before the same range can be moved again.
    pub cooldown: Duration,
    /// Minimum aggregate ops/s on a PS (unless throttled) before considering shedding a range.
    pub overload_ops_threshold: u64,
    /// Required fractional reduction in the pair's peak load `(source_ops - new_peak) / source_ops`.
    pub min_improvement_ratio: f64,
    /// Consecutive evaluation samples confirming sustained imbalance before issuing `BeginMove`.
    pub min_sustained_samples: usize,
}

impl Default for BalancerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_moves: 1,
            cooldown: Duration::from_secs(60),
            overload_ops_threshold: 500,
            min_improvement_ratio: 0.20,
            min_sustained_samples: 2,
        }
    }
}

/// Stateful whole-range move planner with concurrency caps, cooldowns, and sustained-sample gating.
pub struct RangeBalancer {
    config: BalancerConfig,
    last_moved: BTreeMap<u64, Instant>,
    sustained: BTreeMap<(u64, u64), usize>,
}

impl RangeBalancer {
    pub fn new(config: BalancerConfig) -> Self {
        Self {
            config,
            last_moved: BTreeMap::new(),
            sustained: BTreeMap::new(),
        }
    }

    /// Inspect current `catalog` and reported `loads` at `now`, returning at most one guarded
    /// [`Change::BeginMove`] when sustained overload can be reduced by moving a whole range.
    pub fn plan(
        &mut self,
        catalog: &Catalog,
        loads: &[ServerLoad],
        now: Instant,
    ) -> Option<Change> {
        // Count distinct unfinished partition operations (avoid counting completed
        // transfers forever or double-counting a transfer that also has a Pending row).
        let active_work = catalog
            .transfers
            .iter()
            .filter(|(_, t)| t.recovery.is_none())
            .map(|(&id, _)| id)
            .chain(catalog.pending.keys().copied())
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        if self.config.max_concurrent_moves == 0
            || active_work >= self.config.max_concurrent_moves
            || loads.len() < 2
        {
            self.sustained.clear();
            return None;
        }

        // Consider only registered live incarnations present in the catalog.
        let eligible: Vec<&ServerLoad> = loads
            .iter()
            .filter(|s| {
                catalog
                    .map
                    .servers
                    .get(&s.server_id)
                    .is_some_and(|reg| reg.incarnation == s.incarnation)
            })
            .collect();
        if eligible.len() < 2 {
            self.sustained.clear();
            return None;
        }

        // Pick the most overloaded server (throttled servers first, then highest ops/s).
        let source = *eligible.iter().max_by_key(|s| {
            (
                s.total_throttles() > 0,
                s.total_ops(),
                std::cmp::Reverse(s.server_id),
            )
        })?;
        let source_ops = source.total_ops();
        let overloaded =
            source_ops >= self.config.overload_ops_threshold || source.total_throttles() > 0;
        if !overloaded || source.ranges.len() < 2 {
            self.sustained.clear();
            return None;
        }

        struct MoveCandidate<'a> {
            score: (u64, bool, u64, u64, u64),
            partition_id: u64,
            expected_epoch: u64,
            target: &'a ServerLoad,
        }

        // Evaluate candidate `(range, target)` pairs that strictly improve peak load.
        // Score tuple minimizes `(new_peak, same_failure_domain, target_after, partition_id, target_id)`.
        let mut best: Option<MoveCandidate<'_>> = None;
        for range in &source.ranges {
            if range.ops_per_sec == 0 {
                continue;
            }
            if catalog
                .transfers
                .get(&range.partition_id)
                .is_some_and(|t| t.recovery.is_none())
                || catalog.pending.contains_key(&range.partition_id)
            {
                continue;
            }
            if self
                .last_moved
                .get(&range.partition_id)
                .is_some_and(|&t| now.saturating_duration_since(t) < self.config.cooldown)
            {
                continue;
            }
            let Some(assignment) = catalog.map.routes.get(&range.partition_id) else {
                continue;
            };
            if assignment.server_id != source.server_id
                || assignment.incarnation != source.incarnation
            {
                continue;
            }

            let source_after = source_ops.saturating_sub(range.ops_per_sec);
            for target in &eligible {
                if target.server_id == source.server_id {
                    continue;
                }
                let target_after = target.total_ops().saturating_add(range.ops_per_sec);
                let new_peak = source_after.max(target_after);
                if new_peak >= source_ops {
                    continue;
                }
                let improvement = (source_ops - new_peak) as f64 / (source_ops as f64);
                if improvement + f64::EPSILON < self.config.min_improvement_ratio {
                    continue;
                }
                let same_domain = !source.failure_domain.is_empty()
                    && !target.failure_domain.is_empty()
                    && source.failure_domain == target.failure_domain;
                let score = (
                    new_peak,
                    same_domain,
                    target_after,
                    range.partition_id,
                    target.server_id,
                );
                if best.as_ref().is_none_or(|b| score < b.score) {
                    best = Some(MoveCandidate {
                        score,
                        partition_id: range.partition_id,
                        expected_epoch: assignment.epoch,
                        target,
                    });
                }
            }
        }

        let Some(MoveCandidate {
            partition_id,
            expected_epoch,
            target,
            ..
        }) = best
        else {
            self.sustained.clear();
            return None;
        };

        let pair = (partition_id, target.server_id);
        let count = self.sustained.get(&pair).copied().unwrap_or(0) + 1;
        self.sustained.clear();
        let required = self.config.min_sustained_samples.max(1);
        if count < required {
            self.sustained.insert(pair, count);
            return None;
        }

        self.last_moved.insert(partition_id, now);
        Some(Change::BeginMove {
            partition: PartitionId(partition_id),
            expected_epoch,
            target: target.server_id,
            incarnation: target.incarnation,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use partition_api::{
        Assignment, PartitionKey, RangePartition, TableId,
        control::{PartitionSpec, Server},
    };

    fn test_catalog(inc1: Uuid, inc2: Uuid, inc3: Uuid) -> Catalog {
        let mut catalog = Catalog::default();
        let table = TableId(1);
        let specs = vec![
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(1),
                    table,
                    lower: None,
                    upper: Some(PartitionKey::new(1, "m")),
                },
                generation: Uuid::from_u128(1),
                binding: "file:///tmp/r1".into(),
                managed_failover: false,
            },
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(2),
                    table,
                    lower: Some(PartitionKey::new(1, "m")),
                    upper: None,
                },
                generation: Uuid::from_u128(2),
                binding: "file:///tmp/r2".into(),
                managed_failover: false,
            },
        ];
        catalog.map.tables.insert(1, specs.clone());
        for (id, inc) in [(1, inc1), (2, inc2), (3, inc3)] {
            catalog.map.servers.insert(
                id,
                Server {
                    id,
                    incarnation: inc,
                    endpoint: format!("127.0.0.1:790{id}"),
                },
            );
        }
        for spec in specs {
            catalog.map.routes.insert(
                spec.range.id.0,
                Assignment {
                    range: spec.range,
                    generation: spec.generation,
                    server_id: 1,
                    incarnation: inc1,
                    epoch: 1,
                },
            );
        }
        catalog
    }

    #[test]
    fn planner_requires_sustained_load_prefers_distinct_failure_domain_and_respects_cooldown() {
        let (inc1, inc2, inc3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let catalog = test_catalog(inc1, inc2, inc3);
        let mut balancer = RangeBalancer::new(BalancerConfig {
            max_concurrent_moves: 1,
            cooldown: Duration::from_secs(30),
            overload_ops_threshold: 500,
            min_improvement_ratio: 0.25,
            min_sustained_samples: 2,
        });

        let loads = vec![
            ServerLoad {
                server_id: 1,
                incarnation: inc1,
                failure_domain: "az-a".into(),
                ranges: vec![
                    RangeLoad {
                        partition_id: 1,
                        ops_per_sec: 400,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                    RangeLoad {
                        partition_id: 2,
                        ops_per_sec: 400,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                ],
            },
            ServerLoad {
                server_id: 2,
                incarnation: inc2,
                failure_domain: "az-a".into(),
                ranges: vec![],
            },
            ServerLoad {
                server_id: 3,
                incarnation: inc3,
                failure_domain: "az-b".into(),
                ranges: vec![],
            },
        ];

        let t0 = Instant::now();
        // Sample 1: sustained requirement not met yet -> None.
        assert!(balancer.plan(&catalog, &loads, t0).is_none());
        // Sample 2: sustained imbalance confirmed -> moves range 1 to server 3 (distinct az-b!).
        let mv = balancer
            .plan(&catalog, &loads, t0 + Duration::from_secs(1))
            .expect("expected BeginMove");
        assert_eq!(
            mv,
            Change::BeginMove {
                partition: PartitionId(1),
                expected_epoch: 1,
                target: 3,
                incarnation: inc3,
            }
        );

        // Immediately trying again for range 1 is blocked by cooldown (range 2 is still eligible
        // after 2 samples, while range 1 stays cooled down).
        let single_hot = vec![
            ServerLoad {
                server_id: 1,
                incarnation: inc1,
                failure_domain: "az-a".into(),
                ranges: vec![
                    RangeLoad {
                        partition_id: 1,
                        ops_per_sec: 800,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                    RangeLoad {
                        partition_id: 2,
                        ops_per_sec: 0,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                ],
            },
            ServerLoad {
                server_id: 3,
                incarnation: inc3,
                failure_domain: "az-b".into(),
                ranges: vec![],
            },
        ];
        assert!(
            balancer
                .plan(&catalog, &single_hot, t0 + Duration::from_secs(5))
                .is_none(),
            "cooldown and single-hot-range anti-oscillation must block move"
        );
    }

    #[test]
    fn planner_rejects_moving_single_unmanageably_hot_range_that_only_shifts_hotspot() {
        let (inc1, inc2, inc3) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let catalog = test_catalog(inc1, inc2, inc3);
        let mut balancer = RangeBalancer::new(BalancerConfig {
            min_sustained_samples: 1,
            overload_ops_threshold: 500,
            min_improvement_ratio: 0.20,
            ..Default::default()
        });
        // Range 1 has 950 ops/s and Range 2 has 50 ops/s (total 1000). Moving Range 1 shifts
        // 950 ops/s to server 2 (only 5% peak reduction < 20%); moving Range 2 only reduces
        // server 1 to 950 (only 5% < 20%) -> planner refuses to thrash!
        let loads = vec![
            ServerLoad {
                server_id: 1,
                incarnation: inc1,
                failure_domain: "az-a".into(),
                ranges: vec![
                    RangeLoad {
                        partition_id: 1,
                        ops_per_sec: 950,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                    RangeLoad {
                        partition_id: 2,
                        ops_per_sec: 50,
                        pending_bytes: 0,
                        throttles: 0,
                    },
                ],
            },
            ServerLoad {
                server_id: 2,
                incarnation: inc2,
                failure_domain: "az-b".into(),
                ranges: vec![],
            },
        ];
        assert!(balancer.plan(&catalog, &loads, Instant::now()).is_none());
    }
}
