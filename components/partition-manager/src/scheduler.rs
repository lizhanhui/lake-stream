//! Load-driven whole-range reassignment planner (`RangeBalancer`).
//!
//! Emits standard [`Change::BeginMove`] commands so every load-driven move goes through the
//! same conditional PM catalog update, draining, WAL seal, and isolation checks as manual moves.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use partition_api::{PartitionId, control::Change};
use uuid::Uuid;

use crate::{Catalog, TableProfile};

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
    pub profile: TableProfile,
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
                if target.server_id == source.server_id
                    || catalog
                        .map
                        .profiles
                        .get(&assignment.range.table.0)
                        .is_some_and(|required| target.profile != *required)
                {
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
mod tests;
