use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::metadata::{MetadataStore, NodeRow};
use common::errors::{InvalidRequestSnafu, ResourceExhaustedSnafu, StorageError};
use common::types::NodeMetrics;

/// Safety TTL for suspect entries so decommissioned addresses cannot accumulate
/// indefinitely in memory. Live nodes clear their entry immediately as soon as
/// MySQL reflects a newer `incarnation_id` or `last_heartbeat` (from ANY SM).
const SUSPECT_ADDR_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy)]
struct SuspectEntry {
    marked_at: Instant,
    marked_wall_ms: i64,
    observed_db: Option<(u64, i64)>,
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Multi-SM-safe suspect address tracker shared between `StreamManagerStore`,
/// `Allocator`, and `heartbeat_checker`.
///
/// Entries are recorded when an ExtentNode fails Phase 1 seal, `RegisterExtent`,
/// or a pre-flight TCP reachability probe before its MySQL heartbeat expires.
/// Clearing is driven directly from MySQL truth (`NodeRow.incarnation_id` /
/// `NodeRow.last_heartbeat_ms`) so a node reconnecting or heartbeating to *any*
/// StreamManager instance immediately clears suspect status on all instances.
#[derive(Default)]
pub struct SuspectRegistry {
    entries: Mutex<HashMap<String, SuspectEntry>>,
}

impl SuspectRegistry {
    pub fn mark(&self, addrs: &[String]) {
        if addrs.is_empty() {
            return;
        }
        let now = Instant::now();
        let wall_ms = now_unix_ms();
        let mut map = self.entries.lock().unwrap();
        for addr in addrs {
            map.insert(
                addr.clone(),
                SuspectEntry {
                    marked_at: now,
                    marked_wall_ms: wall_ms,
                    observed_db: None,
                },
            );
        }
    }

    pub fn clear(&self, addr: &str) {
        self.entries.lock().unwrap().remove(addr);
    }

    /// Clear all leader-local suspect entries (called on `follower -> leader`
    /// leadership transitions so stale entries never carry over across terms).
    pub fn clear_all(&self) {
        self.entries.lock().unwrap().clear();
    }

    /// Check whether `node` is still suspect given its fresh MySQL `NodeRow`.
    /// Automatically clears and returns `false` if MySQL shows a newer
    /// `incarnation_id`, a `last_heartbeat_ms` strictly after `marked_wall_ms`,
    /// or a `last_heartbeat_ms` newer than the previously observed DB snapshot.
    pub fn is_suspect_for_node(&self, node: &NodeRow) -> bool {
        let mut map = self.entries.lock().unwrap();
        let Some(entry) = map.get_mut(&node.addr) else {
            return false;
        };
        if entry.marked_at.elapsed() >= SUSPECT_ADDR_TTL {
            map.remove(&node.addr);
            return false;
        }
        if node.last_heartbeat_ms > 0 {
            if node.last_heartbeat_ms > entry.marked_wall_ms {
                map.remove(&node.addr);
                return false;
            }
            match entry.observed_db {
                Some((obs_inc, obs_hb)) => {
                    if (node.incarnation_id != 0 && node.incarnation_id != obs_inc)
                        || node.last_heartbeat_ms > obs_hb
                    {
                        map.remove(&node.addr);
                        return false;
                    }
                }
                None => {
                    entry.observed_db = Some((node.incarnation_id, node.last_heartbeat_ms));
                }
            }
        }
        true
    }
}

/// Stateless load-aware allocator that picks the least-loaded ExtentNode(s) for extent placement.
///
/// All metrics are read from the database on each allocation decision. Node metrics are
/// persisted by the heartbeat handler via `MetadataStore::persist_node_metrics()`.
/// Nodes with no metrics yet (just registered, first heartbeat not received) get a neutral
/// score of 0.5 so they are neither penalized nor aggressively preferred.
pub struct Allocator {
    store: MetadataStore,
    suspects: Arc<SuspectRegistry>,
}

impl Allocator {
    pub fn new(store: MetadataStore) -> Self {
        Self::with_suspects(store, Arc::new(SuspectRegistry::default()))
    }

    pub fn with_suspects(store: MetadataStore, suspects: Arc<SuspectRegistry>) -> Self {
        Self { store, suspects }
    }

    /// Compute a load score for a node. Lower is better (less loaded).
    ///
    /// Components (all normalized to [0.0, 1.0]):
    /// - Memory pressure: (1 - available/total).  Weight 0.25
    /// - Extent count:    active_extent_count / 100.  Weight 0.35
    /// - Write throughput: bytes_written_per_sec / 100MB.  Weight 0.25
    /// - Append rate:     appends_per_sec / 50000.  Weight 0.15
    ///
    /// If metrics are absent, return 0.5 (neutral) so new nodes are not
    /// penalized but also not aggressively preferred.
    fn score_node(metrics: Option<&NodeMetrics>) -> f64 {
        let metrics = match metrics {
            Some(m) => m,
            None => return 0.5,
        };

        // Memory pressure: fraction of memory used.
        let mem_pressure = if metrics.total_memory_bytes > 0 {
            1.0 - (metrics.available_memory_bytes as f64 / metrics.total_memory_bytes as f64)
        } else {
            0.5
        };

        // Normalize extent count. Cap at 100 for the denominator.
        let extent_load = (metrics.active_extent_count as f64) / 100.0;

        // Normalize bytes/s. Cap at 100 MB/s for the denominator.
        let bw_load = (metrics.bytes_written_per_sec as f64) / (100.0 * 1024.0 * 1024.0);

        // Normalize appends/s. Cap at 50_000 for the denominator.
        let append_load = (metrics.appends_per_sec as f64) / 50_000.0;

        // Weighted sum, clamp components to [0, 1].
        0.25 * mem_pressure.min(1.0)
            + 0.35 * extent_load.min(1.0)
            + 0.25 * bw_load.min(1.0)
            + 0.15 * append_load.min(1.0)
    }

    /// Combine baseline node load score with current-epoch primary assignment count.
    ///
    /// Adding `0.15` per existing primary spreads primaries evenly across healthy
    /// nodes during burst stream creation and across asymmetric-RAM hosts while
    /// still letting heavily loaded or memory-constrained nodes receive fewer primaries.
    fn score_node_with_primaries(metrics: Option<&NodeMetrics>, primary_count: u32) -> f64 {
        Self::score_node(metrics) + 0.15 * (primary_count as f64)
    }

    /// Extract the host/fault-domain key from a `host:port` address (WAS §4.1).
    fn fault_domain(addr: &str) -> &str {
        if let Some(rest) = addr.strip_prefix('[')
            && let Some(end) = rest.find(']')
        {
            return &rest[..end];
        }
        addr.rsplit_once(':').map_or(addr, |(host, _)| host)
    }

    /// Select up to `count` least-loaded nodes while maximizing hierarchical
    /// fault-domain spread across replicas to mitigate power/network outages
    /// (WAS §4.1):
    ///
    /// 1. **Primary (replica 0):** lowest-scored alive node (fewest active
    ///    primaries + lowest load).
    /// 2. **Secondaries (replicas `1..count`):** greedily pick the unpicked node
    ///    minimizing `(same_az_count, same_pg_count, same_host_count, score_rank)`:
    ///    - `same_az_count`: already-selected replicas in the same `availability_zone`
    ///      (mitigates datacenter/AZ power & network outages).
    ///    - `same_pg_count`: already-selected replicas in the same
    ///      `(availability_zone, placement_group)` (mitigates rack/switch/PDU outages).
    ///    - `same_host_count`: already-selected replicas on the same host IP/name
    ///      (mitigates single-host crashes).
    ///    - `score_rank`: ascending load/primary-balance order tie-breaker.
    ///
    /// Best-effort: degrades gracefully when fewer AZs, placement groups, or hosts
    /// exist than `count` (including when AZ/PG are empty in dev/single-AZ setups).
    fn select_fault_domain_diverse(
        alive: &[NodeRow],
        scored: &[(usize, f64)],
        count: usize,
    ) -> Vec<NodeRow> {
        let mut selected_indices: Vec<usize> = Vec::with_capacity(count);
        let mut picked = vec![false; alive.len()];

        while selected_indices.len() < count {
            let best = scored
                .iter()
                .enumerate()
                .filter(|&(_, &(idx, _))| !picked[idx])
                .min_by_key(|&(score_rank, &(idx, _))| {
                    let cand = &alive[idx];
                    let cand_host = Self::fault_domain(&cand.addr);
                    let mut same_az = 0usize;
                    let mut same_pg = 0usize;
                    let mut same_host = 0usize;
                    for &sel_idx in &selected_indices {
                        let sel = &alive[sel_idx];
                        if sel.availability_zone == cand.availability_zone {
                            same_az += 1;
                            if sel.placement_group == cand.placement_group {
                                same_pg += 1;
                            }
                        }
                        if Self::fault_domain(&sel.addr) == cand_host {
                            same_host += 1;
                        }
                    }
                    (same_az, same_pg, same_host, score_rank)
                });

            match best {
                Some((_, &(idx, _))) => {
                    selected_indices.push(idx);
                    picked[idx] = true;
                }
                None => break,
            }
        }

        selected_indices
            .into_iter()
            .map(|i| alive[i].clone())
            .collect()
    }

    /// Pick up to `desired` distinct least-loaded alive nodes for replica set placement.
    /// Returns nodes sorted by load (least loaded first): [Primary, Secondary_1, ...],
    /// preferring distinct hosts/fault domains to avoid correlated single-host failures.
    ///
    /// If fewer than `desired` nodes are alive but at least `min_count` are,
    /// returns the available nodes (degraded RF). This allows writes to continue
    /// after a node failure as long as quorum is still possible.
    ///
    /// Errors if fewer than `min_count` alive nodes are available.
    pub async fn pick_nodes(
        &self,
        desired: usize,
        min_count: usize,
    ) -> Result<Vec<NodeRow>, StorageError> {
        self.pick_nodes_excluding(desired, min_count, &[]).await
    }

    /// Like [`pick_nodes`], but prefers alive nodes NOT in `exclude_addrs`
    /// (e.g., replicas that just timed out or failed Phase 1 `SealExtentNodePrepare`
    /// before heartbeat expiry). Falls back to all alive nodes only if fewer than
    /// `min_count` non-excluded nodes exist.
    pub async fn pick_nodes_excluding(
        &self,
        desired: usize,
        min_count: usize,
        exclude_addrs: &[String],
    ) -> Result<Vec<NodeRow>, StorageError> {
        if desired == 0 || min_count == 0 {
            return Err(InvalidRequestSnafu {
                message: "replication_factor must be >= 1",
            }
            .build());
        }
        let alive = self.store.get_alive_nodes().await?;
        self.select_from_candidates(alive, desired, min_count, exclude_addrs)
            .await
    }

    /// Score and fault-domain-select up to `desired` nodes from a pre-fetched
    /// candidate pool (`alive`), preferring non-excluded, non-suspect nodes.
    /// Used both by [`Self::pick_nodes_excluding`] and lazily as the concurrent-
    /// isolation fallback in `SealMode::PlannedEvacuation` (ISO-10).
    pub async fn select_from_candidates(
        &self,
        alive: Vec<NodeRow>,
        desired: usize,
        min_count: usize,
        exclude_addrs: &[String],
    ) -> Result<Vec<NodeRow>, StorageError> {
        if desired == 0 || min_count == 0 {
            return Err(InvalidRequestSnafu {
                message: "replication_factor must be >= 1",
            }
            .build());
        }
        let non_excluded_non_suspect: Vec<NodeRow> = alive
            .iter()
            .filter(|n| {
                !exclude_addrs.iter().any(|ex| ex == &n.addr)
                    && !self.suspects.is_suspect_for_node(n)
            })
            .cloned()
            .collect();
        let candidates: Vec<NodeRow> = if non_excluded_non_suspect.len() >= min_count {
            non_excluded_non_suspect
        } else if !exclude_addrs.is_empty() {
            let non_excluded: Vec<NodeRow> = alive
                .iter()
                .filter(|n| !exclude_addrs.iter().any(|ex| ex == &n.addr))
                .cloned()
                .collect();
            if non_excluded.len() >= min_count {
                non_excluded
            } else {
                alive
            }
        } else {
            alive
        };
        if candidates.len() < min_count {
            return Err(ResourceExhaustedSnafu { message: format!(
                "need at least {min_count} alive ExtentNode nodes (desired {desired}), but only {} available",
                candidates.len()
            ) }.build());
        }
        let count = desired.min(candidates.len());

        // Load all node metrics and active primary counts.
        let all_metrics = self.store.get_all_node_metrics().await?;
        let primary_counts = self.store.get_primary_counts_by_addr().await?;

        // Score all candidate nodes and sort ascending (least loaded / fewest primaries first).
        let mut scored: Vec<(usize, f64)> = candidates
            .iter()
            .enumerate()
            .map(|(i, node)| {
                let primaries = primary_counts.get(&node.addr).copied().unwrap_or(0);
                (
                    i,
                    Self::score_node_with_primaries(all_metrics.get(&node.node_id), primaries),
                )
            })
            .collect();
        scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));

        Ok(Self::select_fault_domain_diverse(
            &candidates,
            &scored,
            count,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn score_node_no_metrics() {
        let score = Allocator::score_node(None);
        assert!((score - 0.5).abs() < f64::EPSILON);
    }

    #[test]
    fn score_node_idle() {
        let metrics = NodeMetrics {
            available_memory_bytes: 16_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 0,
            active_extent_count: 0,
            bytes_written_per_sec: 0,
        };
        let score = Allocator::score_node(Some(&metrics));
        // mem_pressure = 0.0, all others = 0.0 => score ~ 0.0
        assert!(
            score < 0.01,
            "idle node score should be near 0, got {score}"
        );
    }

    #[test]
    fn score_node_loaded() {
        let metrics = NodeMetrics {
            available_memory_bytes: 1_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 50_000,
            active_extent_count: 100,
            bytes_written_per_sec: 100 * 1024 * 1024,
        };
        let score = Allocator::score_node(Some(&metrics));
        // All components at or near max => score near 1.0
        assert!(
            score > 0.8,
            "loaded node score should be near 1.0, got {score}"
        );
    }

    #[test]
    fn score_prefers_lighter_node() {
        let light = NodeMetrics {
            available_memory_bytes: 14_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 100,
            active_extent_count: 5,
            bytes_written_per_sec: 1_000_000,
        };

        let heavy = NodeMetrics {
            available_memory_bytes: 2_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 40_000,
            active_extent_count: 80,
            bytes_written_per_sec: 80 * 1024 * 1024,
        };

        let light_score = Allocator::score_node(Some(&light));
        let heavy_score = Allocator::score_node(Some(&heavy));
        assert!(
            light_score < heavy_score,
            "light node ({light_score}) should score lower than heavy node ({heavy_score})"
        );
    }

    fn make_node(node_id: &str, addr: &str, az: &str, pg: &str) -> NodeRow {
        use common::types::NodeState;
        NodeRow {
            node_id: node_id.into(),
            addr: addr.into(),
            heartbeat_interval_ms: 5000,
            state: NodeState::Alive,
            availability_zone: az.into(),
            placement_group: pg.into(),
            incarnation_id: 1,
            last_heartbeat_ms: 0,
        }
    }

    #[test]
    fn select_fault_domain_diverse_prefers_distinct_hosts() {
        let nodes = vec![
            make_node("h1-a", "10.0.0.1:9801", "", ""),
            make_node("h1-b", "10.0.0.1:9802", "", ""),
            make_node("h2-a", "10.0.0.2:9801", "", ""),
        ];
        // h1-a and h1-b are lightest, but h2-a is on a distinct host.
        let scored = vec![(0, 0.1), (1, 0.2), (2, 0.4)];
        let picked = Allocator::select_fault_domain_diverse(&nodes, &scored, 2);
        assert_eq!(picked.len(), 2);
        assert_eq!(picked[0].node_id, "h1-a");
        assert_eq!(picked[1].node_id, "h2-a");
    }

    #[test]
    fn select_fault_domain_diverse_falls_back_when_single_host() {
        let nodes = vec![
            make_node("local-1", "127.0.0.1:9801", "", ""),
            make_node("local-2", "127.0.0.1:9802", "", ""),
        ];
        let scored = vec![(0, 0.1), (1, 0.2)];
        let picked = Allocator::select_fault_domain_diverse(&nodes, &scored, 2);
        assert_eq!(picked.len(), 2);
        assert_eq!(picked[0].node_id, "local-1");
        assert_eq!(picked[1].node_id, "local-2");
    }

    #[test]
    fn select_fault_domain_diverse_spreads_across_three_azs() {
        let nodes = vec![
            make_node("az1-a", "10.0.1.1:9801", "az-1", "pg-1"),
            make_node("az1-b", "10.0.1.2:9801", "az-1", "pg-2"),
            make_node("az2-a", "10.0.2.1:9801", "az-2", "pg-1"),
            make_node("az3-a", "10.0.3.1:9801", "az-3", "pg-1"),
        ];
        // Even though az1-a and az1-b are the two lightest nodes, RF=3 must spread
        // across all 3 AZs: az-1, az-2, az-3.
        let scored = vec![(0, 0.1), (1, 0.15), (2, 0.3), (3, 0.4)];
        let picked = Allocator::select_fault_domain_diverse(&nodes, &scored, 3);
        let azs: Vec<&str> = picked
            .iter()
            .map(|n| n.availability_zone.as_str())
            .collect();
        assert_eq!(azs, vec!["az-1", "az-2", "az-3"]);
    }

    #[test]
    fn select_fault_domain_diverse_spreads_across_az_then_placement_group() {
        // 2 AZs, 2 placement groups per AZ. RF=3 must place 2+1 across AZs
        // AND 1+1+1 across 3 distinct (AZ, PG) pairs without co-locating in any PG.
        let nodes = vec![
            make_node("az1-pg1-a", "10.0.1.1:9801", "az-1", "pg-1"),
            make_node("az1-pg1-b", "10.0.1.2:9801", "az-1", "pg-1"),
            make_node("az1-pg2-a", "10.0.1.3:9801", "az-1", "pg-2"),
            make_node("az2-pg1-a", "10.0.2.1:9801", "az-2", "pg-1"),
            make_node("az2-pg2-a", "10.0.2.2:9801", "az-2", "pg-2"),
        ];
        // az1-pg1-b is lighter than az1-pg2-a, but sharing (az-1, pg-1) with Primary
        // must lose to az1-pg2-a (distinct placement group).
        let scored = vec![(0, 0.1), (1, 0.15), (3, 0.2), (2, 0.4), (4, 0.5)];
        let picked = Allocator::select_fault_domain_diverse(&nodes, &scored, 3);
        let ids: Vec<&str> = picked.iter().map(|n| n.node_id.as_str()).collect();
        assert_eq!(ids, vec!["az1-pg1-a", "az2-pg1-a", "az1-pg2-a"]);

        // RF=5 balances 3+2 across AZs, 2+1+1+1 across PGs, and 5 distinct hosts.
        let picked5 = Allocator::select_fault_domain_diverse(&nodes, &scored, 5);
        let ids5: Vec<&str> = picked5.iter().map(|n| n.node_id.as_str()).collect();
        assert_eq!(
            ids5,
            vec![
                "az1-pg1-a",
                "az2-pg1-a",
                "az1-pg2-a",
                "az2-pg2-a",
                "az1-pg1-b"
            ]
        );
    }

    #[test]
    fn select_fault_domain_diverse_spreads_single_az_across_placement_groups() {
        let nodes = vec![
            make_node("r1-a", "10.0.1.1:9801", "az-1", "rack-1"),
            make_node("r1-b", "10.0.1.2:9801", "az-1", "rack-1"),
            make_node("r2-a", "10.0.1.3:9801", "az-1", "rack-2"),
            make_node("r3-a", "10.0.1.4:9801", "az-1", "rack-3"),
        ];
        let scored = vec![(0, 0.1), (1, 0.12), (2, 0.3), (3, 0.4)];
        let picked = Allocator::select_fault_domain_diverse(&nodes, &scored, 3);
        let pgs: Vec<&str> = picked.iter().map(|n| n.placement_group.as_str()).collect();
        assert_eq!(pgs, vec!["rack-1", "rack-2", "rack-3"]);
    }

    #[test]
    fn primary_count_balances_primaries_across_asymmetric_hosts() {
        // Host A has more free RAM (lower baseline mem_pressure) than Host B.
        let host_a = NodeMetrics {
            available_memory_bytes: 28_000_000_000,
            total_memory_bytes: 32_000_000_000,
            appends_per_sec: 0,
            active_extent_count: 0,
            bytes_written_per_sec: 0,
        };
        let host_b = NodeMetrics {
            available_memory_bytes: 8_000_000_000,
            total_memory_bytes: 16_000_000_000,
            appends_per_sec: 0,
            active_extent_count: 0,
            bytes_written_per_sec: 0,
        };

        // At 0 primaries each, Host A wins the first stream.
        assert!(
            Allocator::score_node_with_primaries(Some(&host_a), 0)
                < Allocator::score_node_with_primaries(Some(&host_b), 0)
        );
        // Once Host A leads 1 stream and Host B leads 0, Host B wins the next stream.
        assert!(
            Allocator::score_node_with_primaries(Some(&host_b), 0)
                < Allocator::score_node_with_primaries(Some(&host_a), 1)
        );
    }

    #[test]
    fn suspect_registry_clears_from_mysql_incarnation_or_heartbeat_across_multi_sm() {
        let reg = SuspectRegistry::default();
        let addr = "10.0.0.2:9801".to_string();
        reg.mark(std::slice::from_ref(&addr));

        // 1. Stale DB snapshot (incarnation=10, heartbeat older than mark): stays suspect.
        let mut stale = make_node("en-2", &addr, "az-2", "pg-1");
        stale.incarnation_id = 10;
        stale.last_heartbeat_ms = now_unix_ms() - 5_000;
        assert!(reg.is_suspect_for_node(&stale));
        // Repeated check with unchanged DB row stays suspect.
        assert!(reg.is_suspect_for_node(&stale));

        // 2. Restarted EN connects to *another* SM -> MySQL incarnation bumps to 11.
        let mut restarted = stale.clone();
        restarted.incarnation_id = 11;
        assert!(
            !reg.is_suspect_for_node(&restarted),
            "incarnation change in MySQL must clear suspect entry immediately"
        );

        // 3. Re-mark suspect, then a fresh Heartbeat hits *another* SM -> newer heartbeat clears.
        reg.mark(std::slice::from_ref(&addr));
        assert!(reg.is_suspect_for_node(&stale));
        let mut refreshed_hb = stale.clone();
        refreshed_hb.last_heartbeat_ms = now_unix_ms() + 1_000;
        assert!(
            !reg.is_suspect_for_node(&refreshed_hb),
            "newer MySQL heartbeat must clear suspect entry across SMs"
        );
    }
}
