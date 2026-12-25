//! Control-plane & lifecycle metrics for `StreamManager` (`CARBON-015`).
//!
//! All hot-path counters live in [`StreamManagerMetrics`] as lock-free atomics
//! (`Ordering::Relaxed`). Cluster inventory gauges (node counts, stream count,
//! extent counts by state) are queried lazily on `GET /metrics` scrapes and
//! cached periodically by the leader `ControllerManager` for non-blocking OTLP
//! metrics export.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use log::{info, warn};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use parking_lot::Mutex;

use crate::metadata::ClusterInventorySnapshot;

/// Point-in-time snapshot of embedded RocksDB statistics tickers and live
/// column-family memory/storage properties (populated when
/// `metadata_backend = "raft"` and `rocksdb.enable_statistics = true`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RocksDbMetricsSnapshot {
    pub block_cache_hits: u64,
    pub block_cache_misses: u64,
    pub bytes_written: u64,
    pub bytes_read: u64,
    pub flush_write_bytes: u64,
    pub compact_read_bytes: u64,
    pub compact_write_bytes: u64,
    pub wal_synced: u64,
    pub stall_micros: u64,
    pub memtable_bytes: u64,
    pub live_sst_bytes: u64,
    pub estimated_keys: u64,
}

/// Bounded reason codes for `sm_schedule_skips_total{reason}` (§7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum ScheduleSkipReason {
    Warming = 0,
    Stale = 1,
    Busy = 2,
    Recovery = 3,
    Unsupported = 4,
    Topology = 5,
    Headroom = 6,
    Cooldown = 7,
    IndivisibleHotspot = 8,
    NoGain = 9,
    Paused = 10,
}

impl ScheduleSkipReason {
    pub const COUNT: usize = 11;
    pub const ALL: [(Self, &'static str); Self::COUNT] = [
        (Self::Warming, "warming"),
        (Self::Stale, "stale"),
        (Self::Busy, "busy"),
        (Self::Recovery, "recovery"),
        (Self::Unsupported, "unsupported"),
        (Self::Topology, "topology"),
        (Self::Headroom, "headroom"),
        (Self::Cooldown, "cooldown"),
        (Self::IndivisibleHotspot, "indivisible_hotspot"),
        (Self::NoGain, "no_gain"),
        (Self::Paused, "paused"),
    ];
}

/// Bounded outcome codes for `sm_schedule_attempts_total{result,role}` (§7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(usize)]
pub enum ScheduleAttemptResult {
    Activated = 0,
    Fallback = 1,
    Superseded = 2,
    Error = 3,
}

impl ScheduleAttemptResult {
    pub const COUNT: usize = 4;
    pub const ALL: [(Self, &'static str); Self::COUNT] = [
        (Self::Activated, "activated"),
        (Self::Fallback, "fallback"),
        (Self::Superseded, "superseded"),
        (Self::Error, "error"),
    ];
}

/// Lock-free monotonic counters, latency accumulators, and leadership state for `StreamManager`.
pub struct StreamManagerMetrics {
    pub is_leader: AtomicBool,
    pub schedule_evaluations: AtomicU64,
    pub schedule_proposals: AtomicU64,
    pub schedule_attempts: AtomicU64,
    pub schedule_completed: AtomicU64,
    pub schedule_errors: AtomicU64,
    pub schedule_inflight: AtomicU64,
    pub schedule_intent_age_seconds: AtomicU64,
    /// Current pool max-min utilization spread in basis points (100 = 1 percentage point).
    pub schedule_spread_bps: AtomicU64,
    /// Fraction of alive nodes with fresh scheduler samples in basis points (10_000 = 100%).
    pub schedule_observation_coverage_bps: AtomicU64,
    pub schedule_move_duration_ms_sum: AtomicU64,
    pub schedule_move_duration_ms_count: AtomicU64,
    schedule_skips: [AtomicU64; ScheduleSkipReason::COUNT],
    /// Indexed by `[result as usize * 2 + usize::from(is_secondary)]`.
    schedule_attempt_outcomes: [AtomicU64; ScheduleAttemptResult::COUNT * 2],
    pub leadership_transitions_total: AtomicU64,

    pub proactive_failovers_ok_total: AtomicU64,
    pub proactive_failovers_err_total: AtomicU64,
    pub replica_heals_ok_total: AtomicU64,
    pub replica_heals_skipped_total: AtomicU64,
    pub replica_heals_err_total: AtomicU64,
    pub client_seals_ok_total: AtomicU64,
    pub client_seals_err_total: AtomicU64,
    pub data_loss_seals_auto_total: AtomicU64,
    pub data_loss_seals_manual_total: AtomicU64,

    pub seal_phase1_duration_us_sum: AtomicU64,
    pub seal_phase1_duration_us_count: AtomicU64,
    pub seal_total_duration_us_sum: AtomicU64,
    pub seal_total_duration_us_count: AtomicU64,

    pub unready_extents_repaired_total: AtomicU64,
    pub phase2_commits_repaired_total: AtomicU64,
    pub stale_flushes_delegated_total: AtomicU64,
    pub unrecoverable_sealed_extents_total: AtomicU64,

    pub gc_runs_ok_total: AtomicU64,
    pub gc_runs_err_total: AtomicU64,
    pub gc_extents_pruned_total: AtomicU64,
    pub gc_replicas_pruned_total: AtomicU64,

    pub epoch_transition_drives_activated_total: AtomicU64,
    pub epoch_transition_drives_failed_total: AtomicU64,
    pub epoch_transition_drives_superseded_total: AtomicU64,
    pub epoch_transition_cas_miss_activation_total: AtomicU64,
    pub epoch_transition_cas_miss_phase2_total: AtomicU64,
    pub epoch_transition_phase2_spawned_total: AtomicU64,
    pub epoch_transition_phase2_completed_total: AtomicU64,
    // Stuck-transition gauges (rows older than the sweep stuck threshold,
    // refreshed by every reconciler sweep).
    pub epoch_transition_stuck_total: AtomicU64,
    pub epoch_transition_stuck_pending: AtomicU64,
    pub epoch_transition_stuck_phase2_pending: AtomicU64,

    pub rpc_requests_total: AtomicU64,
    pub forwarded_requests_total: AtomicU64,
    pub mysql_errors_total: AtomicU64,
    pub raft_term: AtomicU64,
    pub raft_last_applied_index: AtomicU64,
    pub active_tcp_connections: Arc<AtomicU64>,

    cached_inventory: Mutex<ClusterInventorySnapshot>,
    cached_rocksdb: Mutex<Option<RocksDbMetricsSnapshot>>,
}

impl Default for StreamManagerMetrics {
    fn default() -> Self {
        Self {
            is_leader: AtomicBool::new(false),
            schedule_evaluations: Default::default(),
            schedule_proposals: Default::default(),
            schedule_attempts: Default::default(),
            schedule_completed: Default::default(),
            schedule_errors: Default::default(),
            schedule_inflight: Default::default(),
            schedule_intent_age_seconds: Default::default(),
            schedule_spread_bps: Default::default(),
            schedule_observation_coverage_bps: Default::default(),
            schedule_move_duration_ms_sum: Default::default(),
            schedule_move_duration_ms_count: Default::default(),
            schedule_skips: std::array::from_fn(|_| AtomicU64::new(0)),
            schedule_attempt_outcomes: std::array::from_fn(|_| AtomicU64::new(0)),
            leadership_transitions_total: AtomicU64::new(0),
            proactive_failovers_ok_total: AtomicU64::new(0),
            proactive_failovers_err_total: AtomicU64::new(0),
            replica_heals_ok_total: AtomicU64::new(0),
            replica_heals_skipped_total: AtomicU64::new(0),
            replica_heals_err_total: AtomicU64::new(0),
            client_seals_ok_total: AtomicU64::new(0),
            client_seals_err_total: AtomicU64::new(0),
            data_loss_seals_auto_total: AtomicU64::new(0),
            data_loss_seals_manual_total: AtomicU64::new(0),
            seal_phase1_duration_us_sum: AtomicU64::new(0),
            seal_phase1_duration_us_count: AtomicU64::new(0),
            seal_total_duration_us_sum: AtomicU64::new(0),
            seal_total_duration_us_count: AtomicU64::new(0),
            unready_extents_repaired_total: AtomicU64::new(0),
            phase2_commits_repaired_total: AtomicU64::new(0),
            stale_flushes_delegated_total: AtomicU64::new(0),
            unrecoverable_sealed_extents_total: AtomicU64::new(0),
            gc_runs_ok_total: AtomicU64::new(0),
            gc_runs_err_total: AtomicU64::new(0),
            gc_extents_pruned_total: AtomicU64::new(0),
            gc_replicas_pruned_total: AtomicU64::new(0),
            epoch_transition_drives_activated_total: AtomicU64::new(0),
            epoch_transition_drives_failed_total: AtomicU64::new(0),
            epoch_transition_drives_superseded_total: AtomicU64::new(0),
            epoch_transition_cas_miss_activation_total: AtomicU64::new(0),
            epoch_transition_cas_miss_phase2_total: AtomicU64::new(0),
            epoch_transition_phase2_spawned_total: AtomicU64::new(0),
            epoch_transition_phase2_completed_total: AtomicU64::new(0),
            epoch_transition_stuck_total: AtomicU64::new(0),
            epoch_transition_stuck_pending: AtomicU64::new(0),
            epoch_transition_stuck_phase2_pending: AtomicU64::new(0),
            rpc_requests_total: AtomicU64::new(0),
            forwarded_requests_total: AtomicU64::new(0),
            mysql_errors_total: AtomicU64::new(0),
            raft_term: AtomicU64::new(0),
            raft_last_applied_index: AtomicU64::new(0),
            active_tcp_connections: Arc::new(AtomicU64::new(0)),
            cached_inventory: Mutex::new(ClusterInventorySnapshot::default()),
            cached_rocksdb: Mutex::new(None),
        }
    }
}

impl StreamManagerMetrics {
    pub fn set_leader(&self, leader: bool) {
        let prev = self.is_leader.swap(leader, Ordering::Relaxed);
        if prev != leader {
            self.leadership_transitions_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn set_raft_state(&self, term: u64, last_applied_index: u64) {
        self.raft_term.store(term, Ordering::Relaxed);
        self.raft_last_applied_index
            .store(last_applied_index, Ordering::Relaxed);
    }

    pub fn record_seal_phase1(&self, elapsed: Duration) {
        self.seal_phase1_duration_us_sum
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.seal_phase1_duration_us_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_seal_total(&self, elapsed: Duration) {
        self.seal_total_duration_us_sum
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.seal_total_duration_us_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn update_inventory_cache(&self, snap: ClusterInventorySnapshot) {
        *self.cached_inventory.lock() = snap;
    }

    pub fn cached_inventory(&self) -> ClusterInventorySnapshot {
        *self.cached_inventory.lock()
    }

    pub fn update_rocksdb_metrics_cache(&self, snap: Option<RocksDbMetricsSnapshot>) {
        *self.cached_rocksdb.lock() = snap;
    }

    pub fn cached_rocksdb_metrics(&self) -> Option<RocksDbMetricsSnapshot> {
        *self.cached_rocksdb.lock()
    }

    pub fn record_schedule_skip(&self, reason: ScheduleSkipReason) {
        self.schedule_skips[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn schedule_skip_count(&self, reason: ScheduleSkipReason) -> u64 {
        self.schedule_skips[reason as usize].load(Ordering::Relaxed)
    }

    pub fn record_schedule_attempt_outcome(
        &self,
        result: ScheduleAttemptResult,
        role: u8,
        duration_ms: Option<u64>,
    ) {
        let role_idx = usize::from(role != 0);
        self.schedule_attempt_outcomes[result as usize * 2 + role_idx]
            .fetch_add(1, Ordering::Relaxed);
        if let Some(ms) = duration_ms {
            self.schedule_move_duration_ms_sum
                .fetch_add(ms, Ordering::Relaxed);
            self.schedule_move_duration_ms_count
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Render metrics in Prometheus text exposition format (version 0.0.4).
    #[optimize(size)]
    pub fn render_prometheus(&self, node_id: &str, inv: &ClusterInventorySnapshot) -> String {
        let escaped = escape_label_value(node_id);
        let base = format!("node_id=\"{escaped}\"");
        let mut out = String::with_capacity(4096);
        let _ = writeln!(
            out,
            "# HELP sm_schedule_evaluations_total Total ScheduleController evaluation ticks.\n\
             # TYPE sm_schedule_evaluations_total counter\n\
             sm_schedule_evaluations_total{{{base}}} {}",
            self.schedule_evaluations.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_proposals_total Total rebalance moves proposed by ScheduleController.\n\
             # TYPE sm_schedule_proposals_total counter\n\
             sm_schedule_proposals_total{{{base}}} {}",
            self.schedule_proposals.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_completed_total Total scheduled rebalance moves that matched desired placement and reached terminal Phase 2.\n\
             # TYPE sm_schedule_completed_total counter\n\
             sm_schedule_completed_total{{{base}}} {}",
            self.schedule_completed.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_errors_total Total ScheduleController reconciliation errors.\n\
             # TYPE sm_schedule_errors_total counter\n\
             sm_schedule_errors_total{{{base}}} {}",
            self.schedule_errors.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_skips_total Total ScheduleController skips by bounded reason.\n\
             # TYPE sm_schedule_skips_total counter"
        );
        for (reason, label) in ScheduleSkipReason::ALL {
            let _ = writeln!(
                out,
                "sm_schedule_skips_total{{{base},reason=\"{label}\"}} {}",
                self.schedule_skips[reason as usize].load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# HELP sm_schedule_attempts_total Total scheduled rebalance attempt outcomes by result and role.\n\
             # TYPE sm_schedule_attempts_total counter"
        );
        for (result, res_label) in ScheduleAttemptResult::ALL {
            for (role_idx, role_label) in [(0usize, "primary"), (1usize, "secondary")] {
                let _ = writeln!(
                    out,
                    "sm_schedule_attempts_total{{{base},result=\"{res_label}\",role=\"{role_label}\"}} {}",
                    self.schedule_attempt_outcomes[result as usize * 2 + role_idx]
                        .load(Ordering::Relaxed)
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP sm_schedule_inflight Whether a durable ScheduledSealIntent is currently active (0 or 1).\n\
             # TYPE sm_schedule_inflight gauge\n\
             sm_schedule_inflight{{{base}}} {}",
            self.schedule_inflight.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_intent_age_seconds Age in seconds of the active ScheduledSealIntent (0 when idle).\n\
             # TYPE sm_schedule_intent_age_seconds gauge\n\
             sm_schedule_intent_age_seconds{{{base}}} {}",
            self.schedule_intent_age_seconds.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_spread Current utilization spread (max - min) across the comparison pool as a fraction of ingest budget.\n\
             # TYPE sm_schedule_spread gauge\n\
             sm_schedule_spread{{{base}}} {:.4}",
            self.schedule_spread_bps.load(Ordering::Relaxed) as f64 / 10_000.0
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_observation_coverage Fraction of alive nodes with fresh scheduler load reports.\n\
             # TYPE sm_schedule_observation_coverage gauge\n\
             sm_schedule_observation_coverage{{{base}}} {:.4}",
            self.schedule_observation_coverage_bps
                .load(Ordering::Relaxed) as f64
                / 10_000.0
        );
        let _ = writeln!(
            out,
            "# HELP sm_schedule_move_seconds_sum Cumulative duration in seconds of settled scheduled rebalance moves.\n\
             # TYPE sm_schedule_move_seconds_sum counter\n\
             sm_schedule_move_seconds_sum{{{base}}} {:.3}\n\
             # HELP sm_schedule_move_seconds_count Total number of settled scheduled rebalance moves.\n\
             # TYPE sm_schedule_move_seconds_count counter\n\
             sm_schedule_move_seconds_count{{{base}}} {}",
            self.schedule_move_duration_ms_sum.load(Ordering::Relaxed) as f64 / 1000.0,
            self.schedule_move_duration_ms_count.load(Ordering::Relaxed)
        );

        let is_leader = u64::from(self.is_leader.load(Ordering::Relaxed));
        let _ = writeln!(
            out,
            "# HELP sm_is_leader Whether this StreamManager currently holds the leadership lease (1=leader, 0=standby).\n\
             # TYPE sm_is_leader gauge\n\
             sm_is_leader{{{base}}} {is_leader}"
        );
        let _ = writeln!(
            out,
            "# HELP sm_leadership_transitions_total Total leadership state transitions observed by this StreamManager.\n\
             # TYPE sm_leadership_transitions_total counter\n\
             sm_leadership_transitions_total{{{base}}} {}",
            self.leadership_transitions_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP sm_nodes_count Number of registered ExtentNodes by state.\n\
             # TYPE sm_nodes_count gauge\n\
             sm_nodes_count{{{base},state=\"alive\"}} {}\n\
             sm_nodes_count{{{base},state=\"draining\"}} {}\n\
             sm_nodes_count{{{base},state=\"dead\"}} {}",
            inv.nodes_alive, inv.nodes_draining, inv.nodes_dead
        );
        let _ = writeln!(
            out,
            "# HELP sm_streams_total Total number of streams in metadata.\n\
             # TYPE sm_streams_total gauge\n\
             sm_streams_total{{{base}}} {}",
            inv.streams_total
        );
        let _ = writeln!(
            out,
            "# HELP sm_extents_count Number of extents in metadata by state.\n\
             # TYPE sm_extents_count gauge\n\
             sm_extents_count{{{base},state=\"mutable\"}} {}\n\
             sm_extents_count{{{base},state=\"immutable\"}} {}\n\
             sm_extents_count{{{base},state=\"flushed\"}} {}",
            inv.extents_mutable, inv.extents_immutable, inv.extents_flushed
        );

        let _ = writeln!(
            out,
            "# HELP sm_failovers_total Total stream failover / epoch seal operations by trigger and outcome.\n\
             # TYPE sm_failovers_total counter\n\
             sm_failovers_total{{{base},trigger=\"proactive\",status=\"ok\"}} {}\n\
             sm_failovers_total{{{base},trigger=\"proactive\",status=\"error\"}} {}\n\
             sm_failovers_total{{{base},trigger=\"client\",status=\"ok\"}} {}\n\
             sm_failovers_total{{{base},trigger=\"client\",status=\"error\"}} {}",
            self.proactive_failovers_ok_total.load(Ordering::Relaxed),
            self.proactive_failovers_err_total.load(Ordering::Relaxed),
            self.client_seals_ok_total.load(Ordering::Relaxed),
            self.client_seals_err_total.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP sm_data_loss_seals_total Total epoch seals that accepted potential data loss (auto all-UnknownStream vs manual repair).\n\
             # TYPE sm_data_loss_seals_total counter\n\
             sm_data_loss_seals_total{{{base},trigger=\"auto\"}} {}\n\
             sm_data_loss_seals_total{{{base},trigger=\"manual\"}} {}",
            self.data_loss_seals_auto_total.load(Ordering::Relaxed),
            self.data_loss_seals_manual_total.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP sm_replica_heals_total Total Primary-initiated HealReplica requests by outcome.\n\
             # TYPE sm_replica_heals_total counter\n\
             sm_replica_heals_total{{{base},status=\"ok\"}} {}\n\
             sm_replica_heals_total{{{base},status=\"skipped\"}} {}\n\
             sm_replica_heals_total{{{base},status=\"error\"}} {}",
            self.replica_heals_ok_total.load(Ordering::Relaxed),
            self.replica_heals_skipped_total.load(Ordering::Relaxed),
            self.replica_heals_err_total.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP sm_seal_phase1_duration_us_sum Cumulative Phase 1 seal duration in microseconds.\n\
             # TYPE sm_seal_phase1_duration_us_sum counter\n\
             sm_seal_phase1_duration_us_sum{{{base}}} {}\n\
             # HELP sm_seal_phase1_duration_us_count Total Phase 1 seal executions.\n\
             # TYPE sm_seal_phase1_duration_us_count counter\n\
             sm_seal_phase1_duration_us_count{{{base}}} {}",
            self.seal_phase1_duration_us_sum.load(Ordering::Relaxed),
            self.seal_phase1_duration_us_count.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_seal_total_duration_us_sum Cumulative end-to-end seal_and_advance_epoch duration in microseconds.\n\
             # TYPE sm_seal_total_duration_us_sum counter\n\
             sm_seal_total_duration_us_sum{{{base}}} {}\n\
             # HELP sm_seal_total_duration_us_count Total end-to-end seal_and_advance_epoch executions.\n\
             # TYPE sm_seal_total_duration_us_count counter\n\
             sm_seal_total_duration_us_count{{{base}}} {}",
            self.seal_total_duration_us_sum.load(Ordering::Relaxed),
            self.seal_total_duration_us_count.load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP sm_unready_extents_repaired_total Unready successor extents repaired by leader ticks.\n\
             # TYPE sm_unready_extents_repaired_total counter\n\
             sm_unready_extents_repaired_total{{{base}}} {}",
            self.unready_extents_repaired_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_phase2_commits_repaired_total Pending Phase 2 seal commits completed by leader ticks.\n\
             # TYPE sm_phase2_commits_repaired_total counter\n\
             sm_phase2_commits_repaired_total{{{base}}} {}",
            self.phase2_commits_repaired_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_stale_flushes_delegated_total Stale sealed extents delegated for DR S3 flush.\n\
             # TYPE sm_stale_flushes_delegated_total counter\n\
             sm_stale_flushes_delegated_total{{{base}}} {}",
            self.stale_flushes_delegated_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_unrecoverable_sealed_extents_total Sealed extents escalated as unrecoverable (CARBON-016).\n\
             # TYPE sm_unrecoverable_sealed_extents_total counter\n\
             sm_unrecoverable_sealed_extents_total{{{base}}} {}",
            self.unrecoverable_sealed_extents_total
                .load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP sm_gc_runs_total Total metadata retention GC passes by outcome.\n\
             # TYPE sm_gc_runs_total counter\n\
             sm_gc_runs_total{{{base},status=\"ok\"}} {}\n\
             sm_gc_runs_total{{{base},status=\"error\"}} {}",
            self.gc_runs_ok_total.load(Ordering::Relaxed),
            self.gc_runs_err_total.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_gc_extents_pruned_total Total expired extent rows pruned by retention GC.\n\
             # TYPE sm_gc_extents_pruned_total counter\n\
             sm_gc_extents_pruned_total{{{base}}} {}",
            self.gc_extents_pruned_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_gc_replicas_pruned_total Total orphaned stream_replica rows pruned by retention GC.\n\
             # TYPE sm_gc_replicas_pruned_total counter\n\
             sm_gc_replicas_pruned_total{{{base}}} {}",
            self.gc_replicas_pruned_total.load(Ordering::Relaxed)
        );

        let _ = writeln!(
            out,
            "# HELP sm_epoch_transition_drives_total Epoch transition drives by outcome.\n\
             # TYPE sm_epoch_transition_drives_total counter\n\
             sm_epoch_transition_drives_total{{{base},outcome=\"activated\"}} {}\n\
             sm_epoch_transition_drives_total{{{base},outcome=\"failed\"}} {}\n\
             sm_epoch_transition_drives_total{{{base},outcome=\"superseded\"}} {}",
            self.epoch_transition_drives_activated_total
                .load(Ordering::Relaxed),
            self.epoch_transition_drives_failed_total
                .load(Ordering::Relaxed),
            self.epoch_transition_drives_superseded_total
                .load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_epoch_transition_cas_miss_total Epoch transition CAS misses by axis.\n\
             # TYPE sm_epoch_transition_cas_miss_total counter\n\
             sm_epoch_transition_cas_miss_total{{{base},axis=\"activation\"}} {}\n\
             sm_epoch_transition_cas_miss_total{{{base},axis=\"phase2\"}} {}",
            self.epoch_transition_cas_miss_activation_total
                .load(Ordering::Relaxed),
            self.epoch_transition_cas_miss_phase2_total
                .load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_epoch_transition_phase2_total Phase 2 deliveries for epoch transitions by outcome.\n\
             # TYPE sm_epoch_transition_phase2_total counter\n\
             sm_epoch_transition_phase2_total{{{base},outcome=\"spawned\"}} {}\n\
             sm_epoch_transition_phase2_total{{{base},outcome=\"completed\"}} {}",
            self.epoch_transition_phase2_spawned_total
                .load(Ordering::Relaxed),
            self.epoch_transition_phase2_completed_total
                .load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_epoch_transition_stuck Non-terminal epoch transitions older than the stuck threshold, by state.\n\
             # TYPE sm_epoch_transition_stuck gauge\n\
             sm_epoch_transition_stuck{{{base},state=\"total\"}} {}\n\
             sm_epoch_transition_stuck{{{base},state=\"pending\"}} {}\n\
             sm_epoch_transition_stuck{{{base},state=\"phase2_pending\"}} {}",
            self.epoch_transition_stuck_total.load(Ordering::Relaxed),
            self.epoch_transition_stuck_pending.load(Ordering::Relaxed),
            self.epoch_transition_stuck_phase2_pending
                .load(Ordering::Relaxed),
        );

        let _ = writeln!(
            out,
            "# HELP sm_rpc_requests_total Total RPC frames handled by StreamManager.\n\
             # TYPE sm_rpc_requests_total counter\n\
             sm_rpc_requests_total{{{base}}} {}",
            self.rpc_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# HELP sm_forwarded_requests_total Total RPC frames forwarded from Follower SM to Leader SM.\n\
             # TYPE sm_forwarded_requests_total counter\n\
             sm_forwarded_requests_total{{{base}}} {}",
            self.forwarded_requests_total.load(Ordering::Relaxed)
        );
        let meta_errs = self.mysql_errors_total.load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "# HELP sm_mysql_errors_total Total MySQL metadata operation errors encountered by StreamManager.\n\
             # TYPE sm_mysql_errors_total counter\n\
             sm_mysql_errors_total{{{base}}} {meta_errs}\n\
             # HELP sm_metadata_errors_total Total metadata backend errors encountered by StreamManager.\n\
             # TYPE sm_metadata_errors_total counter\n\
             sm_metadata_errors_total{{{base}}} {meta_errs}"
        );
        let _ = writeln!(
            out,
            "# HELP sm_raft_term Current OpenRaft term (0 when using MySQL backend).\n\
             # TYPE sm_raft_term gauge\n\
             sm_raft_term{{{base}}} {}\n\
             # HELP sm_raft_last_applied_index Last applied OpenRaft log index (0 when using MySQL backend).\n\
             # TYPE sm_raft_last_applied_index gauge\n\
             sm_raft_last_applied_index{{{base}}} {}",
            self.raft_term.load(Ordering::Relaxed),
            self.raft_last_applied_index.load(Ordering::Relaxed),
        );
        let _ = writeln!(
            out,
            "# HELP sm_tcp_connections_active Active inbound TCP connections to StreamManager.\n\
             # TYPE sm_tcp_connections_active gauge\n\
             sm_tcp_connections_active{{{base}}} {}",
            self.active_tcp_connections.load(Ordering::Relaxed)
        );

        if let Some(rdb) = self.cached_rocksdb_metrics() {
            let _ = writeln!(
                out,
                "# HELP sm_rocksdb_block_cache_hits_total Cumulative RocksDB block cache hits.\n\
                 # TYPE sm_rocksdb_block_cache_hits_total counter\n\
                 sm_rocksdb_block_cache_hits_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_block_cache_misses_total Cumulative RocksDB block cache misses.\n\
                 # TYPE sm_rocksdb_block_cache_misses_total counter\n\
                 sm_rocksdb_block_cache_misses_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_bytes_written_total Cumulative bytes written to RocksDB.\n\
                 # TYPE sm_rocksdb_bytes_written_total counter\n\
                 sm_rocksdb_bytes_written_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_bytes_read_total Cumulative bytes read from RocksDB.\n\
                 # TYPE sm_rocksdb_bytes_read_total counter\n\
                 sm_rocksdb_bytes_read_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_flush_write_bytes_total Cumulative bytes written by RocksDB memtable flushes.\n\
                 # TYPE sm_rocksdb_flush_write_bytes_total counter\n\
                 sm_rocksdb_flush_write_bytes_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_compact_read_bytes_total Cumulative bytes read by RocksDB compactions.\n\
                 # TYPE sm_rocksdb_compact_read_bytes_total counter\n\
                 sm_rocksdb_compact_read_bytes_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_compact_write_bytes_total Cumulative bytes written by RocksDB compactions.\n\
                 # TYPE sm_rocksdb_compact_write_bytes_total counter\n\
                 sm_rocksdb_compact_write_bytes_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_wal_synced_total Cumulative RocksDB WAL sync operations.\n\
                 # TYPE sm_rocksdb_wal_synced_total counter\n\
                 sm_rocksdb_wal_synced_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_stall_micros_total Cumulative microseconds spent in RocksDB write stalls.\n\
                 # TYPE sm_rocksdb_stall_micros_total counter\n\
                 sm_rocksdb_stall_micros_total{{{base}}} {}\n\
                 # HELP sm_rocksdb_memtable_bytes Current memory in bytes across all RocksDB memtables.\n\
                 # TYPE sm_rocksdb_memtable_bytes gauge\n\
                 sm_rocksdb_memtable_bytes{{{base}}} {}\n\
                 # HELP sm_rocksdb_live_sst_bytes Current total size in bytes of live RocksDB SST files across all CFs.\n\
                 # TYPE sm_rocksdb_live_sst_bytes gauge\n\
                 sm_rocksdb_live_sst_bytes{{{base}}} {}\n\
                 # HELP sm_rocksdb_estimated_keys Estimated total keys across all RocksDB column families.\n\
                 # TYPE sm_rocksdb_estimated_keys gauge\n\
                 sm_rocksdb_estimated_keys{{{base}}} {}",
                rdb.block_cache_hits,
                rdb.block_cache_misses,
                rdb.bytes_written,
                rdb.bytes_read,
                rdb.flush_write_bytes,
                rdb.compact_read_bytes,
                rdb.compact_write_bytes,
                rdb.wal_synced,
                rdb.stall_micros,
                rdb.memtable_bytes,
                rdb.live_sst_bytes,
                rdb.estimated_keys,
            );
        }

        out
    }
}

fn escape_label_value(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn resolve_otlp_metrics_endpoint(configured: &str) -> Option<String> {
    if !configured.is_empty() {
        return Some(configured.to_string());
    }
    if let Ok(ep) = std::env::var("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")
        && !ep.is_empty()
    {
        return Some(ep);
    }
    if let Ok(base) = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
        && !base.is_empty()
    {
        let trimmed = base.trim_end_matches('/');
        return Some(format!("{trimmed}/v1/metrics"));
    }
    None
}

fn resolve_otlp_metrics_headers() -> HashMap<String, String> {
    let mut headers = HashMap::new();
    for env_key in [
        "OTEL_EXPORTER_OTLP_HEADERS",
        "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
    ] {
        if let Ok(raw) = std::env::var(env_key) {
            for pair in raw.split(',') {
                if let Some((k, v)) = pair.split_once('=') {
                    let k = k.trim();
                    let v = v.trim();
                    if !k.is_empty() {
                        headers.insert(k.to_string(), v.to_string());
                    }
                }
            }
        }
    }
    headers
}

/// Handle to the active OpenTelemetry OTLP/HTTP metrics provider for `StreamManager`.
pub struct OtlpMetricsHandle {
    provider: SdkMeterProvider,
    _instruments: Vec<Box<dyn std::any::Any + Send + Sync>>,
}

impl OtlpMetricsHandle {
    pub fn shutdown(self) {
        if let Err(e) = self.provider.shutdown() {
            warn!("StreamManager OTLP metrics provider shutdown error: {e}");
        }
    }
}

/// Initialize periodic OTLP/HTTP metrics push for `StreamManager`.
/// Returns `None` if no endpoint is configured.
pub fn init_otlp_metrics(
    configured_endpoint: &str,
    export_interval_secs: u64,
    node_id: &str,
    metrics: Arc<StreamManagerMetrics>,
) -> Option<OtlpMetricsHandle> {
    let endpoint = resolve_otlp_metrics_endpoint(configured_endpoint)?;
    let headers = resolve_otlp_metrics_headers();

    let mut exporter_builder = MetricExporter::builder()
        .with_http()
        .with_protocol(Protocol::HttpBinary)
        .with_endpoint(endpoint.clone())
        .with_timeout(Duration::from_secs(5));
    if !headers.is_empty() {
        exporter_builder = exporter_builder.with_headers(headers);
    }
    let exporter = match exporter_builder.build() {
        Ok(exp) => exp,
        Err(e) => {
            warn!("failed to build StreamManager OTLP metrics exporter for {endpoint}: {e}");
            return None;
        }
    };

    let interval = Duration::from_secs(export_interval_secs.max(1));
    let reader = PeriodicReader::builder(exporter)
        .with_interval(interval)
        .build();

    let resource = Resource::builder()
        .with_service_name("stream-manager")
        .with_attributes([
            KeyValue::new("service.instance.id", node_id.to_string()),
            KeyValue::new("node_id", node_id.to_string()),
        ])
        .build();

    let provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_reader(reader)
        .build();

    let meter = provider.meter("lake-stream.stream-manager");
    let base_attrs: Arc<[KeyValue]> = Arc::from([KeyValue::new("node_id", node_id.to_string())]);
    let mut instruments: Vec<Box<dyn std::any::Any + Send + Sync>> = Vec::new();

    macro_rules! obs_gauge {
        ($name:expr, $desc:expr, |$m:ident| $expr:expr) => {{
            let m = Arc::clone(&metrics);
            let attrs = Arc::clone(&base_attrs);
            let inst = meter
                .u64_observable_gauge($name)
                .with_description($desc)
                .with_callback(move |obs| {
                    let $m = &m;
                    obs.observe($expr, &attrs);
                })
                .build();
            instruments.push(Box::new(inst));
        }};
    }

    macro_rules! obs_counter {
        ($name:expr, $desc:expr, |$m:ident| $expr:expr) => {{
            let m = Arc::clone(&metrics);
            let attrs = Arc::clone(&base_attrs);
            let inst = meter
                .u64_observable_counter($name)
                .with_description($desc)
                .with_callback(move |obs| {
                    let $m = &m;
                    obs.observe($expr, &attrs);
                })
                .build();
            instruments.push(Box::new(inst));
        }};
    }

    obs_gauge!("sm.is_leader", "Leadership lease state (1=leader)", |m| {
        u64::from(m.is_leader.load(Ordering::Relaxed))
    });
    obs_gauge!("sm.nodes.alive", "Alive ExtentNodes", |m| {
        m.cached_inventory().nodes_alive
    });
    obs_gauge!("sm.nodes.draining", "Draining ExtentNodes", |m| {
        m.cached_inventory().nodes_draining
    });
    obs_gauge!("sm.nodes.dead", "Dead ExtentNodes", |m| {
        m.cached_inventory().nodes_dead
    });
    obs_gauge!("sm.streams.total", "Total streams in metadata", |m| {
        m.cached_inventory().streams_total
    });
    obs_gauge!("sm.extents.mutable", "Mutable extents in metadata", |m| {
        m.cached_inventory().extents_mutable
    });
    obs_gauge!(
        "sm.extents.immutable",
        "Immutable extents in metadata",
        |m| { m.cached_inventory().extents_immutable }
    );
    obs_gauge!("sm.extents.flushed", "Flushed extents in metadata", |m| {
        m.cached_inventory().extents_flushed
    });
    obs_gauge!("sm.tcp.connections_active", "Active TCP connections", |m| {
        m.active_tcp_connections.load(Ordering::Relaxed)
    });

    obs_counter!(
        "sm.leadership.transitions",
        "Leadership state transitions",
        |m| m.leadership_transitions_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.failovers.proactive.ok",
        "Successful proactive failovers",
        |m| m.proactive_failovers_ok_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.failovers.proactive.error",
        "Failed proactive failovers",
        |m| m.proactive_failovers_err_total.load(Ordering::Relaxed)
    );
    obs_counter!("sm.failovers.client.ok", "Successful client seals", |m| m
        .client_seals_ok_total
        .load(Ordering::Relaxed));
    obs_counter!("sm.failovers.client.error", "Failed client seals", |m| {
        m.client_seals_err_total.load(Ordering::Relaxed)
    });
    obs_counter!(
        "sm.data_loss_seals.auto",
        "Automatic all-UnknownStream data-loss recovery seals (Memory/S3)",
        |m| m.data_loss_seals_auto_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.data_loss_seals.manual",
        "Manual operator RepairStream force-seals accepting potential data loss",
        |m| m.data_loss_seals_manual_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.replica_heals.ok",
        "Successful proactive minority replica heals",
        |m| m.replica_heals_ok_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.replica_heals.skipped",
        "Skipped proactive minority replica heals (no spare or stale epoch)",
        |m| m.replica_heals_skipped_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.replica_heals.error",
        "Failed proactive minority replica heals",
        |m| m.replica_heals_err_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.seal.phase1_duration_us_sum",
        "Cumulative Phase 1 seal duration (us)",
        |m| m.seal_phase1_duration_us_sum.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.seal.total_duration_us_sum",
        "Cumulative total seal duration (us)",
        |m| m.seal_total_duration_us_sum.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.unrecoverable_sealed_extents",
        "Sealed extents escalated as unrecoverable",
        |m| m.unrecoverable_sealed_extents_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.gc.extents_pruned",
        "Expired extent rows pruned by retention GC",
        |m| m.gc_extents_pruned_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.gc.replicas_pruned",
        "Orphaned stream_replica rows pruned by retention GC",
        |m| m.gc_replicas_pruned_total.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.epoch_transition.drives_activated",
        "Epoch transition drives that activated",
        |m| m
            .epoch_transition_drives_activated_total
            .load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.epoch_transition.drives_failed",
        "Epoch transition drives that failed registration",
        |m| m
            .epoch_transition_drives_failed_total
            .load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.epoch_transition.cas_miss",
        "Epoch transition CAS misses (both axes)",
        |m| {
            m.epoch_transition_cas_miss_activation_total
                .load(Ordering::Relaxed)
                + m.epoch_transition_cas_miss_phase2_total
                    .load(Ordering::Relaxed)
        }
    );
    obs_gauge!(
        "sm.epoch_transition.stuck",
        "Non-terminal epoch transitions older than the stuck threshold",
        |m| m.epoch_transition_stuck_total.load(Ordering::Relaxed)
    );
    obs_counter!("sm.rpc.requests", "Total RPC requests handled", |m| {
        m.rpc_requests_total.load(Ordering::Relaxed)
    });
    obs_counter!(
        "sm.rpc.forwarded",
        "Total RPC requests forwarded from Follower SM to Leader SM",
        |m| m.forwarded_requests_total.load(Ordering::Relaxed)
    );
    obs_counter!("sm.mysql.errors", "Total MySQL metadata errors", |m| {
        m.mysql_errors_total.load(Ordering::Relaxed)
    });
    obs_counter!("sm.metadata.errors", "Total metadata backend errors", |m| {
        m.mysql_errors_total.load(Ordering::Relaxed)
    });
    obs_gauge!("sm.raft.term", "Current OpenRaft term", |m| {
        m.raft_term.load(Ordering::Relaxed)
    });
    obs_gauge!(
        "sm.raft.last_applied_index",
        "Last applied OpenRaft log index",
        |m| m.raft_last_applied_index.load(Ordering::Relaxed)
    );
    obs_counter!(
        "sm.rocksdb.block_cache.hits",
        "Cumulative RocksDB block cache hits",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.block_cache_hits)
    );
    obs_counter!(
        "sm.rocksdb.block_cache.misses",
        "Cumulative RocksDB block cache misses",
        |m| m
            .cached_rocksdb_metrics()
            .map_or(0, |r| r.block_cache_misses)
    );
    obs_counter!(
        "sm.rocksdb.bytes_written",
        "Cumulative bytes written to RocksDB",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.bytes_written)
    );
    obs_counter!(
        "sm.rocksdb.bytes_read",
        "Cumulative bytes read from RocksDB",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.bytes_read)
    );
    obs_counter!(
        "sm.rocksdb.flush_write_bytes",
        "Cumulative bytes written by RocksDB memtable flushes",
        |m| m
            .cached_rocksdb_metrics()
            .map_or(0, |r| r.flush_write_bytes)
    );
    obs_counter!(
        "sm.rocksdb.compact_read_bytes",
        "Cumulative bytes read by RocksDB compactions",
        |m| m
            .cached_rocksdb_metrics()
            .map_or(0, |r| r.compact_read_bytes)
    );
    obs_counter!(
        "sm.rocksdb.compact_write_bytes",
        "Cumulative bytes written by RocksDB compactions",
        |m| m
            .cached_rocksdb_metrics()
            .map_or(0, |r| r.compact_write_bytes)
    );
    obs_counter!(
        "sm.rocksdb.wal_synced",
        "Cumulative RocksDB WAL sync operations",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.wal_synced)
    );
    obs_counter!(
        "sm.rocksdb.stall_micros",
        "Cumulative microseconds spent in RocksDB write stalls",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.stall_micros)
    );
    obs_gauge!(
        "sm.rocksdb.memtable_bytes",
        "Current memory in bytes across all RocksDB memtables",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.memtable_bytes)
    );
    obs_gauge!(
        "sm.rocksdb.live_sst_bytes",
        "Current total size in bytes of live RocksDB SST files",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.live_sst_bytes)
    );
    obs_gauge!(
        "sm.rocksdb.estimated_keys",
        "Estimated total keys across all RocksDB column families",
        |m| m.cached_rocksdb_metrics().map_or(0, |r| r.estimated_keys)
    );

    info!(
        "StreamManager OTLP metrics push initialized: endpoint={endpoint}, interval={interval:?}"
    );

    Some(OtlpMetricsHandle {
        provider,
        _instruments: instruments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_exposition_renders_core_sm_metrics() {
        let m = StreamManagerMetrics::default();
        m.set_leader(true);
        m.proactive_failovers_ok_total
            .fetch_add(3, Ordering::Relaxed);
        m.gc_extents_pruned_total.fetch_add(42, Ordering::Relaxed);
        m.unrecoverable_sealed_extents_total
            .fetch_add(1, Ordering::Relaxed);
        m.record_seal_phase1(Duration::from_millis(5));
        m.record_seal_total(Duration::from_millis(20));

        let inv = ClusterInventorySnapshot {
            nodes_alive: 3,
            nodes_draining: 1,
            nodes_dead: 1,
            streams_total: 12,
            extents_mutable: 12,
            extents_immutable: 2,
            extents_flushed: 100,
        };
        let rendered = m.render_prometheus("9.134.132.135:9800", &inv);
        assert!(rendered.contains("sm_is_leader{node_id=\"9.134.132.135:9800\"} 1"));
        assert!(
            rendered.contains("sm_leadership_transitions_total{node_id=\"9.134.132.135:9800\"} 1")
        );
        assert!(
            rendered.contains("sm_nodes_count{node_id=\"9.134.132.135:9800\",state=\"alive\"} 3")
        );
        assert!(
            rendered
                .contains("sm_nodes_count{node_id=\"9.134.132.135:9800\",state=\"draining\"} 1")
        );
        assert!(
            rendered
                .contains("sm_extents_count{node_id=\"9.134.132.135:9800\",state=\"flushed\"} 100")
        );
        assert!(rendered.contains("sm_failovers_total{node_id=\"9.134.132.135:9800\",trigger=\"proactive\",status=\"ok\"} 3"));
        assert!(rendered.contains("sm_gc_extents_pruned_total{node_id=\"9.134.132.135:9800\"} 42"));
        assert!(
            rendered.contains(
                "sm_unrecoverable_sealed_extents_total{node_id=\"9.134.132.135:9800\"} 1"
            )
        );
        assert!(
            rendered.contains("sm_seal_phase1_duration_us_count{node_id=\"9.134.132.135:9800\"} 1")
        );
        assert!(
            !rendered.contains("sm_rocksdb_"),
            "RocksDB metrics must be omitted when cached_rocksdb is None"
        );

        m.update_rocksdb_metrics_cache(Some(RocksDbMetricsSnapshot {
            block_cache_hits: 120,
            block_cache_misses: 5,
            bytes_written: 4096,
            bytes_read: 8192,
            flush_write_bytes: 2048,
            compact_read_bytes: 1024,
            compact_write_bytes: 512,
            wal_synced: 17,
            stall_micros: 0,
            memtable_bytes: 65536,
            live_sst_bytes: 131072,
            estimated_keys: 42,
        }));
        let with_rdb = m.render_prometheus("9.134.132.135:9800", &inv);
        assert!(
            with_rdb
                .contains("sm_rocksdb_block_cache_hits_total{node_id=\"9.134.132.135:9800\"} 120")
        );
        assert!(
            with_rdb.contains("sm_rocksdb_wal_synced_total{node_id=\"9.134.132.135:9800\"} 17")
        );
        assert!(
            with_rdb.contains("sm_rocksdb_memtable_bytes{node_id=\"9.134.132.135:9800\"} 65536")
        );
        assert!(
            with_rdb.contains("sm_rocksdb_live_sst_bytes{node_id=\"9.134.132.135:9800\"} 131072")
        );
    }
}
