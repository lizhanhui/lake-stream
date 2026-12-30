use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::stats::{
    AtomicStatsLevel, CoreLocal, LogHistogram, LogHistogramSnapshot, SlowEventTracker, StatsLevel,
};
use log::{info, warn};
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::BrokerContext;

/// Fixed Kafka API set matching `protocol_kafka::SUPPORTED_APIS`, plus `Unknown`.
///
/// Histograms and success counters are arrays indexed by this enum, so the hot path
/// never looks up a `HashMap`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum KafkaApiKind {
    Produce = 0,
    Fetch = 1,
    ListOffsets = 2,
    Metadata = 3,
    OffsetCommit = 4,
    OffsetFetch = 5,
    FindCoordinator = 6,
    JoinGroup = 7,
    Heartbeat = 8,
    LeaveGroup = 9,
    SyncGroup = 10,
    DescribeGroups = 11,
    ListGroups = 12,
    ApiVersions = 13,
    CreateTopics = 14,
    DeleteTopics = 15,
    InitProducerId = 16,
    DescribeConfigs = 17,
    AlterConfigs = 18,
    IncrementalAlterConfigs = 19,
    Unknown = 20,
}

impl KafkaApiKind {
    pub const COUNT: usize = 21;

    pub const ALL: [KafkaApiKind; Self::COUNT] = [
        Self::Produce,
        Self::Fetch,
        Self::ListOffsets,
        Self::Metadata,
        Self::OffsetCommit,
        Self::OffsetFetch,
        Self::FindCoordinator,
        Self::JoinGroup,
        Self::Heartbeat,
        Self::LeaveGroup,
        Self::SyncGroup,
        Self::DescribeGroups,
        Self::ListGroups,
        Self::ApiVersions,
        Self::CreateTopics,
        Self::DeleteTopics,
        Self::InitProducerId,
        Self::DescribeConfigs,
        Self::AlterConfigs,
        Self::IncrementalAlterConfigs,
        Self::Unknown,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Produce => "Produce",
            Self::Fetch => "Fetch",
            Self::ListOffsets => "ListOffsets",
            Self::Metadata => "Metadata",
            Self::OffsetCommit => "OffsetCommit",
            Self::OffsetFetch => "OffsetFetch",
            Self::FindCoordinator => "FindCoordinator",
            Self::JoinGroup => "JoinGroup",
            Self::Heartbeat => "Heartbeat",
            Self::LeaveGroup => "LeaveGroup",
            Self::SyncGroup => "SyncGroup",
            Self::DescribeGroups => "DescribeGroups",
            Self::ListGroups => "ListGroups",
            Self::ApiVersions => "ApiVersions",
            Self::CreateTopics => "CreateTopics",
            Self::DeleteTopics => "DeleteTopics",
            Self::InitProducerId => "InitProducerId",
            Self::DescribeConfigs => "DescribeConfigs",
            Self::AlterConfigs => "AlterConfigs",
            Self::IncrementalAlterConfigs => "IncrementalAlterConfigs",
            Self::Unknown => "Unknown",
        }
    }

    pub fn from_label(label: &str) -> Self {
        match label {
            "Produce" => Self::Produce,
            "Fetch" => Self::Fetch,
            "ListOffsets" => Self::ListOffsets,
            "Metadata" => Self::Metadata,
            "OffsetCommit" => Self::OffsetCommit,
            "OffsetFetch" => Self::OffsetFetch,
            "FindCoordinator" => Self::FindCoordinator,
            "JoinGroup" => Self::JoinGroup,
            "Heartbeat" => Self::Heartbeat,
            "LeaveGroup" => Self::LeaveGroup,
            "SyncGroup" => Self::SyncGroup,
            "DescribeGroups" => Self::DescribeGroups,
            "ListGroups" => Self::ListGroups,
            "ApiVersions" => Self::ApiVersions,
            "CreateTopics" => Self::CreateTopics,
            "DeleteTopics" => Self::DeleteTopics,
            "InitProducerId" => Self::InitProducerId,
            "DescribeConfigs" => Self::DescribeConfigs,
            "AlterConfigs" => Self::AlterConfigs,
            "IncrementalAlterConfigs" => Self::IncrementalAlterConfigs,
            _ => Self::Unknown,
        }
    }
}

/// Lock-free + labeled operational metrics for `lake-broker` (`KB-005`).
#[derive(Default)]
pub struct BrokerMetrics {
    pub active_connections: AtomicU64,
    pub kafka_requests_total: AtomicU64,
    pub kafka_request_errors_total: AtomicU64,
    pub produce_requests_total: AtomicU64,
    pub produce_batches_total: AtomicU64,
    pub produce_bytes_total: AtomicU64,
    pub init_producer_id_total: AtomicU64,
    pub fetch_requests_total: AtomicU64,
    pub fetch_bytes_total: AtomicU64,
    pub fetch_long_poll_wakeups_total: AtomicU64,
    pub extent_cache_hits_total: AtomicU64,
    pub extent_cache_misses_total: AtomicU64,
    pub mqtt_active_connections: AtomicU64,
    pub mqtt_publishes_in_total: AtomicU64,
    pub mqtt_publishes_out_total: AtomicU64,
    pub mqtt_subscribes_total: AtomicU64,
    pub mqtt_session_takeovers_total: AtomicU64,
    pub mqtt_wills_fired_total: AtomicU64,
    pub mqtt_will_claim_conflicts_total: AtomicU64,
    pub mqtt_will_renewal_losses_total: AtomicU64,
    pub mqtt_will_missing_bodies_total: AtomicU64,
    pub mqtt_will_uncertain_routes_total: AtomicU64,
    pub mqtt_will_retained_replays_total: AtomicU64,
    pub mqtt_will_retained_conflicts_total: AtomicU64,
    pub mqtt_will_close_retries_total: AtomicU64,
    pub mqtt_will_retries_total: AtomicU64,
    pub mqtt_will_orphan_recoveries_total: AtomicU64,
    pub mqtt_will_staging_timeouts_total: AtomicU64,
    pub mqtt_will_orphan_cleanups_total: AtomicU64,
    pub mqtt_will_stale_cursor_restarts_total: AtomicU64,
    /// Controller's last sample, indexed by durable work state (0..=4).
    pub mqtt_will_work: [AtomicU64; 5],
    pub mqtt_will_oldest_overdue_ms: AtomicU64,
    will_activation_latency: CoreLocal<LogHistogram>,
    will_dispatch_lag: CoreLocal<LogHistogram>,
    pub mqtt_retained_puts_total: AtomicU64,
    pub mqtt_retained_deletes_total: AtomicU64,
    pub mqtt_retained_gets_total: AtomicU64,
    pub mqtt_retained_scans_total: AtomicU64,
    pub mqtt_retained_scan_pages_total: AtomicU64,
    pub mqtt_retained_conflicts_total: AtomicU64,
    pub mqtt_retained_stale_cursor_restarts_total: AtomicU64,
    pub mqtt_retained_errors_total: AtomicU64,
    // M6a KV session metrics (`lake_broker_mqtt_session_*`)
    pub mqtt_session_cas_conflicts_total: AtomicU64,
    pub mqtt_session_epoch_mismatches_total: AtomicU64,
    pub mqtt_session_unknown_outcomes_total: AtomicU64,
    pub mqtt_session_inflight_chunks_written_total: AtomicU64,
    pub mqtt_session_purge_backlog: AtomicU64,
    pub mqtt_session_purge_rows_deleted_total: AtomicU64,
    pub mqtt_session_sql_index_sync_errors_total: AtomicU64,
    pub mqtt_session_reconciled_drift_total: AtomicU64,
    pub mqtt_session_corrupt_records_total: AtomicU64,
    pub mqtt_session_share_cursor_fence_rejects_total: AtomicU64,
    pub mqtt_session_stale_cursor_restarts_total: AtomicU64,
    level: AtomicStatsLevel,
    success_by_api: CoreLocal<[AtomicU64; KafkaApiKind::COUNT]>,
    latency_by_api: CoreLocal<[LogHistogram; KafkaApiKind::COUNT]>,
    /// Client-visible MQTT retained op latencies: 0 = put, 1 = delete, 2 = get, 3 = scan.
    retained_latency: CoreLocal<[LogHistogram; 4]>,
    /// Non-zero Kafka error codes only. The success path stays on `success_by_api`.
    errors_by_api: Mutex<HashMap<(KafkaApiKind, i16), u64>>,
    slow: SlowEventTracker,
}

impl BrokerMetrics {
    pub fn apply_config(&self, stats_level: &str, slow_threshold_us: u64) {
        self.level.set(StatsLevel::from_str_lossy(stats_level));
        self.slow.set_threshold_us(slow_threshold_us);
    }

    pub fn set_level(&self, level: StatsLevel) {
        self.level.set(level);
    }

    #[inline]
    pub fn tickers_enabled(&self) -> bool {
        self.level.tickers_enabled()
    }

    #[inline]
    pub fn histograms_enabled(&self) -> bool {
        self.level.histograms_enabled()
    }

    #[inline]
    pub fn add_ticker(&self, counter: &AtomicU64, delta: u64) {
        if self.level.tickers_enabled() {
            counter.fetch_add(delta, Ordering::Relaxed);
        }
    }

    /// Record per-API request latency and resulting Kafka protocol error code (`0` = OK).
    ///
    /// Success counts and histograms update the calling thread's cache-line shard.
    /// A non-zero `error_code` takes the cold-path map. Histograms and the slow-event
    /// ring are skipped when `stats_level` is below `Standard` or when `duration` is `None`.
    pub fn record_kafka_request(
        &self,
        api_name: &'static str,
        error_code: i16,
        duration: Option<Duration>,
    ) {
        if !self.level.tickers_enabled() {
            return;
        }
        let kind = KafkaApiKind::from_label(api_name);
        if error_code != 0 {
            self.kafka_request_errors_total
                .fetch_add(1, Ordering::Relaxed);
            let mut map = self.errors_by_api.lock();
            *map.entry((kind, error_code)).or_insert(0) += 1;
        } else {
            self.success_by_api.get()[kind as usize].fetch_add(1, Ordering::Relaxed);
        }
        let Some(duration) = duration else {
            return;
        };
        if !self.level.histograms_enabled() {
            return;
        }
        let us = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.latency_by_api.get()[kind as usize].add(us);
        if matches!(kind, KafkaApiKind::Produce | KafkaApiKind::Fetch) {
            self.slow.maybe_record(0, 0, kind.as_str(), error_code, us);
        }
    }

    /// Record a client-visible MQTT retained operation latency without raw topic labels.
    /// `op_idx`: `0 = put`, `1 = delete`, `2 = get`, `3 = scan`.
    pub fn record_mqtt_retained_latency(&self, op_idx: usize, duration: Duration) {
        if !self.level.histograms_enabled() || op_idx >= 4 {
            return;
        }
        let us = u64::try_from(duration.as_micros()).unwrap_or(u64::MAX);
        self.retained_latency.get()[op_idx].add(us);
    }

    fn retained_latency_snapshot(&self, op_idx: usize) -> LogHistogramSnapshot {
        let mut snap = LogHistogramSnapshot::default();
        for shard in self.retained_latency.iter() {
            shard[op_idx].merge_into(&mut snap);
        }
        snap
    }

    /// Time from starting Will staging to successful lease activation.
    pub fn record_mqtt_will_activation_latency(&self, duration: Duration) {
        if self.histograms_enabled() {
            self.will_activation_latency
                .get()
                .add(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX));
        }
    }

    /// Time from the MQTT deadline (not the retry hint) to first publication.
    pub fn record_mqtt_will_dispatch_lag(&self, duration: Duration) {
        if self.histograms_enabled() {
            self.will_dispatch_lag
                .get()
                .add(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX));
        }
    }

    fn render_will_metrics(&self, out: &mut String) {
        for (name, counter) in [
            ("claim_conflicts", &self.mqtt_will_claim_conflicts_total),
            ("renewal_losses", &self.mqtt_will_renewal_losses_total),
            ("missing_bodies", &self.mqtt_will_missing_bodies_total),
            ("uncertain_routes", &self.mqtt_will_uncertain_routes_total),
            ("retained_replays", &self.mqtt_will_retained_replays_total),
            (
                "retained_conflicts",
                &self.mqtt_will_retained_conflicts_total,
            ),
            ("close_retries", &self.mqtt_will_close_retries_total),
            ("retries", &self.mqtt_will_retries_total),
            ("orphan_recoveries", &self.mqtt_will_orphan_recoveries_total),
            ("staging_timeouts", &self.mqtt_will_staging_timeouts_total),
            ("orphan_cleanups", &self.mqtt_will_orphan_cleanups_total),
            (
                "stale_cursor_restarts",
                &self.mqtt_will_stale_cursor_restarts_total,
            ),
        ] {
            let _ = writeln!(out, "# TYPE lake_broker_mqtt_will_{name}_total counter");
            let _ = writeln!(
                out,
                "lake_broker_mqtt_will_{name}_total {}",
                counter.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_will_work gauge");
        let states = ["staging", "armed", "waiting", "ready", "cleanup"];
        for (name, gauge) in states.iter().zip(&self.mqtt_will_work) {
            let _ = writeln!(
                out,
                "lake_broker_mqtt_will_work{{state=\"{name}\"}} {}",
                gauge.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_will_oldest_overdue_ms gauge");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_will_oldest_overdue_ms {}",
            self.mqtt_will_oldest_overdue_ms.load(Ordering::Relaxed)
        );
        for (name, hist) in [
            (
                "lake_broker_mqtt_will_activation_duration_us",
                &self.will_activation_latency,
            ),
            (
                "lake_broker_mqtt_will_dispatch_lag_us",
                &self.will_dispatch_lag,
            ),
        ] {
            let mut snapshot = LogHistogramSnapshot::default();
            for shard in hist.iter() {
                shard.merge_into(&mut snapshot);
            }
            if !snapshot.is_empty() {
                let _ = writeln!(out, "# TYPE {name} histogram");
                snapshot.write_prometheus(out, name, "");
            }
        }
        for (name, counter) in [
            ("cas_conflicts", &self.mqtt_session_cas_conflicts_total),
            (
                "epoch_mismatches",
                &self.mqtt_session_epoch_mismatches_total,
            ),
            (
                "unknown_outcomes",
                &self.mqtt_session_unknown_outcomes_total,
            ),
            (
                "inflight_chunks_written",
                &self.mqtt_session_inflight_chunks_written_total,
            ),
            (
                "purge_rows_deleted",
                &self.mqtt_session_purge_rows_deleted_total,
            ),
            (
                "sql_index_sync_errors",
                &self.mqtt_session_sql_index_sync_errors_total,
            ),
            (
                "reconciled_drift",
                &self.mqtt_session_reconciled_drift_total,
            ),
            ("corrupt_records", &self.mqtt_session_corrupt_records_total),
            (
                "share_cursor_fence_rejects",
                &self.mqtt_session_share_cursor_fence_rejects_total,
            ),
            (
                "stale_cursor_restarts",
                &self.mqtt_session_stale_cursor_restarts_total,
            ),
        ] {
            let _ = writeln!(out, "# TYPE lake_broker_mqtt_session_{name}_total counter");
            let _ = writeln!(
                out,
                "lake_broker_mqtt_session_{name}_total {}",
                counter.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_session_purge_backlog gauge");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_session_purge_backlog {}",
            self.mqtt_session_purge_backlog.load(Ordering::Relaxed)
        );
    }

    pub fn format_slow_events(&self) -> String {
        self.slow.format_text()
    }

    fn success_count(&self, kind: KafkaApiKind) -> u64 {
        let idx = kind as usize;
        self.success_by_api
            .iter()
            .map(|shard| shard[idx].load(Ordering::Relaxed))
            .sum()
    }

    fn latency_snapshot(&self, kind: KafkaApiKind) -> LogHistogramSnapshot {
        let mut snap = LogHistogramSnapshot::default();
        let idx = kind as usize;
        for shard in self.latency_by_api.iter() {
            shard[idx].merge_into(&mut snap);
        }
        snap
    }

    #[optimize(size)]
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        let _ = writeln!(out, "# TYPE lake_broker_active_connections gauge");
        let _ = writeln!(
            out,
            "lake_broker_active_connections {}",
            self.active_connections.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_kafka_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kafka_requests_total {}",
            self.kafka_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_kafka_request_errors_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kafka_request_errors_total {}",
            self.kafka_request_errors_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_requests_total {}",
            self.produce_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_batches_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_batches_total {}",
            self.produce_batches_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_produce_bytes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_produce_bytes_total {}",
            self.produce_bytes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_init_producer_id_total counter");
        let _ = writeln!(
            out,
            "lake_broker_init_producer_id_total {}",
            self.init_producer_id_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_fetch_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_fetch_requests_total {}",
            self.fetch_requests_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_fetch_bytes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_fetch_bytes_total {}",
            self.fetch_bytes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_fetch_long_poll_wakeups_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_fetch_long_poll_wakeups_total {}",
            self.fetch_long_poll_wakeups_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_extent_cache_hits_total counter");
        let _ = writeln!(
            out,
            "lake_broker_extent_cache_hits_total {}",
            self.extent_cache_hits_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_extent_cache_misses_total counter");
        let _ = writeln!(
            out,
            "lake_broker_extent_cache_misses_total {}",
            self.extent_cache_misses_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_active_connections gauge");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_active_connections {}",
            self.mqtt_active_connections.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_publishes_in_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_publishes_in_total {}",
            self.mqtt_publishes_in_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_publishes_out_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_publishes_out_total {}",
            self.mqtt_publishes_out_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_subscribes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_subscribes_total {}",
            self.mqtt_subscribes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_mqtt_session_takeovers_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_session_takeovers_total {}",
            self.mqtt_session_takeovers_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_wills_fired_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_wills_fired_total {}",
            self.mqtt_wills_fired_total.load(Ordering::Relaxed)
        );
        self.render_will_metrics(&mut out);
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_retained_ops_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_ops_total{{op=\"put\"}} {}",
            self.mqtt_retained_puts_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_ops_total{{op=\"delete\"}} {}",
            self.mqtt_retained_deletes_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_ops_total{{op=\"get\"}} {}",
            self.mqtt_retained_gets_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_ops_total{{op=\"scan\"}} {}",
            self.mqtt_retained_scans_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_mqtt_retained_scan_pages_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_scan_pages_total {}",
            self.mqtt_retained_scan_pages_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_mqtt_retained_conflicts_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_conflicts_total {}",
            self.mqtt_retained_conflicts_total.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_mqtt_retained_stale_cursor_restarts_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_stale_cursor_restarts_total {}",
            self.mqtt_retained_stale_cursor_restarts_total
                .load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE lake_broker_mqtt_retained_errors_total counter");
        let _ = writeln!(
            out,
            "lake_broker_mqtt_retained_errors_total {}",
            self.mqtt_retained_errors_total.load(Ordering::Relaxed)
        );
        let retained_ops = [(0, "put"), (1, "delete"), (2, "get"), (3, "scan")];
        let retained_snaps: Vec<(&str, LogHistogramSnapshot)> = retained_ops
            .into_iter()
            .map(|(idx, name)| (name, self.retained_latency_snapshot(idx)))
            .filter(|(_, snap)| !snap.is_empty())
            .collect();
        if !retained_snaps.is_empty() {
            let _ = writeln!(
                out,
                "# TYPE lake_broker_mqtt_retained_duration_us histogram"
            );
            for (name, snap) in &retained_snaps {
                let labels = format!("op=\"{name}\"");
                snap.write_prometheus_histogram(
                    &mut out,
                    "lake_broker_mqtt_retained_duration_us",
                    &labels,
                );
            }
        }

        let _ = writeln!(out, "# TYPE lake_broker_kafka_api_responses_total counter");
        for kind in KafkaApiKind::ALL {
            let ok = self.success_count(kind);
            if ok > 0 {
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_api_responses_total{{api=\"{}\",error_code=\"0\"}} {ok}",
                    kind.as_str()
                );
            }
        }
        {
            let map = self.errors_by_api.lock();
            for ((kind, code), count) in map.iter() {
                let _ = writeln!(
                    out,
                    "lake_broker_kafka_api_responses_total{{api=\"{}\",error_code=\"{code}\"}} {count}",
                    kind.as_str()
                );
            }
        }

        let latency_snaps: Vec<(KafkaApiKind, LogHistogramSnapshot)> = KafkaApiKind::ALL
            .into_iter()
            .map(|kind| (kind, self.latency_snapshot(kind)))
            .filter(|(_, snap)| !snap.is_empty())
            .collect();

        let _ = writeln!(
            out,
            "# TYPE lake_broker_kafka_request_duration_us histogram"
        );
        for (kind, snap) in &latency_snaps {
            let labels = format!("api=\"{}\"", kind.as_str());
            snap.write_prometheus_histogram(
                &mut out,
                "lake_broker_kafka_request_duration_us",
                &labels,
            );
        }
        if !latency_snaps.is_empty() {
            let _ = writeln!(
                out,
                "# TYPE lake_broker_kafka_request_duration_us_max gauge"
            );
            for (kind, snap) in &latency_snaps {
                let labels = format!("api=\"{}\"", kind.as_str());
                snap.write_prometheus_max(
                    &mut out,
                    "lake_broker_kafka_request_duration_us",
                    &labels,
                );
            }
        }

        let _ = writeln!(out, "# TYPE lake_broker_kafka_slow_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kafka_slow_requests_total {}",
            self.slow.slow_total()
        );

        out
    }
}

/// Render partition client routing and embedded PartitionServer / per-shard metrics in
/// Prometheus exposition format. Uses only low-cardinality IDs (`partition_id`, `table_id`,
/// `route`), never raw topic labels.
pub fn append_partition_prometheus(
    out: &mut String,
    router: Option<broker_kv::RouterMetricsSnapshot>,
    server: Option<&partition_server::ServerMetricsSnapshot>,
) {
    if let Some(r) = router {
        let _ = writeln!(out, "# TYPE lake_broker_kv_requests_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_requests_total{{route=\"local\"}} {}",
            r.local_requests_total
        );
        let _ = writeln!(
            out,
            "lake_broker_kv_requests_total{{route=\"remote\"}} {}",
            r.remote_requests_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_pm_map_refreshes_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_pm_map_refreshes_total {}",
            r.pm_map_refreshes_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_retries_total counter");
        let _ = writeln!(out, "lake_broker_kv_retries_total {}", r.retries_total);
        let _ = writeln!(
            out,
            "# TYPE lake_broker_kv_stale_route_retries_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_kv_stale_route_retries_total {}",
            r.stale_route_retries_total
        );
        let _ = writeln!(
            out,
            "# TYPE lake_broker_kv_overloaded_retries_total counter"
        );
        let _ = writeln!(
            out,
            "lake_broker_kv_overloaded_retries_total {}",
            r.overloaded_retries_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_unknown_outcome_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_unknown_outcome_total {}",
            r.unknown_outcome_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_unavailable_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_unavailable_total {}",
            r.unavailable_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_scan_pages_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_scan_pages_total {}",
            r.scan_pages_total
        );
        let _ = writeln!(out, "# TYPE lake_broker_kv_scan_range_fanout_total counter");
        let _ = writeln!(
            out,
            "lake_broker_kv_scan_range_fanout_total {}",
            r.scan_range_fanout_total
        );
    }

    if let Some(s) = server {
        let _ = writeln!(out, "# TYPE lake_ps_hosted_ranges gauge");
        let _ = writeln!(out, "lake_ps_hosted_ranges {}", s.hosted_ranges);
        let _ = writeln!(out, "# TYPE lake_ps_active_rpc_tasks gauge");
        let _ = writeln!(out, "lake_ps_active_rpc_tasks {}", s.active_rpc_tasks);
        let _ = writeln!(out, "# TYPE lake_ps_ownership_activations_total counter");
        let _ = writeln!(
            out,
            "lake_ps_ownership_activations_total {}",
            s.ownership_activations_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_ownership_retirements_total counter");
        let _ = writeln!(
            out,
            "lake_ps_ownership_retirements_total {}",
            s.ownership_retirements_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_stale_route_rejections_total counter");
        let _ = writeln!(
            out,
            "lake_ps_stale_route_rejections_total {}",
            s.stale_route_rejections_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_deadline_rejections_total counter");
        let _ = writeln!(
            out,
            "lake_ps_deadline_rejections_total {}",
            s.deadline_rejections_total
        );
        let _ = writeln!(out, "# TYPE lake_ps_throttled_overloaded_total counter");
        let _ = writeln!(
            out,
            "lake_ps_throttled_overloaded_total {}",
            s.throttled_overloaded_total
        );
        if !s.shards.is_empty() {
            let _ = writeln!(out, "# TYPE lake_ps_shard_reads_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_reads_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.reads_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_writes_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_writes_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.writes_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_conflicts_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_conflicts_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.conflicts_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_pending_queue_bytes gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_pending_queue_bytes{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.pending_queue_bytes
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_us_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_us_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_us_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_count counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_count{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_count
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_await_durable_max_us gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_await_durable_max_us{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.await_durable_max_us
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_recovery_duration_ms gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_recovery_duration_ms{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.recovery_duration_ms
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_recovery_wal_committed_end gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_recovery_wal_committed_end{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.recovery_wal_committed_end
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_l0_flushes_total counter");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_l0_flushes_total{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.l0_flushes_total
                );
            }
            let _ = writeln!(out, "# TYPE lake_ps_shard_revision gauge");
            for sh in &s.shards {
                let _ = writeln!(
                    out,
                    "lake_ps_shard_revision{{partition_id=\"{}\",table_id=\"{}\"}} {}",
                    sh.partition_id, sh.table_id, sh.current_revision
                );
            }
        }
    }
}

/// Evaluate full broker readiness (`KB-005`):
/// 1. MySQL metadata database reachable (`SELECT 1`)
/// 2. This process's `(broker_id, incarnation_id)` is still registered alive in `broker_node`
/// 3. LakeStream `StreamManager` reachable
pub async fn check_readiness(ctx: &BrokerContext) -> Result<(), String> {
    if let Err(e) = ctx.store.ping().await {
        return Err(format!("mysql ping failed: {e}"));
    }
    if !ctx.registry.is_registered_alive() {
        return Err(format!(
            "broker {} incarnation {} is fenced or expired",
            ctx.registry.local().broker_id,
            ctx.registry.local().incarnation_id
        ));
    }
    match tokio::time::timeout(
        Duration::from_secs(2),
        ctx.log_manager.cluster_client().ping_sm(),
    )
    .await
    {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(format!("stream-manager unreachable: {e}")),
        Err(_) => Err("stream-manager ping timed out".to_string()),
    }
}

/// Lightweight HTTP server exposing `GET /healthz`, `GET /readyz`, and `GET /metrics`.
pub async fn spawn_health_server(
    bind_addr: &str,
    ctx: Arc<BrokerContext>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> std::io::Result<JoinHandle<()>> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!("lake-broker health/metrics HTTP server listening on {local_addr}");

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                accepted = listener.accept() => {
                    let Ok((mut socket, _)) = accepted else {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    };
                    let req_ctx = ctx.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 2048];
                        let Ok(n) = socket.read(&mut buf).await else { return };
                        if n == 0 { return; }
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let path = req
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().nth(1))
                            .unwrap_or("/");

                        let (status, content_type, body) = match path {
                            "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                            "/readyz" => match check_readiness(&req_ctx).await {
                                Ok(()) => ("200 OK", "text/plain; charset=utf-8", "ready\n".to_string()),
                                Err(reason) => {
                                    warn!("broker /readyz failed: {reason}");
                                    ("503 Service Unavailable", "text/plain; charset=utf-8", format!("not ready: {reason}\n"))
                                }
                            },
                            "/metrics" => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                req_ctx.render_prometheus(),
                            ),
                            "/debug/slow" => (
                                "200 OK",
                                "text/plain; charset=utf-8",
                                req_ctx.metrics.format_slow_events(),
                            ),
                            _ => ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_string()),
                        };

                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = socket.write_all(resp.as_bytes()).await;
                    });
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        break;
                    }
                }
            }
        }
    });

    Ok(handle)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use common::stats::StatsLevel;

    use super::*;

    #[test]
    fn will_metrics_export_retry_counts_and_deadline_lag() {
        let metrics = BrokerMetrics::default();
        metrics.mqtt_will_work[4].store(8, Ordering::Relaxed);
        metrics.mqtt_will_retries_total.store(3, Ordering::Relaxed);
        metrics
            .mqtt_will_oldest_overdue_ms
            .store(500, Ordering::Relaxed);
        metrics.record_mqtt_will_dispatch_lag(Duration::from_millis(250));
        let prom = metrics.render_prometheus();
        assert!(prom.contains("lake_broker_mqtt_will_work{state=\"cleanup\"} 8\n"));
        assert!(prom.contains("lake_broker_mqtt_will_retries_total 3\n"));
        assert!(prom.contains("lake_broker_mqtt_will_oldest_overdue_ms 500\n"));
        assert!(prom.contains("lake_broker_mqtt_will_dispatch_lag_us_sum 250000\n"));
    }

    #[test]
    fn lock_free_histogram_exports_fetch_and_slow_produce() {
        let metrics = BrokerMetrics::default();
        metrics.record_kafka_request("Fetch", 0, Some(Duration::from_micros(250)));
        metrics.record_kafka_request("Produce", 1, Some(Duration::from_millis(6)));
        let prom = metrics.render_prometheus();
        assert!(prom.contains("lake_broker_kafka_request_duration_us_count{api=\"Fetch\"} 1"));
        assert!(prom.contains("lake_broker_kafka_request_duration_us_count{api=\"Produce\"} 1"));
        assert!(prom.contains("# TYPE lake_broker_kafka_request_duration_us_max gauge"));
        assert!(prom.contains("lake_broker_kafka_request_duration_us_max{api=\"Produce\"} 6000"));
        assert!(
            prom.contains(
                "lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"0\"} 1"
            )
        );
        assert!(
            prom.contains(
                "lake_broker_kafka_api_responses_total{api=\"Produce\",error_code=\"1\"} 1"
            )
        );
        assert!(prom.contains("le=\"1000\""));
        assert!(prom.contains("le=\"5000\""));
        assert!(prom.contains("le=\"20000\""));
        let last_hist_pos = prom
            .rfind("lake_broker_kafka_request_duration_us_count")
            .expect("histogram count series");
        let first_max_pos = prom
            .find("# TYPE lake_broker_kafka_request_duration_us_max gauge")
            .expect("max gauge header");
        assert!(
            last_hist_pos < first_max_pos,
            "histogram series must not interleave with _max gauge:\n{prom}"
        );
        assert!(metrics.slow.slow_total() >= 1);
        assert!(metrics.format_slow_events().contains("phase=Produce"));
    }

    #[test]
    fn none_duration_skips_synthetic_zero_latency_sample() {
        let metrics = BrokerMetrics::default();
        metrics.record_kafka_request("Fetch", 35, None);
        let prom = metrics.render_prometheus();
        assert!(!prom.contains("lake_broker_kafka_request_duration_us_count"));
        assert!(
            prom.contains(
                "lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"35\"} 1"
            )
        );
    }

    #[test]
    fn tickers_only_skips_histograms() {
        let metrics = BrokerMetrics::default();
        metrics.set_level(StatsLevel::TickersOnly);
        metrics.record_kafka_request("Fetch", 0, Some(Duration::from_micros(100)));
        let prom = metrics.render_prometheus();
        assert!(!prom.contains("lake_broker_kafka_request_duration_us_count"));
        assert!(
            prom.contains(
                "lake_broker_kafka_api_responses_total{api=\"Fetch\",error_code=\"0\"} 1"
            )
        );
        assert_eq!(metrics.slow.slow_total(), 0);
    }

    #[test]
    fn disable_all_skips_tickers_and_histograms() {
        let metrics = BrokerMetrics::default();
        metrics.set_level(StatsLevel::DisableAll);
        metrics.add_ticker(&metrics.produce_requests_total, 1);
        metrics.record_kafka_request("Fetch", 3, Some(Duration::from_millis(2)));
        let prom = metrics.render_prometheus();
        assert!(!prom.contains("api=\"Fetch\""));
        assert_eq!(
            metrics.kafka_request_errors_total.load(Ordering::Relaxed),
            0
        );
        assert_eq!(metrics.produce_requests_total.load(Ordering::Relaxed), 0);
    }
}
