//! Resource & utilization metrics for `ExtentNode`.
//!
//! All hot-path counters live in [`ExtentNodeMetrics`] as lock-free `AtomicU64`
//! values (`Ordering::Relaxed`). Expensive resource gauges (arena breakdown,
//! stream/extent inventory, downstream queue usage, S3 read cache, host/process
//! memory & CPU via `sysinfo`) are collected lazily only when scraped via the
//! built-in Prometheus `GET /metrics` HTTP endpoint or exported via OpenTelemetry
//! OTLP/HTTP (e.g. GreptimeDB at `/v1/otlp/v1/metrics`).

mod append_hist;
mod otlp;
mod prometheus;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sysinfo::{
    CpuRefreshKind, MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, RefreshKind,
    System,
};

pub use self::append_hist::{EnLatencyPhase, EnLatencyStats};
pub use self::otlp::{OtlpMetricsHandle, init_otlp_metrics};
pub use self::prometheus::{
    format_prometheus, spawn_prometheus_server, spawn_prometheus_server_on_listener,
    spawn_prometheus_server_with_readiness,
};
use crate::store::ExtentNodeStore;

/// Labels identifying an ExtentNode instance across Prometheus and OTLP exports.
#[derive(Debug, Clone)]
pub struct NodeMetricLabels {
    pub node_id: String,
    pub availability_zone: String,
    pub placement_group: String,
}

/// Lock-free monotonic counters & gauges updated inline on ExtentNode hot paths.
#[derive(Default)]
pub struct ExtentNodeMetrics {
    pub primary_appends_total: AtomicU64,
    pub primary_append_bytes_total: AtomicU64,
    pub idempotent_duplicates_total: AtomicU64,
    pub secondary_appends_total: AtomicU64,
    pub secondary_append_bytes_total: AtomicU64,
    pub reads_memory_total: AtomicU64,
    pub reads_s3_total: AtomicU64,
    pub read_bytes_total: AtomicU64,
    pub ack_timeouts_total: AtomicU64,
    pub secondary_heals_triggered_total: AtomicU64,
    pub secondary_heals_ok_total: AtomicU64,
    pub s3_flushes_ok_total: AtomicU64,
    pub s3_flushes_err_total: AtomicU64,
    pub s3_flushed_bytes_total: AtomicU64,
    pub s3_flushes_in_flight: AtomicU64,
    pub active_tcp_connections: Arc<AtomicU64>,
    pub latency: Arc<EnLatencyStats>,
}

impl ExtentNodeMetrics {
    #[inline]
    pub fn record_primary_append(&self, count: u64, bytes: u64) {
        if self.latency.tickers_enabled() {
            self.primary_appends_total
                .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            self.primary_append_bytes_total
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_secondary_append(&self, count: u64, bytes: u64) {
        if self.latency.tickers_enabled() {
            self.secondary_appends_total
                .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
            self.secondary_append_bytes_total
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_idempotent_duplicate(&self) {
        if self.latency.tickers_enabled() {
            self.idempotent_duplicates_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_memory_read(&self, bytes: u64) {
        if self.latency.tickers_enabled() {
            self.reads_memory_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.read_bytes_total
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_s3_read(&self, bytes: u64) {
        if self.latency.tickers_enabled() {
            self.reads_s3_total
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.read_bytes_total
                .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        }
    }
}

/// Complete point-in-time resource & utilization snapshot of an ExtentNode.
#[derive(Debug, Clone, Copy, Default)]
pub struct ResourceMetricsSnapshot {
    // ── Host & Process Memory ──
    pub host_memory_total_bytes: u64,
    pub host_memory_available_bytes: u64,
    pub process_rss_bytes: u64,

    // ── ExtentNode Arena & Buffer Memory ──
    pub memory_budget_bytes: u64,
    pub arena_reserved_bytes: u64,
    pub arena_demand_denials: u64,
    pub arena_standby_denials: u64,

    pub memory_budget_remaining_bytes: u64,
    pub arena_active_bytes: u64,
    pub arena_pool_bytes: u64,
    pub arena_written_bytes: u64,
    pub downstream_active_shards: u64,
    pub downstream_queued_bytes: u64,
    pub downstream_budget_bytes: u64,
    pub downstream_denials_total: u64,
    pub downstream_throttled_shards: u64,
    pub downstream_max_shard_frames: u64,
    pub downstream_max_shard_bytes: u64,
    pub downstream_dropped_frames_total: u64,
    pub s3_read_cache_headers: u64,
    pub s3_read_cache_chunks: u64,
    pub s3_read_cache_bytes: u64,

    // ── Stream & Extent Inventory ──
    pub streams_primary: u64,
    pub streams_secondary: u64,
    pub streams_backpressured: u64,
    pub streams_quarantined: u64,
    pub extents_mutable: u64,
    pub extents_immutable: u64,
    pub extents_flushed: u64,
    pub extents_unflushed_sealed: u64,
    pub extents_pool: u64,

    // ── Throughput & Health Counters ──
    pub primary_appends_total: u64,
    pub primary_append_bytes_total: u64,
    pub idempotent_duplicates_total: u64,
    pub secondary_appends_total: u64,
    pub secondary_append_bytes_total: u64,
    pub reads_memory_total: u64,
    pub reads_s3_total: u64,
    pub read_bytes_total: u64,
    pub ack_timeouts_total: u64,
    pub secondary_heals_triggered_total: u64,
    pub secondary_heals_ok_total: u64,

    // ── S3 Flusher ──
    pub s3_flush_in_flight: u64,
    pub s3_flush_queued: u64,
    pub s3_flushes_ok_total: u64,
    pub s3_flushes_err_total: u64,
    pub s3_flushed_bytes_total: u64,

    // ── Local Journal (`StorageClass::JournalS3`) ──
    pub journal_writes_total: u64,
    pub journal_bytes_written_total: u64,
    pub journal_batches_total: u64,
    pub journal_inflight_io: u64,
    pub journal_used_bytes: u64,
    pub journal_capacity_bytes: u64,
    pub journal_sync_duration_us_max: u64,
    pub journal_reclaim_triggers_total: u64,

    // ── CPU & Connections ──
    pub cpu_cores: u64,
    pub host_cpu_usage_ratio: f64,
    pub process_cpu_usage_ratio: f64,
    pub active_tcp_connections: u64,
}

/// Reusable `sysinfo::System` sampler for host/process memory and CPU utilization.
pub struct ResourceSampler {
    sys: Mutex<System>,
    pid: Pid,
}

/// Point-in-time OS resource sample.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemSample {
    pub host_memory_total_bytes: u64,
    pub host_memory_available_bytes: u64,
    pub process_rss_bytes: u64,
    pub cpu_cores: u64,
    pub host_cpu_usage_ratio: f64,
    pub process_cpu_usage_ratio: f64,
}

impl ResourceSampler {
    pub fn new() -> Self {
        let pid = sysinfo::get_current_pid().unwrap_or(Pid::from_u32(std::process::id()));
        let mut sys = System::new_with_specifics(
            RefreshKind::nothing()
                .with_memory(MemoryRefreshKind::everything())
                .with_cpu(CpuRefreshKind::everything()),
        );
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_memory().with_cpu(),
        );
        Self {
            sys: Mutex::new(sys),
            pid,
        }
    }

    /// Sample host/process memory and CPU utilization.
    pub fn sample(&self) -> SystemSample {
        let mut sys = self.sys.lock();
        sys.refresh_memory();
        sys.refresh_cpu_usage();
        sys.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[self.pid]),
            true,
            ProcessRefreshKind::nothing().with_memory().with_cpu(),
        );

        let cpu_cores = sys.cpus().len().max(1) as u64;
        let host_cpu_usage_ratio = (sys.global_cpu_usage() as f64 / 100.0).clamp(0.0, 1.0);
        let (process_rss_bytes, process_cpu_usage_ratio) = sys
            .process(self.pid)
            .map(|p| {
                // `sysinfo::Process::cpu_usage()` is 0..=100*num_cores; normalize to 0.0..=1.0 of host.
                let ratio = (p.cpu_usage() as f64 / (100.0 * cpu_cores as f64)).clamp(0.0, 1.0);
                (p.memory(), ratio)
            })
            .unwrap_or((0, 0.0));

        SystemSample {
            host_memory_total_bytes: sys.total_memory(),
            host_memory_available_bytes: sys.available_memory(),
            process_rss_bytes,
            cpu_cores,
            host_cpu_usage_ratio,
            process_cpu_usage_ratio,
        }
    }
}

impl Default for ResourceSampler {
    fn default() -> Self {
        Self::new()
    }
}

/// Short-TTL snapshot cache so multiple OTel observable callbacks within the
/// same collection tick share a single `collect_resource_metrics()` scan.
struct CachedSnapshot {
    store: Arc<ExtentNodeStore>,
    sampler: Arc<ResourceSampler>,
    cached: Mutex<Option<(Instant, ResourceMetricsSnapshot)>>,
}

impl CachedSnapshot {
    fn new(store: Arc<ExtentNodeStore>, sampler: Arc<ResourceSampler>) -> Self {
        Self {
            store,
            sampler,
            cached: Mutex::new(None),
        }
    }

    fn get(&self) -> ResourceMetricsSnapshot {
        let mut guard = self.cached.lock();
        if let Some((at, snap)) = *guard
            && at.elapsed() < Duration::from_millis(250)
        {
            return snap;
        }
        let snap = self.store.collect_resource_metrics(&self.sampler);
        *guard = Some((Instant::now(), snap));
        snap
    }
}
