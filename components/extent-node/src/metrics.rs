//! Resource & utilization metrics for `ExtentNode`.
//!
//! All hot-path counters live in [`ExtentNodeMetrics`] as lock-free `AtomicU64`
//! values (`Ordering::Relaxed`). Expensive resource gauges (arena breakdown,
//! stream/extent inventory, downstream queue usage, S3 read cache, host/process
//! memory & CPU via `sysinfo`) are collected lazily only when scraped via the
//! built-in Prometheus `GET /metrics` HTTP endpoint or exported via OpenTelemetry
//! OTLP/HTTP (e.g. GreptimeDB at `/v1/otlp/v1/metrics`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use log::{info, warn};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use parking_lot::Mutex;
use sysinfo::{
    CpuRefreshKind, MemoryRefreshKind, Pid, ProcessRefreshKind, ProcessesToUpdate, RefreshKind,
    System,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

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
    pub memory_budget_remaining_bytes: u64,
    pub arena_active_bytes: u64,
    pub arena_pool_bytes: u64,
    pub arena_written_bytes: u64,
    pub downstream_active_shards: u64,
    pub downstream_queued_bytes: u64,
    pub downstream_budget_bytes: u64,
    pub downstream_dropped_frames_total: u64,
    pub s3_read_cache_headers: u64,
    pub s3_read_cache_chunks: u64,
    pub s3_read_cache_bytes: u64,

    // ── Stream & Extent Inventory ──
    pub streams_primary: u64,
    pub streams_secondary: u64,
    pub streams_backpressured: u64,
    pub streams_quarantined: u64,
    pub extents_active: u64,
    pub extents_sealed: u64,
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

fn escape_prom_label(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            other => out.push(other),
        }
    }
    out
}

/// Format a [`ResourceMetricsSnapshot`] in Prometheus text exposition format (0.0.4).
pub fn format_prometheus(s: &ResourceMetricsSnapshot, labels: &NodeMetricLabels) -> String {
    let base = format!(
        "node_id=\"{}\",az=\"{}\",pg=\"{}\"",
        escape_prom_label(&labels.node_id),
        escape_prom_label(&labels.availability_zone),
        escape_prom_label(&labels.placement_group),
    );
    let mut out = String::with_capacity(4096);

    macro_rules! gauge_u64 {
        ($name:expr, $help:expr, $val:expr) => {
            let _ = writeln!(out, "# HELP {} {}", $name, $help);
            let _ = writeln!(out, "# TYPE {} gauge", $name);
            let _ = writeln!(out, "{}{{{}}} {}", $name, base, $val);
        };
    }
    macro_rules! gauge_f64 {
        ($name:expr, $help:expr, $val:expr) => {
            let _ = writeln!(out, "# HELP {} {}", $name, $help);
            let _ = writeln!(out, "# TYPE {} gauge", $name);
            let _ = writeln!(out, "{}{{{}}} {:.6}", $name, base, $val);
        };
    }
    macro_rules! counter_u64 {
        ($name:expr, $help:expr, $val:expr) => {
            let _ = writeln!(out, "# HELP {} {}", $name, $help);
            let _ = writeln!(out, "# TYPE {} counter", $name);
            let _ = writeln!(out, "{}{{{}}} {}", $name, base, $val);
        };
    }

    // Memory gauges
    gauge_u64!(
        "en_memory_host_total_bytes",
        "Total physical host RAM in bytes.",
        s.host_memory_total_bytes
    );
    gauge_u64!(
        "en_memory_host_available_bytes",
        "Available host RAM in bytes.",
        s.host_memory_available_bytes
    );
    gauge_u64!(
        "en_memory_process_rss_bytes",
        "ExtentNode process resident set size (RSS) in bytes.",
        s.process_rss_bytes
    );
    gauge_u64!(
        "en_memory_budget_bytes",
        "Configured ExtentNode arena memory budget in bytes (0 = unlimited).",
        s.memory_budget_bytes
    );
    gauge_u64!(
        "en_memory_budget_remaining_bytes",
        "Remaining arena memory budget in bytes (0 when unlimited or exhausted).",
        s.memory_budget_remaining_bytes
    );
    gauge_u64!(
        "en_memory_arena_active_bytes",
        "Allocated arena capacity for active/sealed/flushed extents in bytes.",
        s.arena_active_bytes
    );
    gauge_u64!(
        "en_memory_arena_pool_bytes",
        "Allocated arena capacity held in standby extent pools in bytes.",
        s.arena_pool_bytes
    );
    gauge_u64!(
        "en_memory_arena_written_bytes",
        "Actual payload+header bytes written into in-memory extents.",
        s.arena_written_bytes
    );
    gauge_u64!(
        "en_memory_downstream_queued_bytes",
        "Payload bytes currently queued in DownstreamPool replication channels.",
        s.downstream_queued_bytes
    );
    gauge_u64!(
        "en_memory_downstream_budget_bytes",
        "Total DownstreamPool byte budget across active peer shards.",
        s.downstream_budget_bytes
    );
    gauge_u64!(
        "en_downstream_active_shards",
        "Number of active sharded TCP writer tasks in DownstreamPool.",
        s.downstream_active_shards
    );
    gauge_u64!(
        "en_memory_s3_read_cache_bytes",
        "Approximate payload bytes cached in S3ReadCache.",
        s.s3_read_cache_bytes
    );
    gauge_u64!(
        "en_s3_read_cache_headers",
        "Number of extent headers cached in S3ReadCache.",
        s.s3_read_cache_headers
    );
    gauge_u64!(
        "en_s3_read_cache_chunks",
        "Number of decompressed chunks cached in S3ReadCache.",
        s.s3_read_cache_chunks
    );

    // Stream & extent inventory
    let _ = writeln!(
        out,
        "# HELP en_streams_total Current number of streams hosted by role."
    );
    let _ = writeln!(out, "# TYPE en_streams_total gauge");
    let _ = writeln!(
        out,
        "en_streams_total{{{base},role=\"primary\"}} {}",
        s.streams_primary
    );
    let _ = writeln!(
        out,
        "en_streams_total{{{base},role=\"secondary\"}} {}",
        s.streams_secondary
    );
    gauge_u64!(
        "en_streams_backpressured",
        "Streams currently experiencing S3 or memory-budget backpressure.",
        s.streams_backpressured
    );
    gauge_u64!(
        "en_streams_quarantined",
        "Streams currently quarantined on Secondary due to replication gap or CRC32 mismatch.",
        s.streams_quarantined
    );

    let _ = writeln!(
        out,
        "# HELP en_extents_total Current number of in-memory extents by state."
    );
    let _ = writeln!(out, "# TYPE en_extents_total gauge");
    let _ = writeln!(
        out,
        "en_extents_total{{{base},state=\"active\"}} {}",
        s.extents_active
    );
    let _ = writeln!(
        out,
        "en_extents_total{{{base},state=\"sealed\"}} {}",
        s.extents_sealed
    );
    let _ = writeln!(
        out,
        "en_extents_total{{{base},state=\"flushed\"}} {}",
        s.extents_flushed
    );
    let _ = writeln!(
        out,
        "en_extents_total{{{base},state=\"pool\"}} {}",
        s.extents_pool
    );
    gauge_u64!(
        "en_extents_unflushed_sealed",
        "Sealed S3 extents not yet flushed to object storage.",
        s.extents_unflushed_sealed
    );

    // Throughput & health counters
    let _ = writeln!(
        out,
        "# HELP en_appends_total Monotonic count of appended/replicated records."
    );
    let _ = writeln!(out, "# TYPE en_appends_total counter");
    let _ = writeln!(
        out,
        "en_appends_total{{{base},role=\"primary\"}} {}",
        s.primary_appends_total
    );
    let _ = writeln!(
        out,
        "en_appends_total{{{base},role=\"secondary\"}} {}",
        s.secondary_appends_total
    );

    let _ = writeln!(
        out,
        "# HELP en_append_bytes_total Monotonic payload bytes appended/replicated."
    );
    let _ = writeln!(out, "# TYPE en_append_bytes_total counter");
    let _ = writeln!(
        out,
        "en_append_bytes_total{{{base},role=\"primary\"}} {}",
        s.primary_append_bytes_total
    );
    let _ = writeln!(
        out,
        "en_append_bytes_total{{{base},role=\"secondary\"}} {}",
        s.secondary_append_bytes_total
    );

    let _ = writeln!(
        out,
        "# HELP en_reads_total Monotonic count of completed read requests."
    );
    let _ = writeln!(out, "# TYPE en_reads_total counter");
    let _ = writeln!(
        out,
        "en_reads_total{{{base},source=\"memory\"}} {}",
        s.reads_memory_total
    );
    let _ = writeln!(
        out,
        "en_reads_total{{{base},source=\"s3\"}} {}",
        s.reads_s3_total
    );
    counter_u64!(
        "en_read_bytes_total",
        "Monotonic payload bytes served by read requests.",
        s.read_bytes_total
    );
    counter_u64!(
        "en_idempotent_duplicates_total",
        "Monotonic count of deduplicated idempotent producer retry appends.",
        s.idempotent_duplicates_total
    );
    counter_u64!(
        "en_downstream_dropped_frames_total",
        "Replication frames dropped because DownstreamPool channel frame or byte budget was full.",
        s.downstream_dropped_frames_total
    );
    counter_u64!(
        "en_ack_timeouts_total",
        "Pending client ACKs expired due to replication timeout.",
        s.ack_timeouts_total
    );
    counter_u64!(
        "en_secondary_heals_triggered_total",
        "Proactive HealReplica requests dispatched by Primary for stalled/quarantined minority Secondaries.",
        s.secondary_heals_triggered_total
    );
    counter_u64!(
        "en_secondary_heals_ok_total",
        "Proactive HealReplica requests that healed a stream epoch.",
        s.secondary_heals_ok_total
    );

    // S3 flusher
    gauge_u64!(
        "en_s3_flush_in_flight",
        "Number of S3 extent flushes currently executing.",
        s.s3_flush_in_flight
    );
    gauge_u64!(
        "en_s3_flush_queued",
        "Number of S3 extent flush requests waiting in the flusher queue.",
        s.s3_flush_queued
    );
    let _ = writeln!(
        out,
        "# HELP en_s3_flushes_total Monotonic count of S3 flush attempts."
    );
    let _ = writeln!(out, "# TYPE en_s3_flushes_total counter");
    let _ = writeln!(
        out,
        "en_s3_flushes_total{{{base},status=\"ok\"}} {}",
        s.s3_flushes_ok_total
    );
    let _ = writeln!(
        out,
        "en_s3_flushes_total{{{base},status=\"error\"}} {}",
        s.s3_flushes_err_total
    );
    counter_u64!(
        "en_s3_flushed_bytes_total",
        "Monotonic encoded bytes uploaded to S3.",
        s.s3_flushed_bytes_total
    );

    // CPU & TCP connections
    gauge_u64!(
        "en_cpu_cores",
        "Number of logical CPU cores on host.",
        s.cpu_cores
    );
    gauge_f64!(
        "en_cpu_host_usage_ratio",
        "Host-wide CPU utilization ratio (0.0 to 1.0).",
        s.host_cpu_usage_ratio
    );
    gauge_f64!(
        "en_cpu_process_usage_ratio",
        "ExtentNode process CPU utilization ratio normalized by host cores (0.0 to 1.0).",
        s.process_cpu_usage_ratio
    );
    gauge_u64!(
        "en_tcp_connections_active",
        "Number of currently open client/peer TCP connections to this ExtentNode.",
        s.active_tcp_connections
    );

    out
}

/// Query StreamManager's HTTP `/cluster/drain-safe` endpoint (`CARBON-009`)
/// across configured `sm_health_addrs` (e.g. `["stream-manager:9810"]`).
/// Returns `Ok(())` when any reachable SM reports HTTP 200 (`safe=true`), or
/// `Err(reason)` if the cluster has at-risk single-copy S3 extents or SM is unreachable.
async fn check_cluster_drain_safe(sm_health_addrs: &[String]) -> Result<(), String> {
    let mut last_err = String::from("no StreamManager health endpoint reachable");
    for raw_addr in sm_health_addrs {
        let host_port = raw_addr
            .strip_prefix("http://")
            .unwrap_or(raw_addr)
            .trim_end_matches('/');
        if host_port.is_empty() {
            continue;
        }
        let req = format!(
            "GET /cluster/drain-safe HTTP/1.1\r\nHost: {host_port}\r\nConnection: close\r\n\r\n"
        );
        let res = tokio::time::timeout(Duration::from_secs(2), async {
            let mut conn = tokio::net::TcpStream::connect(host_port)
                .await
                .map_err(|e| format!("connect {host_port}: {e}"))?;
            conn.write_all(req.as_bytes())
                .await
                .map_err(|e| format!("write {host_port}: {e}"))?;
            let mut buf = Vec::with_capacity(256);
            conn.read_to_end(&mut buf)
                .await
                .map_err(|e| format!("read {host_port}: {e}"))?;
            let text = String::from_utf8_lossy(&buf);
            let status_line = text.lines().next().unwrap_or("");
            let body = text.split_once("\r\n\r\n").map_or("", |(_, b)| b.trim());
            if status_line.contains(" 200 ") {
                Ok(())
            } else {
                Err(if body.is_empty() {
                    format!("{host_port}: {status_line}")
                } else {
                    body.to_string()
                })
            }
        })
        .await;
        match res {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(e)) => last_err = e,
            Err(_) => last_err = format!("timeout querying {host_port}/cluster/drain-safe"),
        }
    }
    Err(last_err)
}

/// Spawn a lightweight Prometheus HTTP/1.1 `/metrics`, `/healthz`, and `/readyz`
/// server on `bind_addr`.
///
/// Returns the bound local address (useful when `port = 0` in tests) and a task
/// handle that stops cleanly when `shutdown_rx` fires.
pub async fn spawn_prometheus_server(
    bind_addr: &str,
    store: Arc<ExtentNodeStore>,
    sampler: Arc<ResourceSampler>,
    labels: NodeMetricLabels,
    shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    spawn_prometheus_server_with_readiness(
        bind_addr,
        store,
        sampler,
        labels,
        Vec::new(),
        shutdown_rx,
    )
    .await
}

/// Like [`spawn_prometheus_server`], but gates `GET /readyz` on StreamManager's
/// `/cluster/drain-safe` check when `sm_health_addrs` is non-empty (`CARBON-009`).
pub async fn spawn_prometheus_server_with_readiness(
    bind_addr: &str,
    store: Arc<ExtentNodeStore>,
    sampler: Arc<ResourceSampler>,
    labels: NodeMetricLabels,
    sm_health_addrs: Vec<String>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    info!("ExtentNode Prometheus metrics server listening on http://{local_addr}/metrics");
    let sm_health_addrs = Arc::new(sm_health_addrs);

    let handle = tokio::spawn(async move {
        loop {
            let accept_res = tokio::select! {
                res = listener.accept() => Some(res),
                _ = shutdown_rx.recv() => None,
            };
            let Some(Ok((mut stream, _))) = accept_res else {
                if accept_res.is_none() {
                    info!("ExtentNode Prometheus metrics server stopped");
                    break;
                }
                continue;
            };

            let store = Arc::clone(&store);
            let sampler = Arc::clone(&sampler);
            let labels = labels.clone();
            let sm_health_addrs = Arc::clone(&sm_health_addrs);
            tokio::spawn(async move {
                let mut req_buf = [0u8; 1024];
                let n =
                    match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut req_buf))
                        .await
                    {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => return,
                    };
                let req_line = std::str::from_utf8(&req_buf[..n])
                    .unwrap_or("")
                    .lines()
                    .next()
                    .unwrap_or("");
                let path = req_line.split_whitespace().nth(1).unwrap_or("");

                let (status, content_type, body) = match path {
                    "/metrics" => {
                        let snap = store.collect_resource_metrics(&sampler);
                        (
                            "200 OK",
                            "text/plain; version=0.0.4; charset=utf-8",
                            format_prometheus(&snap, &labels),
                        )
                    }
                    "/healthz" => ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string()),
                    "/readyz" => {
                        if sm_health_addrs.is_empty() {
                            ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string())
                        } else {
                            match check_cluster_drain_safe(&sm_health_addrs).await {
                                Ok(()) => {
                                    ("200 OK", "text/plain; charset=utf-8", "ok\n".to_string())
                                }
                                Err(reason) => (
                                    "503 Service Unavailable",
                                    "text/plain; charset=utf-8",
                                    format!("not ready: {reason}\n"),
                                ),
                            }
                        }
                    }
                    _ => (
                        "404 Not Found",
                        "text/plain; charset=utf-8",
                        "not found\n".to_string(),
                    ),
                };

                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    Ok((local_addr, handle))
}

/// Resolve OTLP metrics HTTP endpoint from explicit config or standard env vars.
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

/// Handle to the active OpenTelemetry OTLP/HTTP metrics provider.
/// Call [`OtlpMetricsHandle::shutdown`] on ExtentNode stop to flush final metrics.
pub struct OtlpMetricsHandle {
    provider: SdkMeterProvider,
    // Keep observable instrument handles alive for the lifetime of the provider.
    _instruments: Vec<Box<dyn std::any::Any + Send + Sync>>,
}

impl OtlpMetricsHandle {
    pub fn shutdown(self) {
        if let Err(e) = self.provider.shutdown() {
            warn!("OTLP metrics provider shutdown error: {e}");
        }
    }
}

/// Initialize periodic OTLP/HTTP metrics push (compatible with GreptimeDB `/v1/otlp/v1/metrics`
/// and standard OpenTelemetry Collectors). Returns `None` if no endpoint is configured.
pub fn init_otlp_metrics(
    configured_endpoint: &str,
    export_interval_secs: u64,
    store: Arc<ExtentNodeStore>,
    sampler: Arc<ResourceSampler>,
    labels: &NodeMetricLabels,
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
            warn!("failed to build OTLP metrics exporter for {endpoint}: {e}");
            return None;
        }
    };

    let interval = Duration::from_secs(export_interval_secs.max(1));
    let reader = PeriodicReader::builder(exporter)
        .with_interval(interval)
        .build();

    let resource = Resource::builder()
        .with_service_name("extent-node")
        .with_attributes([
            KeyValue::new("service.instance.id", labels.node_id.clone()),
            KeyValue::new("node_id", labels.node_id.clone()),
            KeyValue::new("cloud.availability_zone", labels.availability_zone.clone()),
            KeyValue::new("az", labels.availability_zone.clone()),
            KeyValue::new("pg", labels.placement_group.clone()),
        ])
        .build();

    let provider = SdkMeterProvider::builder()
        .with_resource(resource)
        .with_reader(reader)
        .build();

    let meter = provider.meter("lake-stream.extent-node");
    let cache = Arc::new(CachedSnapshot::new(store, sampler));
    let base_attrs: Arc<[KeyValue]> = Arc::from([
        KeyValue::new("node_id", labels.node_id.clone()),
        KeyValue::new("az", labels.availability_zone.clone()),
        KeyValue::new("pg", labels.placement_group.clone()),
    ]);
    let with_extra = |k: &'static str, v: &'static str| -> Vec<KeyValue> {
        let mut attrs = base_attrs.to_vec();
        attrs.push(KeyValue::new(k, v));
        attrs
    };
    let mut instruments: Vec<Box<dyn std::any::Any + Send + Sync>> = Vec::new();

    macro_rules! obs_u64_gauge {
        ($name:expr, $desc:expr, $unit:expr, |$s:ident| $expr:expr) => {{
            let c = Arc::clone(&cache);
            let attrs = Arc::clone(&base_attrs);
            let mut b = meter.u64_observable_gauge($name).with_description($desc);
            if !$unit.is_empty() && $unit != "1" {
                b = b.with_unit($unit);
            }
            let inst = b
                .with_callback(move |obs| {
                    let $s = c.get();
                    obs.observe($expr, &attrs);
                })
                .build();
            instruments.push(Box::new(inst));
        }};
    }
    macro_rules! obs_f64_gauge {
        ($name:expr, $desc:expr, |$s:ident| $expr:expr) => {{
            let c = Arc::clone(&cache);
            let attrs = Arc::clone(&base_attrs);
            let inst = meter
                .f64_observable_gauge($name)
                .with_description($desc)
                .with_callback(move |obs| {
                    let $s = c.get();
                    obs.observe($expr, &attrs);
                })
                .build();
            instruments.push(Box::new(inst));
        }};
    }
    macro_rules! obs_u64_counter {
        ($name:expr, $desc:expr, $unit:expr, |$s:ident| $expr:expr) => {{
            let c = Arc::clone(&cache);
            let attrs = Arc::clone(&base_attrs);
            let mut b = meter.u64_observable_counter($name).with_description($desc);
            if !$unit.is_empty() && $unit != "1" {
                b = b.with_unit($unit);
            }
            let inst = b
                .with_callback(move |obs| {
                    let $s = c.get();
                    obs.observe($expr, &attrs);
                })
                .build();
            instruments.push(Box::new(inst));
        }};
    }

    // Memory gauges
    obs_u64_gauge!(
        "en_memory_host_total_bytes",
        "Total physical host RAM",
        "By",
        |s| s.host_memory_total_bytes
    );
    obs_u64_gauge!(
        "en_memory_host_available_bytes",
        "Available host RAM",
        "By",
        |s| s.host_memory_available_bytes
    );
    obs_u64_gauge!(
        "en_memory_process_rss_bytes",
        "ExtentNode process RSS",
        "By",
        |s| s.process_rss_bytes
    );
    obs_u64_gauge!(
        "en_memory_budget_bytes",
        "Configured arena memory budget",
        "By",
        |s| s.memory_budget_bytes
    );
    obs_u64_gauge!(
        "en_memory_budget_remaining_bytes",
        "Remaining arena memory budget",
        "By",
        |s| s.memory_budget_remaining_bytes
    );
    obs_u64_gauge!(
        "en_memory_arena_active_bytes",
        "Active/cached extent arena capacity",
        "By",
        |s| s.arena_active_bytes
    );
    obs_u64_gauge!(
        "en_memory_arena_pool_bytes",
        "Standby extent pool arena capacity",
        "By",
        |s| s.arena_pool_bytes
    );
    obs_u64_gauge!(
        "en_memory_arena_written_bytes",
        "Written bytes in in-memory extents",
        "By",
        |s| s.arena_written_bytes
    );
    obs_u64_gauge!(
        "en_memory_downstream_queued_bytes",
        "Queued DownstreamPool replication bytes",
        "By",
        |s| s.downstream_queued_bytes
    );
    obs_u64_gauge!(
        "en_memory_downstream_budget_bytes",
        "Total DownstreamPool byte budget",
        "By",
        |s| s.downstream_budget_bytes
    );
    obs_u64_gauge!(
        "en_downstream_active_shards",
        "Active DownstreamPool writer shards",
        "1",
        |s| s.downstream_active_shards
    );
    obs_u64_gauge!(
        "en_memory_s3_read_cache_bytes",
        "Cached S3 cold-read payload bytes",
        "By",
        |s| s.s3_read_cache_bytes
    );
    obs_u64_gauge!(
        "en_s3_read_cache_headers",
        "Cached S3 extent headers",
        "1",
        |s| s.s3_read_cache_headers
    );
    obs_u64_gauge!(
        "en_s3_read_cache_chunks",
        "Cached S3 decompressed chunks",
        "1",
        |s| s.s3_read_cache_chunks
    );

    // Streams & extents (with role / state attributes)
    {
        let c = Arc::clone(&cache);
        let a_pri = with_extra("role", "primary");
        let a_sec = with_extra("role", "secondary");
        let inst = meter
            .u64_observable_gauge("en_streams_total")
            .with_description("Streams hosted by role")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.streams_primary, &a_pri);
                obs.observe(s.streams_secondary, &a_sec);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    obs_u64_gauge!(
        "en_streams_backpressured",
        "Backpressured streams",
        "1",
        |s| s.streams_backpressured
    );
    obs_u64_gauge!(
        "en_streams_quarantined",
        "Quarantined secondary streams",
        "1",
        |s| s.streams_quarantined
    );
    {
        let c = Arc::clone(&cache);
        let a_act = with_extra("state", "active");
        let a_sea = with_extra("state", "sealed");
        let a_flu = with_extra("state", "flushed");
        let a_poo = with_extra("state", "pool");
        let inst = meter
            .u64_observable_gauge("en_extents_total")
            .with_description("In-memory extents by state")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.extents_active, &a_act);
                obs.observe(s.extents_sealed, &a_sea);
                obs.observe(s.extents_flushed, &a_flu);
                obs.observe(s.extents_pool, &a_poo);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    obs_u64_gauge!(
        "en_extents_unflushed_sealed",
        "Sealed S3 extents pending flush",
        "1",
        |s| s.extents_unflushed_sealed
    );

    // Throughput & health counters
    {
        let c = Arc::clone(&cache);
        let a_pri = with_extra("role", "primary");
        let a_sec = with_extra("role", "secondary");
        let inst = meter
            .u64_observable_counter("en_appends_total")
            .with_description("Monotonic appended/replicated records")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.primary_appends_total, &a_pri);
                obs.observe(s.secondary_appends_total, &a_sec);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    {
        let c = Arc::clone(&cache);
        let a_pri = with_extra("role", "primary");
        let a_sec = with_extra("role", "secondary");
        let inst = meter
            .u64_observable_counter("en_append_bytes_total")
            .with_description("Monotonic appended/replicated payload bytes")
            .with_unit("By")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.primary_append_bytes_total, &a_pri);
                obs.observe(s.secondary_append_bytes_total, &a_sec);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    {
        let c = Arc::clone(&cache);
        let a_mem = with_extra("source", "memory");
        let a_s3 = with_extra("source", "s3");
        let inst = meter
            .u64_observable_counter("en_reads_total")
            .with_description("Monotonic completed read requests")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.reads_memory_total, &a_mem);
                obs.observe(s.reads_s3_total, &a_s3);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    obs_u64_counter!(
        "en_read_bytes_total",
        "Monotonic payload bytes served by reads",
        "By",
        |s| s.read_bytes_total
    );
    obs_u64_counter!(
        "en_idempotent_duplicates_total",
        "Monotonic deduplicated idempotent producer retry appends",
        "1",
        |s| s.idempotent_duplicates_total
    );
    obs_u64_counter!(
        "en_downstream_dropped_frames_total",
        "Dropped downstream replication frames",
        "1",
        |s| s.downstream_dropped_frames_total
    );
    obs_u64_counter!(
        "en_ack_timeouts_total",
        "Expired PendingAck replication timeouts",
        "1",
        |s| s.ack_timeouts_total
    );
    obs_u64_counter!(
        "en_secondary_heals_triggered_total",
        "Proactive HealReplica requests dispatched by Primary",
        "1",
        |s| s.secondary_heals_triggered_total
    );
    obs_u64_counter!(
        "en_secondary_heals_ok_total",
        "Proactive HealReplica requests that healed a stream epoch",
        "1",
        |s| s.secondary_heals_ok_total
    );

    // S3 flusher
    obs_u64_gauge!(
        "en_s3_flush_in_flight",
        "In-flight S3 extent flushes",
        "1",
        |s| s.s3_flush_in_flight
    );
    obs_u64_gauge!("en_s3_flush_queued", "Queued S3 extent flushes", "1", |s| s
        .s3_flush_queued);
    {
        let c = Arc::clone(&cache);
        let a_ok = with_extra("status", "ok");
        let a_err = with_extra("status", "error");
        let inst = meter
            .u64_observable_counter("en_s3_flushes_total")
            .with_description("Monotonic S3 flush outcomes")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.s3_flushes_ok_total, &a_ok);
                obs.observe(s.s3_flushes_err_total, &a_err);
            })
            .build();
        instruments.push(Box::new(inst));
    }
    obs_u64_counter!(
        "en_s3_flushed_bytes_total",
        "Monotonic encoded bytes uploaded to S3",
        "By",
        |s| s.s3_flushed_bytes_total
    );

    // CPU & TCP connections
    obs_u64_gauge!("en_cpu_cores", "Host logical CPU cores", "1", |s| s
        .cpu_cores);
    obs_f64_gauge!(
        "en_cpu_host_usage_ratio",
        "Host CPU utilization ratio",
        |s| s.host_cpu_usage_ratio
    );
    obs_f64_gauge!(
        "en_cpu_process_usage_ratio",
        "Process CPU utilization ratio",
        |s| s.process_cpu_usage_ratio
    );
    obs_u64_gauge!(
        "en_tcp_connections_active",
        "Active open TCP connections",
        "1",
        |s| s.active_tcp_connections
    );

    info!(
        "ExtentNode OTLP metrics exporter enabled (endpoint={endpoint}, interval={}s)",
        interval.as_secs()
    );

    Some(OtlpMetricsHandle {
        provider,
        _instruments: instruments,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use common::types::{
        Epoch, ExtentId, ExtentPolicy, Offset, StorageClass, StreamConfig, StreamId,
    };
    use rpc::frame::{Frame, VariableHeader};
    use server::handler::RequestHandler;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn collect_and_serve_prometheus_metrics_endpoint() {
        let mut store = ExtentNodeStore::new();
        store.set_max_memory_bytes(64 * 1024 * 1024);
        let store = Arc::new(store);

        // Register a primary stream with 4 KiB extent and append 2 records.
        let reg = Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 1,
                extent_id: ExtentId(1),
                role: 0,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: StreamId(10),
                    replication_factor: 1,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type: common::types::TimestampType::LogAppendTime,
                    policy: ExtentPolicy {
                        cache: 2,
                        min_capacity: 4096,
                        max_capacity: 8192,
                        scale_factor: 2,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: Vec::new(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        );
        store.handle_frame(reg, None).await;
        for req_id in 2..=3u32 {
            store
                .handle_frame(
                    Frame::new(
                        VariableHeader::Append {
                            request_id: req_id,
                            stream_id: StreamId(10),
                            epoch: Epoch(0),
                            offset_span: 1,
                            timestamp_ms: 0,
                            sequence: common::types::EntrySequence::NONE,
                        },
                        Some(Bytes::from_static(b"hello-metrics")),
                    ),
                    None,
                )
                .await;
        }

        let sampler = Arc::new(ResourceSampler::new());
        let labels = NodeMetricLabels {
            node_id: "en-test-1".to_string(),
            availability_zone: "az-1".to_string(),
            placement_group: "pg-1".to_string(),
        };

        let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
        let (addr, handle) = spawn_prometheus_server(
            "127.0.0.1:0",
            Arc::clone(&store),
            Arc::clone(&sampler),
            labels,
            shutdown_rx,
        )
        .await
        .expect("bind metrics server");

        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut resp = String::new();
        conn.read_to_string(&mut resp).await.unwrap();

        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp.contains(
            "en_memory_budget_bytes{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\"} 67108864"
        ));
        assert!(resp.contains(
            "en_memory_arena_active_bytes{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\"} 4096"
        ));
        assert!(resp.contains(
            "en_streams_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 1"
        ));
        assert!(resp.contains(
            "en_extents_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",state=\"active\"} 1"
        ));
        assert!(resp.contains(
            "en_appends_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 2"
        ));
        assert!(resp.contains("en_append_bytes_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 26"));
        assert!(resp.contains("en_memory_host_total_bytes{"));
        assert!(resp.contains("en_memory_process_rss_bytes{"));

        let _ = shutdown_tx.send(());
        handle.await.unwrap();
    }
}
