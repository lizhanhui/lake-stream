use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use log::info;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::broadcast;

use super::{NodeMetricLabels, ResourceMetricsSnapshot, ResourceSampler};
use crate::store::ExtentNodeStore;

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
#[optimize(size)]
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
        "en_memory_arena_reserved_bytes",
        "Capacity charged to the atomic arena budget including pins and pending allocations.",
        s.arena_reserved_bytes
    );
    counter_u64!(
        "en_memory_arena_demand_denials_total",
        "Monotonic count of demand reservation attempts denied by the arena budget.",
        s.arena_demand_denials
    );
    counter_u64!(
        "en_memory_arena_standby_denials_total",
        "Monotonic count of speculative reservation attempts suppressed for headroom.",
        s.arena_standby_denials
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
        "en_extents_total{{{base},state=\"mutable\"}} {}",
        s.extents_mutable
    );
    let _ = writeln!(
        out,
        "en_extents_total{{{base},state=\"immutable\"}} {}",
        s.extents_immutable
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
        "en_downstream_denials_total",
        "Forward reservations denied before publication (not dropped frames).",
        s.downstream_denials_total
    );
    gauge_u64!(
        "en_downstream_throttled_shards",
        "Shards currently withholding new append admissions.",
        s.downstream_throttled_shards
    );
    gauge_u64!(
        "en_downstream_max_shard_frames",
        "Largest simultaneous frame occupancy of a downstream shard.",
        s.downstream_max_shard_frames
    );
    gauge_u64!(
        "en_downstream_max_shard_bytes",
        "Largest charged bytes on one downstream shard, including writev.",
        s.downstream_max_shard_bytes
    );
    counter_u64!(
        "en_downstream_dropped_frames_total",
        "Dropped downstream replication frames (e.g. failed terminal checksum fan-out).",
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

    // Local io_uring journal (`StorageClass::JournalS3`)
    counter_u64!(
        "en_journal_writes_total",
        "Monotonic count of JournalS3 records submitted to the local io_uring ring buffer.",
        s.journal_writes_total
    );
    counter_u64!(
        "en_journal_bytes_written_total",
        "Monotonic aligned bytes persisted to the local io_uring ring buffer.",
        s.journal_bytes_written_total
    );
    counter_u64!(
        "en_journal_batches_total",
        "Monotonic count of group-commit batches persisted to the local journal.",
        s.journal_batches_total
    );
    gauge_u64!(
        "en_journal_inflight_io",
        "Current concurrent in-flight io_uring WriteFixed operations.",
        s.journal_inflight_io
    );
    gauge_u64!(
        "en_journal_used_bytes",
        "Current retained bytes in the local journal ring buffer awaiting S3 flush.",
        s.journal_used_bytes
    );
    gauge_u64!(
        "en_journal_capacity_bytes",
        "Usable ring data capacity of the local journal in bytes.",
        s.journal_capacity_bytes
    );
    gauge_u64!(
        "en_journal_sync_duration_us",
        "Maximum observed io_uring RWF_DSYNC batch completion duration in microseconds.",
        s.journal_sync_duration_us_max
    );
    counter_u64!(
        "en_journal_reclaim_triggers_total",
        "Proactive JournalS3 tail-reclamation seal/flush triggers emitted before ring wrap.",
        s.journal_reclaim_triggers_total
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
    shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(bind_addr).await?;
    spawn_prometheus_server_on_listener(
        listener,
        store,
        sampler,
        labels,
        sm_health_addrs,
        shutdown_rx,
    )
}

/// Like [`spawn_prometheus_server_with_readiness`], serving on a pre-bound [`TcpListener`].
pub fn spawn_prometheus_server_on_listener(
    listener: TcpListener,
    store: Arc<ExtentNodeStore>,
    sampler: Arc<ResourceSampler>,
    labels: NodeMetricLabels,
    sm_health_addrs: Vec<String>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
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
                        ("200 OK", "text/plain; version=0.0.4; charset=utf-8", {
                            let mut body = format_prometheus(&snap, &labels);
                            let base = format!(
                                "node_id=\"{}\",az=\"{}\",pg=\"{}\"",
                                escape_prom_label(&labels.node_id),
                                escape_prom_label(&labels.availability_zone),
                                escape_prom_label(&labels.placement_group),
                            );
                            store.metrics.latency.write_prometheus(&mut body, &base);
                            body
                        })
                    }
                    "/debug/slow" => (
                        "200 OK",
                        "text/plain; charset=utf-8",
                        store.metrics.latency.format_slow_events(),
                    ),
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
