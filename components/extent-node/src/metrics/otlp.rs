use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use log::{info, warn};
use opentelemetry::KeyValue;
use opentelemetry::metrics::MeterProvider as _;
use opentelemetry_otlp::{MetricExporter, Protocol, WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};

use super::{CachedSnapshot, NodeMetricLabels, ResourceSampler};
use crate::store::ExtentNodeStore;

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
        "en_memory_arena_reserved_bytes",
        "Capacity charged to the atomic arena budget including pins and pending allocations.",
        "By",
        |s| s.arena_reserved_bytes
    );
    obs_u64_counter!(
        "en_memory_arena_demand_denials_total",
        "Monotonic count of demand reservation attempts denied by the arena budget.",
        "{attempt}",
        |s| s.arena_demand_denials
    );
    obs_u64_counter!(
        "en_memory_arena_standby_denials_total",
        "Monotonic count of speculative reservation attempts suppressed for headroom.",
        "{attempt}",
        |s| s.arena_standby_denials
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
        let a_mut = with_extra("state", "mutable");
        let a_imm = with_extra("state", "immutable");
        let a_flu = with_extra("state", "flushed");
        let a_poo = with_extra("state", "pool");
        let inst = meter
            .u64_observable_gauge("en_extents_total")
            .with_description("In-memory extents by state")
            .with_callback(move |obs| {
                let s = c.get();
                obs.observe(s.extents_mutable, &a_mut);
                obs.observe(s.extents_immutable, &a_imm);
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
        "en_downstream_denials_total",
        "Forward reservations denied before publication (not dropped frames).",
        "1",
        |s| s.downstream_denials_total
    );
    obs_u64_gauge!(
        "en_downstream_throttled_shards",
        "Shards currently withholding new append admissions.",
        "1",
        |s| s.downstream_throttled_shards
    );
    obs_u64_gauge!(
        "en_downstream_max_shard_frames",
        "Largest simultaneous frame occupancy of a downstream shard.",
        "1",
        |s| s.downstream_max_shard_frames
    );
    obs_u64_gauge!(
        "en_downstream_max_shard_bytes",
        "Largest charged bytes on one downstream shard, including writev.",
        "By",
        |s| s.downstream_max_shard_bytes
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

    // Local io_uring journal (`StorageClass::JournalS3`)
    obs_u64_counter!(
        "en_journal_writes_total",
        "Monotonic JournalS3 records written to local ring buffer",
        "1",
        |s| s.journal_writes_total
    );
    obs_u64_counter!(
        "en_journal_bytes_written_total",
        "Monotonic aligned bytes persisted to local ring buffer",
        "By",
        |s| s.journal_bytes_written_total
    );
    obs_u64_counter!(
        "en_journal_batches_total",
        "Monotonic group-commit batches persisted to local journal",
        "1",
        |s| s.journal_batches_total
    );
    obs_u64_gauge!(
        "en_journal_inflight_io",
        "Current in-flight io_uring journal writes",
        "1",
        |s| s.journal_inflight_io
    );
    obs_u64_gauge!(
        "en_journal_used_bytes",
        "Retained bytes in local journal ring buffer",
        "By",
        |s| s.journal_used_bytes
    );
    obs_u64_gauge!(
        "en_journal_capacity_bytes",
        "Usable ring capacity of local journal",
        "By",
        |s| s.journal_capacity_bytes
    );
    obs_u64_gauge!(
        "en_journal_sync_duration_us",
        "Max observed journal sync duration in microseconds",
        "us",
        |s| s.journal_sync_duration_us_max
    );
    obs_u64_counter!(
        "en_journal_reclaim_triggers_total",
        "Proactive JournalS3 tail-reclamation seal/flush triggers before ring wrap",
        "1",
        |s| s.journal_reclaim_triggers_total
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
