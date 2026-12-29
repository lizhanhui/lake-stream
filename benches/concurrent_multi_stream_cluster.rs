//! Concurrent Multi-Stream Append Benchmark (External Cluster)
//!
//! Connects to an **already-running** cluster (e.g. StreamManager + multiple
//! ExtentNodes across hosts), opens/creates `BENCH_STREAMS` S3 streams (RF=2),
//! logs the Primary distribution across ExtentNodes, then spawns `BENCH_WRITERS`
//! pipelined writer connections per stream for `BENCH_DURATION_SECS` seconds.
//!
//! Supports optional `BENCH_PRIMARY_FILTER=<host:port>` so multiple benchmark
//! hosts can each drive writers co-located with their local Primary ExtentNode
//! for full-duplex bidirectional cluster throughput benchmarks.
//!
//! Run with:
//! ```sh
//! STREAM_MANAGER_ADDR=9.134.132.135:9800 BENCH_STREAMS=8 BENCH_WRITERS=2 \
//!   BENCH_PIPELINE=16 BENCH_PAYLOAD_BYTES=4096 BENCH_DURATION_SECS=60 \
//!   cargo bench --bench concurrent_multi_stream_cluster
//! ```

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::DEFAULT_CACHE_EXTENTS;
use common::errors::{InternalSnafu, StorageError};
use common::types::{Epoch, ExtentPolicy, StorageClass, StreamId};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use hdrhistogram::Histogram;
use log::{info, warn};
use tokio::time::sleep;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

// -- Benchmark Parameters -----------------------------------------------------

const REPORT_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_REPLICATION_FACTOR: u8 = 2;
const MIN_EXTENT_CAPACITY: u32 = 8 * 1024 * 1024; // 8 MiB
const GROWTH_FACTOR: u8 = 8; // 8 MiB -> 64 MiB in 1 rollover

fn replication_factor() -> u8 {
    static RF: OnceLock<u8> = OnceLock::new();
    *RF.get_or_init(|| {
        std::env::var("BENCH_RF")
            .ok()
            .and_then(|s| s.parse::<u8>().ok())
            .filter(|&rf| (1..=5).contains(&rf))
            .unwrap_or(DEFAULT_REPLICATION_FACTOR)
    })
}

fn stream_manager_addr() -> String {
    std::env::var("STREAM_MANAGER_ADDR").unwrap_or_else(|_| "127.0.0.1:9800".to_string())
}

fn num_streams() -> usize {
    std::env::var("BENCH_STREAMS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(8)
}

fn writers_per_stream() -> usize {
    std::env::var("BENCH_WRITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(2)
}

fn pipeline_depth() -> usize {
    std::env::var("BENCH_PIPELINE")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n| n > 0)
        .unwrap_or(16)
}

fn payload_size() -> usize {
    static SIZE: OnceLock<usize> = OnceLock::new();
    *SIZE.get_or_init(|| {
        std::env::var("BENCH_PAYLOAD_BYTES")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(4096)
    })
}

fn max_extent_capacity() -> u32 {
    let mb = std::env::var("BENCH_MAX_EXTENT_MB")
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .filter(|&n| n >= 8)
        .unwrap_or(64);
    mb * 1024 * 1024
}

fn bench_duration() -> Duration {
    let secs = std::env::var("BENCH_DURATION_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(60);
    Duration::from_secs(secs)
}

fn stream_prefix() -> String {
    std::env::var("BENCH_STREAM_PREFIX").unwrap_or_else(|_| "ms-cluster-bench".to_string())
}

fn primary_filter() -> Option<String> {
    std::env::var("BENCH_PRIMARY_FILTER")
        .ok()
        .filter(|s| !s.is_empty())
}

// -- Shared counters ----------------------------------------------------------

struct SharedCounters {
    appends: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
    reconnects: AtomicU64,
    histogram: Mutex<Histogram<u64>>,
}

impl SharedCounters {
    fn new() -> Self {
        let hist = Histogram::new_with_bounds(1, 60_000_000, 3).unwrap();
        Self {
            appends: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            histogram: Mutex::new(hist),
        }
    }

    fn record_success(&self, latency: Duration) {
        self.appends.fetch_add(1, Ordering::Relaxed);
        self.bytes
            .fetch_add(payload_size() as u64, Ordering::Relaxed);
        let us = latency.as_micros() as u64;
        let _ = self.histogram.lock().unwrap().record(us);
    }

    fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot_and_reset(&self) -> (u64, u64, u64, u64, Histogram<u64>) {
        let appends = self.appends.swap(0, Ordering::Relaxed);
        let bytes = self.bytes.swap(0, Ordering::Relaxed);
        let errors = self.errors.swap(0, Ordering::Relaxed);
        let reconnects = self.reconnects.swap(0, Ordering::Relaxed);
        let hist = {
            let mut guard = self.histogram.lock().unwrap();
            let snapshot = guard.clone();
            guard.reset();
            snapshot
        };
        (appends, bytes, errors, reconnects, hist)
    }
}

// -- Helpers ------------------------------------------------------------------

fn format_latency(us: u64) -> String {
    if us >= 1_000_000 {
        format!("{:.1}s", us as f64 / 1_000_000.0)
    } else if us >= 1_000 {
        format!("{:.1}ms", us as f64 / 1_000.0)
    } else {
        format!("{us}us")
    }
}

fn is_recoverable_routing_error(err: &StorageError) -> bool {
    matches!(
        err,
        StorageError::EpochSealed { .. }
            | StorageError::SealRequired { .. }
            | StorageError::EpochStale { .. }
            | StorageError::NotPrimary { .. }
            | StorageError::UnknownStream { .. }
    )
}

async fn discover_primary_epoch(
    sm_addr: &str,
    stream_id: StreamId,
) -> Result<(Epoch, String), StorageError> {
    let sm =
        StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT).await?;
    let extents = sm
        .describe_stream(stream_id, 1, sm.request_timeout())
        .await?;
    let primary = sm.cached_primary(stream_id).await.ok_or_else(|| {
        InternalSnafu {
            message: format!("no primary for stream {}", stream_id.0),
        }
        .build()
    })?;
    let epoch = extents.first().map(|e| e.epoch).unwrap_or(Epoch(0));
    Ok((epoch, primary))
}

async fn seal_and_discover(
    sm_addr: &str,
    stream_id: StreamId,
    expected_epoch: Epoch,
) -> Result<(Epoch, String), StorageError> {
    let sm =
        StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT).await?;
    match sm.seal(stream_id, expected_epoch).await {
        Ok((new_epoch, primary)) => Ok((new_epoch, primary)),
        Err(StorageError::EpochStale { .. }) => discover_primary_epoch(sm_addr, stream_id).await,
        Err(e) => Err(e),
    }
}

// -- Main ---------------------------------------------------------------------

fn main() {
    lake_stream::telemetry::init_logging("info");

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");
    rt.block_on(async_main());
}

async fn async_main() {
    let sm_addr = stream_manager_addr();
    let n_streams = num_streams();
    let n_writers = writers_per_stream();
    let pipe_depth = pipeline_depth();
    let pay_size = payload_size();
    let max_cap = max_extent_capacity();
    let duration = bench_duration();
    let prefix = stream_prefix();
    let filter = primary_filter();

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .expect("connect to StreamManager");

    let policy = ExtentPolicy {
        min_capacity: MIN_EXTENT_CAPACITY,
        max_capacity: max_cap,
        scale_factor: GROWTH_FACTOR,
        cache: DEFAULT_CACHE_EXTENTS,
        enable_extent_pool: true,
    };

    let mut all_streams = Vec::with_capacity(n_streams);
    let mut primary_dist: BTreeMap<String, usize> = BTreeMap::new();

    let rf = replication_factor();
    let storage = std::env::var("BENCH_STORAGE_CLASS").unwrap_or_else(|_| "s3".into());
    let storage = StorageClass::from_config_str(&storage).expect("invalid BENCH_STORAGE_CLASS");
    for i in 0..n_streams {
        let name = format!("{prefix}-{i}");
        let stream_id = sm_client
            .open(&name, rf, storage, policy)
            .await
            .expect("open stream");
        let primary = sm_client
            .cached_primary(stream_id)
            .await
            .expect("primary address cached after open");
        let extents = sm_client
            .describe_stream(stream_id, 1, sm_client.request_timeout())
            .await
            .expect("describe_stream");
        let epoch = extents.first().map(|e| e.epoch).unwrap_or(Epoch(0));
        *primary_dist.entry(primary.clone()).or_default() += 1;
        all_streams.push((stream_id, epoch, primary));
    }

    info!(
        "[setup] Opened {n_streams} {storage} streams (RF={rf}, max_extent={}MiB); primary distribution: {primary_dist:?}",
        max_cap / (1024 * 1024)
    );

    let active_streams: Vec<(StreamId, Epoch, String)> = match &filter {
        Some(target) => all_streams
            .into_iter()
            .filter(|(_, _, p)| p == target)
            .collect(),
        None => all_streams,
    };

    if active_streams.is_empty() {
        panic!(
            "BENCH_PRIMARY_FILTER={filter:?} matched 0 streams (distribution: {primary_dist:?})"
        );
    }

    let total_writers = active_streams.len() * n_writers;
    info!(
        "[setup] Driving {} stream(s) x {} writer(s) = {} writers (filter={:?}) for {}s",
        active_streams.len(),
        n_writers,
        total_writers,
        filter,
        duration.as_secs()
    );

    let counters = Arc::new(SharedCounters::new());
    let start = Instant::now();
    let deadline = start + duration;

    let mut handles = Vec::with_capacity(total_writers);
    for (stream_id, epoch, primary) in active_streams {
        for w in 0..n_writers {
            let sm_addr = sm_addr.clone();
            let primary = primary.clone();
            let counters = Arc::clone(&counters);
            handles.push(tokio::spawn(async move {
                writer_task(
                    WriterTaskConfig {
                        stream_id,
                        writer_id: w,
                        initial_epoch: epoch,
                        initial_primary: primary,
                        sm_addr,
                        pipeline_depth: pipe_depth,
                        payload_bytes: pay_size,
                        deadline,
                    },
                    counters,
                )
                .await;
            }));
        }
    }

    // Reporter loop.
    eprintln!();
    eprintln!(
        "═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    );
    eprintln!(
        "  Multi-Stream Cluster Benchmark  |  streams={n_streams} (driven={})  writers/stream={n_writers}  pipeline={pipe_depth}  payload={pay_size}B  RF={rf}  filter={}",
        total_writers / n_writers,
        filter.as_deref().unwrap_or("ALL"),
    );
    eprintln!(
        "═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    );
    eprintln!(
        "  {:>8}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
        "elapsed", "ops/sec", "MB/sec", "appends", "errors", "reconn", "avg", "p99", "p99.9", "max"
    );
    eprintln!(
        "  {:>8}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
        "--------",
        "----------",
        "----------",
        "--------",
        "--------",
        "--------",
        "--------",
        "--------",
        "--------",
        "--------"
    );

    let mut cum_appends = 0u64;
    let mut cum_bytes = 0u64;
    let mut cum_errors = 0u64;
    let mut cum_reconn = 0u64;
    let mut cum_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();

    let mut next_report = start + REPORT_INTERVAL;
    while Instant::now() < deadline {
        let now = Instant::now();
        let sleep_until = next_report.min(deadline);
        if sleep_until > now {
            sleep(sleep_until - now).await;
        }
        let elapsed = start.elapsed();
        let (appends, bytes, errors, reconn, hist) = counters.snapshot_and_reset();
        cum_appends += appends;
        cum_bytes += bytes;
        cum_errors += errors;
        cum_reconn += reconn;
        cum_hist.add(&hist).ok();

        let secs = REPORT_INTERVAL.as_secs_f64();
        let ops = appends as f64 / secs;
        let mb = bytes as f64 / (1024.0 * 1024.0) / secs;
        if appends > 0 {
            eprintln!(
                "  {:>7.1}s  {:>10.0}  {:>7.2} MB  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
                elapsed.as_secs_f64(),
                ops,
                mb,
                appends,
                errors,
                reconn,
                format_latency(hist.mean() as u64),
                format_latency(hist.value_at_quantile(0.99)),
                format_latency(hist.value_at_quantile(0.999)),
                format_latency(hist.max()),
            );
        }
        next_report += REPORT_INTERVAL;
    }

    for h in handles {
        let _ = h.await;
    }

    // Drain any final appends completed after the last periodic tick.
    let (appends, bytes, errors, reconn, hist) = counters.snapshot_and_reset();
    cum_appends += appends;
    cum_bytes += bytes;
    cum_errors += errors;
    cum_reconn += reconn;
    cum_hist.add(&hist).ok();

    let total_secs = start.elapsed().as_secs_f64();
    let total_ops = cum_appends as f64 / total_secs;
    let total_mb = cum_bytes as f64 / (1024.0 * 1024.0) / total_secs;
    eprintln!(
        "───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"
    );
    eprintln!(
        "  TOTAL    {:>10.0} ops/s  {:>7.2} MB/s  {} appends  {} errors  {} reconn  |  avg {}  p99 {}  p99.9 {}  max {}",
        total_ops,
        total_mb,
        cum_appends,
        cum_errors,
        cum_reconn,
        format_latency(cum_hist.mean() as u64),
        format_latency(cum_hist.value_at_quantile(0.99)),
        format_latency(cum_hist.value_at_quantile(0.999)),
        format_latency(cum_hist.max()),
    );
    eprintln!(
        "═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    );
}

struct WriterTaskConfig {
    stream_id: StreamId,
    writer_id: usize,
    initial_epoch: Epoch,
    initial_primary: String,
    sm_addr: String,
    pipeline_depth: usize,
    payload_bytes: usize,
    deadline: Instant,
}

async fn writer_task(cfg: WriterTaskConfig, counters: Arc<SharedCounters>) {
    let WriterTaskConfig {
        stream_id,
        writer_id,
        initial_epoch,
        initial_primary,
        sm_addr,
        pipeline_depth,
        payload_bytes,
        deadline,
    } = cfg;
    let payload = Bytes::from(vec![0xCDu8; payload_bytes]);
    let mut primary = initial_primary;
    let mut epoch = initial_epoch;
    let mut backoff = Duration::from_millis(100);

    'outer: loop {
        if Instant::now() >= deadline {
            break;
        }
        let client =
            match StreamClient::connect(&primary, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                .await
            {
                Ok(c) => Arc::new(c),
                Err(e) => {
                    counters.record_error();
                    warn!(
                        "stream {} writer {}: connect {} failed: {}",
                        stream_id.0, writer_id, primary, e
                    );
                    if let Ok((new_ep, new_p)) = discover_primary_epoch(&sm_addr, stream_id).await {
                        epoch = new_ep;
                        primary = new_p;
                    }
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(2));
                    continue;
                }
            };
        backoff = Duration::from_millis(100);

        let mut in_flight = FuturesUnordered::new();

        loop {
            while in_flight.len() < pipeline_depth && Instant::now() < deadline {
                let c = Arc::clone(&client);
                let p = payload.clone();
                let t0 = Instant::now();
                in_flight.push(async move { (c.append(stream_id, epoch, p).await, t0) });
            }

            let Some((res, t0)) = in_flight.next().await else {
                break 'outer;
            };

            match res {
                Ok(_) => {
                    backoff = Duration::from_millis(50);
                    counters.record_success(t0.elapsed());
                }
                Err(e) if is_recoverable_routing_error(&e) => {
                    counters.record_reconnect();
                    while let Some((r, ts)) = in_flight.next().await {
                        if r.is_ok() {
                            counters.record_success(ts.elapsed());
                        }
                    }
                    let prev_epoch = epoch;
                    let prev_primary = primary.clone();
                    if let Ok((new_ep, new_p)) = discover_primary_epoch(&sm_addr, stream_id).await {
                        epoch = new_ep;
                        primary = new_p;
                    }
                    if epoch == prev_epoch && primary == prev_primary {
                        // Transient backpressure on the same primary/epoch: back off
                        // briefly and reuse the existing TCP connection instead of
                        // spinning reconnects and exhausting ephemeral ports.
                        sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_millis(250));
                        continue;
                    }
                    backoff = Duration::from_millis(50);
                    continue 'outer;
                }
                Err(e) => {
                    counters.record_error();
                    counters.record_reconnect();
                    warn!(
                        "stream {} writer {}: append failed ({}), sealing epoch {}",
                        stream_id.0, writer_id, e, epoch.0
                    );
                    while in_flight.next().await.is_some() {}
                    if let Ok((new_ep, new_p)) = seal_and_discover(&sm_addr, stream_id, epoch).await
                    {
                        epoch = new_ep;
                        primary = new_p;
                    }
                    continue 'outer;
                }
            }
        }
    }
}
