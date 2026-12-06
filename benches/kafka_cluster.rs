//! Kafka Single-Partition Produce/Consume Benchmark (External Cluster)
//!
//! Uses `confluent-kafka` (`AdminClient`, `KafkaProducer`, `KafkaConsumer`) to
//! connect to an **already-running** Kafka-compatible cluster (`lake-broker` or
//! Apache Kafka, default `tx.dev:9092`), ensures a single-partition topic exists
//! (creating it if absent), and measures single-partition produce/consume
//! throughput and latency percentiles (`avg`, `p50`, `p99`, `p99.9`, `max`).
//!
//! In the default `BENCH_MODE=both` mode, concurrent `KafkaProducer` instances
//! and live-tailing `KafkaConsumer` instances run against partition 0, reporting:
//! - **Produce**: `rec/sec`, `MB/sec`, and per-record Produce ACK latency percentiles
//! - **Consume**: `rec/sec`, `MB/sec`, `poll/sec`, and `poll()` latency percentiles
//! - **End-to-End (E2E)**: monotonic produce-to-consume latency (`e2e_avg`, `e2e_p99`,
//!   plus full percentiles in the final summary) via an embedded 16-byte payload header
//!
//! Each producer keeps up to `BENCH_PIPELINE` records in-flight concurrently via
//! `send_with_callback` and a semaphore, allowing `confluent-kafka` to batch
//! (`BENCH_BATCH_BYTES`, `BENCH_LINGER_MS`) and pipeline (`BENCH_MAX_IN_FLIGHT_REQS`)
//! just like production Kafka applications.
//!
//! **Prerequisites**: A running Kafka broker (`lake-broker` or Apache Kafka) at
//! `KAFKA_BOOTSTRAP_SERVERS` (default `tx.dev:9092`).
//!
//! Run with:
//! ```sh
//! cargo bench --bench kafka_cluster
//! ```
//!
//! Produce-only (comparable to `pipeline_append_cluster`):
//! ```sh
//! BENCH_MODE=produce BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=60 \
//!   cargo bench --bench kafka_cluster
//! ```
//!
//! Low-latency unbatched produce + live consume:
//! ```sh
//! BENCH_MODE=both BENCH_BATCH_BYTES=1 BENCH_LINGER_MS=0 BENCH_PIPELINE=16 \
//!   BENCH_DURATION_SECS=60 cargo bench --bench kafka_cluster
//! ```
//!
//! Batched + LZ4 compressed throughput test:
//! ```sh
//! KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 BENCH_BATCH_BYTES=32768 BENCH_LINGER_MS=1 \
//!   BENCH_COMPRESSION=lz4 BENCH_PAYLOAD_BYTES=1024 BENCH_DURATION_SECS=60 \
//!   cargo bench --bench kafka_cluster
//! ```
//!
//! Consume-only (sequential scan from earliest offset):
//! ```sh
//! BENCH_MODE=consume BENCH_DURATION_SECS=60 cargo bench --bench kafka_cluster
//! ```
//!
//! For indefinite running:
//! ```sh
//! BENCH_DURATION_SECS=0 cargo bench --bench kafka_cluster
//! ```

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use confluent_kafka::admin::{AdminClient, AdminClientConfig, NewTopic};
use confluent_kafka::common::TopicPartition;
use confluent_kafka::common::serialization::{ByteArraySerializer, BytesDeserializer};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
use confluent_kafka::producer::{
    KafkaProducer, Producer, ProducerConfig, ProducerRecord, callback,
};
use hdrhistogram::Histogram;
use log::{info, warn};
use tokio::sync::{Barrier, Semaphore};
use tokio::time::sleep;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

// -- Constants ----------------------------------------------------------------

// 16-byte E2E timestamp header embedded at the start of each record's value:
//   [0..4]  = b"LSKB"
//   [4..8]  = run_id (big-endian u32)
//   [8..16] = monotonic sent_ns since benchmark start (big-endian u64)
const E2E_MAGIC: [u8; 4] = *b"LSKB";
const E2E_HEADER_LEN: usize = 16;

const REPORT_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_BOOTSTRAP_SERVERS: &str = "tx.dev:9092";
const DEFAULT_TOPIC: &str = "bench-kafka-single-part";
const DEFAULT_DURATION_SECS: u64 = 120;
const DEFAULT_RF: i16 = 2;
const DEFAULT_PAYLOAD_BYTES: usize = 1024;
const DEFAULT_PRODUCERS: usize = 4;
const DEFAULT_CONSUMERS: usize = 1;
const DEFAULT_PIPELINE_RECORDS: usize = 256;
const DEFAULT_BATCH_BYTES: usize = 16_384; // 16 KiB (Kafka producer default)
const DEFAULT_LINGER_MS: u64 = 0;
const DEFAULT_MAX_IN_FLIGHT_REQS: usize = 16;
const DEFAULT_ACKS: &str = "all";
const DEFAULT_COMPRESSION: &str = "none";
const DEFAULT_FETCH_MAX_BYTES: usize = 1024 * 1024; // 1 MiB
const DEFAULT_FETCH_MIN_BYTES: usize = 1;
const DEFAULT_FETCH_MAX_WAIT_MS: u64 = 50;
const DEFAULT_MAX_POLL_RECORDS: usize = 4096;

// -- Configuration ------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BenchMode {
    Both,
    Produce,
    Consume,
}

impl BenchMode {
    fn as_str(self) -> &'static str {
        match self {
            BenchMode::Both => "both",
            BenchMode::Produce => "produce",
            BenchMode::Consume => "consume",
        }
    }

    fn runs_producer(self) -> bool {
        matches!(self, BenchMode::Both | BenchMode::Produce)
    }

    fn runs_consumer(self) -> bool {
        matches!(self, BenchMode::Both | BenchMode::Consume)
    }
}

#[derive(Clone)]
struct BenchConfig {
    bootstrap_servers: String,
    topic: String,
    mode: BenchMode,
    duration: Option<Duration>,
    replication_factor: i16,
    payload_bytes: usize,
    num_producers: usize,
    num_consumers: usize,
    pipeline_records: usize,
    batch_bytes: usize,
    linger_ms: u64,
    max_in_flight_reqs: usize,
    acks: String,
    compression: String,
    fetch_max_bytes: usize,
    fetch_min_bytes: usize,
    fetch_max_wait_ms: u64,
    max_poll_records: usize,
    recreate_topic: bool,
    consume_loop: bool,
    run_id: u32,
}

impl BenchConfig {
    fn from_env() -> Self {
        let bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_BOOTSTRAP_SERVERS.to_string());

        let topic = std::env::var("BENCH_TOPIC")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_TOPIC.to_string());

        let mode = match std::env::var("BENCH_MODE")
            .unwrap_or_else(|_| "both".to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "produce" | "prod" | "write" => BenchMode::Produce,
            "consume" | "cons" | "read" => BenchMode::Consume,
            "both" | "e2e" | "all" => BenchMode::Both,
            other => panic!("invalid BENCH_MODE '{other}' (expected: both, produce, consume)"),
        };

        let duration_secs = std::env::var("BENCH_DURATION_SECS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_DURATION_SECS);
        let duration = if duration_secs == 0 {
            None
        } else {
            Some(Duration::from_secs(duration_secs))
        };

        let replication_factor = std::env::var("BENCH_RF")
            .ok()
            .and_then(|s| s.parse::<i16>().ok())
            .filter(|&rf| (1..=5).contains(&rf))
            .unwrap_or(DEFAULT_RF);

        let payload_bytes = std::env::var("BENCH_PAYLOAD_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_PAYLOAD_BYTES);

        let num_producers = std::env::var("BENCH_PRODUCERS")
            .or_else(|_| std::env::var("BENCH_SENDERS"))
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_PRODUCERS);

        let num_consumers = std::env::var("BENCH_CONSUMERS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_CONSUMERS);

        let pipeline_records = std::env::var("BENCH_PIPELINE")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_PIPELINE_RECORDS);

        let batch_bytes = std::env::var("BENCH_BATCH_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_BATCH_BYTES);

        let linger_ms = std::env::var("BENCH_LINGER_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_LINGER_MS);

        let max_in_flight_reqs = std::env::var("BENCH_MAX_IN_FLIGHT_REQS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_IN_FLIGHT_REQS);

        let acks = match std::env::var("BENCH_ACKS")
            .unwrap_or_else(|_| DEFAULT_ACKS.to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "all" | "-1" => "all".to_string(),
            "0" => "0".to_string(),
            "1" => "1".to_string(),
            other => panic!("invalid BENCH_ACKS '{other}' (expected: all/-1, 0, 1)"),
        };

        let compression = match std::env::var("BENCH_COMPRESSION")
            .unwrap_or_else(|_| DEFAULT_COMPRESSION.to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "none" | "" => "none".to_string(),
            "gzip" => "gzip".to_string(),
            "snappy" => "snappy".to_string(),
            "lz4" => "lz4".to_string(),
            "zstd" => "zstd".to_string(),
            other => panic!(
                "invalid BENCH_COMPRESSION '{other}' (expected: none, gzip, snappy, lz4, zstd)"
            ),
        };

        let fetch_max_bytes = std::env::var("BENCH_FETCH_MAX_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n >= 1024)
            .unwrap_or(DEFAULT_FETCH_MAX_BYTES);

        let fetch_min_bytes = std::env::var("BENCH_FETCH_MIN_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or(DEFAULT_FETCH_MIN_BYTES);

        let fetch_max_wait_ms = std::env::var("BENCH_FETCH_MAX_WAIT_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(DEFAULT_FETCH_MAX_WAIT_MS);

        let max_poll_records = std::env::var("BENCH_MAX_POLL_RECORDS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_MAX_POLL_RECORDS);

        let recreate_topic = parse_bool_env("BENCH_RECREATE_TOPIC", false);
        let consume_loop = parse_bool_env("BENCH_CONSUME_LOOP", mode == BenchMode::Consume);

        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let run_id = ((now_nanos ^ (now_nanos >> 32)) as u32) ^ std::process::id();

        Self {
            bootstrap_servers,
            topic,
            mode,
            duration,
            replication_factor,
            payload_bytes,
            num_producers,
            num_consumers,
            pipeline_records,
            batch_bytes,
            linger_ms,
            max_in_flight_reqs,
            acks,
            compression,
            fetch_max_bytes,
            fetch_min_bytes,
            fetch_max_wait_ms,
            max_poll_records,
            recreate_topic,
            consume_loop,
            run_id,
        }
    }

    fn embed_e2e(&self) -> bool {
        self.mode == BenchMode::Both && self.payload_bytes >= E2E_HEADER_LEN
    }
}

fn parse_bool_env(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

// -- Shared Counters ----------------------------------------------------------

struct RoleCounters {
    records: AtomicU64,
    ops: AtomicU64,
    bytes: AtomicU64,
    errors: AtomicU64,
    reconnects: AtomicU64,
    latency_hist: Mutex<Histogram<u64>>,
    e2e_hist: Option<Mutex<Histogram<u64>>>,
}

struct RoleSnapshot {
    records: u64,
    ops: u64,
    bytes: u64,
    errors: u64,
    reconnects: u64,
    latency_hist: Histogram<u64>,
    e2e_hist: Option<Histogram<u64>>,
}

impl RoleCounters {
    fn new(track_e2e: bool) -> Self {
        let latency_hist = Histogram::new_with_bounds(1, 60_000_000, 3).unwrap();
        let e2e_hist = if track_e2e {
            Some(Mutex::new(
                Histogram::new_with_bounds(1, 60_000_000, 3).unwrap(),
            ))
        } else {
            None
        };
        Self {
            records: AtomicU64::new(0),
            ops: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            latency_hist: Mutex::new(latency_hist),
            e2e_hist,
        }
    }

    fn record_success(&self, records: u64, payload_bytes: u64, latency: Duration) {
        self.records.fetch_add(records, Ordering::Relaxed);
        self.ops.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(payload_bytes, Ordering::Relaxed);
        let us = (latency.as_micros() as u64).clamp(1, 60_000_000);
        let _ = self.latency_hist.lock().unwrap().record(us);
    }

    fn record_e2e_batch(&self, samples_us: &[u64]) {
        if samples_us.is_empty() {
            return;
        }
        if let Some(ref hist) = self.e2e_hist {
            let mut guard = hist.lock().unwrap();
            for &us in samples_us {
                let _ = guard.record(us.clamp(1, 60_000_000));
            }
        }
    }

    fn record_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    fn record_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot_and_reset(&self) -> RoleSnapshot {
        let records = self.records.swap(0, Ordering::Relaxed);
        let ops = self.ops.swap(0, Ordering::Relaxed);
        let bytes = self.bytes.swap(0, Ordering::Relaxed);
        let errors = self.errors.swap(0, Ordering::Relaxed);
        let reconnects = self.reconnects.swap(0, Ordering::Relaxed);
        let latency_hist = {
            let mut guard = self.latency_hist.lock().unwrap();
            let snap = guard.clone();
            guard.reset();
            snap
        };
        let e2e_hist = self.e2e_hist.as_ref().map(|h| {
            let mut guard = h.lock().unwrap();
            let snap = guard.clone();
            guard.reset();
            snap
        });
        RoleSnapshot {
            records,
            ops,
            bytes,
            errors,
            reconnects,
            latency_hist,
            e2e_hist,
        }
    }
}

struct CumulativeStats {
    records: u64,
    ops: u64,
    bytes: u64,
    errors: u64,
    reconnects: u64,
    latency_hist: Histogram<u64>,
    e2e_hist: Option<Histogram<u64>>,
}

impl CumulativeStats {
    fn new(track_e2e: bool) -> Self {
        Self {
            records: 0,
            ops: 0,
            bytes: 0,
            errors: 0,
            reconnects: 0,
            latency_hist: Histogram::new_with_bounds(1, 60_000_000, 3).unwrap(),
            e2e_hist: if track_e2e {
                Some(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap())
            } else {
                None
            },
        }
    }

    fn add(&mut self, snap: &RoleSnapshot) {
        self.records += snap.records;
        self.ops += snap.ops;
        self.bytes += snap.bytes;
        self.errors += snap.errors;
        self.reconnects += snap.reconnects;
        let _ = self.latency_hist.add(&snap.latency_hist);
        if let (Some(dst), Some(src)) = (&mut self.e2e_hist, &snap.e2e_hist) {
            let _ = dst.add(src);
        }
    }
}

// -- E2E Timestamp Helpers ----------------------------------------------------

fn stamp_e2e_payload(template: &[u8], run_id: u32, bench_start: Instant) -> Vec<u8> {
    let mut buf = template.to_vec();
    if buf.len() >= E2E_HEADER_LEN {
        let sent_ns = bench_start.elapsed().as_nanos() as u64;
        buf[0..4].copy_from_slice(&E2E_MAGIC);
        buf[4..8].copy_from_slice(&run_id.to_be_bytes());
        buf[8..16].copy_from_slice(&sent_ns.to_be_bytes());
    }
    buf
}

fn extract_e2e_sent_ns(value: &[u8], expected_run_id: u32) -> Option<u64> {
    if value.len() < E2E_HEADER_LEN || value[0..4] != E2E_MAGIC {
        return None;
    }
    let tag = u32::from_be_bytes(value[4..8].try_into().unwrap());
    if tag != expected_run_id {
        return None;
    }
    Some(u64::from_be_bytes(value[8..16].try_into().unwrap()))
}

fn past_deadline(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}

// -- AdminClient Topic Setup --------------------------------------------------

async fn ensure_single_partition_topic(cfg: &BenchConfig) {
    let mut admin_props = HashMap::new();
    admin_props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    admin_props.insert("client.id".into(), "lake-stream-kafka-bench-admin".into());
    let admin = AdminClient::create(AdminClientConfig::new(&admin_props).expect("admin config"))
        .expect("create AdminClient");

    if cfg.recreate_topic {
        match admin
            .delete_topics_with_string_slice(std::slice::from_ref(&cfg.topic))
            .all()
            .get()
            .await
        {
            Ok(()) => {
                info!("[setup] Deleted existing topic '{}'", cfg.topic);
                sleep(Duration::from_millis(200)).await;
            }
            Err(e) if e.is_unknown_topic_or_partition_error() => {}
            Err(e) => {
                warn!("[setup] delete_topics '{}' returned: {e}", cfg.topic);
            }
        }
    }

    match admin
        .create_topics(&[NewTopic::with_num_partitions_replication_factor(
            &cfg.topic,
            Some(1),
            Some(cfg.replication_factor),
        )])
        .all()
        .get()
        .await
    {
        Ok(()) => {
            info!(
                "[setup] Created topic '{}' (partitions=1, RF={})",
                cfg.topic, cfg.replication_factor
            );
        }
        Err(e) if e.is_topic_exists_error() => {
            info!(
                "[setup] Reusing existing topic '{}' (set BENCH_RECREATE_TOPIC=1 to reset)",
                cfg.topic
            );
        }
        Err(e) => {
            panic!("AdminClient create_topics '{}' failed: {e}", cfg.topic);
        }
    }

    admin.close().await;
}

// -- Main ---------------------------------------------------------------------

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    lake_stream::telemetry::init_telemetry("kafka-cluster-bench", "info", "");

    let cfg = Arc::new(BenchConfig::from_env());

    // -- 1. Ensure single-partition topic via AdminClient ---------------------
    ensure_single_partition_topic(&cfg).await;
    info!(
        "[setup] Bootstrap={} topic='{}' mode={} (confluent-kafka)",
        cfg.bootstrap_servers,
        cfg.topic,
        cfg.mode.as_str()
    );
    match cfg.duration {
        Some(d) => info!("[setup] Running for {}s", d.as_secs()),
        None => info!("[setup] Running indefinitely (BENCH_DURATION_SECS=0)"),
    }

    // -- 2. Shared counters ---------------------------------------------------
    let produce_counters = Arc::new(RoleCounters::new(false));
    let consume_counters = Arc::new(RoleCounters::new(cfg.embed_e2e()));

    let consumer_ready = if cfg.mode == BenchMode::Both {
        Some(Arc::new(Barrier::new(cfg.num_consumers + 1)))
    } else {
        None
    };

    // -- 3. Spawn KafkaConsumer tasks first -----------------------------------
    let bench_start = Instant::now();
    let mut consumer_handles = Vec::new();
    let mut producer_handles = Vec::new();

    if cfg.mode.runs_consumer() {
        for consumer_id in 0..cfg.num_consumers {
            let cfg = Arc::clone(&cfg);
            let counters = Arc::clone(&consume_counters);
            let ready = consumer_ready.clone();
            consumer_handles.push(tokio::spawn(async move {
                consumer_task(consumer_id, cfg, bench_start, counters, ready).await;
            }));
        }

        if let Some(ref barrier) = consumer_ready {
            let _ = tokio::time::timeout(Duration::from_secs(10), barrier.wait()).await;
        }
    }

    // Start benchmark clock after consumers have resolved their starting offset.
    let report_start = Instant::now();
    let deadline = cfg.duration.map(|d| report_start + d);

    // -- 4. Spawn KafkaProducer tasks -----------------------------------------
    if cfg.mode.runs_producer() {
        for producer_id in 0..cfg.num_producers {
            let cfg = Arc::clone(&cfg);
            let counters = Arc::clone(&produce_counters);
            producer_handles.push(tokio::spawn(async move {
                producer_task(producer_id, cfg, bench_start, deadline, counters).await;
            }));
        }
    }

    // -- 5. Periodic reporter (runs on main) ----------------------------------
    print_header(&cfg);
    let mut cum_prod = CumulativeStats::new(false);
    let mut cum_cons = CumulativeStats::new(cfg.embed_e2e());

    match deadline {
        Some(end_at) => {
            let mut last_tick = report_start;
            loop {
                let now = Instant::now();
                if now >= end_at {
                    break;
                }
                let step = REPORT_INTERVAL.min(end_at.saturating_duration_since(now));
                sleep(step).await;
                let ticked_at = Instant::now();
                let interval_dur = ticked_at.saturating_duration_since(last_tick);
                last_tick = ticked_at;
                let elapsed = ticked_at.saturating_duration_since(report_start);
                report_tick(
                    &cfg,
                    elapsed,
                    interval_dur,
                    &produce_counters,
                    &consume_counters,
                    &mut cum_prod,
                    &mut cum_cons,
                );
            }
        }
        None => {
            let mut interval = tokio::time::interval(REPORT_INTERVAL);
            interval.tick().await;
            loop {
                interval.tick().await;
                let elapsed = report_start.elapsed();
                report_tick(
                    &cfg,
                    elapsed,
                    REPORT_INTERVAL,
                    &produce_counters,
                    &consume_counters,
                    &mut cum_prod,
                    &mut cum_cons,
                );
            }
        }
    }

    // -- 6. Final summary & cleanup -------------------------------------------
    let elapsed = report_start.elapsed();
    print_summary(&cfg, elapsed, &cum_prod, &cum_cons);

    for h in consumer_handles {
        h.abort();
    }
    for h in producer_handles {
        h.abort();
    }
    lake_stream::telemetry::shutdown_telemetry();
}

// -- Producer Task (confluent-kafka KafkaProducer) ----------------------------

fn build_producer(
    cfg: &BenchConfig,
    producer_id: usize,
) -> Result<KafkaProducer<Vec<u8>, Vec<u8>>, confluent_kafka::common::Error> {
    let mut props = HashMap::new();
    props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    props.insert(
        "client.id".into(),
        format!("lake-stream-kafka-bench-p{producer_id}"),
    );
    // Kafka requires max.in.flight.requests.per.connection <= 5 and acks=all for idempotence.
    let enable_idempotence = cfg.max_in_flight_reqs <= 5 && (cfg.acks == "all" || cfg.acks == "-1");
    props.insert("enable.idempotence".into(), enable_idempotence.to_string());
    props.insert("acks".into(), cfg.acks.clone());
    props.insert("compression.type".into(), cfg.compression.clone());
    props.insert("batch.size".into(), cfg.batch_bytes.to_string());
    props.insert("linger.ms".into(), cfg.linger_ms.to_string());
    props.insert(
        "max.in.flight.requests.per.connection".into(),
        cfg.max_in_flight_reqs.to_string(),
    );
    props.insert("buffer.memory".into(), (64 * 1024 * 1024).to_string());
    props.insert("retries".into(), i32::MAX.to_string());
    props.insert("retry.backoff.ms".into(), "5".into());
    props.insert("retry.backoff.max.ms".into(), "500".into());
    props.insert("request.timeout.ms".into(), "10000".into());
    props.insert("delivery.timeout.ms".into(), "30000".into());

    let pcfg = ProducerConfig::new(&props)?;
    KafkaProducer::new(pcfg, ByteArraySerializer::new(), ByteArraySerializer::new())
}

async fn producer_task(
    producer_id: usize,
    cfg: Arc<BenchConfig>,
    bench_start: Instant,
    deadline: Option<Instant>,
    counters: Arc<RoleCounters>,
) {
    let template = vec![0xABu8; cfg.payload_bytes];
    let payload_len = cfg.payload_bytes as u64;
    let embed_e2e = cfg.embed_e2e();
    let mut backoff = Duration::from_millis(100);
    let max_backoff = Duration::from_secs(5);

    'outer: loop {
        if past_deadline(deadline) {
            break;
        }

        let producer = match build_producer(&cfg, producer_id) {
            Ok(p) => p,
            Err(e) => {
                warn!("producer {producer_id}: init failed: {e}");
                counters.record_error();
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        };

        // Preload partition metadata so first-send latency excludes metadata fetch.
        if let Err(e) = producer.partitions_for(&cfg.topic).await {
            warn!("producer {producer_id}: metadata preload failed: {e}");
            counters.record_error();
            let _ = producer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        backoff = Duration::from_millis(100);
        let in_flight = Arc::new(Semaphore::new(cfg.pipeline_records));

        while !past_deadline(deadline) {
            let permit = match in_flight.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => break 'outer,
            };
            if past_deadline(deadline) {
                drop(permit);
                break;
            }

            let value = if embed_e2e {
                stamp_e2e_payload(&template, cfg.run_id, bench_start)
            } else {
                template.clone()
            };

            let rec =
                ProducerRecord::with_partition_key(cfg.topic.clone(), Some(0), None, Some(value))
                    .expect("valid ProducerRecord");

            let started_at = Instant::now();
            let cb_counters = Arc::clone(&counters);
            let cb = callback::new(move |_meta, err| {
                if let Some(e) = err {
                    warn!("producer {producer_id}: delivery error: {e}");
                    cb_counters.record_error();
                } else {
                    cb_counters.record_success(1, payload_len, started_at.elapsed());
                }
                drop(permit);
            });

            if let Err(e) = producer.send_with_callback(rec, Some(Box::new(cb))).await {
                warn!("producer {producer_id}: send failed ({e}) -- recreating producer");
                counters.record_error();
                counters.record_reconnect();
                let _ = producer.close().await;
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        }

        let _ = tokio::time::timeout(Duration::from_secs(3), producer.flush()).await;
        let _ = producer.close().await;
        break 'outer;
    }

    info!("producer {producer_id}: shutting down");
}

// -- Consumer Task (confluent-kafka KafkaConsumer) ----------------------------

fn build_consumer(
    cfg: &BenchConfig,
    consumer_id: usize,
) -> Result<KafkaConsumer<Bytes, Bytes>, confluent_kafka::common::Error> {
    let mut props = HashMap::new();
    props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    props.insert(
        "client.id".into(),
        format!("lake-stream-kafka-bench-c{consumer_id}"),
    );
    props.insert("group.protocol".into(), "consumer".into());
    props.insert(
        "group.id".into(),
        format!("bench-kafka-{}-c{consumer_id}", cfg.run_id),
    );
    props.insert("enable.auto.commit".into(), "false".into());
    props.insert(
        "auto.offset.reset".into(),
        if cfg.mode == BenchMode::Both {
            "latest".into()
        } else {
            "earliest".into()
        },
    );
    props.insert("fetch.min.bytes".into(), cfg.fetch_min_bytes.to_string());
    props.insert("fetch.max.bytes".into(), cfg.fetch_max_bytes.to_string());
    props.insert(
        "max.partition.fetch.bytes".into(),
        cfg.fetch_max_bytes.to_string(),
    );
    props.insert(
        "fetch.max.wait.ms".into(),
        cfg.fetch_max_wait_ms.to_string(),
    );
    props.insert("max.poll.records".into(), cfg.max_poll_records.to_string());
    props.insert("retry.backoff.ms".into(), "5".into());
    props.insert("retry.backoff.max.ms".into(), "500".into());

    let ccfg = ConsumerConfig::new(&props)?;
    KafkaConsumer::new(ccfg, BytesDeserializer::new(), BytesDeserializer::new())
}

async fn consumer_task(
    consumer_id: usize,
    cfg: Arc<BenchConfig>,
    bench_start: Instant,
    counters: Arc<RoleCounters>,
    mut ready_barrier: Option<Arc<Barrier>>,
) {
    let tp = TopicPartition::new(cfg.topic.as_str(), 0);
    let expected_run_id = if cfg.embed_e2e() {
        Some(cfg.run_id)
    } else {
        None
    };
    let poll_timeout = Duration::from_millis(cfg.fetch_max_wait_ms.max(20));
    let mut backoff = Duration::from_millis(100);
    let max_backoff = Duration::from_secs(5);
    let mut e2e_buf: Vec<u64> = Vec::with_capacity(cfg.max_poll_records);

    'outer: loop {
        let mut consumer = match build_consumer(&cfg, consumer_id) {
            Ok(c) => c,
            Err(e) => {
                warn!("consumer {consumer_id}: init failed: {e}");
                counters.record_error();
                if let Some(b) = ready_barrier.take() {
                    let _ = b.wait().await;
                }
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                continue 'outer;
            }
        };

        if let Err(e) = consumer.assign(vec![tp.clone()]).await {
            warn!("consumer {consumer_id}: assign failed: {e}");
            counters.record_error();
            let _ = consumer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        let seek_res = match cfg.mode {
            BenchMode::Both => consumer.seek_to_end(std::slice::from_ref(&tp)).await,
            BenchMode::Consume => consumer.seek_to_beginning(std::slice::from_ref(&tp)).await,
            BenchMode::Produce => Ok(()),
        };
        if let Err(e) = seek_res {
            warn!("consumer {consumer_id}: seek failed: {e}");
            counters.record_error();
            let _ = consumer.close().await;
            sleep(backoff).await;
            backoff = (backoff * 2).min(max_backoff);
            counters.record_reconnect();
            continue 'outer;
        }

        // Force eager offset resolution before releasing the startup barrier in `both` mode.
        let initial_pos = match consumer.position(&tp).await {
            Ok(pos) => pos,
            Err(e) => {
                warn!("consumer {consumer_id}: initial position failed: {e}");
                counters.record_error();
                let _ = consumer.close().await;
                sleep(backoff).await;
                backoff = (backoff * 2).min(max_backoff);
                counters.record_reconnect();
                continue 'outer;
            }
        };

        let mut cached_end_offset: Option<i64> = if cfg.consume_loop {
            consumer
                .end_offsets(std::slice::from_ref(&tp))
                .await
                .ok()
                .and_then(|m| m.get(&tp).copied())
        } else {
            None
        };
        if cfg.mode == BenchMode::Consume && cached_end_offset == Some(initial_pos) {
            warn!(
                "consumer {consumer_id}: partition 0 is empty (offset={initial_pos}); waiting for writes"
            );
        } else {
            info!(
                "consumer {consumer_id}: assigned {}[0] at offset={initial_pos}",
                cfg.topic
            );
        }

        if let Some(b) = ready_barrier.take() {
            let _ = b.wait().await;
        }

        loop {
            let started_at = Instant::now();
            match consumer.poll(poll_timeout).await {
                Ok(records) => {
                    let poll_elapsed = started_at.elapsed();
                    backoff = Duration::from_millis(100);
                    let count = records.count() as u64;
                    if count > 0 {
                        let now_ns = bench_start.elapsed().as_nanos() as u64;
                        let mut total_bytes: u64 = 0;
                        e2e_buf.clear();

                        for rec in &records {
                            if let Some(k) = rec.key() {
                                total_bytes += k.len() as u64;
                            }
                            if let Some(v) = rec.value() {
                                total_bytes += v.len() as u64;
                                if let Some(run_id) = expected_run_id
                                    && let Some(sent_ns) = extract_e2e_sent_ns(v, run_id)
                                    && now_ns >= sent_ns
                                {
                                    e2e_buf.push(((now_ns - sent_ns) / 1_000).max(1));
                                }
                            }
                        }

                        counters.record_success(count, total_bytes, poll_elapsed);
                        counters.record_e2e_batch(&e2e_buf);
                    } else if cfg.consume_loop {
                        // Wrap back to earliest offset once we catch up to the partition end.
                        let pos = consumer.position(&tp).await.unwrap_or(0);
                        let end = match cached_end_offset {
                            Some(e) if pos < e => e,
                            _ => {
                                let fresh = consumer
                                    .end_offsets(std::slice::from_ref(&tp))
                                    .await
                                    .ok()
                                    .and_then(|m| m.get(&tp).copied())
                                    .unwrap_or(0);
                                cached_end_offset = Some(fresh);
                                fresh
                            }
                        };
                        if end > initial_pos
                            && pos >= end
                            && let Err(e) =
                                consumer.seek_to_beginning(std::slice::from_ref(&tp)).await
                        {
                            warn!("consumer {consumer_id}: wrap seek_to_beginning failed: {e}");
                            counters.record_error();
                        }
                    }
                }
                Err(e) => {
                    warn!("consumer {consumer_id}: poll error ({e}) -- recreating consumer");
                    counters.record_error();
                    counters.record_reconnect();
                    let _ = consumer.close().await;
                    sleep(backoff).await;
                    backoff = (backoff * 2).min(max_backoff);
                    continue 'outer;
                }
            }
        }
    }
}

// -- Reporter -----------------------------------------------------------------

fn print_header(cfg: &BenchConfig) {
    let show_e2e = cfg.embed_e2e();
    let rule = if show_e2e {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    } else {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    };

    eprintln!();
    eprintln!("{rule}");
    eprintln!(
        "  Kafka Single-Partition Benchmark (confluent-kafka)  |  mode={}  topic={}  producers={}  consumers={}  payload={}B  batch={}B  linger={}ms  RF={}  pipe={}  acks={}  comp={}",
        cfg.mode.as_str(),
        cfg.topic,
        if cfg.mode.runs_producer() {
            cfg.num_producers
        } else {
            0
        },
        if cfg.mode.runs_consumer() {
            cfg.num_consumers
        } else {
            0
        },
        cfg.payload_bytes,
        cfg.batch_bytes,
        cfg.linger_ms,
        cfg.replication_factor,
        cfg.pipeline_records,
        cfg.acks,
        cfg.compression,
    );
    eprintln!("{rule}");

    if show_e2e {
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            "elapsed",
            "role",
            "rec/sec",
            "MB/sec",
            "ops/sec",
            "errors",
            "reconn",
            "avg",
            "p50",
            "p99",
            "p99.9",
            "max",
            "e2e_avg",
            "e2e_p99"
        );
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            "--------",
            "-------",
            "----------",
            "----------",
            "----------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "--------",
            "---------",
            "---------"
        );
    } else {
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            "elapsed",
            "role",
            "rec/sec",
            "MB/sec",
            "ops/sec",
            "errors",
            "reconn",
            "avg",
            "p50",
            "p99",
            "p99.9",
            "max"
        );
        eprintln!(
            "  {:>8}  {:>7}  {:>10}  {:>10}  {:>10}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            "--------",
            "-------",
            "----------",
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
    }
}

fn report_tick(
    cfg: &BenchConfig,
    elapsed: Duration,
    interval_dur: Duration,
    produce_counters: &RoleCounters,
    consume_counters: &RoleCounters,
    cum_prod: &mut CumulativeStats,
    cum_cons: &mut CumulativeStats,
) {
    let show_e2e = cfg.embed_e2e();
    if cfg.mode.runs_producer() {
        let snap = produce_counters.snapshot_and_reset();
        cum_prod.add(&snap);
        print_interval_row(elapsed, interval_dur, "PRODUCE", &snap, show_e2e);
    }
    if cfg.mode.runs_consumer() {
        let snap = consume_counters.snapshot_and_reset();
        cum_cons.add(&snap);
        print_interval_row(elapsed, interval_dur, "CONSUME", &snap, show_e2e);
    }
}

fn print_interval_row(
    elapsed: Duration,
    interval_dur: Duration,
    role: &str,
    snap: &RoleSnapshot,
    show_e2e: bool,
) {
    let secs = interval_dur.as_secs_f64();
    let rec_s = if secs > 0.0 {
        snap.records as f64 / secs
    } else {
        0.0
    };
    let ops_s = if secs > 0.0 {
        snap.ops as f64 / secs
    } else {
        0.0
    };
    let mb_s = if secs > 0.0 {
        (snap.bytes as f64 / (1024.0 * 1024.0)) / secs
    } else {
        0.0
    };

    let (avg, p50, p99, p999, max) = format_hist_percentiles(&snap.latency_hist);

    if show_e2e {
        let (e2e_avg, e2e_p99) = match &snap.e2e_hist {
            Some(h) if !h.is_empty() => (
                format_us(h.mean() as u64),
                format_us(h.value_at_quantile(0.99)),
            ),
            _ => ("-".into(), "-".into()),
        };
        eprintln!(
            "  {:>7.1}s  {:>7}  {:>10.0}  {:>7.2} MB  {:>10.0}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>9}  {:>9}",
            elapsed.as_secs_f64(),
            role,
            rec_s,
            mb_s,
            ops_s,
            snap.errors,
            snap.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
            e2e_avg,
            e2e_p99,
        );
    } else {
        eprintln!(
            "  {:>7.1}s  {:>7}  {:>10.0}  {:>7.2} MB  {:>10.0}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}  {:>8}",
            elapsed.as_secs_f64(),
            role,
            rec_s,
            mb_s,
            ops_s,
            snap.errors,
            snap.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
    }
}

fn print_summary(
    cfg: &BenchConfig,
    elapsed: Duration,
    cum_prod: &CumulativeStats,
    cum_cons: &CumulativeStats,
) {
    let show_e2e = cfg.embed_e2e();
    let thin = if show_e2e {
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"
    } else {
        "────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"
    };
    let rule = if show_e2e {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    } else {
        "════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════════"
    };
    let secs = elapsed.as_secs_f64().max(1e-6);

    eprintln!("{thin}");
    if cfg.mode.runs_producer() {
        let (avg, p50, p99, p999, max) = format_hist_percentiles(&cum_prod.latency_hist);
        eprintln!(
            "  TOTAL PRODUCE  {:>10.0} rec/s  {:>7.2} MB/s  {:>10.0} ops/s  {} records  {} errors  {} reconn  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
            cum_prod.records as f64 / secs,
            (cum_prod.bytes as f64 / (1024.0 * 1024.0)) / secs,
            cum_prod.ops as f64 / secs,
            cum_prod.records,
            cum_prod.errors,
            cum_prod.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
    }
    if cfg.mode.runs_consumer() {
        let (avg, p50, p99, p999, max) = format_hist_percentiles(&cum_cons.latency_hist);
        eprintln!(
            "  TOTAL CONSUME  {:>10.0} rec/s  {:>7.2} MB/s  {:>10.0} poll/s  {} records  {} errors  {} reconn  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
            cum_cons.records as f64 / secs,
            (cum_cons.bytes as f64 / (1024.0 * 1024.0)) / secs,
            cum_cons.ops as f64 / secs,
            cum_cons.records,
            cum_cons.errors,
            cum_cons.reconnects,
            avg,
            p50,
            p99,
            p999,
            max,
        );
        if let Some(ref e2e) = cum_cons.e2e_hist
            && !e2e.is_empty()
        {
            let (e_avg, e_p50, e_p99, e_p999, e_max) = format_hist_percentiles(e2e);
            eprintln!(
                "  TOTAL E2E      produce->consume latency ({} samples)  |  avg {}  p50 {}  p99 {}  p99.9 {}  max {}",
                e2e.len(),
                e_avg,
                e_p50,
                e_p99,
                e_p999,
                e_max,
            );
        }
    }
    eprintln!("{rule}");
}

fn format_hist_percentiles(hist: &Histogram<u64>) -> (String, String, String, String, String) {
    if hist.is_empty() {
        ("-".into(), "-".into(), "-".into(), "-".into(), "-".into())
    } else {
        (
            format_us(hist.mean() as u64),
            format_us(hist.value_at_quantile(0.50)),
            format_us(hist.value_at_quantile(0.99)),
            format_us(hist.value_at_quantile(0.999)),
            format_us(hist.max()),
        )
    }
}

fn format_us(us: u64) -> String {
    if us == 0 {
        "-".into()
    } else if us < 1000 {
        format!("{us}us")
    } else if us < 1_000_000 {
        format!("{:.1}ms", us as f64 / 1000.0)
    } else {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    }
}
