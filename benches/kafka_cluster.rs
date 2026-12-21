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

#[path = "kafka_cluster/config.rs"]
mod config;
#[path = "kafka_cluster/reporting.rs"]
mod reporting;
#[path = "kafka_cluster/stats.rs"]
mod stats;
#[path = "kafka_cluster/workers.rs"]
mod workers;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use confluent_kafka::admin::{AdminClient, AdminClientConfig, NewTopic};
use log::{info, warn};
use tokio::sync::Barrier;
use tokio::time::sleep;

use crate::config::{BenchConfig, BenchMode, report_interval};
use crate::reporting::{print_header, print_summary, report_tick};
use crate::stats::{CumulativeStats, PartitionProgress, ProgressCheck, RoleCounters};
use crate::workers::{consumer_task, producer_task};

/// Snapshot and print one interval on the blocking pool.
///
/// `report_tick` merges the histogram and writes the line synchronously. The
/// confluent-kafka sender is a Tokio task on this runtime, so doing that work
/// on a worker delays the in-flight delivery callback and shows up as a
/// multi-millisecond produce sample.
async fn report_off_runtime(
    cfg: Arc<BenchConfig>,
    elapsed: Duration,
    interval_dur: Duration,
    produce_counters: Arc<RoleCounters>,
    consume_counters: Arc<RoleCounters>,
    mut cum_prod: CumulativeStats,
    mut cum_cons: CumulativeStats,
) -> (CumulativeStats, CumulativeStats) {
    tokio::task::spawn_blocking(move || {
        report_tick(
            &cfg,
            elapsed,
            interval_dur,
            &produce_counters,
            &consume_counters,
            &mut cum_prod,
            &mut cum_cons,
        );
        (cum_prod, cum_cons)
    })
    .await
    .expect("percentile report")
}

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

// -- AdminClient Topic Setup --------------------------------------------------

async fn delete_all_topics(cfg: &BenchConfig, topics: &[String]) {
    let mut admin_props = HashMap::new();
    admin_props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    admin_props.insert("client.id".into(), "lake-stream-kafka-bench-admin".into());
    admin_props.insert("request.timeout.ms".into(), "60000".into());
    admin_props.insert("default.api.timeout.ms".into(), "120000".into());
    let admin = AdminClient::create(AdminClientConfig::new(&admin_props).expect("admin config"))
        .expect("create AdminClient");

    let t0 = Instant::now();
    for chunk in topics.chunks(10) {
        match admin
            .delete_topics_with_string_slice(chunk)
            .all()
            .get()
            .await
        {
            Ok(()) => {}
            Err(e) if e.is_unknown_topic_or_partition_error() => {}
            Err(e) => {
                warn!("[cleanup] delete_topics chunk returned: {e}");
            }
        }
    }
    info!(
        "[cleanup] Deleted {} topic(s) in {:.2}s",
        topics.len(),
        t0.elapsed().as_secs_f64()
    );
    admin.close().await;
}

async fn ensure_topics(cfg: &BenchConfig) {
    let topics = cfg.topic_names();
    let mut admin_props = HashMap::new();
    admin_props.insert("bootstrap.servers".into(), cfg.bootstrap_servers.clone());
    admin_props.insert("client.id".into(), "lake-stream-kafka-bench-admin".into());
    admin_props.insert("request.timeout.ms".into(), "60000".into());
    admin_props.insert("default.api.timeout.ms".into(), "120000".into());
    let admin = AdminClient::create(AdminClientConfig::new(&admin_props).expect("admin config"))
        .expect("create AdminClient");

    if cfg.recreate_topic {
        for chunk in topics.chunks(10) {
            match admin
                .delete_topics_with_string_slice(chunk)
                .all()
                .get()
                .await
            {
                Ok(()) => {}
                Err(e) if e.is_unknown_topic_or_partition_error() => {}
                Err(e) => {
                    warn!("[setup] delete_topics chunk returned: {e}");
                }
            }
        }
        sleep(Duration::from_millis(200)).await;
    }

    let t0 = Instant::now();
    let mut created = 0usize;
    let mut reused = 0usize;
    for chunk in topics.chunks(5) {
        let new_topics: Vec<NewTopic> = chunk
            .iter()
            .map(|name| {
                NewTopic::with_num_partitions_replication_factor(
                    name,
                    Some(cfg.num_partitions),
                    Some(cfg.replication_factor),
                )
            })
            .collect();
        match admin.create_topics(&new_topics).all().get().await {
            Ok(()) => created += chunk.len(),
            Err(e) if e.is_topic_exists_error() => reused += chunk.len(),
            Err(e) => {
                panic!("AdminClient create_topics failed: {e}");
            }
        }
    }
    info!(
        "[setup] Ready {} topic(s) × {} partition(s) = {} total partitions (RF={}, created={}, reused={}, elapsed={:.2}s)",
        topics.len(),
        cfg.num_partitions,
        cfg.total_partitions(),
        cfg.replication_factor,
        created,
        reused,
        t0.elapsed().as_secs_f64()
    );

    admin.close().await;
}

// -- Main ---------------------------------------------------------------------

fn main() -> std::process::ExitCode {
    let default_workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(4, 12))
        .unwrap_or(8);
    let worker_threads = std::env::var("BENCH_WORKER_THREADS")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(default_workers);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()
        .expect("build tokio runtime");

    rt.block_on(async_main(worker_threads))
}

async fn async_main(worker_threads: usize) -> std::process::ExitCode {
    lake_stream::telemetry::init_telemetry("kafka-cluster-bench", "info", "");

    let cfg = Arc::new(BenchConfig::from_env());

    // -- 1. Ensure topics & partitions via AdminClient ------------------------
    ensure_topics(&cfg).await;
    info!(
        "[setup] Bootstrap={} topics={}x{}p mode={} workers={} sticky_burst={} (confluent-kafka)",
        cfg.bootstrap_servers,
        cfg.num_topics,
        cfg.num_partitions,
        cfg.mode.as_str(),
        worker_threads,
        cfg.sticky_burst,
    );
    match cfg.duration {
        Some(d) => info!("[setup] Running for {}s", d.as_secs()),
        None => info!("[setup] Running indefinitely (BENCH_DURATION_SECS=0)"),
    }

    // -- 2. Shared counters (sharded per worker to eliminate Mutex contention) -
    let active_consumers = cfg.active_consumers();
    let produce_counters = Arc::new(RoleCounters::new(cfg.num_producers, false));
    let consume_counters = Arc::new(RoleCounters::new(active_consumers, cfg.embed_e2e()));
    let partitions = if cfg.mode == BenchMode::Both {
        cfg.total_partitions()
    } else {
        0
    };
    let progress: Arc<[PartitionProgress]> = (0..partitions)
        .map(|_| PartitionProgress::default())
        .collect();
    let mut checks: Vec<_> = (0..partitions).map(|_| ProgressCheck::default()).collect();
    let consumer_ready = if cfg.mode == BenchMode::Both {
        Some(Arc::new(Barrier::new(active_consumers + 1)))
    } else {
        None
    };

    // -- 3. Spawn KafkaConsumer tasks first -----------------------------------
    let bench_start = Instant::now();
    let mut consumer_handles = Vec::new();
    let mut producer_handles = Vec::new();

    if cfg.mode.runs_consumer() {
        for consumer_id in 0..active_consumers {
            let cfg = Arc::clone(&cfg);
            let progress = Arc::clone(&progress);
            let counters = Arc::clone(&consume_counters);
            let ready = consumer_ready.clone();
            consumer_handles.push(tokio::spawn(async move {
                consumer_task(consumer_id, cfg, bench_start, counters, progress, ready).await;
            }));
        }

        if let Some(ref barrier) = consumer_ready
            && tokio::time::timeout(Duration::from_secs(60), barrier.wait())
                .await
                .is_err()
        {
            warn!("consumers did not resolve their initial positions before startup");
            consume_counters.record_error();
        }
    }

    // Start benchmark clock after consumers have resolved their starting offset.
    let report_start = Instant::now();
    let deadline = cfg.duration.map(|d| report_start + d);

    // -- 4. Spawn KafkaProducer tasks -----------------------------------------
    if cfg.mode.runs_producer() {
        for producer_id in 0..cfg.num_producers {
            let cfg = Arc::clone(&cfg);
            let progress = Arc::clone(&progress);
            let counters = Arc::clone(&produce_counters);
            producer_handles.push(tokio::spawn(async move {
                producer_task(producer_id, cfg, bench_start, deadline, counters, progress).await;
            }));
        }
    }

    // -- 5. Periodic reporter (runs on main) ----------------------------------
    print_header(&cfg);
    let mut cum_prod = CumulativeStats::new(false);
    let mut cum_cons = CumulativeStats::new(cfg.embed_e2e());

    let report_every = report_interval();
    let mut last_tick = report_start;
    loop {
        let next_report = last_tick + report_every;
        let wake = deadline.map_or(next_report, |end| next_report.min(end));
        let wait = wake.saturating_duration_since(Instant::now());
        sleep(if progress.is_empty() {
            wait
        } else {
            wait.min(Duration::from_secs(1))
        })
        .await;
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(report_start);
        for (i, (check, counts)) in checks.iter_mut().zip(progress.iter()).enumerate() {
            let stalled = check.stalled;
            check.sample(counts, elapsed);
            if !stalled && check.stalled {
                warn!(
                    "consumer stalled with backlog for 10s on topic={} partition={}",
                    cfg.topic_names()[i / cfg.num_partitions as usize],
                    i % cfg.num_partitions as usize
                );
            }
        }
        if now < wake {
            continue;
        }
        (cum_prod, cum_cons) = report_off_runtime(
            Arc::clone(&cfg),
            elapsed,
            now.saturating_duration_since(last_tick),
            Arc::clone(&produce_counters),
            Arc::clone(&consume_counters),
            cum_prod,
            cum_cons,
        )
        .await;
        last_tick = now;
        if deadline.is_some_and(|end| now >= end) {
            break;
        }
    }

    // -- 6. Final summary & cleanup -------------------------------------------
    let elapsed = report_start.elapsed();
    let mut failed = cum_prod.errors != 0 || cum_cons.errors != 0;
    if cfg.mode == BenchMode::Both {
        let stalled = checks.iter().filter(|c| c.stalled).count();
        let peak_lag = checks.iter().map(|c| c.peak_lag).max().unwrap_or(0);
        let skipped: u64 = progress
            .iter()
            .map(|p| p.skipped.load(Ordering::Relaxed))
            .sum();
        let gaps: u64 = progress
            .iter()
            .map(|p| p.discontinuities.load(Ordering::Relaxed))
            .sum();
        eprintln!(
            "  LIVE CHECK stalled={stalled} discontinuities={gaps} skipped={skipped} peak_partition_lag={peak_lag}"
        );
        failed |= stalled != 0 || gaps != 0 || cum_prod.records == 0 || cum_cons.records == 0;
    }
    let cfg_summary = Arc::clone(&cfg);
    tokio::task::spawn_blocking(move || {
        print_summary(&cfg_summary, elapsed, &cum_prod, &cum_cons);
    })
    .await
    .expect("summary report");

    for h in consumer_handles {
        h.abort();
    }
    // Wait briefly for producers to finish flushing/closing cleanly before topic deletion
    // so background producer metadata retries cannot race with DeleteTopics.
    for h in producer_handles {
        let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
    }
    if cfg.delete_after {
        delete_all_topics(&cfg, &cfg.topic_names()).await;
    }
    lake_stream::telemetry::shutdown_telemetry();
    if failed {
        std::process::ExitCode::FAILURE
    } else {
        std::process::ExitCode::SUCCESS
    }
}
