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
use std::time::{Duration, Instant};

use confluent_kafka::admin::{AdminClient, AdminClientConfig, NewTopic};
use log::{info, warn};
use tokio::sync::Barrier;
use tokio::time::sleep;

use crate::config::{BenchConfig, BenchMode, REPORT_INTERVAL};
use crate::reporting::{print_header, print_summary, report_tick};
use crate::stats::{CumulativeStats, RoleCounters};
use crate::workers::{consumer_task, producer_task};

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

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
