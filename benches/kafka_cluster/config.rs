use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// 16-byte E2E timestamp header embedded at the start of each record's value:
//   [0..4]  = b"LSKB"
//   [4..8]  = run_id (big-endian u32)
//   [8..16] = monotonic sent_ns since benchmark start (big-endian u64)
const E2E_MAGIC: [u8; 4] = *b"LSKB";
const E2E_HEADER_LEN: usize = 16;

/// Percentile report period. `BENCH_REPORT_INTERVAL_SECS` overrides the 5s default.
pub(crate) fn report_interval() -> Duration {
    let secs = std::env::var("BENCH_REPORT_INTERVAL_SECS")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(5);
    Duration::from_secs(secs)
}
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
const DEFAULT_PARTITION_FETCH_MAX_BYTES: usize = 1024 * 1024; // 1 MiB (Kafka default)
const DEFAULT_FETCH_MIN_BYTES: usize = 1;
const DEFAULT_FETCH_MAX_WAIT_MS: u64 = 50;
const DEFAULT_MAX_POLL_RECORDS: usize = 4096;
const DEFAULT_NUM_TOPICS: usize = 1;
const DEFAULT_NUM_PARTITIONS: i32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BenchMode {
    Both,
    Produce,
    Consume,
}

impl BenchMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            BenchMode::Both => "both",
            BenchMode::Produce => "produce",
            BenchMode::Consume => "consume",
        }
    }

    pub(crate) fn runs_producer(self) -> bool {
        matches!(self, BenchMode::Both | BenchMode::Produce)
    }

    pub(crate) fn runs_consumer(self) -> bool {
        matches!(self, BenchMode::Both | BenchMode::Consume)
    }
}

#[derive(Clone)]
pub(crate) struct BenchConfig {
    pub(crate) bootstrap_servers: String,
    pub(crate) topic: String,
    pub(crate) num_topics: usize,
    pub(crate) num_partitions: i32,
    pub(crate) mode: BenchMode,
    pub(crate) duration: Option<Duration>,
    pub(crate) replication_factor: i16,
    pub(crate) payload_bytes: usize,
    pub(crate) num_producers: usize,
    pub(crate) num_consumers: usize,
    pub(crate) pipeline_records: usize,
    pub(crate) sticky_burst: usize,
    pub(crate) batch_bytes: usize,
    pub(crate) linger_ms: u64,
    pub(crate) max_in_flight_reqs: usize,
    pub(crate) enable_idempotence: bool,
    pub(crate) acks: String,
    pub(crate) compression: String,
    pub(crate) fetch_max_bytes: usize,
    pub(crate) partition_fetch_max_bytes: usize,
    pub(crate) fetch_min_bytes: usize,
    pub(crate) fetch_max_wait_ms: u64,
    pub(crate) max_poll_records: usize,
    pub(crate) recreate_topic: bool,
    pub(crate) delete_after: bool,
    pub(crate) consume_loop: bool,
    pub(crate) run_id: u32,
}

impl BenchConfig {
    pub(crate) fn from_env() -> Self {
        let bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_BOOTSTRAP_SERVERS.to_string());

        let topic = std::env::var("BENCH_TOPIC")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_TOPIC.to_string());

        let num_topics = std::env::var("BENCH_TOPICS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_NUM_TOPICS);

        let num_partitions = std::env::var("BENCH_PARTITIONS")
            .ok()
            .and_then(|s| s.parse::<i32>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(DEFAULT_NUM_PARTITIONS);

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

        // Batch-aligned sticky burst per partition (mirrors Kafka's UniformStickyPartitioner)
        // so high-partition runs fill full `batch.size` batches instead of 1-record micro-batches.
        let default_sticky_burst = if batch_bytes > 1 && payload_bytes > 0 {
            (batch_bytes / payload_bytes).max(1)
        } else {
            1
        };
        let sticky_burst = std::env::var("BENCH_STICKY_BURST")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(default_sticky_burst);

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

        let partition_fetch_max_bytes = std::env::var("BENCH_PARTITION_FETCH_MAX_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n >= 1024)
            .unwrap_or_else(|| DEFAULT_PARTITION_FETCH_MAX_BYTES.min(fetch_max_bytes));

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

        let default_idempotence = max_in_flight_reqs <= 5 && (acks == "all" || acks == "-1");
        let enable_idempotence = parse_bool_env("BENCH_ENABLE_IDEMPOTENCE", default_idempotence);

        let recreate_topic = parse_bool_env("BENCH_RECREATE_TOPIC", false);
        let delete_after = parse_bool_env("BENCH_DELETE_AFTER", false);
        let consume_loop = parse_bool_env("BENCH_CONSUME_LOOP", mode == BenchMode::Consume);

        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let run_id = ((now_nanos ^ (now_nanos >> 32)) as u32) ^ std::process::id();

        Self {
            bootstrap_servers,
            topic,
            num_topics,
            num_partitions,
            mode,
            duration,
            replication_factor,
            payload_bytes,
            num_producers,
            num_consumers,
            pipeline_records,
            sticky_burst,
            batch_bytes,
            linger_ms,
            max_in_flight_reqs,
            enable_idempotence,
            acks,
            compression,
            fetch_max_bytes,
            partition_fetch_max_bytes,
            fetch_min_bytes,
            fetch_max_wait_ms,
            max_poll_records,
            recreate_topic,
            delete_after,
            consume_loop,
            run_id,
        }
    }

    pub(crate) fn topic_names(&self) -> Vec<String> {
        if self.num_topics == 1 {
            vec![self.topic.clone()]
        } else {
            (0..self.num_topics)
                .map(|i| format!("{}-t{i:03}", self.topic))
                .collect()
        }
    }

    pub(crate) fn total_partitions(&self) -> usize {
        self.num_topics * (self.num_partitions as usize)
    }

    pub(crate) fn active_consumers(&self) -> usize {
        self.num_consumers.min(self.total_partitions()).max(1)
    }

    pub(crate) fn embed_e2e(&self) -> bool {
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

pub(crate) fn stamp_e2e_payload(template: &[u8], run_id: u32, bench_start: Instant) -> Vec<u8> {
    let mut buf = template.to_vec();
    if buf.len() >= E2E_HEADER_LEN {
        let sent_ns = bench_start.elapsed().as_nanos() as u64;
        buf[0..4].copy_from_slice(&E2E_MAGIC);
        buf[4..8].copy_from_slice(&run_id.to_be_bytes());
        buf[8..16].copy_from_slice(&sent_ns.to_be_bytes());
    }
    buf
}

pub(crate) fn extract_e2e_sent_ns(value: &[u8], expected_run_id: u32) -> Option<u64> {
    if value.len() < E2E_HEADER_LEN || value[0..4] != E2E_MAGIC {
        return None;
    }
    let tag = u32::from_be_bytes(value[4..8].try_into().unwrap());
    if tag != expected_run_id {
        return None;
    }
    Some(u64::from_be_bytes(value[8..16].try_into().unwrap()))
}

pub(crate) fn past_deadline(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|d| Instant::now() >= d)
}
