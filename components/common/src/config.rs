use serde::{Deserialize, Serialize};
use std::net::Ipv4Addr;

use crate::schedule::ScheduleConfig;

/// Default timeout for establishing an RPC TCP connection (LAN, RTT < 10ms).
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 500;

/// Default timeout for a single RPC request-response round trip.
/// Covers EN-to-EN operations (sub-ms) with generous headroom.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 500;

/// Default timeout for SM-facing RPC requests that may involve MySQL transactions.
pub const DEFAULT_SM_REQUEST_TIMEOUT_MS: u64 = 2000;

/// Default timeout for replication quorum ACK (Primary waiting for Secondary watermarks).
pub const DEFAULT_REPLICATION_TIMEOUT_MS: u64 = 500;

/// Minimum valid extent capacity in bytes (4-byte record length prefix).
/// Capacities below this floor can never store even an empty record and
/// `capacity == 0` would be UB in `std::alloc::alloc`.
pub const MIN_EXTENT_CAPACITY_FLOOR: u32 = 4;

/// Default minimum extent capacity: 8 MiB (floor for adaptive sizing).
/// New streams start at this capacity and scale up on demand.
pub const DEFAULT_MIN_EXTENT_CAPACITY: u32 = 8 * 1024 * 1024;

/// Default maximum extent capacity: 256 MiB (ceiling for adaptive sizing).
/// Hot streams grow up to this capacity via doubling on extent-full.
pub const DEFAULT_MAX_EXTENT_CAPACITY: u32 = 256 * 1024 * 1024;

/// One MiB plus one 4 KiB block for the Kafka, entry and journal headers.
pub const DEFAULT_JOURNAL_MAX_BATCH_BYTES: usize = 1024 * 1024 + 4096;

/// Default growth factor for adaptive extent capacity scaling.
/// On extent-full, `next_extent_capacity = min(current * growth_factor, max)`.
/// Higher values (e.g. 8) reach steady-state faster with fewer extent transitions,
/// reducing tail latency from allocation/resize during ramp-up.
pub const DEFAULT_EXTENT_GROWTH_FACTOR: u8 = 2;

/// Default cache_extents: max extents to retain in memory per stream.
pub const DEFAULT_CACHE_EXTENTS: u16 = 4;

/// Maximum supported replication factor (RF is normally 1-3).
pub const MAX_REPLICATION_FACTOR: usize = 5;

/// Default interval (seconds) between system tick injections for idle-shrink.
pub const DEFAULT_IDLE_SHRINK_INTERVAL_SECS: u64 = 60;

/// Default threshold (seconds) before an under-utilized extent is shrunk.
/// If an extent hasn't reached 50% fill within this duration, a system tick
/// triggers seal-and-create with a smaller capacity.
pub const DEFAULT_IDLE_SHRINK_THRESHOLD_SECS: u64 = 300;

/// Default time-based flush interval (seconds) for non-empty S3 active extents.
/// Bounds the data-at-risk window (RPO) per `docs/design.md` (30-60s).
/// Set to 0 to disable time-based sealing.
pub const DEFAULT_FLUSH_INTERVAL_SECS: u64 = 60;

/// Default grace period (seconds) for draining in-flight and queued S3 flushes
/// during graceful ExtentNode shutdown (`SIGTERM`).
pub const DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECS: u64 = 30;
pub const DEFAULT_SHUTDOWN_ISOLATE_TIMEOUT_SECS: u64 = 10;

/// Default grace period (seconds) before a Primary ExtentNode reports a
/// quarantined/stalled minority Secondary (`RF >= 3`) to StreamManager for
/// proactive healing (`HealReplica`). Set to 0 to disable proactive healing.
pub const DEFAULT_SECONDARY_HEAL_GRACE_SECS: u64 = 5;

/// Default grace period (seconds) during which a Primary ExtentNode whose stream
/// entered `SealedOnly` backpressure (`deferred_successor` pending memory or S3
/// flush relief) returns `ErrorCode::ResourceExhausted` instead of escalating to
/// `ErrorCode::SealRequired` (`seal-and-new`). Set to 0 to escalate immediately.
pub const DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS: u64 = 10;

/// Consecutive S3 flush upload failures on an ExtentNode before marking the
/// node's S3 path impaired (immediately escalating backpressured streams to
/// `ErrorCode::SealRequired` and reporting `available_memory_bytes = 0` in
/// heartbeats so StreamManager prefers healthy nodes).
pub const DEFAULT_S3_FAILOVER_ERROR_THRESHOLD: u64 = 3;

/// Default TTL (seconds) for retaining flushed S3 extents in memory on idle streams.
/// Flushed extents older than this are evicted during periodic ticks even when
/// total extents <= `cache_extents`. Set to 0 to disable TTL-based memory eviction.
pub const DEFAULT_FLUSHED_CACHE_TTL_SECS: u64 = 300;

/// Default number of TCP connections per downstream secondary peer in `DownstreamPool`.
/// Streams are deterministically sharded by `stream_id % N` so every stream keeps
/// strict per-stream FIFO ordering while multi-stream replication scales across
/// multiple TCP flows (avoiding cloud VPC single-flow rate limits).
pub const DEFAULT_DOWNSTREAM_CONNS_PER_PEER: usize = 4;

/// Default maximum number of concurrent S3 extent flushes per ExtentNode.
pub const DEFAULT_S3_FLUSH_CONCURRENCY: usize = 4;

/// Default TCP/TLS connect timeout (seconds) for S3 HTTP requests (`CARBON-008`).
pub const DEFAULT_S3_CONNECT_TIMEOUT_SECS: u64 = 5;

/// Default socket read timeout (seconds) for S3 HTTP responses (`CARBON-008`).
pub const DEFAULT_S3_READ_TIMEOUT_SECS: u64 = 30;

/// Default per-attempt operation timeout (seconds) for S3 requests (`CARBON-008`).
pub const DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS: u64 = 60;

/// Default slow-operation threshold in microseconds for cold-path attribution.
pub const DEFAULT_SLOW_THRESHOLD_US: u64 = 1_000;

/// Default runtime statistics collection level (`"standard"`).
pub const DEFAULT_STATS_LEVEL: &str = "standard";

/// Default interval (seconds) between OTLP metrics exports.
pub const DEFAULT_METRICS_EXPORT_INTERVAL_SECS: u64 = 5;

/// Default metadata retention TTL (seconds) for expired `Flushed` (and Memory-class `Sealed`)
/// extents (`0` = disabled; set slightly below S3 bucket lifecycle TTL in production).
pub const DEFAULT_METADATA_RETENTION_SECS: u64 = 0;

/// Default interval (seconds) between StreamManager leader metadata retention GC passes.
pub const DEFAULT_METADATA_GC_INTERVAL_SECS: u64 = 60;

/// Default maximum number of expired extent rows pruned per StreamManager GC pass.
pub const DEFAULT_METADATA_GC_BATCH_SIZE: u32 = 1000;

/// Default expiration window (ms) for idle per-stream idempotent producer state (7 days,
/// matching Apache Kafka's `producer.id.expiration.ms`).
pub const DEFAULT_PRODUCER_ID_EXPIRATION_MS: u64 = 7 * 24 * 60 * 60 * 1000;

/// Default internal SM-to-SM peer / Raft port.
pub const DEFAULT_SM_RAFT_PORT: u16 = 9802;

/// Default OpenRaft heartbeat interval in milliseconds.
pub const DEFAULT_RAFT_HEARTBEAT_INTERVAL_MS: u64 = 150;

/// Default OpenRaft minimum election timeout in milliseconds.
pub const DEFAULT_RAFT_ELECTION_TIMEOUT_MIN_MS: u64 = 450;

/// Default OpenRaft maximum election timeout in milliseconds.
pub const DEFAULT_RAFT_ELECTION_TIMEOUT_MAX_MS: u64 = 900;

/// Default OpenRaft log threshold before triggering a compaction snapshot.
pub const DEFAULT_RAFT_SNAPSHOT_LOGS_THRESHOLD: u64 = 10_000;

/// Metadata storage backend selected by `StreamManager`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MetadataBackendKind {
    /// External MySQL / OceanBase (MySQL-compatible mode) database.
    #[default]
    Mysql,
    /// Embedded OpenRaft consensus backed by RocksDB.
    Raft,
}

impl MetadataBackendKind {
    fn from_env_str(val: &str) -> Self {
        match val.trim().to_ascii_lowercase().as_str() {
            "raft" => Self::Raft,
            _ => Self::Mysql,
        }
    }
}

/// Static peer entry for bootstrapping an embedded Raft `StreamManager` cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftPeerConfig {
    /// Unique non-zero Raft voter node ID (`>= 1`).
    pub node_id: u64,
    /// Internal SM-to-SM peer / Raft TCP address (`host:raft_port`).
    pub raft_addr: String,
    /// Public client / ExtentNode RPC address (`host:port`).
    #[serde(default)]
    pub rpc_addr: String,
}

/// RocksDB internal `LOG` verbosity level.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RocksDbLogLevel {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    Fatal,
    Header,
}

/// RocksDB statistics collection granularity (maps to `rocksdb::statistics::StatsLevel`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RocksDbStatsLevel {
    DisableAll,
    ExceptHistogramOrTimers,
    ExceptTimers,
    #[default]
    ExceptDetailedTimers,
    ExceptTimeForMutex,
    All,
}

/// RocksDB SST compression algorithm (restricted to codecs compiled into the workspace).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RocksDbCompression {
    None,
    #[default]
    Lz4,
    Zstd,
}

/// Tuning configuration for `StreamManager`'s embedded RocksDB metadata store
/// (used when `metadata_backend = "raft"`).
///
/// Defaults are sized for LakeStream's 14-CF embedded Raft+RocksDB layout inside
/// a 2-CPU / 4 GiB `StreamManager` pod handling 40,000+ streams, synchronous WAL
/// appends, and point + prefix-scan metadata queries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RocksDbConfig {
    // ── Memtable & write buffer budget ──
    /// Per-CF memtable size in bytes for domain/index CFs. Default: 16 MiB.
    pub write_buffer_size_bytes: usize,
    /// Memtable size in bytes for the high-churn `raft_logs` CF. Default: 32 MiB.
    pub raft_log_write_buffer_size_bytes: usize,
    /// Maximum number of memtables (active + immutable) per CF. Default: 3.
    pub max_write_buffer_number: i32,
    /// Minimum immutable memtables merged before flushing to L0. Default: 1.
    pub min_write_buffer_number_to_merge: i32,
    /// Hard total memtable RAM cap across all 14 CFs (`0` = disabled). Default: 256 MiB.
    pub db_write_buffer_size_bytes: usize,

    // ── Shared block cache & SST read tuning ──
    /// Shared LRU block cache size across all 14 CFs (`0` = disabled). Default: 256 MiB.
    pub block_cache_size_bytes: usize,
    /// Uncompressed SST data block size in bytes. Default: 16 KiB.
    pub block_size_bytes: usize,
    /// Bloom filter bits per key (`<= 0.0` disables). Default: 10.0 (~1% FP rate).
    pub bloom_filter_bits_per_key: f64,
    /// Cache SST index and filter blocks in the shared block cache. Default: true.
    pub cache_index_and_filter_blocks: bool,
    /// Pin L0 filter and index blocks in the shared block cache. Default: true.
    pub pin_l0_filter_and_index_blocks_in_cache: bool,

    // ── Compaction, compression & I/O smoothing ──
    /// Compression for L0..L(n-1) SST files (`none`, `lz4`, `zstd`). Default: `lz4`.
    pub compression: RocksDbCompression,
    /// Compression for the bottommost SST level (`none`, `lz4`, `zstd`). Default: `zstd`.
    pub bottommost_compression: RocksDbCompression,
    /// Maximum concurrent background flush + compaction jobs. Default: 4.
    pub max_background_jobs: i32,
    /// Maximum open SST file descriptors (`-1` = unlimited). Default: 512.
    pub max_open_files: i32,
    /// Number of L0 files triggering compaction. Default: 4.
    pub level_zero_file_num_compaction_trigger: i32,
    /// Target L1 SST file size in bytes. Default: 32 MiB.
    pub target_file_size_base_bytes: u64,
    /// Total L1 base size in bytes. Default: 128 MiB.
    pub max_bytes_for_level_base_bytes: u64,
    /// Maximum total WAL size in bytes before forcing idle CF flushes (`0` = auto). Default: 256 MiB.
    pub max_total_wal_size_bytes: u64,
    /// Incremental OS page-cache writeback granularity for SST files (`0` = disabled). Default: 1 MiB.
    pub bytes_per_sync: u64,
    /// Incremental OS page-cache writeback granularity for WAL files (`0` = disabled). Default: 0.
    pub wal_bytes_per_sync: u64,

    // ── Logging & log rotation ──
    /// RocksDB internal `LOG` verbosity (`debug`, `info`, `warn`, `error`, `fatal`, `header`).
    /// Default: `info`.
    pub log_level: RocksDbLogLevel,
    /// Optional directory for RocksDB `LOG` files (empty uses `raft_data_dir`).
    pub db_log_dir: String,
    /// Maximum size in bytes of each RocksDB `LOG` file before rotation (`0` = unbounded). Default: 16 MiB.
    pub max_log_file_size_bytes: usize,
    /// Maximum number of rotated RocksDB `LOG` files to retain. Default: 5.
    pub keep_log_file_num: usize,
    /// Time-based `LOG` rotation interval in seconds (`0` = disabled). Default: 0.
    pub log_file_time_to_roll_secs: usize,

    // ── Statistics ──
    /// Enable RocksDB statistics collection (also exports `sm_rocksdb_*` on `/metrics` & OTLP).
    /// Default: true.
    pub enable_statistics: bool,
    /// Statistics granularity when `enable_statistics = true`. Default: `except_detailed_timers`.
    pub stats_level: RocksDbStatsLevel,
    /// Periodic interval (seconds) to dump RocksDB stats to `LOG` (`0` = disabled). Default: 600.
    pub stats_dump_period_sec: u32,
    /// Periodic interval (seconds) to persist RocksDB stats into hidden CF (`0` = disabled). Default: 0.
    pub stats_persist_period_sec: u32,
}

impl Default for RocksDbConfig {
    fn default() -> Self {
        Self {
            write_buffer_size_bytes: 16 * 1024 * 1024,
            raft_log_write_buffer_size_bytes: 32 * 1024 * 1024,
            max_write_buffer_number: 3,
            min_write_buffer_number_to_merge: 1,
            db_write_buffer_size_bytes: 256 * 1024 * 1024,
            block_cache_size_bytes: 256 * 1024 * 1024,
            block_size_bytes: 16 * 1024,
            bloom_filter_bits_per_key: 10.0,
            cache_index_and_filter_blocks: true,
            pin_l0_filter_and_index_blocks_in_cache: true,
            compression: RocksDbCompression::Lz4,
            bottommost_compression: RocksDbCompression::Zstd,
            max_background_jobs: 4,
            max_open_files: 512,
            level_zero_file_num_compaction_trigger: 4,
            target_file_size_base_bytes: 32 * 1024 * 1024,
            max_bytes_for_level_base_bytes: 128 * 1024 * 1024,
            max_total_wal_size_bytes: 256 * 1024 * 1024,
            bytes_per_sync: 1024 * 1024,
            wal_bytes_per_sync: 0,
            log_level: RocksDbLogLevel::Info,
            db_log_dir: String::new(),
            max_log_file_size_bytes: 16 * 1024 * 1024,
            keep_log_file_num: 5,
            log_file_time_to_roll_secs: 0,
            enable_statistics: true,
            stats_level: RocksDbStatsLevel::ExceptDetailedTimers,
            stats_dump_period_sec: 600,
            stats_persist_period_sec: 0,
        }
    }
}

impl RocksDbConfig {
    /// Validate RocksDB tuning bounds before opening the database.
    pub fn validate(&self) -> Result<(), String> {
        if self.write_buffer_size_bytes == 0 {
            return Err("rocksdb.write_buffer_size_bytes must be > 0".to_string());
        }
        if self.raft_log_write_buffer_size_bytes == 0 {
            return Err("rocksdb.raft_log_write_buffer_size_bytes must be > 0".to_string());
        }
        if self.max_write_buffer_number < 1 {
            return Err("rocksdb.max_write_buffer_number must be >= 1".to_string());
        }
        if self.min_write_buffer_number_to_merge < 1
            || self.min_write_buffer_number_to_merge > self.max_write_buffer_number
        {
            return Err(format!(
                "rocksdb.min_write_buffer_number_to_merge ({}) must be in 1..={}",
                self.min_write_buffer_number_to_merge, self.max_write_buffer_number
            ));
        }
        if self.block_size_bytes == 0 {
            return Err("rocksdb.block_size_bytes must be > 0".to_string());
        }
        if self.bloom_filter_bits_per_key.is_nan() || self.bloom_filter_bits_per_key < 0.0 {
            return Err("rocksdb.bloom_filter_bits_per_key must be >= 0.0".to_string());
        }
        if self.max_background_jobs < 1 {
            return Err("rocksdb.max_background_jobs must be >= 1".to_string());
        }
        if self.level_zero_file_num_compaction_trigger < 1 {
            return Err("rocksdb.level_zero_file_num_compaction_trigger must be >= 1".to_string());
        }
        if self.target_file_size_base_bytes == 0 {
            return Err("rocksdb.target_file_size_base_bytes must be > 0".to_string());
        }
        if self.max_bytes_for_level_base_bytes == 0 {
            return Err("rocksdb.max_bytes_for_level_base_bytes must be > 0".to_string());
        }
        if self.keep_log_file_num == 0 {
            return Err("rocksdb.keep_log_file_num must be >= 1".to_string());
        }
        Ok(())
    }
}

/// Base server configuration (shared fields).
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    /// Address to listen on, e.g. "0.0.0.0:9801".
    pub listen_addr: String,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_addr: "0.0.0.0:9801".to_string(),
        }
    }
}

/// Configuration for an ExtentNode process.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct ExtentNodeConfig {
    /// Unique node identifier for registration with StreamManager.
    /// If empty, defaults to the advertise address (`{advertise_ip}:{port}`).
    pub node_id: String,
    /// Availability zone where this ExtentNode runs (e.g. `"ap-guangzhou-3"`,
    /// `"us-east-1a"`). Sent to StreamManager on `Connect` so replica sets
    /// spread across distinct AZs to survive zone-level power/network outages.
    /// Defaults to `""` (unspecified).
    pub availability_zone: String,
    /// Placement group / rack identifier within the availability zone (e.g.
    /// `"pg-rack-1"`). Sent to StreamManager on `Connect` so replica sets
    /// spread across distinct placement groups / racks to mitigate switch/PDU
    /// outages. Defaults to `""` (unspecified).
    pub placement_group: String,
    /// IP to bind the TCP listener on. Defaults to `0.0.0.0` (all interfaces).
    pub bind_ip: String,
    /// Port to listen on. Defaults to 9801.
    pub port: u16,
    /// IP advertised to StreamManager and other nodes for inbound connections.
    /// If empty and `bind_ip` is `0.0.0.0`, auto-detects the primary non-loopback
    /// interface IP. Set explicitly in multi-homed environments.
    pub advertise_ip: String,
    /// StreamManager address(es) for registration and heartbeat.
    /// The EN tries each address in round-robin order on connection failure.
    pub stream_manager_addrs: Vec<String>,
    /// Heartbeat interval in milliseconds. StreamManager uses 1.5x as dead-node timeout.
    pub heartbeat_interval_ms: u32,
    /// Timeout (ms) for replication quorum ACK. PendingAcks older than this are
    /// expired with an error to the client. Defaults to 500ms.
    pub replication_timeout_ms: u64,
    /// Timeout (ms) for establishing an RPC TCP connection. Defaults to 500ms.
    pub connect_timeout_ms: u64,
    /// Timeout (ms) for SM-facing RPC request-response round trips. Defaults to 2000ms.
    pub request_timeout_ms: u64,
    /// CPU core IDs for worker threads. Each worker runs its own single-threaded
    /// tokio runtime pinned to the specified core. One worker per core ID.
    ///
    /// Examples (TOML):
    ///   `worker_cores = [1, 2, 3]`     — 3 workers pinned to cores 1, 2, 3
    ///   `worker_cores = [4, 5, 6, 7]`  — 4 workers pinned to cores 4-7
    ///   `worker_cores = []`            — auto-detect: cores 1..num_cpus
    pub worker_cores: Vec<usize>,

    /// Unified object store URL for flushed extent storage.
    ///
    /// Supported schemes:
    /// - `s3://<bucket>` (AWS S3, Tencent COS, MinIO, S3-compatible)
    /// - `gs://<bucket>` (Google Cloud Storage)
    /// - `az://<container>` or `abfs://<container>` (Azure Blob Storage)
    /// - `file://<directory>` (local filesystem)
    /// - `memory://` (in-memory store for hermetic tests)
    ///
    /// When empty, falls back to `s3://{s3_bucket}` if `s3_bucket` is non-empty
    /// (empty `object_store_url` and empty `s3_bucket` disables object-store flush).
    pub object_store_url: String,

    /// Legacy S3 bucket name for flushed extent storage (shorthand for
    /// `object_store_url = "s3://{s3_bucket}"`). Defaults to empty.
    pub s3_bucket: String,

    /// Optional explicit S3 endpoint URL (overrides `AWS_ENDPOINT_URL_S3` /
    /// `AWS_ENDPOINT_URL` / `AWS_ENDPOINT` env vars when non-empty).
    pub s3_endpoint: String,

    /// Optional explicit S3 region (overrides `AWS_REGION` / `AWS_DEFAULT_REGION`
    /// env vars when non-empty).
    pub s3_region: String,

    /// Use path-style S3 addressing (s3.amazonaws.com/bucket/key instead of
    /// bucket.s3.amazonaws.com/key). Set to true for AWS S3; false for COS and
    /// most other S3-compatible services that require virtual-hosted style.
    /// Defaults to false.
    pub s3_path_style: bool,

    /// S3 key namespace prefix. All S3 objects for this node are stored under
    /// `{s3_namespace}/data/{stream_id}/...`. Allows multiple deployments to
    /// share a bucket. Defaults to "default".
    pub s3_namespace: String,

    /// Compression algorithm for S3 extent files. Applied per-chunk (64 records)
    /// for random-access reads. Valid values: "none", "zstd", "lz4".
    /// Defaults to "none".
    pub s3_compression: String,

    /// Multipart upload threshold in bytes. Objects larger than this use S3
    /// multipart upload for parallel part uploads. Defaults to 64 MiB.
    pub s3_multipart_threshold: usize,

    /// Part size in bytes for multipart uploads. AWS minimum is 5 MiB.
    /// Defaults to 8 MiB.
    pub s3_multipart_part_size: usize,

    /// Maximum number of concurrent part uploads during multipart upload.
    /// Defaults to 8.
    pub s3_multipart_concurrency: usize,

    /// Maximum number of concurrent sealed extent flushes to S3.
    /// Defaults to 4 so multiple active streams encode and upload concurrently.
    pub s3_flush_concurrency: usize,

    /// Connect timeout (seconds) for S3 HTTP requests. Defaults to 5s (`CARBON-008`).
    pub s3_connect_timeout_secs: u64,

    /// Socket read timeout (seconds) for S3 HTTP responses. Defaults to 30s (`CARBON-008`).
    pub s3_read_timeout_secs: u64,

    /// Per-attempt timeout (seconds) for S3 operations (`PUT`/`HEAD`/`GET`). Defaults to 60s (`CARBON-008`).
    pub s3_operation_attempt_timeout_secs: u64,

    /// Optional StreamManager HTTP health addresses (e.g. `["stream-manager:9810"]`)
    /// queried by ExtentNode's `/readyz` probe (`/cluster/drain-safe`) to gate
    /// Kubernetes rolling updates while any S3 extent has only a single in-memory copy (`CARBON-009`).
    pub stream_manager_health_addrs: Vec<String>,

    /// Number of sharded TCP replication connections maintained per secondary
    /// peer in `DownstreamPool` (`stream_id % N`). Preserves strict per-stream
    /// FIFO ordering while scaling multi-stream replication beyond single-flow
    /// TCP limits. Defaults to 4.
    pub downstream_conns_per_peer: usize,

    /// Hard node-level arena memory budget in bytes (`0` = unlimited).
    /// When set, new extent allocations that would exceed this budget are
    /// rejected with backpressure rather than triggering kernel direct reclaim
    /// or OOM kills.
    pub max_memory_bytes: u64,

    /// Maximum age (seconds) of a non-empty S3 active extent before a time-based
    /// seal + S3 flush is triggered (`0` = disabled). Defaults to 60s.
    pub flush_interval_secs: u64,

    /// Threshold (seconds) before an under-utilized extent is shrunk. Defaults to 300s.
    pub idle_shrink_threshold_secs: u64,

    /// Maximum grace period (seconds) to drain in-flight and queued S3 flushes
    /// on graceful shutdown (`SIGTERM`). Defaults to 30s.
    pub shutdown_flush_timeout_secs: u64,

    /// Maximum grace period (seconds) for self-isolation (`IsolateNode` RPC) on
    /// graceful shutdown (`SIGTERM`) before closing TCP ingress (`0` = disabled).
    /// Defaults to 10s.
    pub shutdown_isolate_timeout_secs: u64,

    /// Grace period (seconds) before a Primary ExtentNode proactively reports a
    /// stalled/quarantined minority Secondary (`RF >= 3`) to StreamManager via
    /// `HealReplica` (`0` = disabled). Defaults to 5s.
    pub secondary_heal_grace_secs: u64,

    /// Grace period (seconds) during which a Primary ExtentNode with a pending
    /// `deferred_successor` returns `ErrorCode::ResourceExhausted` instead of
    /// escalating to `ErrorCode::SealRequired` (`0` = escalate immediately).
    /// Defaults to 10s.
    pub backpressure_failover_grace_secs: u64,

    /// TTL (seconds) for retaining flushed S3 extents in memory on idle streams
    /// (`0` = disabled; only `cache_extents` count eviction applies). Defaults to 300s.
    pub flushed_cache_ttl_secs: u64,

    /// Optional OpenTelemetry OTLP/HTTP traces endpoint (e.g. GreptimeDB at
    /// `http://127.0.0.1:4000/v1/otlp/v1/traces`). Empty disables OTLP export
    /// unless overridden by `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`.
    pub otlp_endpoint: String,

    /// Optional Prometheus HTTP scrape port (`0` = disabled, e.g. `9811` serves
    /// `GET /metrics` on `{bind_ip}:{metrics_port}`).
    pub metrics_port: u16,

    /// Optional OpenTelemetry OTLP/HTTP metrics endpoint (e.g. GreptimeDB at
    /// `http://127.0.0.1:4000/v1/otlp/v1/metrics`). Empty disables OTLP metrics
    /// push unless overridden by `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`.
    pub otlp_metrics_endpoint: String,

    /// Interval (seconds) between OTLP metrics exports. Defaults to 5s.
    pub metrics_export_interval_secs: u64,

    /// Expiration window (ms) for idle per-stream idempotent producer state. Defaults to 7 days.
    pub producer_id_expiration_ms: u64,

    /// Runtime statistics collection level (`disable_all`, `tickers_only`, `standard`, `detailed`).
    /// Defaults to `"standard"`.
    pub stats_level: String,

    /// Threshold (microseconds) above which slow append events are recorded with
    /// `(stream_id, epoch, phase, duration_us)` in the cold-path slow-event ring (`0` = disabled).
    /// Defaults to `1000` (1 ms).
    pub slow_append_threshold_us: u64,

    /// Optional local block device (e.g. `/dev/nvme1n1`) or preallocated file path
    /// for the `StorageClass::JournalS3` circular ring-buffer journal (`""` = disabled).
    pub journal_path: String,

    /// Size in bytes for a file-backed local journal (`10 GiB` default; `0` uses the
    /// full size of an existing block device or file).
    pub journal_size_bytes: u64,

    /// Maximum concurrent in-flight `io_uring` `WriteFixed` operations (default: `64`).
    pub journal_io_depth: usize,

    /// Maximum 4 KiB-aligned group-commit batch buffer size in bytes (default: `1028 KiB`).
    pub journal_max_batch_bytes: usize,

    /// Use `O_DIRECT` for the local journal (default: `true`; auto-falls back on `tmpfs`).
    pub journal_direct_io: bool,

    /// Cloud vendor for IMDS host-spec detection (`"aws"`, `"gcp"`, `"azure"`,
    /// `"aliyun"`, `"tencentcloud"`). Empty (default) skips IMDS detection.
    pub cloud_vendor: String,

    /// Sustainable NIC bandwidth in bytes/s reported to StreamManager for
    /// heterogeneous spot-instance scheduling (`0` = auto-detect from Linux
    /// `/sys/class/net/*/speed`).
    pub nic_bandwidth_bytes_per_sec: u64,

    /// Optional explicit per-node sustainable write-ingest budget in bytes/s
    /// for ScheduleController (`0` = derive from NIC bandwidth or SM default).
    pub schedule_ingest_bytes_per_sec: u64,

    /// Optional explicit per-node sustainable outbound budget in bytes/s
    /// for ScheduleController (`0` = derive from NIC bandwidth or SM default).
    pub schedule_outbound_bytes_per_sec: u64,
}

impl Default for ExtentNodeConfig {
    fn default() -> Self {
        Self {
            node_id: String::new(),
            availability_zone: String::new(),
            placement_group: String::new(),
            bind_ip: "0.0.0.0".to_string(),
            port: 9801,
            advertise_ip: String::new(),
            stream_manager_addrs: vec!["127.0.0.1:9800".to_string()],
            heartbeat_interval_ms: 5000,
            replication_timeout_ms: DEFAULT_REPLICATION_TIMEOUT_MS,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            request_timeout_ms: DEFAULT_SM_REQUEST_TIMEOUT_MS,
            worker_cores: Vec::new(),
            object_store_url: String::new(),
            s3_bucket: String::new(),
            s3_endpoint: String::new(),
            s3_region: String::new(),
            s3_path_style: false,
            s3_namespace: "default".to_string(),
            s3_compression: "none".to_string(),
            s3_multipart_threshold: 64 * 1024 * 1024,
            s3_multipart_part_size: 8 * 1024 * 1024,
            s3_multipart_concurrency: 8,
            s3_flush_concurrency: DEFAULT_S3_FLUSH_CONCURRENCY,
            s3_connect_timeout_secs: DEFAULT_S3_CONNECT_TIMEOUT_SECS,
            s3_read_timeout_secs: DEFAULT_S3_READ_TIMEOUT_SECS,
            s3_operation_attempt_timeout_secs: DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS,
            stream_manager_health_addrs: Vec::new(),
            downstream_conns_per_peer: DEFAULT_DOWNSTREAM_CONNS_PER_PEER,
            max_memory_bytes: 0,
            flush_interval_secs: DEFAULT_FLUSH_INTERVAL_SECS,
            idle_shrink_threshold_secs: DEFAULT_IDLE_SHRINK_THRESHOLD_SECS,
            shutdown_flush_timeout_secs: DEFAULT_SHUTDOWN_FLUSH_TIMEOUT_SECS,
            shutdown_isolate_timeout_secs: DEFAULT_SHUTDOWN_ISOLATE_TIMEOUT_SECS,
            secondary_heal_grace_secs: DEFAULT_SECONDARY_HEAL_GRACE_SECS,
            backpressure_failover_grace_secs: DEFAULT_BACKPRESSURE_FAILOVER_GRACE_SECS,
            flushed_cache_ttl_secs: DEFAULT_FLUSHED_CACHE_TTL_SECS,
            otlp_endpoint: String::new(),
            metrics_port: 0,
            otlp_metrics_endpoint: String::new(),
            metrics_export_interval_secs: DEFAULT_METRICS_EXPORT_INTERVAL_SECS,
            producer_id_expiration_ms: DEFAULT_PRODUCER_ID_EXPIRATION_MS,
            stats_level: DEFAULT_STATS_LEVEL.to_string(),
            slow_append_threshold_us: DEFAULT_SLOW_THRESHOLD_US,
            journal_path: String::new(),
            journal_size_bytes: 10 * 1024 * 1024 * 1024,
            journal_io_depth: 64,
            journal_max_batch_bytes: DEFAULT_JOURNAL_MAX_BATCH_BYTES,
            journal_direct_io: true,
            cloud_vendor: String::new(),
            nic_bandwidth_bytes_per_sec: 0,
            schedule_ingest_bytes_per_sec: 0,
            schedule_outbound_bytes_per_sec: 0,
        }
    }
}

impl ExtentNodeConfig {
    /// The address to bind the TCP listener on: `{bind_ip}:{port}`.
    pub fn listen_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.port)
    }

    /// The address advertised to other nodes: `{resolved_ip}:{port}`.
    ///
    /// Resolution order:
    /// 1. `advertise_ip` if explicitly configured.
    /// 2. `bind_ip` if it's a usable address (not `0.0.0.0`).
    /// 3. Auto-detected local IP (primary non-loopback interface).
    /// 4. Falls back to `bind_ip` if auto-detection fails.
    pub fn advertise_addr(&self) -> String {
        let ip = resolve_advertise_ip(&self.bind_ip, &self.advertise_ip);
        format!("{ip}:{}", self.port)
    }
}

/// Configuration for a StreamManager process.
#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct StreamManagerConfig {
    pub schedule: ScheduleConfig,
    /// IP to bind the TCP listener on. Defaults to `0.0.0.0` (all interfaces).
    pub bind_ip: String,
    /// Port to listen on. Defaults to 9800.
    pub port: u16,
    /// IP advertised to other SM instances for leadership identification.
    /// If empty and `bind_ip` is `0.0.0.0`, auto-detects the primary non-loopback
    /// interface IP. Set explicitly in multi-homed environments.
    pub advertise_ip: String,
    /// MySQL host.
    pub mysql_host: String,
    /// MySQL port.
    pub mysql_port: u16,
    /// MySQL username.
    pub mysql_username: String,
    /// MySQL password.
    pub mysql_password: String,
    /// MySQL database name.
    pub mysql_database: String,
    /// Maximum MySQL connection pool size. Defaults to 32.
    pub mysql_max_connections: u32,
    /// Periodic reconciliation interval (ms) for `ControllerManager` (node liveness
    /// expiry, stream failover, drain reconciliation, and transition sweeps).
    pub controller_interval_ms: u32,
    /// Timeout (ms) for establishing an RPC TCP connection to ExtentNodes. Defaults to 500ms.
    pub connect_timeout_ms: u64,
    /// Timeout (ms) for RPC request-response round trips to ExtentNodes. Defaults to 2000ms.
    pub request_timeout_ms: u64,
    /// Leadership lease duration in seconds. Only the lease holder runs
    /// `ControllerManager` (liveness, failover, drain, and GC controllers).
    /// Defaults to 10s (renewed every controller tick).
    pub leadership_lease_duration_secs: u32,
    /// Threshold in milliseconds before SM considers a sealed extent "stale" and
    /// delegates S3 upload to a secondary (disaster recovery). Default: 300 000 ms (5 min).
    #[serde(default = "default_flush_staleness_threshold_ms")]
    pub flush_staleness_threshold_ms: u32,
    /// Optional OpenTelemetry OTLP/HTTP traces endpoint (e.g. GreptimeDB at
    /// `http://127.0.0.1:4000/v1/otlp/v1/traces`). Empty disables OTLP export
    /// unless overridden by `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`.
    pub otlp_endpoint: String,
    /// Optional HTTP health, Prometheus `/metrics`, & cluster drain-safety port
    /// (`0` = disabled; e.g. `9810` serves `GET /healthz`, `GET /readyz`,
    /// `GET /metrics`, and `GET /cluster/drain-safe` on `{bind_ip}:{health_port}`).
    pub health_port: u16,
    /// Optional OpenTelemetry OTLP/HTTP metrics endpoint (e.g. GreptimeDB at
    /// `http://127.0.0.1:4000/v1/otlp/v1/metrics`). Empty disables OTLP metrics
    /// push unless overridden by `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` or
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`.
    pub otlp_metrics_endpoint: String,
    /// Interval (seconds) between StreamManager OTLP metrics exports. Defaults to 5s.
    pub metrics_export_interval_secs: u64,
    /// Metadata retention TTL in seconds (`0` = disabled). Leader GC prunes
    /// contiguous-prefix `Flushed` extents (and `StorageClass::Memory` `Sealed`
    /// extents) older than this threshold, advances `stream.trim_offset`, and
    /// removes orphaned historical `stream_replica` rows (`CARBON-015`).
    /// In production, configure slightly shorter than the S3 bucket lifecycle TTL.
    pub metadata_retention_secs: u64,
    /// Interval (seconds) between StreamManager leader metadata GC passes. Defaults to 60s.
    pub metadata_gc_interval_secs: u64,
    /// Maximum number of expired extent rows pruned per GC pass. Defaults to 1000.
    pub metadata_gc_batch_size: u32,
    /// Metadata storage backend (`mysql` default, or `raft`).
    pub metadata_backend: MetadataBackendKind,
    /// Unique Raft voter ID (`>= 1`) when `metadata_backend = "raft"`.
    pub raft_node_id: u64,
    /// Internal SM-to-SM TCP listener port for Raft consensus and Follower-to-Leader
    /// frame forwarding. Defaults to `9802` (auto-binds ephemeral `0` when `port == 0`
    /// and `raft_port == 9802` for multi-SM test ergonomics).
    pub raft_port: u16,
    /// Local directory for RocksDB state and Raft snapshots when `metadata_backend = "raft"`.
    pub raft_data_dir: String,
    /// Static peer list for initial Raft cluster bootstrap (`node_id`, `raft_addr`, `rpc_addr`).
    pub raft_peers: Vec<RaftPeerConfig>,
    /// Raft leader heartbeat interval in milliseconds. Defaults to 150ms.
    pub raft_heartbeat_interval_ms: u64,
    /// Raft minimum election timeout in milliseconds. Defaults to 450ms.
    pub raft_election_timeout_min_ms: u64,
    /// Raft maximum election timeout in milliseconds. Defaults to 900ms.
    pub raft_election_timeout_max_ms: u64,
    /// Number of applied Raft logs before triggering a snapshot. Defaults to 10,000.
    pub raft_snapshot_logs_threshold: u64,
    /// Embedded RocksDB tuning options (used when `metadata_backend = "raft"`).
    pub rocksdb: RocksDbConfig,
}

impl std::fmt::Debug for StreamManagerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamManagerConfig")
            .field("schedule", &self.schedule)
            .field("bind_ip", &self.bind_ip)
            .field("port", &self.port)
            .field("advertise_ip", &self.advertise_ip)
            .field("mysql_host", &self.mysql_host)
            .field("mysql_port", &self.mysql_port)
            .field("mysql_username", &self.mysql_username)
            .field("mysql_password", &"<redacted>")
            .field("mysql_database", &self.mysql_database)
            .field("mysql_max_connections", &self.mysql_max_connections)
            .field("controller_interval_ms", &self.controller_interval_ms)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field(
                "leadership_lease_duration_secs",
                &self.leadership_lease_duration_secs,
            )
            .field(
                "flush_staleness_threshold_ms",
                &self.flush_staleness_threshold_ms,
            )
            .field("otlp_endpoint", &self.otlp_endpoint)
            .field("health_port", &self.health_port)
            .field("otlp_metrics_endpoint", &self.otlp_metrics_endpoint)
            .field(
                "metrics_export_interval_secs",
                &self.metrics_export_interval_secs,
            )
            .field("metadata_retention_secs", &self.metadata_retention_secs)
            .field("metadata_gc_interval_secs", &self.metadata_gc_interval_secs)
            .field("metadata_gc_batch_size", &self.metadata_gc_batch_size)
            .field("metadata_backend", &self.metadata_backend)
            .field("raft_node_id", &self.raft_node_id)
            .field("raft_port", &self.raft_port)
            .field("raft_data_dir", &self.raft_data_dir)
            .field("raft_peers", &self.raft_peers)
            .field(
                "raft_heartbeat_interval_ms",
                &self.raft_heartbeat_interval_ms,
            )
            .field(
                "raft_election_timeout_min_ms",
                &self.raft_election_timeout_min_ms,
            )
            .field(
                "raft_election_timeout_max_ms",
                &self.raft_election_timeout_max_ms,
            )
            .field(
                "raft_snapshot_logs_threshold",
                &self.raft_snapshot_logs_threshold,
            )
            .field("rocksdb", &self.rocksdb)
            .finish()
    }
}

fn env_string(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn env_u16(key: &str, default: u16) -> u16 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Parse `SM_RAFT_PEERS` formatted as comma-separated entries:
/// `1=10.0.0.1:9802@10.0.0.1:9800,2=10.0.0.2:9802@10.0.0.2:9800`
/// (the `@rpc_addr` suffix is optional).
fn parse_raft_peers_env(raw: &str) -> Vec<RaftPeerConfig> {
    raw.split(',')
        .filter_map(|entry| {
            let entry = entry.trim();
            let (id_str, addrs) = entry.split_once('=')?;
            let node_id = id_str.trim().parse::<u64>().ok()?;
            let (raft_addr, rpc_addr) = match addrs.split_once('@') {
                Some((r, c)) => (r.trim().to_string(), c.trim().to_string()),
                None => (addrs.trim().to_string(), String::new()),
            };
            if raft_addr.is_empty() {
                return None;
            }
            Some(RaftPeerConfig {
                node_id,
                raft_addr,
                rpc_addr,
            })
        })
        .collect()
}

impl Default for StreamManagerConfig {
    fn default() -> Self {
        let metadata_backend = std::env::var("SM_METADATA_BACKEND")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|v| MetadataBackendKind::from_env_str(&v))
            .unwrap_or_default();
        let raft_peers = std::env::var("SM_RAFT_PEERS")
            .ok()
            .map(|v| parse_raft_peers_env(&v))
            .unwrap_or_default();
        Self {
            bind_ip: "0.0.0.0".to_string(),
            port: 9800,
            schedule: Default::default(),
            advertise_ip: String::new(),
            mysql_host: env_string("MYSQL_HOST", "localhost"),
            mysql_port: env_u16("MYSQL_PORT", 3306),
            mysql_username: env_string("MYSQL_USER", "root"),
            mysql_password: env_string("MYSQL_PASSWORD", "password"),
            mysql_database: env_string("MYSQL_DATABASE", "lake_stream"),
            mysql_max_connections: 32,
            controller_interval_ms: 3000,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            request_timeout_ms: DEFAULT_SM_REQUEST_TIMEOUT_MS,
            leadership_lease_duration_secs: 10,
            flush_staleness_threshold_ms: default_flush_staleness_threshold_ms(),
            otlp_endpoint: String::new(),
            health_port: 0,
            otlp_metrics_endpoint: String::new(),
            metrics_export_interval_secs: DEFAULT_METRICS_EXPORT_INTERVAL_SECS,
            metadata_retention_secs: DEFAULT_METADATA_RETENTION_SECS,
            metadata_gc_interval_secs: DEFAULT_METADATA_GC_INTERVAL_SECS,
            metadata_gc_batch_size: DEFAULT_METADATA_GC_BATCH_SIZE,
            metadata_backend,
            raft_node_id: env_u64("SM_RAFT_NODE_ID", 1),
            raft_port: env_u16("SM_RAFT_PORT", DEFAULT_SM_RAFT_PORT),
            raft_data_dir: env_string("SM_RAFT_DATA_DIR", ""),
            raft_peers,
            raft_heartbeat_interval_ms: DEFAULT_RAFT_HEARTBEAT_INTERVAL_MS,
            raft_election_timeout_min_ms: DEFAULT_RAFT_ELECTION_TIMEOUT_MIN_MS,
            raft_election_timeout_max_ms: DEFAULT_RAFT_ELECTION_TIMEOUT_MAX_MS,
            raft_snapshot_logs_threshold: DEFAULT_RAFT_SNAPSHOT_LOGS_THRESHOLD,
            rocksdb: RocksDbConfig::default(),
        }
    }
}

impl StreamManagerConfig {
    /// The address to bind the TCP listener on: `{bind_ip}:{port}`.
    pub fn listen_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.port)
    }

    /// Effective internal peer/Raft bind port.
    ///
    /// When tests request an ephemeral RPC port (`port == 0`) while leaving
    /// `raft_port` at its default (`9802`), automatically bind an ephemeral
    /// peer port (`0`) so multiple in-process SMs never collide on `9802`.
    pub fn effective_raft_bind_port(&self) -> u16 {
        if self.port == 0 && self.raft_port == DEFAULT_SM_RAFT_PORT {
            0
        } else {
            self.raft_port
        }
    }

    /// The address to bind the internal SM-to-SM peer / Raft listener on.
    pub fn raft_listen_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.effective_raft_bind_port())
    }

    /// The address advertised to peer SMs for Raft consensus & frame forwarding.
    pub fn raft_advertise_addr(&self, effective_raft_port: u16) -> String {
        let ip = resolve_advertise_ip(&self.bind_ip, &self.advertise_ip);
        format!("{ip}:{effective_raft_port}")
    }

    /// The address used as this SM's identity (leadership lease, logging).
    ///
    /// Resolution order:
    /// 1. `advertise_ip` if explicitly configured.
    /// 2. `bind_ip` if it's a usable address (not `0.0.0.0`).
    /// 3. Auto-detected local IP (primary non-loopback interface).
    /// 4. Falls back to `bind_ip` if auto-detection fails.
    pub fn advertise_addr(&self, effective_port: u16) -> String {
        let ip = resolve_advertise_ip(&self.bind_ip, &self.advertise_ip);
        format!("{ip}:{effective_port}")
    }

    /// Build the MySQL connection URL from individual fields, percent-encoding username and
    /// password so OceanBase tenant logins (`root@tenant`) and special characters parse cleanly.
    pub fn mysql_url(&self) -> String {
        let user = urlencoding::encode(&self.mysql_username);
        let pass = urlencoding::encode(&self.mysql_password);
        format!(
            "mysql://{}:{}@{}:{}/{}",
            user, pass, self.mysql_host, self.mysql_port, self.mysql_database
        )
    }
}

fn default_flush_staleness_threshold_ms() -> u32 {
    300_000
}

/// Load a config from a TOML file, falling back to defaults for missing fields.
pub fn load_config_from_file<T>(path: &str) -> Result<T, String>
where
    T: serde::de::DeserializeOwned + Default,
{
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("failed to read config file '{}': {}", path, e))?;
    toml::from_str(&content).map_err(|e| format!("failed to parse config file '{}': {}", path, e))
}

/// Detect the primary non-loopback IPv4 address of this machine.
///
/// Enumerates network interfaces via `getifaddrs` and filters out:
/// - Loopback and unspecified addresses.
/// - Virtual/bridge interfaces: `docker*`, `br-*`, `veth*`, `virbr*`, `lxc*`,
///   `flannel*`, `cni*`, `podman*`.
///
/// If multiple candidates remain after filtering, prefers addresses outside the
/// `172.16.0.0/12` range (commonly used by Docker/container bridges). If still
/// ambiguous, returns the first candidate in sorted order for determinism.
///
/// Returns `None` if no suitable address is found or if enumeration fails.
pub fn detect_local_ip() -> Option<String> {
    use nix::ifaddrs::getifaddrs;

    let addrs = getifaddrs().ok()?;

    // Virtual/bridge interface prefixes to skip.
    const VIRTUAL_PREFIXES: &[&str] = &[
        "docker", "br-", "veth", "virbr", "lxc", "flannel", "cni", "podman",
    ];

    let candidates: Vec<(String, Ipv4Addr)> = addrs
        .filter_map(|ifa| {
            // Skip virtual/bridge interfaces.
            let name = &ifa.interface_name;
            if VIRTUAL_PREFIXES.iter().any(|p| name.starts_with(p)) {
                return None;
            }

            let addr = ifa.address?;
            let inet = addr.as_sockaddr_in()?;
            let ip = inet.ip();
            if ip.is_loopback() || ip.is_unspecified() || ip.is_link_local() {
                return None;
            }
            Some((name.clone(), ip))
        })
        .collect();

    if candidates.is_empty() {
        return None;
    }
    if candidates.len() == 1 {
        return Some(candidates[0].1.to_string());
    }

    // Multiple candidates: deprioritize 172.16.0.0/12 (Docker default range).
    let is_docker_range = |ip: &Ipv4Addr| {
        let octets = ip.octets();
        octets[0] == 172 && (16..=31).contains(&octets[1])
    };

    let non_docker: Vec<(String, Ipv4Addr)> = candidates
        .iter()
        .filter(|(_, ip)| !is_docker_range(ip))
        .cloned()
        .collect();

    // Pick from non-docker if possible, otherwise from all candidates.
    let mut pool = if !non_docker.is_empty() {
        non_docker
    } else {
        candidates
    };

    pool.sort_by(|a, b| a.0.cmp(&b.0));
    Some(pool[0].1.to_string())
}

/// Resolve the effective advertise IP given a `bind_ip` and an optional `advertise_ip`.
///
/// - If `advertise_ip` is non-empty, returns it as-is.
/// - If `bind_ip` is a usable address (not `0.0.0.0`), returns `bind_ip`.
/// - Otherwise, auto-detects the local IP via [`detect_local_ip`].
/// - If auto-detection fails, falls back to `bind_ip` unchanged.
pub fn resolve_advertise_ip(bind_ip: &str, advertise_ip: &str) -> String {
    if !advertise_ip.is_empty() {
        return advertise_ip.to_string();
    }
    if bind_ip != "0.0.0.0" {
        return bind_ip.to_string();
    }
    detect_local_ip().unwrap_or_else(|| bind_ip.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_manager_config_debug_redacts_mysql_password() {
        let cfg = StreamManagerConfig {
            mysql_username: "prod_user".to_string(),
            mysql_password: "super-secret-password-999".to_string(),
            ..Default::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(
            !rendered.contains("super-secret-password-999"),
            "Debug output must never disclose mysql_password: {rendered}"
        );
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn stream_manager_config_mysql_url_percent_encodes_oceanbase_tenant_user() {
        let cfg = StreamManagerConfig {
            mysql_username: "root@test".to_string(),
            mysql_password: "p@ss:w/rd#1".to_string(),
            mysql_host: "127.0.0.1".to_string(),
            mysql_port: 3306,
            mysql_database: "lake_stream".to_string(),
            ..Default::default()
        };
        let url = cfg.mysql_url();
        assert_eq!(
            url,
            "mysql://root%40test:p%40ss%3Aw%2Frd%231@127.0.0.1:3306/lake_stream"
        );
        let opts: sqlx::mysql::MySqlConnectOptions = url
            .parse()
            .expect("percent-encoded OceanBase tenant URL must parse in sqlx");
        assert_eq!(opts.get_username(), "root@test");
        assert_eq!(opts.get_database(), Some("lake_stream"));
    }

    #[test]
    fn stream_manager_config_parses_raft_backend_and_peers() {
        let toml_str = r#"
            metadata_backend = "raft"
            raft_node_id = 2
            raft_port = 19802
            raft_data_dir = "/tmp/sm-raft-2"
            [[raft_peers]]
            node_id = 1
            raft_addr = "10.0.0.1:19802"
            rpc_addr = "10.0.0.1:9800"
            [[raft_peers]]
            node_id = 2
            raft_addr = "10.0.0.2:19802"
            rpc_addr = "10.0.0.2:9800"
        "#;
        let cfg: StreamManagerConfig = toml::from_str(toml_str).expect("parse raft config");
        assert_eq!(cfg.metadata_backend, MetadataBackendKind::Raft);
        assert_eq!(cfg.raft_node_id, 2);
        assert_eq!(cfg.raft_port, 19802);
        assert_eq!(cfg.raft_data_dir, "/tmp/sm-raft-2");
        assert_eq!(cfg.raft_peers.len(), 2);
        assert_eq!(cfg.raft_peers[0].node_id, 1);
        assert_eq!(cfg.raft_peers[1].rpc_addr, "10.0.0.2:9800");

        let parsed = parse_raft_peers_env("1=10.0.0.1:9802@10.0.0.1:9800,2=10.0.0.2:9802");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].raft_addr, "10.0.0.1:9802");
        assert_eq!(parsed[0].rpc_addr, "10.0.0.1:9800");
        assert_eq!(parsed[1].rpc_addr, "");
    }

    #[test]
    fn rocksdb_config_defaults_toml_parsing_and_validation() {
        let def = RocksDbConfig::default();
        assert!(def.validate().is_ok());
        assert_eq!(def.write_buffer_size_bytes, 16 * 1024 * 1024);
        assert_eq!(def.raft_log_write_buffer_size_bytes, 32 * 1024 * 1024);
        assert_eq!(def.db_write_buffer_size_bytes, 256 * 1024 * 1024);
        assert_eq!(def.block_cache_size_bytes, 256 * 1024 * 1024);
        assert_eq!(def.compression, RocksDbCompression::Lz4);
        assert_eq!(def.bottommost_compression, RocksDbCompression::Zstd);
        assert_eq!(def.log_level, RocksDbLogLevel::Info);
        assert_eq!(def.keep_log_file_num, 5);
        assert!(def.enable_statistics);
        assert_eq!(def.stats_level, RocksDbStatsLevel::ExceptDetailedTimers);

        // Partial [rocksdb] table inherits defaults for omitted fields.
        let partial_toml = r#"
            metadata_backend = "raft"
            [rocksdb]
            write_buffer_size_bytes = 8388608
            log_level = "warn"
            enable_statistics = false
            compression = "zstd"
            stats_level = "all"
        "#;
        let cfg: StreamManagerConfig = toml::from_str(partial_toml).expect("parse partial rocksdb");
        assert!(cfg.rocksdb.validate().is_ok());
        assert_eq!(cfg.rocksdb.write_buffer_size_bytes, 8 * 1024 * 1024);
        assert_eq!(
            cfg.rocksdb.raft_log_write_buffer_size_bytes,
            32 * 1024 * 1024
        );
        assert_eq!(cfg.rocksdb.log_level, RocksDbLogLevel::Warn);
        assert!(!cfg.rocksdb.enable_statistics);
        assert_eq!(cfg.rocksdb.compression, RocksDbCompression::Zstd);
        assert_eq!(cfg.rocksdb.stats_level, RocksDbStatsLevel::All);

        // Validation rejects invalid bounds.
        let mut bad = RocksDbConfig {
            write_buffer_size_bytes: 0,
            ..Default::default()
        };
        assert!(bad.validate().is_err());

        bad = RocksDbConfig {
            min_write_buffer_number_to_merge: 5,
            max_write_buffer_number: 3,
            ..Default::default()
        };
        assert!(bad.validate().is_err());

        bad = RocksDbConfig {
            bloom_filter_bits_per_key: -1.0,
            ..Default::default()
        };
        assert!(bad.validate().is_err());

        bad = RocksDbConfig {
            keep_log_file_num: 0,
            ..Default::default()
        };
        assert!(bad.validate().is_err());

        bad = RocksDbConfig {
            max_background_jobs: 0,
            ..Default::default()
        };
        assert!(bad.validate().is_err());
    }
}
