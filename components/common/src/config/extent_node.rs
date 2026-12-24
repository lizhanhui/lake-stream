use serde::Deserialize;

use super::{
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_METRICS_EXPORT_INTERVAL_SECS,
    DEFAULT_PRODUCER_ID_EXPIRATION_MS, DEFAULT_REPLICATION_TIMEOUT_MS,
    DEFAULT_SM_REQUEST_TIMEOUT_MS, ObjectStorageConfig, resolve_advertise_ip,
};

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

/// Default slow-operation threshold in microseconds for cold-path attribution.
pub const DEFAULT_SLOW_THRESHOLD_US: u64 = 1_000;

/// Default runtime statistics collection level (`"standard"`).
pub const DEFAULT_STATS_LEVEL: &str = "standard";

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

    /// Object-storage flush and cold-read settings (S3, COS, MinIO, GCS, Azure, file, memory).
    #[serde(flatten)]
    pub object_storage: ObjectStorageConfig,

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
            object_storage: ObjectStorageConfig::default(),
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
