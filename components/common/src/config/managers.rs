use serde::Deserialize;
use std::fmt::Debug;

use crate::schedule::ScheduleConfig;

use super::{
    DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_METADATA_GC_BATCH_SIZE, DEFAULT_METADATA_GC_INTERVAL_SECS,
    DEFAULT_METADATA_RETENTION_SECS, DEFAULT_METRICS_EXPORT_INTERVAL_SECS, DEFAULT_PM_LEASE_MS,
    DEFAULT_PM_LIFECYCLE_PORT, DEFAULT_PM_PORT, DEFAULT_PM_RAFT_PORT, DEFAULT_SM_RAFT_PORT,
    DEFAULT_SM_REQUEST_TIMEOUT_MS, MetadataBackendKind, MysqlConfig, RaftConfig, RocksDbConfig,
    resolve_advertise_ip,
};

fn default_flush_staleness_threshold_ms() -> u32 {
    300_000
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionTableConfig {
    pub id: u32,
    pub base_url: String,
    pub storage_class: PartitionWalClass,
    pub replication_factor: u8,
    pub ranges: Vec<PartitionRangeConfig>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionWalClass {
    S3,
    JournalS3,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionRangeConfig {
    pub id: u64,
    pub lower: Option<PartitionBound>,
    pub upper: Option<PartitionBound>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionBound {
    pub namespace: u16,
    pub key: Vec<u8>,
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
    /// Shared MySQL connection settings (used when `metadata_backend = "mysql"`).
    #[serde(flatten)]
    pub mysql: MysqlConfig,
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
    /// Shared embedded OpenRaft consensus settings (used when `metadata_backend = "raft"`).
    #[serde(flatten)]
    pub raft: RaftConfig,
    /// Embedded RocksDB tuning options (used when `metadata_backend = "raft"`).
    pub rocksdb: RocksDbConfig,
}

impl Debug for StreamManagerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamManagerConfig")
            .field("schedule", &self.schedule)
            .field("bind_ip", &self.bind_ip)
            .field("port", &self.port)
            .field("advertise_ip", &self.advertise_ip)
            .field("mysql", &self.mysql)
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
            .field("raft", &self.raft)
            .field("rocksdb", &self.rocksdb)
            .finish()
    }
}

impl Default for StreamManagerConfig {
    fn default() -> Self {
        let metadata_backend = std::env::var("SM_METADATA_BACKEND")
            .ok()
            .filter(|v| !v.is_empty())
            .map(|v| MetadataBackendKind::from_env_str(&v))
            .unwrap_or_default();
        Self {
            bind_ip: "0.0.0.0".to_string(),
            port: 9800,
            schedule: Default::default(),
            advertise_ip: String::new(),
            mysql: MysqlConfig::default(),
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
            raft: RaftConfig::from_sm_env(),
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
        if self.port == 0 && self.raft.raft_port == DEFAULT_SM_RAFT_PORT {
            0
        } else {
            self.raft.raft_port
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
        self.mysql.url()
    }
}

/// Automatic Partition Server failover settings for [`PartitionManagerConfig`].
///
/// Enabled by default (`enabled = true`); separate from MySQL `lease_ms` and Raft
/// heartbeat/election intervals.
///
/// **Clock assumption:** Monotonic clock skew/drift rate between PM and PS nodes
/// must stay within `grant_expiry_wait_ms - 5000` ms (default 1000 ms margin over
/// the 5000 ms PS serving `GRANT`) so old reads expire strictly before `GrantFencing`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct FailoverConfig {
    /// Enable the leader-only automatic PS failover reconciler (default `true`).
    pub enabled: bool,
    /// Reconciler loop interval in milliseconds (default `250`).
    pub reconcile_interval_ms: u64,
    /// Time without a fresh session-scoped PS heartbeat before considering an owner dead (default `3000`).
    pub heartbeat_timeout_ms: u64,
    /// Wait after authoritative route withdrawal before `GrantFencing` (default `6000` = 5s `GRANT` + 1s margin).
    pub grant_expiry_wait_ms: u64,
    /// Maximum concurrent unfinished failover recoveries across the cluster (default `2`).
    pub max_concurrent_recoveries: usize,
    /// Retry backoff per blocked/failed partition in milliseconds (default `2000`).
    pub retry_backoff_ms: u64,
}

impl Default for FailoverConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            reconcile_interval_ms: 250,
            heartbeat_timeout_ms: 3_000,
            grant_expiry_wait_ms: 6_000,
            max_concurrent_recoveries: 2,
            retry_backoff_ms: 2_000,
        }
    }
}

/// Cluster-wide broker metadata policy persisted once at fresh PM initialization.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default)]
pub struct BrokerMetadataConfig {
    /// Broker liveness TTL in milliseconds (default `10000`).
    pub broker_ttl_ms: u64,
    /// Adaptive Trie Generalization cardinality thresholds per depth (default `[100, 10]`).
    pub atg_generalize_thresholds: Vec<u32>,
    /// Maximum tolerated wall-clock error per PM authority in milliseconds (default `250`).
    pub max_clock_error_ms: u64,
    /// Managed PS-KV table ID for MQTT route checkpoints (default `2`).
    pub mqtt_routes_table_id: u32,
    /// Fixed bucket count for `mqtt_routes` barrier/partition hashing (default `256`).
    pub mqtt_routes_buckets: u32,
    /// Managed PS-KV table ID for Kafka group member payloads (default `3`).
    pub kafka_group_payloads_table_id: u32,
    /// Fixed bucket count for `kafka_group_payloads` barrier/partition hashing (default `256`).
    pub kafka_group_payloads_buckets: u32,
    /// Development-only replication factor exception (`0` disables / production requires RF >= 3;
    /// `1` or `2` permits matching RF exclusively for the two offload tables on JournalS3).
    pub offload_dev_rf: u8,
}

impl Default for BrokerMetadataConfig {
    fn default() -> Self {
        Self {
            broker_ttl_ms: 10_000,
            atg_generalize_thresholds: vec![100, 10],
            max_clock_error_ms: 250,
            mqtt_routes_table_id: 2,
            mqtt_routes_buckets: 256,
            kafka_group_payloads_table_id: 3,
            kafka_group_payloads_buckets: 256,
            offload_dev_rf: 0,
        }
    }
}

/// Configuration for a Partition Manager process.
///
/// Shares [`MysqlConfig`], [`RaftConfig`], and [`RocksDbConfig`] with
/// [`StreamManagerConfig`] so both metadata control planes use one consistent
/// configuration schema.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct PartitionManagerConfig {
    /// Immutable table layouts reconciled by the elected PM leader.
    pub tables: Vec<PartitionTableConfig>,
    /// Internal TCP address for general (ordinary/bulk) broker control RPCs.
    pub listen: String,
    /// Dedicated internal TCP address for lifecycle RPCs (placement, PS heartbeats, broker
    /// registration/renewal, and `lsctl` inspection/failover). Must be distinct from `listen`.
    pub lifecycle_listen: String,
    /// Optional HTTP `/healthz`, `/readyz`, `/metrics`, and `/failover` bind address (empty disables).
    pub health_listen: String,
    /// Stable PM cluster name (must match the broker's `managers.cluster`).
    pub cluster: String,
    /// Metadata storage backend (`raft` default, or `mysql`).
    pub metadata_backend: MetadataBackendKind,
    /// Unique non-zero node ID within this PM cluster (used in MySQL mode;
    /// Raft mode uses `raft.raft_node_id`).
    pub node_id: u64,
    /// Reachable internal peer forwarding address in MySQL mode (`host:port`).
    pub peer_addr: String,
    /// Leadership lease duration in milliseconds in MySQL mode. Defaults to 3000ms.
    pub lease_ms: u64,
    /// Whether this voter bootstraps a fresh Raft group on first start.
    pub raft_bootstrap: bool,
    /// Shared MySQL connection settings (used when `metadata_backend = "mysql"`).
    #[serde(flatten)]
    pub mysql: MysqlConfig,
    /// Shared embedded OpenRaft consensus settings (used when `metadata_backend = "raft"`).
    #[serde(flatten)]
    pub raft: RaftConfig,
    /// Shared embedded RocksDB tuning settings (used when `metadata_backend = "raft"`).
    pub rocksdb: RocksDbConfig,
    /// Opt-in automatic PS failover controller settings.
    pub failover: FailoverConfig,
    /// Broker metadata policy persisted once at fresh PM initialization.
    pub broker_metadata: BrokerMetadataConfig,
}

impl Default for PartitionManagerConfig {
    fn default() -> Self {
        Self {
            tables: Vec::new(),
            listen: format!("127.0.0.1:{DEFAULT_PM_PORT}"),
            lifecycle_listen: format!("127.0.0.1:{DEFAULT_PM_LIFECYCLE_PORT}"),
            health_listen: String::new(),
            cluster: "pm-dev".to_string(),
            metadata_backend: MetadataBackendKind::Raft,
            node_id: 1,
            peer_addr: format!("127.0.0.1:{DEFAULT_PM_RAFT_PORT}"),
            lease_ms: DEFAULT_PM_LEASE_MS,
            raft_bootstrap: false,
            mysql: MysqlConfig::default(),
            raft: RaftConfig {
                raft_port: DEFAULT_PM_RAFT_PORT,
                ..RaftConfig::default()
            },
            rocksdb: RocksDbConfig::default(),
            failover: FailoverConfig::default(),
            broker_metadata: BrokerMetadataConfig::default(),
        }
    }
}

impl PartitionManagerConfig {
    /// Build the percent-encoded MySQL connection URL for this PM instance.
    pub fn mysql_url(&self) -> String {
        self.mysql.url()
    }
}
