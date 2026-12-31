use std::fmt;
use std::io;

use common::config::detect_local_ip;
use common::types::{ExtentPolicy, StorageClass, TimestampType};
use serde::Deserialize;

pub mod sqs;
use self::sqs::SqsConfig;
use crate::partition::PartitionConfig;

pub const DEFAULT_KAFKA_PORT: u16 = 9092;
pub const DEFAULT_MQTT_PORT: u16 = 1883;
pub const DEFAULT_MQTT_TLS_PORT: u16 = 8883;
pub const DEFAULT_MQTT_WS_PORT: u16 = 80;
pub const DEFAULT_MQTT_WSS_PORT: u16 = 443;
pub const DEFAULT_MESH_PORT: u16 = 9093;
pub const DEFAULT_BROKER_HEALTH_PORT: u16 = 9812;
pub const DEFAULT_BROKER_HEARTBEAT_INTERVAL_MS: u64 = 3_000;
pub const DEFAULT_BROKER_TTL_MS: u64 = 10_000;
pub const DEFAULT_RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000; // 7 days
pub const DEFAULT_MAX_MESSAGE_BYTES: i32 = 1_048_588;
pub const DEFAULT_MAX_REQUEST_BYTES: usize = 100 * 1024 * 1024; // 100 MiB
pub const DEFAULT_MAX_CONNECTIONS: usize = 4_096;
pub const DEFAULT_FRAME_READ_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_MAX_IN_FLIGHT_REQUEST_BYTES: usize = 512 * 1024 * 1024; // 512 MiB
pub const DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS: i32 = 6_000;
pub const DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS: i32 = 1_800_000;
pub const DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS: u64 = 50;
pub const DEFAULT_MQTT_MAX_PACKET_BYTES: usize = 16 * 1024 * 1024; // 16 MiB
pub const DEFAULT_MQTT_RECEIVE_MAXIMUM: u16 = 65_535;
pub const DEFAULT_MQTT_QOS0_MAX_IN_FLIGHT: usize = 1024;
pub const DEFAULT_MQTT_RETAINED_TABLE_ID: u32 = 1;
pub const DEFAULT_MQTT_RETAINED_SCAN_PAGE_ITEMS: usize = 64;
pub const DEFAULT_MQTT_RETAINED_SCAN_PAGE_BYTES: usize = 1024 * 1024; // 1 MiB
pub const DEFAULT_ATG_MIN_EXTENT_CAPACITY: u32 = 256 * 1024; // 256 KiB
pub const DEFAULT_ATG_MAX_EXTENT_CAPACITY: u32 = 16 * 1024 * 1024; // 16 MiB

/// Actual bound listener ports passed into [`crate::BrokerContext::start`].
#[derive(Debug, Clone, Copy, Default)]
pub struct BoundBrokerPorts {
    pub kafka_port: u16,
    pub mqtt_port: u16,
    pub mesh_port: u16,
}

/// Configuration for a stateless `lake-broker` node (Kafka, MQTT and SQS).
#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct BrokerConfig {
    /// Enable the SQS listener when present.
    pub sqs: Option<SqsConfig>,
    /// Mandatory distributed KV client and embedded partition server.
    pub partition: PartitionConfig,
    /// Positive integer broker ID (`0` = auto-allocate on startup).
    pub broker_id: i32,
    /// Logical cluster identifier advertised in Kafka `MetadataResponse`.
    pub cluster_id: String,
    /// Local IP to bind TCP listeners on.
    pub bind_ip: String,
    /// Hostname/IP advertised to clients and used for internal pod-to-pod `BrokerMesh` / VIP forwarding.
    pub advertise_host: Option<String>,
    /// Kafka TCP listener port (`0` = ephemeral in tests; configure via `enable_kafka` / binary flags).
    pub kafka_port: u16,
    /// Optional advertised Kafka port (defaults to actual bound listener port).
    pub advertise_kafka_port: Option<u16>,
    /// MQTT TCP listener port (`0` = disabled in standalone Kafka-only setups or ephemeral when bound explicitly).
    pub mqtt_port: u16,
    /// Optional advertised MQTT port (defaults to actual bound MQTT listener port).
    pub advertise_mqtt_port: Option<u16>,
    /// Internal `BrokerMesh` TCP listener port (`0` = ephemeral OS-assigned port).
    pub mesh_port: u16,
    /// Optional shared virtual endpoint (Kubernetes Service DNS or L4 NLB/CLB DNS)
    /// advertised to Kafka clients in `Metadata` and `FindCoordinator`.
    pub advertise_vip: Option<String>,
    /// Optional advertised port for `advertise_vip`.
    pub advertise_vip_port: Option<u16>,
    /// Optional rack / availability zone label.
    pub rack: String,
    /// HTTP health & Prometheus `/metrics` listener port (`0` = disabled).
    pub health_port: u16,
    /// LakeStream StreamManager address list (`host:port`).
    pub stream_manager_addrs: Vec<String>,
    /// MySQL connection parameters for broker metadata.
    pub mysql_host: String,
    pub mysql_port: u16,
    pub mysql_user: String,
    pub mysql_password: String,
    pub mysql_database: String,
    pub mysql_max_connections: u32,
    /// Broker liveness heartbeat interval (ms).
    pub heartbeat_interval_ms: u64,
    /// Broker liveness expiry TTL (ms).
    pub broker_ttl_ms: u64,
    /// Whether Kafka `MetadataRequest` with `allow_auto_topic_creation=true` auto-creates topics.
    pub auto_create_topics_enable: bool,
    /// Default partition count for auto-created topics (or `num_partitions == -1`).
    pub default_num_partitions: i32,
    /// Default LakeStream replication factor for new topics (`replication_factor == -1`).
    pub default_replication_factor: u8,
    /// Default LakeStream storage class (`0 = Memory`, `1 = S3`, `2 = JournalS3`).
    pub default_storage_class: u8,
    /// Default Kafka timestamp policy (`0 = LogAppendTime`, `1 = CreateTime`).
    pub default_timestamp_type: u8,
    /// Default retention window in ms.
    pub default_retention_ms: i64,
    /// Maximum single Kafka record batch byte size.
    pub max_message_bytes: i32,
    /// Maximum framed Kafka request size in bytes.
    pub max_request_bytes: usize,
    /// Maximum concurrent client TCP connections per protocol listener.
    pub max_connections: usize,
    /// Maximum time (ms) allowed to finish reading a partially received frame.
    pub frame_read_timeout_ms: u64,
    /// Global byte budget across all in-flight decoded requests on this broker.
    pub max_in_flight_request_bytes: usize,
    /// Minimum allowed consumer group session timeout (ms).
    pub group_min_session_timeout_ms: i32,
    /// Maximum allowed consumer group session timeout (ms).
    pub group_max_session_timeout_ms: i32,
    /// Delay before completing the initial rebalance of an empty consumer group (ms).
    pub group_initial_rebalance_delay_ms: u64,
    /// Maximum single MQTT control packet size in bytes (up to 256 MiB).
    pub mqtt_max_packet_bytes: usize,
    /// Default MQTT v5 `Receive Maximum` advertised in `CONNACK`.
    pub mqtt_default_receive_maximum: u16,
    /// MQTT v5 `Topic Alias Maximum` advertised by the server in `CONNACK` (`0` disables inbound aliases).
    pub mqtt_topic_alias_maximum: u16,
    /// Optional server-side upper cap on MQTT v5 Keep Alive (seconds); returned as `Server Keep Alive` (`0x13`) in `CONNACK` when client Keep Alive is `0` or exceeds this cap.
    pub mqtt_server_keep_alive_secs: Option<u16>,
    /// Optional server-side upper cap on MQTT v5 `Session Expiry Interval` (seconds, `0x11` in `CONNACK`).
    pub mqtt_max_session_expiry_secs: Option<u32>,
    /// Highest QoS supported by the MQTT broker (`0`, `1`, or `2`; advertises `0x24` when `< 2`).
    pub mqtt_max_qos: u8,
    /// Whether retained messages are supported (`0x25` in `CONNACK`; `false` rejects with `0x9A`).
    pub mqtt_retain_available: bool,
    /// Shared MQTT object table for retained records and Wills (default `1`).
    pub mqtt_retained_table_id: u32,
    /// Maximum number of retained records fetched per KV scan page (default `64`, clamped to `1..=1024`).
    pub mqtt_retained_scan_page_items: usize,
    /// Maximum byte budget per KV scan page for retained wildcard queries (default `1 MiB`, clamped to `1..=4 MiB`).
    pub mqtt_retained_scan_page_bytes: usize,
    /// Whether wildcard subscriptions (`+`/`#`) are supported (`0x28`; `false` rejects with `0xA2`).
    pub mqtt_wildcard_sub_available: bool,
    /// Whether MQTT v5 Subscription Identifiers are supported (`0x29`; `false` rejects with `0xA1`).
    pub mqtt_sub_id_available: bool,
    /// Whether `$share/{group}/{filter}` subscriptions are supported (`0x2A`; `false` rejects with `0x9E`).
    pub mqtt_shared_sub_available: bool,
    /// Optional MQTT v5 `Response Information` (`0x1A`) returned in `CONNACK` when client requests `0x19 = 1`.
    pub mqtt_response_information: Option<String>,
    /// Validate that PUBLISH payloads with `Payload Format Indicator = 1` are well-formed UTF-8 (`0x99`).
    pub mqtt_validate_utf8_payload: bool,
    /// Reject disallowed Unicode control characters and non-characters in MQTT strings (§1.5.4 / §5.4.9).
    pub mqtt_reject_disallowed_unicode: bool,
    /// Optional MQTT v5 `Server Reference` (`0x1C`) to redirect incoming clients (`0x9C` / `0x9D`).
    pub mqtt_server_reference: Option<String>,
    /// When `mqtt_server_reference` is set, use `0x9D Server moved` (permanent) instead of `0x9C Use another server`.
    pub mqtt_redirect_permanent: bool,
    /// Periodic `$SYS/broker/*` telemetry publish interval in seconds (`0` = disabled).
    pub mqtt_sys_topic_interval_secs: u64,
    /// Explicit override for MQTT TLS (`mqtts://`) listener (`None` = auto-enabled when cert+key are set).
    pub mqtt_tls_enabled: Option<bool>,
    /// MQTT TLS / mTLS TCP listener port (IANA default `8883`, configurable).
    pub mqtt_tls_port: u16,
    /// Path to PEM server certificate chain for MQTT TLS / WSS (injected via secret mount).
    pub mqtt_tls_cert_path: Option<String>,
    /// Path to PEM server private key for MQTT TLS / WSS (injected via secret mount).
    pub mqtt_tls_key_path: Option<String>,
    /// Optional PEM CA bundle path for mTLS client certificate verification.
    pub mqtt_tls_ca_path: Option<String>,
    /// Require a valid client certificate (mTLS) on MQTT TLS / WSS listeners when CA path is set.
    pub mqtt_tls_require_client_cert: bool,
    /// Enable plaintext MQTT over WebSocket (`ws://`) listener (disabled by default).
    pub mqtt_ws_enabled: bool,
    /// Plaintext MQTT over WebSocket (`ws://`) listener port (default `80`, configurable).
    pub mqtt_ws_port: u16,
    /// Explicit override for MQTT over WSS (`wss://`) listener (`None` = auto-enabled when cert+key are set).
    pub mqtt_wss_enabled: Option<bool>,
    /// MQTT over WebSocket Secure (`wss://`) listener port (default `443`, configurable).
    pub mqtt_wss_port: u16,
    /// Allow anonymous connections across Kafka and MQTT listeners when no external user
    /// authenticator is configured (explicit credentials are still rejected until a user
    /// authenticator is installed).
    pub allow_anonymous: bool,
    /// Emit structured audit logs (`target: "lake_broker::audit"`) for administrative mutations
    /// and authentication/authorization denials.
    pub audit_log_enabled: bool,
    /// Per-connection bounded FIFO queue depth for pipelined QoS 0 MQTT -> Kafka forwarding.
    pub mqtt_qos0_max_in_flight: usize,
    /// Per-depth cardinality thresholds for `AdaptiveTrieGeneralization` (`[100, 10]` default).
    pub atg_generalize_thresholds: Vec<u32>,
    /// Minimum extent arena capacity for `AdaptiveTrieGeneralization` streams (bytes).
    pub atg_min_extent_capacity: u32,
    /// Maximum extent arena capacity for `AdaptiveTrieGeneralization` streams (bytes).
    pub atg_max_extent_capacity: u32,
    /// Extents retained in memory for each Kafka partition stream.
    /// `0` leaves Stream Manager's default (`4`). Memory streams only need `2`
    /// (the sealed extent plus the open successor); extra slots are retained history.
    pub default_cache_extents: u16,
    /// Initial and minimum Kafka partition arena size. Zero uses the SM default (8 MiB).
    pub default_min_extent_capacity: u32,
    /// Maximum extent capacity in bytes for Kafka partition streams.
    /// `0` leaves Stream Manager's default (256 MiB).
    pub default_max_extent_capacity: u32,
    /// Optional OTLP tracing endpoint.
    pub otlp_endpoint: Option<String>,
    /// Runtime statistics level: `disable_all`, `tickers_only`, `standard`, `detailed`.
    pub stats_level: String,
    /// Slow Kafka request threshold in microseconds (`0` disables the slow-event ring).
    pub slow_request_threshold_us: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            sqs: None,
            partition: PartitionConfig::default(),
            broker_id: 0,
            cluster_id: "lake-stream-cluster".to_string(),
            bind_ip: "0.0.0.0".to_string(),
            advertise_host: None,
            kafka_port: DEFAULT_KAFKA_PORT,
            advertise_kafka_port: None,
            mqtt_port: DEFAULT_MQTT_PORT,
            advertise_mqtt_port: None,
            mesh_port: 0,
            advertise_vip: None,
            advertise_vip_port: None,
            rack: String::new(),
            health_port: DEFAULT_BROKER_HEALTH_PORT,
            stream_manager_addrs: vec!["127.0.0.1:9800".to_string()],
            mysql_host: std::env::var("MYSQL_HOST")
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "localhost".to_string()),
            mysql_port: std::env::var("MYSQL_PORT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3306),
            mysql_user: std::env::var("MYSQL_USER")
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "root".to_string()),
            mysql_password: std::env::var("MYSQL_PASSWORD")
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "password".to_string()),
            mysql_database: std::env::var("MYSQL_DATABASE")
                .ok()
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "lake_stream".to_string()),
            mysql_max_connections: 32,
            heartbeat_interval_ms: DEFAULT_BROKER_HEARTBEAT_INTERVAL_MS,
            broker_ttl_ms: DEFAULT_BROKER_TTL_MS,
            auto_create_topics_enable: true,
            default_num_partitions: 1,
            default_replication_factor: 2,
            default_storage_class: StorageClass::S3.as_u8(),
            default_timestamp_type: TimestampType::CreateTime.as_u8(),
            default_retention_ms: DEFAULT_RETENTION_MS,
            max_message_bytes: DEFAULT_MAX_MESSAGE_BYTES,
            max_request_bytes: DEFAULT_MAX_REQUEST_BYTES,
            max_connections: DEFAULT_MAX_CONNECTIONS,
            frame_read_timeout_ms: DEFAULT_FRAME_READ_TIMEOUT_MS,
            max_in_flight_request_bytes: DEFAULT_MAX_IN_FLIGHT_REQUEST_BYTES,
            group_min_session_timeout_ms: DEFAULT_GROUP_MIN_SESSION_TIMEOUT_MS,
            group_max_session_timeout_ms: DEFAULT_GROUP_MAX_SESSION_TIMEOUT_MS,
            group_initial_rebalance_delay_ms: DEFAULT_GROUP_INITIAL_REBALANCE_DELAY_MS,
            mqtt_max_packet_bytes: DEFAULT_MQTT_MAX_PACKET_BYTES,
            mqtt_default_receive_maximum: DEFAULT_MQTT_RECEIVE_MAXIMUM,
            mqtt_topic_alias_maximum: 64,
            mqtt_server_keep_alive_secs: None,
            mqtt_max_session_expiry_secs: None,
            mqtt_max_qos: 2,
            mqtt_retain_available: true,
            mqtt_retained_table_id: DEFAULT_MQTT_RETAINED_TABLE_ID,
            mqtt_retained_scan_page_items: DEFAULT_MQTT_RETAINED_SCAN_PAGE_ITEMS,
            mqtt_retained_scan_page_bytes: DEFAULT_MQTT_RETAINED_SCAN_PAGE_BYTES,
            mqtt_wildcard_sub_available: true,
            mqtt_sub_id_available: true,
            mqtt_shared_sub_available: true,
            mqtt_response_information: None,
            mqtt_validate_utf8_payload: false,
            mqtt_reject_disallowed_unicode: false,
            mqtt_server_reference: None,
            mqtt_redirect_permanent: false,
            mqtt_sys_topic_interval_secs: 0,
            mqtt_tls_enabled: None,
            mqtt_tls_port: DEFAULT_MQTT_TLS_PORT,
            mqtt_tls_cert_path: None,
            mqtt_tls_key_path: None,
            mqtt_tls_ca_path: None,
            mqtt_tls_require_client_cert: false,
            mqtt_ws_enabled: false,
            mqtt_ws_port: DEFAULT_MQTT_WS_PORT,
            mqtt_wss_enabled: None,
            mqtt_wss_port: DEFAULT_MQTT_WSS_PORT,
            allow_anonymous: true,
            audit_log_enabled: true,
            mqtt_qos0_max_in_flight: DEFAULT_MQTT_QOS0_MAX_IN_FLIGHT,
            atg_generalize_thresholds: vec![100, 10],
            atg_min_extent_capacity: DEFAULT_ATG_MIN_EXTENT_CAPACITY,
            atg_max_extent_capacity: DEFAULT_ATG_MAX_EXTENT_CAPACITY,
            default_cache_extents: 0,
            default_min_extent_capacity: 0,
            default_max_extent_capacity: 0,
            otlp_endpoint: None,
            stats_level: common::config::DEFAULT_STATS_LEVEL.to_string(),
            slow_request_threshold_us: common::config::DEFAULT_SLOW_THRESHOLD_US,
        }
    }
}

impl BrokerConfig {
    pub fn mysql_url(&self) -> String {
        let user = urlencoding::encode(&self.mysql_user);
        let pass = urlencoding::encode(&self.mysql_password);
        format!(
            "mysql://{user}:{pass}@{}:{}/{}",
            self.mysql_host, self.mysql_port, self.mysql_database
        )
    }

    pub fn kafka_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.kafka_port)
    }

    pub fn mqtt_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.mqtt_port)
    }

    pub fn mqtt_tls_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.mqtt_tls_port)
    }

    pub fn mqtt_ws_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.mqtt_ws_port)
    }

    pub fn mqtt_wss_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.mqtt_wss_port)
    }

    pub fn mqtt_tls_certs_configured(&self) -> bool {
        self.mqtt_tls_cert_path
            .as_deref()
            .is_some_and(|p| !p.is_empty())
            && self
                .mqtt_tls_key_path
                .as_deref()
                .is_some_and(|p| !p.is_empty())
    }

    pub fn mqtt_tls_active(&self) -> bool {
        self.mqtt_tls_certs_configured()
            && self.mqtt_tls_enabled.unwrap_or(true)
            && self.mqtt_tls_port > 0
    }

    pub fn mqtt_ws_active(&self) -> bool {
        self.mqtt_ws_enabled && self.mqtt_ws_port > 0
    }

    pub fn mqtt_wss_active(&self) -> bool {
        self.mqtt_tls_certs_configured()
            && self.mqtt_wss_enabled.unwrap_or(true)
            && self.mqtt_wss_port > 0
    }

    pub fn mesh_bind_addr(&self) -> String {
        format!("{}:{}", self.bind_ip, self.mesh_port)
    }

    pub fn resolved_advertise_host(&self) -> String {
        if let Some(ref host) = self.advertise_host
            && !host.is_empty()
        {
            return host.clone();
        }
        if self.bind_ip != "0.0.0.0" && self.bind_ip != "::" && !self.bind_ip.is_empty() {
            return self.bind_ip.clone();
        }
        detect_local_ip().unwrap_or_else(|| "127.0.0.1".to_string())
    }

    pub fn default_storage_class_enum(&self) -> StorageClass {
        StorageClass::from_u8(self.default_storage_class).unwrap_or(StorageClass::S3)
    }

    pub fn default_timestamp_type_enum(&self) -> TimestampType {
        TimestampType::from_u8(self.default_timestamp_type).unwrap_or(TimestampType::CreateTime)
    }

    /// Build the [`ExtentPolicy`] used when provisioning `AdaptiveTrieGeneralization` streams.
    pub fn atg_extent_policy(&self) -> ExtentPolicy {
        let mut policy = ExtentPolicy::default();
        policy.min_capacity = self.atg_min_extent_capacity.max(64 * 1024);
        policy.max_capacity = self.atg_max_extent_capacity.max(policy.min_capacity);
        policy
    }

    /// Extent policy for Kafka partition streams.
    ///
    /// Zero `cache`, `min_capacity`, or `max_capacity` is left for Stream Manager
    /// to fill with its defaults (`4` extents, 8 MiB, 256 MiB).
    pub fn partition_extent_policy(&self) -> ExtentPolicy {
        ExtentPolicy {
            cache: self.default_cache_extents,
            min_capacity: self.default_min_extent_capacity,
            max_capacity: self.default_max_extent_capacity,
            ..ExtentPolicy::default()
        }
    }

    /// Validate full broker configuration (including required `[partition]` and optional `[sqs]`).
    pub fn validate(&self) -> io::Result<()> {
        self.validate_with_ps_port(self.partition.port, true)
    }

    /// Validate broker configuration for embedded runtime startup, where `partition.port == 0`
    /// selects an ephemeral port or a pre-bound test listener.
    pub(crate) fn validate_runtime(&self) -> io::Result<()> {
        self.validate_with_ps_port(self.partition.port, false)
    }

    pub(crate) fn validate_runtime_ports(&self, ps_port: u16) -> io::Result<()> {
        self.check_distinct_ports(ps_port, true)
    }

    fn validate_with_ps_port(&self, ps_port: u16, require_ps_port: bool) -> io::Result<()> {
        let invalid = |message: &'static str| io::Error::new(io::ErrorKind::InvalidInput, message);
        if self.cluster_id.trim().is_empty()
            || self.stream_manager_addrs.is_empty()
            || self
                .stream_manager_addrs
                .iter()
                .any(|addr| addr.trim().is_empty())
        {
            return Err(invalid("cluster_id and stream_manager_addrs are required"));
        }
        self.partition.validate(require_ps_port)?;
        self.check_distinct_ports(ps_port, require_ps_port)?;
        if self.sqs.is_some() {
            self.validate_sqs_only()?;
        }
        Ok(())
    }

    fn check_distinct_ports(&self, ps_port: u16, require_ps_port: bool) -> io::Result<()> {
        let invalid = |message: &'static str| io::Error::new(io::ErrorKind::InvalidInput, message);
        let mut ports = vec![
            self.kafka_port,
            self.mqtt_port,
            self.mesh_port,
            self.health_port,
        ];
        if self.mqtt_port > 0 {
            if self.mqtt_tls_active() {
                ports.push(self.mqtt_tls_port);
            }
            if self.mqtt_ws_active() {
                ports.push(self.mqtt_ws_port);
            }
            if self.mqtt_wss_active() {
                ports.push(self.mqtt_wss_port);
            }
        }
        ports.retain(|port| *port != 0);
        if require_ps_port || ps_port != 0 {
            ports.push(ps_port);
        }
        if let Some(sqs) = &self.sqs {
            ports.push(sqs.listen.port());
        }
        ports.sort_unstable();
        if ports.contains(&0) || ports.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(invalid("listener ports must be distinct and nonzero"));
        }
        Ok(())
    }
}

impl fmt::Debug for BrokerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerConfig")
            .field("broker_id", &self.broker_id)
            .field("sqs_listen", &self.sqs.as_ref().map(|sqs| sqs.listen))
            .field("partition_port", &self.partition.port)
            .field("partition_manager_addrs", &self.partition.manager_addrs)
            .field("partition_rpc_key_env", &self.partition.rpc_key_env)
            .field("partition_storage_class", &self.partition.storage_class)
            .field(
                "partition_replication_factor",
                &self.partition.replication_factor,
            )
            .field("cluster_id", &self.cluster_id)
            .field("bind_ip", &self.bind_ip)
            .field("advertise_host", &self.advertise_host)
            .field("kafka_port", &self.kafka_port)
            .field("advertise_kafka_port", &self.advertise_kafka_port)
            .field("mqtt_port", &self.mqtt_port)
            .field("advertise_mqtt_port", &self.advertise_mqtt_port)
            .field("mesh_port", &self.mesh_port)
            .field("advertise_vip", &self.advertise_vip)
            .field("advertise_vip_port", &self.advertise_vip_port)
            .field("rack", &self.rack)
            .field("health_port", &self.health_port)
            .field("stream_manager_addrs", &self.stream_manager_addrs)
            .field("mysql_host", &self.mysql_host)
            .field("mysql_port", &self.mysql_port)
            .field("mysql_user", &self.mysql_user)
            .field_with("mysql_password", |f| f.write_str("<redacted>"))
            .field("mysql_database", &self.mysql_database)
            .field("mysql_max_connections", &self.mysql_max_connections)
            .field("auto_create_topics_enable", &self.auto_create_topics_enable)
            .field("default_num_partitions", &self.default_num_partitions)
            .field(
                "default_replication_factor",
                &self.default_replication_factor,
            )
            .field("default_storage_class", &self.default_storage_class)
            .field("default_timestamp_type", &self.default_timestamp_type)
            .field("default_retention_ms", &self.default_retention_ms)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("mqtt_max_packet_bytes", &self.mqtt_max_packet_bytes)
            .field("mqtt_max_qos", &self.mqtt_max_qos)
            .field("mqtt_tls_configured", &self.mqtt_tls_certs_configured())
            .field("mqtt_tls_port", &self.mqtt_tls_port)
            .field("mqtt_ws_enabled", &self.mqtt_ws_enabled)
            .field("mqtt_ws_port", &self.mqtt_ws_port)
            .field("mqtt_wss_port", &self.mqtt_wss_port)
            .field("atg_generalize_thresholds", &self.atg_generalize_thresholds)
            .field("default_cache_extents", &self.default_cache_extents)
            .field(
                "default_min_extent_capacity",
                &self.default_min_extent_capacity,
            )
            .field(
                "default_max_extent_capacity",
                &self.default_max_extent_capacity,
            )
            .field("stats_level", &self.stats_level)
            .field("slow_request_threshold_us", &self.slow_request_threshold_us)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn obsolete_local_kv_and_partition_host_are_rejected() {
        for bad in [
            r#"
            [local_kv]
            mode = "open"
            object_store_url = "file:///data/kv/shard-0"
            generation = "031e68b6-5fcd-4489-b1f0-7da08bc6a1c1"
            range = { id = 17, table = 11 }
            replication_factor = 3
            max_in_flight = 1
            keepalive_ms = 5000
            "#,
            r#"
            [partition]
            manager_addrs = ["127.0.0.1:7900"]
            port = 7921
            rpc_key_env = "LAKE_PS_RPC_KEY"
            [partition.host]
            listen = "127.0.0.1:7921"
            "#,
            r#"
            [partition]
            managers = { cluster = "lake-stream-cluster", endpoints = ["127.0.0.1:7900"] }
            port = 7921
            rpc_key_env = "LAKE_PS_RPC_KEY"
            "#,
        ] {
            assert!(
                toml::from_str::<BrokerConfig>(bad).is_err(),
                "accepted obsolete config: {bad}"
            );
        }
    }

    #[test]
    fn debug_redacts_secrets() {
        let cfg = BrokerConfig {
            mysql_password: "super-secret-password".to_string(),
            ..Default::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-password"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn mysql_url_percent_encodes_special_credential_chars() {
        let cfg = BrokerConfig {
            mysql_user: "app@user:1".to_string(),
            mysql_password: "p@ss:w/rd?a#b%\"$".to_string(),
            mysql_host: "db.internal".to_string(),
            mysql_port: 3306,
            mysql_database: "lake_stream".to_string(),
            ..Default::default()
        };
        let url = cfg.mysql_url();
        let opts = mysql_async::Opts::from_url(&url).expect("percent-encoded URL must parse");
        assert_eq!(opts.user(), Some("app@user:1"));
        assert_eq!(opts.pass(), Some("p@ss:w/rd?a#b%\"$"));
    }
}
