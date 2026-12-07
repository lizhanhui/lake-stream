use std::fmt;

use common::config::detect_local_ip;
use common::types::{ExtentPolicy, StorageClass, TimestampType};
use serde::Deserialize;

pub const DEFAULT_KAFKA_PORT: u16 = 9092;
pub const DEFAULT_MQTT_PORT: u16 = 1883;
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
pub const DEFAULT_ATG_MIN_EXTENT_CAPACITY: u32 = 256 * 1024; // 256 KiB
pub const DEFAULT_ATG_MAX_EXTENT_CAPACITY: u32 = 16 * 1024 * 1024; // 16 MiB

/// Actual bound listener ports passed into [`crate::BrokerContext::start`].
#[derive(Debug, Clone, Copy, Default)]
pub struct BoundBrokerPorts {
    pub kafka_port: u16,
    pub mqtt_port: u16,
    pub mesh_port: u16,
}

/// Configuration for a stateless `lake-broker` node (Kafka + MQTT unified broker).
#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct BrokerConfig {
    /// Positive integer broker ID (`0` = auto-allocate on startup).
    pub broker_id: i32,
    /// Logical cluster identifier advertised in Kafka `MetadataResponse` and used as KV prefix.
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
    /// Default LakeStream storage class (`0 = S3`, `1 = Memory`).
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
    /// External distributed KV store backend (`"memory"` for local dev/CI, `"tikv"` for production).
    pub kv_backend: String,
    /// TiKV PD endpoints (`host:port`) when `kv_backend = "tikv"`.
    pub tikv_pd_endpoints: Vec<String>,
    /// TiKV request timeout in milliseconds.
    pub tikv_timeout_ms: u64,
    /// Optional TiKV mTLS CA certificate path (injected via environment / secret mount).
    pub tikv_ca_path: Option<String>,
    /// Optional TiKV mTLS client certificate path.
    pub tikv_cert_path: Option<String>,
    /// Optional TiKV mTLS client private key path.
    pub tikv_key_path: Option<String>,
    /// Optional TiKV API v2 keyspace name.
    pub tikv_keyspace: Option<String>,
    /// Optional OTLP tracing endpoint.
    pub otlp_endpoint: Option<String>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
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
            allow_anonymous: true,
            audit_log_enabled: true,
            mqtt_qos0_max_in_flight: DEFAULT_MQTT_QOS0_MAX_IN_FLIGHT,
            atg_generalize_thresholds: vec![100, 10],
            atg_min_extent_capacity: DEFAULT_ATG_MIN_EXTENT_CAPACITY,
            atg_max_extent_capacity: DEFAULT_ATG_MAX_EXTENT_CAPACITY,
            kv_backend: "memory".to_string(),
            tikv_pd_endpoints: vec!["127.0.0.1:2379".to_string()],
            tikv_timeout_ms: 5_000,
            tikv_ca_path: None,
            tikv_cert_path: None,
            tikv_key_path: None,
            tikv_keyspace: None,
            otlp_endpoint: None,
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
}

impl fmt::Debug for BrokerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerConfig")
            .field("broker_id", &self.broker_id)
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
            .field("mysql_password", &"<redacted>")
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
            .field("atg_generalize_thresholds", &self.atg_generalize_thresholds)
            .field("kv_backend", &self.kv_backend)
            .field("tikv_pd_endpoints", &self.tikv_pd_endpoints)
            .field(
                "tikv_tls_configured",
                &(self.tikv_ca_path.is_some()
                    && self.tikv_cert_path.is_some()
                    && self.tikv_key_path.is_some()),
            )
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_redacts_secrets_and_tls_paths() {
        let cfg = BrokerConfig {
            mysql_password: "super-secret-password".to_string(),
            tikv_key_path: Some("/secret/private/tikv.key".to_string()),
            ..Default::default()
        };
        let rendered = format!("{cfg:?}");
        assert!(!rendered.contains("super-secret-password"));
        assert!(!rendered.contains("/secret/private/tikv.key"));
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
