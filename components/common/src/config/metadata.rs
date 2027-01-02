use serde::{Deserialize, Serialize};
use std::fmt::Debug;

use super::{env_string, env_u16, env_u64};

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

/// Default TCP port for the Partition Manager general (ordinary/bulk) control endpoint.
pub const DEFAULT_PM_PORT: u16 = 7900;

/// Default TCP port for the Partition Manager dedicated lifecycle control endpoint.
pub const DEFAULT_PM_LIFECYCLE_PORT: u16 = 7901;

/// Default internal PM-to-PM peer / Raft port.
pub const DEFAULT_PM_RAFT_PORT: u16 = 7911;

/// Default MySQL leadership lease duration (ms) for Partition Manager.
pub const DEFAULT_PM_LEASE_MS: u64 = 3_000;

/// Metadata storage backend selected by `StreamManager` or `PartitionManager`.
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
    pub(super) fn from_env_str(val: &str) -> Self {
        match val.trim().to_ascii_lowercase().as_str() {
            "raft" => Self::Raft,
            _ => Self::Mysql,
        }
    }
}

/// Reusable MySQL / OceanBase (MySQL-compatible) connection settings shared by
/// [`super::StreamManagerConfig`] and [`super::PartitionManagerConfig`].
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct MysqlConfig {
    /// MySQL host. Defaults to `MYSQL_HOST` or `"localhost"`.
    pub mysql_host: String,
    /// MySQL port. Defaults to `MYSQL_PORT` or `3306`.
    pub mysql_port: u16,
    /// MySQL username. Defaults to `MYSQL_USER` or `"root"`.
    pub mysql_username: String,
    /// MySQL password. Defaults to `MYSQL_PASSWORD` or `"password"`.
    pub mysql_password: String,
    /// MySQL database name. Defaults to `MYSQL_DATABASE` or `"lake_stream"`.
    pub mysql_database: String,
    /// Maximum MySQL connection pool size. Defaults to 32.
    pub mysql_max_connections: u32,
}

impl Default for MysqlConfig {
    fn default() -> Self {
        Self {
            mysql_host: env_string("MYSQL_HOST", "localhost"),
            mysql_port: env_u16("MYSQL_PORT", 3306),
            mysql_username: env_string("MYSQL_USER", "root"),
            mysql_password: env_string("MYSQL_PASSWORD", "password"),
            mysql_database: env_string("MYSQL_DATABASE", "lake_stream"),
            mysql_max_connections: 32,
        }
    }
}

impl Debug for MysqlConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MysqlConfig")
            .field("mysql_host", &self.mysql_host)
            .field("mysql_port", &self.mysql_port)
            .field("mysql_username", &self.mysql_username)
            .field_with("mysql_password", |f| f.write_str("<redacted>"))
            .field("mysql_database", &self.mysql_database)
            .field("mysql_max_connections", &self.mysql_max_connections)
            .finish()
    }
}

impl MysqlConfig {
    /// Build the MySQL connection URL from individual fields, percent-encoding username and
    /// password so OceanBase tenant logins (`root@tenant`) and special characters parse cleanly.
    pub fn url(&self) -> String {
        let user = urlencoding::encode(&self.mysql_username);
        let pass = urlencoding::encode(&self.mysql_password);
        format!(
            "mysql://{}:{}@{}:{}/{}",
            user, pass, self.mysql_host, self.mysql_port, self.mysql_database
        )
    }

    /// Validate connection parameters before opening a pool.
    pub fn validate(&self) -> Result<(), String> {
        if self.mysql_host.is_empty() {
            return Err("mysql_host must be non-empty".to_string());
        }
        if self.mysql_database.is_empty() {
            return Err("mysql_database must be non-empty".to_string());
        }
        if self.mysql_max_connections == 0 {
            return Err("mysql_max_connections must be >= 1".to_string());
        }
        Ok(())
    }
}

/// Static peer entry for bootstrapping an embedded Raft cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftPeerConfig {
    /// Unique non-zero Raft voter node ID (`>= 1`).
    pub node_id: u64,
    /// Internal peer / Raft TCP address (`host:raft_port`).
    pub raft_addr: String,
    /// Public client / ExtentNode RPC address (`host:port`; optional for PM).
    #[serde(default)]
    pub rpc_addr: String,
}

/// Reusable embedded OpenRaft consensus settings shared by [`super::StreamManagerConfig`]
/// and [`super::PartitionManagerConfig`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct RaftConfig {
    /// Unique non-zero Raft voter node ID (`>= 1`).
    pub raft_node_id: u64,
    /// Internal peer / Raft TCP listener port. Defaults to `9802`.
    pub raft_port: u16,
    /// Local directory for RocksDB state and Raft snapshots.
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
}

impl Default for RaftConfig {
    fn default() -> Self {
        Self {
            raft_node_id: 1,
            raft_port: DEFAULT_SM_RAFT_PORT,
            raft_data_dir: String::new(),
            raft_peers: Vec::new(),
            raft_heartbeat_interval_ms: DEFAULT_RAFT_HEARTBEAT_INTERVAL_MS,
            raft_election_timeout_min_ms: DEFAULT_RAFT_ELECTION_TIMEOUT_MIN_MS,
            raft_election_timeout_max_ms: DEFAULT_RAFT_ELECTION_TIMEOUT_MAX_MS,
            raft_snapshot_logs_threshold: DEFAULT_RAFT_SNAPSHOT_LOGS_THRESHOLD,
        }
    }
}

impl RaftConfig {
    pub(super) fn from_sm_env() -> Self {
        let raft_peers = std::env::var("SM_RAFT_PEERS")
            .ok()
            .map(|v| parse_raft_peers_env(&v))
            .unwrap_or_default();
        Self {
            raft_node_id: env_u64("SM_RAFT_NODE_ID", 1),
            raft_port: env_u16("SM_RAFT_PORT", DEFAULT_SM_RAFT_PORT),
            raft_data_dir: env_string("SM_RAFT_DATA_DIR", ""),
            raft_peers,
            ..Self::default()
        }
    }
}

/// Parse `SM_RAFT_PEERS` formatted as comma-separated entries:
/// `1=10.0.0.1:9802@10.0.0.1:9800,2=10.0.0.2:9802@10.0.0.2:9800`
/// (the `@rpc_addr` suffix is optional).
pub(super) fn parse_raft_peers_env(raw: &str) -> Vec<RaftPeerConfig> {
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
