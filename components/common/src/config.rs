use serde::Deserialize;
use std::net::Ipv4Addr;

mod extent_node;
mod managers;
mod metadata;
mod object_storage;
mod rocksdb;

#[cfg(test)]
mod tests;

pub use extent_node::*;
pub use managers::{
    BrokerMetadataConfig, FailoverConfig, PartitionBound, PartitionManagerConfig,
    PartitionRangeConfig, PartitionTableConfig, PartitionWalClass, StreamManagerConfig,
};
pub use metadata::{
    DEFAULT_PM_LEASE_MS, DEFAULT_PM_LIFECYCLE_PORT, DEFAULT_PM_PORT, DEFAULT_PM_RAFT_PORT,
    DEFAULT_RAFT_ELECTION_TIMEOUT_MAX_MS, DEFAULT_RAFT_ELECTION_TIMEOUT_MIN_MS,
    DEFAULT_RAFT_HEARTBEAT_INTERVAL_MS, DEFAULT_RAFT_SNAPSHOT_LOGS_THRESHOLD, DEFAULT_SM_RAFT_PORT,
    MetadataBackendKind, MysqlConfig, RaftConfig, RaftPeerConfig,
};
pub use object_storage::{
    DEFAULT_S3_CONNECT_TIMEOUT_SECS, DEFAULT_S3_FLUSH_CONCURRENCY,
    DEFAULT_S3_OPERATION_ATTEMPT_TIMEOUT_SECS, DEFAULT_S3_READ_TIMEOUT_SECS, ObjectStorageConfig,
};
pub use rocksdb::{RocksDbCompression, RocksDbConfig, RocksDbLogLevel, RocksDbStatsLevel};

/// Default timeout for establishing an RPC TCP connection (LAN, RTT < 10ms).
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 500;

/// Default timeout for a single RPC request-response round trip.
/// Covers EN-to-EN operations (sub-ms) with generous headroom.
pub const DEFAULT_REQUEST_TIMEOUT_MS: u64 = 500;

/// Default timeout for SM-facing RPC requests that may involve MySQL transactions.
pub const DEFAULT_SM_REQUEST_TIMEOUT_MS: u64 = 5000;

/// Default timeout for replication quorum ACK (Primary waiting for Secondary watermarks).
pub const DEFAULT_REPLICATION_TIMEOUT_MS: u64 = 500;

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

pub(crate) fn env_string(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| default.to_string())
}

pub(crate) fn env_u16(key: &str, default: u16) -> u16 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub(crate) fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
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
