//! Embedded Partition Server and routed KV client configuration.

use std::io;

use common::config::MAX_REPLICATION_FACTOR;
use partition_client::Managers;
use partition_client::control::Server;
use partition_client::rpc::MAX_TIMEOUT_MS;
use partition_server::{
    DEFAULT_RECEIPT_TTL_MS, HostConfig, MIN_RECEIPT_TTL_MS, SlateDbConfig, WalStorageClass,
};
use serde::Deserialize;

pub const DEFAULT_PARTITION_TIMEOUT_MS: u64 = 5_000;
pub const DEFAULT_PARTITION_REPLICATION_FACTOR: u8 = 3;
pub const DEFAULT_PARTITION_MAX_IN_FLIGHT: usize = 1;
pub const DEFAULT_PARTITION_KEEPALIVE_MS: u64 = 5_000;
pub const DEFAULT_PARTITION_CONCURRENCY: usize = 64;
pub const DEFAULT_PARTITION_L0_FLUSH_INTERVAL_SECS: u64 = 300;

/// Mandatory embedded Partition Server and routed KV client configuration.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PartitionConfig {
    /// Partition Manager general (ordinary/bulk) control endpoints (`host:port`).
    pub manager_addrs: Vec<String>,
    /// Partition Manager dedicated lifecycle endpoints (`host:port`) for placement, PS heartbeats,
    /// and broker registration/renewal. Must be disjoint from `manager_addrs`.
    pub lifecycle_manager_addrs: Vec<String>,
    /// Partition Server RPC TCP listener port (must be nonzero in TOML; `0` binds ephemeral in tests).
    pub port: u16,
    /// Environment variable name holding the shared PS RPC HMAC key (>= 32 bytes).
    pub rpc_key_env: String,
    /// Client RPC deadline timeout in milliseconds.
    pub timeout_ms: u64,
    /// LakeStream WAL replication factor for hosted ranges (default `3`).
    pub replication_factor: u8,
    /// Maximum concurrent in-flight WAL appends per hosted range (`1..=5`, default `1`).
    pub max_in_flight: usize,
    /// LakeStream WAL producer keepalive interval in milliseconds (default `5000`).
    pub keepalive_ms: u64,
    /// Maximum concurrent RPC dispatch slots on this Partition Server (`1..=4096`, default `64`).
    pub concurrency: usize,
    /// Periodic dirty-only L0 memtable flush interval in seconds (`0` disables; default `300`).
    pub l0_flush_interval_secs: u64,
    /// LakeStream storage class for hosted range WAL streams (`journal_s3` default, or `s3`).
    pub storage_class: WalStorageClass,
    /// Failure domain (AZ / rack) advertised in PS heartbeats for placement/failover spread.
    pub failure_domain: String,
    /// Maximum ranges this host can serve (`0` = default `64`).
    pub capacity_ranges: u32,
    /// Per-group idempotency receipt TTL in milliseconds (`0` = default 1 hour, minimum `60000`).
    pub receipt_ttl_ms: u64,
    /// Optional SlateDB L0 memtable, backpressure, and compactor tuning (`partition.slatedb.*`).
    #[serde(default)]
    pub slatedb: SlateDbConfig,
}

impl Default for PartitionConfig {
    fn default() -> Self {
        Self {
            manager_addrs: Vec::new(),
            lifecycle_manager_addrs: Vec::new(),
            port: 0,
            rpc_key_env: String::new(),
            timeout_ms: DEFAULT_PARTITION_TIMEOUT_MS,
            replication_factor: DEFAULT_PARTITION_REPLICATION_FACTOR,
            max_in_flight: DEFAULT_PARTITION_MAX_IN_FLIGHT,
            keepalive_ms: DEFAULT_PARTITION_KEEPALIVE_MS,
            concurrency: DEFAULT_PARTITION_CONCURRENCY,
            l0_flush_interval_secs: DEFAULT_PARTITION_L0_FLUSH_INTERVAL_SECS,
            storage_class: WalStorageClass::JournalS3,
            failure_domain: String::new(),
            capacity_ranges: 0,
            receipt_ttl_ms: DEFAULT_RECEIPT_TTL_MS,
            slatedb: SlateDbConfig::default(),
        }
    }
}

fn invalid_io(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl PartitionConfig {
    pub fn managers(&self, cluster_id: &str) -> Managers {
        Managers {
            cluster: cluster_id.to_owned(),
            endpoints: self.manager_addrs.clone(),
            lifecycle_endpoints: self.lifecycle_manager_addrs.clone(),
        }
    }

    pub fn bind_addr(&self, bind_ip: &str) -> String {
        format!("{bind_ip}:{}", self.port)
    }

    pub(crate) fn validate(&self, require_port: bool) -> io::Result<()> {
        if self.manager_addrs.is_empty()
            || self.manager_addrs.len() > 16
            || self.manager_addrs.iter().any(|addr| addr.trim().is_empty())
        {
            return Err(invalid_io("partition.manager_addrs is required"));
        }
        if self.lifecycle_manager_addrs.is_empty()
            || self.lifecycle_manager_addrs.len() > 16
            || self
                .lifecycle_manager_addrs
                .iter()
                .any(|addr| addr.trim().is_empty())
        {
            return Err(invalid_io("partition.lifecycle_manager_addrs is required"));
        }
        for ep in &self.manager_addrs {
            let trimmed = ep.trim();
            if self
                .lifecycle_manager_addrs
                .iter()
                .any(|le| le.trim() == trimmed)
            {
                return Err(invalid_io(
                    "partition.manager_addrs and partition.lifecycle_manager_addrs must be distinct",
                ));
            }
        }
        if require_port && self.port == 0 {
            return Err(invalid_io("partition.port must be nonzero"));
        }
        if self.rpc_key_env.trim().is_empty() {
            return Err(invalid_io("partition.rpc_key_env is required"));
        }
        if !(1..=MAX_TIMEOUT_MS).contains(&self.timeout_ms) {
            return Err(invalid_io("invalid partition.timeout_ms"));
        }
        if self.storage_class == WalStorageClass::Memory
            || !(1..=MAX_REPLICATION_FACTOR).contains(&usize::from(self.replication_factor))
        {
            return Err(invalid_io(
                "partition requires a durable WAL and supported replication factor",
            ));
        }
        if !(1..=5).contains(&self.max_in_flight) {
            return Err(invalid_io("partition.max_in_flight must be in 1..=5"));
        }
        if self.keepalive_ms == 0 {
            return Err(invalid_io("partition.keepalive_ms must be nonzero"));
        }
        if !(1..=4096).contains(&self.concurrency) {
            return Err(invalid_io("partition.concurrency must be in 1..=4096"));
        }
        if self.receipt_ttl_ms != 0 && self.receipt_ttl_ms < MIN_RECEIPT_TTL_MS {
            return Err(invalid_io(
                "partition.receipt_ttl_ms must be 0 or at least 60000 ms",
            ));
        }
        self.slatedb
            .validate()
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err.to_string()))?;
        Ok(())
    }

    pub(super) fn host_config(&self, server: Server, listen: String) -> HostConfig {
        HostConfig {
            server,
            listen,
            replication_factor: self.replication_factor,
            max_in_flight: self.max_in_flight,
            keepalive_ms: self.keepalive_ms,
            concurrency: self.concurrency,
            l0_flush_interval_secs: self.l0_flush_interval_secs,
            storage_class: self.storage_class,
            failure_domain: self.failure_domain.clone(),
            capacity_ranges: self.capacity_ranges,
            receipt_ttl_ms: self.receipt_ttl_ms,
            slatedb: self.slatedb.clone(),
            db_cache: None,
        }
    }
}
