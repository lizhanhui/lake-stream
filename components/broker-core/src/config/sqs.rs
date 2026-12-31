use std::env;
use std::io;
use std::net::SocketAddr;

use partition_server::{OpenMode, WalStorageClass};
use serde::Deserialize;

use super::BrokerConfig;

#[cfg(test)]
mod tests;

pub fn default_max_in_flight() -> usize {
    120_000
}

pub fn default_max_live_bytes() -> u64 {
    16 * 1024 * 1024 * 1024
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdentityConfig {
    pub account: String,
    pub principal: String,
    pub access_key_env: String,
    pub secret_key_env: String,
    pub token_env: Option<String>,
    pub not_before_ms: Option<u64>,
    pub expires_at_ms: Option<u64>,
    pub actions: Vec<String>,
    pub queue_prefix: String,
}

fn default_table() -> u32 {
    20
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqsConfig {
    /// Create missing range sentinels on initial provisioning only.
    #[serde(default)]
    pub provision: bool,
    pub listen: SocketAddr,
    pub origin: String,
    pub region: String,
    #[serde(default = "default_table")]
    pub table: u32,
    #[serde(default = "default_max_in_flight")]
    pub max_in_flight: usize,
    #[serde(default = "default_max_live_bytes")]
    pub max_live_bytes: u64,
    #[serde(default)]
    pub development_http: bool,
    #[serde(default)]
    pub enable_query: bool,
    #[serde(default)]
    pub enable_fifo: bool,
    #[serde(default)]
    pub enable_dlq: bool,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub acknowledge_no_sse: bool,
    pub receipt_key_env: String,
    pub pagination_key_env: String,
    #[serde(default)]
    pub previous_receipt_key_envs: Vec<String>,
    #[serde(default)]
    pub previous_pagination_key_envs: Vec<String>,
    pub identities: Vec<IdentityConfig>,
}
fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl BrokerConfig {
    pub fn validate_sqs(&self) -> io::Result<()> {
        let Some(sqs) = &self.sqs else { return Ok(()) };
        if self.mqtt_port > 0 && self.local_kv.is_some() {
            return Err(invalid(
                "MQTT and SQS require separate tables routed via partition",
            ));
        }
        if self.cluster_id.trim().is_empty()
            || self.stream_manager_addrs.is_empty()
            || self
                .stream_manager_addrs
                .iter()
                .any(|addr| addr.trim().is_empty())
        {
            return Err(invalid("cluster_id and stream_manager_addrs are required"));
        }
        if self.partition.is_some() == self.local_kv.is_some() {
            return Err(invalid("configure exactly one of partition or local_kv"));
        }
        if let Some(cfg) = &self.partition
            && (cfg.managers.cluster != self.cluster_id || cfg.managers.endpoints.is_empty())
        {
            return Err(invalid("PM endpoints and matching cluster_id are required"));
        }
        let host = self.partition.as_ref().and_then(|p| p.host.as_ref());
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
        if let Some(host) = host {
            let listen = host
                .listen
                .parse::<SocketAddr>()
                .map_err(|_| invalid("invalid partition.host.listen"))?;
            ports.push(listen.port());
            if host.storage_class != WalStorageClass::JournalS3 || host.replication_factor < 3 {
                return Err(invalid(
                    "partition.host requires JournalS3 with at least three replicas",
                ));
            }
        }
        ports.push(sqs.listen.port());
        if sqs.table <= 1 || sqs.table == self.mqtt_retained_table_id {
            return Err(invalid("SQS requires a dedicated KV table"));
        }
        if let Some(local) = &self.local_kv {
            if local.range.table.0 != sqs.table
                || local.range.lower.is_some()
                || local.range.upper.is_some()
            {
                return Err(invalid("local_kv must cover the full SQS table"));
            }
            if local.storage_class != WalStorageClass::JournalS3 || local.replication_factor < 3 {
                return Err(invalid(
                    "local_kv requires JournalS3 with at least three replicas",
                ));
            }
            if matches!(local.mode, OpenMode::Create) && !sqs.provision {
                return Err(invalid("local_kv creation requires explicit provisioning"));
            }
        }
        if let Some(partition) = &self.partition {
            let rpc = env::var_os(&partition.rpc_key_env);
            let shared = |key: &str| {
                key == partition.rpc_key_env || (rpc.is_some() && env::var_os(key) == rpc)
            };
            if shared(&sqs.receipt_key_env)
                || shared(&sqs.pagination_key_env)
                || sqs
                    .previous_receipt_key_envs
                    .iter()
                    .chain(&sqs.previous_pagination_key_envs)
                    .any(|key| shared(key))
                || sqs.identities.iter().any(|id| {
                    shared(&id.access_key_env)
                        || shared(&id.secret_key_env)
                        || id.token_env.as_deref().is_some_and(shared)
                })
            {
                return Err(invalid(
                    "PS RPC keys must be independent of SQS credentials",
                ));
            }
        }
        ports.sort_unstable();
        if ports.contains(&0) || ports.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(invalid("listener ports must be distinct and nonzero"));
        }
        Ok(())
    }
}
