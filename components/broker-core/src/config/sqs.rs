use std::env;
use std::io;
use std::net::SocketAddr;

use partition_server::WalStorageClass;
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

pub fn default_max_active_requests() -> usize {
    128
}

pub fn default_max_outbound_bytes() -> usize {
    112 * 1024 * 1024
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

fn default_enable_owner_affinity() -> bool {
    true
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
    #[serde(default = "default_max_active_requests")]
    pub max_active_requests: usize,
    #[serde(default = "default_max_outbound_bytes")]
    pub max_outbound_bytes: usize,
    #[serde(default)]
    pub development_http: bool,
    #[serde(default)]
    pub enable_query: bool,
    #[serde(default)]
    pub enable_fifo: bool,
    #[serde(default)]
    pub enable_dlq: bool,
    /// Enable single-hop HMAC-authenticated owner-broker forwarding for queue-scoped SQS actions (default `true`).
    #[serde(default = "default_enable_owner_affinity")]
    pub enable_owner_affinity: bool,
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
    pub(super) fn validate_sqs_only(&self) -> io::Result<()> {
        let Some(sqs) = &self.sqs else { return Ok(()) };
        if !matches!(
            self.partition.storage_class,
            WalStorageClass::JournalS3 | WalStorageClass::S3
        ) || self.partition.replication_factor < 3
        {
            return Err(invalid(
                "SQS requires JournalS3 or S3 with at least three replicas",
            ));
        }
        if sqs.table <= 1 || sqs.table == self.mqtt_retained_table_id {
            return Err(invalid("SQS requires a dedicated KV table"));
        }
        if !(16..=4096).contains(&sqs.max_active_requests) {
            return Err(invalid("sqs.max_active_requests must be in 16..=4096"));
        }
        const MIB: usize = 1024 * 1024;
        if !(16 * MIB..=1024 * MIB).contains(&sqs.max_outbound_bytes) {
            return Err(invalid("sqs.max_outbound_bytes must be in 16 MiB..=1 GiB"));
        }
        let rpc = env::var_os(&self.partition.rpc_key_env);
        let shared = |key: &str| {
            key == self.partition.rpc_key_env || (rpc.is_some() && env::var_os(key) == rpc)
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
        Ok(())
    }
}
