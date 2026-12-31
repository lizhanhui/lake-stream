//! SQL-independent SQS protocol adapter.
mod attributes;
mod auth;
mod clock;
mod codec;
mod dispatch;
mod errors;
mod queue;
mod server;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_kv::{PartitionClient, PartitionKey, TableId};
use client::ClusterClient;
use http::Uri;
use serde::Deserialize;
use tokio::sync::{Semaphore, watch};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use self::auth::Auth;
pub use self::errors::{Error, Result};
use self::queue::{Store, Tokens};
pub use self::server::SqsServer;

const ACTIVE: usize = 128;
const PARKED: usize = 1024;
const INBOUND: usize = 128 * 1024 * 1024;
const OUTBOUND: usize = 112 * 1024 * 1024;

fn default_max_in_flight() -> usize {
    120_000
}

fn default_max_live_bytes() -> u64 {
    16 * 1024 * 1024 * 1024
}

/// An authenticated SQS grant check. No signing credentials are exposed.
#[derive(Debug)]
pub struct PolicyRequest<'a> {
    pub account: &'a str,
    pub principal: &'a str,
    pub region: &'a str,
    /// SQS grant name, e.g. `SendMessage` for both single and batch sends.
    pub action: &'a str,
    /// Queue name, or `None` for the account-level `ListQueues` check.
    pub queue: Option<&'a str>,
}

/// Optional additional authorization after configured identity grants.
/// Checks run inline, including for each list candidate, and must not block.
pub trait PolicyProvider: Send + Sync {
    fn allows(&self, request: &PolicyRequest<'_>) -> bool;
}

/// Adds no restrictions beyond the endpoint's existing identity checks.
#[derive(Default)]
pub struct AllowAllProvider;

impl PolicyProvider for AllowAllProvider {
    fn allows(&self, _: &PolicyRequest<'_>) -> bool {
        true
    }
}

#[derive(Deserialize)]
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqsConfig {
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
impl SqsConfig {
    fn validate(&self, cluster: &str) -> Result<()> {
        let uri = self
            .origin
            .parse::<Uri>()
            .map_err(|_| Error::InvalidAddress)?;
        let authority = uri.authority().ok_or(Error::InvalidAddress)?;
        let scheme = if self.development_http {
            "http"
        } else {
            "https"
        };
        if self.origin != format!("{scheme}://{authority}")
            || authority.as_str().contains('@')
            || authority.host().is_empty()
            || (self.development_http
                && (!self.listen.ip().is_loopback()
                    || !matches!(authority.host(), "localhost" | "127.0.0.1" | "[::1]")))
        {
            return Err(Error::InvalidAddress);
        }
        if !self.acknowledge_no_sse
            || self.table <= 1
            || self.max_in_flight == 0
            || self.max_live_bytes == 0
            || cluster.is_empty()
            || cluster.len() > 256
            || self.region.is_empty()
            || self.region.len() > 64
            || !self
                .region
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || self.identities.iter().any(|id| id.principal.len() > 256)
        {
            return Err(Error::InvalidSecurity);
        }
        Ok(())
    }
}

pub struct SqsContext {
    config: SqsConfig,
    auth: Auth,
    provider: Arc<dyn PolicyProvider>,
    store: Store,
    metrics: server::Metrics,
    shutdown: CancellationToken,
    health: watch::Sender<bool>,
    active: Semaphore,
    parked: Semaphore,
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl SqsContext {
    pub fn new(
        cluster_id: String,
        config: SqsConfig,
        kv: PartitionClient,
        client: Arc<ClusterClient>,
    ) -> Result<Arc<Self>> {
        Self::new_with_provider(cluster_id, config, kv, client, Arc::new(AllowAllProvider))
    }

    pub fn new_with_provider(
        cluster_id: String,
        config: SqsConfig,
        kv: PartitionClient,
        client: Arc<ClusterClient>,
        provider: Arc<dyn PolicyProvider>,
    ) -> Result<Arc<Self>> {
        config.validate(&cluster_id)?;
        let auth = Auth::new(&config)?;
        let tokens = Tokens::load(&config)?;
        let start = std::time::Instant::now();
        let wall = now_ms();
        let clock = move || {
            let now = now_ms();
            if !clock::synchronized()
                || now.abs_diff(wall + start.elapsed().as_millis() as u64) > 250
            {
                return Err(Error::ServiceUnavailable);
            }
            Ok(now)
        };
        let mut store = Store::new(
            kv,
            client,
            TableId(config.table),
            &cluster_id,
            &config.region,
            Arc::new(clock),
            tokens,
        );
        store.max_in_flight = config.max_in_flight;
        store.max_live_bytes = config.max_live_bytes;
        let context = Self {
            config,
            auth,
            provider,
            store,
            metrics: server::Metrics::default(),
            shutdown: CancellationToken::new(),
            health: watch::channel(false).0,
            active: Semaphore::new(ACTIVE),
            parked: Semaphore::new(PARKED),
        };
        Ok(Arc::new(context))
    }
    pub fn metrics(&self) -> String {
        let mut text = self.metrics.render();
        text.push_str(&self.store.stats.render());
        text.push_str(&format!(
            "sqs_active_requests {}\nsqs_parked_receives {}\n",
            ACTIVE - self.active.available_permits(),
            PARKED - self.parked.available_permits()
        ));
        text
    }
    pub fn ready(&self) -> bool {
        *self.health.borrow()
            && !self.shutdown.is_cancelled()
            && self.store.now().is_ok_and(|now| self.auth.ready(now))
    }
    pub fn set_ready(&self, ready: bool) {
        self.health.send_if_modified(|value| {
            let changed = *value != ready;
            *value = ready;
            changed
        });
    }
    pub async fn probe(&self, provision: bool) -> Result<()> {
        self.probe_range(PartitionKey::new(0, ""), provision).await
    }
    pub async fn probe_range(&self, partition: PartitionKey, provision: bool) -> Result<()> {
        if !self.auth.ready(self.store.now()?) {
            return Err(Error::InvalidSecurity);
        }
        self.store.probe(partition, provision).await
    }
    async fn maintain(&self) {
        let mut health = self.health.subscribe();
        loop {
            tokio::select! {
                _=self.shutdown.cancelled()=>return,
                _=health.changed()=>(),
                _=async {
                    if self.ready() && self.store.sweep().await.is_err() {
                        self.store.stats.sweep_errors.fetch_add(1, Ordering::Relaxed);
                        log::warn!("SQS directory sweep deferred");
                    }
                    sleep(Duration::from_millis(250)).await;
                }=>(),
            }
        }
    }
}
