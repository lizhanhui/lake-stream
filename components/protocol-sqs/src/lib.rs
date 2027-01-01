//! SQS protocol adapter for the unified broker.
mod attributes;
mod auth;
mod clock;
mod codec;
mod dispatch;
mod errors;
mod forward;
mod queue;
mod server;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use broker_core::BrokerContext;
use broker_core::config::sqs::{SqsConfig, default_max_in_flight, default_max_live_bytes};
use broker_core::metrics::ProtocolHealth;
use broker_core::sqs_peer::SqsPeerRpc;
use client::ClusterClient;
use common::types::StorageClass;
use http::Uri;
use partition_client::{PartitionClient, PartitionKey, TableId};
use tokio::sync::{Semaphore, watch};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use self::auth::Auth;
pub use self::errors::{Error, Result};
use self::queue::{Store, Tokens};
pub use self::server::SqsServer;

const PARKED: usize = 1024;
const INBOUND: usize = 128 * 1024 * 1024;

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

fn validate(config: &SqsConfig, cluster: &str) -> Result<()> {
    let uri = config
        .origin
        .parse::<Uri>()
        .map_err(|_| Error::InvalidAddress)?;
    let authority = uri.authority().ok_or(Error::InvalidAddress)?;
    let scheme = if config.development_http {
        "http"
    } else {
        "https"
    };
    if config.origin != format!("{scheme}://{authority}")
        || authority.as_str().contains('@')
        || authority.host().is_empty()
        || (config.development_http
            && (!config.listen.ip().is_loopback()
                || !matches!(authority.host(), "localhost" | "127.0.0.1" | "[::1]")))
    {
        return Err(Error::InvalidAddress);
    }
    if !config.acknowledge_no_sse
        || config.table <= 1
        || config.max_in_flight == 0
        || config.max_live_bytes == 0
        || cluster.is_empty()
        || cluster.len() > 256
        || config.region.is_empty()
        || config.region.len() > 64
        || !config
            .region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || config.identities.iter().any(|id| id.principal.len() > 256)
    {
        return Err(Error::InvalidSecurity);
    }
    Ok(())
}
pub struct SqsContext {
    config: SqsConfig,
    auth: Auth,
    provider: Arc<dyn PolicyProvider>,
    store: Store,
    peer_rpc: Option<Arc<SqsPeerRpc>>,
    metrics: server::Metrics,
    shutdown: CancellationToken,
    health: watch::Sender<bool>,
    active: Semaphore,
    parked: Semaphore,
    outbound: Arc<Semaphore>,
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl SqsContext {
    fn from_context(
        broker: &BrokerContext,
        provider: Arc<dyn PolicyProvider>,
    ) -> Result<Arc<Self>> {
        let config = broker.config.sqs.clone().ok_or(Error::InvalidAddress)?;
        Self::new_with_provider_and_peer_rpc(
            broker.config.cluster_id.clone(),
            config,
            broker.kv.clone(),
            broker.log_manager.cluster_client().clone(),
            broker.config.partition.storage_class.as_storage_class(),
            provider,
            Some(broker.sqs_peer_rpc()),
        )
    }

    pub fn new_with_provider(
        cluster_id: String,
        config: SqsConfig,
        kv: PartitionClient,
        client: Arc<ClusterClient>,
        storage_class: StorageClass,
        provider: Arc<dyn PolicyProvider>,
    ) -> Result<Arc<Self>> {
        Self::new_with_provider_and_peer_rpc(
            cluster_id,
            config,
            kv,
            client,
            storage_class,
            provider,
            None,
        )
    }

    fn new_with_provider_and_peer_rpc(
        cluster_id: String,
        config: SqsConfig,
        kv: PartitionClient,
        client: Arc<ClusterClient>,
        storage_class: StorageClass,
        provider: Arc<dyn PolicyProvider>,
        peer_rpc: Option<Arc<SqsPeerRpc>>,
    ) -> Result<Arc<Self>> {
        validate(&config, &cluster_id)?;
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
            Arc::new(queue::CachedPayloadLog::new(client, storage_class)),
            TableId(config.table),
            &cluster_id,
            &config.region,
            Arc::new(clock),
            tokens,
        );
        store.max_in_flight = config.max_in_flight;
        store.max_live_bytes = config.max_live_bytes;
        let context = Self {
            active: Semaphore::new(config.max_active_requests),
            parked: Semaphore::new(PARKED),
            outbound: Arc::new(Semaphore::new(config.max_outbound_bytes)),
            config,
            auth,
            provider,
            store,
            peer_rpc,
            metrics: server::Metrics::default(),
            shutdown: CancellationToken::new(),
            health: watch::channel(false).0,
        };
        Ok(Arc::new(context))
    }
    pub fn metrics(&self) -> String {
        let mut text = self.metrics.render();
        text.push_str(&self.store.stats.render());
        text.push_str(&format!(
            "sqs_active_requests {}\nsqs_parked_receives {}\n",
            self.config
                .max_active_requests
                .saturating_sub(self.active.available_permits()),
            PARKED.saturating_sub(self.parked.available_permits())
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
impl ProtocolHealth for SqsContext {
    fn ready(&self) -> bool {
        self.ready()
    }
    fn metrics(&self) -> String {
        self.metrics()
    }
}
