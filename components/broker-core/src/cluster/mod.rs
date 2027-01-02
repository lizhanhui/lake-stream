mod kafka;
mod store;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::{error, info, warn};
use parking_lot::RwLock;
use partition_client::broker::validate::validate_heartbeat_timing;
use partition_client::broker::{BrokerPolicy, Peer};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

pub use self::kafka::{KafkaBrokers, rendezvous_score};
use self::store::{
    check_incarnation_live, confirm_target_expired, fetch_live_brokers, register_broker_node,
    renew_broker_lease, stop_local_peer,
};
pub use self::store::{cluster_now_ms, gc_incarnation_deaths_except, owner_death_and_now};
use crate::config::BoundBrokerPorts;
use crate::errors::{BrokerError, InvalidConfigSnafu};
use crate::metadata::BrokerMetadataStore;

pub const BROKER_STATE_ALIVE: u8 = 1;
pub const BROKER_STATE_DEAD: u8 = 2;

/// Descriptor of a live stateless `broker` node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrokerNodeInfo {
    pub broker_id: i32,
    pub host: String,
    pub kafka_port: u16,
    pub mqtt_port: u16,
    pub mesh_port: u16,
    /// Embedded PartitionServer advertised endpoint (`host:ps_port`), matching PM `Server.endpoint`.
    pub ps_endpoint: String,
    /// Whether this broker hosts an active SQS listener.
    pub sqs_enabled: bool,
    pub rack: String,
    pub incarnation_id: u64,
}

impl BrokerNodeInfo {
    pub fn mesh_addr(&self) -> Option<String> {
        if self.mesh_port == 0 {
            None
        } else {
            Some(format!("{}:{}", self.host, self.mesh_port))
        }
    }
}

/// Event emitted by [`BrokerRegistry`] whenever a previously live `(broker_id, incarnation_id)`
/// disappears from the live broker set (crash, heartbeat TTL expiry, restart, or graceful stop).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExpiredBrokerEvent {
    pub broker_id: i32,
    pub incarnation_id: u64,
}

/// A positive topology snapshot is not a renewal. Start the TTL before the
/// PM renewal RPC so network waits and delayed replies cannot extend it.
#[derive(Clone, Copy)]
enum Registration {
    ValidUntil(Instant),
    InvalidatedAt(Instant),
}

impl Registration {
    fn renewed(start: Instant, ttl: Duration) -> Self {
        start
            .checked_add(ttl)
            .map_or(Self::InvalidatedAt(start), Self::ValidUntil)
    }

    fn renew(&mut self, start: Instant, ttl: Duration) {
        if !matches!(self, Self::InvalidatedAt(at) if *at >= start) {
            *self = Self::renewed(start, ttl);
        }
    }

    fn deadline(self, now: Instant) -> Option<Instant> {
        match self {
            Self::ValidUntil(deadline) if now < deadline => Some(deadline),
            _ => None,
        }
    }
}

/// Manages PM broker registration, heartbeats, live cluster membership,
/// incarnation fencing (`KB-003`), expired-node notifications, and deterministic rendezvous
/// hashing for partition & group soft-affinity.
pub struct BrokerRegistry {
    store: BrokerMetadataStore,
    local: BrokerNodeInfo,
    cluster_id: String,
    policy: BrokerPolicy,
    live: Arc<RwLock<Vec<BrokerNodeInfo>>>,
    kafka_epoch: Arc<AtomicU64>,
    ever_served_mqtt: Arc<AtomicBool>,
    registration: Arc<RwLock<Registration>>,
    fenced_tx: watch::Sender<bool>,
    expired_tx: broadcast::Sender<ExpiredBrokerEvent>,
    shutdown_tx: watch::Sender<bool>,
    bg_task: parking_lot::Mutex<Option<JoinHandle<()>>>,
    fence_task: parking_lot::Mutex<Option<JoinHandle<()>>>,
}

/// Configuration for starting a [`BrokerRegistry`].
#[derive(Debug, Clone)]
pub struct BrokerRegistryConfig {
    pub cluster_id: String,
    pub configured_broker_id: i32,
    pub advertise_host: String,
    pub ports: BoundBrokerPorts,
    pub ps_endpoint: String,
    pub sqs_enabled: bool,
    pub rack: String,
    pub heartbeat_interval: Duration,
}

impl BrokerRegistry {
    /// Fetch PM `BrokerPolicy`, validate timing, register this broker node in PM
    /// (auto-allocating a positive `broker_id` if `configured_broker_id <= 0`), refresh
    /// live peers, and spawn background renewal + topology refresh + terminal fence watcher.
    pub async fn start(
        store: BrokerMetadataStore,
        config: BrokerRegistryConfig,
    ) -> Result<Arc<Self>, BrokerError> {
        let BrokerRegistryConfig {
            cluster_id,
            configured_broker_id,
            advertise_host,
            ports,
            ps_endpoint,
            sqs_enabled,
            rack,
            heartbeat_interval,
        } = config;

        let policy_res = store.client().get_policy().await?;
        let policy = policy_res.policy;
        let policy_ever_mqtt = policy_res.ever_served_mqtt;
        let renewal_budget_ms = partition_client::broker::LIFECYCLE_BUDGET.as_millis() as u64;
        if let Err(err) = validate_heartbeat_timing(
            heartbeat_interval.as_millis() as u64,
            renewal_budget_ms,
            &policy,
        ) {
            return InvalidConfigSnafu {
                message: format!("invalid broker heartbeat timing vs PM policy: {err:?}"),
            }
            .fail();
        }
        let broker_ttl = Duration::from_millis(policy.broker_ttl_ms);

        let boot_id = Uuid::new_v4();
        let incarnation_id = generate_incarnation_id();
        let started = Instant::now();
        let reg_outcome = register_broker_node(
            &store,
            boot_id,
            configured_broker_id,
            &advertise_host,
            ports,
            &ps_endpoint,
            sqs_enabled,
            &rack,
            incarnation_id,
        )
        .await?;

        store.set_local_peer(reg_outcome.peer);
        let local = BrokerNodeInfo {
            broker_id: reg_outcome.peer.broker_id,
            host: advertise_host,
            kafka_port: ports.kafka_port,
            mqtt_port: ports.mqtt_port,
            mesh_port: ports.mesh_port,
            ps_endpoint,
            sqs_enabled,
            rack,
            incarnation_id: reg_outcome.peer.incarnation_id,
        };

        let (initial_live, initial_kafka_epoch, list_ever_mqtt) =
            fetch_live_brokers(&store).await?;
        let initially_present = initial_live
            .iter()
            .any(|b| b.broker_id == local.broker_id && b.incarnation_id == local.incarnation_id);

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (fenced_tx, _) = watch::channel(!initially_present);
        let (expired_tx, _) = broadcast::channel(256);
        let live = Arc::new(RwLock::new(initial_live));
        let kafka_epoch = Arc::new(AtomicU64::new(
            initial_kafka_epoch.max(reg_outcome.kafka_epoch),
        ));
        let ever_served_mqtt = Arc::new(AtomicBool::new(
            policy_ever_mqtt || list_ever_mqtt || ports.mqtt_port != 0,
        ));
        let registration = Arc::new(RwLock::new(if initially_present {
            Registration::renewed(started, broker_ttl)
        } else {
            Registration::InvalidatedAt(Instant::now())
        }));

        let registry = Arc::new(Self {
            store: store.clone(),
            local: local.clone(),
            cluster_id,
            policy,
            live: live.clone(),
            kafka_epoch: kafka_epoch.clone(),
            ever_served_mqtt: ever_served_mqtt.clone(),
            registration: registration.clone(),
            fenced_tx: fenced_tx.clone(),
            expired_tx: expired_tx.clone(),
            shutdown_tx: shutdown_tx.clone(),
            bg_task: parking_lot::Mutex::new(None),
            fence_task: parking_lot::Mutex::new(None),
        });

        let fence_reg = Arc::clone(&registration);
        let fence_tx = fenced_tx.clone();
        let mut fence_shutdown_rx = shutdown_tx.subscribe();
        let fence_handle = tokio::spawn(async move {
            loop {
                if *fence_shutdown_rx.borrow() {
                    let _ = fence_tx.send(true);
                    return;
                }
                let dl = fence_reg.read().deadline(Instant::now());
                let Some(until) = dl else {
                    let _ = fence_tx.send(true);
                    return;
                };
                if until <= Instant::now() {
                    let _ = fence_tx.send(true);
                    return;
                }
                let sleep = tokio::time::sleep_until(until);
                tokio::select! {
                    _ = sleep => {}
                    _ = fence_shutdown_rx.changed() => {
                        if *fence_shutdown_rx.borrow() {
                            let _ = fence_tx.send(true);
                            return;
                        }
                    }
                }
            }
        });
        *registry.fence_task.lock() = Some(fence_handle);

        let bg_store = store;
        let bg_peer = reg_outcome.peer;
        let bg_live = live;
        let bg_kafka_epoch = kafka_epoch;
        let bg_ever_mqtt = ever_served_mqtt;
        let bg_expired = expired_tx;
        let bg_fenced = fenced_tx;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            let mut seq = 0u64;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        if registration.read().deadline(Instant::now()).is_none() {
                            let _ = bg_fenced.send(true);
                            break;
                        }
                        seq = seq.saturating_add(1);
                        let started = Instant::now();
                        match renew_broker_lease(&bg_store, bg_peer, seq).await {
                            Ok(Some(out)) => {
                                bg_kafka_epoch.fetch_max(out.kafka_epoch, Ordering::AcqRel);
                                registration.write().renew(started, broker_ttl);
                            }
                            Ok(None) => {
                                let mut guard = registration.write();
                                if guard.deadline(Instant::now()).is_some() {
                                    error!(
                                        "broker {} incarnation {} renewal fenced by PM; stepping down",
                                        bg_peer.broker_id, bg_peer.incarnation_id
                                    );
                                }
                                *guard = Registration::InvalidatedAt(Instant::now());
                                let _ = bg_fenced.send(true);
                            }
                            Err(e) => {
                                warn!("broker {} PM renewal failed: {e}", bg_peer.broker_id);
                            }
                        }
                        match fetch_live_brokers(&bg_store).await {
                            Ok((nodes, ke, ever_mqtt)) => {
                                bg_kafka_epoch.fetch_max(ke, Ordering::AcqRel);
                                if ever_mqtt {
                                    bg_ever_mqtt.store(true, Ordering::Release);
                                }
                                let still_present = nodes.iter().any(|b| {
                                    b.broker_id == bg_peer.broker_id
                                        && b.incarnation_id == bg_peer.incarnation_id
                                });
                                if !still_present {
                                    *registration.write() = Registration::InvalidatedAt(Instant::now());
                                    let _ = bg_fenced.send(true);
                                }
                                let expired = replace_live_and_diff(&bg_live, nodes);
                                for ev in expired {
                                    let _ = bg_expired.send(ev);
                                }
                            }
                            Err(e) => {
                                warn!("broker {} PM topology refresh failed: {e}", bg_peer.broker_id);
                            }
                        }
                    }
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            let _ = bg_fenced.send(true);
                            break;
                        }
                    }
                }
            }
        });
        *registry.bg_task.lock() = Some(handle);

        info!(
            "registered broker id={} at {} via PM (kafka={}, mqtt={}, mesh={}, incarnation={})",
            local.broker_id,
            local.host,
            local.kafka_port,
            local.mqtt_port,
            local.mesh_port,
            local.incarnation_id
        );
        Ok(registry)
    }

    pub fn local(&self) -> &BrokerNodeInfo {
        &self.local
    }

    pub fn local_peer(&self) -> Peer {
        Peer {
            broker_id: self.local.broker_id,
            incarnation_id: self.local.incarnation_id,
        }
    }

    pub fn policy(&self) -> &BrokerPolicy {
        &self.policy
    }

    pub fn kafka_epoch(&self) -> u64 {
        self.kafka_epoch.load(Ordering::Acquire)
    }

    pub fn ever_served_mqtt(&self) -> bool {
        self.ever_served_mqtt.load(Ordering::Acquire)
    }

    pub fn find_sqs_peer_by_ps_endpoint(&self, ps_endpoint: &str) -> Option<(i32, String)> {
        if ps_endpoint.is_empty() {
            return None;
        }
        let guard = self.live.read();
        find_sqs_affinity_peer(&guard, self.local.broker_id, ps_endpoint)
    }
}

/// Pure selection helper for resolving a remote SQS-enabled peer by PS endpoint.
pub fn find_sqs_affinity_peer(
    live: &[BrokerNodeInfo],
    local_broker_id: i32,
    ps_endpoint: &str,
) -> Option<(i32, String)> {
    if ps_endpoint.is_empty() {
        return None;
    }
    live.iter()
        .find(|b| b.broker_id != local_broker_id && b.sqs_enabled && b.ps_endpoint == ps_endpoint)
        .and_then(|b| b.mesh_addr().map(|addr| (b.broker_id, addr)))
}

impl BrokerRegistry {
    pub fn cluster_id(&self) -> &str {
        &self.cluster_id
    }

    pub fn subscribe_expired(&self) -> broadcast::Receiver<ExpiredBrokerEvent> {
        self.expired_tx.subscribe()
    }

    pub fn subscribe_fenced(&self) -> watch::Receiver<bool> {
        self.fenced_tx.subscribe()
    }

    pub fn registration_deadline(&self) -> Option<Instant> {
        if *self.shutdown_tx.borrow() {
            return None;
        }
        self.registration.read().deadline(Instant::now())
    }

    pub fn is_registered_alive(&self) -> bool {
        self.registration_deadline().is_some()
    }

    /// Verify exact PM registration status for this broker's own incarnation (used by `/readyz`).
    pub async fn check_local_registration_live(&self) -> Result<bool, BrokerError> {
        if !self.is_registered_alive() {
            return Ok(false);
        }
        let live = check_incarnation_live(&self.store, self.local_peer()).await?;
        if !live {
            *self.registration.write() = Registration::InvalidatedAt(Instant::now());
            let _ = self.fenced_tx.send(true);
            return Ok(false);
        }
        Ok(self.is_registered_alive())
    }

    /// Force an immediate refresh of live brokers from PM.
    pub async fn refresh_now(&self) -> Result<Vec<BrokerNodeInfo>, BrokerError> {
        let (nodes, ke, ever_mqtt) = fetch_live_brokers(&self.store).await?;
        self.kafka_epoch.fetch_max(ke, Ordering::AcqRel);
        if ever_mqtt {
            self.ever_served_mqtt.store(true, Ordering::Release);
        }
        let still_present = nodes.iter().any(|b| {
            b.broker_id == self.local.broker_id && b.incarnation_id == self.local.incarnation_id
        });
        if !still_present {
            *self.registration.write() = Registration::InvalidatedAt(Instant::now());
            let _ = self.fenced_tx.send(true);
        }
        let expired = replace_live_and_diff(&self.live, nodes.clone());
        for ev in expired {
            let _ = self.expired_tx.send(ev);
        }
        Ok(nodes)
    }

    pub fn live_brokers(&self) -> Vec<BrokerNodeInfo> {
        self.live.read().clone()
    }

    /// Confirm the loss of an owner missing from a fresh membership snapshot via PM `ConfirmExpired`.
    pub async fn confirm_dead(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<Option<u64>, BrokerError> {
        if !self.is_registered_alive()
            || self
                .find_broker(broker_id)
                .is_some_and(|b| b.incarnation_id == incarnation_id)
        {
            return Ok(None);
        }
        confirm_target_expired(
            &self.store,
            self.local_peer(),
            Peer {
                broker_id,
                incarnation_id,
            },
        )
        .await
    }

    /// Authoritative cluster wall clock (Unix milliseconds) from PM.
    pub async fn now_ms(&self) -> Result<u64, BrokerError> {
        cluster_now_ms(&self.store).await
    }

    /// Read confirmed death timestamp for `(broker_id, incarnation_id)` together with
    /// the authoritative PM cluster clock sample (never substituting local wall time).
    pub async fn owner_death_and_now_ms(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(Option<u64>, u64), BrokerError> {
        owner_death_and_now(&self.store, broker_id, incarnation_id).await
    }

    /// Check whether `(broker_id, incarnation_id)` is currently registered `ALIVE` in PM.
    pub async fn is_incarnation_alive(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<bool, BrokerError> {
        if broker_id == self.local.broker_id && incarnation_id == self.local.incarnation_id {
            return Ok(self.is_registered_alive());
        }
        check_incarnation_live(
            &self.store,
            Peer {
                broker_id,
                incarnation_id,
            },
        )
        .await
    }

    pub fn find_broker(&self, broker_id: i32) -> Option<BrokerNodeInfo> {
        self.live
            .read()
            .iter()
            .find(|b| b.broker_id == broker_id)
            .cloned()
    }

    pub fn controller_id(&self) -> i32 {
        self.live
            .read()
            .first()
            .map(|b| b.broker_id)
            .unwrap_or(self.local.broker_id)
    }

    pub fn is_controller(&self) -> bool {
        self.is_registered_alive() && self.controller_id() == self.local.broker_id
    }

    pub fn owner_for_group(&self, group_id: &str) -> Option<BrokerNodeInfo> {
        KafkaBrokers::new(&self.live.read())
            .owner_for_group(group_id)
            .cloned()
    }

    pub fn is_local_group_coordinator(&self, group_id: &str) -> bool {
        if !self.is_registered_alive() {
            return false;
        }
        self.owner_for_group(group_id).is_some_and(|owner| {
            owner.broker_id == self.local.broker_id
                && owner.incarnation_id == self.local.incarnation_id
        })
    }

    /// Stop background heartbeat loop and deregister this exact incarnation from PM.
    pub async fn stop(&self) {
        self.shutdown_tx.send_replace(true);
        let _ = self.fenced_tx.send(true);
        let handle = self.bg_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let fence_handle = self.fence_task.lock().take();
        if let Some(h) = fence_handle {
            let _ = h.await;
        }
        if let Err(e) = stop_local_peer(&self.store, self.local_peer()).await {
            warn!("failed to deregister broker {}: {e}", self.local.broker_id);
        }
    }
}

fn replace_live_and_diff(
    live: &RwLock<Vec<BrokerNodeInfo>>,
    next: Vec<BrokerNodeInfo>,
) -> Vec<ExpiredBrokerEvent> {
    let next_set: HashSet<(i32, u64)> = next
        .iter()
        .map(|b| (b.broker_id, b.incarnation_id))
        .collect();
    let mut guard = live.write();
    let expired: Vec<ExpiredBrokerEvent> = guard
        .iter()
        .filter(|old| !next_set.contains(&(old.broker_id, old.incarnation_id)))
        .map(|old| ExpiredBrokerEvent {
            broker_id: old.broker_id,
            incarnation_id: old.incarnation_id,
        })
        .collect();
    *guard = next;
    expired
}

fn generate_incarnation_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let rand_bits = Uuid::new_v4().as_u128() as u64;
    (nanos ^ rand_bits).max(1)
}
