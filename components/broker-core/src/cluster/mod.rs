mod kafka;
mod store;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::{error, info, warn};
use parking_lot::RwLock;
use snafu::ResultExt;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

pub use self::kafka::{KafkaBrokers, rendezvous_score};
use self::store::{
    allocate_and_register_broker_node, fetch_live_brokers, mark_dead, update_broker_heartbeat,
    upsert_broker_node,
};
pub use self::store::{
    cluster_now_ms, gc_incarnation_deaths_except, owner_death_and_now, owner_death_ms,
};
use crate::config::BoundBrokerPorts;
use crate::errors::{BrokerError, DatabaseSnafu};
use crate::metadata::BrokerMetadataStore;

pub const BROKER_STATE_ALIVE: u8 = 1;
pub const BROKER_STATE_DEAD: u8 = 2;

/// Descriptor of a live stateless `lake-broker` node.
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
/// SQL write so connection-pool waits and delayed replies cannot extend it.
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
        // A concurrent refresh may have already observed a replacement.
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

/// Manages `broker_node` registration, heartbeats, live cluster membership,
/// incarnation fencing (`KB-003`), expired-node notifications, and deterministic rendezvous
/// hashing for partition & group soft-affinity.
pub struct BrokerRegistry {
    store: BrokerMetadataStore,
    local: BrokerNodeInfo,
    cluster_id: String,
    broker_ttl: Duration,
    live: Arc<RwLock<Vec<BrokerNodeInfo>>>,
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
    pub broker_ttl: Duration,
}

impl BrokerRegistry {
    /// Register this broker node in MySQL (auto-allocating a positive `broker_id`
    /// if `config.configured_broker_id <= 0`), refresh live peers, and spawn background
    /// heartbeat + topology refresh.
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
            broker_ttl,
        } = config;
        // Also collect history on pure Kafka-only clusters without an MQTT sweeper.
        if ports.mqtt_port == 0 {
            let has_mqtt_peers: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM broker_node WHERE mqtt_port > 0)")
                    .fetch_one(store.pool())
                    .await
                    .unwrap_or(true);
            if !has_mqtt_peers
                && let Err(e) =
                    gc_incarnation_deaths_except(&store, &std::collections::HashSet::new()).await
            {
                warn!("failed to collect old broker death records: {e}");
            }
        }
        let incarnation_id = generate_incarnation_id();
        let started = Instant::now();
        let broker_id = if configured_broker_id > 0 {
            upsert_broker_node(
                &store,
                configured_broker_id,
                &advertise_host,
                ports,
                &ps_endpoint,
                sqs_enabled,
                &rack,
                incarnation_id,
            )
            .await?;
            configured_broker_id
        } else {
            allocate_and_register_broker_node(
                &store,
                &advertise_host,
                ports,
                &ps_endpoint,
                sqs_enabled,
                &rack,
                incarnation_id,
            )
            .await?
        };

        let local = BrokerNodeInfo {
            broker_id,
            host: advertise_host,
            kafka_port: ports.kafka_port,
            mqtt_port: ports.mqtt_port,
            mesh_port: ports.mesh_port,
            ps_endpoint,
            sqs_enabled,
            rack,
            incarnation_id,
        };

        let initial_live = fetch_live_brokers(&store, broker_ttl).await?;
        let initially_present = initial_live
            .iter()
            .any(|b| b.broker_id == local.broker_id && b.incarnation_id == local.incarnation_id);

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (fenced_tx, _) = watch::channel(!initially_present);
        let (expired_tx, _) = broadcast::channel(256);
        let live = Arc::new(RwLock::new(initial_live));
        let registration = Arc::new(RwLock::new(if initially_present {
            Registration::renewed(started, broker_ttl)
        } else {
            Registration::InvalidatedAt(Instant::now())
        }));

        let registry = Arc::new(Self {
            store: store.clone(),
            local: local.clone(),
            cluster_id,
            broker_ttl,
            live: live.clone(),
            registration: registration.clone(),
            fenced_tx: fenced_tx.clone(),
            expired_tx: expired_tx.clone(),
            shutdown_tx: shutdown_tx.clone(),
            bg_task: parking_lot::Mutex::new(None),
            fence_task: parking_lot::Mutex::new(None),
        });

        // Single broker-wide fence watcher task (replaces N per-connection sleep timers).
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
                let now = Instant::now();
                if until <= now {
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
        let bg_local = local.clone();
        let bg_live = live;
        let bg_expired = expired_tx;
        let bg_fenced = fenced_tx;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let started = Instant::now();
                        match update_broker_heartbeat(&bg_store, bg_local.broker_id, bg_local.incarnation_id).await {
                            Ok(true) => registration.write().renew(started, broker_ttl),
                            Ok(false) => {
                                let mut guard = registration.write();
                                if guard.deadline(Instant::now()).is_some() {
                                    error!(
                                        "broker {} incarnation {} heartbeat matched 0 rows (fenced); stepping down as coordinator",
                                        bg_local.broker_id, bg_local.incarnation_id
                                    );
                                }
                                *guard = Registration::InvalidatedAt(Instant::now());
                                let _ = bg_fenced.send(true);
                            }
                            Err(e) => {
                                warn!("broker {} heartbeat failed: {e}", bg_local.broker_id);
                            }
                        }
                        match fetch_live_brokers(&bg_store, broker_ttl).await {
                            Ok(nodes) => {
                                let still_present = nodes.iter().any(|b| {
                                    b.broker_id == bg_local.broker_id
                                        && b.incarnation_id == bg_local.incarnation_id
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
                                warn!("broker {} topology refresh failed: {e}", bg_local.broker_id);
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
            "registered lake-broker id={} at {} (kafka={}, mqtt={}, mesh={}, incarnation={})",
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

    /// Resolve a live remote SQS-enabled peer's `mesh_addr` by its embedded PS `endpoint`.
    /// Returns `None` if the owner is this broker, not SQS-enabled, or has no mesh port.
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

    /// Subscribe to peer expiration events (for `ClusterSubRouter`, `BrokerMesh`, and `WillCoordinator`).
    pub fn subscribe_expired(&self) -> broadcast::Receiver<ExpiredBrokerEvent> {
        self.expired_tx.subscribe()
    }

    /// Subscribe to broker-wide incarnation fencing / shutdown (shared across all connections
    /// so tens of thousands of idle sockets do not allocate per-connection fence timers).
    pub fn subscribe_fenced(&self) -> watch::Receiver<bool> {
        self.fenced_tx.subscribe()
    }

    /// Local serving deadline for this exact incarnation. Recheck when the
    /// deadline fires: a later successful heartbeat can advance it.
    pub fn registration_deadline(&self) -> Option<Instant> {
        if *self.shutdown_tx.borrow() {
            return None;
        }
        self.registration.read().deadline(Instant::now())
    }

    /// False after an unrenewed TTL, even if every topology refresh also fails.
    pub fn is_registered_alive(&self) -> bool {
        self.registration_deadline().is_some()
    }

    /// Force an immediate refresh of live brokers from MySQL (useful after cluster changes).
    pub async fn refresh_now(&self) -> Result<Vec<BrokerNodeInfo>, BrokerError> {
        let nodes = fetch_live_brokers(&self.store, self.broker_ttl).await?;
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

    /// Confirm the loss of an owner missing from a fresh membership snapshot.
    ///
    /// Serialize TTL expiry with `update_broker_heartbeat`: a heartbeat which wins
    /// keeps the owner alive, while a fenced incarnation can no longer heartbeat
    /// itself back into service. Only the normal membership diff emits events.
    /// Consumers must still check the exact owner in their own transaction.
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
        mark_dead(
            &self.store,
            broker_id,
            incarnation_id,
            Some(self.broker_ttl),
        )
        .await
    }

    /// Authoritative cluster wall clock (Unix milliseconds).
    pub async fn now_ms(&self) -> Result<u64, BrokerError> {
        cluster_now_ms(&self.store).await
    }

    /// Read confirmed death timestamp for `(broker_id, incarnation_id)` together with
    /// the authoritative cluster clock sample.
    pub async fn owner_death_and_now_ms(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<(Option<u64>, u64), BrokerError> {
        // Fast path: this broker's own active incarnation cannot have a death record while its
        // local monotonic registration lease is valid.
        if broker_id == self.local.broker_id
            && incarnation_id == self.local.incarnation_id
            && self.is_registered_alive()
        {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            return Ok((None, now));
        }
        owner_death_and_now(&self.store, broker_id, incarnation_id).await
    }

    /// Check whether `(broker_id, incarnation_id)` is currently registered `ALIVE` in `broker_node`.
    pub async fn is_incarnation_alive(
        &self,
        broker_id: i32,
        incarnation_id: u64,
    ) -> Result<bool, BrokerError> {
        // Fast path: avoid per-CONNECT / per-ACK MySQL round-trips for this broker's own
        // incarnation, which is already guarded by `BrokerRegistry`'s monotonic heartbeat lease.
        if broker_id == self.local.broker_id && incarnation_id == self.local.incarnation_id {
            return Ok(self.is_registered_alive());
        }
        let row: Option<(u64, u8)> =
            sqlx::query_as("SELECT incarnation_id, state FROM broker_node WHERE broker_id = ?")
                .bind(broker_id)
                .fetch_optional(self.store.pool())
                .await
                .context(DatabaseSnafu {
                    message: "check broker incarnation liveness",
                })?;
        Ok(row == Some((incarnation_id, BROKER_STATE_ALIVE)))
    }

    pub fn find_broker(&self, broker_id: i32) -> Option<BrokerNodeInfo> {
        self.live
            .read()
            .iter()
            .find(|b| b.broker_id == broker_id)
            .cloned()
    }

    /// Lowest live broker ID for shared cluster duties, independent of Kafka listeners.
    pub fn controller_id(&self) -> i32 {
        self.live
            .read()
            .first()
            .map(|b| b.broker_id)
            .unwrap_or(self.local.broker_id)
    }

    /// True iff this broker is currently the lowest-ID live controller broker.
    pub fn is_controller(&self) -> bool {
        self.is_registered_alive() && self.controller_id() == self.local.broker_id
    }

    /// A Kafka group has no coordinator when no live broker serves Kafka.
    pub fn owner_for_group(&self, group_id: &str) -> Option<BrokerNodeInfo> {
        KafkaBrokers::new(&self.live.read())
            .owner_for_group(group_id)
            .cloned()
    }

    /// Returns true iff this exact process incarnation is both registered alive in MySQL
    /// and selected as the rendezvous coordinator for `group_id` (`KB-003`).
    pub fn is_local_group_coordinator(&self, group_id: &str) -> bool {
        if !self.is_registered_alive() {
            return false;
        }
        self.owner_for_group(group_id).is_some_and(|owner| {
            owner.broker_id == self.local.broker_id
                && owner.incarnation_id == self.local.incarnation_id
        })
    }

    /// Stop background heartbeat loop and mark this broker `Dead` in MySQL so
    /// peers immediately shift rendezvous affinity away on graceful shutdown.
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
        let res = mark_dead(
            &self.store,
            self.local.broker_id,
            self.local.incarnation_id,
            None,
        )
        .await;
        if let Err(e) = res {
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
