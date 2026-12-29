use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::{error, info, warn};
use parking_lot::RwLock;
use snafu::ResultExt;
use sqlx::{MySqlConnection, Row};
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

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
                &rack,
                incarnation_id,
            )
            .await?;
            configured_broker_id
        } else {
            allocate_and_register_broker_node(&store, &advertise_host, ports, &rack, incarnation_id)
                .await?
        };

        let local = BrokerNodeInfo {
            broker_id,
            host: advertise_host,
            kafka_port: ports.kafka_port,
            mqtt_port: ports.mqtt_port,
            mesh_port: ports.mesh_port,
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

    /// Controller ID advertised in `MetadataResponse` (lowest live broker_id).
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

    /// Deterministic rendezvous-hash soft-affinity owner for `(topic_id, partition)`.
    pub fn owner_for_partition(&self, topic_id: Uuid, partition: i32) -> BrokerNodeInfo {
        let mut key = [0u8; 20];
        key[..16].copy_from_slice(topic_id.as_bytes());
        key[16..20].copy_from_slice(&partition.to_be_bytes());
        self.rendezvous_pick(&key)
    }

    /// Deterministic rendezvous-hash soft-affinity coordinator for `group_id`.
    pub fn owner_for_group(&self, group_id: &str) -> BrokerNodeInfo {
        self.rendezvous_pick(group_id.as_bytes())
    }

    /// Returns true iff this exact process incarnation is both registered alive in MySQL
    /// and selected as the rendezvous coordinator for `group_id` (`KB-003`).
    pub fn is_local_group_coordinator(&self, group_id: &str) -> bool {
        if !self.is_registered_alive() {
            return false;
        }
        let owner = self.owner_for_group(group_id);
        owner.broker_id == self.local.broker_id && owner.incarnation_id == self.local.incarnation_id
    }

    fn rendezvous_pick(&self, key: &[u8]) -> BrokerNodeInfo {
        let guard = self.live.read();
        if guard.is_empty() {
            return self.local.clone();
        }
        guard
            .iter()
            .max_by_key(|node| (rendezvous_score(key, node.broker_id), node.broker_id))
            .cloned()
            .unwrap_or_else(|| self.local.clone())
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

/// Deterministic 64-bit HRW score combining `key` and `broker_id` (FNV-1a + SplitMix64 finalizer).
#[inline]
pub fn rendezvous_score(key: &[u8], broker_id: i32) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for b in broker_id.to_be_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^ (h >> 31)
}

fn generate_incarnation_id() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let rand_bits = Uuid::new_v4().as_u128() as u64;
    (nanos ^ rand_bits).max(1)
}

/// In a session transaction, check the locked registry row and return the
/// first confirmed death time, never the time of this particular takeover.
/// An absent row or an apparently stale heartbeat is not a death decision.
pub async fn owner_death_ms(
    conn: &mut MySqlConnection,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<Option<u64>, BrokerError> {
    let row: Option<(u64, u8)> = sqlx::query_as(
        "SELECT incarnation_id, state FROM broker_node WHERE broker_id = ? LOCK IN SHARE MODE",
    )
    .bind(broker_id)
    .fetch_optional(&mut *conn)
    .await
    .context(DatabaseSnafu {
        message: "check broker incarnation",
    })?;
    if !row.is_some_and(|(current, state)| current != incarnation_id || state == BROKER_STATE_DEAD)
    {
        return Ok(None);
    }
    // Explicit administrative fencing may have changed the row directly.
    // The unique key serializes competing first observations in that case.
    record_death(conn, broker_id, incarnation_id).await?;
    sqlx::query_scalar(
        "SELECT died_at_ms FROM broker_incarnation_death
         WHERE broker_id = ? AND incarnation_id = ? LOCK IN SHARE MODE",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .fetch_one(conn)
    .await
    .map(Some)
    .context(DatabaseSnafu {
        message: "read confirmed broker death time",
    })
}

async fn record_death(
    conn: &mut MySqlConnection,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(), BrokerError> {
    sqlx::query(
        "INSERT INTO broker_incarnation_death (broker_id, incarnation_id, died_at_ms)
         VALUES (?, ?, CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED))
         ON DUPLICATE KEY UPDATE died_at_ms = died_at_ms",
    )
    .bind(broker_id)
    .bind(incarnation_id)
    .execute(conn)
    .await
    .context(DatabaseSnafu {
        message: "record first broker incarnation death",
    })?;
    Ok(())
}

/// `ttl = None` is reserved for explicit shutdown of the local incarnation.
async fn mark_dead(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
    ttl: Option<Duration>,
) -> Result<Option<u64>, BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker death decision",
    })?;
    sqlx::query(
        "UPDATE broker_node SET state = ?
         WHERE broker_id = ? AND incarnation_id = ? AND state = ?
           AND (? OR last_heartbeat < DATE_SUB(NOW(3), INTERVAL ? MICROSECOND))",
    )
    .bind(BROKER_STATE_DEAD)
    .bind(broker_id)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .bind(ttl.is_none())
    .bind(ttl.map(ttl_micros).unwrap_or_default())
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "fence broker incarnation",
    })?;
    let died_at = owner_death_ms(&mut tx, broker_id, incarnation_id).await?;
    tx.commit().await.context(DatabaseSnafu {
        message: "commit broker death decision",
    })?;
    Ok(died_at)
}

/// Authoritative cluster wall clock (Unix milliseconds) from the metadata store.
pub async fn cluster_now_ms(store: &BrokerMetadataStore) -> Result<u64, BrokerError> {
    sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)")
        .fetch_one(store.pool())
        .await
        .context(DatabaseSnafu {
            message: "read authoritative cluster clock",
        })
}

/// Read confirmed incarnation death time together with the authoritative cluster clock.
pub async fn owner_death_and_now(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<(Option<u64>, u64), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker death/clock read",
    })?;
    let death = owner_death_ms(&mut tx, broker_id, incarnation_id).await?;
    let now: u64 =
        sqlx::query_scalar("SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS UNSIGNED)")
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read cluster clock with broker death",
            })?;
    let _ = tx.rollback().await;
    Ok((death, now))
}

/// Collect expired `broker_incarnation_death` rows (> 24 h old) except any `(broker_id,
/// incarnation_id)` still referenced by active sessions or staging Wills in `active_owners`.
pub async fn gc_incarnation_deaths_except(
    store: &BrokerMetadataStore,
    active_owners: &std::collections::HashSet<(i32, u64)>,
) -> Result<(), BrokerError> {
    let expired: Vec<(i32, u64, u64)> = sqlx::query_as(
        "SELECT d.broker_id, d.incarnation_id, d.died_at_ms FROM broker_incarnation_death d
         WHERE d.died_at_ms < CAST(UNIX_TIMESTAMP(NOW(3) - INTERVAL 1 DAY) * 1000 AS UNSIGNED)
         ORDER BY d.died_at_ms LIMIT 256",
    )
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "discover unreferenced broker deaths",
    })?;
    let deletable: Vec<(i32, u64, u64)> = expired
        .into_iter()
        .filter(|(broker, incarnation, _)| !active_owners.contains(&(*broker, *incarnation)))
        .collect();
    if deletable.is_empty() {
        return Ok(());
    }
    let mut delete = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "DELETE FROM broker_incarnation_death WHERE (broker_id, incarnation_id, died_at_ms) IN",
    );
    delete.push_tuples(deletable, |mut row, (broker, incarnation, when)| {
        row.push_bind(broker).push_bind(incarnation).push_bind(when);
    });
    delete
        .build()
        .persistent(false)
        .execute(store.pool())
        .await
        .context(DatabaseSnafu {
            message: "collect unreferenced broker deaths",
        })?;
    Ok(())
}

async fn upsert_broker_node(
    store: &BrokerMetadataStore,
    broker_id: i32,
    host: &str,
    ports: BoundBrokerPorts,
    rack: &str,
    incarnation_id: u64,
) -> Result<(), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin broker registration",
    })?;
    // Acquire an exclusive lock even when two new processes start with the
    // same configured ID. Do not overwrite an incarnation before recording it.
    sqlx::query(
        "INSERT INTO broker_node (broker_id, host, kafka_port, mqtt_port, mesh_port, rack, incarnation_id, last_heartbeat, state)
         VALUES (?, ?, ?, ?, ?, ?, ?, NOW(3), ?)
         ON DUPLICATE KEY UPDATE broker_id = broker_id",
    )
    .bind(broker_id)
    .bind(host)
    .bind(ports.kafka_port)
    .bind(ports.mqtt_port)
    .bind(ports.mesh_port)
    .bind(rack)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "upsert broker_node",
    })?;
    let previous: u64 =
        sqlx::query_scalar("SELECT incarnation_id FROM broker_node WHERE broker_id = ? FOR UPDATE")
            .bind(broker_id)
            .fetch_one(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "read previous broker incarnation",
            })?;
    if previous != incarnation_id {
        record_death(&mut tx, broker_id, previous).await?;
        sqlx::query(
            "UPDATE broker_node SET host = ?, kafka_port = ?, mqtt_port = ?, mesh_port = ?,
                    rack = ?, incarnation_id = ?, last_heartbeat = NOW(3), state = ?
             WHERE broker_id = ?",
        )
        .bind(host)
        .bind(ports.kafka_port)
        .bind(ports.mqtt_port)
        .bind(ports.mesh_port)
        .bind(rack)
        .bind(incarnation_id)
        .bind(BROKER_STATE_ALIVE)
        .bind(broker_id)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "replace broker incarnation",
        })?;
    }
    tx.commit().await.context(DatabaseSnafu {
        message: "commit broker registration",
    })
}

async fn allocate_and_register_broker_node(
    store: &BrokerMetadataStore,
    host: &str,
    ports: BoundBrokerPorts,
    rack: &str,
    incarnation_id: u64,
) -> Result<i32, BrokerError> {
    for _ in 0..16 {
        let row = sqlx::query("SELECT COALESCE(MAX(broker_id), 0) + 1 AS next_id FROM broker_node")
            .fetch_one(store.pool())
            .await
            .context(DatabaseSnafu {
                message: "select next broker_id",
            })?;
        let candidate: i64 = row.try_get("next_id").unwrap_or(1);
        let broker_id = candidate.max(1) as i32;

        let res = sqlx::query(
            "INSERT INTO broker_node (broker_id, host, kafka_port, mqtt_port, mesh_port, rack, incarnation_id, last_heartbeat, state)
             VALUES (?, ?, ?, ?, ?, ?, ?, NOW(3), ?)",
        )
        .bind(broker_id)
        .bind(host)
        .bind(ports.kafka_port)
        .bind(ports.mqtt_port)
        .bind(ports.mesh_port)
        .bind(rack)
        .bind(incarnation_id)
        .bind(BROKER_STATE_ALIVE)
        .execute(store.pool())
        .await;

        match res {
            Ok(_) => return Ok(broker_id),
            Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => continue,
            Err(e) => {
                return Err(e).context(DatabaseSnafu {
                    message: "insert auto-allocated broker_node",
                });
            }
        }
    }
    crate::errors::InternalSnafu {
        message: "failed to allocate unique broker_id after 16 attempts",
    }
    .fail()
}

async fn update_broker_heartbeat(
    store: &BrokerMetadataStore,
    broker_id: i32,
    incarnation_id: u64,
) -> Result<bool, BrokerError> {
    let res = sqlx::query(
        "UPDATE broker_node SET last_heartbeat = NOW(3), state = ?
         WHERE broker_id = ? AND incarnation_id = ? AND state = ?",
    )
    .bind(BROKER_STATE_ALIVE)
    .bind(broker_id)
    .bind(incarnation_id)
    .bind(BROKER_STATE_ALIVE)
    .execute(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "update broker_node heartbeat",
    })?;
    Ok(res.rows_affected() > 0)
}

fn ttl_micros(ttl: Duration) -> i64 {
    ttl.as_micros().min(i64::MAX as u128) as i64
}

async fn fetch_live_brokers(
    store: &BrokerMetadataStore,
    broker_ttl: Duration,
) -> Result<Vec<BrokerNodeInfo>, BrokerError> {
    let rows = sqlx::query(
        "SELECT broker_id, host, kafka_port, mqtt_port, mesh_port, rack, incarnation_id
         FROM broker_node
         WHERE state = ? AND last_heartbeat >= DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)
         ORDER BY broker_id ASC",
    )
    .bind(BROKER_STATE_ALIVE)
    .bind(ttl_micros(broker_ttl))
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "fetch live broker_node rows",
    })?;

    Ok(rows
        .into_iter()
        .map(|r| BrokerNodeInfo {
            broker_id: r.get("broker_id"),
            host: r.get("host"),
            kafka_port: r.get::<u16, _>("kafka_port"),
            mqtt_port: r.get::<u16, _>("mqtt_port"),
            mesh_port: r.get::<u16, _>("mesh_port"),
            rack: r.get("rack"),
            incarnation_id: r.get("incarnation_id"),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_expires_without_a_heartbeat_and_rejects_late_replies() {
        let start = Instant::now();
        let ttl = Duration::from_secs(3);
        let mut reg = Registration::renewed(start, ttl);
        assert_eq!(reg.deadline(start), Some(start + ttl));
        assert_eq!(reg.deadline(start + ttl), None);
        reg = Registration::InvalidatedAt(start + ttl);
        reg.renew(start + Duration::from_secs(1), ttl);
        assert_eq!(reg.deadline(start + ttl), None);
        let renewed = start + ttl + Duration::from_secs(1);
        reg.renew(renewed, ttl);
        assert_eq!(reg.deadline(renewed), Some(renewed + ttl));
    }

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn stale_live_snapshot_cannot_keep_serving_after_database_loss() {
        let store =
            BrokerMetadataStore::connect(&crate::config::BrokerConfig::default().mysql_url(), 3)
                .await
                .unwrap();
        store.migrate().await.unwrap();
        let registry = BrokerRegistry::start(
            store.clone(),
            BrokerRegistryConfig {
                cluster_id: "registration-test".into(),
                configured_broker_id: 702,
                advertise_host: "localhost".into(),
                ports: BoundBrokerPorts::default(),
                rack: String::new(),
                heartbeat_interval: Duration::from_millis(50),
                broker_ttl: Duration::from_millis(500),
            },
        )
        .await
        .unwrap();
        assert!(registry.is_registered_alive());
        store.pool().close().await;
        assert!(registry.refresh_now().await.is_err());
        let deadline = registry.registration_deadline().unwrap();
        tokio::time::sleep_until(deadline).await;
        assert!(registry.find_broker(registry.local().broker_id).is_some());
        assert!(!registry.is_registered_alive());
        assert!(!registry.is_controller());
        registry.stop().await;
    }

    #[tokio::test]
    #[ignore = "requires an isolated MYSQL_DATABASE"]
    async fn incarnation_death_survives_replacements_and_retries_until_unreferenced() {
        let store =
            BrokerMetadataStore::connect(&crate::config::BrokerConfig::default().mysql_url(), 3)
                .await
                .unwrap();
        store.migrate().await.unwrap();
        let id = 701;
        let first = generate_incarnation_id();
        let second = generate_incarnation_id();
        let ttl = Some(Duration::from_secs(60));
        let register = |inc| {
            upsert_broker_node(
                &store,
                id,
                "localhost",
                BoundBrokerPorts::default(),
                "",
                inc,
            )
        };
        register(first).await.unwrap();
        assert_eq!(mark_dead(&store, id, first, ttl).await.unwrap(), None);
        sqlx::query("UPDATE broker_node SET last_heartbeat = NOW(3) - INTERVAL 2 MINUTE WHERE broker_id = ?")
            .bind(id).execute(store.pool()).await.unwrap();
        let death = mark_dead(&store, id, first, ttl).await.unwrap().unwrap();
        assert!(!update_broker_heartbeat(&store, id, first).await.unwrap());
        register(second).await.unwrap();
        register(generate_incarnation_id()).await.unwrap();
        let mut tx = store.pool().begin().await.unwrap();
        assert_eq!(
            owner_death_ms(&mut tx, id, first).await.unwrap(),
            Some(death)
        );
        let replaced = owner_death_ms(&mut tx, id, second).await.unwrap().unwrap();
        assert!(replaced >= death);
        tx.commit().await.unwrap();
        assert_eq!(
            mark_dead(&store, id, second, None).await.unwrap(),
            Some(replaced)
        );

        // One active owner passed in `active_owners` keeps the death record
        // alive, even past the history retention interval.
        assert_eq!(
            mark_dead(&store, id, first, ttl).await.unwrap(),
            Some(death)
        );
        sqlx::query(
            "UPDATE broker_incarnation_death SET died_at_ms = 1
                     WHERE broker_id = ? AND incarnation_id IN (?, ?)",
        )
        .bind(id)
        .bind(first)
        .bind(second)
        .execute(store.pool())
        .await
        .unwrap();
        let active = std::collections::HashSet::from([(id, first)]);
        gc_incarnation_deaths_except(&store, &active).await.unwrap();
        let retained: Vec<u64> = sqlx::query_scalar(
            "SELECT incarnation_id FROM broker_incarnation_death WHERE broker_id = ? AND incarnation_id IN (?, ?)",
        ).bind(id).bind(first).bind(second).fetch_all(store.pool()).await.unwrap();
        assert_eq!(retained, vec![first]);
        gc_incarnation_deaths_except(&store, &std::collections::HashSet::new())
            .await
            .unwrap();
        let gone: Option<u64> = sqlx::query_scalar(
            "SELECT died_at_ms FROM broker_incarnation_death WHERE broker_id = ? AND incarnation_id = ?",
        ).bind(id).bind(first).fetch_optional(store.pool()).await.unwrap();
        assert_eq!(gone, None);
    }

    #[test]
    fn rendezvous_distribution_is_deterministic_and_balanced() {
        let brokers = [1, 2, 3];
        let mut counts = [0usize; 3];
        for i in 0..300 {
            let key = format!("group-{i}");
            let winner = brokers
                .iter()
                .copied()
                .max_by_key(|&id| (rendezvous_score(key.as_bytes(), id), id))
                .unwrap();
            counts[(winner - 1) as usize] += 1;
            let winner2 = brokers
                .iter()
                .copied()
                .max_by_key(|&id| (rendezvous_score(key.as_bytes(), id), id))
                .unwrap();
            assert_eq!(winner, winner2);
        }
        for c in counts {
            assert!(c > 60 && c < 140, "imbalanced counts: {counts:?}");
        }
    }
}
