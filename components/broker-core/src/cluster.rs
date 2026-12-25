use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use log::{error, info, warn};
use parking_lot::RwLock;
use snafu::ResultExt;
use sqlx::Row;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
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

/// Manages `broker_node` registration, heartbeats, live cluster membership,
/// incarnation fencing (`KB-003`), expired-node notifications, and deterministic rendezvous
/// hashing for partition & group soft-affinity.
pub struct BrokerRegistry {
    store: BrokerMetadataStore,
    local: BrokerNodeInfo,
    cluster_id: String,
    broker_ttl: Duration,
    live: Arc<RwLock<Vec<BrokerNodeInfo>>>,
    registered_alive: Arc<AtomicBool>,
    expired_tx: broadcast::Sender<ExpiredBrokerEvent>,
    shutdown_tx: watch::Sender<bool>,
    bg_task: parking_lot::Mutex<Option<JoinHandle<()>>>,
}

impl BrokerRegistry {
    /// Register this broker node in MySQL (auto-allocating a positive `broker_id`
    /// if `configured_broker_id <= 0`), refresh live peers, and spawn background
    /// heartbeat + topology refresh.
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        store: BrokerMetadataStore,
        cluster_id: String,
        configured_broker_id: i32,
        advertise_host: String,
        ports: BoundBrokerPorts,
        rack: String,
        heartbeat_interval: Duration,
        broker_ttl: Duration,
    ) -> Result<Arc<Self>, BrokerError> {
        let incarnation_id = generate_incarnation_id();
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
        let (expired_tx, _) = broadcast::channel(256);
        let live = Arc::new(RwLock::new(initial_live));
        let registered_alive = Arc::new(AtomicBool::new(initially_present));

        let registry = Arc::new(Self {
            store: store.clone(),
            local: local.clone(),
            cluster_id,
            broker_ttl,
            live: live.clone(),
            registered_alive: registered_alive.clone(),
            expired_tx: expired_tx.clone(),
            shutdown_tx,
            bg_task: parking_lot::Mutex::new(None),
        });

        let bg_store = store;
        let bg_local = local.clone();
        let bg_live = live;
        let bg_alive = registered_alive;
        let bg_expired = expired_tx;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(heartbeat_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await; // skip immediate tick
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        match update_broker_heartbeat(&bg_store, bg_local.broker_id, bg_local.incarnation_id).await {
                            Ok(true) => {}
                            Ok(false) => {
                                if bg_alive.swap(false, Ordering::AcqRel) {
                                    error!(
                                        "broker {} incarnation {} heartbeat matched 0 rows (fenced); stepping down as coordinator",
                                        bg_local.broker_id, bg_local.incarnation_id
                                    );
                                }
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
                                bg_alive.store(still_present, Ordering::Release);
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

    /// True iff this broker's exact `(broker_id, incarnation_id)` is currently alive in MySQL (`KB-003`, `KB-005`).
    pub fn is_registered_alive(&self) -> bool {
        self.registered_alive.load(Ordering::Acquire)
    }

    /// Force an immediate refresh of live brokers from MySQL (useful after cluster changes).
    pub async fn refresh_now(&self) -> Result<Vec<BrokerNodeInfo>, BrokerError> {
        let nodes = fetch_live_brokers(&self.store, self.broker_ttl).await?;
        let still_present = nodes.iter().any(|b| {
            b.broker_id == self.local.broker_id && b.incarnation_id == self.local.incarnation_id
        });
        self.registered_alive
            .store(still_present, Ordering::Release);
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
    ) -> Result<bool, BrokerError> {
        if !self.is_registered_alive()
            || self
                .find_broker(broker_id)
                .is_some_and(|b| b.incarnation_id == incarnation_id)
        {
            return Ok(false);
        }
        let expired = sqlx::query(
            "UPDATE broker_node SET state = ?
             WHERE broker_id = ? AND incarnation_id = ? AND state = ?
               AND last_heartbeat < DATE_SUB(NOW(3), INTERVAL ? MICROSECOND)",
        )
        .bind(BROKER_STATE_DEAD)
        .bind(broker_id)
        .bind(incarnation_id)
        .bind(BROKER_STATE_ALIVE)
        .bind(ttl_micros(self.broker_ttl))
        .execute(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "fence expired broker incarnation",
        })?;
        if expired.rows_affected() == 1 {
            return Ok(true);
        }

        // Restart, explicit shutdown, or another controller already fenced it.
        // A missing broker_node row alone is not evidence of death.
        let row: Option<(u64, u8)> =
            sqlx::query_as("SELECT incarnation_id, state FROM broker_node WHERE broker_id = ?")
                .bind(broker_id)
                .fetch_optional(self.store.pool())
                .await
                .context(DatabaseSnafu {
                    message: "confirm broker incarnation loss",
                })?;
        Ok(row.is_some_and(|(current, state)| {
            current != incarnation_id || state == BROKER_STATE_DEAD
        }))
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
        self.registered_alive.store(false, Ordering::Release);
        let _ = self.shutdown_tx.send(true);
        let handle = self.bg_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let res = sqlx::query(
            "UPDATE broker_node SET state = ? WHERE broker_id = ? AND incarnation_id = ?",
        )
        .bind(BROKER_STATE_DEAD)
        .bind(self.local.broker_id)
        .bind(self.local.incarnation_id)
        .execute(self.store.pool())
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

async fn upsert_broker_node(
    store: &BrokerMetadataStore,
    broker_id: i32,
    host: &str,
    ports: BoundBrokerPorts,
    rack: &str,
    incarnation_id: u64,
) -> Result<(), BrokerError> {
    sqlx::query(
        "INSERT INTO broker_node (broker_id, host, kafka_port, mqtt_port, mesh_port, rack, incarnation_id, last_heartbeat, state)
         VALUES (?, ?, ?, ?, ?, ?, ?, NOW(3), ?)
         ON DUPLICATE KEY UPDATE
           host = VALUES(host),
           kafka_port = VALUES(kafka_port),
           mqtt_port = VALUES(mqtt_port),
           mesh_port = VALUES(mesh_port),
           rack = VALUES(rack),
           incarnation_id = VALUES(incarnation_id),
           last_heartbeat = NOW(3),
           state = VALUES(state)",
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
    .await
    .context(DatabaseSnafu {
        message: "upsert broker_node",
    })?;
    Ok(())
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
