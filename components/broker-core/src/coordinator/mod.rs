mod membership;
mod offsets_and_admin;
mod persistence;
#[cfg(test)]
mod tests;
mod types;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;

use log::{error, info};
use parking_lot::Mutex;
use snafu::ResultExt;
use sqlx::Row;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use self::persistence::{
    deliver_join_completion, load_persisted_members, persist_group_snapshot_serialized,
    sweep_groups,
};
pub use self::types::{
    DescribedGroup, DescribedGroupMember, ERR_FENCED_INSTANCE_ID, ERR_ILLEGAL_GENERATION,
    ERR_INCONSISTENT_GROUP_PROTOCOL, ERR_INVALID_GROUP_ID, ERR_INVALID_SESSION_TIMEOUT,
    ERR_MEMBER_ID_REQUIRED, ERR_NONE, ERR_NOT_COORDINATOR, ERR_REBALANCE_IN_PROGRESS,
    ERR_UNKNOWN_MEMBER_ID, ERR_UNKNOWN_SERVER_ERROR, ERR_UNKNOWN_TOPIC_OR_PARTITION, FetchedOffset,
    GroupState, JoinGroupInput, JoinGroupMemberView, JoinGroupOutput, JoinProtocol,
    LeaveMemberInput, LeaveMemberOutput, ListedGroup, OffsetCommitEntry, SyncGroupOutput,
};
use self::types::{GroupEntry, MemberState, PersistLockMap};
use crate::catalog::TopicCatalog;
use crate::cluster::BrokerRegistry;
use crate::config::BrokerConfig;
use crate::errors::{BrokerError, DatabaseSnafu, NotCoordinatorSnafu};
use crate::metadata::BrokerMetadataStore;

/// Stateless Classic Consumer Group Coordinator backed by MySQL durability,
/// incarnation-fenced soft-affinity ownership (`KB-003`), per-group serialized
/// snapshot persistence (`KBC-003`), and full member restoration.
pub struct GroupCoordinator {
    store: BrokerMetadataStore,
    registry: Arc<BrokerRegistry>,
    catalog: Arc<TopicCatalog>,
    config: BrokerConfig,
    groups: Arc<Mutex<HashMap<String, GroupEntry>>>,
    persist_locks: PersistLockMap,
    load_lock: tokio::sync::Mutex<()>,
    shutdown_tx: watch::Sender<bool>,
    sweeper_task: Mutex<Option<JoinHandle<()>>>,
}

impl GroupCoordinator {
    pub fn start(
        store: BrokerMetadataStore,
        registry: Arc<BrokerRegistry>,
        catalog: Arc<TopicCatalog>,
        config: BrokerConfig,
    ) -> Arc<Self> {
        let groups: Arc<Mutex<HashMap<String, GroupEntry>>> = Arc::new(Mutex::new(HashMap::new()));
        let persist_locks: PersistLockMap = Arc::new(Mutex::new(HashMap::new()));
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let coord = Arc::new(Self {
            store: store.clone(),
            registry: registry.clone(),
            catalog,
            config,
            groups: groups.clone(),
            persist_locks: persist_locks.clone(),
            load_lock: tokio::sync::Mutex::new(()),
            shutdown_tx,
            sweeper_task: Mutex::new(None),
        });

        let bg_groups = groups;
        let bg_persist = persist_locks;
        let bg_store = store;
        let bg_registry = registry;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(50));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let work = sweep_groups(&bg_groups, &bg_persist, &bg_registry);
                        for completion in work.join_completions {
                            deliver_join_completion(&bg_store, &bg_groups, &bg_persist, &bg_registry, completion).await;
                        }
                        for snap in work.snapshots {
                            if let Err(e) = persist_group_snapshot_serialized(&bg_persist, &bg_store, &snap).await {
                                error!(
                                    "broker={} persist swept group '{}' failed (evicting stale in-memory state): {e}",
                                    bg_registry.local().broker_id,
                                    snap.group_id
                                );
                                if let Some(mut evicted) = bg_groups.lock().remove(&snap.group_id) {
                                    evicted.fail_all_waiters(ERR_NOT_COORDINATOR);
                                }
                                bg_persist.lock().remove(&snap.group_id);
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
        *coord.sweeper_task.lock() = Some(handle);
        coord
    }

    pub async fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
        let handle = self.sweeper_task.lock().take();
        if let Some(h) = handle {
            let _ = h.await;
        }
        let mut guard = self.groups.lock();
        for group in guard.values_mut() {
            group.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        guard.clear();
    }

    pub(super) fn evict_group_as_not_coordinator(&self, group_id: &str) {
        if let Some(mut g) = self.groups.lock().remove(group_id) {
            info!(
                "broker={} stepping down as coordinator for group '{}'",
                self.registry.local().broker_id,
                group_id
            );
            g.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        self.persist_locks.lock().remove(group_id);
    }

    pub(super) fn ensure_coordinator(&self, group_id: &str) -> Result<(), BrokerError> {
        if !self.registry.is_local_group_coordinator(group_id) {
            self.evict_group_as_not_coordinator(group_id);
            return NotCoordinatorSnafu {
                group_id: group_id.to_string(),
            }
            .fail();
        }
        Ok(())
    }

    /// Ensure `group_id` is hydrated from MySQL (`broker_consumer_group` + `broker_group_member`)
    /// so active members, assignments, static instances, and `generation_id` survive failover (`KB-003`).
    pub(super) async fn ensure_group_loaded(&self, group_id: &str) -> Result<(), BrokerError> {
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }
        let _load_guard = self.load_lock.lock().await;
        if self.groups.lock().contains_key(group_id) {
            return Ok(());
        }

        let row = sqlx::query(
            "SELECT state, generation_id, protocol_type, protocol_name, leader_id
             FROM broker_consumer_group WHERE group_id = ?",
        )
        .bind(group_id)
        .fetch_optional(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "load broker_consumer_group",
        })?;

        let entry = match row {
            Some(r) => {
                let state = GroupState::from_u8(r.get::<u8, _>("state"));
                let gen_id: i32 = r.get("generation_id");
                let protocol_type: String = r.get("protocol_type");
                let protocol_name: String = r.get("protocol_name");
                let leader_id: String = r.get("leader_id");

                let member_rows = load_persisted_members(&self.store, group_id).await?;
                let mut g = GroupEntry::new(group_id.to_string(), gen_id, protocol_type);
                g.protocol_name = protocol_name.clone();
                g.leader_id = leader_id;

                let now = Instant::now();
                for m in member_rows {
                    if let Some(ref inst) = m.group_instance_id {
                        g.static_members.insert(inst.clone(), m.member_id.clone());
                    }
                    let protocols = if protocol_name.is_empty() {
                        Vec::new()
                    } else {
                        vec![JoinProtocol {
                            name: protocol_name.clone(),
                            metadata: m.subscription_meta,
                        }]
                    };
                    g.members.insert(
                        m.member_id.clone(),
                        MemberState {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            session_timeout_ms: m.session_timeout_ms,
                            rebalance_timeout_ms: m.rebalance_timeout_ms,
                            protocols,
                            assignment: m.assignment,
                            last_heartbeat: now,
                            awaiting_join: None,
                            awaiting_sync: None,
                        },
                    );
                }

                if g.members.is_empty() {
                    g.state = GroupState::Empty;
                } else if state == GroupState::Stable {
                    g.state = GroupState::Stable;
                } else {
                    // Previous coordinator crashed mid-rebalance: prompt surviving members to rejoin.
                    g.enter_preparing_rebalance(None);
                }

                info!(
                    "broker={} hydrated group '{}' (state={:?}, gen={}, members={})",
                    self.registry.local().broker_id,
                    group_id,
                    g.state,
                    g.generation_id,
                    g.members.len()
                );
                g
            }
            None => GroupEntry::new(group_id.to_string(), 0, String::new()),
        };

        self.groups
            .lock()
            .entry(group_id.to_string())
            .or_insert(entry);
        Ok(())
    }
}
