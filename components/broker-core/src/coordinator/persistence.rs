use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;

use bytes::Bytes;
use log::{error, info, warn};
use parking_lot::Mutex;
use snafu::ResultExt;
use sqlx::Row;

use super::types::{
    ERR_NOT_COORDINATOR, ERR_UNKNOWN_SERVER_ERROR, GroupEntry, GroupState, JoinGroupOutput,
    PendingJoinCompletion, PersistLockMap, PersistedGroupSnapshot, PersistedMemberSnapshot,
    SweepWork,
};
use crate::cluster::BrokerRegistry;
use crate::errors::{BrokerError, DatabaseSnafu};
use crate::metadata::BrokerMetadataStore;

/// Durably persist a Join completion snapshot BEFORE delivering `JoinGroupOutput` to waiters (`KB-003`, `KBC-003`).
pub(super) async fn deliver_join_completion(
    store: &BrokerMetadataStore,
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
    completion: PendingJoinCompletion,
) {
    match persist_group_snapshot_serialized(persist_locks, store, &completion.snapshot).await {
        Ok(()) => {
            info!(
                "broker={} group='{}' completed join phase (gen={}, leader='{}', members={})",
                registry.local().broker_id,
                completion.snapshot.group_id,
                completion.snapshot.generation_id,
                completion.snapshot.leader_id,
                completion.snapshot.members.len()
            );
            for (tx, out) in completion.deliveries {
                let _ = tx.send(out);
            }
        }
        Err(e) => {
            error!(
                "broker={} persist group '{}' after JoinGroup failed (evicting unpersisted state): {e}",
                registry.local().broker_id,
                completion.snapshot.group_id
            );
            groups.lock().remove(&completion.snapshot.group_id);
            persist_locks.lock().remove(&completion.snapshot.group_id);
            for (tx, out) in completion.deliveries {
                let _ = tx.send(JoinGroupOutput {
                    error_code: ERR_UNKNOWN_SERVER_ERROR,
                    generation_id: -1,
                    protocol_type: None,
                    protocol_name: None,
                    leader_id: String::new(),
                    member_id: out.member_id,
                    members: Vec::new(),
                });
            }
        }
    }
}

/// Periodic sweeper handling initial rebalance delay expiry, Join/Sync timeouts,
/// session timeouts, and coordinator ownership handoff.
pub(super) fn sweep_groups(
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
) -> SweepWork {
    let now = Instant::now();
    let mut work = SweepWork {
        join_completions: Vec::new(),
        snapshots: Vec::new(),
    };
    let mut guard = groups.lock();

    // Evict groups we no longer own due to rendezvous topology shift or incarnation fencing.
    let unowned: Vec<String> = guard
        .keys()
        .filter(|gid| !registry.is_local_group_coordinator(gid))
        .cloned()
        .collect();
    for gid in unowned {
        if let Some(mut g) = guard.remove(&gid) {
            info!(
                "broker={} evicting unowned group '{}' from local coordinator",
                registry.local().broker_id,
                gid
            );
            g.fail_all_waiters(ERR_NOT_COORDINATOR);
        }
        persist_locks.lock().remove(&gid);
    }

    for group in guard.values_mut() {
        group.pending_members.retain(|_, exp| *exp > now);

        match group.state {
            GroupState::PreparingRebalance => {
                let delay_ready = group
                    .initial_delay_deadline
                    .map(|d| now >= d)
                    .unwrap_or(true);
                if group.all_members_joined() && delay_ready {
                    if let Some(c) = group.prepare_join_completion() {
                        work.join_completions.push(c);
                    }
                } else if let Some(deadline) = group.rebalance_deadline
                    && now >= deadline
                {
                    let stale: Vec<String> = group
                        .members
                        .iter()
                        .filter(|(_, m)| m.awaiting_join.is_none())
                        .map(|(id, _)| id.clone())
                        .collect();
                    if !stale.is_empty() {
                        warn!(
                            "broker={} group='{}' rebalance timeout expired; dropping {} unjoined member(s)",
                            registry.local().broker_id,
                            group.group_id,
                            stale.len()
                        );
                    }
                    for id in stale {
                        if let Some(m) = group.members.remove(&id)
                            && let Some(inst) = m.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == id {
                            group.leader_id.clear();
                        }
                    }
                    if let Some(c) = group.prepare_join_completion() {
                        work.join_completions.push(c);
                    }
                }
            }
            GroupState::CompletingRebalance => {
                if let Some(deadline) = group.sync_deadline
                    && now >= deadline
                {
                    let leader = group.leader_id.clone();
                    warn!(
                        "broker={} group='{}' SyncGroup leader '{}' timed out; restarting rebalance",
                        registry.local().broker_id,
                        group.group_id,
                        leader
                    );
                    if let Some(m) = group.members.remove(&leader)
                        && let Some(inst) = m.group_instance_id
                    {
                        group.static_members.remove(&inst);
                    }
                    group.leader_id.clear();
                    if group.members.is_empty() {
                        group.state = GroupState::Empty;
                        group.sync_deadline = None;
                    } else {
                        group.enter_preparing_rebalance(None);
                    }
                    work.snapshots.push(group.snapshot_for_db());
                }
            }
            GroupState::Stable => {
                let expired: Vec<String> = group
                    .members
                    .iter()
                    .filter(|(_, m)| {
                        now.duration_since(m.last_heartbeat)
                            > Duration::from_millis(m.session_timeout_ms.max(1000) as u64)
                    })
                    .map(|(id, _)| id.clone())
                    .collect();
                if !expired.is_empty() {
                    warn!(
                        "broker={} group='{}' expiring {} timed-out member(s)",
                        registry.local().broker_id,
                        group.group_id,
                        expired.len()
                    );
                    for id in expired {
                        if let Some(m) = group.members.remove(&id)
                            && let Some(inst) = m.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == id {
                            group.leader_id.clear();
                        }
                    }
                    if group.members.is_empty() {
                        group.state = GroupState::Empty;
                        group.protocol_name.clear();
                    } else {
                        group.enter_preparing_rebalance(None);
                    }
                    work.snapshots.push(group.snapshot_for_db());
                }
            }
            GroupState::Empty | GroupState::Dead => {}
        }
    }

    work
}

pub(super) async fn load_persisted_members(
    store: &BrokerMetadataStore,
    group_id: &str,
) -> Result<Vec<PersistedMemberSnapshot>, BrokerError> {
    let rows = sqlx::query(
        "SELECT member_id, group_instance_id, client_id, client_host,
                session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment
         FROM broker_group_member
         WHERE group_id = ?
         ORDER BY member_id ASC",
    )
    .bind(group_id)
    .fetch_all(store.pool())
    .await
    .context(DatabaseSnafu {
        message: "load broker_group_member rows",
    })?;

    Ok(rows
        .into_iter()
        .map(|r| {
            let sub: Option<Vec<u8>> = r.get("subscription_meta");
            let assign: Option<Vec<u8>> = r.get("assignment");
            PersistedMemberSnapshot {
                member_id: r.get("member_id"),
                group_instance_id: r.get("group_instance_id"),
                client_id: r.get("client_id"),
                client_host: r.get("client_host"),
                session_timeout_ms: r.get("session_timeout_ms"),
                rebalance_timeout_ms: r.get("rebalance_timeout_ms"),
                subscription_meta: Bytes::from(sub.unwrap_or_default()),
                assignment: Bytes::from(assign.unwrap_or_default()),
            }
        })
        .collect())
}

/// Serialize all MySQL snapshot commits per `group_id` and drop superseded snapshots
/// (`snap.state_version <= committed_version`) so concurrent Join/Sync/Leave/sweeper writes
/// never overwrite newer state out of order or trigger InnoDB gap-lock deadlocks (`KBC-003`).
pub(super) async fn persist_group_snapshot_serialized(
    persist_locks: &PersistLockMap,
    store: &BrokerMetadataStore,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let lock = {
        let mut map = persist_locks.lock();
        map.entry(snap.group_id.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(0u64)))
            .clone()
    };
    let mut committed_version = lock.lock().await;
    if snap.state_version <= *committed_version {
        return Ok(());
    }
    persist_group_snapshot(store, snap).await?;
    *committed_version = snap.state_version;
    Ok(())
}

async fn persist_group_snapshot(
    store: &BrokerMetadataStore,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let mut tx = store.pool().begin().await.context(DatabaseSnafu {
        message: "begin persist_group_snapshot tx",
    })?;

    sqlx::query(
        "INSERT INTO broker_consumer_group
         (group_id, state, generation_id, protocol_type, protocol_name, leader_id)
         VALUES (?, ?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           state = VALUES(state),
           generation_id = VALUES(generation_id),
           protocol_type = VALUES(protocol_type),
           protocol_name = VALUES(protocol_name),
           leader_id = VALUES(leader_id)",
    )
    .bind(&snap.group_id)
    .bind(snap.state as u8)
    .bind(snap.generation_id)
    .bind(&snap.protocol_type)
    .bind(&snap.protocol_name)
    .bind(&snap.leader_id)
    .execute(&mut *tx)
    .await
    .context(DatabaseSnafu {
        message: "upsert broker_consumer_group",
    })?;

    sqlx::query("DELETE FROM broker_group_member WHERE group_id = ?")
        .bind(&snap.group_id)
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "clear broker_group_member",
        })?;

    for m in &snap.members {
        sqlx::query(
            "INSERT INTO broker_group_member
             (group_id, member_id, group_instance_id, client_id, client_host, session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&snap.group_id)
        .bind(&m.member_id)
        .bind(&m.group_instance_id)
        .bind(&m.client_id)
        .bind(&m.client_host)
        .bind(m.session_timeout_ms)
        .bind(m.rebalance_timeout_ms)
        .bind(m.subscription_meta.as_ref())
        .bind(m.assignment.as_ref())
        .execute(&mut *tx)
        .await
        .context(DatabaseSnafu {
            message: "insert broker_group_member",
        })?;
    }

    tx.commit().await.context(DatabaseSnafu {
        message: "commit persist_group_snapshot tx",
    })?;
    Ok(())
}
