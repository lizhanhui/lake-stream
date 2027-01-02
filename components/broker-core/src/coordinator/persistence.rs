use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::{error, info, warn};
use parking_lot::Mutex;
use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerResult, GroupHeader,
    GroupMemberRecord, GroupStateKind,
};

use super::types::{
    ERR_NOT_COORDINATOR, ERR_UNKNOWN_SERVER_ERROR, GroupEntry, GroupState, JoinGroupOutput,
    PendingJoinCompletion, PersistCursor, PersistLockMap, PersistedGroupSnapshot, SweepWork,
};
use crate::cluster::BrokerRegistry;
use crate::errors::{BrokerError, MetadataSnafu, NotCoordinatorSnafu};
use crate::metadata::BrokerMetadataStore;

pub(super) fn to_pm_group_state(s: GroupState) -> GroupStateKind {
    match s {
        GroupState::Empty => GroupStateKind::Empty,
        GroupState::PreparingRebalance => GroupStateKind::PreparingRebalance,
        GroupState::CompletingRebalance => GroupStateKind::CompletingRebalance,
        GroupState::Stable => GroupStateKind::Stable,
        GroupState::Dead => GroupStateKind::Dead,
    }
}

pub(super) fn from_pm_group_state(s: GroupStateKind) -> GroupState {
    match s {
        GroupStateKind::Empty => GroupState::Empty,
        GroupStateKind::PreparingRebalance => GroupState::PreparingRebalance,
        GroupStateKind::CompletingRebalance => GroupState::CompletingRebalance,
        GroupStateKind::Stable => GroupState::Stable,
        GroupStateKind::Dead => GroupState::Dead,
    }
}

/// Durably persist a Join completion snapshot to PM BEFORE delivering `JoinGroupOutput` to waiters.
pub(super) async fn deliver_join_completion(
    store: &BrokerMetadataStore,
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
    completion: PendingJoinCompletion,
) {
    match persist_group_snapshot_serialized(persist_locks, store, &completion.snapshot).await {
        Ok(()) => {
            if !registry.is_local_group_coordinator(&completion.snapshot.group_id) {
                if let Some(mut evicted) = groups.lock().remove(&completion.snapshot.group_id) {
                    evicted.fail_all_waiters(ERR_NOT_COORDINATOR);
                }
                persist_locks.lock().remove(&completion.snapshot.group_id);
                for (tx, out) in completion.deliveries {
                    let _ = tx.send(JoinGroupOutput {
                        error_code: ERR_NOT_COORDINATOR,
                        generation_id: -1,
                        protocol_type: None,
                        protocol_name: None,
                        leader_id: String::new(),
                        member_id: out.member_id,
                        members: Vec::new(),
                    });
                }
                return;
            }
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
            let err_code = if matches!(e, BrokerError::NotCoordinator { .. }) {
                ERR_NOT_COORDINATOR
            } else {
                ERR_UNKNOWN_SERVER_ERROR
            };
            error!(
                "broker={} persist group '{}' after JoinGroup failed (evicting unpersisted state): {e}",
                registry.local().broker_id,
                completion.snapshot.group_id
            );
            if let Some(mut evicted) = groups.lock().remove(&completion.snapshot.group_id) {
                evicted.fail_all_waiters(err_code);
            }
            persist_locks.lock().remove(&completion.snapshot.group_id);
            for (tx, out) in completion.deliveries {
                let _ = tx.send(JoinGroupOutput {
                    error_code: err_code,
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
    let mut work = SweepWork {
        join_completions: Vec::new(),
        snapshots: Vec::new(),
    };
    let mut guard = groups.lock();
    let now = Instant::now();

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
                        now.saturating_duration_since(m.last_heartbeat)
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

/// Serialize all PM `PutGroupSnapshot` commits per `group_id`, drop superseded local snapshots,
/// and enforce coordinator claim fencing.
pub(super) async fn persist_group_snapshot_serialized(
    persist_locks: &PersistLockMap,
    store: &BrokerMetadataStore,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let lock = {
        let mut map = persist_locks.lock();
        map.entry(snap.group_id.clone())
            .or_insert_with(|| {
                Arc::new(tokio::sync::Mutex::new(PersistCursor {
                    state_version: 0,
                    group_version: 0,
                    offset_revision: 0,
                    token: None,
                }))
            })
            .clone()
    };
    let mut cur = lock.lock().await;
    if snap.state_version <= cur.state_version {
        return Ok(());
    }
    let Some(token) = cur.token.clone() else {
        return NotCoordinatorSnafu {
            group_id: snap.group_id.clone(),
        }
        .fail();
    };
    let peer = store.local_peer()?;
    let header = GroupHeader {
        group_id: snap.group_id.clone(),
        state: to_pm_group_state(snap.state),
        generation_id: snap.generation_id,
        protocol_type: snap.protocol_type.clone(),
        protocol_name: snap.protocol_name.clone(),
        leader_id: snap.leader_id.clone(),
    };
    let members: Vec<GroupMemberRecord> = snap
        .members
        .iter()
        .map(|m| GroupMemberRecord {
            member_id: m.member_id.clone(),
            group_instance_id: m.group_instance_id.clone(),
            client_id: m.client_id.clone(),
            client_host: m.client_host.clone(),
            session_timeout_ms: m.session_timeout_ms,
            rebalance_timeout_ms: m.rebalance_timeout_ms,
            subscription_meta: Some(m.subscription_meta.clone()),
            assignment: Some(m.assignment.clone()),
        })
        .collect();

    match store
        .client()
        .mutate(
            BrokerCaller::Registered(peer),
            BrokerMutation::PutGroupSnapshot {
                token,
                base_version: cur.group_version,
                state_version: snap.state_version,
                header,
                members,
            },
            None,
        )
        .await
    {
        Ok((BrokerResult::PutGroupSnapshot(res), _)) => {
            cur.group_version = res.group_version;
            cur.state_version = snap.state_version;
            Ok(())
        }
        Err(BrokerClientError::Broker(PmBrokerError::NotCoordinator)) => NotCoordinatorSnafu {
            group_id: snap.group_id.clone(),
        }
        .fail(),
        Err(e) => Err(e.into()),
        Ok(other) => MetadataSnafu {
            message: format!("unexpected PutGroupSnapshot reply: {other:?}"),
        }
        .fail(),
    }
}
