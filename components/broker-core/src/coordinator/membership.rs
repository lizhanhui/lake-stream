use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use log::{error, info};
use tokio::sync::oneshot;
use uuid::Uuid;

use super::GroupCoordinator;
use super::persistence::{
    deliver_join_completion, evict_group_if_token_matches, persist_group_snapshot_serialized,
};
use super::types::{
    ERR_FENCED_INSTANCE_ID, ERR_ILLEGAL_GENERATION, ERR_INCONSISTENT_GROUP_PROTOCOL,
    ERR_INVALID_GROUP_ID, ERR_INVALID_SESSION_TIMEOUT, ERR_MEMBER_ID_REQUIRED, ERR_NONE,
    ERR_NOT_COORDINATOR, ERR_REBALANCE_IN_PROGRESS, ERR_UNKNOWN_MEMBER_ID,
    ERR_UNKNOWN_SERVER_ERROR, GroupState, JoinGroupInput, JoinGroupMemberView, JoinGroupOutput,
    LeaveMemberInput, LeaveMemberOutput, MemberState, PendingJoinCompletion,
    PersistedGroupSnapshot, SyncGroupOutput,
};
use crate::errors::BrokerError;

impl GroupCoordinator {
    /// Handle Kafka `JoinGroup` (v0..v9), including KIP-394 (`MEMBER_ID_REQUIRED`) and
    /// KIP-345 static member fast-rejoin without rebalance (`KB-007`).
    pub async fn join_group(&self, input: JoinGroupInput) -> Result<JoinGroupOutput, BrokerError> {
        if input.group_id.is_empty() {
            return Ok(JoinGroupOutput {
                error_code: ERR_INVALID_GROUP_ID,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: String::new(),
                members: Vec::new(),
            });
        }
        self.ensure_coordinator(&input.group_id)?;

        if input.session_timeout_ms < self.config.group_min_session_timeout_ms
            || input.session_timeout_ms > self.config.group_max_session_timeout_ms
        {
            return Ok(JoinGroupOutput {
                error_code: ERR_INVALID_SESSION_TIMEOUT,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: input.member_id,
                members: Vec::new(),
            });
        }
        if input.protocols.is_empty() || input.protocol_type.is_empty() {
            return Ok(JoinGroupOutput {
                error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                generation_id: -1,
                protocol_type: None,
                protocol_name: None,
                leader_id: String::new(),
                member_id: input.member_id,
                members: Vec::new(),
            });
        }

        self.ensure_group_loaded(&input.group_id).await?;

        enum JoinAction {
            StaticFastRejoin(Box<(JoinGroupOutput, PersistedGroupSnapshot)>),
            Await {
                rx: oneshot::Receiver<JoinGroupOutput>,
                completion: Option<Box<PendingJoinCompletion>>,
            },
        }

        let action = {
            let mut guard = self.groups.lock();
            let Some(group) = guard.get_mut(&input.group_id) else {
                return Ok(JoinGroupOutput {
                    error_code: ERR_NOT_COORDINATOR,
                    generation_id: -1,
                    protocol_type: None,
                    protocol_name: None,
                    leader_id: String::new(),
                    member_id: input.member_id,
                    members: Vec::new(),
                });
            };

            let now = Instant::now();
            group.pending_members.retain(|_, exp| *exp > now);

            // Validate protocol_type and protocol intersection against existing members.
            if !group.members.is_empty() {
                if !group.protocol_type.is_empty() && group.protocol_type != input.protocol_type {
                    return Ok(JoinGroupOutput {
                        error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                        generation_id: -1,
                        protocol_type: None,
                        protocol_name: None,
                        leader_id: String::new(),
                        member_id: input.member_id,
                        members: Vec::new(),
                    });
                }
                let common = group.candidate_protocols();
                if !common.is_empty() && !input.protocols.iter().any(|p| common.contains(&p.name)) {
                    return Ok(JoinGroupOutput {
                        error_code: ERR_INCONSISTENT_GROUP_PROTOCOL,
                        generation_id: -1,
                        protocol_type: None,
                        protocol_name: None,
                        leader_id: String::new(),
                        member_id: input.member_id,
                        members: Vec::new(),
                    });
                }
            }

            // KIP-345 static membership rejoin in Stable state: if group_instance_id matches
            // an existing live member whose protocol & subscription metadata are unchanged,
            // fence the old member_id and return the current generation WITHOUT rebalancing (`KB-007`).
            if let Some(ref inst_id) = input.group_instance_id
                && group.state == GroupState::Stable
                && let Some(old_id) = group.static_members.get(inst_id).cloned()
                && let Some(old_member) = group.members.get(&old_id)
                && !group.protocol_name.is_empty()
                && input
                    .protocols
                    .iter()
                    .find(|p| p.name == group.protocol_name)
                    .map(|p| p.metadata == old_member.metadata_for_protocol(&group.protocol_name))
                    .unwrap_or(false)
            {
                let mut old_member = group.members.remove(&old_id).unwrap();
                old_member.fail_waiters(ERR_FENCED_INSTANCE_ID);
                let new_member_id = if input.member_id.is_empty() || input.member_id == old_id {
                    format!("{}-{inst_id}-{}", input.client_id, Uuid::new_v4())
                } else {
                    input.member_id.clone()
                };
                if group.leader_id == old_id {
                    group.leader_id = new_member_id.clone();
                }
                group
                    .static_members
                    .insert(inst_id.clone(), new_member_id.clone());

                let replaced = MemberState {
                    member_id: new_member_id.clone(),
                    group_instance_id: Some(inst_id.clone()),
                    client_id: input.client_id,
                    client_host: input.client_host,
                    session_timeout_ms: input.session_timeout_ms,
                    rebalance_timeout_ms: if input.rebalance_timeout_ms > 0 {
                        input.rebalance_timeout_ms
                    } else {
                        input.session_timeout_ms
                    },
                    protocols: input.protocols,
                    assignment: old_member.assignment,
                    last_heartbeat: now,
                    awaiting_join: None,
                    awaiting_sync: None,
                };
                group.members.insert(new_member_id.clone(), replaced);

                let proto_name = group.protocol_name.clone();
                let members_for_this = if group.leader_id == new_member_id {
                    let mut views: Vec<JoinGroupMemberView> = group
                        .members
                        .values()
                        .map(|m| JoinGroupMemberView {
                            member_id: m.member_id.clone(),
                            group_instance_id: m.group_instance_id.clone(),
                            metadata: m.metadata_for_protocol(&proto_name),
                        })
                        .collect();
                    views.sort_by(|a, b| a.member_id.cmp(&b.member_id));
                    views
                } else {
                    Vec::new()
                };

                let out = JoinGroupOutput {
                    error_code: ERR_NONE,
                    generation_id: group.generation_id,
                    protocol_type: Some(group.protocol_type.clone()),
                    protocol_name: Some(proto_name),
                    leader_id: group.leader_id.clone(),
                    member_id: new_member_id,
                    members: members_for_this,
                };
                let snap = group.snapshot_for_db();
                JoinAction::StaticFastRejoin(Box::new((out, snap)))
            } else {
                // Standard JoinGroup path (dynamic or static with subscription change / new member).
                let assigned_member_id = if let Some(ref inst_id) = input.group_instance_id {
                    if let Some(old_id) = group.static_members.get(inst_id).cloned()
                        && (input.member_id.is_empty() || input.member_id != old_id)
                    {
                        if let Some(mut old_member) = group.members.remove(&old_id) {
                            old_member.fail_waiters(ERR_FENCED_INSTANCE_ID);
                        }
                        if group.leader_id == old_id {
                            group.leader_id.clear();
                        }
                    }
                    if input.member_id.is_empty() {
                        format!("{}-{inst_id}-{}", input.client_id, Uuid::new_v4())
                    } else {
                        input.member_id.clone()
                    }
                } else if input.member_id.is_empty() {
                    let new_id = format!("{}-{}", input.client_id, Uuid::new_v4());
                    if input.require_known_member_id {
                        let ttl = Duration::from_millis(input.session_timeout_ms.max(6_000) as u64);
                        group.pending_members.insert(new_id.clone(), now + ttl);
                        return Ok(JoinGroupOutput {
                            error_code: ERR_MEMBER_ID_REQUIRED,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: new_id,
                            members: Vec::new(),
                        });
                    }
                    new_id
                } else {
                    if !group.members.contains_key(&input.member_id)
                        && group.pending_members.remove(&input.member_id).is_none()
                    {
                        return Ok(JoinGroupOutput {
                            error_code: ERR_UNKNOWN_MEMBER_ID,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: String::new(),
                            members: Vec::new(),
                        });
                    }
                    input.member_id.clone()
                };

                let was_empty = group.members.is_empty();
                if group.protocol_type.is_empty() || was_empty {
                    group.protocol_type = input.protocol_type.clone();
                }

                let (tx, rx) = oneshot::channel();
                let rebalance_timeout_ms = if input.rebalance_timeout_ms > 0 {
                    input.rebalance_timeout_ms
                } else {
                    input.session_timeout_ms
                };

                if let Some(ref inst_id) = input.group_instance_id {
                    group
                        .static_members
                        .insert(inst_id.clone(), assigned_member_id.clone());
                }

                let member = group
                    .members
                    .entry(assigned_member_id.clone())
                    .or_insert_with(|| MemberState {
                        member_id: assigned_member_id.clone(),
                        group_instance_id: input.group_instance_id.clone(),
                        client_id: input.client_id.clone(),
                        client_host: input.client_host.clone(),
                        session_timeout_ms: input.session_timeout_ms,
                        rebalance_timeout_ms,
                        protocols: input.protocols.clone(),
                        assignment: Bytes::new(),
                        last_heartbeat: now,
                        awaiting_join: None,
                        awaiting_sync: None,
                    });
                member.session_timeout_ms = input.session_timeout_ms;
                member.rebalance_timeout_ms = rebalance_timeout_ms;
                member.protocols = input.protocols;
                member.client_id = input.client_id;
                member.client_host = input.client_host;
                member.last_heartbeat = now;
                member.awaiting_join = Some(tx);

                if group.state != GroupState::PreparingRebalance {
                    let delay = if was_empty && self.config.group_initial_rebalance_delay_ms > 0 {
                        Some(Duration::from_millis(
                            self.config.group_initial_rebalance_delay_ms,
                        ))
                    } else {
                        None
                    };
                    group.enter_preparing_rebalance(delay);
                }

                let delay_ready = group
                    .initial_delay_deadline
                    .map(|d| Instant::now() >= d)
                    .unwrap_or(true);

                let completion = if group.all_members_joined() && delay_ready {
                    group.prepare_join_completion().map(Box::new)
                } else {
                    None
                };

                JoinAction::Await { rx, completion }
            }
        };

        match action {
            JoinAction::StaticFastRejoin(boxed) => {
                let (out, snap) = *boxed;
                if let Err(e) = persist_group_snapshot_serialized(
                    &self.persist_locks,
                    &self.groups,
                    &self.store,
                    &self.payload_store,
                    &self.registry,
                    &snap,
                )
                .await
                {
                    error!(
                        "broker={} persist static fast-rejoin for group '{}' failed: {e}",
                        self.registry.local().broker_id,
                        snap.group_id
                    );
                    evict_group_if_token_matches(
                        &self.groups,
                        &self.persist_locks,
                        &snap.group_id,
                        snap.origin_token.as_ref(),
                        ERR_NOT_COORDINATOR,
                    );
                    return Err(e);
                }
                info!(
                    "broker={} static fast-rejoin group='{}' member='{}' kept gen={}",
                    self.registry.local().broker_id,
                    snap.group_id,
                    out.member_id,
                    out.generation_id
                );
                Ok(out)
            }
            JoinAction::Await { rx, completion } => {
                if let Some(c) = completion {
                    deliver_join_completion(
                        &self.store,
                        &self.payload_store,
                        &self.groups,
                        &self.persist_locks,
                        &self.registry,
                        *c,
                    )
                    .await;
                }
                match rx.await {
                    Ok(out) => Ok(out),
                    Err(_) => {
                        let code = if !self.registry.is_local_group_coordinator(&input.group_id) {
                            ERR_NOT_COORDINATOR
                        } else {
                            ERR_REBALANCE_IN_PROGRESS
                        };
                        Ok(JoinGroupOutput {
                            error_code: code,
                            generation_id: -1,
                            protocol_type: None,
                            protocol_name: None,
                            leader_id: String::new(),
                            member_id: String::new(),
                            members: Vec::new(),
                        })
                    }
                }
            }
        }
    }

    /// Handle Kafka `SyncGroup` (v0..v5), persisting assignments durably BEFORE waking followers (`KB-003`).
    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        assignments: HashMap<String, Bytes>,
    ) -> Result<SyncGroupOutput, BrokerError> {
        if group_id.is_empty() {
            return Ok(SyncGroupOutput {
                error_code: ERR_INVALID_GROUP_ID,
                protocol_type: None,
                protocol_name: None,
                assignment: Bytes::new(),
            });
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        struct LeaderSyncCommit {
            leader_out: SyncGroupOutput,
            snapshot: PersistedGroupSnapshot,
            follower_deliveries: Vec<(oneshot::Sender<SyncGroupOutput>, SyncGroupOutput)>,
        }

        enum Action {
            Immediate(Box<SyncGroupOutput>),
            LeaderCommit(Box<LeaderSyncCommit>),
            Wait(oneshot::Receiver<SyncGroupOutput>),
        }

        let action = {
            let mut guard = self.groups.lock();
            let Some(group) = guard.get_mut(group_id) else {
                return Ok(SyncGroupOutput {
                    error_code: ERR_UNKNOWN_MEMBER_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            };

            if let Some(inst) = group_instance_id
                && let Some(active_id) = group.static_members.get(inst)
                && active_id != member_id
            {
                return Ok(SyncGroupOutput {
                    error_code: ERR_FENCED_INSTANCE_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }

            if !group.members.contains_key(member_id) {
                return Ok(SyncGroupOutput {
                    error_code: ERR_UNKNOWN_MEMBER_ID,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }
            if generation_id != group.generation_id {
                return Ok(SyncGroupOutput {
                    error_code: ERR_ILLEGAL_GENERATION,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                });
            }

            match group.state {
                GroupState::PreparingRebalance => Action::Immediate(Box::new(SyncGroupOutput {
                    error_code: ERR_REBALANCE_IN_PROGRESS,
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                })),
                GroupState::Stable => {
                    let member = group.members.get_mut(member_id).unwrap();
                    member.last_heartbeat = Instant::now();
                    Action::Immediate(Box::new(SyncGroupOutput {
                        error_code: ERR_NONE,
                        protocol_type: Some(group.protocol_type.clone()),
                        protocol_name: Some(group.protocol_name.clone()),
                        assignment: member.assignment.clone(),
                    }))
                }
                GroupState::CompletingRebalance => {
                    let now = Instant::now();
                    if member_id == group.leader_id {
                        let proto_type = group.protocol_type.clone();
                        let proto_name = group.protocol_name.clone();
                        let mut follower_deliveries = Vec::new();
                        for (mid, m) in group.members.iter_mut() {
                            m.assignment = assignments.get(mid).cloned().unwrap_or_default();
                            m.last_heartbeat = now;
                            if mid != member_id
                                && let Some(tx) = m.awaiting_sync.take()
                            {
                                follower_deliveries.push((
                                    tx,
                                    SyncGroupOutput {
                                        error_code: ERR_NONE,
                                        protocol_type: Some(proto_type.clone()),
                                        protocol_name: Some(proto_name.clone()),
                                        assignment: m.assignment.clone(),
                                    },
                                ));
                            }
                        }
                        let leader_assignment = group
                            .members
                            .get(member_id)
                            .map(|m| m.assignment.clone())
                            .unwrap_or_default();
                        group.state = GroupState::Stable;
                        group.sync_deadline = None;
                        let snapshot = group.snapshot_for_db();
                        Action::LeaderCommit(Box::new(LeaderSyncCommit {
                            leader_out: SyncGroupOutput {
                                error_code: ERR_NONE,
                                protocol_type: Some(proto_type),
                                protocol_name: Some(proto_name),
                                assignment: leader_assignment,
                            },
                            snapshot,
                            follower_deliveries,
                        }))
                    } else {
                        let (tx, rx) = oneshot::channel();
                        let member = group.members.get_mut(member_id).unwrap();
                        member.last_heartbeat = now;
                        member.awaiting_sync = Some(tx);
                        Action::Wait(rx)
                    }
                }
                GroupState::Empty | GroupState::Dead => {
                    Action::Immediate(Box::new(SyncGroupOutput {
                        error_code: ERR_UNKNOWN_MEMBER_ID,
                        protocol_type: None,
                        protocol_name: None,
                        assignment: Bytes::new(),
                    }))
                }
            }
        };

        match action {
            Action::Immediate(out) => Ok(*out),
            Action::LeaderCommit(commit) => {
                let commit = *commit;
                match persist_group_snapshot_serialized(
                    &self.persist_locks,
                    &self.groups,
                    &self.store,
                    &self.payload_store,
                    &self.registry,
                    &commit.snapshot,
                )
                .await
                {
                    Ok(()) => {
                        info!(
                            "broker={} group='{}' stabilized at gen={} (members={})",
                            self.registry.local().broker_id,
                            commit.snapshot.group_id,
                            commit.snapshot.generation_id,
                            commit.snapshot.members.len()
                        );
                        for (tx, out) in commit.follower_deliveries {
                            let _ = tx.send(out);
                        }
                        Ok(commit.leader_out)
                    }
                    Err(e) => {
                        error!(
                            "broker={} persist group '{}' after SyncGroup failed (evicting group): {e}",
                            self.registry.local().broker_id,
                            commit.snapshot.group_id
                        );
                        evict_group_if_token_matches(
                            &self.groups,
                            &self.persist_locks,
                            &commit.snapshot.group_id,
                            commit.snapshot.origin_token.as_ref(),
                            ERR_UNKNOWN_SERVER_ERROR,
                        );
                        for (tx, _) in commit.follower_deliveries {
                            let _ = tx.send(SyncGroupOutput {
                                error_code: ERR_UNKNOWN_SERVER_ERROR,
                                protocol_type: None,
                                protocol_name: None,
                                assignment: Bytes::new(),
                            });
                        }
                        Err(e)
                    }
                }
            }
            Action::Wait(rx) => match rx.await {
                Ok(out) => Ok(out),
                Err(_) => {
                    let code = if !self.registry.is_local_group_coordinator(group_id) {
                        ERR_NOT_COORDINATOR
                    } else {
                        ERR_REBALANCE_IN_PROGRESS
                    };
                    Ok(SyncGroupOutput {
                        error_code: code,
                        protocol_type: None,
                        protocol_name: None,
                        assignment: Bytes::new(),
                    })
                }
            },
        }
    }

    /// Handle Kafka `Heartbeat` (v0..v4).
    pub async fn heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Result<i16, BrokerError> {
        if group_id.is_empty() {
            return Ok(ERR_INVALID_GROUP_ID);
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        let mut guard = self.groups.lock();
        let Some(group) = guard.get_mut(group_id) else {
            return Ok(ERR_UNKNOWN_MEMBER_ID);
        };

        if let Some(inst) = group_instance_id
            && let Some(active_id) = group.static_members.get(inst)
            && active_id != member_id
        {
            return Ok(ERR_FENCED_INSTANCE_ID);
        }

        let Some(member) = group.members.get_mut(member_id) else {
            return Ok(ERR_UNKNOWN_MEMBER_ID);
        };

        if generation_id != group.generation_id {
            return Ok(ERR_ILLEGAL_GENERATION);
        }

        member.last_heartbeat = Instant::now();
        match group.state {
            GroupState::PreparingRebalance => Ok(ERR_REBALANCE_IN_PROGRESS),
            GroupState::Stable | GroupState::CompletingRebalance => Ok(ERR_NONE),
            GroupState::Empty | GroupState::Dead => Ok(ERR_UNKNOWN_MEMBER_ID),
        }
    }

    /// Handle Kafka `LeaveGroup` (v0..v5).
    pub async fn leave_group(
        &self,
        group_id: &str,
        members_to_leave: Vec<LeaveMemberInput>,
    ) -> Result<(i16, Vec<LeaveMemberOutput>), BrokerError> {
        if group_id.is_empty() {
            return Ok((ERR_INVALID_GROUP_ID, Vec::new()));
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        let (results, completion_to_deliver, snap_to_persist) = {
            let mut guard = self.groups.lock();
            let Some(group) = guard.get_mut(group_id) else {
                let res = members_to_leave
                    .into_iter()
                    .map(|m| LeaveMemberOutput {
                        member_id: m.member_id,
                        group_instance_id: m.group_instance_id,
                        error_code: ERR_UNKNOWN_MEMBER_ID,
                    })
                    .collect();
                return Ok((ERR_NONE, res));
            };

            let mut removed_any = false;
            let mut outputs = Vec::with_capacity(members_to_leave.len());

            for item in members_to_leave {
                let resolved_id = if !item.member_id.is_empty() {
                    Some(item.member_id.clone())
                } else if let Some(ref inst) = item.group_instance_id {
                    group.static_members.get(inst).cloned()
                } else {
                    None
                };

                let code = match resolved_id {
                    Some(mid) if group.members.contains_key(&mid) => {
                        if let Some(removed) = group.members.remove(&mid)
                            && let Some(inst) = removed.group_instance_id
                        {
                            group.static_members.remove(&inst);
                        }
                        if group.leader_id == mid {
                            group.leader_id.clear();
                        }
                        removed_any = true;
                        ERR_NONE
                    }
                    _ => ERR_UNKNOWN_MEMBER_ID,
                };
                outputs.push(LeaveMemberOutput {
                    member_id: item.member_id,
                    group_instance_id: item.group_instance_id,
                    error_code: code,
                });
            }

            let mut completion = None;
            let mut snap = None;
            if removed_any {
                if group.members.is_empty() {
                    group.state = GroupState::Empty;
                    group.leader_id.clear();
                    group.protocol_name.clear();
                    group.rebalance_deadline = None;
                    group.sync_deadline = None;
                    snap = Some(group.snapshot_for_db());
                } else if group.state == GroupState::PreparingRebalance {
                    let delay_ready = group
                        .initial_delay_deadline
                        .map(|d| Instant::now() >= d)
                        .unwrap_or(true);
                    if group.all_members_joined() && delay_ready {
                        completion = group.prepare_join_completion();
                    } else {
                        snap = Some(group.snapshot_for_db());
                    }
                } else {
                    group.enter_preparing_rebalance(None);
                    snap = Some(group.snapshot_for_db());
                }
            }

            (outputs, completion, snap)
        };

        if let Some(c) = completion_to_deliver {
            deliver_join_completion(
                &self.store,
                &self.payload_store,
                &self.groups,
                &self.persist_locks,
                &self.registry,
                c,
            )
            .await;
        } else if let Some(snap) = snap_to_persist {
            if let Err(e) = persist_group_snapshot_serialized(
                &self.persist_locks,
                &self.groups,
                &self.store,
                &self.payload_store,
                &self.registry,
                &snap,
            )
            .await
            {
                error!(
                    "broker={} persist group '{group_id}' after LeaveGroup failed: {e}",
                    self.registry.local().broker_id
                );
                evict_group_if_token_matches(
                    &self.groups,
                    &self.persist_locks,
                    group_id,
                    snap.origin_token.as_ref(),
                    ERR_NOT_COORDINATOR,
                );
                return Err(e);
            }
            info!(
                "broker={} LeaveGroup processed for group='{}' (remaining_members={}, state={:?})",
                self.registry.local().broker_id,
                group_id,
                snap.members.len(),
                snap.state
            );
        }

        Ok((ERR_NONE, results))
    }
}
