use std::collections::HashMap;
use std::time::{Duration, Instant};

use bytes::Bytes;
use log::{debug, error, info, warn};
use parking_lot::Mutex;
use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    CoordinatorToken, GroupHeader, GroupMemberDescriptor, GroupStateKind,
};
use uuid::Uuid;

use super::types::{
    ERR_NOT_COORDINATOR, ERR_UNKNOWN_SERVER_ERROR, GroupEntry, GroupState, JoinGroupOutput,
    PendingJoinCompletion, PersistLockMap, PersistedGroupSnapshot, SweepWork,
};
use crate::cluster::BrokerRegistry;
use crate::errors::{BrokerError, MetadataSnafu, NotCoordinatorSnafu};
use crate::group_payload_store::{
    GroupPayloadReadError, GroupPayloadStore, PackMemberInput, pack_member_payloads,
    unpack_member_payloads,
};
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

/// Evict `group_id` ONLY when the currently installed `GroupEntry` still belongs to `origin_token`
/// (preventing a late/paused task from an evicted claim from tearing down a successor claim).
pub(super) fn evict_group_if_token_matches(
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    group_id: &str,
    origin_token: Option<&CoordinatorToken>,
    err_code: i16,
) {
    let should_evict = {
        let mut guard = groups.lock();
        let matches = guard
            .get(group_id)
            .is_some_and(|g| origin_token.is_none() || g.origin_token.as_ref() == origin_token);
        if matches {
            if let Some(mut evicted) = guard.remove(group_id) {
                evicted.fail_all_waiters(err_code);
            }
            true
        } else {
            false
        }
    };
    if should_evict {
        persist_locks.lock().remove(group_id);
    }
}

fn is_token_installed(
    groups: &Mutex<HashMap<String, GroupEntry>>,
    group_id: &str,
    origin_token: &CoordinatorToken,
) -> bool {
    groups
        .lock()
        .get(group_id)
        .and_then(|g| g.origin_token.as_ref())
        == Some(origin_token)
}

/// Durably persist a Join completion snapshot to PS-KV + PM BEFORE delivering `JoinGroupOutput`.
pub(super) async fn deliver_join_completion(
    store: &BrokerMetadataStore,
    payload_store: &GroupPayloadStore,
    groups: &Mutex<HashMap<String, GroupEntry>>,
    persist_locks: &PersistLockMap,
    registry: &BrokerRegistry,
    completion: PendingJoinCompletion,
) {
    match persist_group_snapshot_serialized(
        persist_locks,
        groups,
        store,
        payload_store,
        registry,
        &completion.snapshot,
    )
    .await
    {
        Ok(()) => {
            let still_ours = registry.is_local_group_coordinator(&completion.snapshot.group_id)
                && completion
                    .snapshot
                    .origin_token
                    .as_ref()
                    .is_some_and(|tok| {
                        is_token_installed(groups, &completion.snapshot.group_id, tok)
                    });
            if !still_ours {
                evict_group_if_token_matches(
                    groups,
                    persist_locks,
                    &completion.snapshot.group_id,
                    completion.snapshot.origin_token.as_ref(),
                    ERR_NOT_COORDINATOR,
                );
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
            evict_group_if_token_matches(
                groups,
                persist_locks,
                &completion.snapshot.group_id,
                completion.snapshot.origin_token.as_ref(),
                err_code,
            );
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

/// Serialize all PS-KV payload uploads and PM `PutGroupSnapshot` commits per `group_id`,
/// binding every step strictly to `snap.origin_token` so stale claims never coalesce, advance
/// cursors, publish, or evict successor claims.
pub(super) async fn persist_group_snapshot_serialized(
    persist_locks: &PersistLockMap,
    groups: &Mutex<HashMap<String, GroupEntry>>,
    store: &BrokerMetadataStore,
    payload_store: &GroupPayloadStore,
    registry: &BrokerRegistry,
    snap: &PersistedGroupSnapshot,
) -> Result<(), BrokerError> {
    let Some(origin_token) = snap.origin_token.clone() else {
        return NotCoordinatorSnafu {
            group_id: snap.group_id.clone(),
        }
        .fail();
    };
    let Some(lock) = persist_locks.lock().get(&snap.group_id).cloned() else {
        return NotCoordinatorSnafu {
            group_id: snap.group_id.clone(),
        }
        .fail();
    };
    let mut cur = lock.lock().await;

    // Verify claim identity BEFORE coalescing or mutating any cursor state!
    if cur.token.as_ref() != Some(&origin_token)
        || !is_token_installed(groups, &snap.group_id, &origin_token)
    {
        return NotCoordinatorSnafu {
            group_id: snap.group_id.clone(),
        }
        .fail();
    }
    if snap.state_version <= cur.state_version {
        return Ok(());
    }

    let peer = store.local_peer()?;
    let pack_inputs: Vec<PackMemberInput<'_>> = snap
        .members
        .iter()
        .map(|m| PackMemberInput {
            member_id: &m.member_id,
            group_instance_id: m.group_instance_id.as_deref(),
            client_id: &m.client_id,
            client_host: &m.client_host,
            session_timeout_ms: m.session_timeout_ms,
            rebalance_timeout_ms: m.rebalance_timeout_ms,
            subscription_meta: Some(m.subscription_meta.as_ref()),
            assignment: Some(m.assignment.as_ref()),
        })
        .collect();
    let (descriptors, payload_bytes) = pack_member_payloads(&pack_inputs)?;

    for _attempt in 0..3 {
        if cur.token.as_ref() != Some(&origin_token)
            || !is_token_installed(groups, &snap.group_id, &origin_token)
        {
            return NotCoordinatorSnafu {
                group_id: snap.group_id.clone(),
            }
            .fail();
        }
        if snap.state_version <= cur.state_version {
            return Ok(());
        }

        cur.next_persist_seq = cur.next_persist_seq.saturating_add(1);
        let persist_seq = cur.next_persist_seq;
        let base_version = cur.group_version;

        let manifest = if payload_bytes.is_empty() {
            None
        } else {
            let upload_id = Uuid::new_v4();
            match store
                .client()
                .mutate(
                    BrokerCaller::Registered(peer),
                    BrokerMutation::BeginGroupUpload {
                        token: origin_token.clone(),
                        base_version,
                        persist_seq,
                        upload_id,
                    },
                    None,
                )
                .await
            {
                Ok((BrokerResult::Ack, _)) => {}
                Err(BrokerClientError::Broker(PmBrokerError::PersistSeqConflict {
                    highest_persist_seq,
                })) => {
                    cur.next_persist_seq = cur.next_persist_seq.max(highest_persist_seq);
                    continue;
                }
                Err(BrokerClientError::Broker(
                    PmBrokerError::NotCoordinator
                    | PmBrokerError::Fenced
                    | PmBrokerError::GroupVersionConflict { .. },
                )) => {
                    return NotCoordinatorSnafu {
                        group_id: snap.group_id.clone(),
                    }
                    .fail();
                }
                Err(e) => return Err(e.into()),
                Ok(other) => {
                    return MetadataSnafu {
                        message: format!("unexpected BeginGroupUpload reply: {other:?}"),
                    }
                    .fail();
                }
            }

            let manifest = match payload_store
                .write_payload(upload_id, &payload_bytes, || async {
                    registry.check_local_registration_live().await
                })
                .await
            {
                Ok(m) => m,
                Err(err) => {
                    let _ = store
                        .client()
                        .mutate(
                            BrokerCaller::Registered(peer),
                            BrokerMutation::AbortGroupUpload {
                                token: origin_token.clone(),
                                upload_id,
                            },
                            None,
                        )
                        .await;
                    return Err(err);
                }
            };
            Some(manifest)
        };

        if cur.token.as_ref() != Some(&origin_token)
            || !is_token_installed(groups, &snap.group_id, &origin_token)
        {
            if let Some(ref m) = manifest {
                let _ = store
                    .client()
                    .mutate(
                        BrokerCaller::Registered(peer),
                        BrokerMutation::AbortGroupUpload {
                            token: origin_token.clone(),
                            upload_id: m.upload_id,
                        },
                        None,
                    )
                    .await;
            }
            return NotCoordinatorSnafu {
                group_id: snap.group_id.clone(),
            }
            .fail();
        }

        let header = GroupHeader {
            group_id: snap.group_id.clone(),
            state: to_pm_group_state(snap.state),
            generation_id: snap.generation_id,
            protocol_type: snap.protocol_type.clone(),
            protocol_name: snap.protocol_name.clone(),
            leader_id: snap.leader_id.clone(),
            manifest,
        };

        match store
            .client()
            .mutate(
                BrokerCaller::Registered(peer),
                BrokerMutation::PutGroupSnapshot {
                    token: origin_token.clone(),
                    base_version,
                    persist_seq,
                    state_version: snap.state_version,
                    header,
                    members: descriptors.clone(),
                },
                None,
            )
            .await
        {
            Ok((BrokerResult::PutGroupSnapshot(res), _)) => {
                if cur.token.as_ref() == Some(&origin_token) {
                    cur.group_version = res.group_version;
                    cur.state_version = snap.state_version;
                }
                return Ok(());
            }
            Err(BrokerClientError::Broker(PmBrokerError::PersistSeqConflict {
                highest_persist_seq,
            })) => {
                cur.next_persist_seq = cur.next_persist_seq.max(highest_persist_seq);
                continue;
            }
            Err(BrokerClientError::Broker(PmBrokerError::UploadSuperseded { .. })) => {
                continue;
            }
            Err(BrokerClientError::Broker(
                PmBrokerError::NotCoordinator
                | PmBrokerError::Fenced
                | PmBrokerError::GroupVersionConflict { .. },
            )) => {
                return NotCoordinatorSnafu {
                    group_id: snap.group_id.clone(),
                }
                .fail();
            }
            Err(e) => return Err(e.into()),
            Ok(other) => {
                return MetadataSnafu {
                    message: format!("unexpected PutGroupSnapshot reply: {other:?}"),
                }
                .fail();
            }
        }
    }

    MetadataSnafu {
        message: format!(
            "PutGroupSnapshot for group '{}' exhausted persist_seq retries",
            snap.group_id
        ),
    }
    .fail()
}

/// Hydrated member descriptor paired with verified PS-KV payload bytes.
pub(super) struct HydratedGroupMember {
    pub(super) desc: GroupMemberDescriptor,
    pub(super) subscription_meta: Option<Bytes>,
    pub(super) assignment: Option<Bytes>,
}

/// Complete, verified group snapshot drained across all PM descriptor pages and PS-KV payload chunks.
pub(super) struct HydratedGroupSnapshot {
    pub(super) header: GroupHeader,
    #[allow(dead_code)]
    pub(super) group_version: u64,
    #[allow(dead_code)]
    pub(super) offset_revision: u64,
    pub(super) members: Vec<HydratedGroupMember>,
}

/// Drain ALL paginated PM member descriptors pinned to one `(group_version, upload_id)` and fetch
/// + SHA-256 verify PS-KV chunks. On `NotFoundOrClosed`, re-queries PM to distinguish a benign
///   concurrent GC race (retry when unpinned) from current-version corruption (fail closed!).
pub(super) async fn read_group_with_payloads(
    store: &BrokerMetadataStore,
    payload_store: &GroupPayloadStore,
    group_id: &str,
    pinned_version: Option<u64>,
) -> Result<Option<HydratedGroupSnapshot>, BrokerError> {
    for _attempt in 0..4 {
        let mut cursor = None;
        let mut header: Option<GroupHeader> = None;
        let mut group_version = 0u64;
        let mut offset_revision = 0u64;
        let mut descriptors: Vec<GroupMemberDescriptor> = Vec::new();
        let mut stale = false;

        loop {
            let query = if let Some(v) = pinned_version {
                BrokerQuery::ReadGroup {
                    group_id: group_id.to_owned(),
                    version: Some(v),
                    cursor: cursor.clone(),
                }
            } else {
                BrokerQuery::DescribeGroup {
                    group_id: group_id.to_owned(),
                    cursor: cursor.clone(),
                }
            };
            match store.client().query(query, None).await {
                Ok(BrokerResult::ReadGroup(r)) => {
                    if header.is_none() {
                        header = r.header;
                        group_version = r.group_version;
                        offset_revision = r.offset_revision;
                    } else if r.group_version != group_version {
                        stale = true;
                        break;
                    }
                    descriptors.extend(r.members);
                    cursor = r.next;
                    if cursor.is_none() {
                        break;
                    }
                }
                Ok(BrokerResult::DescribedGroup(r)) => {
                    if header.is_none() {
                        header = r.header;
                        group_version = r.group_version;
                    } else if r.group_version != group_version {
                        stale = true;
                        break;
                    }
                    descriptors.extend(r.members);
                    cursor = r.next;
                    if cursor.is_none() {
                        break;
                    }
                }
                Err(BrokerClientError::Broker(PmBrokerError::StaleCursor)) => {
                    stale = true;
                    break;
                }
                Err(e) => return Err(e.into()),
                Ok(other) => {
                    return MetadataSnafu {
                        message: format!("unexpected group read reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }

        if stale {
            if pinned_version.is_some() {
                return NotCoordinatorSnafu {
                    group_id: group_id.to_owned(),
                }
                .fail();
            }
            continue;
        }

        let Some(hdr) = header else {
            return Ok(None);
        };

        let raw_payload = match &hdr.manifest {
            None => Vec::new(),
            Some(manifest) => match payload_store.read_verified(manifest).await {
                Ok(bytes) => bytes,
                Err(GroupPayloadReadError::NotFoundOrClosed) => {
                    // Re-query PM to distinguish benign GC race (PM advanced to a newer version/upload)
                    // from current-version data loss (fail closed!).
                    let latest = store
                        .client()
                        .query(
                            BrokerQuery::DescribeGroup {
                                group_id: group_id.to_owned(),
                                cursor: None,
                            },
                            None,
                        )
                        .await?;
                    let same_current = match latest {
                        BrokerResult::DescribedGroup(dg) => {
                            dg.group_version == group_version
                                && dg
                                    .header
                                    .and_then(|h| h.manifest)
                                    .is_some_and(|m| m.upload_id == manifest.upload_id)
                        }
                        _ => true,
                    };
                    if !same_current && pinned_version.is_none() {
                        continue;
                    }
                    return MetadataSnafu {
                        message: format!(
                            "group '{group_id}' payload upload {} missing/closed in PS-KV while still active in PM (ver={group_version})",
                            manifest.upload_id
                        ),
                    }
                    .fail();
                }
                Err(GroupPayloadReadError::Corrupt(reason)) => {
                    return MetadataSnafu {
                        message: format!(
                            "group '{group_id}' PS-KV payload integrity failure: {reason}"
                        ),
                    }
                    .fail();
                }
                Err(GroupPayloadReadError::Transient(reason)) => {
                    return MetadataSnafu {
                        message: format!("group '{group_id}' PS-KV payload read failed: {reason}"),
                    }
                    .fail();
                }
            },
        };

        let unpacked = unpack_member_payloads(&descriptors, &raw_payload)?;
        let members = descriptors
            .into_iter()
            .zip(unpacked)
            .map(
                |(desc, (subscription_meta, assignment))| HydratedGroupMember {
                    desc,
                    subscription_meta,
                    assignment,
                },
            )
            .collect();

        return Ok(Some(HydratedGroupSnapshot {
            header: hdr,
            group_version,
            offset_revision,
            members,
        }));
    }

    MetadataSnafu {
        message: format!("group '{group_id}' paginated read repeatedly hit StaleCursor/GC race"),
    }
    .fail()
}

/// Controller background worker draining PM `ListRetiredGroupUploads`, running `close_and_purge`
/// on PS-KV, and committing `AckGroupUploadRetired`.
pub(super) async fn run_retired_group_upload_cleanup(
    store: &BrokerMetadataStore,
    payload_store: &GroupPayloadStore,
    registry: &BrokerRegistry,
) {
    if !registry.is_controller() {
        return;
    }
    let Ok(peer) = store.local_peer() else {
        return;
    };
    let entries = match store
        .client()
        .query(
            BrokerQuery::ListRetiredGroupUploads {
                cursor: None,
                limit: 64,
            },
            None,
        )
        .await
    {
        Ok(BrokerResult::RetiredGroupUploads(page)) => page.entries,
        Ok(_) => return,
        Err(e) => {
            debug!("failed to list retired Kafka group uploads: {e}");
            return;
        }
    };
    for entry in entries {
        match payload_store.retire_upload(entry.upload_id).await {
            Ok(()) => {
                if let Err(e) = store
                    .client()
                    .mutate(
                        BrokerCaller::Registered(peer),
                        BrokerMutation::AckGroupUploadRetired {
                            upload_id: entry.upload_id,
                        },
                        None,
                    )
                    .await
                {
                    debug!(
                        "failed to ack retired group upload {} in PM: {e}",
                        entry.upload_id
                    );
                }
            }
            Err(e) => {
                debug!(
                    "failed to purge PS-KV group upload {} (will retry): {e}",
                    entry.upload_id
                );
            }
        }
    }
}
