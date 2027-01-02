//! RocksDB executor for Kafka consumer groups (with continuous ownership proof,
//! offloaded PS-KV member payload manifests, and retired-upload work records).

mod offsets;

use std::collections::HashSet;
use std::io;

use partition_api::broker::algo::{rendezvous_rank, rendezvous_winner};
use partition_api::broker::{
    AcquireGroupResult, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerNodeRecord, BrokerNodeState, BrokerPolicy, BrokerQuery, BrokerResult,
    CoordinatorToken, DescribedGroupResult, GROUP_UPLOAD_RETIRE_GRACE_MS, GroupHeader,
    GroupMemberDescriptor, GroupPayloadManifest, GroupStateKind, ListedGroupEntry,
    ListedGroupsPage, MAX_BROKER_PAGE_ROWS, Peer, PutGroupSnapshotResult, ReadGroupResult,
    RetiredGroupUpload, RetiredGroupUploadsPage,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BatchOps, db_get, snap_get};
use crate::broker::keys::{
    PREFIX_GROUP, PREFIX_GROUP_RETIRED_UPLOAD, PREFIX_KAFKA_JOIN, PREFIX_NODE, group_key,
    group_member_key, group_member_version_prefix, group_retired_upload_key,
};
use crate::broker::{BrokerCounters, is_peer_expired};

const CURSOR_SCOPE_LIST_GROUPS: u8 = 30;
pub(super) const CURSOR_SCOPE_FETCH_OFFSETS: u8 = 31;
const CURSOR_SCOPE_GROUP_MEMBERS: u8 = 32;
const CURSOR_SCOPE_RETIRED_UPLOADS: u8 = 33;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ConsumerGroupRecord {
    pub group_id: String,
    pub visible: bool,
    pub state: GroupStateKind,
    pub generation_id: i32,
    pub protocol_type: String,
    pub protocol_name: String,
    pub leader_id: String,
    pub coordinator_peer: Option<Peer>,
    pub coordinator_epoch: u64,
    pub checked_kafka_epoch: u64,
    pub last_state_version: u64,
    pub group_version: u64,
    pub offset_revision: u64,
    #[serde(default)]
    pub highest_persist_seq: u64,
    #[serde(default)]
    pub published_persist_seq: u64,
    #[serde(default)]
    pub pending_upload_id: Option<Uuid>,
    #[serde(default)]
    pub manifest: Option<GroupPayloadManifest>,
}

impl ConsumerGroupRecord {
    fn new_claim(group_id: String) -> Self {
        Self {
            group_id,
            visible: false,
            state: GroupStateKind::Empty,
            generation_id: 0,
            protocol_type: String::new(),
            protocol_name: String::new(),
            leader_id: String::new(),
            coordinator_peer: None,
            coordinator_epoch: 0,
            checked_kafka_epoch: 0,
            last_state_version: 0,
            group_version: 0,
            offset_revision: 0,
            highest_persist_seq: 0,
            published_persist_seq: 0,
            pending_upload_id: None,
            manifest: None,
        }
    }

    fn to_header(&self) -> GroupHeader {
        GroupHeader {
            group_id: self.group_id.clone(),
            state: self.state,
            generation_id: self.generation_id,
            protocol_type: self.protocol_type.clone(),
            protocol_name: self.protocol_name.clone(),
            leader_id: self.leader_id.clone(),
            manifest: self.manifest.clone(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct RetiredUploadRecord {
    upload_id: Uuid,
    group_id: String,
    retired_at_ms: u64,
    eligible_after_ms: u64,
}

fn retire_upload_ops(
    ops: &mut BatchOps,
    upload_id: Uuid,
    group_id: &str,
    retired_at_ms: u64,
    grace_ms: u64,
) -> io::Result<()> {
    let rec = RetiredUploadRecord {
        upload_id,
        group_id: group_id.to_owned(),
        retired_at_ms,
        eligible_after_ms: retired_at_ms.saturating_add(grace_ms),
    };
    ops.put(group_retired_upload_key(upload_id), &rec)
}

fn load_live_kafka_ids(db: &DB, policy: &BrokerPolicy, now_ms: u64) -> io::Result<Vec<i32>> {
    let mut ids = Vec::new();
    for item in db.iterator(IteratorMode::From(PREFIX_NODE, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(PREFIX_NODE) {
            break;
        }
        let node: BrokerNodeRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
        if node.state == BrokerNodeState::Alive
            && node.advertisement.kafka_port != 0
            && !is_peer_expired(node.last_renewal_ms, now_ms, policy)
        {
            ids.push(node.peer.broker_id);
        }
    }
    Ok(ids)
}

/// Verify exact live coordinator claim, current rendezvous winner, AND continuous ownership
/// across all intervening Kafka membership joins (`last_kafka_join_epoch > checked_kafka_epoch`).
pub(super) fn verify_continuous_ownership(
    db: &DB,
    policy: &BrokerPolicy,
    counters: &BrokerCounters,
    group: &mut ConsumerGroupRecord,
    caller_peer: Peer,
    token: &CoordinatorToken,
    now_ms: u64,
) -> io::Result<Result<(), BrokerError>> {
    if token.group_id != group.group_id || token.peer != caller_peer {
        return Ok(Err(BrokerError::NotCoordinator));
    }
    if group.coordinator_peer != Some(token.peer)
        || group.coordinator_epoch != token.coordinator_epoch
        || token.coordinator_epoch == 0
    {
        return Ok(Err(BrokerError::NotCoordinator));
    }
    let live_kafka = load_live_kafka_ids(db, policy, now_ms)?;
    if rendezvous_winner(group.group_id.as_bytes(), live_kafka) != Some(token.peer.broker_id) {
        return Ok(Err(BrokerError::NotCoordinator));
    }

    if group.checked_kafka_epoch < counters.kafka_epoch {
        let claimant_rank = rendezvous_rank(group.group_id.as_bytes(), token.peer.broker_id);
        let mut start = Vec::with_capacity(PREFIX_KAFKA_JOIN.len() + 8);
        start.extend_from_slice(PREFIX_KAFKA_JOIN);
        start.extend_from_slice(&(group.checked_kafka_epoch.saturating_add(1)).to_be_bytes());
        for item in db.iterator(IteratorMode::From(&start, Direction::Forward)) {
            let (k, _) = item.map_err(io::Error::other)?;
            let Some(rest) = k.strip_prefix(PREFIX_KAFKA_JOIN) else {
                break;
            };
            if rest.len() != 12 {
                continue;
            }
            let join_epoch = u64::from_be_bytes(rest[0..8].try_into().unwrap());
            if join_epoch > counters.kafka_epoch {
                break;
            }
            let entrant_id =
                partition_api::broker::algo::decode_i32_ordered(rest[8..12].try_into().unwrap());
            if entrant_id != token.peer.broker_id
                && rendezvous_rank(group.group_id.as_bytes(), entrant_id) > claimant_rank
            {
                return Ok(Err(BrokerError::NotCoordinator));
            }
        }
        group.checked_kafka_epoch = counters.kafka_epoch;
    }
    Ok(Ok(()))
}

pub(super) fn load_members_db(
    db: &DB,
    group_id: &str,
    version: u64,
) -> io::Result<Vec<GroupMemberDescriptor>> {
    if version == 0 {
        return Ok(Vec::new());
    }
    let prefix = group_member_version_prefix(group_id, version);
    let mut members = Vec::new();
    for item in db.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        let m: GroupMemberDescriptor = serde_json::from_slice(&v).map_err(io::Error::other)?;
        members.push(m);
    }
    Ok(members)
}

type MembersPage = (Vec<GroupMemberDescriptor>, Option<BrokerCursor>);

fn load_members_page_snap(
    snap: &SnapshotWithThreadMode<'_, DB>,
    group_id: &str,
    version: u64,
    cursor: &Option<BrokerCursor>,
) -> io::Result<Result<MembersPage, BrokerError>> {
    if let Some(c) = cursor
        && (c.scope != CURSOR_SCOPE_GROUP_MEMBERS || c.read_version != version)
    {
        return Ok(Err(BrokerError::StaleCursor));
    }
    if version == 0 {
        return Ok(Ok((Vec::new(), None)));
    }
    let prefix = group_member_version_prefix(group_id, version);
    let start = match cursor {
        Some(c) => {
            let mut next = c.exclusive_last_key.to_vec();
            next.push(0);
            next
        }
        None => prefix.clone(),
    };
    let mut members = Vec::new();
    let mut last_key = Vec::new();
    let mut has_more = false;
    for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        if members.len() >= MAX_BROKER_PAGE_ROWS {
            has_more = true;
            break;
        }
        let m: GroupMemberDescriptor = serde_json::from_slice(&v).map_err(io::Error::other)?;
        last_key = k.to_vec();
        members.push(m);
    }
    let next = has_more.then(|| BrokerCursor {
        scope: CURSOR_SCOPE_GROUP_MEMBERS,
        read_version: version,
        exclusive_last_key: last_key.into(),
    });
    Ok(Ok((members, next)))
}

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
    eval_now: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadGroup {
            group_id,
            version,
            cursor,
        } => {
            let Some(g) = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))? else {
                if cursor.is_some() {
                    return Ok(Err(BrokerError::StaleCursor));
                }
                return Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                    header: None,
                    group_version: 0,
                    offset_revision: 0,
                    members: Vec::new(),
                    next: None,
                })));
            };
            if let Some(req_v) = version
                && *req_v != g.group_version
            {
                return Ok(Err(BrokerError::GroupVersionConflict {
                    current_group_version: g.group_version,
                }));
            }
            if !g.visible {
                if cursor.is_some() {
                    return Ok(Err(BrokerError::StaleCursor));
                }
                return Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                    header: None,
                    group_version: g.group_version,
                    offset_revision: g.offset_revision,
                    members: Vec::new(),
                    next: None,
                })));
            }
            let (members, next) =
                match load_members_page_snap(snap, group_id, g.group_version, cursor)? {
                    Ok(pair) => pair,
                    Err(e) => return Ok(Err(e)),
                };
            Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                header: Some(g.to_header()),
                group_version: g.group_version,
                offset_revision: g.offset_revision,
                members,
                next,
            })))
        }
        BrokerQuery::ListGroups { cursor } => {
            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_LIST_GROUPS
                        || c.read_version != counters.groups_revision
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let mut next = c.exclusive_last_key.to_vec();
                    next.push(0);
                    next
                }
                None => PREFIX_GROUP.to_vec(),
            };
            let mut groups = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_GROUP) {
                    break;
                }
                let g: ConsumerGroupRecord =
                    serde_json::from_slice(&v).map_err(io::Error::other)?;
                if !g.visible || g.state == GroupStateKind::Dead {
                    continue;
                }
                if groups.len() >= MAX_BROKER_PAGE_ROWS {
                    has_more = true;
                    break;
                }
                last_key = k.to_vec();
                groups.push(ListedGroupEntry {
                    group_id: g.group_id,
                    state: g.state,
                    protocol_type: g.protocol_type,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_LIST_GROUPS,
                read_version: counters.groups_revision,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::ListedGroups(ListedGroupsPage {
                groups_revision: counters.groups_revision,
                groups,
                next,
            })))
        }
        BrokerQuery::DescribeGroup { group_id, cursor } => {
            let Some(g) = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))? else {
                if cursor.is_some() {
                    return Ok(Err(BrokerError::StaleCursor));
                }
                return Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                    header: None,
                    group_version: 0,
                    members: Vec::new(),
                    next: None,
                })));
            };
            if !g.visible {
                if cursor.is_some() {
                    return Ok(Err(BrokerError::StaleCursor));
                }
                return Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                    header: None,
                    group_version: g.group_version,
                    members: Vec::new(),
                    next: None,
                })));
            }
            let (members, next) =
                match load_members_page_snap(snap, group_id, g.group_version, cursor)? {
                    Ok(pair) => pair,
                    Err(e) => return Ok(Err(e)),
                };
            Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                header: Some(g.to_header()),
                group_version: g.group_version,
                members,
                next,
            })))
        }
        BrokerQuery::ListRetiredGroupUploads { cursor, limit } => {
            let max_rows = if *limit == 0 {
                MAX_BROKER_PAGE_ROWS
            } else {
                (*limit as usize).min(MAX_BROKER_PAGE_ROWS)
            };
            let start = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_RETIRED_UPLOADS {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let mut next = c.exclusive_last_key.to_vec();
                    next.push(0);
                    next
                }
                None => PREFIX_GROUP_RETIRED_UPLOAD.to_vec(),
            };
            let mut entries = Vec::new();
            let mut last_key = Vec::new();
            let mut has_more = false;
            for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                let (k, v) = item.map_err(io::Error::other)?;
                if !k.starts_with(PREFIX_GROUP_RETIRED_UPLOAD) {
                    break;
                }
                let rec: RetiredUploadRecord =
                    serde_json::from_slice(&v).map_err(io::Error::other)?;
                if rec.eligible_after_ms > eval_now {
                    continue;
                }
                if entries.len() >= max_rows {
                    has_more = true;
                    break;
                }
                last_key = k.to_vec();
                entries.push(RetiredGroupUpload {
                    upload_id: rec.upload_id,
                    group_id: rec.group_id,
                    retired_at_ms: rec.retired_at_ms,
                    eligible_after_ms: rec.eligible_after_ms,
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_RETIRED_UPLOADS,
                read_version: 0,
                exclusive_last_key: last_key.into(),
            });
            Ok(Ok(BrokerResult::RetiredGroupUploads(
                RetiredGroupUploadsPage { entries, next },
            )))
        }
        BrokerQuery::FetchOffsets {
            group_id,
            requested,
            cursor,
        } => offsets::execute_fetch_offsets(snap, counters, group_id, requested, cursor),
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported group query".into(),
        })),
    }
}

pub(super) fn apply_mutation(
    db: &DB,
    ops: &mut BatchOps,
    policy: &BrokerPolicy,
    counters: &mut BrokerCounters,
    req: &BrokerMutateRequest,
    now_ms: u64,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let BrokerCaller::Registered(caller_peer) = req.caller else {
        return Ok(Err(BrokerError::Fenced));
    };

    match &req.op {
        BrokerMutation::AcquireGroup {
            group_id,
            kafka_epoch,
            expected_claim_epoch,
        } => {
            if *kafka_epoch != counters.kafka_epoch {
                return Ok(Err(BrokerError::Conflict {
                    current_version: counters.kafka_epoch,
                }));
            }
            let live_kafka = load_live_kafka_ids(db, policy, now_ms)?;
            if rendezvous_winner(group_id.as_bytes(), live_kafka) != Some(caller_peer.broker_id) {
                return Ok(Err(BrokerError::NotCoordinator));
            }
            let mut group = db_get::<ConsumerGroupRecord>(db, &group_key(group_id))?
                .unwrap_or_else(|| ConsumerGroupRecord::new_claim(group_id.clone()));
            if let Some(exp) = expected_claim_epoch
                && group.coordinator_epoch != *exp
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.coordinator_epoch,
                }));
            }
            let Some(next_epoch) = group.coordinator_epoch.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "coordinator_epoch exhausted".into(),
                }));
            };
            if let Some(pending_uid) = group.pending_upload_id.take() {
                retire_upload_ops(ops, pending_uid, group_id, now_ms, 0)?;
            }
            group.coordinator_peer = Some(caller_peer);
            group.coordinator_epoch = next_epoch;
            group.checked_kafka_epoch = counters.kafka_epoch;
            group.last_state_version = 0;
            group.highest_persist_seq = 0;
            ops.put(group_key(group_id), &group)?;
            Ok(Ok(BrokerResult::AcquireGroup(AcquireGroupResult {
                token: CoordinatorToken {
                    group_id: group_id.clone(),
                    peer: caller_peer,
                    coordinator_epoch: next_epoch,
                },
                group_version: group.group_version,
                offset_revision: group.offset_revision,
                highest_persist_seq: 0,
                exists: group.visible,
            })))
        }
        BrokerMutation::BeginGroupUpload {
            token,
            base_version,
            persist_seq,
            upload_id,
        } => {
            let Some(mut group) = db_get::<ConsumerGroupRecord>(db, &group_key(&token.group_id))?
            else {
                return Ok(Err(BrokerError::NotCoordinator));
            };
            if let Err(err) = verify_continuous_ownership(
                db,
                policy,
                counters,
                &mut group,
                caller_peer,
                token,
                now_ms,
            )? {
                return Ok(Err(err));
            }
            if group.group_version != *base_version {
                return Ok(Err(BrokerError::GroupVersionConflict {
                    current_group_version: group.group_version,
                }));
            }
            if *persist_seq <= group.highest_persist_seq {
                return Ok(Err(BrokerError::PersistSeqConflict {
                    highest_persist_seq: group.highest_persist_seq,
                }));
            }
            if let Some(prev_uid) = group.pending_upload_id.take() {
                retire_upload_ops(ops, prev_uid, &group.group_id, now_ms, 0)?;
            }
            group.highest_persist_seq = *persist_seq;
            group.pending_upload_id = Some(*upload_id);
            ops.put(group_key(&group.group_id), &group)?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::AbortGroupUpload { token, upload_id } => {
            let Some(mut group) = db_get::<ConsumerGroupRecord>(db, &group_key(&token.group_id))?
            else {
                return Ok(Err(BrokerError::NotCoordinator));
            };
            if let Err(err) = verify_continuous_ownership(
                db,
                policy,
                counters,
                &mut group,
                caller_peer,
                token,
                now_ms,
            )? {
                return Ok(Err(err));
            }
            if group.pending_upload_id == Some(*upload_id) {
                group.pending_upload_id = None;
                retire_upload_ops(ops, *upload_id, &group.group_id, now_ms, 0)?;
                ops.put(group_key(&group.group_id), &group)?;
            }
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            base_version,
            persist_seq,
            state_version,
            header,
            members,
        } => {
            let Some(mut group) = db_get::<ConsumerGroupRecord>(db, &group_key(&token.group_id))?
            else {
                return Ok(Err(BrokerError::NotCoordinator));
            };
            if let Err(err) = verify_continuous_ownership(
                db,
                policy,
                counters,
                &mut group,
                caller_peer,
                token,
                now_ms,
            )? {
                return Ok(Err(err));
            }
            if group.group_version != *base_version {
                return Ok(Err(BrokerError::GroupVersionConflict {
                    current_group_version: group.group_version,
                }));
            }
            match &header.manifest {
                Some(manifest) => {
                    if group.pending_upload_id != Some(manifest.upload_id) {
                        return Ok(Err(BrokerError::UploadSuperseded {
                            upload_id: manifest.upload_id,
                        }));
                    }
                    if *persist_seq != group.highest_persist_seq {
                        return Ok(Err(BrokerError::PersistSeqConflict {
                            highest_persist_seq: group.highest_persist_seq,
                        }));
                    }
                }
                None => {
                    if *persist_seq <= group.highest_persist_seq {
                        return Ok(Err(BrokerError::PersistSeqConflict {
                            highest_persist_seq: group.highest_persist_seq,
                        }));
                    }
                }
            }
            if *state_version <= group.last_state_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.last_state_version,
                }));
            }

            let mut seen_members = HashSet::with_capacity(members.len());
            let mut seen_instances = HashSet::new();
            for m in members {
                if !seen_members.insert(m.member_id.as_str()) {
                    return Ok(Err(BrokerError::Invalid {
                        message: "duplicate member_id in PutGroupSnapshot".into(),
                    }));
                }
                if let Some(inst) = &m.group_instance_id
                    && !seen_instances.insert(inst.as_str())
                {
                    return Ok(Err(BrokerError::Invalid {
                        message: "duplicate group_instance_id in PutGroupSnapshot".into(),
                    }));
                }
            }

            let Some(new_version) = group.group_version.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "group_version exhausted".into(),
                }));
            };

            if header.manifest.is_none()
                && let Some(prev_pending) = group.pending_upload_id.take()
            {
                retire_upload_ops(ops, prev_pending, &group.group_id, now_ms, 0)?;
            } else {
                group.pending_upload_id = None;
            }
            if let Some(old_manifest) = group.manifest.take() {
                retire_upload_ops(
                    ops,
                    old_manifest.upload_id,
                    &group.group_id,
                    now_ms,
                    GROUP_UPLOAD_RETIRE_GRACE_MS,
                )?;
            }

            if group.group_version > 0 {
                let old_prefix = group_member_version_prefix(&group.group_id, group.group_version);
                for item in db.iterator(IteratorMode::From(&old_prefix, Direction::Forward)) {
                    let (k, _) = item.map_err(io::Error::other)?;
                    if !k.starts_with(&old_prefix) {
                        break;
                    }
                    ops.delete(k.to_vec());
                }
            }
            for m in members {
                ops.put(
                    group_member_key(&group.group_id, new_version, &m.member_id),
                    m,
                )?;
            }

            group.visible = true;
            group.state = header.state;
            group.generation_id = header.generation_id;
            group.protocol_type = header.protocol_type.clone();
            group.protocol_name = header.protocol_name.clone();
            group.leader_id = header.leader_id.clone();
            group.manifest = header.manifest.clone();
            group.highest_persist_seq = (*persist_seq).max(group.highest_persist_seq);
            group.published_persist_seq = *persist_seq;
            group.last_state_version = *state_version;
            group.group_version = new_version;
            counters.groups_revision = counters.groups_revision.saturating_add(1);
            ops.put(group_key(&group.group_id), &group)?;

            Ok(Ok(BrokerResult::PutGroupSnapshot(PutGroupSnapshotResult {
                group_version: new_version,
            })))
        }
        BrokerMutation::AckGroupUploadRetired { upload_id } => {
            ops.delete(group_retired_upload_key(*upload_id));
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::CommitOffsets {
            token,
            group_version,
            expected_offset_revision,
            generation_id,
            member_id,
            group_instance_id,
            entries,
        } => offsets::apply_commit_offsets(
            db,
            ops,
            policy,
            counters,
            caller_peer,
            token,
            *group_version,
            *expected_offset_revision,
            *generation_id,
            member_id,
            group_instance_id.as_deref(),
            entries,
            now_ms,
        ),
        BrokerMutation::ReserveProducerBlock => offsets::apply_reserve_producer_block(counters),
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported group mutation".into(),
        })),
    }
}
