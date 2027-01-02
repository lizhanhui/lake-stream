//! RocksDB executor for Kafka consumer groups (with continuous ownership proof),
//! committed offsets (with `expected_offset_revision` CAS), and producer ID blocks.

use std::collections::HashSet;
use std::io;

use partition_api::broker::algo::{rendezvous_rank, rendezvous_winner};
use partition_api::broker::{
    AcquireGroupResult, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerNodeRecord, BrokerNodeState, BrokerPolicy, BrokerQuery, BrokerResult,
    CommitOffsetsResult, CoordinatorToken, DescribedGroupResult, FetchOffsetsPage,
    FetchedOffsetRecord, GroupHeader, GroupMemberRecord, GroupStateKind, ListedGroupEntry,
    ListedGroupsPage, MAX_BROKER_PAGE_ROWS, OffsetItemStatus, PRODUCER_ID_BLOCK_SIZE, Peer,
    ProducerBlockResult, PutGroupSnapshotResult, ReadGroupResult, TopicState,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::topics::TopicStateRecord;
use super::{BatchOps, db_get, snap_get};
use crate::broker::keys::{
    PREFIX_GROUP, PREFIX_KAFKA_JOIN, PREFIX_NODE, group_key, group_member_key,
    group_member_version_prefix, offset_group_prefix, offset_key, offset_topic_key, topic_key,
    topic_name_key, topic_part_key,
};
use crate::broker::{BrokerCounters, is_peer_expired};

const CURSOR_SCOPE_LIST_GROUPS: u8 = 30;
const CURSOR_SCOPE_FETCH_OFFSETS: u8 = 31;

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
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CommittedOffsetRecord {
    pub topic_id: Uuid,
    pub partition_idx: i32,
    pub committed_offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
    pub committed_at_ms: u64,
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
fn verify_continuous_ownership(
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
                // Displaced during (checked_kafka_epoch, kafka_epoch] even if entrant later departed!
                return Ok(Err(BrokerError::NotCoordinator));
            }
        }
        group.checked_kafka_epoch = counters.kafka_epoch;
    }
    Ok(Ok(()))
}

fn load_members_db(db: &DB, group_id: &str, version: u64) -> io::Result<Vec<GroupMemberRecord>> {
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
        let m: GroupMemberRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
        members.push(m);
    }
    Ok(members)
}

fn load_members_snap(
    snap: &SnapshotWithThreadMode<'_, DB>,
    group_id: &str,
    version: u64,
) -> io::Result<Vec<GroupMemberRecord>> {
    if version == 0 {
        return Ok(Vec::new());
    }
    let prefix = group_member_version_prefix(group_id, version);
    let mut members = Vec::new();
    for item in snap.iterator(IteratorMode::From(&prefix, Direction::Forward)) {
        let (k, v) = item.map_err(io::Error::other)?;
        if !k.starts_with(&prefix) {
            break;
        }
        let m: GroupMemberRecord = serde_json::from_slice(&v).map_err(io::Error::other)?;
        members.push(m);
    }
    Ok(members)
}

pub(super) fn execute_query(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadGroup {
            group_id,
            version,
            cursor: _,
        } => {
            let Some(g) = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))? else {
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
                return Ok(Err(BrokerError::Conflict {
                    current_version: g.group_version,
                }));
            }
            if !g.visible {
                return Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                    header: None,
                    group_version: g.group_version,
                    offset_revision: g.offset_revision,
                    members: Vec::new(),
                    next: None,
                })));
            }
            let members = load_members_snap(snap, group_id, g.group_version)?;
            Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                header: Some(g.to_header()),
                group_version: g.group_version,
                offset_revision: g.offset_revision,
                members,
                next: None,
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
        BrokerQuery::DescribeGroup {
            group_id,
            cursor: _,
        } => {
            let Some(g) = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))? else {
                return Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                    header: None,
                    group_version: 0,
                    members: Vec::new(),
                    next: None,
                })));
            };
            if !g.visible {
                return Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                    header: None,
                    group_version: g.group_version,
                    members: Vec::new(),
                    next: None,
                })));
            }
            let members = load_members_snap(snap, group_id, g.group_version)?;
            Ok(Ok(BrokerResult::DescribedGroup(DescribedGroupResult {
                header: Some(g.to_header()),
                group_version: g.group_version,
                members,
                next: None,
            })))
        }
        BrokerQuery::FetchOffsets {
            group_id,
            requested,
            cursor,
        } => {
            let offset_revision = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))?
                .map_or(0, |g| g.offset_revision);
            let combined_rev = offset_revision ^ counters.topic_visibility_revision.rotate_left(17);

            match requested {
                Some(topics) => {
                    let mut entries = Vec::new();
                    for req_t in topics {
                        let active_topic =
                            match snap_get::<Uuid>(snap, &topic_name_key(&req_t.topic_name))? {
                                Some(tid) => {
                                    match snap_get::<TopicStateRecord>(snap, &topic_key(tid))? {
                                        Some(rec) if rec.state == TopicState::Active => Some(rec),
                                        _ => None,
                                    }
                                }
                                None => None,
                            };
                        for &partition in &req_t.partitions {
                            if let Some(ref topic) = active_topic
                                && let Some(off) = snap_get::<CommittedOffsetRecord>(
                                    snap,
                                    &offset_key(group_id, topic.topic_id, partition),
                                )?
                            {
                                entries.push(FetchedOffsetRecord {
                                    topic_name: req_t.topic_name.clone(),
                                    topic_id: Some(topic.topic_id),
                                    partition,
                                    offset: off.committed_offset,
                                    leader_epoch: off.leader_epoch,
                                    metadata: (!off.metadata.is_empty()).then_some(off.metadata),
                                });
                            } else {
                                entries.push(FetchedOffsetRecord {
                                    topic_name: req_t.topic_name.clone(),
                                    topic_id: active_topic.as_ref().map(|t| t.topic_id),
                                    partition,
                                    offset: -1,
                                    leader_epoch: -1,
                                    metadata: None,
                                });
                            }
                        }
                    }
                    Ok(Ok(BrokerResult::FetchOffsets(FetchOffsetsPage {
                        offset_revision,
                        topic_visibility_revision: counters.topic_visibility_revision,
                        entries,
                        next: None,
                    })))
                }
                None => {
                    let prefix = offset_group_prefix(group_id);
                    let start = match cursor {
                        Some(c) => {
                            if c.scope != CURSOR_SCOPE_FETCH_OFFSETS
                                || c.read_version != combined_rev
                            {
                                return Ok(Err(BrokerError::StaleCursor));
                            }
                            let mut next = c.exclusive_last_key.to_vec();
                            next.push(0);
                            next
                        }
                        None => prefix.clone(),
                    };
                    let mut entries = Vec::new();
                    let mut last_key = Vec::new();
                    let mut has_more = false;
                    for item in snap.iterator(IteratorMode::From(&start, Direction::Forward)) {
                        let (k, v) = item.map_err(io::Error::other)?;
                        if !k.starts_with(&prefix) {
                            break;
                        }
                        let off: CommittedOffsetRecord =
                            serde_json::from_slice(&v).map_err(io::Error::other)?;
                        let Some(topic) =
                            snap_get::<TopicStateRecord>(snap, &topic_key(off.topic_id))?
                        else {
                            continue;
                        };
                        if topic.state != TopicState::Active {
                            continue;
                        }
                        if entries.len() >= MAX_BROKER_PAGE_ROWS {
                            has_more = true;
                            break;
                        }
                        last_key = k.to_vec();
                        entries.push(FetchedOffsetRecord {
                            topic_name: topic.spec.name,
                            topic_id: Some(off.topic_id),
                            partition: off.partition_idx,
                            offset: off.committed_offset,
                            leader_epoch: off.leader_epoch,
                            metadata: (!off.metadata.is_empty()).then_some(off.metadata),
                        });
                    }
                    let next = has_more.then(|| BrokerCursor {
                        scope: CURSOR_SCOPE_FETCH_OFFSETS,
                        read_version: combined_rev,
                        exclusive_last_key: last_key.into(),
                    });
                    Ok(Ok(BrokerResult::FetchOffsets(FetchOffsetsPage {
                        offset_revision,
                        topic_visibility_revision: counters.topic_visibility_revision,
                        entries,
                        next,
                    })))
                }
            }
        }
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
            group.coordinator_peer = Some(caller_peer);
            group.coordinator_epoch = next_epoch;
            group.checked_kafka_epoch = counters.kafka_epoch;
            group.last_state_version = 0;
            ops.put(group_key(group_id), &group)?;
            Ok(Ok(BrokerResult::AcquireGroup(AcquireGroupResult {
                token: CoordinatorToken {
                    group_id: group_id.clone(),
                    peer: caller_peer,
                    coordinator_epoch: next_epoch,
                },
                group_version: group.group_version,
                offset_revision: group.offset_revision,
                exists: group.visible,
            })))
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            base_version,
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
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.group_version,
                }));
            }
            if *state_version <= group.last_state_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.last_state_version,
                }));
            }
            // Enforce unique member_id and unique non-null group_instance_id within version.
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
            // Delete previous version's member rows and write the complete new version atomically.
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
            group.last_state_version = *state_version;
            group.group_version = new_version;
            counters.groups_revision = counters.groups_revision.saturating_add(1);
            ops.put(group_key(&group.group_id), &group)?;

            Ok(Ok(BrokerResult::PutGroupSnapshot(PutGroupSnapshotResult {
                group_version: new_version,
            })))
        }
        BrokerMutation::CommitOffsets {
            token,
            group_version,
            expected_offset_revision,
            generation_id,
            member_id,
            group_instance_id,
            entries,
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
            if group.group_version != *group_version {
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.group_version,
                }));
            }
            if group.offset_revision != *expected_offset_revision {
                return Ok(Err(BrokerError::Conflict {
                    current_version: group.offset_revision,
                }));
            }

            // Validate Kafka membership, static instance fencing, generation, and Stable state.
            let members = load_members_db(db, &group.group_id, group.group_version)?;
            if *generation_id >= 0 {
                if let Some(inst) = group_instance_id
                    && let Some(owner) = members
                        .iter()
                        .find(|m| m.group_instance_id.as_deref() == Some(inst.as_str()))
                    && owner.member_id != *member_id
                {
                    return Ok(Err(BrokerError::FencedInstanceId));
                }
                if member_id.is_empty() || !members.iter().any(|m| m.member_id == *member_id) {
                    return Ok(Err(BrokerError::UnknownMemberId));
                }
                if *generation_id != group.generation_id {
                    return Ok(Err(BrokerError::IllegalGeneration));
                }
                if group.state != GroupStateKind::Stable {
                    return Ok(Err(BrokerError::RebalanceInProgress));
                }
            } else if !members.is_empty() {
                return Ok(Err(BrokerError::IllegalGeneration));
            }

            let mut item_statuses = Vec::with_capacity(entries.len());
            let mut any_ok = false;
            for item in entries {
                let valid_partition =
                    match db_get::<TopicStateRecord>(db, &topic_key(item.topic_id))? {
                        Some(t) if t.state == TopicState::Active => {
                            db_get::<u32>(db, &topic_part_key(item.topic_id, item.partition))?
                                .is_some()
                        }
                        _ => false,
                    };
                if !valid_partition {
                    item_statuses.push(OffsetItemStatus::UnknownTopicOrPartition);
                    continue;
                }
                let rec = CommittedOffsetRecord {
                    topic_id: item.topic_id,
                    partition_idx: item.partition,
                    committed_offset: item.offset,
                    leader_epoch: item.leader_epoch,
                    metadata: item.metadata.clone(),
                    committed_at_ms: now_ms,
                };
                ops.put(
                    offset_key(&group.group_id, item.topic_id, item.partition),
                    &rec,
                )?;
                ops.put_raw(
                    offset_topic_key(item.topic_id, &group.group_id, item.partition),
                    Vec::new(),
                );
                item_statuses.push(OffsetItemStatus::Ok);
                any_ok = true;
            }

            if any_ok {
                let Some(next_off_rev) = group.offset_revision.checked_add(1) else {
                    return Ok(Err(BrokerError::Capacity {
                        message: "offset_revision exhausted".into(),
                    }));
                };
                group.offset_revision = next_off_rev;
                if *generation_id < 0 && !group.visible && group.group_version == 0 {
                    group.visible = true;
                    group.state = GroupStateKind::Empty;
                    group.group_version = 1;
                    counters.groups_revision = counters.groups_revision.saturating_add(1);
                }
                ops.put(group_key(&group.group_id), &group)?;
            } else if group.checked_kafka_epoch == counters.kafka_epoch {
                // Persist checked_kafka_epoch advancement if needed only when mutating;
                // an all-error batch changes nothing per Section 6!
            }

            Ok(Ok(BrokerResult::CommitOffsets(CommitOffsetsResult {
                group_version: group.group_version,
                offset_revision: group.offset_revision,
                item_statuses,
            })))
        }
        BrokerMutation::ReserveProducerBlock => {
            let start = counters.next_producer_id;
            let Some(end) = start.checked_add(PRODUCER_ID_BLOCK_SIZE) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "producer_id signed 64-bit space exhausted".into(),
                }));
            };
            if start <= 0 {
                return Ok(Err(BrokerError::Capacity {
                    message: "invalid producer_id seed".into(),
                }));
            }
            counters.next_producer_id = end;
            Ok(Ok(BrokerResult::ProducerBlock(ProducerBlockResult {
                start_inclusive: start,
                end_exclusive: end,
            })))
        }
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported group mutation".into(),
        })),
    }
}
