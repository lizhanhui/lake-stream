//! MySQL executor for Kafka consumer groups (with continuous ownership proof),
//! committed offsets (with `expected_offset_revision` CAS), and producer ID blocks.

use std::collections::HashSet;

use bytes::Bytes;
use partition_api::broker::algo::{rendezvous_rank, rendezvous_winner};
use partition_api::broker::{
    AcquireGroupResult, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerNodeState, BrokerPolicy, BrokerQuery, BrokerResult, CommitOffsetsResult,
    CoordinatorToken, DescribedGroupResult, FetchOffsetsPage, FetchedOffsetRecord, GroupHeader,
    GroupMemberRecord, GroupStateKind, ListedGroupEntry, ListedGroupsPage, MAX_BROKER_PAGE_ROWS,
    OffsetItemStatus, PRODUCER_ID_BLOCK_SIZE, Peer, ProducerBlockResult, PutGroupSnapshotResult,
    ReadGroupResult, TopicState,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

use crate::Result;
use crate::broker::BrokerCounters;

const CURSOR_SCOPE_LIST_GROUPS: u8 = 30;
const CURSOR_SCOPE_FETCH_OFFSETS: u8 = 31;

struct GroupRow {
    group_id: String,
    visible: bool,
    state: GroupStateKind,
    generation_id: i32,
    protocol_type: String,
    protocol_name: String,
    leader_id: String,
    coordinator_peer: Option<Peer>,
    coordinator_epoch: u64,
    checked_kafka_epoch: u64,
    last_state_version: u64,
    group_version: u64,
    offset_revision: u64,
}

impl GroupRow {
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

fn parse_group_row(r: &sqlx::mysql::MySqlRow) -> GroupRow {
    let gid_b: Vec<u8> = r.get("group_id");
    let pt_b: Vec<u8> = r.get("protocol_type");
    let pn_b: Vec<u8> = r.get("protocol_name");
    let lid_b: Vec<u8> = r.get("leader_id");
    let c_bid: i32 = r.get("coordinator_broker_id");
    let c_inc: u64 = r.get("coordinator_incarnation_id");
    GroupRow {
        group_id: String::from_utf8(gid_b).unwrap_or_default(),
        visible: r.get::<i8, _>("visible") != 0,
        state: GroupStateKind::from_u8(r.get("state")).unwrap_or(GroupStateKind::Empty),
        generation_id: r.get("generation_id"),
        protocol_type: String::from_utf8(pt_b).unwrap_or_default(),
        protocol_name: String::from_utf8(pn_b).unwrap_or_default(),
        leader_id: String::from_utf8(lid_b).unwrap_or_default(),
        coordinator_peer: (c_bid > 0 && c_inc > 0).then_some(Peer {
            broker_id: c_bid,
            incarnation_id: c_inc,
        }),
        coordinator_epoch: r.get("coordinator_epoch"),
        checked_kafka_epoch: r.get("checked_kafka_epoch"),
        last_state_version: r.get("last_state_version"),
        group_version: r.get("group_version"),
        offset_revision: r.get("offset_revision"),
    }
}

async fn load_group_tx(
    tx: &mut Transaction<'_, MySql>,
    group_id: &str,
    for_update: bool,
) -> Result<Option<GroupRow>> {
    let sql = if for_update {
        "SELECT group_id, visible, state, generation_id, protocol_type, protocol_name, leader_id,
                coordinator_broker_id, coordinator_incarnation_id, coordinator_epoch,
                checked_kafka_epoch, last_state_version, group_version, offset_revision
         FROM pm_broker_consumer_group WHERE group_id = ? FOR UPDATE"
    } else {
        "SELECT group_id, visible, state, generation_id, protocol_type, protocol_name, leader_id,
                coordinator_broker_id, coordinator_incarnation_id, coordinator_epoch,
                checked_kafka_epoch, last_state_version, group_version, offset_revision
         FROM pm_broker_consumer_group WHERE group_id = ?"
    };
    let row = sqlx::query(sql)
        .bind(group_id.as_bytes())
        .fetch_optional(&mut **tx)
        .await?;
    Ok(row.as_ref().map(parse_group_row))
}

async fn load_members_tx(
    tx: &mut Transaction<'_, MySql>,
    group_id: &str,
    group_version: u64,
) -> Result<Vec<GroupMemberRecord>> {
    if group_version == 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT member_id, group_instance_id, client_id, client_host,
                session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment
         FROM pm_broker_group_member
         WHERE group_id = ? AND group_version = ?
         ORDER BY member_id ASC",
    )
    .bind(group_id.as_bytes())
    .bind(group_version)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            let mid: Vec<u8> = r.get("member_id");
            let inst: Option<Vec<u8>> = r.get("group_instance_id");
            let cid: Vec<u8> = r.get("client_id");
            let chost: Vec<u8> = r.get("client_host");
            let sub: Option<Vec<u8>> = r.get("subscription_meta");
            let assign: Option<Vec<u8>> = r.get("assignment");
            GroupMemberRecord {
                member_id: String::from_utf8(mid).unwrap_or_default(),
                group_instance_id: inst.and_then(|b| String::from_utf8(b).ok()),
                client_id: String::from_utf8(cid).unwrap_or_default(),
                client_host: String::from_utf8(chost).unwrap_or_default(),
                session_timeout_ms: r.get("session_timeout_ms"),
                rebalance_timeout_ms: r.get("rebalance_timeout_ms"),
                subscription_meta: sub.map(Bytes::from),
                assignment: assign.map(Bytes::from),
            }
        })
        .collect())
}

async fn load_live_kafka_ids_tx(
    tx: &mut Transaction<'_, MySql>,
    policy: &BrokerPolicy,
    now_ms: u64,
) -> Result<Vec<i32>> {
    let cutoff = now_ms.saturating_sub(
        policy
            .broker_ttl_ms
            .saturating_add(policy.max_clock_error_ms.saturating_mul(2)),
    );
    let ids: Vec<i32> = sqlx::query_scalar(
        "SELECT broker_id FROM pm_broker_node
         WHERE state = ? AND kafka_port != 0 AND last_renewal_ms >= ?
         ORDER BY broker_id ASC FOR SHARE",
    )
    .bind(BrokerNodeState::Alive as u8)
    .bind(cutoff)
    .fetch_all(&mut **tx)
    .await?;
    Ok(ids)
}

/// Verify exact live coordinator claim, current rendezvous winner, AND continuous ownership
/// across all intervening Kafka membership joins (`last_kafka_join_epoch > checked_kafka_epoch`).
async fn verify_continuous_ownership_tx(
    tx: &mut Transaction<'_, MySql>,
    policy: &BrokerPolicy,
    counters: &BrokerCounters,
    group: &mut GroupRow,
    caller_peer: Peer,
    token: &CoordinatorToken,
    now_ms: u64,
) -> Result<std::result::Result<(), BrokerError>> {
    if token.group_id != group.group_id || token.peer != caller_peer {
        return Ok(Err(BrokerError::NotCoordinator));
    }
    if group.coordinator_peer != Some(token.peer)
        || group.coordinator_epoch != token.coordinator_epoch
        || token.coordinator_epoch == 0
    {
        return Ok(Err(BrokerError::NotCoordinator));
    }
    let live_kafka = load_live_kafka_ids_tx(tx, policy, now_ms).await?;
    if rendezvous_winner(group.group_id.as_bytes(), live_kafka) != Some(token.peer.broker_id) {
        return Ok(Err(BrokerError::NotCoordinator));
    }

    if group.checked_kafka_epoch < counters.kafka_epoch {
        let claimant_rank = rendezvous_rank(group.group_id.as_bytes(), token.peer.broker_id);
        let entrants: Vec<i32> = sqlx::query_scalar(
            "SELECT broker_id FROM pm_broker_node
             WHERE last_kafka_join_epoch > ? AND last_kafka_join_epoch <= ?
             ORDER BY last_kafka_join_epoch ASC FOR SHARE",
        )
        .bind(group.checked_kafka_epoch)
        .bind(counters.kafka_epoch)
        .fetch_all(&mut **tx)
        .await?;
        for entrant_id in entrants {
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

pub(super) async fn execute_query(
    tx: &mut Transaction<'_, MySql>,
    counters: &BrokerCounters,
    query: &BrokerQuery,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadGroup {
            group_id, version, ..
        } => {
            let Some(g) = load_group_tx(tx, group_id, false).await? else {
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
            let members = load_members_tx(tx, group_id, g.group_version).await?;
            Ok(Ok(BrokerResult::ReadGroup(ReadGroupResult {
                header: Some(g.to_header()),
                group_version: g.group_version,
                offset_revision: g.offset_revision,
                members,
                next: None,
            })))
        }
        BrokerQuery::ListGroups { cursor } => {
            let after: Option<&[u8]> = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_LIST_GROUPS
                        || c.read_version != counters.groups_revision
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    Some(c.exclusive_last_key.as_ref())
                }
                None => None,
            };
            let rows = match after {
                Some(k) => {
                    sqlx::query(
                        "SELECT group_id, state, protocol_type FROM pm_broker_consumer_group
                         WHERE visible = 1 AND state != ? AND group_id > ?
                         ORDER BY group_id ASC LIMIT ?",
                    )
                    .bind(GroupStateKind::Dead as u8)
                    .bind(k)
                    .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
                None => {
                    sqlx::query(
                        "SELECT group_id, state, protocol_type FROM pm_broker_consumer_group
                         WHERE visible = 1 AND state != ?
                         ORDER BY group_id ASC LIMIT ?",
                    )
                    .bind(GroupStateKind::Dead as u8)
                    .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
            };
            let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
            let mut groups = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
            for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                let gid: Vec<u8> = r.get("group_id");
                let pt: Vec<u8> = r.get("protocol_type");
                groups.push(ListedGroupEntry {
                    group_id: String::from_utf8(gid).unwrap_or_default(),
                    state: GroupStateKind::from_u8(r.get("state")).unwrap_or(GroupStateKind::Empty),
                    protocol_type: String::from_utf8(pt).unwrap_or_default(),
                });
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_LIST_GROUPS,
                read_version: counters.groups_revision,
                exclusive_last_key: groups.last().unwrap().group_id.as_bytes().to_vec().into(),
            });
            Ok(Ok(BrokerResult::ListedGroups(ListedGroupsPage {
                groups_revision: counters.groups_revision,
                groups,
                next,
            })))
        }
        BrokerQuery::DescribeGroup { group_id, .. } => {
            let Some(g) = load_group_tx(tx, group_id, false).await? else {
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
            let members = load_members_tx(tx, group_id, g.group_version).await?;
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
            let offset_revision = load_group_tx(tx, group_id, false)
                .await?
                .map_or(0, |g| g.offset_revision);
            let combined_rev = offset_revision ^ counters.topic_visibility_revision.rotate_left(17);

            match requested {
                Some(topics) => {
                    let mut entries = Vec::new();
                    for req_t in topics {
                        let tid_bytes: Option<Vec<u8>> = sqlx::query_scalar(
                            "SELECT topic_id FROM pm_broker_topic
                             WHERE active_name = ? AND state = ?",
                        )
                        .bind(req_t.topic_name.as_bytes())
                        .bind(TopicState::Active as u8)
                        .fetch_optional(&mut **tx)
                        .await?;
                        let active_tid = tid_bytes.and_then(|b| Uuid::from_slice(&b).ok());

                        for &partition in &req_t.partitions {
                            if let Some(tid) = active_tid {
                                let row = sqlx::query(
                                    "SELECT committed_offset, leader_epoch, metadata
                                     FROM pm_broker_committed_offset
                                     WHERE group_id = ? AND topic_id = ? AND partition_idx = ?",
                                )
                                .bind(group_id.as_bytes())
                                .bind(tid.as_bytes().as_slice())
                                .bind(partition)
                                .fetch_optional(&mut **tx)
                                .await?;
                                if let Some(r) = row {
                                    let meta_b: Vec<u8> = r.get("metadata");
                                    let meta = String::from_utf8(meta_b).unwrap_or_default();
                                    entries.push(FetchedOffsetRecord {
                                        topic_name: req_t.topic_name.clone(),
                                        topic_id: Some(tid),
                                        partition,
                                        offset: r.get("committed_offset"),
                                        leader_epoch: r.get("leader_epoch"),
                                        metadata: (!meta.is_empty()).then_some(meta),
                                    });
                                    continue;
                                }
                            }
                            entries.push(FetchedOffsetRecord {
                                topic_name: req_t.topic_name.clone(),
                                topic_id: active_tid,
                                partition,
                                offset: -1,
                                leader_epoch: -1,
                                metadata: None,
                            });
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
                    if let Some(c) = cursor
                        && (c.scope != CURSOR_SCOPE_FETCH_OFFSETS || c.read_version != combined_rev)
                    {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    let rows = sqlx::query(
                        "SELECT t.topic_name, o.topic_id, o.partition_idx, o.committed_offset,
                                o.leader_epoch, o.metadata
                         FROM pm_broker_committed_offset o
                         JOIN pm_broker_topic t
                           ON t.topic_id = o.topic_id AND t.state = ?
                         WHERE o.group_id = ?
                         ORDER BY o.topic_id ASC, o.partition_idx ASC
                         LIMIT ?",
                    )
                    .bind(TopicState::Active as u8)
                    .bind(group_id.as_bytes())
                    .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?;
                    let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
                    let mut entries = Vec::with_capacity(rows.len().min(MAX_BROKER_PAGE_ROWS));
                    for r in rows.iter().take(MAX_BROKER_PAGE_ROWS) {
                        let tn_b: Vec<u8> = r.get("topic_name");
                        let tid_b: Vec<u8> = r.get("topic_id");
                        let meta_b: Vec<u8> = r.get("metadata");
                        let meta = String::from_utf8(meta_b).unwrap_or_default();
                        entries.push(FetchedOffsetRecord {
                            topic_name: String::from_utf8(tn_b).unwrap_or_default(),
                            topic_id: Uuid::from_slice(&tid_b).ok(),
                            partition: r.get("partition_idx"),
                            offset: r.get("committed_offset"),
                            leader_epoch: r.get("leader_epoch"),
                            metadata: (!meta.is_empty()).then_some(meta),
                        });
                    }
                    let next = has_more.then(|| BrokerCursor {
                        scope: CURSOR_SCOPE_FETCH_OFFSETS,
                        read_version: combined_rev,
                        exclusive_last_key: Vec::new().into(),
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

pub(super) async fn apply_mutation(
    tx: &mut Transaction<'_, MySql>,
    policy: &BrokerPolicy,
    counters: &mut BrokerCounters,
    req: &BrokerMutateRequest,
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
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
            let live_kafka = load_live_kafka_ids_tx(tx, policy, now_ms).await?;
            if rendezvous_winner(group_id.as_bytes(), live_kafka) != Some(caller_peer.broker_id) {
                return Ok(Err(BrokerError::NotCoordinator));
            }
            let existing = load_group_tx(tx, group_id, true).await?;
            let (cur_epoch, group_version, offset_revision, exists) = match &existing {
                Some(g) => (
                    g.coordinator_epoch,
                    g.group_version,
                    g.offset_revision,
                    g.visible,
                ),
                None => (0, 0, 0, false),
            };
            if let Some(exp) = expected_claim_epoch
                && cur_epoch != *exp
            {
                return Ok(Err(BrokerError::Conflict {
                    current_version: cur_epoch,
                }));
            }
            let Some(next_epoch) = cur_epoch.checked_add(1) else {
                return Ok(Err(BrokerError::Capacity {
                    message: "coordinator_epoch exhausted".into(),
                }));
            };
            if existing.is_some() {
                sqlx::query(
                    "UPDATE pm_broker_consumer_group
                     SET coordinator_broker_id = ?, coordinator_incarnation_id = ?,
                         coordinator_epoch = ?, checked_kafka_epoch = ?, last_state_version = 0
                     WHERE group_id = ?",
                )
                .bind(caller_peer.broker_id)
                .bind(caller_peer.incarnation_id)
                .bind(next_epoch)
                .bind(counters.kafka_epoch)
                .bind(group_id.as_bytes())
                .execute(&mut **tx)
                .await?;
            } else {
                sqlx::query(
                    "INSERT INTO pm_broker_consumer_group
                     (group_id, visible, state, generation_id, coordinator_broker_id,
                      coordinator_incarnation_id, coordinator_epoch, checked_kafka_epoch,
                      last_state_version, group_version, offset_revision)
                     VALUES (?, 0, 0, 0, ?, ?, ?, ?, 0, 0, 0)",
                )
                .bind(group_id.as_bytes())
                .bind(caller_peer.broker_id)
                .bind(caller_peer.incarnation_id)
                .bind(next_epoch)
                .bind(counters.kafka_epoch)
                .execute(&mut **tx)
                .await?;
            }
            Ok(Ok(BrokerResult::AcquireGroup(AcquireGroupResult {
                token: CoordinatorToken {
                    group_id: group_id.clone(),
                    peer: caller_peer,
                    coordinator_epoch: next_epoch,
                },
                group_version,
                offset_revision,
                exists,
            })))
        }
        BrokerMutation::PutGroupSnapshot {
            token,
            base_version,
            state_version,
            header,
            members,
        } => {
            let Some(mut group) = load_group_tx(tx, &token.group_id, true).await? else {
                return Ok(Err(BrokerError::NotCoordinator));
            };
            if let Err(err) = verify_continuous_ownership_tx(
                tx,
                policy,
                counters,
                &mut group,
                caller_peer,
                token,
                now_ms,
            )
            .await?
            {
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
            if group.group_version > 0 {
                sqlx::query(
                    "DELETE FROM pm_broker_group_member WHERE group_id = ? AND group_version = ?",
                )
                .bind(group.group_id.as_bytes())
                .bind(group.group_version)
                .execute(&mut **tx)
                .await?;
            }
            for m in members {
                sqlx::query(
                    "INSERT INTO pm_broker_group_member
                     (group_id, group_version, member_id, group_instance_id, client_id, client_host,
                      session_timeout_ms, rebalance_timeout_ms, subscription_meta, assignment)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(group.group_id.as_bytes())
                .bind(new_version)
                .bind(m.member_id.as_bytes())
                .bind(m.group_instance_id.as_deref().map(str::as_bytes))
                .bind(m.client_id.as_bytes())
                .bind(m.client_host.as_bytes())
                .bind(m.session_timeout_ms)
                .bind(m.rebalance_timeout_ms)
                .bind(m.subscription_meta.as_deref())
                .bind(m.assignment.as_deref())
                .execute(&mut **tx)
                .await?;
            }
            counters.groups_revision = counters.groups_revision.saturating_add(1);
            sqlx::query(
                "UPDATE pm_broker_consumer_group
                 SET visible = 1, state = ?, generation_id = ?, protocol_type = ?,
                     protocol_name = ?, leader_id = ?, checked_kafka_epoch = ?,
                     last_state_version = ?, group_version = ?
                 WHERE group_id = ?",
            )
            .bind(header.state as u8)
            .bind(header.generation_id)
            .bind(header.protocol_type.as_bytes())
            .bind(header.protocol_name.as_bytes())
            .bind(header.leader_id.as_bytes())
            .bind(group.checked_kafka_epoch)
            .bind(*state_version)
            .bind(new_version)
            .bind(group.group_id.as_bytes())
            .execute(&mut **tx)
            .await?;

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
            let Some(mut group) = load_group_tx(tx, &token.group_id, true).await? else {
                return Ok(Err(BrokerError::NotCoordinator));
            };
            if let Err(err) = verify_continuous_ownership_tx(
                tx,
                policy,
                counters,
                &mut group,
                caller_peer,
                token,
                now_ms,
            )
            .await?
            {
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

            let members = load_members_tx(tx, &group.group_id, group.group_version).await?;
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
                let valid: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM pm_broker_topic t
                     JOIN pm_broker_partition p
                       ON p.topic_id = t.topic_id AND p.partition_idx = ?
                     WHERE t.topic_id = ? AND t.state = ? FOR SHARE",
                )
                .bind(item.partition)
                .bind(item.topic_id.as_bytes().as_slice())
                .bind(TopicState::Active as u8)
                .fetch_optional(&mut **tx)
                .await?;
                if valid.is_none() {
                    item_statuses.push(OffsetItemStatus::UnknownTopicOrPartition);
                    continue;
                }
                sqlx::query(
                    "INSERT INTO pm_broker_committed_offset
                     (group_id, topic_id, partition_idx, committed_offset, leader_epoch, metadata, committed_at_ms)
                     VALUES (?, ?, ?, ?, ?, ?, ?)
                     ON DUPLICATE KEY UPDATE
                       committed_offset = VALUES(committed_offset),
                       leader_epoch = VALUES(leader_epoch),
                       metadata = VALUES(metadata),
                       committed_at_ms = VALUES(committed_at_ms)",
                )
                .bind(group.group_id.as_bytes())
                .bind(item.topic_id.as_bytes().as_slice())
                .bind(item.partition)
                .bind(item.offset)
                .bind(item.leader_epoch)
                .bind(item.metadata.as_bytes())
                .bind(now_ms)
                .execute(&mut **tx)
                .await?;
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
                sqlx::query(
                    "UPDATE pm_broker_consumer_group
                     SET visible = ?, state = ?, group_version = ?, offset_revision = ?,
                         checked_kafka_epoch = ?
                     WHERE group_id = ?",
                )
                .bind(i8::from(group.visible))
                .bind(group.state as u8)
                .bind(group.group_version)
                .bind(group.offset_revision)
                .bind(group.checked_kafka_epoch)
                .bind(group.group_id.as_bytes())
                .execute(&mut **tx)
                .await?;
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
