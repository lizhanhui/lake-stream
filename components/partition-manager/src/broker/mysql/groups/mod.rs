//! MySQL executor for Kafka consumer groups (with continuous ownership proof,
//! offloaded PS-KV member payload manifests, and retired-upload work records).

mod offsets;

use std::collections::HashSet;

use partition_api::broker::algo::{rendezvous_rank, rendezvous_winner};
use partition_api::broker::{
    AcquireGroupResult, BrokerCaller, BrokerCursor, BrokerError, BrokerMutateRequest,
    BrokerMutation, BrokerNodeState, BrokerPolicy, BrokerQuery, BrokerResult, CoordinatorToken,
    DescribedGroupResult, GROUP_UPLOAD_RETIRE_GRACE_MS, GroupHeader, GroupMemberDescriptor,
    GroupPayloadManifest, GroupStateKind, ListedGroupEntry, ListedGroupsPage, MAX_BROKER_PAGE_ROWS,
    Peer, PutGroupSnapshotResult, ReadGroupResult, RetiredGroupUpload, RetiredGroupUploadsPage,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

use crate::Result;
use crate::broker::BrokerCounters;

const CURSOR_SCOPE_LIST_GROUPS: u8 = 30;
pub(super) const CURSOR_SCOPE_FETCH_OFFSETS: u8 = 31;
const CURSOR_SCOPE_GROUP_MEMBERS: u8 = 32;
const CURSOR_SCOPE_RETIRED_UPLOADS: u8 = 33;

pub(super) struct GroupRow {
    pub(super) group_id: String,
    pub(super) visible: bool,
    pub(super) state: GroupStateKind,
    pub(super) generation_id: i32,
    pub(super) protocol_type: String,
    pub(super) protocol_name: String,
    pub(super) leader_id: String,
    pub(super) coordinator_peer: Option<Peer>,
    pub(super) coordinator_epoch: u64,
    pub(super) checked_kafka_epoch: u64,
    pub(super) last_state_version: u64,
    pub(super) group_version: u64,
    pub(super) offset_revision: u64,
    pub(super) highest_persist_seq: u64,
    #[allow(dead_code)]
    pub(super) published_persist_seq: u64,
    pub(super) pending_upload_id: Option<Uuid>,
    pub(super) manifest: Option<GroupPayloadManifest>,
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
            manifest: self.manifest.clone(),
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
    let pending_b: Option<Vec<u8>> = r.get("pending_upload_id");
    let pending_upload_id = pending_b.and_then(|b| Uuid::from_slice(&b).ok());
    let m_uid_b: Option<Vec<u8>> = r.get("manifest_upload_id");
    let m_sha_b: Option<Vec<u8>> = r.get("manifest_sha256");
    let manifest = match (m_uid_b, m_sha_b) {
        (Some(ub), Some(sb)) => match (Uuid::from_slice(&ub).ok(), <[u8; 32]>::try_from(sb).ok()) {
            (Some(upload_id), Some(sha256)) => Some(GroupPayloadManifest {
                upload_id,
                format: r.get("manifest_format"),
                total_bytes: r.get("manifest_total_bytes"),
                chunk_count: r.get("manifest_chunk_count"),
                sha256,
            }),
            _ => None,
        },
        _ => None,
    };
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
        highest_persist_seq: r.get("highest_persist_seq"),
        published_persist_seq: r.get("published_persist_seq"),
        pending_upload_id,
        manifest,
    }
}

pub(super) async fn load_group_tx(
    tx: &mut Transaction<'_, MySql>,
    group_id: &str,
    for_update: bool,
) -> Result<Option<GroupRow>> {
    let sql = if for_update {
        "SELECT group_id, visible, state, generation_id, protocol_type, protocol_name, leader_id,
                coordinator_broker_id, coordinator_incarnation_id, coordinator_epoch,
                checked_kafka_epoch, last_state_version, group_version, offset_revision,
                highest_persist_seq, published_persist_seq, pending_upload_id,
                manifest_upload_id, manifest_format, manifest_total_bytes,
                manifest_chunk_count, manifest_sha256
         FROM pm_broker_consumer_group WHERE group_id = ? FOR UPDATE"
    } else {
        "SELECT group_id, visible, state, generation_id, protocol_type, protocol_name, leader_id,
                coordinator_broker_id, coordinator_incarnation_id, coordinator_epoch,
                checked_kafka_epoch, last_state_version, group_version, offset_revision,
                highest_persist_seq, published_persist_seq, pending_upload_id,
                manifest_upload_id, manifest_format, manifest_total_bytes,
                manifest_chunk_count, manifest_sha256
         FROM pm_broker_consumer_group WHERE group_id = ?"
    };
    let row = sqlx::query(sql)
        .bind(group_id.as_bytes())
        .fetch_optional(&mut **tx)
        .await?;
    Ok(row.as_ref().map(parse_group_row))
}

fn parse_member_row(r: &sqlx::mysql::MySqlRow) -> GroupMemberDescriptor {
    let mid: Vec<u8> = r.get("member_id");
    let inst: Option<Vec<u8>> = r.get("group_instance_id");
    let cid: Vec<u8> = r.get("client_id");
    let chost: Vec<u8> = r.get("client_host");
    GroupMemberDescriptor {
        member_id: String::from_utf8(mid).unwrap_or_default(),
        group_instance_id: inst.and_then(|b| String::from_utf8(b).ok()),
        client_id: String::from_utf8(cid).unwrap_or_default(),
        client_host: String::from_utf8(chost).unwrap_or_default(),
        session_timeout_ms: r.get("session_timeout_ms"),
        rebalance_timeout_ms: r.get("rebalance_timeout_ms"),
        sub_meta_present: r.get::<i8, _>("sub_meta_present") != 0,
        sub_meta_offset: r.get("sub_meta_offset"),
        sub_meta_len: r.get("sub_meta_len"),
        assignment_present: r.get::<i8, _>("assignment_present") != 0,
        assignment_offset: r.get("assignment_offset"),
        assignment_len: r.get("assignment_len"),
    }
}

pub(super) async fn load_members_tx(
    tx: &mut Transaction<'_, MySql>,
    group_id: &str,
    group_version: u64,
) -> Result<Vec<GroupMemberDescriptor>> {
    if group_version == 0 {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT member_id, group_instance_id, client_id, client_host,
                session_timeout_ms, rebalance_timeout_ms,
                sub_meta_present, sub_meta_offset, sub_meta_len,
                assignment_present, assignment_offset, assignment_len
         FROM pm_broker_group_member
         WHERE group_id = ? AND group_version = ?
         ORDER BY member_id ASC",
    )
    .bind(group_id.as_bytes())
    .bind(group_version)
    .fetch_all(&mut **tx)
    .await?;
    Ok(rows.iter().map(parse_member_row).collect())
}

async fn load_members_page_tx(
    tx: &mut Transaction<'_, MySql>,
    group_id: &str,
    group_version: u64,
    cursor: &Option<BrokerCursor>,
) -> Result<std::result::Result<(Vec<GroupMemberDescriptor>, Option<BrokerCursor>), BrokerError>> {
    if let Some(c) = cursor
        && (c.scope != CURSOR_SCOPE_GROUP_MEMBERS || c.read_version != group_version)
    {
        return Ok(Err(BrokerError::StaleCursor));
    }
    if group_version == 0 {
        return Ok(Ok((Vec::new(), None)));
    }
    let rows = match cursor {
        Some(c) => {
            sqlx::query(
                "SELECT member_id, group_instance_id, client_id, client_host,
                        session_timeout_ms, rebalance_timeout_ms,
                        sub_meta_present, sub_meta_offset, sub_meta_len,
                        assignment_present, assignment_offset, assignment_len
                 FROM pm_broker_group_member
                 WHERE group_id = ? AND group_version = ? AND member_id > ?
                 ORDER BY member_id ASC LIMIT ?",
            )
            .bind(group_id.as_bytes())
            .bind(group_version)
            .bind(c.exclusive_last_key.as_ref())
            .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?
        }
        None => {
            sqlx::query(
                "SELECT member_id, group_instance_id, client_id, client_host,
                        session_timeout_ms, rebalance_timeout_ms,
                        sub_meta_present, sub_meta_offset, sub_meta_len,
                        assignment_present, assignment_offset, assignment_len
                 FROM pm_broker_group_member
                 WHERE group_id = ? AND group_version = ?
                 ORDER BY member_id ASC LIMIT ?",
            )
            .bind(group_id.as_bytes())
            .bind(group_version)
            .bind((MAX_BROKER_PAGE_ROWS + 1) as i64)
            .fetch_all(&mut **tx)
            .await?
        }
    };
    let has_more = rows.len() > MAX_BROKER_PAGE_ROWS;
    let members: Vec<GroupMemberDescriptor> = rows
        .iter()
        .take(MAX_BROKER_PAGE_ROWS)
        .map(parse_member_row)
        .collect();
    let next = has_more.then(|| BrokerCursor {
        scope: CURSOR_SCOPE_GROUP_MEMBERS,
        read_version: group_version,
        exclusive_last_key: members.last().unwrap().member_id.as_bytes().to_vec().into(),
    });
    Ok(Ok((members, next)))
}

async fn retire_upload_tx(
    tx: &mut Transaction<'_, MySql>,
    upload_id: Uuid,
    group_id: &str,
    retired_at_ms: u64,
    grace_ms: u64,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO pm_broker_group_retired_upload
         (upload_id, group_id, retired_at_ms, eligible_after_ms)
         VALUES (?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE
           retired_at_ms = LEAST(retired_at_ms, VALUES(retired_at_ms)),
           eligible_after_ms = LEAST(eligible_after_ms, VALUES(eligible_after_ms))",
    )
    .bind(upload_id.as_bytes().as_slice())
    .bind(group_id.as_bytes())
    .bind(retired_at_ms)
    .bind(retired_at_ms.saturating_add(grace_ms))
    .execute(&mut **tx)
    .await?;
    Ok(())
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
pub(super) async fn verify_continuous_ownership_tx(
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
    eval_now: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    match query {
        BrokerQuery::ReadGroup {
            group_id,
            version,
            cursor,
        } => {
            let Some(g) = load_group_tx(tx, group_id, false).await? else {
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
                match load_members_page_tx(tx, group_id, g.group_version, cursor).await? {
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
        BrokerQuery::DescribeGroup { group_id, cursor } => {
            let Some(g) = load_group_tx(tx, group_id, false).await? else {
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
                match load_members_page_tx(tx, group_id, g.group_version, cursor).await? {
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
            let after: Option<&[u8]> = match cursor {
                Some(c) => {
                    if c.scope != CURSOR_SCOPE_RETIRED_UPLOADS {
                        return Ok(Err(BrokerError::StaleCursor));
                    }
                    Some(c.exclusive_last_key.as_ref())
                }
                None => None,
            };
            let rows = match after {
                Some(k) => {
                    sqlx::query(
                        "SELECT upload_id, group_id, retired_at_ms, eligible_after_ms
                         FROM pm_broker_group_retired_upload
                         WHERE eligible_after_ms <= ? AND upload_id > ?
                         ORDER BY upload_id ASC LIMIT ?",
                    )
                    .bind(eval_now)
                    .bind(k)
                    .bind((max_rows + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
                None => {
                    sqlx::query(
                        "SELECT upload_id, group_id, retired_at_ms, eligible_after_ms
                         FROM pm_broker_group_retired_upload
                         WHERE eligible_after_ms <= ?
                         ORDER BY upload_id ASC LIMIT ?",
                    )
                    .bind(eval_now)
                    .bind((max_rows + 1) as i64)
                    .fetch_all(&mut **tx)
                    .await?
                }
            };
            let has_more = rows.len() > max_rows;
            let mut entries = Vec::with_capacity(rows.len().min(max_rows));
            for r in rows.iter().take(max_rows) {
                let uid_b: Vec<u8> = r.get("upload_id");
                let gid_b: Vec<u8> = r.get("group_id");
                if let Ok(upload_id) = Uuid::from_slice(&uid_b) {
                    entries.push(RetiredGroupUpload {
                        upload_id,
                        group_id: String::from_utf8(gid_b).unwrap_or_default(),
                        retired_at_ms: r.get("retired_at_ms"),
                        eligible_after_ms: r.get("eligible_after_ms"),
                    });
                }
            }
            let next = has_more.then(|| BrokerCursor {
                scope: CURSOR_SCOPE_RETIRED_UPLOADS,
                read_version: 0,
                exclusive_last_key: entries
                    .last()
                    .map(|e| e.upload_id.as_bytes().to_vec())
                    .unwrap_or_default()
                    .into(),
            });
            Ok(Ok(BrokerResult::RetiredGroupUploads(
                RetiredGroupUploadsPage { entries, next },
            )))
        }
        BrokerQuery::FetchOffsets {
            group_id,
            requested,
            cursor,
        } => offsets::execute_fetch_offsets(tx, counters, group_id, requested, cursor).await,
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
            let (cur_epoch, group_version, offset_revision, exists, prev_pending) = match &existing
            {
                Some(g) => (
                    g.coordinator_epoch,
                    g.group_version,
                    g.offset_revision,
                    g.visible,
                    g.pending_upload_id,
                ),
                None => (0, 0, 0, false, None),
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
            if let Some(pending_uid) = prev_pending {
                retire_upload_tx(tx, pending_uid, group_id, now_ms, 0).await?;
            }
            if existing.is_some() {
                sqlx::query(
                    "UPDATE pm_broker_consumer_group
                     SET coordinator_broker_id = ?, coordinator_incarnation_id = ?,
                         coordinator_epoch = ?, checked_kafka_epoch = ?, last_state_version = 0,
                         highest_persist_seq = 0, pending_upload_id = NULL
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
                      last_state_version, group_version, offset_revision,
                      highest_persist_seq, published_persist_seq, pending_upload_id)
                     VALUES (?, 0, 0, 0, ?, ?, ?, ?, 0, 0, 0, 0, 0, NULL)",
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
                highest_persist_seq: 0,
                exists,
            })))
        }
        BrokerMutation::BeginGroupUpload {
            token,
            base_version,
            persist_seq,
            upload_id,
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
                return Ok(Err(BrokerError::GroupVersionConflict {
                    current_group_version: group.group_version,
                }));
            }
            if *persist_seq <= group.highest_persist_seq {
                return Ok(Err(BrokerError::PersistSeqConflict {
                    highest_persist_seq: group.highest_persist_seq,
                }));
            }
            if let Some(prev_uid) = group.pending_upload_id {
                retire_upload_tx(tx, prev_uid, &group.group_id, now_ms, 0).await?;
            }
            sqlx::query(
                "UPDATE pm_broker_consumer_group
                 SET checked_kafka_epoch = ?, highest_persist_seq = ?, pending_upload_id = ?
                 WHERE group_id = ?",
            )
            .bind(group.checked_kafka_epoch)
            .bind(*persist_seq)
            .bind(upload_id.as_bytes().as_slice())
            .bind(group.group_id.as_bytes())
            .execute(&mut **tx)
            .await?;
            Ok(Ok(BrokerResult::Ack))
        }
        BrokerMutation::AbortGroupUpload { token, upload_id } => {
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
            if group.pending_upload_id == Some(*upload_id) {
                retire_upload_tx(tx, *upload_id, &group.group_id, now_ms, 0).await?;
                sqlx::query(
                    "UPDATE pm_broker_consumer_group
                     SET checked_kafka_epoch = ?, pending_upload_id = NULL
                     WHERE group_id = ?",
                )
                .bind(group.checked_kafka_epoch)
                .bind(group.group_id.as_bytes())
                .execute(&mut **tx)
                .await?;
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
                && let Some(prev_pending) = group.pending_upload_id
            {
                retire_upload_tx(tx, prev_pending, &group.group_id, now_ms, 0).await?;
            }
            if let Some(old_manifest) = &group.manifest {
                retire_upload_tx(
                    tx,
                    old_manifest.upload_id,
                    &group.group_id,
                    now_ms,
                    GROUP_UPLOAD_RETIRE_GRACE_MS,
                )
                .await?;
            }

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
                      session_timeout_ms, rebalance_timeout_ms,
                      sub_meta_present, sub_meta_offset, sub_meta_len,
                      assignment_present, assignment_offset, assignment_len)
                     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                )
                .bind(group.group_id.as_bytes())
                .bind(new_version)
                .bind(m.member_id.as_bytes())
                .bind(m.group_instance_id.as_deref().map(str::as_bytes))
                .bind(m.client_id.as_bytes())
                .bind(m.client_host.as_bytes())
                .bind(m.session_timeout_ms)
                .bind(m.rebalance_timeout_ms)
                .bind(i8::from(m.sub_meta_present))
                .bind(m.sub_meta_offset)
                .bind(m.sub_meta_len)
                .bind(i8::from(m.assignment_present))
                .bind(m.assignment_offset)
                .bind(m.assignment_len)
                .execute(&mut **tx)
                .await?;
            }
            counters.groups_revision = counters.groups_revision.saturating_add(1);
            let next_highest_seq = (*persist_seq).max(group.highest_persist_seq);
            let (m_uid, m_fmt, m_bytes, m_chunks, m_sha) = match &header.manifest {
                Some(m) => (
                    Some(m.upload_id.as_bytes().to_vec()),
                    m.format,
                    m.total_bytes,
                    m.chunk_count,
                    Some(m.sha256.to_vec()),
                ),
                None => (None, 0u8, 0u64, 0u32, None),
            };
            sqlx::query(
                "UPDATE pm_broker_consumer_group
                 SET visible = 1, state = ?, generation_id = ?, protocol_type = ?,
                     protocol_name = ?, leader_id = ?, checked_kafka_epoch = ?,
                     last_state_version = ?, group_version = ?,
                     highest_persist_seq = ?, published_persist_seq = ?, pending_upload_id = NULL,
                     manifest_upload_id = ?, manifest_format = ?, manifest_total_bytes = ?,
                     manifest_chunk_count = ?, manifest_sha256 = ?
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
            .bind(next_highest_seq)
            .bind(*persist_seq)
            .bind(m_uid)
            .bind(m_fmt)
            .bind(m_bytes)
            .bind(m_chunks)
            .bind(m_sha)
            .bind(group.group_id.as_bytes())
            .execute(&mut **tx)
            .await?;

            Ok(Ok(BrokerResult::PutGroupSnapshot(PutGroupSnapshotResult {
                group_version: new_version,
            })))
        }
        BrokerMutation::AckGroupUploadRetired { upload_id } => {
            sqlx::query("DELETE FROM pm_broker_group_retired_upload WHERE upload_id = ?")
                .bind(upload_id.as_bytes().as_slice())
                .execute(&mut **tx)
                .await?;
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
        } => {
            offsets::apply_commit_offsets(
                tx,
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
            )
            .await
        }
        BrokerMutation::ReserveProducerBlock => offsets::apply_reserve_producer_block(counters),
        _ => Ok(Err(BrokerError::Invalid {
            message: "unsupported group mutation".into(),
        })),
    }
}
