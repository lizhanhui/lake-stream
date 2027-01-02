//! MySQL executor for Kafka committed offsets and producer ID blocks.

use partition_api::broker::{
    BrokerCursor, BrokerError, BrokerPolicy, BrokerResult, CommitOffsetsResult, CoordinatorToken,
    FetchOffsetsPage, FetchedOffsetRecord, GroupStateKind, MAX_BROKER_PAGE_ROWS, OffsetCommitItem,
    OffsetFetchRequestTopic, OffsetItemStatus, PRODUCER_ID_BLOCK_SIZE, Peer, ProducerBlockResult,
    TopicState,
};
use sqlx::{MySql, Row, Transaction};
use uuid::Uuid;

use super::{
    CURSOR_SCOPE_FETCH_OFFSETS, load_group_tx, load_members_tx, verify_continuous_ownership_tx,
};
use crate::Result;
use crate::broker::BrokerCounters;

pub(super) async fn execute_fetch_offsets(
    tx: &mut Transaction<'_, MySql>,
    counters: &BrokerCounters,
    group_id: &str,
    requested: &Option<Vec<OffsetFetchRequestTopic>>,
    cursor: &Option<BrokerCursor>,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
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

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_commit_offsets(
    tx: &mut Transaction<'_, MySql>,
    policy: &BrokerPolicy,
    counters: &mut BrokerCounters,
    caller_peer: Peer,
    token: &CoordinatorToken,
    group_version: u64,
    expected_offset_revision: u64,
    generation_id: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
    entries: &[OffsetCommitItem],
    now_ms: u64,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
    let Some(mut group) = load_group_tx(tx, &token.group_id, true).await? else {
        return Ok(Err(BrokerError::NotCoordinator));
    };
    if let Err(err) =
        verify_continuous_ownership_tx(tx, policy, counters, &mut group, caller_peer, token, now_ms)
            .await?
    {
        return Ok(Err(err));
    }
    if group.group_version != group_version {
        return Ok(Err(BrokerError::Conflict {
            current_version: group.group_version,
        }));
    }
    if group.offset_revision != expected_offset_revision {
        return Ok(Err(BrokerError::Conflict {
            current_version: group.offset_revision,
        }));
    }

    let members = load_members_tx(tx, &group.group_id, group.group_version).await?;
    if generation_id >= 0 {
        if let Some(inst) = group_instance_id
            && let Some(owner) = members
                .iter()
                .find(|m| m.group_instance_id.as_deref() == Some(inst))
            && owner.member_id != member_id
        {
            return Ok(Err(BrokerError::FencedInstanceId));
        }
        if member_id.is_empty() || !members.iter().any(|m| m.member_id == member_id) {
            return Ok(Err(BrokerError::UnknownMemberId));
        }
        if generation_id != group.generation_id {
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
        if generation_id < 0 && !group.visible && group.group_version == 0 {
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

pub(super) fn apply_reserve_producer_block(
    counters: &mut BrokerCounters,
) -> Result<std::result::Result<BrokerResult, BrokerError>> {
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
