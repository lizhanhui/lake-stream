//! RocksDB executor for Kafka committed offsets and producer ID blocks.

use std::io;

use partition_api::broker::{
    BrokerCursor, BrokerError, BrokerPolicy, BrokerResult, CommitOffsetsResult, CoordinatorToken,
    FetchOffsetsPage, FetchedOffsetRecord, GroupStateKind, MAX_BROKER_PAGE_ROWS, OffsetCommitItem,
    OffsetFetchRequestTopic, OffsetItemStatus, PRODUCER_ID_BLOCK_SIZE, Peer, ProducerBlockResult,
    TopicState,
};
use rocksdb::{DB, Direction, IteratorMode, SnapshotWithThreadMode};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    CURSOR_SCOPE_FETCH_OFFSETS, ConsumerGroupRecord, load_members_db, verify_continuous_ownership,
};
use crate::broker::BrokerCounters;
use crate::broker::keys::{
    group_key, offset_group_prefix, offset_key, offset_topic_key, topic_key, topic_name_key,
    topic_part_key,
};
use crate::broker::rocks::topics::TopicStateRecord;
use crate::broker::rocks::{BatchOps, db_get, snap_get};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CommittedOffsetRecord {
    pub topic_id: Uuid,
    pub partition_idx: i32,
    pub committed_offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
    pub committed_at_ms: u64,
}

pub(super) fn execute_fetch_offsets(
    snap: &SnapshotWithThreadMode<'_, DB>,
    counters: &BrokerCounters,
    group_id: &str,
    requested: &Option<Vec<OffsetFetchRequestTopic>>,
    cursor: &Option<BrokerCursor>,
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let offset_revision = snap_get::<ConsumerGroupRecord>(snap, &group_key(group_id))?
        .map_or(0, |g| g.offset_revision);
    let combined_rev = offset_revision ^ counters.topic_visibility_revision.rotate_left(17);

    match requested {
        Some(topics) => {
            let mut entries = Vec::new();
            for req_t in topics {
                let active_topic = match snap_get::<Uuid>(snap, &topic_name_key(&req_t.topic_name))?
                {
                    Some(tid) => match snap_get::<TopicStateRecord>(snap, &topic_key(tid))? {
                        Some(rec) if rec.state == TopicState::Active => Some(rec),
                        _ => None,
                    },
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
                    if c.scope != CURSOR_SCOPE_FETCH_OFFSETS || c.read_version != combined_rev {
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
                let Some(topic) = snap_get::<TopicStateRecord>(snap, &topic_key(off.topic_id))?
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

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_commit_offsets(
    db: &DB,
    ops: &mut BatchOps,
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
) -> io::Result<Result<BrokerResult, BrokerError>> {
    let Some(mut group) = db_get::<ConsumerGroupRecord>(db, &group_key(&token.group_id))? else {
        return Ok(Err(BrokerError::NotCoordinator));
    };
    if let Err(err) =
        verify_continuous_ownership(db, policy, counters, &mut group, caller_peer, token, now_ms)?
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

    let members = load_members_db(db, &group.group_id, group.group_version)?;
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
        let valid_partition = match db_get::<TopicStateRecord>(db, &topic_key(item.topic_id))? {
            Some(t) if t.state == TopicState::Active => {
                db_get::<u32>(db, &topic_part_key(item.topic_id, item.partition))?.is_some()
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
        if generation_id < 0 && !group.visible && group.group_version == 0 {
            group.visible = true;
            group.state = GroupStateKind::Empty;
            group.group_version = 1;
            counters.groups_revision = counters.groups_revision.saturating_add(1);
        }
        ops.put(group_key(&group.group_id), &group)?;
    }

    Ok(Ok(BrokerResult::CommitOffsets(CommitOffsetsResult {
        group_version: group.group_version,
        offset_revision: group.offset_revision,
        item_statuses,
    })))
}

pub(super) fn apply_reserve_producer_block(
    counters: &mut BrokerCounters,
) -> io::Result<Result<BrokerResult, BrokerError>> {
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
