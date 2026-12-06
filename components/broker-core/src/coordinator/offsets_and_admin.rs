use std::collections::HashMap;

use snafu::ResultExt;
use sqlx::Row;

use super::GroupCoordinator;
use super::persistence::load_persisted_members;
use super::types::{
    DescribedGroup, DescribedGroupMember, ERR_FENCED_INSTANCE_ID, ERR_ILLEGAL_GENERATION,
    ERR_INVALID_GROUP_ID, ERR_NONE, ERR_NOT_COORDINATOR, ERR_REBALANCE_IN_PROGRESS,
    ERR_UNKNOWN_MEMBER_ID, ERR_UNKNOWN_TOPIC_OR_PARTITION, FetchedOffset, GroupState, ListedGroup,
    OffsetCommitEntry,
};
use crate::errors::{BrokerError, DatabaseSnafu};

impl GroupCoordinator {
    /// Handle Kafka `OffsetCommit` (v2..v9), persisting offsets durably to MySQL.
    ///
    /// Enforces strict membership, generation, static instance fencing, and `Stable` state
    /// (`KB-007`, `KBC-004`).
    pub async fn offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        entries: Vec<OffsetCommitEntry>,
    ) -> Result<Vec<(String, i32, i16)>, BrokerError> {
        if group_id.is_empty() {
            return Ok(entries
                .into_iter()
                .map(|e| (e.topic, e.partition, ERR_INVALID_GROUP_ID))
                .collect());
        }
        self.ensure_coordinator(group_id)?;
        self.ensure_group_loaded(group_id).await?;

        // Validate member, static instance, generation, and group state (`KBC-004`).
        {
            let guard = self.groups.lock();
            if let Some(group) = guard.get(group_id) {
                if generation_id >= 0 {
                    if let Some(inst) = group_instance_id
                        && let Some(active_id) = group.static_members.get(inst)
                        && active_id != member_id
                    {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_FENCED_INSTANCE_ID))
                            .collect());
                    }
                    if member_id.is_empty() || !group.members.contains_key(member_id) {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_UNKNOWN_MEMBER_ID))
                            .collect());
                    }
                    if generation_id != group.generation_id {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_ILLEGAL_GENERATION))
                            .collect());
                    }
                    if group.state != GroupState::Stable {
                        return Ok(entries
                            .into_iter()
                            .map(|e| (e.topic, e.partition, ERR_REBALANCE_IN_PROGRESS))
                            .collect());
                    }
                } else if !group.members.is_empty() {
                    // Standalone/admin offset commits (generation_id < 0) are only valid on Empty groups.
                    return Ok(entries
                        .into_iter()
                        .map(|e| (e.topic, e.partition, ERR_ILLEGAL_GENERATION))
                        .collect());
                }
            }
        }

        // Ensure group row exists in `broker_consumer_group` for ListGroups/DescribeGroups visibility.
        sqlx::query(
            "INSERT IGNORE INTO broker_consumer_group (group_id, state, generation_id)
             VALUES (?, ?, 0)",
        )
        .bind(group_id)
        .bind(GroupState::Empty as u8)
        .execute(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "ensure broker_consumer_group row for offset commit",
        })?;

        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let topic = match self.catalog.get_topic(&entry.topic).await? {
                Some(t) => t,
                None => {
                    results.push((entry.topic, entry.partition, ERR_UNKNOWN_TOPIC_OR_PARTITION));
                    continue;
                }
            };
            if topic.stream_id_for_partition(entry.partition).is_none() {
                results.push((entry.topic, entry.partition, ERR_UNKNOWN_TOPIC_OR_PARTITION));
                continue;
            }
            sqlx::query(
                "INSERT INTO broker_committed_offset
                 (group_id, topic_id, partition_idx, committed_offset, leader_epoch, metadata, committed_at)
                 VALUES (?, ?, ?, ?, ?, ?, NOW(3))
                 ON DUPLICATE KEY UPDATE
                   committed_offset = VALUES(committed_offset),
                   leader_epoch = VALUES(leader_epoch),
                   metadata = VALUES(metadata),
                   committed_at = NOW(3)",
            )
            .bind(group_id)
            .bind(topic.topic_id.as_bytes().as_slice())
            .bind(entry.partition)
            .bind(entry.offset)
            .bind(entry.leader_epoch)
            .bind(&entry.metadata)
            .execute(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "upsert broker_committed_offset",
            })?;
            results.push((entry.topic, entry.partition, ERR_NONE));
        }

        Ok(results)
    }

    /// Handle Kafka `OffsetFetch` (v1..v9).
    pub async fn offset_fetch(
        &self,
        group_id: &str,
        requested: Option<Vec<(String, Vec<i32>)>>,
    ) -> Result<Vec<FetchedOffset>, BrokerError> {
        self.ensure_coordinator(group_id)?;

        let rows = sqlx::query(
            "SELECT t.topic_name, o.partition_idx, o.committed_offset, o.leader_epoch, o.metadata
             FROM broker_committed_offset o
             JOIN broker_topic t ON t.topic_id = o.topic_id
             WHERE o.group_id = ?",
        )
        .bind(group_id)
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "query broker_committed_offset",
        })?;

        let mut committed: HashMap<(String, i32), (i64, i32, String)> = HashMap::new();
        for r in rows {
            let topic_name: String = r.get("topic_name");
            let partition: i32 = r.get("partition_idx");
            let offset: i64 = r.get("committed_offset");
            let leader_epoch: i32 = r.get("leader_epoch");
            let metadata: String = r.get("metadata");
            committed.insert((topic_name, partition), (offset, leader_epoch, metadata));
        }

        match requested {
            None => Ok(committed
                .into_iter()
                .map(
                    |((topic, partition), (offset, leader_epoch, metadata))| FetchedOffset {
                        topic,
                        partition,
                        offset,
                        leader_epoch,
                        metadata: if metadata.is_empty() {
                            None
                        } else {
                            Some(metadata)
                        },
                    },
                )
                .collect()),
            Some(topics) => {
                let mut out = Vec::new();
                for (topic, partitions) in topics {
                    for partition in partitions {
                        if let Some((offset, leader_epoch, metadata)) =
                            committed.get(&(topic.clone(), partition))
                        {
                            out.push(FetchedOffset {
                                topic: topic.clone(),
                                partition,
                                offset: *offset,
                                leader_epoch: *leader_epoch,
                                metadata: if metadata.is_empty() {
                                    None
                                } else {
                                    Some(metadata.clone())
                                },
                            });
                        } else {
                            out.push(FetchedOffset {
                                topic: topic.clone(),
                                partition,
                                offset: -1,
                                leader_epoch: -1,
                                metadata: None,
                            });
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    /// Handle Kafka `ListGroups` (v0..v5).
    pub async fn list_groups(
        &self,
        states_filter: &[String],
    ) -> Result<Vec<ListedGroup>, BrokerError> {
        let rows = sqlx::query(
            "SELECT group_id, state, protocol_type FROM broker_consumer_group ORDER BY group_id ASC",
        )
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "list broker_consumer_group",
        })?;

        let mut out = Vec::new();
        for r in rows {
            let group_id: String = r.get("group_id");
            let state = GroupState::from_u8(r.get::<u8, _>("state"));
            if state == GroupState::Dead {
                continue;
            }
            let state_str = state.as_kafka_str().to_string();
            if !states_filter.is_empty()
                && !states_filter
                    .iter()
                    .any(|f| f.eq_ignore_ascii_case(&state_str))
            {
                continue;
            }
            out.push(ListedGroup {
                group_id,
                protocol_type: r.get("protocol_type"),
                group_state: state_str,
            });
        }
        Ok(out)
    }

    /// Handle Kafka `DescribeGroups` (v0..v5), including persisted `broker_group_member` rows
    /// for unloaded groups (`KB-003`).
    pub async fn describe_groups(
        &self,
        group_ids: &[String],
    ) -> Result<Vec<DescribedGroup>, BrokerError> {
        let mut results = Vec::with_capacity(group_ids.len());
        for gid in group_ids {
            if !self.registry.is_local_group_coordinator(gid) {
                results.push(DescribedGroup {
                    error_code: ERR_NOT_COORDINATOR,
                    group_id: gid.clone(),
                    state: "Dead".to_string(),
                    protocol_type: String::new(),
                    protocol_name: String::new(),
                    members: Vec::new(),
                });
                continue;
            }

            let mem_view = {
                let guard = self.groups.lock();
                guard.get(gid).map(|g| DescribedGroup {
                    error_code: ERR_NONE,
                    group_id: g.group_id.clone(),
                    state: g.state.as_kafka_str().to_string(),
                    protocol_type: g.protocol_type.clone(),
                    protocol_name: g.protocol_name.clone(),
                    members: g
                        .members
                        .values()
                        .map(|m| DescribedGroupMember {
                            member_id: m.member_id.clone(),
                            group_instance_id: m.group_instance_id.clone(),
                            client_id: m.client_id.clone(),
                            client_host: m.client_host.clone(),
                            metadata: m.metadata_for_protocol(&g.protocol_name),
                            assignment: m.assignment.clone(),
                        })
                        .collect(),
                })
            };

            if let Some(view) = mem_view {
                results.push(view);
                continue;
            }

            let row = sqlx::query(
                "SELECT state, protocol_type, protocol_name FROM broker_consumer_group WHERE group_id = ?",
            )
            .bind(gid)
            .fetch_optional(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "describe broker_consumer_group",
            })?;

            match row {
                Some(r) => {
                    let st = GroupState::from_u8(r.get::<u8, _>("state"));
                    let persisted_members = load_persisted_members(&self.store, gid).await?;
                    let members = persisted_members
                        .into_iter()
                        .map(|m| DescribedGroupMember {
                            member_id: m.member_id,
                            group_instance_id: m.group_instance_id,
                            client_id: m.client_id,
                            client_host: m.client_host,
                            metadata: m.subscription_meta,
                            assignment: m.assignment,
                        })
                        .collect();
                    results.push(DescribedGroup {
                        error_code: ERR_NONE,
                        group_id: gid.clone(),
                        state: st.as_kafka_str().to_string(),
                        protocol_type: r.get("protocol_type"),
                        protocol_name: r.get("protocol_name"),
                        members,
                    });
                }
                None => {
                    results.push(DescribedGroup {
                        error_code: ERR_NONE,
                        group_id: gid.clone(),
                        state: "Dead".to_string(),
                        protocol_type: String::new(),
                        protocol_name: String::new(),
                        members: Vec::new(),
                    });
                }
            }
        }
        Ok(results)
    }
}
