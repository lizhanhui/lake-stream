use std::sync::Arc;

use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    OffsetCommitItem, OffsetFetchRequestTopic, OffsetItemStatus,
};

use super::GroupCoordinator;
use super::persistence::from_pm_group_state;
use super::types::{
    DescribedGroup, DescribedGroupMember, ERR_FENCED_INSTANCE_ID, ERR_ILLEGAL_GENERATION,
    ERR_INVALID_GROUP_ID, ERR_NONE, ERR_NOT_COORDINATOR, ERR_REBALANCE_IN_PROGRESS,
    ERR_UNKNOWN_MEMBER_ID, ERR_UNKNOWN_TOPIC_OR_PARTITION, FetchedOffset, GroupState, ListedGroup,
    OffsetCommitEntry, PersistCursor,
};
use crate::errors::{BrokerError, MetadataSnafu, NotCoordinatorSnafu};

impl GroupCoordinator {
    /// Handle Kafka `OffsetCommit` (v2..v9), persisting offsets durably through PM with
    /// continuous coordinator fencing and `expected_offset_revision` CAS.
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

        // Fast local validation matching PM's authoritative checks.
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
                    return Ok(entries
                        .into_iter()
                        .map(|e| (e.topic, e.partition, ERR_ILLEGAL_GENERATION))
                        .collect());
                }
            }
        }

        // Resolve names to active topic UUIDs once; keep unresolved names as per-item errors.
        let mut results: Vec<(String, i32, i16)> = Vec::with_capacity(entries.len());
        let mut pm_items: Vec<OffsetCommitItem> = Vec::with_capacity(entries.len());
        let mut pm_item_indices: Vec<usize> = Vec::with_capacity(entries.len());
        for (idx, entry) in entries.into_iter().enumerate() {
            match self.catalog.get_topic(&entry.topic).await? {
                Some(t) if t.stream_id_for_partition(entry.partition).is_some() => {
                    results.push((entry.topic, entry.partition, ERR_NONE));
                    pm_item_indices.push(idx);
                    pm_items.push(OffsetCommitItem {
                        topic_id: t.topic_id,
                        partition: entry.partition,
                        offset: entry.offset,
                        leader_epoch: entry.leader_epoch,
                        metadata: entry.metadata,
                    });
                }
                _ => {
                    results.push((entry.topic, entry.partition, ERR_UNKNOWN_TOPIC_OR_PARTITION));
                }
            }
        }
        if pm_items.is_empty() {
            return Ok(results);
        }

        let lock = {
            let mut map = self.persist_locks.lock();
            map.entry(group_id.to_owned())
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
        let Some(token) = cur.token.clone() else {
            drop(cur);
            self.evict_group_as_not_coordinator(group_id);
            return NotCoordinatorSnafu {
                group_id: group_id.to_string(),
            }
            .fail();
        };

        let peer = self.store.local_peer()?;
        match self
            .store
            .client()
            .mutate(
                BrokerCaller::Registered(peer),
                BrokerMutation::CommitOffsets {
                    token,
                    group_version: cur.group_version,
                    expected_offset_revision: cur.offset_revision,
                    generation_id,
                    member_id: member_id.to_owned(),
                    group_instance_id: group_instance_id.map(str::to_owned),
                    entries: pm_items,
                },
                None,
            )
            .await
        {
            Ok((BrokerResult::CommitOffsets(res), _)) => {
                cur.group_version = res.group_version;
                cur.offset_revision = res.offset_revision;
                for (orig_idx, st) in pm_item_indices.into_iter().zip(res.item_statuses) {
                    results[orig_idx].2 = match st {
                        OffsetItemStatus::Ok => ERR_NONE,
                        OffsetItemStatus::UnknownTopicOrPartition => ERR_UNKNOWN_TOPIC_OR_PARTITION,
                    };
                }
                Ok(results)
            }
            Err(BrokerClientError::Broker(PmBrokerError::NotCoordinator)) => {
                drop(cur);
                self.evict_group_as_not_coordinator(group_id);
                NotCoordinatorSnafu {
                    group_id: group_id.to_string(),
                }
                .fail()
            }
            Err(BrokerClientError::Broker(PmBrokerError::FencedInstanceId)) => {
                for r in &mut results {
                    r.2 = ERR_FENCED_INSTANCE_ID;
                }
                Ok(results)
            }
            Err(BrokerClientError::Broker(PmBrokerError::UnknownMemberId)) => {
                for r in &mut results {
                    r.2 = ERR_UNKNOWN_MEMBER_ID;
                }
                Ok(results)
            }
            Err(BrokerClientError::Broker(PmBrokerError::IllegalGeneration)) => {
                for r in &mut results {
                    r.2 = ERR_ILLEGAL_GENERATION;
                }
                Ok(results)
            }
            Err(BrokerClientError::Broker(PmBrokerError::RebalanceInProgress)) => {
                for r in &mut results {
                    r.2 = ERR_REBALANCE_IN_PROGRESS;
                }
                Ok(results)
            }
            Err(BrokerClientError::Broker(PmBrokerError::InvalidGroupId)) => {
                for r in &mut results {
                    r.2 = ERR_INVALID_GROUP_ID;
                }
                Ok(results)
            }
            Err(e) => Err(e.into()),
            Ok(other) => MetadataSnafu {
                message: format!("unexpected CommitOffsets reply: {other:?}"),
            }
            .fail(),
        }
    }

    /// Handle Kafka `OffsetFetch` (v1..v9) with PM-side active-topic resolution.
    pub async fn offset_fetch(
        &self,
        group_id: &str,
        requested: Option<Vec<(String, Vec<i32>)>>,
    ) -> Result<Vec<FetchedOffset>, BrokerError> {
        self.ensure_coordinator(group_id)?;
        let req_topics = requested.map(|topics| {
            topics
                .into_iter()
                .map(|(topic_name, partitions)| OffsetFetchRequestTopic {
                    topic_name,
                    partitions,
                })
                .collect::<Vec<_>>()
        });

        for _ in 0..4 {
            let mut out = Vec::new();
            let mut cursor = None;
            let mut stale = false;
            loop {
                match self
                    .store
                    .client()
                    .query(
                        BrokerQuery::FetchOffsets {
                            group_id: group_id.to_owned(),
                            requested: req_topics.clone(),
                            cursor,
                        },
                        None,
                    )
                    .await
                {
                    Ok(BrokerResult::FetchOffsets(page)) => {
                        for e in page.entries {
                            out.push(FetchedOffset {
                                topic: e.topic_name,
                                partition: e.partition,
                                offset: e.offset,
                                leader_epoch: e.leader_epoch,
                                metadata: e.metadata,
                            });
                        }
                        cursor = page.next;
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
                            message: format!("unexpected FetchOffsets reply: {other:?}"),
                        }
                        .fail();
                    }
                }
            }
            if !stale {
                return Ok(out);
            }
        }
        MetadataSnafu {
            message: "FetchOffsets repeatedly hit StaleCursor",
        }
        .fail()
    }

    /// Handle Kafka `ListGroups` (v0..v5).
    pub async fn list_groups(
        &self,
        states_filter: &[String],
    ) -> Result<Vec<ListedGroup>, BrokerError> {
        for _ in 0..4 {
            let mut out = Vec::new();
            let mut cursor = None;
            let mut stale = false;
            loop {
                match self
                    .store
                    .client()
                    .query(BrokerQuery::ListGroups { cursor }, None)
                    .await
                {
                    Ok(BrokerResult::ListedGroups(page)) => {
                        for g in page.groups {
                            let state = from_pm_group_state(g.state);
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
                                group_id: g.group_id,
                                protocol_type: g.protocol_type,
                                group_state: state_str,
                            });
                        }
                        cursor = page.next;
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
                            message: format!("unexpected ListGroups reply: {other:?}"),
                        }
                        .fail();
                    }
                }
            }
            if !stale {
                return Ok(out);
            }
        }
        MetadataSnafu {
            message: "ListGroups repeatedly hit StaleCursor",
        }
        .fail()
    }

    /// Handle Kafka `DescribeGroups` (v0..v5).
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

            match self
                .store
                .query(BrokerQuery::DescribeGroup {
                    group_id: gid.clone(),
                    cursor: None,
                })
                .await?
            {
                BrokerResult::DescribedGroup(dg) => match dg.header {
                    Some(hdr) => {
                        let st = from_pm_group_state(hdr.state);
                        let members = dg
                            .members
                            .into_iter()
                            .map(|m| DescribedGroupMember {
                                member_id: m.member_id,
                                group_instance_id: m.group_instance_id,
                                client_id: m.client_id,
                                client_host: m.client_host,
                                metadata: m.subscription_meta.unwrap_or_default(),
                                assignment: m.assignment.unwrap_or_default(),
                            })
                            .collect();
                        results.push(DescribedGroup {
                            error_code: ERR_NONE,
                            group_id: gid.clone(),
                            state: st.as_kafka_str().to_string(),
                            protocol_type: hdr.protocol_type,
                            protocol_name: hdr.protocol_name,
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
                },
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected DescribeGroup reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
        Ok(results)
    }
}
