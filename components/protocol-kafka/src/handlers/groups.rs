use std::collections::HashMap;
use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::cluster::KafkaBrokers;
use broker_core::coordinator::{
    ERR_NONE, ERR_NOT_COORDINATOR, JoinGroupInput, JoinProtocol, LeaveMemberInput,
    OffsetCommitEntry,
};
use broker_core::errors::BrokerError;
use kafka_protocol::messages::describe_groups_response::{
    DescribedGroup as KafkaDescribedGroup, DescribedGroupMember as KafkaDescribedGroupMember,
};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup as KafkaListedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    BrokerId, DescribeGroupsRequest, DescribeGroupsResponse, FindCoordinatorRequest,
    FindCoordinatorResponse, GroupId, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest,
    JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest,
    ListGroupsResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;

use crate::error_codes;

pub async fn handle_find_coordinator(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: FindCoordinatorRequest,
) -> FindCoordinatorResponse {
    // KBC-009: Only Classic Consumer Group coordinator (key_type = 0) is supported in MVP;
    // reject TRANSACTION (1) and SHARE (2) coordinator lookups cleanly.
    if api_version >= 1 && req.key_type != 0 {
        let msg = Some(StrBytes::from_string(format!(
            "unsupported coordinator key_type {} (only GROUP=0 is supported in MVP)",
            req.key_type
        )));
        if api_version >= 4 {
            let coordinators = req
                .coordinator_keys
                .into_iter()
                .map(|key| {
                    Coordinator::default()
                        .with_key(key)
                        .with_node_id(BrokerId(-1))
                        .with_error_code(error_codes::COORDINATOR_NOT_AVAILABLE)
                        .with_error_message(msg.clone())
                })
                .collect();
            return FindCoordinatorResponse::default()
                .with_throttle_time_ms(0)
                .with_coordinators(coordinators);
        }
        return FindCoordinatorResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(error_codes::COORDINATOR_NOT_AVAILABLE)
            .with_error_message(msg)
            .with_node_id(BrokerId(-1));
    }

    let live = super::discovery_nodes(ctx).await;
    find_coordinators(api_version, req, &KafkaBrokers::new(&live))
}

fn find_coordinators(
    api_version: i16,
    req: FindCoordinatorRequest,
    kafka: &KafkaBrokers<'_>,
) -> FindCoordinatorResponse {
    let lookup = |key: &str| match kafka.owner_for_group(key) {
        Some(owner) => (
            BrokerId(owner.broker_id),
            StrBytes::from_string(owner.host.clone()),
            i32::from(owner.kafka_port),
            error_codes::NONE,
        ),
        None => (
            BrokerId(-1),
            StrBytes::default(),
            -1,
            error_codes::COORDINATOR_NOT_AVAILABLE,
        ),
    };
    if api_version >= 4 {
        let coordinators = req
            .coordinator_keys
            .into_iter()
            .map(|key| {
                let (node_id, host, port, code) = lookup(key.as_str());
                Coordinator::default()
                    .with_key(key)
                    .with_node_id(node_id)
                    .with_host(host)
                    .with_port(port)
                    .with_error_code(code)
            })
            .collect();
        return FindCoordinatorResponse::default()
            .with_throttle_time_ms(0)
            .with_coordinators(coordinators);
    }
    let (node_id, host, port, code) = lookup(req.key.as_str());
    let mut resp = FindCoordinatorResponse::default()
        .with_error_code(code)
        .with_node_id(node_id)
        .with_host(host)
        .with_port(port);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_join_group(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    client_id: &str,
    client_host: &str,
    req: JoinGroupRequest,
) -> JoinGroupResponse {
    let input = JoinGroupInput {
        group_id: req.group_id.0.to_string(),
        member_id: req.member_id.to_string(),
        group_instance_id: req.group_instance_id.map(|s| s.to_string()),
        client_id: client_id.to_string(),
        client_host: client_host.to_string(),
        session_timeout_ms: req.session_timeout_ms,
        rebalance_timeout_ms: req.rebalance_timeout_ms,
        protocol_type: req.protocol_type.to_string(),
        protocols: req
            .protocols
            .into_iter()
            .map(|p| JoinProtocol {
                name: p.name.to_string(),
                metadata: p.metadata,
            })
            .collect(),
        require_known_member_id: api_version >= 4,
    };

    let out = match ctx.coordinator.join_group(input).await {
        Ok(o) => o,
        Err(BrokerError::NotCoordinator { .. }) => {
            return build_join_error(api_version, ERR_NOT_COORDINATOR);
        }
        Err(e) => {
            return build_join_error(api_version, error_codes::broker_error_to_kafka_code(&e));
        }
    };

    let members = out
        .members
        .into_iter()
        .map(|m| {
            let mut item = JoinGroupResponseMember::default()
                .with_member_id(StrBytes::from_string(m.member_id))
                .with_metadata(m.metadata);
            if api_version >= 5 {
                item = item.with_group_instance_id(m.group_instance_id.map(StrBytes::from_string));
            }
            item
        })
        .collect();

    let mut resp = JoinGroupResponse::default()
        .with_error_code(out.error_code)
        .with_generation_id(out.generation_id)
        .with_leader(StrBytes::from_string(out.leader_id))
        .with_member_id(StrBytes::from_string(out.member_id))
        .with_members(members);

    if api_version >= 2 {
        resp = resp.with_throttle_time_ms(0);
    }
    if api_version >= 7 {
        resp = resp
            .with_protocol_type(out.protocol_type.map(StrBytes::from_string))
            .with_protocol_name(out.protocol_name.map(StrBytes::from_string));
    } else {
        resp = resp.with_protocol_name(Some(StrBytes::from_string(
            out.protocol_name.unwrap_or_default(),
        )));
    }
    resp
}

fn build_join_error(api_version: i16, error_code: i16) -> JoinGroupResponse {
    let mut resp = JoinGroupResponse::default()
        .with_error_code(error_code)
        .with_generation_id(-1);
    if api_version >= 2 {
        resp = resp.with_throttle_time_ms(0);
    }
    if api_version < 7 {
        resp = resp.with_protocol_name(Some(StrBytes::from_static_str("")));
    }
    resp
}

pub async fn handle_sync_group(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: SyncGroupRequest,
) -> SyncGroupResponse {
    let assignments: HashMap<String, bytes::Bytes> = req
        .assignments
        .into_iter()
        .map(|a| (a.member_id.to_string(), a.assignment))
        .collect();

    let out = match ctx
        .coordinator
        .sync_group(
            req.group_id.0.as_str(),
            req.generation_id,
            req.member_id.as_str(),
            req.group_instance_id.as_ref().map(|s| s.as_str()),
            assignments,
        )
        .await
    {
        Ok(o) => o,
        Err(BrokerError::NotCoordinator { .. }) => {
            let mut r = SyncGroupResponse::default().with_error_code(ERR_NOT_COORDINATOR);
            if api_version >= 1 {
                r = r.with_throttle_time_ms(0);
            }
            return r;
        }
        Err(e) => {
            let mut r = SyncGroupResponse::default()
                .with_error_code(error_codes::broker_error_to_kafka_code(&e));
            if api_version >= 1 {
                r = r.with_throttle_time_ms(0);
            }
            return r;
        }
    };

    let mut resp = SyncGroupResponse::default()
        .with_error_code(out.error_code)
        .with_assignment(out.assignment);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    if api_version >= 5 {
        resp = resp
            .with_protocol_type(out.protocol_type.map(StrBytes::from_string))
            .with_protocol_name(out.protocol_name.map(StrBytes::from_string));
    }
    resp
}

pub async fn handle_heartbeat(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: HeartbeatRequest,
) -> HeartbeatResponse {
    let code = match ctx
        .coordinator
        .heartbeat(
            req.group_id.0.as_str(),
            req.generation_id,
            req.member_id.as_str(),
            req.group_instance_id.as_ref().map(|s| s.as_str()),
        )
        .await
    {
        Ok(c) => c,
        Err(BrokerError::NotCoordinator { .. }) => ERR_NOT_COORDINATOR,
        Err(e) => error_codes::broker_error_to_kafka_code(&e),
    };

    let mut resp = HeartbeatResponse::default().with_error_code(code);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_leave_group(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: LeaveGroupRequest,
) -> LeaveGroupResponse {
    let members_in = if api_version >= 3 {
        req.members
            .into_iter()
            .map(|m| LeaveMemberInput {
                member_id: m.member_id.to_string(),
                group_instance_id: m.group_instance_id.map(|s| s.to_string()),
            })
            .collect()
    } else {
        vec![LeaveMemberInput {
            member_id: req.member_id.to_string(),
            group_instance_id: None,
        }]
    };

    match ctx
        .coordinator
        .leave_group(req.group_id.0.as_str(), members_in)
        .await
    {
        Ok((top_code, member_results)) => {
            let mut resp = LeaveGroupResponse::default();
            if api_version >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            if api_version >= 3 {
                let members = member_results
                    .into_iter()
                    .map(|m| {
                        MemberResponse::default()
                            .with_member_id(StrBytes::from_string(m.member_id))
                            .with_group_instance_id(m.group_instance_id.map(StrBytes::from_string))
                            .with_error_code(m.error_code)
                    })
                    .collect();
                resp = resp.with_error_code(top_code).with_members(members);
            } else {
                let code = member_results
                    .first()
                    .map(|m| m.error_code)
                    .unwrap_or(top_code);
                resp = resp.with_error_code(code);
            }
            resp
        }
        Err(BrokerError::NotCoordinator { .. }) => {
            let mut resp = LeaveGroupResponse::default().with_error_code(ERR_NOT_COORDINATOR);
            if api_version >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
        Err(e) => {
            let mut resp = LeaveGroupResponse::default()
                .with_error_code(error_codes::broker_error_to_kafka_code(&e));
            if api_version >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
    }
}

pub async fn handle_offset_commit(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: OffsetCommitRequest,
) -> OffsetCommitResponse {
    let mut entries = Vec::new();
    let mut layout: Vec<(TopicName, Vec<i32>)> = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let tname = t.name.0.to_string();
        let mut parts = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            parts.push(p.partition_index);
            entries.push(OffsetCommitEntry {
                topic: tname.clone(),
                partition: p.partition_index,
                offset: p.committed_offset,
                leader_epoch: p.committed_leader_epoch,
                metadata: p
                    .committed_metadata
                    .map(|m| m.to_string())
                    .unwrap_or_default(),
            });
        }
        layout.push((t.name, parts));
    }

    let results_map: HashMap<(String, i32), i16> = match ctx
        .coordinator
        .offset_commit(
            req.group_id.0.as_str(),
            req.generation_id_or_member_epoch,
            req.member_id.as_str(),
            req.group_instance_id.as_ref().map(|s| s.as_str()),
            entries,
        )
        .await
    {
        Ok(res) => res.into_iter().map(|(t, p, c)| ((t, p), c)).collect(),
        Err(BrokerError::NotCoordinator { .. }) => {
            let mut m = HashMap::new();
            for (tn, ps) in &layout {
                for &p in ps {
                    m.insert((tn.0.to_string(), p), ERR_NOT_COORDINATOR);
                }
            }
            m
        }
        Err(e) => {
            let code = error_codes::broker_error_to_kafka_code(&e);
            let mut m = HashMap::new();
            for (tn, ps) in &layout {
                for &p in ps {
                    m.insert((tn.0.to_string(), p), code);
                }
            }
            m
        }
    };

    let topics = layout
        .into_iter()
        .map(|(tname, parts)| {
            let partitions = parts
                .into_iter()
                .map(|p| {
                    let code = results_map
                        .get(&(tname.0.to_string(), p))
                        .copied()
                        .unwrap_or(ERR_NONE);
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(p)
                        .with_error_code(code)
                })
                .collect();
            OffsetCommitResponseTopic::default()
                .with_name(tname)
                .with_partitions(partitions)
        })
        .collect();

    let mut resp = OffsetCommitResponse::default().with_topics(topics);
    if api_version >= 3 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_offset_fetch(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: OffsetFetchRequest,
) -> OffsetFetchResponse {
    if api_version >= 8 {
        let mut resp_groups = Vec::with_capacity(req.groups.len());
        for g in req.groups {
            let requested = g.topics.map(|ts| {
                ts.into_iter()
                    .map(|t| (t.name.0.to_string(), t.partition_indexes))
                    .collect()
            });
            match ctx
                .coordinator
                .offset_fetch(g.group_id.0.as_str(), requested)
                .await
            {
                Ok(fetched) => {
                    let mut by_topic: HashMap<String, Vec<OffsetFetchResponsePartitions>> =
                        HashMap::new();
                    for f in fetched {
                        by_topic.entry(f.topic).or_default().push(
                            OffsetFetchResponsePartitions::default()
                                .with_partition_index(f.partition)
                                .with_committed_offset(f.offset)
                                .with_committed_leader_epoch(f.leader_epoch)
                                .with_metadata(f.metadata.map(StrBytes::from_string))
                                .with_error_code(error_codes::NONE),
                        );
                    }
                    let topics = by_topic
                        .into_iter()
                        .map(|(name, partitions)| {
                            OffsetFetchResponseTopics::default()
                                .with_name(TopicName(StrBytes::from_string(name)))
                                .with_partitions(partitions)
                        })
                        .collect();
                    resp_groups.push(
                        OffsetFetchResponseGroup::default()
                            .with_group_id(g.group_id)
                            .with_topics(topics)
                            .with_error_code(error_codes::NONE),
                    );
                }
                Err(BrokerError::NotCoordinator { .. }) => {
                    resp_groups.push(
                        OffsetFetchResponseGroup::default()
                            .with_group_id(g.group_id)
                            .with_error_code(ERR_NOT_COORDINATOR),
                    );
                }
                Err(e) => {
                    resp_groups.push(
                        OffsetFetchResponseGroup::default()
                            .with_group_id(g.group_id)
                            .with_error_code(error_codes::broker_error_to_kafka_code(&e)),
                    );
                }
            }
        }
        return OffsetFetchResponse::default()
            .with_throttle_time_ms(0)
            .with_groups(resp_groups);
    }

    let requested = req.topics.map(|ts| {
        ts.into_iter()
            .map(|t| (t.name.0.to_string(), t.partition_indexes))
            .collect()
    });
    match ctx
        .coordinator
        .offset_fetch(req.group_id.0.as_str(), requested)
        .await
    {
        Ok(fetched) => {
            let mut by_topic: HashMap<String, Vec<OffsetFetchResponsePartition>> = HashMap::new();
            for f in fetched {
                let mut part = OffsetFetchResponsePartition::default()
                    .with_partition_index(f.partition)
                    .with_committed_offset(f.offset)
                    .with_metadata(f.metadata.map(StrBytes::from_string))
                    .with_error_code(error_codes::NONE);
                if api_version >= 5 {
                    part = part.with_committed_leader_epoch(f.leader_epoch);
                }
                by_topic.entry(f.topic).or_default().push(part);
            }
            let topics = by_topic
                .into_iter()
                .map(|(name, partitions)| {
                    OffsetFetchResponseTopic::default()
                        .with_name(TopicName(StrBytes::from_string(name)))
                        .with_partitions(partitions)
                })
                .collect();
            let mut resp = OffsetFetchResponse::default().with_topics(topics);
            if api_version >= 2 {
                resp = resp.with_error_code(error_codes::NONE);
            }
            if api_version >= 3 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
        Err(BrokerError::NotCoordinator { .. }) => {
            let mut resp = OffsetFetchResponse::default();
            if api_version >= 2 {
                resp = resp.with_error_code(ERR_NOT_COORDINATOR);
            }
            if api_version >= 3 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
        Err(e) => {
            let mut resp = OffsetFetchResponse::default();
            if api_version >= 2 {
                resp = resp.with_error_code(error_codes::broker_error_to_kafka_code(&e));
            }
            if api_version >= 3 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
    }
}

pub async fn handle_describe_groups(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: DescribeGroupsRequest,
) -> DescribeGroupsResponse {
    let gids: Vec<String> = req.groups.iter().map(|g| g.0.to_string()).collect();
    let described = match ctx.coordinator.describe_groups(&gids).await {
        Ok(list) => list,
        Err(err) => {
            let code = if err.to_string().contains("integrity")
                || err.to_string().contains("missing/closed")
            {
                crate::error_codes::UNKNOWN_SERVER_ERROR
            } else {
                crate::error_codes::COORDINATOR_NOT_AVAILABLE
            };
            gids.into_iter()
                .map(|gid| broker_core::coordinator::DescribedGroup {
                    error_code: code,
                    group_id: gid,
                    state: "Dead".to_string(),
                    protocol_type: String::new(),
                    protocol_name: String::new(),
                    members: Vec::new(),
                })
                .collect()
        }
    };

    let groups = described
        .into_iter()
        .map(|g| {
            let members = g
                .members
                .into_iter()
                .map(|m| {
                    let mut item = KafkaDescribedGroupMember::default()
                        .with_member_id(StrBytes::from_string(m.member_id))
                        .with_client_id(StrBytes::from_string(m.client_id))
                        .with_client_host(StrBytes::from_string(m.client_host))
                        .with_member_metadata(m.metadata)
                        .with_member_assignment(m.assignment);
                    if api_version >= 4 {
                        item = item
                            .with_group_instance_id(m.group_instance_id.map(StrBytes::from_string));
                    }
                    item
                })
                .collect();
            let mut item = KafkaDescribedGroup::default()
                .with_error_code(g.error_code)
                .with_group_id(GroupId(StrBytes::from_string(g.group_id)))
                .with_group_state(StrBytes::from_string(g.state))
                .with_protocol_type(StrBytes::from_string(g.protocol_type))
                .with_protocol_data(StrBytes::from_string(g.protocol_name))
                .with_members(members);
            if api_version >= 3 {
                item = item.with_authorized_operations(-2147483648);
            }
            item
        })
        .collect();

    let mut resp = DescribeGroupsResponse::default().with_groups(groups);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_list_groups(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: ListGroupsRequest,
) -> ListGroupsResponse {
    let filter: Vec<String> = req.states_filter.iter().map(|s| s.to_string()).collect();
    match ctx.coordinator.list_groups(&filter).await {
        Ok(list) => {
            let groups = list
                .into_iter()
                .map(|g| {
                    let mut item = KafkaListedGroup::default()
                        .with_group_id(GroupId(StrBytes::from_string(g.group_id)))
                        .with_protocol_type(StrBytes::from_string(g.protocol_type));
                    if api_version >= 4 {
                        item = item.with_group_state(StrBytes::from_string(g.group_state));
                    }
                    if api_version >= 5 {
                        item = item.with_group_type(StrBytes::from_static_str("classic"));
                    }
                    item
                })
                .collect();
            let mut resp = ListGroupsResponse::default()
                .with_error_code(error_codes::NONE)
                .with_groups(groups);
            if api_version >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
        Err(e) => {
            let mut resp = ListGroupsResponse::default()
                .with_error_code(error_codes::broker_error_to_kafka_code(&e));
            if api_version >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn find_coordinator_without_candidates_reports_unavailable_for_each_key() {
        let kafka = KafkaBrokers::new(&[]);
        let keys = vec![
            StrBytes::from_static_str("first"),
            StrBytes::from_static_str("second"),
        ];
        let single = FindCoordinatorRequest::default().with_key(keys[0].clone());
        let response = find_coordinators(3, single, &kafka);
        assert_eq!(response.error_code, error_codes::COORDINATOR_NOT_AVAILABLE);
        assert_eq!(response.node_id, BrokerId(-1));
        assert_eq!(response.port, -1);

        let batch = FindCoordinatorRequest::default().with_coordinator_keys(keys.clone());
        let response = find_coordinators(4, batch, &kafka);
        assert_eq!(response.coordinators.len(), keys.len());
        for (coordinator, key) in response.coordinators.iter().zip(keys) {
            assert_eq!(coordinator.key, key);
            assert_eq!(
                coordinator.error_code,
                error_codes::COORDINATOR_NOT_AVAILABLE
            );
            assert_eq!(coordinator.node_id, BrokerId(-1));
            assert_eq!(coordinator.port, -1);
        }
    }
}
