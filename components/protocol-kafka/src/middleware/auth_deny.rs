//! Typed Kafka error-response builders used by `AuthnLayer` and `AuthzLayer` when short-circuiting
//! or merging partial per-resource authorization denials (`29`, `30`, `31`, `58`).

use kafka_protocol::messages::alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::create_topics_response::CreatableTopicResult;
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_configs_response::DescribeConfigsResult;
use kafka_protocol::messages::describe_groups_response::DescribedGroup;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse as IncAlterResp;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::MetadataResponseTopic;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::OffsetFetchResponseGroup;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    AlterConfigsResponse, CreateTopicsResponse, DeleteTopicsResponse, DescribeConfigsResponse,
    DescribeGroupsResponse, FetchResponse, FindCoordinatorResponse, HeartbeatResponse,
    IncrementalAlterConfigsResponse, InitProducerIdResponse, JoinGroupResponse, LeaveGroupResponse,
    ListGroupsResponse, ListOffsetsResponse, MetadataResponse, OffsetCommitResponse,
    OffsetFetchResponse, ProduceResponse, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;

use crate::envelope::{KafkaRequest, KafkaRequestBody, KafkaResponse, KafkaResponseBody};
use crate::error_codes;

fn deny_message(code: i16) -> StrBytes {
    match code {
        error_codes::SASL_AUTHENTICATION_FAILED => {
            StrBytes::from_static_str("authentication failed")
        }
        error_codes::TOPIC_AUTHORIZATION_FAILED => {
            StrBytes::from_static_str("topic authorization failed")
        }
        error_codes::GROUP_AUTHORIZATION_FAILED => {
            StrBytes::from_static_str("group authorization failed")
        }
        error_codes::CLUSTER_AUTHORIZATION_FAILED => {
            StrBytes::from_static_str("cluster authorization failed")
        }
        _ => StrBytes::from_static_str("authorization failed"),
    }
}

pub(super) fn denied_produce_topic(
    topic: &kafka_protocol::messages::produce_request::TopicProduceData,
    api_version: i16,
    code: i16,
) -> TopicProduceResponse {
    let parts = topic
        .partition_data
        .iter()
        .map(|p| {
            let mut pr = PartitionProduceResponse::default()
                .with_index(p.index)
                .with_error_code(code)
                .with_base_offset(-1)
                .with_log_append_time_ms(-1);
            if api_version >= 5 {
                pr = pr.with_log_start_offset(-1);
            }
            if api_version >= 8 {
                pr = pr.with_error_message(Some(deny_message(code)));
            }
            pr
        })
        .collect();
    TopicProduceResponse::default()
        .with_name(topic.name.clone())
        .with_partition_responses(parts)
}

pub(super) fn denied_fetch_topic(
    topic: &kafka_protocol::messages::fetch_request::FetchTopic,
    api_version: i16,
    code: i16,
) -> FetchableTopicResponse {
    let parts = topic
        .partitions
        .iter()
        .map(|p| {
            let mut pd = PartitionData::default()
                .with_partition_index(p.partition)
                .with_error_code(code)
                .with_high_watermark(-1)
                .with_last_stable_offset(-1)
                .with_records(None);
            if api_version >= 5 {
                pd = pd.with_log_start_offset(-1);
            }
            pd
        })
        .collect();
    let mut tr = FetchableTopicResponse::default().with_partitions(parts);
    if api_version >= 13 {
        tr = tr.with_topic_id(topic.topic_id);
    } else {
        tr = tr.with_topic(topic.topic.clone());
    }
    tr
}

pub(super) fn denied_list_offsets_topic(
    topic: &kafka_protocol::messages::list_offsets_request::ListOffsetsTopic,
    code: i16,
) -> ListOffsetsTopicResponse {
    let parts = topic
        .partitions
        .iter()
        .map(|p| {
            ListOffsetsPartitionResponse::default()
                .with_partition_index(p.partition_index)
                .with_error_code(code)
                .with_timestamp(-1)
                .with_offset(-1)
                .with_leader_epoch(-1)
        })
        .collect();
    ListOffsetsTopicResponse::default()
        .with_name(topic.name.clone())
        .with_partitions(parts)
}

pub(super) fn denied_metadata_topic(
    topic: &kafka_protocol::messages::metadata_request::MetadataRequestTopic,
    api_version: i16,
    code: i16,
) -> MetadataResponseTopic {
    let mut t = MetadataResponseTopic::default()
        .with_error_code(code)
        .with_name(topic.name.clone());
    if api_version >= 10 {
        t = t.with_topic_id(topic.topic_id);
    }
    t
}

pub(super) fn denied_create_topic(name: TopicName, code: i16) -> CreatableTopicResult {
    CreatableTopicResult::default()
        .with_name(name)
        .with_error_code(code)
        .with_error_message(Some(deny_message(code)))
}

pub(super) fn denied_delete_topic(
    name: Option<TopicName>,
    topic_id: uuid::Uuid,
    api_version: i16,
    code: i16,
) -> DeletableTopicResult {
    let mut r = DeletableTopicResult::default()
        .with_name(name)
        .with_error_code(code);
    if api_version >= 5 {
        r = r.with_error_message(Some(deny_message(code)));
    }
    if api_version >= 6 {
        r = r.with_topic_id(topic_id);
    }
    r
}

pub(super) fn denied_describe_config(
    resource_type: i8,
    resource_name: StrBytes,
    code: i16,
) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .with_error_code(code)
        .with_error_message(Some(deny_message(code)))
        .with_resource_type(resource_type)
        .with_resource_name(resource_name)
}

pub(super) fn denied_alter_config(
    resource_type: i8,
    resource_name: StrBytes,
    code: i16,
) -> AlterConfigsResourceResponse {
    AlterConfigsResourceResponse::default()
        .with_error_code(code)
        .with_error_message(Some(deny_message(code)))
        .with_resource_type(resource_type)
        .with_resource_name(resource_name)
}

pub(super) fn denied_inc_alter_config(
    resource_type: i8,
    resource_name: StrBytes,
    code: i16,
) -> IncAlterResp {
    IncAlterResp::default()
        .with_error_code(code)
        .with_error_message(Some(deny_message(code)))
        .with_resource_type(resource_type)
        .with_resource_name(resource_name)
}

pub(super) fn denied_offset_commit_topic(
    topic: &kafka_protocol::messages::offset_commit_request::OffsetCommitRequestTopic,
    code: i16,
) -> OffsetCommitResponseTopic {
    let parts = topic
        .partitions
        .iter()
        .map(|p| {
            OffsetCommitResponsePartition::default()
                .with_partition_index(p.partition_index)
                .with_error_code(code)
        })
        .collect();
    OffsetCommitResponseTopic::default()
        .with_name(topic.name.clone())
        .with_partitions(parts)
}

pub(super) fn denied_offset_fetch_group(
    group_id: kafka_protocol::messages::GroupId,
    code: i16,
) -> OffsetFetchResponseGroup {
    OffsetFetchResponseGroup::default()
        .with_group_id(group_id)
        .with_error_code(code)
}

pub(super) fn denied_describe_group(
    group_id: kafka_protocol::messages::GroupId,
    api_version: i16,
    code: i16,
) -> DescribedGroup {
    let mut dg = DescribedGroup::default()
        .with_error_code(code)
        .with_group_id(group_id)
        .with_group_state(StrBytes::from_static_str("Dead"));
    if api_version >= 3 {
        dg = dg.with_authorized_operations(-2147483648);
    }
    dg
}

/// Build a complete typed error response denying an entire [`KafkaRequest`] with `code`.
pub(super) fn deny_entire_request(req: &KafkaRequest, code: i16) -> KafkaResponse {
    let v = req.api_version;
    let body = match &req.body {
        KafkaRequestBody::ApiVersions => KafkaResponseBody::ApiVersions(
            kafka_protocol::messages::ApiVersionsResponse::default().with_error_code(code),
        ),
        KafkaRequestBody::InitProducerId(_) => KafkaResponseBody::InitProducerId(
            InitProducerIdResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code)
                .with_producer_id(kafka_protocol::messages::ProducerId(-1))
                .with_producer_epoch(-1),
        ),
        KafkaRequestBody::Produce(r) => {
            if r.acks == 0 {
                return KafkaResponse::none(req);
            }
            let responses = r
                .topic_data
                .iter()
                .map(|t| denied_produce_topic(t, v, code))
                .collect();
            KafkaResponseBody::Produce(
                ProduceResponse::default()
                    .with_throttle_time_ms(0)
                    .with_responses(responses),
            )
        }
        KafkaRequestBody::Fetch(r) => {
            let responses = r
                .topics
                .iter()
                .map(|t| denied_fetch_topic(t, v, code))
                .collect();
            let mut resp = FetchResponse::default()
                .with_throttle_time_ms(0)
                .with_responses(responses);
            if v >= 7 {
                resp = resp.with_error_code(code).with_session_id(0);
            }
            KafkaResponseBody::Fetch(resp)
        }
        KafkaRequestBody::ListOffsets(r) => {
            let topics = r
                .topics
                .iter()
                .map(|t| denied_list_offsets_topic(t, code))
                .collect();
            KafkaResponseBody::ListOffsets(
                ListOffsetsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_topics(topics),
            )
        }
        KafkaRequestBody::Metadata(r) => {
            let topics = r
                .topics
                .as_ref()
                .map(|ts| {
                    ts.iter()
                        .map(|t| denied_metadata_topic(t, v, code))
                        .collect()
                })
                .unwrap_or_default();
            KafkaResponseBody::Metadata(
                MetadataResponse::default()
                    .with_throttle_time_ms(0)
                    .with_topics(topics),
            )
        }
        KafkaRequestBody::CreateTopics(r) => {
            let topics = r
                .topics
                .iter()
                .map(|t| denied_create_topic(t.name.clone(), code))
                .collect();
            KafkaResponseBody::CreateTopics(
                CreateTopicsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_topics(topics),
            )
        }
        KafkaRequestBody::DeleteTopics(r) => {
            let responses = if v >= 6 && !r.topics.is_empty() {
                r.topics
                    .iter()
                    .map(|t| denied_delete_topic(t.name.clone(), t.topic_id, v, code))
                    .collect()
            } else {
                r.topic_names
                    .iter()
                    .map(|n| denied_delete_topic(Some(n.clone()), uuid::Uuid::nil(), v, code))
                    .collect()
            };
            KafkaResponseBody::DeleteTopics(
                DeleteTopicsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_responses(responses),
            )
        }
        KafkaRequestBody::DescribeConfigs(r) => {
            let results = r
                .resources
                .iter()
                .map(|res| {
                    denied_describe_config(res.resource_type, res.resource_name.clone(), code)
                })
                .collect();
            KafkaResponseBody::DescribeConfigs(
                DescribeConfigsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_results(results),
            )
        }
        KafkaRequestBody::AlterConfigs(r) => {
            let responses = r
                .resources
                .iter()
                .map(|res| denied_alter_config(res.resource_type, res.resource_name.clone(), code))
                .collect();
            KafkaResponseBody::AlterConfigs(
                AlterConfigsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_responses(responses),
            )
        }
        KafkaRequestBody::IncrementalAlterConfigs(r) => {
            let responses = r
                .resources
                .iter()
                .map(|res| {
                    denied_inc_alter_config(res.resource_type, res.resource_name.clone(), code)
                })
                .collect();
            KafkaResponseBody::IncrementalAlterConfigs(
                IncrementalAlterConfigsResponse::default()
                    .with_throttle_time_ms(0)
                    .with_responses(responses),
            )
        }
        KafkaRequestBody::FindCoordinator(r) => {
            if v >= 4 {
                let coords = r
                    .coordinator_keys
                    .iter()
                    .map(|k| {
                        Coordinator::default()
                            .with_key(k.clone())
                            .with_error_code(code)
                            .with_error_message(Some(deny_message(code)))
                            .with_node_id(kafka_protocol::messages::BrokerId(-1))
                            .with_port(-1)
                    })
                    .collect();
                KafkaResponseBody::FindCoordinator(
                    FindCoordinatorResponse::default()
                        .with_throttle_time_ms(0)
                        .with_coordinators(coords),
                )
            } else {
                let mut resp = FindCoordinatorResponse::default()
                    .with_throttle_time_ms(0)
                    .with_error_code(code)
                    .with_node_id(kafka_protocol::messages::BrokerId(-1))
                    .with_port(-1);
                if v >= 1 {
                    resp = resp.with_error_message(Some(deny_message(code)));
                }
                KafkaResponseBody::FindCoordinator(resp)
            }
        }
        KafkaRequestBody::JoinGroup(_) => KafkaResponseBody::JoinGroup(
            JoinGroupResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code)
                .with_generation_id(-1),
        ),
        KafkaRequestBody::SyncGroup(_) => KafkaResponseBody::SyncGroup(
            SyncGroupResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code),
        ),
        KafkaRequestBody::Heartbeat(_) => KafkaResponseBody::Heartbeat(
            HeartbeatResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code),
        ),
        KafkaRequestBody::LeaveGroup(_) => KafkaResponseBody::LeaveGroup(
            LeaveGroupResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code),
        ),
        KafkaRequestBody::OffsetCommit(r) => {
            let topics = r
                .topics
                .iter()
                .map(|t| denied_offset_commit_topic(t, code))
                .collect();
            KafkaResponseBody::OffsetCommit(
                OffsetCommitResponse::default()
                    .with_throttle_time_ms(0)
                    .with_topics(topics),
            )
        }
        KafkaRequestBody::OffsetFetch(r) => {
            if v >= 8 {
                let groups = r
                    .groups
                    .iter()
                    .map(|g| denied_offset_fetch_group(g.group_id.clone(), code))
                    .collect();
                KafkaResponseBody::OffsetFetch(
                    OffsetFetchResponse::default()
                        .with_throttle_time_ms(0)
                        .with_groups(groups),
                )
            } else {
                KafkaResponseBody::OffsetFetch(
                    OffsetFetchResponse::default()
                        .with_throttle_time_ms(0)
                        .with_error_code(code),
                )
            }
        }
        KafkaRequestBody::DescribeGroups(r) => {
            let groups = r
                .groups
                .iter()
                .map(|g| denied_describe_group(g.clone(), v, code))
                .collect();
            let mut resp = DescribeGroupsResponse::default().with_groups(groups);
            if v >= 1 {
                resp = resp.with_throttle_time_ms(0);
            }
            KafkaResponseBody::DescribeGroups(resp)
        }
        KafkaRequestBody::ListGroups(_) => KafkaResponseBody::ListGroups(
            ListGroupsResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code),
        ),
    };
    KafkaResponse::from_body(req, body)
}
