use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::catalog::CreateTopicSpec;
use common::types::TimestampType;
use kafka_protocol::messages::create_topics_response::{
    CreatableTopicConfigs, CreatableTopicResult,
};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult,
};
use kafka_protocol::messages::{
    CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeConfigsRequest, DescribeConfigsResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use uuid::Uuid;

use crate::error_codes;

const RESOURCE_TYPE_TOPIC: i8 = 2;
const RESOURCE_TYPE_BROKER: i8 = 4;

pub async fn handle_create_topics(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: CreateTopicsRequest,
) -> CreateTopicsResponse {
    let mut results = Vec::with_capacity(req.topics.len());

    for topic in req.topics {
        let name = topic.name.0.to_string();
        let num_partitions = if topic.num_partitions == -1 {
            ctx.config.default_num_partitions.max(1)
        } else {
            topic.num_partitions
        };
        let replication_factor = if topic.replication_factor == -1 {
            ctx.config.default_replication_factor.max(1) as i16
        } else {
            topic.replication_factor
        };

        let mut timestamp_type = ctx.config.default_timestamp_type_enum();
        let mut retention_ms = ctx.config.default_retention_ms;
        let mut max_message_bytes = ctx.config.max_message_bytes;
        let mut config_error: Option<(i16, String)> = None;

        for cfg in &topic.configs {
            let key = cfg.name.as_str();
            let val = cfg.value.as_ref().map(|v| v.as_str()).unwrap_or("");
            match key {
                "message.timestamp.type" => match val {
                    "CreateTime" => timestamp_type = TimestampType::CreateTime,
                    "LogAppendTime" => timestamp_type = TimestampType::LogAppendTime,
                    other => {
                        config_error = Some((
                            error_codes::INVALID_CONFIG,
                            format!("invalid message.timestamp.type '{other}'"),
                        ));
                        break;
                    }
                },
                "retention.ms" => match val.parse::<i64>() {
                    Ok(v) if v == -1 || v == ctx.config.default_retention_ms => retention_ms = v,
                    Ok(v) => {
                        config_error = Some((
                            error_codes::INVALID_CONFIG,
                            format!(
                                "custom per-topic retention.ms={v} is not supported in MVP (use -1 or cluster default {}; retention is governed by LakeStream metadata_retention_secs and S3 lifecycle)",
                                ctx.config.default_retention_ms
                            ),
                        ));
                        break;
                    }
                    Err(_) => {
                        config_error = Some((
                            error_codes::INVALID_CONFIG,
                            format!("invalid retention.ms '{val}'"),
                        ));
                        break;
                    }
                },
                "max.message.bytes" => match val.parse::<i32>() {
                    Ok(v) if v >= 64 => max_message_bytes = v,
                    _ => {
                        config_error = Some((
                            error_codes::INVALID_CONFIG,
                            format!("invalid max.message.bytes '{val}'"),
                        ));
                        break;
                    }
                },
                "cleanup.policy" if val != "delete" => {
                    config_error = Some((
                        error_codes::INVALID_CONFIG,
                        format!(
                            "cleanup.policy='{val}' is not supported in MVP (only 'delete' is supported)"
                        ),
                    ));
                    break;
                }
                _ => {}
            }
        }

        if let Some((code, msg)) = config_error {
            let mut r = CreatableTopicResult::default()
                .with_name(TopicName(StrBytes::from_string(name)))
                .with_error_code(code)
                .with_error_message(Some(StrBytes::from_string(msg)));
            if api_version >= 5 {
                r = r
                    .with_num_partitions(-1)
                    .with_replication_factor(-1)
                    .with_configs(None);
            }
            results.push(r);
            continue;
        }

        if num_partitions <= 0 {
            let mut r = CreatableTopicResult::default()
                .with_name(TopicName(StrBytes::from_string(name)))
                .with_error_code(error_codes::INVALID_PARTITIONS)
                .with_error_message(Some(StrBytes::from_static_str(
                    "num_partitions must be >= 1",
                )));
            if api_version >= 5 {
                r = r
                    .with_num_partitions(-1)
                    .with_replication_factor(-1)
                    .with_configs(None);
            }
            results.push(r);
            continue;
        }
        if replication_factor <= 0 {
            let mut r = CreatableTopicResult::default()
                .with_name(TopicName(StrBytes::from_string(name)))
                .with_error_code(error_codes::INVALID_REPLICATION_FACTOR)
                .with_error_message(Some(StrBytes::from_static_str(
                    "replication_factor must be >= 1",
                )));
            if api_version >= 5 {
                r = r
                    .with_num_partitions(-1)
                    .with_replication_factor(-1)
                    .with_configs(None);
            }
            results.push(r);
            continue;
        }

        let spec = CreateTopicSpec {
            name: name.clone(),
            num_partitions,
            replication_factor,
            storage_class: ctx.config.default_storage_class_enum(),
            timestamp_type,
            retention_ms,
            max_message_bytes,
            validate_only: req.validate_only,
        };

        match ctx.catalog.create_topic(spec).await {
            Ok(info) => {
                let mut r = CreatableTopicResult::default()
                    .with_name(TopicName(StrBytes::from_string(info.name.clone())))
                    .with_error_code(error_codes::NONE)
                    .with_error_message(None);
                if api_version >= 7 {
                    r = r.with_topic_id(info.topic_id);
                }
                if api_version >= 5 {
                    let ts_str = match info.timestamp_type {
                        TimestampType::CreateTime => "CreateTime",
                        TimestampType::LogAppendTime => "LogAppendTime",
                    };
                    let cfgs = vec![
                        CreatableTopicConfigs::default()
                            .with_name(StrBytes::from_static_str("cleanup.policy"))
                            .with_value(Some(StrBytes::from_static_str("delete")))
                            .with_config_source(5),
                        CreatableTopicConfigs::default()
                            .with_name(StrBytes::from_static_str("message.timestamp.type"))
                            .with_value(Some(StrBytes::from_static_str(ts_str)))
                            .with_config_source(5),
                        CreatableTopicConfigs::default()
                            .with_name(StrBytes::from_static_str("retention.ms"))
                            .with_value(Some(StrBytes::from_string(info.retention_ms.to_string())))
                            .with_config_source(5),
                        CreatableTopicConfigs::default()
                            .with_name(StrBytes::from_static_str("max.message.bytes"))
                            .with_value(Some(StrBytes::from_string(
                                info.max_message_bytes.to_string(),
                            )))
                            .with_config_source(5),
                    ];
                    r = r
                        .with_num_partitions(info.num_partitions)
                        .with_replication_factor(info.replication_factor)
                        .with_configs(Some(cfgs));
                }
                results.push(r);
            }
            Err(e) => {
                let mut r = CreatableTopicResult::default()
                    .with_name(TopicName(StrBytes::from_string(name)))
                    .with_error_code(error_codes::broker_error_to_kafka_code(&e))
                    .with_error_message(Some(StrBytes::from_string(e.to_string())));
                if api_version >= 5 {
                    r = r
                        .with_num_partitions(-1)
                        .with_replication_factor(-1)
                        .with_configs(None);
                }
                results.push(r);
            }
        }
    }

    let mut resp = CreateTopicsResponse::default().with_topics(results);
    if api_version >= 2 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_delete_topics(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: DeleteTopicsRequest,
) -> DeleteTopicsResponse {
    let mut responses = Vec::new();

    if api_version >= 6 {
        for state in req.topics {
            let outcome = if let Some(ref name) = state.name {
                ctx.catalog.delete_topic_by_name(name.0.as_str()).await
            } else if state.topic_id != Uuid::nil() {
                ctx.catalog.delete_topic_by_id(state.topic_id).await
            } else {
                Err(broker_core::errors::InvalidTopicSnafu {
                    message: "DeleteTopics requires topic name or topic_id",
                }
                .build())
            };

            match outcome {
                Ok(info) => {
                    for pm in &info.partitions {
                        ctx.log_manager.evict_stream(pm.stream_id);
                    }
                    responses.push(
                        DeletableTopicResult::default()
                            .with_name(Some(TopicName(StrBytes::from_string(info.name.clone()))))
                            .with_topic_id(info.topic_id)
                            .with_error_code(error_codes::NONE),
                    );
                }
                Err(e) => {
                    responses.push(
                        DeletableTopicResult::default()
                            .with_name(state.name)
                            .with_topic_id(state.topic_id)
                            .with_error_code(error_codes::broker_error_to_kafka_code(&e))
                            .with_error_message(Some(StrBytes::from_string(e.to_string()))),
                    );
                }
            }
        }
    } else {
        for name in req.topic_names {
            match ctx.catalog.delete_topic_by_name(name.0.as_str()).await {
                Ok(info) => {
                    for pm in &info.partitions {
                        ctx.log_manager.evict_stream(pm.stream_id);
                    }
                    responses.push(
                        DeletableTopicResult::default()
                            .with_name(Some(name))
                            .with_error_code(error_codes::NONE),
                    );
                }
                Err(e) => {
                    let mut r = DeletableTopicResult::default()
                        .with_name(Some(name))
                        .with_error_code(error_codes::broker_error_to_kafka_code(&e));
                    if api_version >= 5 {
                        r = r.with_error_message(Some(StrBytes::from_string(e.to_string())));
                    }
                    responses.push(r);
                }
            }
        }
    }

    let mut resp = DeleteTopicsResponse::default().with_responses(responses);
    if api_version >= 1 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

pub async fn handle_describe_configs(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: DescribeConfigsRequest,
) -> DescribeConfigsResponse {
    let mut results = Vec::with_capacity(req.resources.len());

    for resource in req.resources {
        let name = resource.resource_name.to_string();
        let filter = resource.configuration_keys;

        match resource.resource_type {
            RESOURCE_TYPE_TOPIC => match ctx.catalog.get_topic_fresh(&name).await {
                Ok(Some(info)) => {
                    let ts_str = match info.timestamp_type {
                        TimestampType::CreateTime => "CreateTime",
                        TimestampType::LogAppendTime => "LogAppendTime",
                    };
                    let entries = vec![
                        ("cleanup.policy", "delete".to_string(), true),
                        ("message.timestamp.type", ts_str.to_string(), false),
                        ("retention.ms", info.retention_ms.to_string(), true),
                        (
                            "max.message.bytes",
                            info.max_message_bytes.to_string(),
                            false,
                        ),
                    ];
                    let configs = build_config_entries(entries, filter.as_deref(), api_version);
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(error_codes::NONE)
                            .with_resource_type(RESOURCE_TYPE_TOPIC)
                            .with_resource_name(StrBytes::from_string(name))
                            .with_configs(configs),
                    );
                }
                Ok(None) => {
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(error_codes::UNKNOWN_TOPIC_OR_PARTITION)
                            .with_error_message(Some(StrBytes::from_string(format!(
                                "unknown topic '{name}'"
                            ))))
                            .with_resource_type(RESOURCE_TYPE_TOPIC)
                            .with_resource_name(StrBytes::from_string(name)),
                    );
                }
                Err(e) => {
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(error_codes::broker_error_to_kafka_code(&e))
                            .with_error_message(Some(StrBytes::from_string(e.to_string())))
                            .with_resource_type(RESOURCE_TYPE_TOPIC)
                            .with_resource_name(StrBytes::from_string(name)),
                    );
                }
            },
            RESOURCE_TYPE_BROKER => {
                let entries = vec![
                    (
                        "auto.create.topics.enable",
                        ctx.config.auto_create_topics_enable.to_string(),
                        true,
                    ),
                    (
                        "num.partitions",
                        ctx.config.default_num_partitions.to_string(),
                        true,
                    ),
                    (
                        "default.replication.factor",
                        ctx.config.default_replication_factor.to_string(),
                        true,
                    ),
                    (
                        "log.retention.ms",
                        ctx.config.default_retention_ms.to_string(),
                        true,
                    ),
                    (
                        "message.max.bytes",
                        ctx.config.max_message_bytes.to_string(),
                        true,
                    ),
                ];
                let configs = build_config_entries(entries, filter.as_deref(), api_version);
                results.push(
                    DescribeConfigsResult::default()
                        .with_error_code(error_codes::NONE)
                        .with_resource_type(RESOURCE_TYPE_BROKER)
                        .with_resource_name(StrBytes::from_string(name))
                        .with_configs(configs),
                );
            }
            other => {
                results.push(
                    DescribeConfigsResult::default()
                        .with_error_code(error_codes::INVALID_REQUEST)
                        .with_error_message(Some(StrBytes::from_string(format!(
                            "unsupported resource_type {other}"
                        ))))
                        .with_resource_type(other)
                        .with_resource_name(StrBytes::from_string(name)),
                );
            }
        }
    }

    DescribeConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

fn build_config_entries(
    entries: Vec<(&'static str, String, bool)>,
    filter: Option<&[StrBytes]>,
    api_version: i16,
) -> Vec<DescribeConfigsResourceResult> {
    entries
        .into_iter()
        .filter(|(k, _, _)| {
            filter
                .map(|keys| keys.iter().any(|fk| fk.as_str() == *k))
                .unwrap_or(true)
        })
        .map(|(k, v, read_only)| {
            let mut item = DescribeConfigsResourceResult::default()
                .with_name(StrBytes::from_static_str(k))
                .with_value(Some(StrBytes::from_string(v)))
                .with_read_only(read_only)
                .with_is_sensitive(false);
            if api_version >= 1 {
                item = item.with_config_source(5); // DEFAULT_CONFIG
            }
            if api_version >= 3 {
                item = item.with_config_type(2); // STRING
            }
            item
        })
        .collect()
}
