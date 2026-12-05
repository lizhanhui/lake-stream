use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::catalog::TopicInfo;
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::{BrokerId, MetadataRequest, MetadataResponse, TopicName};
use kafka_protocol::protocol::StrBytes;
use uuid::Uuid;

use crate::error_codes;

pub async fn handle_metadata(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: MetadataRequest,
) -> MetadataResponse {
    // Refresh broker topology on Metadata requests so clients quickly observe cluster changes.
    let brokers_list = match ctx.registry.refresh_now().await {
        Ok(b) => b,
        Err(_) => ctx.registry.live_brokers(),
    };

    let vip_mode = ctx
        .config
        .advertise_vip
        .as_deref()
        .filter(|s| !s.is_empty());

    let (brokers, replica_ids, controller_id) = if let Some(vip_host) = vip_mode {
        let vip_port = ctx
            .config
            .advertise_vip_port
            .unwrap_or(ctx.registry.local().kafka_port);
        let mut item = MetadataResponseBroker::default()
            .with_node_id(BrokerId(1))
            .with_host(StrBytes::from_string(vip_host.to_string()))
            .with_port(vip_port as i32);
        if api_version >= 1 && !ctx.registry.local().rack.is_empty() {
            item = item.with_rack(Some(StrBytes::from_string(
                ctx.registry.local().rack.clone(),
            )));
        }
        (vec![item], vec![BrokerId(1)], 1)
    } else {
        let brokers: Vec<MetadataResponseBroker> = brokers_list
            .iter()
            .map(|b| {
                let mut item = MetadataResponseBroker::default()
                    .with_node_id(BrokerId(b.broker_id))
                    .with_host(StrBytes::from_string(b.host.clone()))
                    .with_port(b.kafka_port as i32);
                if api_version >= 1 && !b.rack.is_empty() {
                    item = item.with_rack(Some(StrBytes::from_string(b.rack.clone())));
                }
                item
            })
            .collect();
        let replica_ids: Vec<BrokerId> =
            brokers_list.iter().map(|b| BrokerId(b.broker_id)).collect();
        let controller_id = ctx.registry.controller_id();
        (brokers, replica_ids, controller_id)
    };

    let mut response_topics = Vec::new();
    match req.topics {
        // `topics = None` (or empty in v0) requests metadata for all topics in the cluster.
        None => {
            if let Ok(all_topics) = ctx.catalog.list_topics().await {
                for t in all_topics {
                    response_topics.push(build_topic_metadata(ctx, api_version, &t, &replica_ids));
                }
            }
        }
        Some(req_topics) if req_topics.is_empty() && api_version == 0 => {
            if let Ok(all_topics) = ctx.catalog.list_topics().await {
                for t in all_topics {
                    response_topics.push(build_topic_metadata(ctx, api_version, &t, &replica_ids));
                }
            }
        }
        Some(req_topics) => {
            for rt in req_topics {
                // Lookup by topic_id (v10+) when name is None and topic_id != nil.
                if rt.name.is_none() && rt.topic_id != Uuid::nil() {
                    match ctx.catalog.get_topic_by_id_fresh(rt.topic_id).await {
                        Ok(Some(t)) => response_topics.push(build_topic_metadata(
                            ctx,
                            api_version,
                            &t,
                            &replica_ids,
                        )),
                        Ok(None) => {
                            let mut entry = MetadataResponseTopic::default()
                                .with_error_code(error_codes::UNKNOWN_TOPIC_ID);
                            if api_version >= 10 {
                                entry = entry.with_topic_id(rt.topic_id);
                            }
                            response_topics.push(entry);
                        }
                        Err(e) => {
                            let mut entry = MetadataResponseTopic::default()
                                .with_error_code(error_codes::broker_error_to_kafka_code(&e));
                            if api_version >= 10 {
                                entry = entry.with_topic_id(rt.topic_id);
                            }
                            response_topics.push(entry);
                        }
                    }
                    continue;
                }

                let Some(topic_name) = rt.name else {
                    continue;
                };
                let name_str = topic_name.0.as_str();
                let lookup = if req.allow_auto_topic_creation {
                    match ctx.catalog.get_topic_fresh(name_str).await {
                        Ok(Some(t)) => Ok(t),
                        Ok(None) => ctx.catalog.get_or_auto_create_topic(name_str).await,
                        Err(e) => Err(e),
                    }
                } else {
                    match ctx.catalog.get_topic_fresh(name_str).await {
                        Ok(Some(t)) => Ok(t),
                        Ok(None) => Err(broker_core::errors::UnknownTopicSnafu {
                            topic: name_str.to_string(),
                        }
                        .build()),
                        Err(e) => Err(e),
                    }
                };

                match lookup {
                    Ok(t) => response_topics.push(build_topic_metadata(
                        ctx,
                        api_version,
                        &t,
                        &replica_ids,
                    )),
                    Err(e) => {
                        let entry = MetadataResponseTopic::default()
                            .with_error_code(error_codes::broker_error_to_kafka_code(&e))
                            .with_name(Some(TopicName(StrBytes::from_string(
                                name_str.to_string(),
                            ))));
                        response_topics.push(entry);
                    }
                }
            }
        }
    }

    let mut resp = MetadataResponse::default()
        .with_brokers(brokers)
        .with_topics(response_topics);

    if api_version >= 1 {
        resp = resp.with_controller_id(BrokerId(controller_id));
    }
    if api_version >= 2 {
        resp = resp.with_cluster_id(Some(StrBytes::from_string(
            ctx.registry.cluster_id().to_string(),
        )));
    }
    if api_version >= 3 {
        resp = resp.with_throttle_time_ms(0);
    }
    if (8..=10).contains(&api_version) {
        resp = resp.with_cluster_authorized_operations(-2147483648);
    }
    resp
}

fn build_topic_metadata(
    ctx: &BrokerContext,
    api_version: i16,
    topic: &TopicInfo,
    live_replica_ids: &[BrokerId],
) -> MetadataResponseTopic {
    let vip_mode = ctx
        .config
        .advertise_vip
        .as_deref()
        .is_some_and(|s| !s.is_empty());

    let partitions = topic
        .partitions
        .iter()
        .map(|pm| {
            let leader = if vip_mode {
                BrokerId(1)
            } else {
                BrokerId(
                    ctx.registry
                        .owner_for_partition(topic.topic_id, pm.partition)
                        .broker_id,
                )
            };
            let replicas = if live_replica_ids.is_empty() {
                vec![leader]
            } else {
                live_replica_ids.to_vec()
            };
            let mut p = MetadataResponsePartition::default()
                .with_error_code(error_codes::NONE)
                .with_partition_index(pm.partition)
                .with_leader_id(leader)
                .with_replica_nodes(replicas.clone())
                .with_isr_nodes(replicas);
            if api_version >= 7 {
                p = p.with_leader_epoch(ctx.log_manager.cached_leader_epoch(pm.stream_id));
            }
            p
        })
        .collect();

    let mut t = MetadataResponseTopic::default()
        .with_error_code(error_codes::NONE)
        .with_name(Some(TopicName(StrBytes::from_string(topic.name.clone()))))
        .with_partitions(partitions);
    if api_version >= 1 {
        t = t.with_is_internal(false);
    }
    if api_version >= 10 {
        t = t.with_topic_id(topic.topic_id);
    }
    if (8..=12).contains(&api_version) {
        t = t.with_topic_authorized_operations(-2147483648);
    }
    t
}
