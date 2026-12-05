use std::sync::Arc;

use broker_core::BrokerContext;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::{ListOffsetsRequest, ListOffsetsResponse};

use crate::error_codes;

/// Handle Kafka `ListOffsetsRequest` (v1..v9).
pub async fn handle_list_offsets(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: ListOffsetsRequest,
) -> ListOffsetsResponse {
    let mut topics_resp = Vec::with_capacity(req.topics.len());

    for topic_req in req.topics {
        let topic_name = topic_req.name.0.as_str();
        let topic_lookup = ctx.catalog.get_topic(topic_name).await;

        let mut part_resps = Vec::with_capacity(topic_req.partitions.len());
        for p_req in topic_req.partitions {
            let resp_part = match &topic_lookup {
                Ok(Some(topic)) => match topic.stream_id_for_partition(p_req.partition_index) {
                    Some(stream_id) => match ctx
                        .log_manager
                        .lookup_offset(stream_id, p_req.timestamp)
                        .await
                    {
                        Ok((offset, ts)) => {
                            let mut pr = ListOffsetsPartitionResponse::default()
                                .with_partition_index(p_req.partition_index)
                                .with_error_code(error_codes::NONE)
                                .with_timestamp(ts)
                                .with_offset(offset);
                            if api_version >= 4 {
                                pr = pr.with_leader_epoch(if offset >= 0 {
                                    ctx.log_manager.cached_leader_epoch(stream_id)
                                } else {
                                    -1
                                });
                            }
                            pr
                        }
                        Err(e) => error_partition(
                            api_version,
                            p_req.partition_index,
                            error_codes::broker_error_to_kafka_code(&e),
                        ),
                    },
                    None => error_partition(
                        api_version,
                        p_req.partition_index,
                        error_codes::UNKNOWN_TOPIC_OR_PARTITION,
                    ),
                },
                Ok(None) => error_partition(
                    api_version,
                    p_req.partition_index,
                    error_codes::UNKNOWN_TOPIC_OR_PARTITION,
                ),
                Err(e) => error_partition(
                    api_version,
                    p_req.partition_index,
                    error_codes::broker_error_to_kafka_code(e),
                ),
            };
            part_resps.push(resp_part);
        }

        topics_resp.push(
            ListOffsetsTopicResponse::default()
                .with_name(topic_req.name)
                .with_partitions(part_resps),
        );
    }

    let mut resp = ListOffsetsResponse::default().with_topics(topics_resp);
    if api_version >= 2 {
        resp = resp.with_throttle_time_ms(0);
    }
    resp
}

fn error_partition(
    api_version: i16,
    partition_index: i32,
    code: i16,
) -> ListOffsetsPartitionResponse {
    let mut pr = ListOffsetsPartitionResponse::default()
        .with_partition_index(partition_index)
        .with_error_code(code)
        .with_timestamp(-1)
        .with_offset(-1);
    if api_version >= 4 {
        pr = pr.with_leader_epoch(-1);
    }
    pr
}
