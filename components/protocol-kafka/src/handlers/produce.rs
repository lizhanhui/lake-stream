use std::sync::Arc;
use std::sync::atomic::Ordering;

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::record_batch::parse_and_validate_record_batches;
use common::errors::StorageError;
use futures_util::future;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};
use kafka_protocol::protocol::StrBytes;
use log::warn;

use crate::error_codes;

/// Handle Kafka `ProduceRequest` (v3..v11).
///
/// Appends all topic-partitions concurrently against LakeStream's pipelined group-commit
/// storage engine. Returns `None` when `req.acks == 0` (per Kafka TCP protocol, brokers
/// must not send a response frame for `acks = 0`).
pub async fn handle_produce(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: ProduceRequest,
) -> Option<ProduceResponse> {
    ctx.metrics
        .produce_requests_total
        .fetch_add(1, Ordering::Relaxed);

    let acks = req.acks;
    if !(-1..=1).contains(&acks) {
        let responses = req
            .topic_data
            .into_iter()
            .map(|td| {
                let partition_responses = td
                    .partition_data
                    .into_iter()
                    .map(|pd| {
                        build_partition_error(
                            api_version,
                            pd.index,
                            error_codes::INVALID_REQUIRED_ACKS,
                            Some(format!(
                                "invalid required acks {acks} (expected -1, 0, or 1)"
                            )),
                        )
                    })
                    .collect();
                TopicProduceResponse::default()
                    .with_name(td.name)
                    .with_partition_responses(partition_responses)
            })
            .collect();
        return Some(
            ProduceResponse::default()
                .with_responses(responses)
                .with_throttle_time_ms(0),
        );
    }
    let topic_futs = req.topic_data.into_iter().map(|td| {
        let ctx = ctx.clone();
        async move {
            let topic_name = td.name.0.to_string();
            let topic_lookup = ctx.catalog.get_or_auto_create_topic(&topic_name).await;

            let part_futs = td.partition_data.into_iter().map(|pd| {
                let ctx = ctx.clone();
                let topic_res = topic_lookup.as_ref().map(Arc::clone);
                let topic_err_code = topic_lookup
                    .as_ref()
                    .err()
                    .map(error_codes::broker_error_to_kafka_code);
                async move {
                    let partition_index = pd.index;
                    let topic = match topic_res {
                        Ok(t) => t,
                        Err(_) => {
                            return build_partition_error(
                                api_version,
                                partition_index,
                                topic_err_code.unwrap_or(error_codes::UNKNOWN_TOPIC_OR_PARTITION),
                                None,
                            );
                        }
                    };

                    let Some(stream_id) = topic.stream_id_for_partition(partition_index) else {
                        return build_partition_error(
                            api_version,
                            partition_index,
                            error_codes::UNKNOWN_TOPIC_OR_PARTITION,
                            None,
                        );
                    };

                    let raw_records = match pd.records {
                        Some(b) if !b.is_empty() => b,
                        _ => {
                            return build_partition_error(
                                api_version,
                                partition_index,
                                error_codes::CORRUPT_MESSAGE,
                                Some("empty produce records".to_string()),
                            );
                        }
                    };

                    let max_bytes = topic.max_message_bytes.max(64) as usize;
                    let batches = match parse_and_validate_record_batches(raw_records, max_bytes) {
                        Ok(b) => b,
                        Err(e) => {
                            let code = if e.to_string().contains("exceeds max.message.bytes") {
                                error_codes::RECORD_LIST_TOO_LARGE
                            } else {
                                error_codes::CORRUPT_MESSAGE
                            };
                            warn!(
                                "broker={} Produce rejected topic='{}' partition={} code={}: {e}",
                                ctx.registry.local().broker_id,
                                topic.name,
                                partition_index,
                                code
                            );
                            return build_partition_error(
                                api_version,
                                partition_index,
                                code,
                                Some(e.to_string()),
                            );
                        }
                    };

                    let mut append_res = ctx
                        .log_manager
                        .append_record_batches(stream_id, topic.timestamp_type, batches.clone())
                        .await;

                    // KB-004: If the stream was deleted/recreated by another broker while cached,
                    // immediately invalidate local catalog cache and retry once against the new topic.
                    if let Err(BrokerError::Storage {
                        source: StorageError::UnknownStream { .. },
                        ..
                    }) = &append_res
                    {
                        ctx.catalog.invalidate_name(&topic.name);
                        ctx.log_manager.evict_stream(stream_id);
                        if let Ok(Some(fresh_topic)) =
                            ctx.catalog.get_topic_fresh(&topic.name).await
                            && let Some(fresh_sid) =
                                fresh_topic.stream_id_for_partition(partition_index)
                            && fresh_sid != stream_id
                        {
                            append_res = ctx
                                .log_manager
                                .append_record_batches(
                                    fresh_sid,
                                    fresh_topic.timestamp_type,
                                    batches,
                                )
                                .await;
                        }
                    }

                    match append_res {
                        Ok(res) => {
                            let mut pr = PartitionProduceResponse::default()
                                .with_index(partition_index)
                                .with_error_code(error_codes::NONE)
                                .with_base_offset(res.base_offset)
                                .with_log_append_time_ms(res.log_append_time_ms.unwrap_or(-1));
                            if api_version >= 5 {
                                pr = pr.with_log_start_offset(res.log_start_offset);
                            }
                            pr
                        }
                        Err(e) => {
                            let code = error_codes::broker_error_to_kafka_code(&e);
                            warn!(
                                "broker={} Produce failed topic='{}' partition={} code={}: {e}",
                                ctx.registry.local().broker_id,
                                topic.name,
                                partition_index,
                                code
                            );
                            build_partition_error(
                                api_version,
                                partition_index,
                                code,
                                Some(e.to_string()),
                            )
                        }
                    }
                }
            });

            let partition_responses = future::join_all(part_futs).await;
            TopicProduceResponse::default()
                .with_name(td.name)
                .with_partition_responses(partition_responses)
        }
    });

    let responses = future::join_all(topic_futs).await;
    if acks == 0 {
        return None;
    }

    Some(
        ProduceResponse::default()
            .with_responses(responses)
            .with_throttle_time_ms(0),
    )
}

fn build_partition_error(
    api_version: i16,
    partition_index: i32,
    error_code: i16,
    error_message: Option<String>,
) -> PartitionProduceResponse {
    let mut pr = PartitionProduceResponse::default()
        .with_index(partition_index)
        .with_error_code(error_code)
        .with_base_offset(-1)
        .with_log_append_time_ms(-1);
    if api_version >= 5 {
        pr = pr.with_log_start_offset(-1);
    }
    if api_version >= 8
        && let Some(msg) = error_message
    {
        pr = pr.with_error_message(Some(StrBytes::from_string(msg)));
    }
    pr
}
