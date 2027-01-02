use std::sync::Arc;

use broker_core::BrokerContext;
use broker_core::errors::BrokerError;
use broker_core::record_batch::{ValidatedRecordBatch, validate_produce_batch};
use common::errors::StorageError;
use futures_util::future;
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{ProduceRequest, ProduceResponse};
use kafka_protocol::protocol::StrBytes;
use log::warn;
use tokio::sync::oneshot;

use crate::dispatch::ProduceEnqueueGate;
use crate::error_codes;

/// Handle Kafka `ProduceRequest` (v3..v12).
///
/// Validates `RecordBatch v2` headers (including idempotent producer metadata) without
/// decompression, preserves per-connection TCP arrival order when enqueuing onto LakeStream's
/// FIFO `StreamClient` writer via `produce_gate`, and pipelines quorum appends concurrently
/// across topic-partitions. Returns `None` when `req.acks == 0` (per Kafka TCP protocol,
/// brokers must not send a response frame for `acks = 0`).
pub async fn handle_produce(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: ProduceRequest,
    produce_gate: Option<ProduceEnqueueGate>,
) -> Option<ProduceResponse> {
    ctx.metrics
        .add_ticker(&ctx.metrics.produce_requests_total, 1);

    let acks = req.acks;
    if !ctx.is_route_admission_open() {
        drop(produce_gate);
        if acks == 0 {
            return None;
        }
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
                            error_codes::NOT_LEADER_OR_FOLLOWER,
                            -1,
                            Some("broker MQTT route hydration in progress".to_string()),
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
    if req.transactional_id.is_some() {
        drop(produce_gate);
        if acks == 0 {
            return None;
        }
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
                            error_codes::INVALID_REQUEST,
                            -1,
                            Some("transactional Produce is not supported".to_string()),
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

    if !(-1..=1).contains(&acks) {
        drop(produce_gate);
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
                            -1,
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

    // Wait for the preceding pipelined `ProduceRequest` on this TCP connection to finish
    // enqueuing its append frame(s) onto `StreamClient::write_tx`, then release the
    // next `ProduceRequest` immediately once our frames are enqueued (before awaiting ACKs).
    let gate_release = match produce_gate {
        Some(ProduceEnqueueGate { wait, release }) => {
            if let Some(prev) = wait {
                let _ = prev.await;
            }
            Some(release)
        }
        None => None,
    };

    // Resolve topics & validate RecordBatches in deterministic arrival order while holding
    // `gate_release`, then release `gate_release` as soon as all `Append` frames have
    // been pushed onto `StreamClient`'s FIFO writer channel.
    struct PreparedPartition {
        topic_idx: usize,
        partition_index: i32,
        outcome: Result<
            (
                Arc<broker_core::catalog::TopicInfo>,
                common::types::StreamId,
                ValidatedRecordBatch,
            ),
            PartitionProduceResponse,
        >,
    }

    let topic_names: Vec<_> = req.topic_data.iter().map(|td| td.name.clone()).collect();
    let mut prepared: Vec<PreparedPartition> = Vec::new();
    let mut partition_counts: Vec<usize> = Vec::with_capacity(req.topic_data.len());

    for (topic_idx, td) in req.topic_data.into_iter().enumerate() {
        let topic_name = td.name.0.to_string();
        let topic_lookup = ctx.catalog.get_or_auto_create_topic(&topic_name).await;
        partition_counts.push(td.partition_data.len());

        for pd in td.partition_data {
            let partition_index = pd.index;
            let topic = match &topic_lookup {
                Ok(t) => Arc::clone(t),
                Err(e) => {
                    prepared.push(PreparedPartition {
                        topic_idx,
                        partition_index,
                        outcome: Err(build_partition_error(
                            api_version,
                            partition_index,
                            error_codes::broker_error_to_kafka_code(e),
                            -1,
                            Some(e.to_string()),
                        )),
                    });
                    continue;
                }
            };

            let Some(stream_id) = topic.stream_id_for_partition(partition_index) else {
                prepared.push(PreparedPartition {
                    topic_idx,
                    partition_index,
                    outcome: Err(build_partition_error(
                        api_version,
                        partition_index,
                        error_codes::UNKNOWN_TOPIC_OR_PARTITION,
                        -1,
                        Some(format!(
                            "unknown partition {}-{partition_index}",
                            topic.name
                        )),
                    )),
                });
                continue;
            };

            let raw_records = match pd.records {
                Some(b) if !b.is_empty() => b,
                _ => {
                    prepared.push(PreparedPartition {
                        topic_idx,
                        partition_index,
                        outcome: Err(build_partition_error(
                            api_version,
                            partition_index,
                            error_codes::INVALID_RECORD,
                            -1,
                            Some("empty produce records".to_string()),
                        )),
                    });
                    continue;
                }
            };

            let max_bytes = topic.max_message_bytes.max(64) as usize;
            let batch = match validate_produce_batch(raw_records, max_bytes, api_version) {
                Ok(b) => b,
                Err(e) => {
                    let code = error_codes::broker_error_to_kafka_code(&e);
                    warn!(
                        "broker={} Produce rejected topic='{}' partition={} code={}: {e}",
                        ctx.registry.local().broker_id,
                        topic.name,
                        partition_index,
                        code
                    );
                    prepared.push(PreparedPartition {
                        topic_idx,
                        partition_index,
                        outcome: Err(build_partition_error(
                            api_version,
                            partition_index,
                            code,
                            -1,
                            Some(e.to_string()),
                        )),
                    });
                    continue;
                }
            };

            // Idempotent producer batches require acknowledgement (Kafka forbids acks=0 with
            // enable.idempotence=true); drop without appending or emitting a wire response.
            if acks == 0 && batch.is_idempotent() {
                warn!(
                    "broker={} dropping idempotent Produce with acks=0 on topic='{}' partition={}",
                    ctx.registry.local().broker_id,
                    topic.name,
                    partition_index,
                );
                prepared.push(PreparedPartition {
                    topic_idx,
                    partition_index,
                    outcome: Err(build_partition_error(
                        api_version,
                        partition_index,
                        error_codes::INVALID_REQUIRED_ACKS,
                        -1,
                        Some("idempotent produce is not allowed with acks=0".to_string()),
                    )),
                });
                continue;
            }

            prepared.push(PreparedPartition {
                topic_idx,
                partition_index,
                outcome: Ok((topic, stream_id, batch)),
            });
        }
    }

    let valid_count = prepared.iter().filter(|p| p.outcome.is_ok()).count();
    let mut single_gate_tx: Option<oneshot::Sender<()>> = None;

    if valid_count == 0 {
        drop(gate_release);
    } else if valid_count == 1 {
        single_gate_tx = gate_release;
    } else if let Some(release) = gate_release {
        // Release the connection enqueue gate as soon as all partitions in this ProduceRequest
        // have pushed their Append frames onto StreamClient::write_tx.
        let (txs, rxs): (Vec<_>, Vec<_>) =
            (0..valid_count).map(|_| oneshot::channel::<()>()).unzip();
        tokio::spawn(async move {
            for rx in rxs {
                let _ = rx.await;
            }
            let _ = release.send(());
        });
        let mut tx_iter = txs.into_iter();
        let futs = prepared.into_iter().map(|item| {
            let ctx = ctx.clone();
            let part_tx = if item.outcome.is_ok() {
                tx_iter.next()
            } else {
                None
            };
            async move {
                let resp = execute_prepared_partition(
                    &ctx,
                    api_version,
                    item.partition_index,
                    item.outcome,
                    part_tx,
                )
                .await;
                (item.topic_idx, resp)
            }
        });
        let results = future::join_all(futs).await;
        if acks == 0 {
            return None;
        }
        return Some(assemble_produce_response(
            topic_names,
            partition_counts,
            results,
        ));
    }

    let futs = prepared.into_iter().map(|item| {
        let ctx = ctx.clone();
        let part_tx = if item.outcome.is_ok() {
            single_gate_tx.take()
        } else {
            None
        };
        async move {
            let resp = execute_prepared_partition(
                &ctx,
                api_version,
                item.partition_index,
                item.outcome,
                part_tx,
            )
            .await;
            (item.topic_idx, resp)
        }
    });

    let results = future::join_all(futs).await;
    if acks == 0 {
        return None;
    }

    Some(assemble_produce_response(
        topic_names,
        partition_counts,
        results,
    ))
}

async fn execute_prepared_partition(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    partition_index: i32,
    outcome: Result<
        (
            Arc<broker_core::catalog::TopicInfo>,
            common::types::StreamId,
            ValidatedRecordBatch,
        ),
        PartitionProduceResponse,
    >,
    on_enqueued: Option<oneshot::Sender<()>>,
) -> PartitionProduceResponse {
    let (topic, stream_id, batch) = match outcome {
        Ok(v) => v,
        Err(err_resp) => {
            drop(on_enqueued);
            return err_resp;
        }
    };

    let mut effective_stream_id = stream_id;
    let mut append_res = ctx
        .log_manager
        .append_record_batch(stream_id, topic.timestamp_type, batch.clone(), on_enqueued)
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
        if let Ok(Some(fresh_topic)) = ctx.catalog.get_topic_fresh(&topic.name).await
            && let Some(fresh_sid) = fresh_topic.stream_id_for_partition(partition_index)
            && fresh_sid != stream_id
        {
            effective_stream_id = fresh_sid;
            let max_bytes = fresh_topic.max_message_bytes.max(64) as usize;
            append_res = if batch.raw.len() > max_bytes {
                Err(broker_core::errors::MessageTooLargeSnafu {
                    actual_bytes: batch.raw.len(),
                    max_bytes,
                }
                .build())
            } else {
                ctx.log_manager
                    .append_record_batch(fresh_sid, fresh_topic.timestamp_type, batch, None)
                    .await
            };
        }
    }

    match append_res {
        Ok(res) => {
            ctx.publish_router.on_kafka_produce(
                &topic.name,
                effective_stream_id,
                res.base_offset as u64,
                res.next_offset as u64,
            );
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
            let log_start_offset = error_codes::broker_error_trim_offset(&e).unwrap_or(-1);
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
                log_start_offset,
                Some(e.to_string()),
            )
        }
    }
}

fn assemble_produce_response(
    topic_names: Vec<kafka_protocol::messages::TopicName>,
    partition_counts: Vec<usize>,
    results: Vec<(usize, PartitionProduceResponse)>,
) -> ProduceResponse {
    let mut per_topic: Vec<Vec<PartitionProduceResponse>> = partition_counts
        .into_iter()
        .map(Vec::with_capacity)
        .collect();
    for (topic_idx, pr) in results {
        per_topic[topic_idx].push(pr);
    }
    let responses = topic_names
        .into_iter()
        .zip(per_topic)
        .map(|(name, partition_responses)| {
            TopicProduceResponse::default()
                .with_name(name)
                .with_partition_responses(partition_responses)
        })
        .collect();
    ProduceResponse::default()
        .with_responses(responses)
        .with_throttle_time_ms(0)
}

fn build_partition_error(
    api_version: i16,
    partition_index: i32,
    error_code: i16,
    log_start_offset: i64,
    error_message: Option<String>,
) -> PartitionProduceResponse {
    let mut pr = PartitionProduceResponse::default()
        .with_index(partition_index)
        .with_error_code(error_code)
        .with_base_offset(-1)
        .with_log_append_time_ms(-1);
    if api_version >= 5 {
        pr = pr.with_log_start_offset(log_start_offset);
    }
    if api_version >= 8
        && let Some(msg) = error_message
    {
        pr = pr.with_error_message(Some(StrBytes::from_string(msg)));
    }
    pr
}
