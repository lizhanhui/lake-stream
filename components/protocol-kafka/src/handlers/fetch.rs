use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::catalog::TopicInfo;
use broker_core::errors::BrokerError;
use bytes::Bytes;
use common::errors::StorageError;
use common::types::StreamId;
use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
use kafka_protocol::messages::{FetchRequest, FetchResponse, TopicName};
use log::warn;
use tokio::time::Instant;
use uuid::Uuid;

use crate::error_codes;

const DEFAULT_FETCH_MAX_BYTES: usize = 55 * 1024 * 1024;
/// Fallback poll interval when producer writes land on a different stateless broker pod.
const CROSS_BROKER_POLL_INTERVAL: Duration = Duration::from_millis(50);

struct ResolvedFetchPartition {
    topic_idx: usize,
    partition_index: i32,
    fetch_offset: i64,
    partition_max_bytes: usize,
    target: Result<(Arc<TopicInfo>, StreamId), i16>,
}

/// Handle Kafka `FetchRequest` (v4..v16).
///
/// Supports:
/// - Topic resolution by `topic` name (v4..v12) and `topic_id` UUID (v13..v16)
/// - `min_bytes` + `max_wait_ms` long-polling via local `PartitionNotifier` watch channels
///   (sub-millisecond wakeup for local Produce) with bounded 50ms cross-broker polling fallback
/// - KIP-74 byte budgeting (always returning at least one batch on the first non-empty partition)
pub async fn handle_fetch(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    req: FetchRequest,
) -> FetchResponse {
    ctx.metrics
        .fetch_requests_total
        .fetch_add(1, Ordering::Relaxed);

    let min_bytes = req.min_bytes.max(0) as usize;
    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        DEFAULT_FETCH_MAX_BYTES
    };
    let max_wait = Duration::from_millis(req.max_wait_ms.clamp(0, 30_000) as u64);
    let deadline = Instant::now() + max_wait;

    // Resolve all requested topics & partitions once.
    let mut topic_headers: Vec<(TopicName, Uuid)> = Vec::with_capacity(req.topics.len());
    let mut resolved: Vec<ResolvedFetchPartition> = Vec::new();

    for (t_idx, ft) in req.topics.into_iter().enumerate() {
        let topic_res = if api_version >= 13 && ft.topic_id != Uuid::nil() {
            match ctx.catalog.get_topic_by_id(ft.topic_id).await {
                Ok(Some(t)) => Ok(t),
                Ok(None) => Err(error_codes::UNKNOWN_TOPIC_ID),
                Err(e) => Err(error_codes::broker_error_to_kafka_code(&e)),
            }
        } else {
            let name_str = ft.topic.0.as_str();
            match ctx.catalog.get_topic(name_str).await {
                Ok(Some(t)) => Ok(t),
                Ok(None) => Err(error_codes::UNKNOWN_TOPIC_OR_PARTITION),
                Err(e) => Err(error_codes::broker_error_to_kafka_code(&e)),
            }
        };

        let resp_topic_id = topic_res
            .as_ref()
            .map(|t| t.topic_id)
            .unwrap_or(ft.topic_id);
        topic_headers.push((ft.topic, resp_topic_id));

        for fp in ft.partitions {
            let target = match &topic_res {
                Ok(t) => match t.stream_id_for_partition(fp.partition) {
                    Some(sid) => Ok((t.clone(), sid)),
                    None => Err(error_codes::UNKNOWN_TOPIC_OR_PARTITION),
                },
                Err(code) => Err(*code),
            };
            resolved.push(ResolvedFetchPartition {
                topic_idx: t_idx,
                partition_index: fp.partition,
                fetch_offset: fp.fetch_offset,
                partition_max_bytes: fp.partition_max_bytes.max(1) as usize,
                target,
            });
        }
    }

    // Subscribe to local PartitionNotifier watch channels before the initial fetch pass
    // so we cannot miss an append racing between the empty fetch and awaiting wakeup.
    let mut watchers: Vec<tokio::sync::watch::Receiver<u64>> = resolved
        .iter()
        .filter_map(|p| {
            p.target
                .as_ref()
                .ok()
                .map(|(_, sid)| ctx.log_manager.subscribe(*sid))
        })
        .collect();

    loop {
        let (per_topic_parts, total_bytes, has_error) =
            execute_fetch_pass(ctx, api_version, &resolved, topic_headers.len(), max_bytes).await;

        let satisfied = total_bytes >= min_bytes
            || min_bytes == 0
            || has_error
            || watchers.is_empty()
            || Instant::now() >= deadline;

        if satisfied {
            let responses = topic_headers
                .into_iter()
                .zip(per_topic_parts)
                .map(|((topic_name, topic_id), partitions)| {
                    let mut tr = FetchableTopicResponse::default().with_partitions(partitions);
                    if api_version >= 13 {
                        tr = tr.with_topic_id(topic_id);
                    } else {
                        tr = tr.with_topic(topic_name);
                    }
                    tr
                })
                .collect();

            let mut resp = FetchResponse::default()
                .with_throttle_time_ms(0)
                .with_responses(responses);
            if api_version >= 7 {
                resp = resp.with_error_code(error_codes::NONE).with_session_id(0);
            }
            return resp;
        }

        // Wait for either any subscribed local partition to advance, or the cross-broker poll tick / deadline.
        let remaining = deadline.saturating_duration_since(Instant::now());
        let wait_slice = remaining.min(CROSS_BROKER_POLL_INTERVAL);
        let woken = await_any_watcher(&mut watchers, wait_slice).await;
        if woken {
            ctx.metrics
                .fetch_long_poll_wakeups_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }
}

async fn execute_fetch_pass(
    ctx: &Arc<BrokerContext>,
    api_version: i16,
    resolved: &[ResolvedFetchPartition],
    num_topics: usize,
    max_bytes: usize,
) -> (Vec<Vec<PartitionData>>, usize, bool) {
    let mut per_topic: Vec<Vec<PartitionData>> = (0..num_topics).map(|_| Vec::new()).collect();
    let mut total_bytes: usize = 0;
    let mut has_error = false;

    for item in resolved {
        match &item.target {
            Err(code) => {
                has_error = true;
                let mut pd = PartitionData::default()
                    .with_partition_index(item.partition_index)
                    .with_error_code(*code)
                    .with_high_watermark(-1)
                    .with_last_stable_offset(-1)
                    .with_records(None);
                if api_version >= 5 {
                    pd = pd.with_log_start_offset(-1);
                }
                per_topic[item.topic_idx].push(pd);
            }
            Ok((topic, stream_id)) => {
                // If total response budget is already exhausted after returning >= 1 batch,
                // return empty records while still publishing real `high_watermark` and
                // `log_start_offset` so the client knows unread data remains (`KB2-001`).
                if total_bytes >= max_bytes && total_bytes > 0 {
                    let pd = match ctx.log_manager.partition_bounds(*stream_id).await {
                        Ok((log_start_offset, high_watermark)) => {
                            let mut pd = PartitionData::default()
                                .with_partition_index(item.partition_index)
                                .with_error_code(error_codes::NONE)
                                .with_high_watermark(high_watermark)
                                .with_last_stable_offset(high_watermark)
                                .with_records(Some(Bytes::new()));
                            if api_version >= 5 {
                                pd = pd.with_log_start_offset(log_start_offset);
                            }
                            if api_version >= 4 {
                                pd = pd.with_aborted_transactions(Some(Vec::new()));
                            }
                            pd
                        }
                        Err(e) => {
                            has_error = true;
                            let mut pd = PartitionData::default()
                                .with_partition_index(item.partition_index)
                                .with_error_code(error_codes::broker_error_to_kafka_code(&e))
                                .with_high_watermark(-1)
                                .with_last_stable_offset(-1)
                                .with_records(None);
                            if api_version >= 5 {
                                pd = pd.with_log_start_offset(-1);
                            }
                            pd
                        }
                    };
                    per_topic[item.topic_idx].push(pd);
                    continue;
                }

                let budget = max_bytes
                    .saturating_sub(total_bytes)
                    .min(item.partition_max_bytes)
                    .max(1);

                match ctx
                    .log_manager
                    .fetch_partition(*stream_id, topic.timestamp_type, item.fetch_offset, budget)
                    .await
                {
                    Ok(res) => {
                        let rec_len = res.records.len();
                        total_bytes += rec_len;
                        let mut pd = PartitionData::default()
                            .with_partition_index(item.partition_index)
                            .with_error_code(error_codes::NONE)
                            .with_high_watermark(res.high_watermark)
                            .with_last_stable_offset(res.high_watermark)
                            .with_records(Some(res.records));
                        if api_version >= 5 {
                            pd = pd.with_log_start_offset(res.log_start_offset);
                        }
                        if api_version >= 4 {
                            pd = pd.with_aborted_transactions(Some(Vec::new()));
                        }
                        per_topic[item.topic_idx].push(pd);
                    }
                    Err(e) => {
                        if matches!(
                            e,
                            BrokerError::Storage {
                                source: StorageError::UnknownStream { .. },
                                ..
                            }
                        ) {
                            ctx.catalog.invalidate_name(&topic.name);
                            ctx.log_manager.evict_stream(*stream_id);
                        }
                        let code = error_codes::broker_error_to_kafka_code(&e);
                        warn!(
                            "broker={} Fetch failed topic='{}' partition={} offset={} code={}: {e}",
                            ctx.registry.local().broker_id,
                            topic.name,
                            item.partition_index,
                            item.fetch_offset,
                            code
                        );
                        has_error = true;
                        let mut pd = PartitionData::default()
                            .with_partition_index(item.partition_index)
                            .with_error_code(code)
                            .with_high_watermark(-1)
                            .with_last_stable_offset(-1)
                            .with_records(None);
                        if api_version >= 5 {
                            pd = pd.with_log_start_offset(-1);
                        }
                        per_topic[item.topic_idx].push(pd);
                    }
                }
            }
        }
    }

    (per_topic, total_bytes, has_error)
}

async fn await_any_watcher(
    watchers: &mut [tokio::sync::watch::Receiver<u64>],
    timeout: Duration,
) -> bool {
    if watchers.is_empty() || timeout.is_zero() {
        return false;
    }
    let futs = watchers.iter_mut().map(|rx| Box::pin(rx.changed()));
    let race = futures_util::future::select_all(futs);
    matches!(
        tokio::time::timeout(timeout, race).await,
        Ok((Ok(()), _, _))
    )
}
