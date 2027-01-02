//! Unified cross-protocol publish & stream resolution engine (`PublishRouter`).
//!
//! Coordinates:
//! - Kafka `Produce` -> MQTT `StreamAdvance` / `$share` wakeups + cross-broker `PartitionHwmAdvance`
//! - MQTT `PUBLISH` (QoS 0/1/2) -> 1:1 shared Kafka stream, deduplicated parallel exchange-bound
//!   Kafka topics (`mqtt.bindings` + `mqtt.partition.key`), or `AdaptiveTrieGeneralization` (`ATG`),
//!   with `< 1 ms` cross-broker `PartitionHwmAdvance` wakeups for long-polling Kafka `Fetch`
//! - Unified `TopicFilter -> Vec<StreamId>` resolution across Kafka streams and `ATG` streams

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use common::types::{StreamId, TimestampType};
use futures_util::future;

use crate::atg::AdaptiveTrieGeneralization;
use crate::catalog::{TopicCatalog, TopicInfo};
use crate::errors::{BrokerError, RouteAdmissionClosedSnafu};
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::record_batch::{
    COPY_HEADER_KEY, CanonicalMessage, MQTT_META_HEADER_KEY, MqttRecordMetadata, TOPIC_HEADER_KEY,
    decode_record_batch_to_canonical, encode_canonical_to_record_batch,
    parse_and_validate_record_batch,
};
use crate::route_sync::RouteSyncCoordinator;
use crate::routing::{
    BindingStore, MqttPartitionStrategy, TopicFilter, kafka_topic_to_routing_filter,
    murmur2_topic_partition,
};
use crate::storage::PartitionLogManager;
use crate::sub_router::ClusterSubRouter;

/// Maximum encoded `RecordBatch v2` size embedded inline in `MeshMsg::StreamAdvance` so online
/// subscribers on peer brokers can deliver immediately without an extra ExtentNode read RTT.
const INLINE_ADVANCE_MAX_BYTES: usize = 4096;

/// Input payload and properties for an MQTT (or Will) publish entering [`PublishRouter`].
#[derive(Debug, Clone)]
pub struct MqttPublishInput {
    pub topic: String,
    pub payload: Bytes,
    pub meta: MqttRecordMetadata,
}

/// Durable storage outcome returned by [`PublishRouter::publish_mqtt`].
#[derive(Debug, Clone, Copy)]
pub struct MqttPublishOutcome {
    pub canonical_stream_id: Option<StreamId>,
    pub canonical_offset: Option<u64>,
    /// `true` if at least one live MQTT subscriber (`normal` or `$share`) or Kafka stream
    /// binding matched this publish (used for MQTT 5.0 `0x10 No matching subscribers`).
    pub matched_any_subscriber: bool,
}

/// Protocol-independent publish orchestrator shared by `protocol-kafka` and `protocol-mqtt`.
pub struct PublishRouter {
    catalog: Arc<TopicCatalog>,
    bindings: Arc<BindingStore>,
    atg: Arc<AdaptiveTrieGeneralization>,
    log_manager: Arc<PartitionLogManager>,
    sub_router: Arc<ClusterSubRouter>,
    mesh: Arc<BrokerMesh>,
    route_sync: Arc<RouteSyncCoordinator>,
    rr_partition_counter: AtomicU64,
}

impl PublishRouter {
    pub fn new(
        catalog: Arc<TopicCatalog>,
        bindings: Arc<BindingStore>,
        atg: Arc<AdaptiveTrieGeneralization>,
        log_manager: Arc<PartitionLogManager>,
        sub_router: Arc<ClusterSubRouter>,
        mesh: Arc<BrokerMesh>,
        route_sync: Arc<RouteSyncCoordinator>,
    ) -> Self {
        Self {
            catalog,
            bindings,
            atg,
            log_manager,
            sub_router,
            mesh,
            route_sync,
            rr_partition_counter: AtomicU64::new(0),
        }
    }

    /// Hook called by `protocol-kafka` immediately after a Kafka `Produce` batch reaches quorum.
    ///
    /// - Broadcasts lightweight [`MeshMsg::PartitionHwmAdvance`] so cross-broker long-polling
    ///   Kafka `Fetch` waiters wake in `< 1 ms`.
    /// - Fast zero-subscriber short-circuit (~30 ns) for MQTT when neither normal/wildcard nor
    ///   `$share` subscribers match `kafka_topic_to_routing_filter(topic_name)`.
    pub fn on_kafka_produce(
        &self,
        kafka_topic_name: &str,
        stream_id: StreamId,
        base_offset: u64,
        next_offset: u64,
    ) {
        if next_offset <= base_offset {
            return;
        }
        self.mesh.broadcast_peers(&MeshMsg::PartitionHwmAdvance {
            stream_id,
            new_hwm: next_offset,
        });

        let routing_topic = kafka_topic_to_routing_filter(kafka_topic_name);
        let brokers = self.sub_router.match_brokers(&routing_topic);
        if !brokers.is_empty() {
            let msg = MeshMsg::StreamAdvance {
                stream_id,
                routing_topic: routing_topic.clone(),
                base_offset,
                next_offset,
                inline_batch: None,
            };
            for broker_id in brokers {
                self.mesh.send_to_broker(broker_id, &msg);
            }
        }

        // Dispatch to any `$share/{group}/{filter}` MQTT subscribers matching `routing_topic`.
        let shared_targets = self.sub_router.match_shared_targets(&routing_topic);
        if !shared_targets.is_empty() {
            let log_mgr = self.log_manager.clone();
            let mesh = self.mesh.clone();
            tokio::spawn(async move {
                if let Ok((records, _)) = log_mgr
                    .read_raw_entries(stream_id, base_offset, 512, 4 * 1024 * 1024)
                    .await
                {
                    for rec in records {
                        let rec_base = rec.offset.0;
                        if rec_base >= next_offset {
                            break;
                        }
                        if let Ok(decoded) = decode_record_batch_to_canonical(rec.payload) {
                            for (rel_off, msg) in decoded {
                                let abs_off = rec_base.saturating_add(rel_off.max(0) as u64);
                                if abs_off < base_offset || abs_off >= next_offset {
                                    continue;
                                }
                                let mut meta = MqttRecordMetadata {
                                    qos: 2,
                                    retain: false,
                                    ..Default::default()
                                };
                                if let Some(ref k) = msg.key
                                    && !k.is_empty()
                                {
                                    meta.user_properties.push((
                                        "kafka.key".to_string(),
                                        String::from_utf8_lossy(k).into_owned(),
                                    ));
                                }
                                let payload = msg.value.unwrap_or_default();
                                for (share_group, filter, target_broker) in &shared_targets {
                                    mesh.send_to_broker(
                                        *target_broker,
                                        &MeshMsg::SharedDeliver {
                                            share_group: share_group.clone(),
                                            filter: filter.clone(),
                                            topic: routing_topic.clone(),
                                            payload: payload.clone(),
                                            meta: meta.clone(),
                                            stream_origin: Some((stream_id, abs_off)),
                                        },
                                    );
                                }
                            }
                        }
                    }
                }
            });
        }
    }

    /// Select target Kafka partition index and `Record.key` bytes according to `topic_info`'s
    /// configured [`MqttPartitionStrategy`].
    pub fn select_partition_and_key(
        &self,
        topic_info: &TopicInfo,
        mqtt_topic: &str,
        publisher_client_id: Option<&str>,
    ) -> (i32, Bytes) {
        let num_partitions = topic_info.num_partitions.max(1);
        match topic_info.mqtt_partition_strategy {
            MqttPartitionStrategy::Topic => {
                let p = murmur2_topic_partition(mqtt_topic.as_bytes(), num_partitions);
                (p, Bytes::copy_from_slice(mqtt_topic.as_bytes()))
            }
            MqttPartitionStrategy::ClientId => {
                let key_str = publisher_client_id
                    .filter(|s| !s.is_empty())
                    .unwrap_or(mqtt_topic);
                let p = murmur2_topic_partition(key_str.as_bytes(), num_partitions);
                (p, Bytes::copy_from_slice(key_str.as_bytes()))
            }
            MqttPartitionStrategy::RoundRobin => {
                let seq = self.rr_partition_counter.fetch_add(1, Ordering::Relaxed);
                let p = (seq % (num_partitions as u64)) as i32;
                (p, Bytes::copy_from_slice(mqtt_topic.as_bytes()))
            }
        }
    }

    /// Publish an MQTT (or Last Will) message through the unified routing core:
    ///
    /// - **1:1 Shared Stream & Exchange Deduplication**: `BindingStore::match_stream_bindings`
    ///   deduplicates matched Kafka topics by `topic_id` so overlapping filters on one topic
    ///   never write duplicate records.
    /// - **Concurrent Multi-Topic Fan-Out**: Appends across all distinct matched Kafka topics
    ///   run concurrently via `join_all` and broadcast `PartitionHwmAdvance` to wake remote
    ///   long-polling Kafka `Fetch` waiters in `< 1 ms`.
    /// - **QoS 0 / 1 / 2**: All QoS levels forward to matching Kafka bindings; unbound QoS 0
    ///   performs zero LakeStream writes and pushes 1-hop `DirectPublish` over `BrokerMesh`.
    pub async fn publish_mqtt(
        &self,
        input: MqttPublishInput,
    ) -> Result<MqttPublishOutcome, BrokerError> {
        if !self.route_sync.is_admission_open() {
            return RouteAdmissionClosedSnafu.fail();
        }
        let now_ms = unix_now_ms() as i64;
        self.bindings.ensure_fresh().await;

        let stream_bindings = self.bindings.match_stream_bindings(&input.topic);
        let exact_kafka_topic = stream_bindings
            .iter()
            .find(|(_, is_exact)| *is_exact)
            .map(|(tid, _)| *tid);

        let mut canonical_stream_id: Option<StreamId> = None;
        let mut canonical_offset: Option<u64> = None;
        let mut canonical_batch_for_inline: Option<Bytes> = None;

        // 1. Append to canonical durable home if 1:1 Kafka topic exists OR if QoS >= 1 (ATG).
        if let Some(topic_id) = exact_kafka_topic {
            if let Some(topic_info) = self.catalog.get_topic_by_id(topic_id).await? {
                let (part, record_key) = self.select_partition_and_key(
                    &topic_info,
                    &input.topic,
                    input.meta.publisher_client_id.as_deref(),
                );
                if let Some(sid) = topic_info.stream_id_for_partition(part) {
                    let raw_batch = encode_mqtt_record_batch(&input, record_key, now_ms, false)?;
                    let validated = parse_and_validate_record_batch(
                        raw_batch.clone(),
                        topic_info.max_message_bytes.max(64) as usize,
                    )?;
                    let res = self
                        .log_manager
                        .append_record_batch(sid, topic_info.timestamp_type, validated, None)
                        .await?;
                    self.mesh.broadcast_peers(&MeshMsg::PartitionHwmAdvance {
                        stream_id: sid,
                        new_hwm: res.next_offset as u64,
                    });
                    canonical_stream_id = Some(sid);
                    canonical_offset = Some(res.base_offset as u64);
                    if raw_batch.len() <= INLINE_ADVANCE_MAX_BYTES {
                        canonical_batch_for_inline = Some(raw_batch);
                    }
                }
            }
        } else if input.meta.qos >= 1 {
            let (atg_sid, new_epoch) = self.atg.resolve_or_generalize(&input.topic).await?;
            if let Some(min_epoch) = new_epoch {
                self.mesh
                    .broadcast_peers(&MeshMsg::AtgAdvance { min_epoch });
            }
            let record_key = Bytes::copy_from_slice(input.topic.as_bytes());
            let raw_batch = encode_mqtt_record_batch(&input, record_key, now_ms, false)?;
            let validated = parse_and_validate_record_batch(raw_batch.clone(), usize::MAX)?;
            let res = self
                .log_manager
                .append_record_batch(atg_sid, TimestampType::CreateTime, validated, None)
                .await?;
            canonical_stream_id = Some(atg_sid);
            canonical_offset = Some(res.base_offset as u64);
            if raw_batch.len() <= INLINE_ADVANCE_MAX_BYTES {
                canonical_batch_for_inline = Some(raw_batch);
            }
        }

        // 2. Append concurrently to all secondary exchange-bound Kafka topics (`is_default = 0`).
        //    Tag with `__ls_copy = 1` whenever a canonical stream exists so MQTT tailers skip copies.
        let matched_kafka_binding = !stream_bindings.is_empty();
        let secondary_topic_ids: Vec<uuid::Uuid> = stream_bindings
            .into_iter()
            .filter_map(|(tid, _)| (Some(tid) != exact_kafka_topic).then_some(tid))
            .collect();
        if !secondary_topic_ids.is_empty() {
            let is_copy = canonical_stream_id.is_some();
            let futs = secondary_topic_ids.into_iter().map(|topic_id| {
                let input_ref = &input;
                async move {
                    let Some(topic_info) = self.catalog.get_topic_by_id(topic_id).await? else {
                        return Ok::<(), BrokerError>(());
                    };
                    let (part, record_key) = self.select_partition_and_key(
                        &topic_info,
                        &input_ref.topic,
                        input_ref.meta.publisher_client_id.as_deref(),
                    );
                    if let Some(sid) = topic_info.stream_id_for_partition(part) {
                        let raw_batch =
                            encode_mqtt_record_batch(input_ref, record_key, now_ms, is_copy)?;
                        let validated = parse_and_validate_record_batch(
                            raw_batch,
                            topic_info.max_message_bytes.max(64) as usize,
                        )?;
                        let res = self
                            .log_manager
                            .append_record_batch(sid, topic_info.timestamp_type, validated, None)
                            .await?;
                        self.mesh.broadcast_peers(&MeshMsg::PartitionHwmAdvance {
                            stream_id: sid,
                            new_hwm: res.next_offset as u64,
                        });
                    }
                    Ok(())
                }
            });
            for r in future::join_all(futs).await {
                r?;
            }
        }

        // 3. Fan out to live MQTT subscribers across the cluster via `BrokerMesh`.
        let matching_brokers = self.sub_router.match_brokers(&input.topic);
        let matched_normal_mqtt = !matching_brokers.is_empty();
        if input.meta.qos == 0 {
            if !matching_brokers.is_empty() {
                let msg = MeshMsg::DirectPublish {
                    topic: input.topic.clone(),
                    payload: input.payload.clone(),
                    meta: input.meta.clone(),
                };
                for broker_id in matching_brokers {
                    self.mesh.send_to_broker(broker_id, &msg);
                }
            }
        } else if let (Some(sid), Some(base_off)) = (canonical_stream_id, canonical_offset)
            && !matching_brokers.is_empty()
        {
            let msg = MeshMsg::StreamAdvance {
                stream_id: sid,
                routing_topic: input.topic.clone(),
                base_offset: base_off,
                next_offset: base_off + 1,
                inline_batch: canonical_batch_for_inline,
            };
            for broker_id in matching_brokers {
                self.mesh.send_to_broker(broker_id, &msg);
            }
        }

        // 4. Route `$share/{group}/{filter}` deliveries (1 target broker per matching share group).
        let shared_targets = self.sub_router.match_shared_targets(&input.topic);
        let matched_any_subscriber =
            matched_kafka_binding || matched_normal_mqtt || !shared_targets.is_empty();
        let shared_origin = canonical_stream_id.zip(canonical_offset);
        for (share_group, filter, target_broker) in shared_targets {
            let msg = MeshMsg::SharedDeliver {
                share_group,
                filter,
                topic: input.topic.clone(),
                payload: input.payload.clone(),
                meta: input.meta.clone(),
                stream_origin: shared_origin,
            };
            self.mesh.send_to_broker(target_broker, &msg);
        }

        Ok(MqttPublishOutcome {
            canonical_stream_id,
            canonical_offset,
            matched_any_subscriber,
        })
    }

    /// Resolve all LakeStream `StreamId`s (both Kafka bound partition streams and
    /// `AdaptiveTrieGeneralization` streams) that can hold records matching `filter`.
    pub async fn resolve_streams_for_filter(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<(StreamId, Option<String>)>, BrokerError> {
        let mut seen: HashSet<StreamId> = HashSet::new();
        let mut out: Vec<(StreamId, Option<String>)> = Vec::new();

        let topic_ids = self.bindings.overlapping_streams(filter);
        for tid in topic_ids {
            if let Some(topic_info) = self.catalog.get_topic_by_id(tid).await? {
                let fallback = kafka_topic_to_routing_filter(&topic_info.name);
                for pm in &topic_info.partitions {
                    if seen.insert(pm.stream_id) {
                        out.push((pm.stream_id, Some(fallback.clone())));
                    }
                }
            }
        }

        for sid in self.atg.match_streams(filter) {
            if seen.insert(sid) {
                out.push((sid, None));
            }
        }

        Ok(out)
    }
}

fn encode_mqtt_record_batch(
    input: &MqttPublishInput,
    record_key: Bytes,
    timestamp_ms: i64,
    is_secondary_copy: bool,
) -> Result<Bytes, BrokerError> {
    let mut headers = Vec::with_capacity(3);
    headers.push((MQTT_META_HEADER_KEY.to_string(), Some(input.meta.encode())));
    headers.push((
        TOPIC_HEADER_KEY.to_string(),
        Some(Bytes::copy_from_slice(input.topic.as_bytes())),
    ));
    if is_secondary_copy {
        headers.push((COPY_HEADER_KEY.to_string(), Some(Bytes::from_static(b"1"))));
    }
    let msg = CanonicalMessage {
        key: Some(record_key),
        value: Some(input.payload.clone()),
        headers,
        timestamp_ms,
    };
    encode_canonical_to_record_batch(&msg)
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
