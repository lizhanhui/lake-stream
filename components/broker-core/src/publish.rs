//! Unified cross-protocol publish & stream resolution engine (`PublishRouter`).
//!
//! Coordinates:
//! - Kafka `Produce` -> MQTT `StreamAdvance` wakeups (with ~30 ns zero-subscriber short-circuit)
//! - MQTT `PUBLISH` -> single canonical LakeStream home (1:1 Kafka binding vs `AdaptiveTrieGeneralization`),
//!   secondary wildcard Kafka bindings (`__ls_copy = 1`), and `BrokerMesh` live fan-out
//! - Unified `TopicFilter -> Vec<StreamId>` resolution across Kafka streams and `ATG` streams

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use common::types::{StreamId, TimestampType};

use crate::atg::AdaptiveTrieGeneralization;
use crate::catalog::TopicCatalog;
use crate::errors::BrokerError;
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::record_batch::{
    COPY_HEADER_KEY, CanonicalMessage, MQTT_META_HEADER_KEY, MqttRecordMeta, TOPIC_HEADER_KEY,
    encode_canonical_to_record_batch, parse_and_validate_record_batches,
};
use crate::routing::{
    BindingStore, TopicFilter, kafka_topic_to_routing_filter, murmur2_topic_partition,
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
    pub meta: MqttRecordMeta,
}

/// Durable storage outcome returned by [`PublishRouter::publish_mqtt`].
#[derive(Debug, Clone, Copy)]
pub struct MqttPublishOutcome {
    pub canonical_stream_id: Option<StreamId>,
    pub canonical_offset: Option<u64>,
}

/// Protocol-independent publish orchestrator shared by `protocol-kafka` and `protocol-mqtt`.
pub struct PublishRouter {
    catalog: Arc<TopicCatalog>,
    bindings: Arc<BindingStore>,
    atg: Arc<AdaptiveTrieGeneralization>,
    log_manager: Arc<PartitionLogManager>,
    sub_router: Arc<ClusterSubRouter>,
    mesh: Arc<BrokerMesh>,
}

impl PublishRouter {
    pub fn new(
        catalog: Arc<TopicCatalog>,
        bindings: Arc<BindingStore>,
        atg: Arc<AdaptiveTrieGeneralization>,
        log_manager: Arc<PartitionLogManager>,
        sub_router: Arc<ClusterSubRouter>,
        mesh: Arc<BrokerMesh>,
    ) -> Self {
        Self {
            catalog,
            bindings,
            atg,
            log_manager,
            sub_router,
            mesh,
        }
    }

    /// Hook called by `protocol-kafka` immediately after a Kafka `Produce` batch reaches quorum.
    ///
    /// - **Fast zero-subscriber short-circuit (~30 ns)**: when no broker has matching MQTT
    ///   subscribers for `kafka_topic_to_routing_filter(topic_name)`, returns immediately with
    ///   zero decompression, zero allocations, and zero mesh traffic.
    /// - Otherwise dispatches [`MeshMsg::StreamAdvance`] to every matching broker (including self).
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
        let routing_topic = kafka_topic_to_routing_filter(kafka_topic_name);
        let brokers = self.sub_router.match_brokers(&routing_topic);
        if brokers.is_empty() {
            return;
        }
        let msg = MeshMsg::StreamAdvance {
            stream_id,
            routing_topic,
            base_offset,
            next_offset,
            inline_batch: None,
        };
        for broker_id in brokers {
            self.mesh.send_to_broker(broker_id, &msg);
        }
    }

    /// Publish an MQTT (or Last Will) message through the unified routing core:
    ///
    /// - **Single Canonical Home Rule**:
    ///   - If `topic` matches a 1:1 Kafka stream binding (`binding.filter == topic`), that Kafka
    ///     partition stream is the canonical durable home (`ATG` is skipped).
    ///   - Otherwise, for `qos >= 1`, `AdaptiveTrieGeneralization` resolves/provisions `atg/{hash}`
    ///     as the single canonical durable home.
    ///   - Additional wildcard-bound Kafka streams (e.g., `sensors/# -> sensor.telemetry`) receive
    ///     an append tagged with `("__ls_copy", b"1")` so Kafka consumers read them natively while
    ///     MQTT `StreamTailer` skips duplicate copies.
    /// - **QoS 0**: appends to bound Kafka streams (if any) and pushes 1-hop `DirectPublish` +
    ///   `SharedDeliver` over `BrokerMesh` with zero LakeStream writes when unbound.
    /// - **QoS 1 / 2**: quorum-appends to canonical stream and emits `StreamAdvance` (embedding
    ///   `inline_batch` when `<= 4 KiB`) to all matching brokers.
    pub async fn publish_mqtt(
        &self,
        input: MqttPublishInput,
    ) -> Result<MqttPublishOutcome, BrokerError> {
        let now_ms = unix_now_ms() as i64;
        let stream_bindings = self.bindings.match_stream_bindings(&input.topic);
        let exact_kafka_topic = stream_bindings
            .iter()
            .find(|(_, is_exact)| *is_exact)
            .map(|(tid, _)| *tid);

        let mut canonical_stream_id: Option<StreamId> = None;
        let mut canonical_offset: Option<u64> = None;
        let mut canonical_batch_for_inline: Option<Bytes> = None;

        // 1. Append to canonical durable home if QoS >= 1 OR if 1:1 Kafka topic exists.
        if let Some(topic_id) = exact_kafka_topic {
            if let Some(topic_info) = self.catalog.get_topic_by_id(topic_id).await? {
                let part =
                    murmur2_topic_partition(input.topic.as_bytes(), topic_info.num_partitions);
                if let Some(sid) = topic_info.stream_id_for_partition(part) {
                    let raw_batch = encode_mqtt_record_batch(&input, now_ms, false)?;
                    let validated = parse_and_validate_record_batches(
                        raw_batch.clone(),
                        topic_info.max_message_bytes.max(64) as usize,
                    )?;
                    let res = self
                        .log_manager
                        .append_record_batches(sid, topic_info.timestamp_type, validated)
                        .await?;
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
            let raw_batch = encode_mqtt_record_batch(&input, now_ms, false)?;
            let validated = parse_and_validate_record_batches(raw_batch.clone(), usize::MAX)?;
            let res = self
                .log_manager
                .append_record_batches(atg_sid, TimestampType::CreateTime, validated)
                .await?;
            canonical_stream_id = Some(atg_sid);
            canonical_offset = Some(res.base_offset as u64);
            if raw_batch.len() <= INLINE_ADVANCE_MAX_BYTES {
                canonical_batch_for_inline = Some(raw_batch);
            }
        }

        // 2. Append secondary copies (`__ls_copy = 1`) to any additional wildcard-bound Kafka streams.
        let mut seen_topics = HashSet::new();
        if let Some(tid) = exact_kafka_topic {
            seen_topics.insert(tid);
        }
        for (topic_id, _) in stream_bindings {
            if !seen_topics.insert(topic_id) {
                continue;
            }
            if let Some(topic_info) = self.catalog.get_topic_by_id(topic_id).await? {
                let part =
                    murmur2_topic_partition(input.topic.as_bytes(), topic_info.num_partitions);
                if let Some(sid) = topic_info.stream_id_for_partition(part) {
                    let is_copy = canonical_stream_id.is_some();
                    let raw_batch = encode_mqtt_record_batch(&input, now_ms, is_copy)?;
                    let validated = parse_and_validate_record_batches(
                        raw_batch,
                        topic_info.max_message_bytes.max(64) as usize,
                    )?;
                    let _ = self
                        .log_manager
                        .append_record_batches(sid, topic_info.timestamp_type, validated)
                        .await?;
                }
            }
        }

        // 3. Fan out to live subscribers across the cluster via `BrokerMesh`.
        let matching_brokers = self.sub_router.match_brokers(&input.topic);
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
        })
    }

    /// Resolve all LakeStream `StreamId`s (both Kafka bound partition streams and
    /// `AdaptiveTrieGeneralization` streams) that can hold records matching `filter`.
    ///
    /// Returns `(stream_id, fallback_routing_topic_if_kafka)` pairs.
    pub async fn resolve_streams_for_filter(
        &self,
        filter: &TopicFilter,
    ) -> Result<Vec<(StreamId, Option<String>)>, BrokerError> {
        let mut seen: HashSet<StreamId> = HashSet::new();
        let mut out: Vec<(StreamId, Option<String>)> = Vec::new();

        // 1. Overlapping Kafka bound streams from BindingStore + TopicCatalog.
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

        // 2. Matching `AdaptiveTrieGeneralization` streams.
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
        key: Some(Bytes::copy_from_slice(input.topic.as_bytes())),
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
