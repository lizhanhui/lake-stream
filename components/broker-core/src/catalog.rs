use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;

use client::ClusterClient;
use common::types::{StorageClass, StreamId, TimestampType};
use futures_util::future;
use log::{info, warn};
use parking_lot::RwLock;
use snafu::ResultExt;
use sqlx::Row;
use uuid::Uuid;

use crate::config::BrokerConfig;
use crate::errors::{
    BrokerError, DatabaseSnafu, InvalidConfigSnafu, InvalidTopicSnafu, TopicAlreadyExistsSnafu,
    UnknownTopicIdSnafu, UnknownTopicSnafu,
};
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::metadata::BrokerMetadataStore;
use crate::routing::{
    BindingStore, DestinationType, MqttPartitionStrategy, kafka_topic_to_routing_filter,
    parse_exchange_filter,
};

const TOPIC_STATE_ACTIVE: u8 = 1;
const TOPIC_STATE_DELETING: u8 = 2;
const CACHE_TTL: Duration = Duration::from_secs(2);

/// Mapping of one logical partition index to its backing LakeStream [`StreamId`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMeta {
    pub partition: i32,
    pub stream_id: StreamId,
}

/// Full durable metadata for a unified topic/stream.
#[derive(Debug, Clone)]
pub struct TopicInfo {
    pub topic_id: Uuid,
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub retention_ms: i64,
    pub max_message_bytes: i32,
    pub mqtt_partition_strategy: MqttPartitionStrategy,
    pub partitions: Vec<PartitionMeta>,
}

impl TopicInfo {
    pub fn stream_id_for_partition(&self, partition: i32) -> Option<StreamId> {
        if partition < 0 {
            return None;
        }
        self.partitions
            .get(partition as usize)
            .filter(|p| p.partition == partition)
            .map(|p| p.stream_id)
            .or_else(|| {
                self.partitions
                    .iter()
                    .find(|p| p.partition == partition)
                    .map(|p| p.stream_id)
            })
    }
}

/// Parameters for creating a new topic.
#[derive(Debug, Clone)]
pub struct CreateTopicSpec {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub retention_ms: i64,
    pub max_message_bytes: i32,
    pub mqtt_partition_strategy: MqttPartitionStrategy,
    pub mqtt_bindings: Vec<String>,
    pub validate_only: bool,
}

#[derive(Default)]
struct CatalogCache {
    by_name: HashMap<String, (Arc<TopicInfo>, Instant)>,
    by_id: HashMap<Uuid, (Arc<TopicInfo>, Instant)>,
}

/// Manages topic lifecycle, partition-to-LakeStream provisioning, and metadata caching.
pub struct TopicCatalog {
    store: BrokerMetadataStore,
    cluster_client: Arc<ClusterClient>,
    bindings: Arc<BindingStore>,
    mesh: Arc<BrokerMesh>,
    config: BrokerConfig,
    cache: RwLock<CatalogCache>,
}

impl TopicCatalog {
    pub fn new(
        store: BrokerMetadataStore,
        cluster_client: Arc<ClusterClient>,
        bindings: Arc<BindingStore>,
        mesh: Arc<BrokerMesh>,
        config: BrokerConfig,
    ) -> Self {
        Self {
            store,
            cluster_client,
            bindings,
            mesh,
            config,
            cache: RwLock::new(CatalogCache::default()),
        }
    }

    pub fn config(&self) -> &BrokerConfig {
        &self.config
    }

    /// Validate Kafka topic naming rules.
    pub fn validate_topic_name(name: &str) -> Result<(), BrokerError> {
        if name.is_empty() || name.len() > 249 {
            return InvalidTopicSnafu {
                message: format!("topic name '{name}' must be 1..=249 characters"),
            }
            .fail();
        }
        if name == "." || name == ".." {
            return InvalidTopicSnafu {
                message: format!("topic name cannot be '{name}'"),
            }
            .fail();
        }
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return InvalidTopicSnafu {
                message: format!("topic name '{name}' contains illegal characters"),
            }
            .fail();
        }
        Ok(())
    }

    /// Create a topic, provision one LakeStream stream per partition, persist
    /// `broker_topic` + `broker_partition` + default `broker_binding` atomically.
    pub async fn create_topic(&self, spec: CreateTopicSpec) -> Result<Arc<TopicInfo>, BrokerError> {
        Self::validate_topic_name(&spec.name)?;
        if spec.num_partitions <= 0 {
            return InvalidConfigSnafu {
                message: format!("num_partitions must be >= 1, got {}", spec.num_partitions),
            }
            .fail();
        }
        if spec.replication_factor <= 0 {
            return InvalidConfigSnafu {
                message: format!(
                    "replication_factor must be >= 1, got {}",
                    spec.replication_factor
                ),
            }
            .fail();
        }
        if spec.max_message_bytes < 64 {
            return InvalidConfigSnafu {
                message: format!(
                    "max.message.bytes must be >= 64, got {}",
                    spec.max_message_bytes
                ),
            }
            .fail();
        }
        let validated_exchange_filters: Vec<String> = spec
            .mqtt_bindings
            .iter()
            .map(|f| parse_exchange_filter(f).map(|tf| tf.as_str().to_string()))
            .collect::<Result<_, _>>()?;

        // Fast-path existence check before allocating LakeStream streams.
        let existing = sqlx::query("SELECT 1 FROM broker_topic WHERE topic_name = ?")
            .bind(&spec.name)
            .fetch_optional(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "check existing topic",
            })?;
        if existing.is_some() {
            return TopicAlreadyExistsSnafu { topic: spec.name }.fail();
        }

        let topic_id = Uuid::new_v4();
        if spec.validate_only {
            return Ok(Arc::new(TopicInfo {
                topic_id,
                name: spec.name,
                num_partitions: spec.num_partitions,
                replication_factor: spec.replication_factor,
                storage_class: spec.storage_class,
                timestamp_type: spec.timestamp_type,
                retention_ms: spec.retention_ms,
                max_message_bytes: spec.max_message_bytes,
                mqtt_partition_strategy: spec.mqtt_partition_strategy,
                partitions: Vec::new(),
            }));
        }

        // Provision one LakeStream stream per partition.
        let rf = spec.replication_factor.min(u8::MAX as i16) as u8;
        let mut created_partitions: Vec<PartitionMeta> =
            Vec::with_capacity(spec.num_partitions as usize);

        for p in 0..spec.num_partitions {
            let stream_name = format!("t/{topic_id}/p/{p}");
            match self
                .cluster_client
                .create_stream_with_timestamp_type(
                    &stream_name,
                    rf,
                    spec.storage_class,
                    spec.timestamp_type,
                    self.config.partition_extent_policy(),
                )
                .await
            {
                Ok((stream_id, _, _, _)) => {
                    created_partitions.push(PartitionMeta {
                        partition: p,
                        stream_id,
                    });
                }
                Err(e) => {
                    // Compensate: delete already-created LakeStream streams.
                    self.cleanup_streams(&created_partitions).await;
                    return Err(e.into());
                }
            }
        }

        // Persist topic + partitions + default routing binding atomically in MySQL.
        let persist_res: Result<(), BrokerError> = async {
            let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
                message: "begin create_topic tx",
            })?;

            let insert_topic = sqlx::query(
                "INSERT INTO broker_topic
                 (topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy, state)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(topic_id.as_bytes().as_slice())
            .bind(&spec.name)
            .bind(spec.num_partitions)
            .bind(spec.replication_factor)
            .bind(spec.storage_class.as_u8())
            .bind(spec.timestamp_type.as_u8())
            .bind(spec.retention_ms)
            .bind(spec.max_message_bytes)
            .bind(spec.mqtt_partition_strategy as u8)
            .bind(TOPIC_STATE_ACTIVE)
            .execute(&mut *tx)
            .await;

            match insert_topic {
                Ok(_) => {}
                Err(sqlx::Error::Database(db_err)) if db_err.is_unique_violation() => {
                    let _ = tx.rollback().await;
                    return TopicAlreadyExistsSnafu {
                        topic: spec.name.clone(),
                    }
                    .fail();
                }
                Err(e) => {
                    let _ = tx.rollback().await;
                    return Err(e).context(DatabaseSnafu {
                        message: "insert broker_topic",
                    });
                }
            }

            for pm in &created_partitions {
                sqlx::query(
                    "INSERT INTO broker_partition (topic_id, partition_idx, stream_id)
                     VALUES (?, ?, ?)",
                )
                .bind(topic_id.as_bytes().as_slice())
                .bind(pm.partition)
                .bind(pm.stream_id.0)
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "insert broker_partition",
                })?;
            }

            let routing_filter = kafka_topic_to_routing_filter(&spec.name);
            sqlx::query(
                "INSERT IGNORE INTO broker_binding (topic_filter, destination_type, destination_id, is_default)
                 VALUES (?, ?, ?, 1)",
            )
            .bind(&routing_filter)
            .bind(DestinationType::Stream as u8)
            .bind(topic_id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "insert default broker_binding",
            })?;

            for ex_filter in &validated_exchange_filters {
                if ex_filter == &routing_filter {
                    continue;
                }
                sqlx::query(
                    "INSERT IGNORE INTO broker_binding (topic_filter, destination_type, destination_id, is_default)
                     VALUES (?, ?, ?, 0)",
                )
                .bind(ex_filter)
                .bind(DestinationType::Stream as u8)
                .bind(topic_id.as_bytes().as_slice())
                .execute(&mut *tx)
                .await
                .context(DatabaseSnafu {
                    message: "insert initial exchange broker_binding",
                })?;
            }

            tx.commit().await.context(DatabaseSnafu {
                message: "commit create_topic tx",
            })?;
            Ok(())
        }
        .await;

        if let Err(e) = persist_res {
            self.cleanup_streams(&created_partitions).await;
            return Err(e);
        }

        let info = Arc::new(TopicInfo {
            topic_id,
            name: spec.name.clone(),
            num_partitions: spec.num_partitions,
            replication_factor: spec.replication_factor,
            storage_class: spec.storage_class,
            timestamp_type: spec.timestamp_type,
            retention_ms: spec.retention_ms,
            max_message_bytes: spec.max_message_bytes,
            mqtt_partition_strategy: spec.mqtt_partition_strategy,
            partitions: created_partitions,
        });
        self.insert_cache(info.clone());
        let _ = self.bindings.reload().await;
        self.mesh.broadcast_peers(&MeshMsg::BindingInvalidate);
        info!(
            "created topic '{}' (id={}, partitions={}, rf={})",
            info.name, info.topic_id, info.num_partitions, info.replication_factor
        );
        Ok(info)
    }

    /// Auto-create a topic using broker defaults when enabled, handling concurrent races gracefully.
    pub async fn get_or_auto_create_topic(
        &self,
        name: &str,
    ) -> Result<Arc<TopicInfo>, BrokerError> {
        if let Some(t) = self.get_topic(name).await? {
            return Ok(t);
        }
        if !self.config.auto_create_topics_enable {
            return UnknownTopicSnafu {
                topic: name.to_string(),
            }
            .fail();
        }
        let spec = CreateTopicSpec {
            name: name.to_string(),
            num_partitions: self.config.default_num_partitions.max(1),
            replication_factor: self.config.default_replication_factor.max(1) as i16,
            storage_class: self.config.default_storage_class_enum(),
            timestamp_type: self.config.default_timestamp_type_enum(),
            retention_ms: self.config.default_retention_ms,
            max_message_bytes: self.config.max_message_bytes,
            mqtt_partition_strategy: MqttPartitionStrategy::Topic,
            mqtt_bindings: Vec::new(),
            validate_only: false,
        };
        match self.create_topic(spec).await {
            Ok(info) => Ok(info),
            Err(BrokerError::TopicAlreadyExists { .. }) => {
                self.invalidate_name(name);
                self.get_topic(name).await?.ok_or_else(|| {
                    UnknownTopicSnafu {
                        topic: name.to_string(),
                    }
                    .build()
                })
            }
            Err(e) => Err(e),
        }
    }

    /// Delete a topic by name: marks `TOPIC_STATE_DELETING`, deletes all backing LakeStream streams
    /// (failing closed on error so retries retain `broker_partition` rows, `KBC-005`), and only
    /// removes MySQL topic metadata once every stream is confirmed deleted.
    pub async fn delete_topic_by_name(&self, name: &str) -> Result<Arc<TopicInfo>, BrokerError> {
        let info = self
            .load_topic_by_name_for_delete(name)
            .await?
            .ok_or_else(|| {
                UnknownTopicSnafu {
                    topic: name.to_string(),
                }
                .build()
            })?;
        self.delete_topic_inner(&info).await?;
        Ok(info)
    }

    /// Delete a topic by UUID (supports retrying topics stuck in `TOPIC_STATE_DELETING`, `KBC-005`).
    pub async fn delete_topic_by_id(&self, topic_id: Uuid) -> Result<Arc<TopicInfo>, BrokerError> {
        let info = self
            .load_topic_by_id_for_delete(topic_id)
            .await?
            .ok_or_else(|| UnknownTopicIdSnafu { topic_id }.build())?;
        self.delete_topic_inner(&info).await?;
        Ok(info)
    }

    async fn delete_topic_inner(&self, info: &TopicInfo) -> Result<(), BrokerError> {
        // 1. Mark topic DELETING so it immediately disappears from Metadata / ListTopics while
        //    preserving `broker_partition` rows in case backing stream deletion fails (`KBC-005`).
        sqlx::query("UPDATE broker_topic SET state = ? WHERE topic_id = ?")
            .bind(TOPIC_STATE_DELETING)
            .bind(info.topic_id.as_bytes().as_slice())
            .execute(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "mark broker_topic DELETING",
            })?;

        self.evict_cache(&info.name, info.topic_id);
        let _ = self.bindings.reload().await;

        // 2. Delete all backing LakeStream streams BEFORE removing `broker_topic` / `broker_partition`.
        //    Treat `StorageError::UnknownStream` as idempotent success so retries after partial failure succeed.
        let results = future::join_all(info.partitions.iter().map(|pm| {
            let client = self.cluster_client.clone();
            let sid = pm.stream_id;
            async move {
                match client.delete_stream(sid).await {
                    Ok(()) => Ok(()),
                    Err(common::errors::StorageError::UnknownStream { .. }) => Ok(()),
                    Err(e) => Err(BrokerError::from(e)),
                }
            }
        }))
        .await;
        for r in results {
            r?;
        }

        // 3. All backing streams & S3 objects are gone: remove broker metadata atomically.
        let mut tx = self.store.pool().begin().await.context(DatabaseSnafu {
            message: "begin delete_topic tx",
        })?;

        sqlx::query("DELETE FROM broker_binding WHERE destination_id = ?")
            .bind(info.topic_id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete broker_binding for topic",
            })?;

        sqlx::query("DELETE FROM broker_committed_offset WHERE topic_id = ?")
            .bind(info.topic_id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete broker_committed_offset for topic",
            })?;

        sqlx::query("DELETE FROM broker_topic WHERE topic_id = ?")
            .bind(info.topic_id.as_bytes().as_slice())
            .execute(&mut *tx)
            .await
            .context(DatabaseSnafu {
                message: "delete broker_topic",
            })?;

        tx.commit().await.context(DatabaseSnafu {
            message: "commit delete_topic tx",
        })?;

        self.evict_cache(&info.name, info.topic_id);
        let _ = self.bindings.reload().await;
        self.mesh.broadcast_peers(&MeshMsg::BindingInvalidate);
        info!("deleted topic '{}' (id={})", info.name, info.topic_id);
        Ok(())
    }

    /// Update the `mqtt.partition.key` strategy for `topic_id` and broadcast invalidation to peers.
    pub async fn update_mqtt_partition_strategy(
        &self,
        topic_id: Uuid,
        strategy: MqttPartitionStrategy,
    ) -> Result<(), BrokerError> {
        sqlx::query("UPDATE broker_topic SET mqtt_partition_strategy = ? WHERE topic_id = ?")
            .bind(strategy as u8)
            .bind(topic_id.as_bytes().as_slice())
            .execute(self.store.pool())
            .await
            .context(DatabaseSnafu {
                message: "update broker_topic mqtt_partition_strategy",
            })?;
        self.invalidate_id(topic_id);
        self.mesh.broadcast_peers(&MeshMsg::BindingInvalidate);
        Ok(())
    }

    async fn cleanup_streams(&self, partitions: &[PartitionMeta]) {
        let futs = partitions.iter().map(|pm| {
            let client = self.cluster_client.clone();
            let sid = pm.stream_id;
            async move {
                if let Err(e) = client.delete_stream(sid).await {
                    warn!("best-effort delete_stream({sid}) failed: {e}");
                }
            }
        });
        future::join_all(futs).await;
    }

    /// Look up topic by name directly from MySQL (bypasses local cache for control-plane freshness, `KB-004`).
    pub async fn get_topic_fresh(&self, name: &str) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let loaded = self.load_topic_by_name(name).await?;
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_name(name);
        }
        Ok(loaded)
    }

    /// Look up topic by UUID directly from MySQL (bypasses local cache for control-plane freshness, `KB-004`).
    pub async fn get_topic_by_id_fresh(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let loaded = self.load_topic_by_id(topic_id).await?;
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_id(topic_id);
        }
        Ok(loaded)
    }

    /// Look up topic by name (cache-first with short TTL).
    pub async fn get_topic(&self, name: &str) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        {
            let guard = self.cache.read();
            if let Some((info, inserted_at)) = guard.by_name.get(name)
                && inserted_at.elapsed() < CACHE_TTL
            {
                return Ok(Some(info.clone()));
            }
        }
        let loaded = self.load_topic_by_name(name).await?;
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_name(name);
        }
        Ok(loaded)
    }

    /// Look up topic by UUID (cache-first with short TTL).
    pub async fn get_topic_by_id(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        {
            let guard = self.cache.read();
            if let Some((info, inserted_at)) = guard.by_id.get(&topic_id)
                && inserted_at.elapsed() < CACHE_TTL
            {
                return Ok(Some(info.clone()));
            }
        }
        let loaded = self.load_topic_by_id(topic_id).await?;
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        }
        Ok(loaded)
    }

    /// List all active topics from MySQL (refreshes local cache).
    pub async fn list_topics(&self) -> Result<Vec<Arc<TopicInfo>>, BrokerError> {
        let topic_rows = sqlx::query(
            "SELECT topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy
             FROM broker_topic
             WHERE state = ?
             ORDER BY topic_name ASC",
        )
        .bind(TOPIC_STATE_ACTIVE)
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "list broker_topic rows",
        })?;

        if topic_rows.is_empty() {
            return Ok(Vec::new());
        }

        let part_rows = sqlx::query(
            "SELECT topic_id, partition_idx, stream_id
             FROM broker_partition
             ORDER BY topic_id, partition_idx ASC",
        )
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "list broker_partition rows",
        })?;

        let mut parts_by_topic: HashMap<Uuid, Vec<PartitionMeta>> = HashMap::new();
        for pr in part_rows {
            let tid_bytes: Vec<u8> = pr.get("topic_id");
            if let Ok(tid) = Uuid::from_slice(&tid_bytes) {
                parts_by_topic.entry(tid).or_default().push(PartitionMeta {
                    partition: pr.get("partition_idx"),
                    stream_id: StreamId(pr.get::<u32, _>("stream_id")),
                });
            }
        }

        let mut result = Vec::with_capacity(topic_rows.len());
        for tr in topic_rows {
            let tid_bytes: Vec<u8> = tr.get("topic_id");
            let Ok(topic_id) = Uuid::from_slice(&tid_bytes) else {
                continue;
            };
            let mut partitions = parts_by_topic.remove(&topic_id).unwrap_or_default();
            partitions.sort_by_key(|p| p.partition);
            let info = Arc::new(TopicInfo {
                topic_id,
                name: tr.get("topic_name"),
                num_partitions: tr.get("num_partitions"),
                replication_factor: tr.get("replication_factor"),
                storage_class: StorageClass::from_u8(tr.get::<u8, _>("storage_class"))
                    .unwrap_or(StorageClass::S3),
                timestamp_type: TimestampType::from_u8(tr.get::<u8, _>("timestamp_type"))
                    .unwrap_or(TimestampType::CreateTime),
                retention_ms: tr.get("retention_ms"),
                max_message_bytes: tr.get("max_message_bytes"),
                mqtt_partition_strategy: MqttPartitionStrategy::from_u8(
                    tr.get::<u8, _>("mqtt_partition_strategy"),
                )
                .unwrap_or(MqttPartitionStrategy::Topic),
                partitions,
            });
            self.insert_cache(info.clone());
            result.push(info);
        }

        Ok(result)
    }

    async fn load_topic_by_name(&self, name: &str) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        self.load_topic_by_name_states(name, false).await
    }

    async fn load_topic_by_name_for_delete(
        &self,
        name: &str,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        self.load_topic_by_name_states(name, true).await
    }

    async fn load_topic_by_name_states(
        &self,
        name: &str,
        include_deleting: bool,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let query = if include_deleting {
            "SELECT topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy
             FROM broker_topic
             WHERE topic_name = ? AND state IN (?, ?)"
        } else {
            "SELECT topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy
             FROM broker_topic
             WHERE topic_name = ? AND state = ?"
        };
        let row = if include_deleting {
            sqlx::query(query)
                .bind(name)
                .bind(TOPIC_STATE_ACTIVE)
                .bind(TOPIC_STATE_DELETING)
                .fetch_optional(self.store.pool())
                .await
        } else {
            sqlx::query(query)
                .bind(name)
                .bind(TOPIC_STATE_ACTIVE)
                .fetch_optional(self.store.pool())
                .await
        }
        .context(DatabaseSnafu {
            message: "load topic by name",
        })?;

        let Some(tr) = row else {
            return Ok(None);
        };
        let tid_bytes: Vec<u8> = tr.get("topic_id");
        let topic_id = Uuid::from_slice(&tid_bytes).map_err(|e| {
            crate::errors::InternalSnafu {
                message: format!("corrupt topic_id UUID bytes: {e}"),
            }
            .build()
        })?;
        let partitions = self.load_partitions(topic_id).await?;
        Ok(Some(Arc::new(TopicInfo {
            topic_id,
            name: tr.get("topic_name"),
            num_partitions: tr.get("num_partitions"),
            replication_factor: tr.get("replication_factor"),
            storage_class: StorageClass::from_u8(tr.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3),
            timestamp_type: TimestampType::from_u8(tr.get::<u8, _>("timestamp_type"))
                .unwrap_or(TimestampType::CreateTime),
            retention_ms: tr.get("retention_ms"),
            max_message_bytes: tr.get("max_message_bytes"),
            mqtt_partition_strategy: MqttPartitionStrategy::from_u8(
                tr.get::<u8, _>("mqtt_partition_strategy"),
            )
            .unwrap_or(MqttPartitionStrategy::Topic),
            partitions,
        })))
    }

    async fn load_topic_by_id(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        self.load_topic_by_id_states(topic_id, false).await
    }

    async fn load_topic_by_id_for_delete(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        self.load_topic_by_id_states(topic_id, true).await
    }

    async fn load_topic_by_id_states(
        &self,
        topic_id: Uuid,
        include_deleting: bool,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let query = if include_deleting {
            "SELECT topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy
             FROM broker_topic
             WHERE topic_id = ? AND state IN (?, ?)"
        } else {
            "SELECT topic_id, topic_name, num_partitions, replication_factor, storage_class, timestamp_type, retention_ms, max_message_bytes, mqtt_partition_strategy
             FROM broker_topic
             WHERE topic_id = ? AND state = ?"
        };
        let row = if include_deleting {
            sqlx::query(query)
                .bind(topic_id.as_bytes().as_slice())
                .bind(TOPIC_STATE_ACTIVE)
                .bind(TOPIC_STATE_DELETING)
                .fetch_optional(self.store.pool())
                .await
        } else {
            sqlx::query(query)
                .bind(topic_id.as_bytes().as_slice())
                .bind(TOPIC_STATE_ACTIVE)
                .fetch_optional(self.store.pool())
                .await
        }
        .context(DatabaseSnafu {
            message: "load topic by id",
        })?;

        let Some(tr) = row else {
            return Ok(None);
        };
        let partitions = self.load_partitions(topic_id).await?;
        Ok(Some(Arc::new(TopicInfo {
            topic_id,
            name: tr.get("topic_name"),
            num_partitions: tr.get("num_partitions"),
            replication_factor: tr.get("replication_factor"),
            storage_class: StorageClass::from_u8(tr.get::<u8, _>("storage_class"))
                .unwrap_or(StorageClass::S3),
            timestamp_type: TimestampType::from_u8(tr.get::<u8, _>("timestamp_type"))
                .unwrap_or(TimestampType::CreateTime),
            retention_ms: tr.get("retention_ms"),
            max_message_bytes: tr.get("max_message_bytes"),
            mqtt_partition_strategy: MqttPartitionStrategy::from_u8(
                tr.get::<u8, _>("mqtt_partition_strategy"),
            )
            .unwrap_or(MqttPartitionStrategy::Topic),
            partitions,
        })))
    }

    async fn load_partitions(&self, topic_id: Uuid) -> Result<Vec<PartitionMeta>, BrokerError> {
        let rows = sqlx::query(
            "SELECT partition_idx, stream_id
             FROM broker_partition
             WHERE topic_id = ?
             ORDER BY partition_idx ASC",
        )
        .bind(topic_id.as_bytes().as_slice())
        .fetch_all(self.store.pool())
        .await
        .context(DatabaseSnafu {
            message: "load broker_partition rows",
        })?;

        Ok(rows
            .into_iter()
            .map(|r| PartitionMeta {
                partition: r.get("partition_idx"),
                stream_id: StreamId(r.get::<u32, _>("stream_id")),
            })
            .collect())
    }

    fn insert_cache(&self, info: Arc<TopicInfo>) {
        let now = Instant::now();
        let mut guard = self.cache.write();
        guard.by_name.insert(info.name.clone(), (info.clone(), now));
        guard.by_id.insert(info.topic_id, (info, now));
    }

    pub fn invalidate_name(&self, name: &str) {
        let mut guard = self.cache.write();
        if let Some((info, _)) = guard.by_name.remove(name) {
            guard.by_id.remove(&info.topic_id);
        }
    }

    pub fn invalidate_id(&self, topic_id: Uuid) {
        let mut guard = self.cache.write();
        if let Some((info, _)) = guard.by_id.remove(&topic_id) {
            guard.by_name.remove(&info.name);
        }
    }

    pub fn invalidate_all(&self) {
        let mut guard = self.cache.write();
        guard.by_name.clear();
        guard.by_id.clear();
    }

    fn evict_cache(&self, name: &str, topic_id: Uuid) {
        let mut guard = self.cache.write();
        guard.by_name.remove(name);
        guard.by_id.remove(&topic_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_kafka_topic_names() {
        assert!(TopicCatalog::validate_topic_name("orders.created").is_ok());
        assert!(TopicCatalog::validate_topic_name("my_topic-123").is_ok());
        assert!(TopicCatalog::validate_topic_name("").is_err());
        assert!(TopicCatalog::validate_topic_name(".").is_err());
        assert!(TopicCatalog::validate_topic_name("..").is_err());
        assert!(TopicCatalog::validate_topic_name("bad/topic").is_err());
        assert!(TopicCatalog::validate_topic_name("bad topic").is_err());
        assert!(TopicCatalog::validate_topic_name(&"a".repeat(250)).is_err());
    }
}
