use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use quanta::Instant;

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

#[derive(Clone)]
struct CacheEntry {
    info: Arc<TopicInfo>,
    inserted_at: Instant,
    refreshing: Arc<AtomicBool>,
}

struct ResetBoolOnDrop(Arc<AtomicBool>);

impl Drop for ResetBoolOnDrop {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

#[derive(Default)]
struct CatalogCache {
    /// Incremented on every explicit mutation/invalidation so an in-flight
    /// background refresh cannot resurrect a deleted topic or overwrite newer data.
    generation: u64,
    by_name: HashMap<String, CacheEntry>,
    by_id: HashMap<Uuid, CacheEntry>,
}

impl CatalogCache {
    fn insert_entry(&mut self, info: Arc<TopicInfo>, now: Instant, bump_generation: bool) {
        if bump_generation {
            self.generation = self.generation.wrapping_add(1);
        }
        let refreshing = Arc::new(AtomicBool::new(false));
        let entry = CacheEntry {
            info: Arc::clone(&info),
            inserted_at: now,
            refreshing,
        };
        self.by_name.insert(info.name.clone(), entry.clone());
        self.by_id.insert(info.topic_id, entry);
    }

    fn apply_background_refresh(
        &mut self,
        start_gen: u64,
        key_name: Option<&str>,
        key_id: Option<Uuid>,
        result: Result<Option<Arc<TopicInfo>>, ()>,
        now: Instant,
    ) {
        if self.generation != start_gen {
            return;
        }
        match result {
            Ok(Some(info)) => {
                self.insert_entry(info, now, false);
            }
            Ok(None) => {
                self.generation = self.generation.wrapping_add(1);
                if let Some(name) = key_name
                    && let Some(prev) = self.by_name.remove(name)
                {
                    self.by_id.remove(&prev.info.topic_id);
                }
                if let Some(id) = key_id
                    && let Some(prev) = self.by_id.remove(&id)
                {
                    self.by_name.remove(&prev.info.name);
                }
            }
            Err(()) => {
                // Back off for another CACHE_TTL on transient DB errors rather than
                // spawning a refresh on every single Produce/Fetch request.
                if let Some(name) = key_name
                    && let Some(entry) = self.by_name.get_mut(name)
                {
                    entry.inserted_at = now;
                    if let Some(id_entry) = self.by_id.get_mut(&entry.info.topic_id) {
                        id_entry.inserted_at = now;
                    }
                } else if let Some(id) = key_id
                    && let Some(entry) = self.by_id.get_mut(&id)
                {
                    entry.inserted_at = now;
                    if let Some(name_entry) = self.by_name.get_mut(&entry.info.name) {
                        name_entry.inserted_at = now;
                    }
                }
            }
        }
    }
}

/// Manages topic lifecycle, partition-to-LakeStream provisioning, and metadata caching.
pub struct TopicCatalog {
    store: BrokerMetadataStore,
    cluster_client: Arc<ClusterClient>,
    bindings: Arc<BindingStore>,
    mesh: Arc<BrokerMesh>,
    config: BrokerConfig,
    cache: Arc<RwLock<CatalogCache>>,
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
            cache: Arc::new(RwLock::new(CatalogCache::default())),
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
        validate_batch_limit(
            spec.max_message_bytes,
            self.config.default_max_extent_capacity,
        )?;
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
                .create_stream(
                    &stream_name,
                    rf,
                    spec.storage_class,
                    spec.timestamp_type,
                    self.config.partition_extent_policy(),
                )
                .await
            {
                Ok(stream_id) => {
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

    /// Look up topic by name (cache-first with stale-while-revalidate background refresh).
    ///
    /// Hot `Produce` and `Fetch` requests return immediately from cache even after
    /// `CACHE_TTL` expires while at most one background task reloads from MySQL.
    /// Explicit mutations broadcast `MeshMsg::BindingInvalidate`, and deleted streams
    /// also self-heal immediately via `UnknownStream` -> `get_topic_fresh` (`KB-004`).
    pub async fn get_topic(&self, name: &str) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let mut spawn_refresh = None;
        {
            let guard = self.cache.read();
            if let Some(entry) = guard.by_name.get(name) {
                let info = Arc::clone(&entry.info);
                if entry.inserted_at.elapsed() >= CACHE_TTL
                    && entry
                        .refreshing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                {
                    spawn_refresh = Some((guard.generation, Arc::clone(&entry.refreshing)));
                }
                drop(guard);
                if let Some((start_gen, refreshing)) = spawn_refresh {
                    let store = self.store.clone();
                    let cache = Arc::clone(&self.cache);
                    let topic_name = name.to_string();
                    tokio::spawn(async move {
                        let _reset = ResetBoolOnDrop(refreshing);
                        let res = match load_topic_by_name_from_store(&store, &topic_name, false)
                            .await
                        {
                            Ok(v) => Ok(v),
                            Err(e) => {
                                warn!(
                                    "background topic cache refresh failed for '{topic_name}': {e}"
                                );
                                Err(())
                            }
                        };
                        let now = Instant::now();
                        cache.write().apply_background_refresh(
                            start_gen,
                            Some(&topic_name),
                            None,
                            res,
                            now,
                        );
                    });
                }
                return Ok(Some(info));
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

    /// Look up topic by UUID (cache-first with stale-while-revalidate background refresh).
    pub async fn get_topic_by_id(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let mut spawn_refresh = None;
        {
            let guard = self.cache.read();
            if let Some(entry) = guard.by_id.get(&topic_id) {
                let info = Arc::clone(&entry.info);
                if entry.inserted_at.elapsed() >= CACHE_TTL
                    && entry
                        .refreshing
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
                        .is_ok()
                {
                    spawn_refresh = Some((guard.generation, Arc::clone(&entry.refreshing)));
                }
                drop(guard);
                if let Some((start_gen, refreshing)) = spawn_refresh {
                    let store = self.store.clone();
                    let cache = Arc::clone(&self.cache);
                    tokio::spawn(async move {
                        let _reset = ResetBoolOnDrop(refreshing);
                        let res = match load_topic_by_id_from_store(&store, topic_id, false).await {
                            Ok(v) => Ok(v),
                            Err(e) => {
                                warn!(
                                    "background topic cache refresh failed for id {topic_id}: {e}"
                                );
                                Err(())
                            }
                        };
                        let now = Instant::now();
                        cache.write().apply_background_refresh(
                            start_gen,
                            None,
                            Some(topic_id),
                            res,
                            now,
                        );
                    });
                }
                return Ok(Some(info));
            }
        }
        let loaded = self.load_topic_by_id(topic_id).await?;
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_id(topic_id);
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
        load_topic_by_name_from_store(&self.store, name, false).await
    }

    async fn load_topic_by_name_for_delete(
        &self,
        name: &str,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        load_topic_by_name_from_store(&self.store, name, true).await
    }

    async fn load_topic_by_id(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        load_topic_by_id_from_store(&self.store, topic_id, false).await
    }

    async fn load_topic_by_id_for_delete(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        load_topic_by_id_from_store(&self.store, topic_id, true).await
    }

    fn insert_cache(&self, info: Arc<TopicInfo>) {
        let now = Instant::now();
        self.cache.write().insert_entry(info, now, true);
    }

    pub fn invalidate_name(&self, name: &str) {
        let mut guard = self.cache.write();
        guard.generation = guard.generation.wrapping_add(1);
        if let Some(entry) = guard.by_name.remove(name) {
            guard.by_id.remove(&entry.info.topic_id);
        }
    }

    pub fn invalidate_id(&self, topic_id: Uuid) {
        let mut guard = self.cache.write();
        guard.generation = guard.generation.wrapping_add(1);
        if let Some(entry) = guard.by_id.remove(&topic_id) {
            guard.by_name.remove(&entry.info.name);
        }
    }

    pub fn invalidate_all(&self) {
        let mut guard = self.cache.write();
        guard.generation = guard.generation.wrapping_add(1);
        guard.by_name.clear();
        guard.by_id.clear();
    }

    fn evict_cache(&self, name: &str, topic_id: Uuid) {
        let mut guard = self.cache.write();
        guard.generation = guard.generation.wrapping_add(1);
        guard.by_name.remove(name);
        guard.by_id.remove(&topic_id);
    }
}

async fn load_topic_by_name_from_store(
    store: &BrokerMetadataStore,
    name: &str,
    include_deleting: bool,
) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
    let query = if include_deleting {
        "SELECT t.topic_id, t.topic_name, t.num_partitions, t.replication_factor, t.storage_class,
                t.timestamp_type, t.retention_ms, t.max_message_bytes, t.mqtt_partition_strategy,
                p.partition_idx, p.stream_id
         FROM broker_topic t
         LEFT JOIN broker_partition p ON p.topic_id = t.topic_id
         WHERE t.topic_name = ? AND t.state IN (?, ?)
         ORDER BY p.partition_idx ASC"
    } else {
        "SELECT t.topic_id, t.topic_name, t.num_partitions, t.replication_factor, t.storage_class,
                t.timestamp_type, t.retention_ms, t.max_message_bytes, t.mqtt_partition_strategy,
                p.partition_idx, p.stream_id
         FROM broker_topic t
         LEFT JOIN broker_partition p ON p.topic_id = t.topic_id
         WHERE t.topic_name = ? AND t.state = ?
         ORDER BY p.partition_idx ASC"
    };
    let rows = if include_deleting {
        sqlx::query(query)
            .bind(name)
            .bind(TOPIC_STATE_ACTIVE)
            .bind(TOPIC_STATE_DELETING)
            .fetch_all(store.pool())
            .await
    } else {
        sqlx::query(query)
            .bind(name)
            .bind(TOPIC_STATE_ACTIVE)
            .fetch_all(store.pool())
            .await
    }
    .context(DatabaseSnafu {
        message: "load topic by name",
    })?;

    decode_joined_topic_rows(&rows)
}

async fn load_topic_by_id_from_store(
    store: &BrokerMetadataStore,
    topic_id: Uuid,
    include_deleting: bool,
) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
    let query = if include_deleting {
        "SELECT t.topic_id, t.topic_name, t.num_partitions, t.replication_factor, t.storage_class,
                t.timestamp_type, t.retention_ms, t.max_message_bytes, t.mqtt_partition_strategy,
                p.partition_idx, p.stream_id
         FROM broker_topic t
         LEFT JOIN broker_partition p ON p.topic_id = t.topic_id
         WHERE t.topic_id = ? AND t.state IN (?, ?)
         ORDER BY p.partition_idx ASC"
    } else {
        "SELECT t.topic_id, t.topic_name, t.num_partitions, t.replication_factor, t.storage_class,
                t.timestamp_type, t.retention_ms, t.max_message_bytes, t.mqtt_partition_strategy,
                p.partition_idx, p.stream_id
         FROM broker_topic t
         LEFT JOIN broker_partition p ON p.topic_id = t.topic_id
         WHERE t.topic_id = ? AND t.state = ?
         ORDER BY p.partition_idx ASC"
    };
    let rows = if include_deleting {
        sqlx::query(query)
            .bind(topic_id.as_bytes().as_slice())
            .bind(TOPIC_STATE_ACTIVE)
            .bind(TOPIC_STATE_DELETING)
            .fetch_all(store.pool())
            .await
    } else {
        sqlx::query(query)
            .bind(topic_id.as_bytes().as_slice())
            .bind(TOPIC_STATE_ACTIVE)
            .fetch_all(store.pool())
            .await
    }
    .context(DatabaseSnafu {
        message: "load topic by id",
    })?;

    decode_joined_topic_rows(&rows)
}

fn decode_joined_topic_rows(
    rows: &[sqlx::mysql::MySqlRow],
) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let tid_bytes: Vec<u8> = first.get("topic_id");
    let topic_id = Uuid::from_slice(&tid_bytes).map_err(|e| {
        crate::errors::InternalSnafu {
            message: format!("corrupt topic_id UUID bytes: {e}"),
        }
        .build()
    })?;
    let mut partitions = Vec::with_capacity(rows.len());
    for row in rows {
        let partition: Option<i32> = row.get("partition_idx");
        let stream_id: Option<u32> = row.get("stream_id");
        if let (Some(partition), Some(stream_id)) = (partition, stream_id) {
            partitions.push(PartitionMeta {
                partition,
                stream_id: StreamId(stream_id),
            });
        }
    }
    Ok(Some(Arc::new(TopicInfo {
        topic_id,
        name: first.get("topic_name"),
        num_partitions: first.get("num_partitions"),
        replication_factor: first.get("replication_factor"),
        storage_class: StorageClass::from_u8(first.get::<u8, _>("storage_class"))
            .unwrap_or(StorageClass::S3),
        timestamp_type: TimestampType::from_u8(first.get::<u8, _>("timestamp_type"))
            .unwrap_or(TimestampType::CreateTime),
        retention_ms: first.get("retention_ms"),
        max_message_bytes: first.get("max_message_bytes"),
        mqtt_partition_strategy: MqttPartitionStrategy::from_u8(
            first.get::<u8, _>("mqtt_partition_strategy"),
        )
        .unwrap_or(MqttPartitionStrategy::Topic),
        partitions,
    })))
}

/// A topic must admit its largest encoded batch as one framed entry.
fn validate_batch_limit(limit: i32, max_capacity: u32) -> Result<(), BrokerError> {
    let capacity = if max_capacity == 0 {
        common::config::DEFAULT_MAX_EXTENT_CAPACITY
    } else {
        max_capacity
    };
    let max = (capacity as usize)
        .min(common::types::max_framed_append_bytes(0))
        .saturating_sub(common::types::ENTRY_HEADER_SIZE);
    if limit < 64 || limit as usize > max {
        return InvalidConfigSnafu {message: format!("max.message.bytes must be in 64..={max} for the configured extent and RPC limits, got {limit}")}.fail();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_limit_accounts_for_framing_and_default_capacity() {
        assert!(validate_batch_limit(1_048_588, 0).is_ok());
        assert!(validate_batch_limit(1008, 1024).is_ok());
        assert!(validate_batch_limit(1009, 1024).is_err());
        assert!(validate_batch_limit(64 * 1024 * 1024, 0).is_err());
    }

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

    fn sample_topic(id: Uuid, name: &str, max_bytes: i32) -> Arc<TopicInfo> {
        Arc::new(TopicInfo {
            topic_id: id,
            name: name.to_string(),
            num_partitions: 1,
            replication_factor: 3,
            storage_class: StorageClass::Memory,
            timestamp_type: TimestampType::CreateTime,
            retention_ms: 604_800_000,
            max_message_bytes: max_bytes,
            mqtt_partition_strategy: MqttPartitionStrategy::Topic,
            partitions: vec![PartitionMeta {
                partition: 0,
                stream_id: StreamId(1),
            }],
        })
    }

    #[test]
    fn catalog_cache_swr_respects_generation_guard() {
        let mut cache = CatalogCache::default();
        let id = Uuid::new_v4();
        let t0 = Instant::now();
        cache.insert_entry(sample_topic(id, "orders", 1024), t0, true);
        let gen_before_invalidation = cache.generation;

        // Explicit invalidation bumps generation; an in-flight background refresh
        // captured before the invalidation must not resurrect the evicted topic.
        cache.generation = cache.generation.wrapping_add(1);
        cache.by_name.remove("orders");
        cache.by_id.remove(&id);

        cache.apply_background_refresh(
            gen_before_invalidation,
            Some("orders"),
            None,
            Ok(Some(sample_topic(id, "orders", 2048))),
            Instant::now(),
        );
        assert!(!cache.by_name.contains_key("orders"));
        assert!(!cache.by_id.contains_key(&id));

        // Matching generation updates both indices in place.
        cache.insert_entry(sample_topic(id, "orders", 1024), t0, true);
        let current_gen = cache.generation;
        cache.apply_background_refresh(
            current_gen,
            Some("orders"),
            None,
            Ok(Some(sample_topic(id, "orders", 4096))),
            Instant::now(),
        );
        assert_eq!(cache.by_name["orders"].info.max_message_bytes, 4096);
        assert_eq!(cache.by_id[&id].info.max_message_bytes, 4096);

        // Background refresh observing deletion evicts both indices.
        cache.apply_background_refresh(current_gen, Some("orders"), None, Ok(None), Instant::now());
        assert!(!cache.by_name.contains_key("orders"));
        assert!(!cache.by_id.contains_key(&id));
    }
}
