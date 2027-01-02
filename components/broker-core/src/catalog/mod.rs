//! Unified topic catalog backed by Partition Manager metadata and LakeStream StreamManager.

mod cache;
#[cfg(test)]
mod tests;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use client::ClusterClient;
use common::topic_fence::TopicCreateToken;
use common::types::{ExtentPolicy, StorageClass, StreamId, TimestampType};
use log::{info, warn};
use parking_lot::RwLock;
use partition_client::BrokerClientError;
use partition_client::broker::{
    BrokerCaller, BrokerError as PmBrokerError, BrokerMutation, BrokerQuery, BrokerResult,
    TopicDescriptor, TopicExtentPolicy, TopicLookupKey, TopicSpec as PmTopicSpec, TopicState,
    TopicWorkRecord,
};
use quanta::Instant;
use uuid::Uuid;

use self::cache::{CatalogCache, ResetBoolOnDrop};
use crate::config::BrokerConfig;
use crate::errors::{
    BrokerError, InvalidConfigSnafu, InvalidTopicSnafu, MetadataSnafu, TopicAlreadyExistsSnafu,
    UnknownTopicIdSnafu, UnknownTopicSnafu,
};
use crate::mesh::{BrokerMesh, MeshMsg};
use crate::metadata::BrokerMetadataStore;
use crate::routing::{
    BindingStore, MqttPartitionStrategy, kafka_topic_to_routing_filter, parse_exchange_filter,
};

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

fn descriptor_to_info(d: TopicDescriptor) -> Arc<TopicInfo> {
    let mut partitions: Vec<PartitionMeta> = d
        .partitions
        .into_iter()
        .map(|p| PartitionMeta {
            partition: p.partition_idx,
            stream_id: StreamId(p.stream_id),
        })
        .collect();
    partitions.sort_by_key(|p| p.partition);
    Arc::new(TopicInfo {
        topic_id: d.topic_id,
        name: d.name,
        num_partitions: d.num_partitions,
        replication_factor: d.replication_factor,
        storage_class: StorageClass::from_u8(d.storage_class).unwrap_or(StorageClass::S3),
        timestamp_type: TimestampType::from_u8(d.timestamp_type)
            .unwrap_or(TimestampType::CreateTime),
        retention_ms: d.retention_ms,
        max_message_bytes: d.max_message_bytes,
        mqtt_partition_strategy: MqttPartitionStrategy::from_u8(d.mqtt_partition_strategy)
            .unwrap_or(MqttPartitionStrategy::Topic),
        partitions,
    })
}

fn to_pm_extent(p: ExtentPolicy) -> TopicExtentPolicy {
    TopicExtentPolicy {
        min_capacity: p.min_capacity,
        max_capacity: p.max_capacity,
        cache: p.cache > 0,
        scale_factor: u16::from(p.scale_factor),
        enable_extent_pool: p.enable_extent_pool,
    }
}

fn from_pm_extent(p: TopicExtentPolicy) -> ExtentPolicy {
    ExtentPolicy {
        min_capacity: p.min_capacity,
        max_capacity: p.max_capacity,
        cache: if p.cache { 4 } else { 0 },
        scale_factor: p.scale_factor.min(u8::MAX as u16) as u8,
        enable_extent_pool: p.enable_extent_pool,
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

    /// Validate Kafka topic name rules (1..=249 bytes, `[a-zA-Z0-9._-]`, not `.` or `..`).
    pub fn validate_topic_name(name: &str) -> Result<(), BrokerError> {
        if name.is_empty() || name.len() > 249 {
            return InvalidTopicSnafu {
                message: format!("topic name '{name}' must be 1..=249 bytes"),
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
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
        {
            return InvalidTopicSnafu {
                message: format!("topic name '{name}' contains illegal characters"),
            }
            .fail();
        }
        Ok(())
    }

    /// Create a topic through PM's two-phase provisioning state machine and SM's token-fenced
    /// stream creation.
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

        let topic_id = Uuid::new_v4();
        if spec.validate_only {
            if self.get_topic_fresh(&spec.name).await?.is_some() {
                return TopicAlreadyExistsSnafu { topic: spec.name }.fail();
            }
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

        let op_id = Uuid::new_v4();
        let extent_policy = self.config.partition_extent_policy();
        let default_filter = kafka_topic_to_routing_filter(&spec.name);
        let pm_spec = PmTopicSpec {
            name: spec.name.clone(),
            num_partitions: spec.num_partitions,
            replication_factor: spec.replication_factor,
            storage_class: spec.storage_class.as_u8(),
            timestamp_type: spec.timestamp_type.as_u8(),
            retention_ms: spec.retention_ms,
            max_message_bytes: spec.max_message_bytes,
            mqtt_partition_strategy: spec.mqtt_partition_strategy as u8,
            extent_policy: to_pm_extent(extent_policy),
            default_filter,
            initial_custom_filters: validated_exchange_filters,
            staged_bindings_gen: None,
        };

        let peer = self.store.local_peer()?;
        let begin = match self
            .store
            .client()
            .mutate(
                BrokerCaller::Registered(peer),
                BrokerMutation::BeginTopic {
                    op_id,
                    topic_id,
                    spec: pm_spec,
                },
                None,
            )
            .await
        {
            Ok((BrokerResult::BeginTopic(r), _)) => r,
            Err(BrokerClientError::Broker(
                PmBrokerError::TopicAlreadyActive { .. }
                | PmBrokerError::TopicInProgress { .. }
                | PmBrokerError::Exists,
            )) => {
                return TopicAlreadyExistsSnafu { topic: spec.name }.fail();
            }
            Err(e) => return Err(e.into()),
            Ok(other) => {
                return MetadataSnafu {
                    message: format!("unexpected BeginTopic reply: {other:?}"),
                }
                .fail();
            }
        };

        let sm_token = TopicCreateToken {
            namespace_id: *begin.token.namespace_id.as_bytes(),
            provision_seq: begin.token.provision_seq,
        };
        let rf = spec.replication_factor.min(u8::MAX as i16) as u8;
        let mut created_partitions = Vec::with_capacity(spec.num_partitions as usize);

        for p in 0..spec.num_partitions {
            let stream_name = format!("t/{topic_id}/p/{p}");
            let sid = match self
                .cluster_client
                .create_topic_stream(
                    &stream_name,
                    rf,
                    spec.storage_class,
                    spec.timestamp_type,
                    extent_policy,
                    sm_token,
                )
                .await
            {
                Ok(sid) => sid,
                Err(common::errors::StorageError::StreamAlreadyExists { .. }) => {
                    let (existing_sid, desc_spec) = self
                        .cluster_client
                        .describe_stream_spec_by_name(&stream_name)
                        .await?;
                    if let Some(ds) = desc_spec
                        && (ds.topic_token != Some(sm_token)
                            || ds.replication_factor != rf
                            || ds.storage_class != spec.storage_class
                            || ds.timestamp_type != spec.timestamp_type)
                    {
                        return MetadataSnafu {
                            message: format!("conflicting existing SM stream for '{stream_name}'"),
                        }
                        .fail();
                    }
                    existing_sid
                }
                Err(e) => {
                    return Err(e.into());
                }
            };

            self.store
                .mutate_registered(BrokerMutation::RecordPartition {
                    op_id,
                    topic_id,
                    partition_idx: p,
                    stream_id: sid.0,
                })
                .await?;
            created_partitions.push(PartitionMeta {
                partition: p,
                stream_id: sid,
            });
        }

        self.store
            .mutate_registered(BrokerMutation::PublishTopic {
                op_id,
                topic_id,
                bindings_gen: begin.bindings_gen,
            })
            .await?;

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

    /// Auto-create a topic using broker defaults when enabled, handling concurrent Provisioning
    /// and Active races cleanly.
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
                // Concurrent creator may still be finishing Provisioning -> PublishTopic;
                // poll briefly before reporting UnknownTopic.
                self.invalidate_name(name);
                for _ in 0..20 {
                    if let Some(info) = self.get_topic_fresh(name).await? {
                        return Ok(info);
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                UnknownTopicSnafu {
                    topic: name.to_string(),
                }
                .fail()
            }
            Err(e) => Err(e),
        }
    }

    /// Delete a topic by name through PM's fenced deletion sequence.
    pub async fn delete_topic_by_name(&self, name: &str) -> Result<Arc<TopicInfo>, BrokerError> {
        if let Some(desc) = self.load_descriptor_by_name(name).await? {
            let info = descriptor_to_info(desc.clone());
            self.begin_and_finish_delete(desc.topic_id, desc.topic_version, &info)
                .await?;
            return Ok(info);
        }
        // Check pending Deleting work with matching name so retries converge.
        if let Some(work) = self.find_pending_topic_by_name(name).await?
            && work.state == TopicState::Deleting
        {
            let info = work_to_info(&work);
            self.finish_delete_work(&work, &info).await?;
            return Ok(info);
        }
        UnknownTopicSnafu {
            topic: name.to_string(),
        }
        .fail()
    }

    /// Delete a topic by UUID (supports retrying topics stuck in `Deleting`).
    pub async fn delete_topic_by_id(&self, topic_id: Uuid) -> Result<Arc<TopicInfo>, BrokerError> {
        if let Some(desc) = self.load_descriptor_by_id(topic_id).await? {
            let info = descriptor_to_info(desc.clone());
            self.begin_and_finish_delete(desc.topic_id, desc.topic_version, &info)
                .await?;
            return Ok(info);
        }
        if let Some(work) = self.load_topic_work(topic_id).await?
            && matches!(work.state, TopicState::Deleting | TopicState::Aborting)
        {
            let info = work_to_info(&work);
            self.finish_delete_work(&work, &info).await?;
            return Ok(info);
        }
        UnknownTopicIdSnafu { topic_id }.fail()
    }

    async fn begin_and_finish_delete(
        &self,
        topic_id: Uuid,
        topic_version: u64,
        info: &TopicInfo,
    ) -> Result<(), BrokerError> {
        let del_op = Uuid::new_v4();
        self.store
            .mutate_registered(BrokerMutation::BeginDelete {
                op_id: del_op,
                topic_id,
                expected_topic_version: topic_version,
            })
            .await?;
        self.evict_cache(&info.name, topic_id);
        let _ = self.bindings.reload().await;

        let work = self
            .load_topic_work(topic_id)
            .await?
            .ok_or_else(|| UnknownTopicIdSnafu { topic_id }.build())?;
        self.finish_delete_work(&work, info).await
    }

    async fn finish_delete_work(
        &self,
        work: &TopicWorkRecord,
        info: &TopicInfo,
    ) -> Result<(), BrokerError> {
        let ns = *work.token.namespace_id.as_bytes();
        // 1. Fence late SM creates before checking or deleting streams.
        if !work.sm_creates_closed {
            self.cluster_client
                .close_topic_creates(ns, work.token.provision_seq)
                .await?;
            self.store
                .mutate_registered(BrokerMutation::RecordCreatesClosed {
                    op_id: work.op_id,
                    topic_id: work.topic_id,
                    token: work.token,
                })
                .await?;
        }

        // 2. Delete every partition 0..num_partitions (including unrecorded late creates).
        let expected_tok = TopicCreateToken {
            namespace_id: ns,
            provision_seq: work.token.provision_seq,
        };
        for p in 0..work.spec.num_partitions {
            if work.removed_partitions.contains(&p) {
                continue;
            }
            let recorded_sid = work
                .recorded_partitions
                .iter()
                .find(|rp| rp.partition_idx == p)
                .map(|rp| StreamId(rp.stream_id));
            let target_sid = match recorded_sid {
                Some(sid) => Some(sid),
                None => {
                    let stream_name = format!("t/{}/p/{p}", work.topic_id);
                    match self
                        .cluster_client
                        .describe_stream_spec_by_name(&stream_name)
                        .await
                    {
                        Ok((sid, Some(ds))) if ds.topic_token == Some(expected_tok) => Some(sid),
                        Ok((sid, None)) => Some(sid),
                        Ok((_, Some(_))) => {
                            return MetadataSnafu {
                                message: format!(
                                    "refusing to delete mismatched token stream '{stream_name}'"
                                ),
                            }
                            .fail();
                        }
                        Err(common::errors::StorageError::UnknownStream { .. }) => None,
                        Err(e) => return Err(e.into()),
                    }
                }
            };
            if let Some(sid) = target_sid {
                match self.cluster_client.delete_stream(sid).await {
                    Ok(()) | Err(common::errors::StorageError::UnknownStream { .. }) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            self.store
                .mutate_registered(BrokerMutation::RecordStreamRemoved {
                    op_id: work.op_id,
                    topic_id: work.topic_id,
                    partition_idx: p,
                    stream_id: target_sid.map(|s| s.0),
                })
                .await?;
        }

        // 3. Purge offsets, bindings, and partitions in bounded PM pages.
        let mut cursor = None;
        loop {
            let (res, _) = self
                .store
                .mutate_registered(BrokerMutation::PurgeTopicPage {
                    op_id: work.op_id,
                    topic_id: work.topic_id,
                    cursor,
                })
                .await?;
            match res {
                BrokerResult::PurgeTopicPage(r) => {
                    if r.done {
                        break;
                    }
                    cursor = r.next;
                }
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected PurgeTopicPage reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }

        // 4. Finalize deletion and release topic name for reuse.
        self.store
            .mutate_registered(BrokerMutation::FinishDelete {
                op_id: work.op_id,
                topic_id: work.topic_id,
            })
            .await?;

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
        for _ in 0..4 {
            let desc = self
                .load_descriptor_by_id(topic_id)
                .await?
                .ok_or_else(|| UnknownTopicIdSnafu { topic_id }.build())?;
            let peer = self.store.local_peer()?;
            match self
                .store
                .client()
                .mutate(
                    BrokerCaller::Registered(peer),
                    BrokerMutation::SetPartitionStrategy {
                        topic_id,
                        expected_topic_version: desc.topic_version,
                        strategy: strategy as u8,
                    },
                    None,
                )
                .await
            {
                Ok(_) => {
                    self.invalidate_id(topic_id);
                    self.mesh.broadcast_peers(&MeshMsg::BindingInvalidate);
                    return Ok(());
                }
                Err(BrokerClientError::Broker(PmBrokerError::Conflict { .. })) => continue,
                Err(e) => return Err(e.into()),
            }
        }
        MetadataSnafu {
            message: "SetPartitionStrategy conflicted repeatedly",
        }
        .fail()
    }

    /// Look up topic by name directly from PM (bypasses local cache for control-plane freshness).
    pub async fn get_topic_fresh(&self, name: &str) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let loaded = self
            .load_descriptor_by_name(name)
            .await?
            .map(descriptor_to_info);
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_name(name);
        }
        Ok(loaded)
    }

    /// Look up topic by UUID directly from PM (bypasses local cache for control-plane freshness).
    pub async fn get_topic_by_id_fresh(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
        let loaded = self
            .load_descriptor_by_id(topic_id)
            .await?
            .map(descriptor_to_info);
        if let Some(ref info) = loaded {
            self.insert_cache(info.clone());
        } else {
            self.invalidate_id(topic_id);
        }
        Ok(loaded)
    }

    /// Look up topic by name (cache-first with stale-while-revalidate background refresh).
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
                        let res = match load_topic_by_name_pm(&store, &topic_name).await {
                            Ok(v) => Ok(v),
                            Err(e) => {
                                warn!("background topic refresh failed for '{topic_name}': {e}");
                                Err(())
                            }
                        };
                        cache.write().apply_background_refresh(
                            start_gen,
                            Some(&topic_name),
                            None,
                            res,
                            Instant::now(),
                        );
                    });
                }
                return Ok(Some(info));
            }
        }
        self.get_topic_fresh(name).await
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
                        let res = match load_topic_by_id_pm(&store, topic_id).await {
                            Ok(v) => Ok(v),
                            Err(e) => {
                                warn!("background topic refresh failed for id {topic_id}: {e}");
                                Err(())
                            }
                        };
                        cache.write().apply_background_refresh(
                            start_gen,
                            None,
                            Some(topic_id),
                            res,
                            Instant::now(),
                        );
                    });
                }
                return Ok(Some(info));
            }
        }
        self.get_topic_by_id_fresh(topic_id).await
    }

    /// List all active topics from PM (refreshes local cache).
    pub async fn list_topics(&self) -> Result<Vec<Arc<TopicInfo>>, BrokerError> {
        for _ in 0..4 {
            let mut result = Vec::new();
            let mut cursor = None;
            let mut stale = false;
            loop {
                match self
                    .store
                    .client()
                    .query(BrokerQuery::ListTopics { cursor }, None)
                    .await
                {
                    Ok(BrokerResult::Topics(page)) => {
                        for d in page.topics {
                            let info = descriptor_to_info(d);
                            self.insert_cache(info.clone());
                            result.push(info);
                        }
                        cursor = page.next;
                        if cursor.is_none() {
                            break;
                        }
                    }
                    Err(BrokerClientError::Broker(PmBrokerError::StaleCursor)) => {
                        stale = true;
                        break;
                    }
                    Err(e) => return Err(e.into()),
                    Ok(other) => {
                        return MetadataSnafu {
                            message: format!("unexpected ListTopics reply: {other:?}"),
                        }
                        .fail();
                    }
                }
            }
            if !stale {
                result.sort_by(|a, b| a.name.cmp(&b.name));
                return Ok(result);
            }
        }
        MetadataSnafu {
            message: "ListTopics repeatedly hit StaleCursor",
        }
        .fail()
    }

    async fn load_descriptor_by_name(
        &self,
        name: &str,
    ) -> Result<Option<TopicDescriptor>, BrokerError> {
        match self
            .store
            .query(BrokerQuery::GetTopic {
                key: TopicLookupKey::Name(name.to_owned()),
            })
            .await?
        {
            BrokerResult::TopicLookup(tl) => Ok(tl.topic),
            other => MetadataSnafu {
                message: format!("unexpected GetTopic reply: {other:?}"),
            }
            .fail(),
        }
    }

    async fn load_descriptor_by_id(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<TopicDescriptor>, BrokerError> {
        match self
            .store
            .query(BrokerQuery::GetTopic {
                key: TopicLookupKey::Id(topic_id),
            })
            .await?
        {
            BrokerResult::TopicLookup(tl) => Ok(tl.topic),
            other => MetadataSnafu {
                message: format!("unexpected GetTopic reply: {other:?}"),
            }
            .fail(),
        }
    }

    async fn load_topic_work(
        &self,
        topic_id: Uuid,
    ) -> Result<Option<TopicWorkRecord>, BrokerError> {
        match self
            .store
            .query(BrokerQuery::GetTopicWork { topic_id })
            .await?
        {
            BrokerResult::TopicWork(w) => Ok(w),
            other => MetadataSnafu {
                message: format!("unexpected GetTopicWork reply: {other:?}"),
            }
            .fail(),
        }
    }

    async fn find_pending_topic_by_name(
        &self,
        name: &str,
    ) -> Result<Option<TopicWorkRecord>, BrokerError> {
        let mut cursor = None;
        loop {
            match self
                .store
                .query(BrokerQuery::ListPendingTopics { cursor })
                .await?
            {
                BrokerResult::PendingTopics(page) => {
                    if let Some(found) = page.topics.into_iter().find(|w| w.spec.name == name) {
                        return Ok(Some(found));
                    }
                    cursor = page.next;
                    if cursor.is_none() {
                        return Ok(None);
                    }
                }
                other => {
                    return MetadataSnafu {
                        message: format!("unexpected ListPendingTopics reply: {other:?}"),
                    }
                    .fail();
                }
            }
        }
    }

    fn insert_cache(&self, info: Arc<TopicInfo>) {
        self.cache.write().insert_entry(info, Instant::now(), true);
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

fn work_to_info(w: &TopicWorkRecord) -> Arc<TopicInfo> {
    let mut partitions: Vec<PartitionMeta> = w
        .recorded_partitions
        .iter()
        .map(|p| PartitionMeta {
            partition: p.partition_idx,
            stream_id: StreamId(p.stream_id),
        })
        .collect();
    partitions.sort_by_key(|p| p.partition);
    let _ = from_pm_extent(w.spec.extent_policy);
    Arc::new(TopicInfo {
        topic_id: w.topic_id,
        name: w.spec.name.clone(),
        num_partitions: w.spec.num_partitions,
        replication_factor: w.spec.replication_factor,
        storage_class: StorageClass::from_u8(w.spec.storage_class).unwrap_or(StorageClass::S3),
        timestamp_type: TimestampType::from_u8(w.spec.timestamp_type)
            .unwrap_or(TimestampType::CreateTime),
        retention_ms: w.spec.retention_ms,
        max_message_bytes: w.spec.max_message_bytes,
        mqtt_partition_strategy: MqttPartitionStrategy::from_u8(w.spec.mqtt_partition_strategy)
            .unwrap_or(MqttPartitionStrategy::Topic),
        partitions,
    })
}

async fn load_topic_by_name_pm(
    store: &BrokerMetadataStore,
    name: &str,
) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
    match store
        .query(BrokerQuery::GetTopic {
            key: TopicLookupKey::Name(name.to_owned()),
        })
        .await?
    {
        BrokerResult::TopicLookup(tl) => Ok(tl.topic.map(descriptor_to_info)),
        other => MetadataSnafu {
            message: format!("unexpected GetTopic reply: {other:?}"),
        }
        .fail(),
    }
}

async fn load_topic_by_id_pm(
    store: &BrokerMetadataStore,
    topic_id: Uuid,
) -> Result<Option<Arc<TopicInfo>>, BrokerError> {
    match store
        .query(BrokerQuery::GetTopic {
            key: TopicLookupKey::Id(topic_id),
        })
        .await?
    {
        BrokerResult::TopicLookup(tl) => Ok(tl.topic.map(descriptor_to_info)),
        other => MetadataSnafu {
            message: format!("unexpected GetTopic reply: {other:?}"),
        }
        .fail(),
    }
}

/// A topic must admit its largest encoded batch as one framed entry.
pub(super) fn validate_batch_limit(limit: i32, max_capacity: u32) -> Result<(), BrokerError> {
    let capacity = if max_capacity == 0 {
        common::config::DEFAULT_MAX_EXTENT_CAPACITY
    } else {
        max_capacity
    };
    let max = (capacity as usize)
        .min(common::types::max_framed_append_bytes(0))
        .saturating_sub(common::types::ENTRY_HEADER_SIZE);
    if limit < 64 || limit as usize > max {
        return InvalidConfigSnafu {
            message: format!(
                "max.message.bytes must be in 64..={max} for the configured extent and RPC limits, got {limit}"
            ),
        }
        .fail();
    }
    Ok(())
}
