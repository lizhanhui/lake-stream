mod mysql;
pub mod raft;
pub(crate) mod schedule;
pub mod types;

use std::collections::HashMap;
use std::sync::Arc;

use common::errors::StorageError;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentPolicy, ExtentProgressEntry, ExtentState, NodeDetail,
    NodeMetrics, NodeState, ReplicaDetail, StorageClass, StreamId, TimestampType,
};

pub use mysql::MySqlMetadataBackend;
pub use raft::RaftMetadataBackend;
pub use types::{
    ActivationState, AllocatedTransition, AllocationSnapshot, ClusterInventorySnapshot,
    DrainSafetyStatus, EpochBootstrap, EpochDurableFloor, EpochSealResult, EpochTransitionEventRow,
    EpochTransitionRow, ExtentRow, InitialActivation, InitialExtentAllocation, LeaderEndpoint,
    MYSQL_STATEMENT_CACHE_CAPACITY, MetadataGcStats, NodeRow, Phase2State, SealContext,
    SealedOnlyStreamInfo, SeekTimestampDbResult, StaleExtentRow, StreamCleanupTargets,
    StreamReplicaRow, StreamRow, TransitionAxis, TransitionKind, can_transition,
    can_transition_activation, can_transition_phase2,
};

#[derive(Clone)]
enum MetadataBackend {
    MySql(MySqlMetadataBackend),
    Raft(Arc<RaftMetadataBackend>),
}

/// Pluggable metadata store facade for `StreamManager` (supporting MySQL / OceanBase
/// and embedded OpenRaft + RocksDB backends).
#[derive(Clone)]
pub struct MetadataStore {
    backend: MetadataBackend,
}

impl MetadataStore {
    /// Wrap a connected [`MySqlMetadataBackend`].
    pub fn from_mysql(mysql: MySqlMetadataBackend) -> Self {
        Self {
            backend: MetadataBackend::MySql(mysql),
        }
    }

    /// Wrap a started [`RaftMetadataBackend`].
    pub fn from_raft(raft: Arc<RaftMetadataBackend>) -> Self {
        Self {
            backend: MetadataBackend::Raft(raft),
        }
    }

    /// Access the underlying Raft backend when running in `metadata_backend = "raft"` mode.
    pub fn raft_backend(&self) -> Option<&Arc<RaftMetadataBackend>> {
        match &self.backend {
            MetadataBackend::Raft(r) => Some(r),
            MetadataBackend::MySql(_) => None,
        }
    }

    pub fn is_raft(&self) -> bool {
        matches!(self.backend, MetadataBackend::Raft(_))
    }

    /// Connect to MySQL with the default pool size (32) and return a `MetadataStore`.
    pub async fn connect(url: &str) -> Result<Self, StorageError> {
        Ok(Self::from_mysql(MySqlMetadataBackend::connect(url).await?))
    }

    /// Connect to MySQL with an explicit `max_connections` pool limit (#11).
    pub async fn connect_with_max_connections(
        url: &str,
        max_connections: u32,
    ) -> Result<Self, StorageError> {
        Ok(Self::from_mysql(
            MySqlMetadataBackend::connect_with_max_connections(url, max_connections).await?,
        ))
    }

    /// Run schema migrations (MySQL Refinery migrations; no-op on Raft).
    pub async fn migrate(&self) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.migrate().await,
            MetadataBackend::Raft(_) => Ok(()),
        }
    }

    /// Lightweight metadata readiness check for StreamManager `/readyz`.
    pub async fn ping(&self) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.ping().await,
            MetadataBackend::Raft(r) => r.ping().await,
        }
    }

    /// Evaluate cluster rolling-update / drain safety (`CARBON-009`).
    pub async fn get_cluster_drain_safety(
        &self,
        exclude_node_id: Option<&str>,
    ) -> Result<DrainSafetyStatus, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_cluster_drain_safety(exclude_node_id).await,
            MetadataBackend::Raft(r) => r.get_cluster_drain_safety(exclude_node_id).await,
        }
    }

    // ── Stream operations ──

    #[allow(clippy::too_many_arguments)]
    pub async fn create_stream_with_initial_extent(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        start_offset: u64,
        nodes: &[(String, u8)],
        epoch: Epoch,
        initial_activation: InitialActivation,
    ) -> Result<(StreamId, ExtentId, Option<EpochTransitionRow>), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.create_stream_with_initial_extent(
                    name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    start_offset,
                    nodes,
                    epoch,
                    initial_activation,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.create_stream_with_initial_extent(
                    name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    start_offset,
                    nodes,
                    epoch,
                    initial_activation,
                )
                .await
            }
        }
    }

    pub async fn create_stream(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
    ) -> Result<(StreamId, EpochTransitionRow), StorageError> {
        self.create_stream_with_writer_token(
            name,
            replication_factor,
            storage_class,
            timestamp_type,
            policy,
            0,
        )
        .await
    }

    pub async fn create_stream_with_writer_token(
        &self,
        name: &str,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        writer_token: u64,
    ) -> Result<(StreamId, EpochTransitionRow), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.create_stream(
                    name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    writer_token,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.create_stream(
                    name,
                    replication_factor,
                    storage_class,
                    timestamp_type,
                    policy,
                    writer_token,
                )
                .await
            }
        }
    }

    pub async fn allocate_initial_extent(
        &self,
        stream_id: StreamId,
        nodes: &[(String, u8)],
    ) -> Result<InitialExtentAllocation, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.allocate_initial_extent(stream_id, nodes).await,
            MetadataBackend::Raft(r) => r.allocate_initial_extent(stream_id, nodes).await,
        }
    }

    pub async fn delete_stream(&self, stream_id: StreamId) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.delete_stream(stream_id).await,
            MetadataBackend::Raft(r) => r.delete_stream(stream_id).await,
        }
    }

    pub async fn get_stream_cleanup_targets(
        &self,
        stream_id: StreamId,
    ) -> Result<StreamCleanupTargets, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_cleanup_targets(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_cleanup_targets(stream_id).await,
        }
    }

    pub async fn get_stream(&self, id: StreamId) -> Result<Option<StreamRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream(id).await,
            MetadataBackend::Raft(r) => r.get_stream(id).await,
        }
    }

    pub async fn get_stream_by_name(&self, name: &str) -> Result<Option<StreamRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_by_name(name).await,
            MetadataBackend::Raft(r) => r.get_stream_by_name(name).await,
        }
    }

    pub async fn get_streams_with_mutable_extents(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_streams_with_mutable_extents().await,
            MetadataBackend::Raft(r) => r.get_streams_with_mutable_extents().await,
        }
    }

    pub async fn get_streams_with_mutable_extents_and_rf(
        &self,
    ) -> Result<Vec<(StreamId, Epoch, u8)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_streams_with_mutable_extents_and_rf().await,
            MetadataBackend::Raft(r) => r.get_streams_with_mutable_extents_and_rf().await,
        }
    }

    pub async fn get_streams_without_mutable_extent(
        &self,
    ) -> Result<Vec<SealedOnlyStreamInfo>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_streams_without_mutable_extent().await,
            MetadataBackend::Raft(r) => r.get_streams_without_mutable_extent().await,
        }
    }

    pub async fn has_unflushed_immutable_extents_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.has_unflushed_immutable_extents_at_epoch(stream_id, epoch)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.has_unflushed_immutable_extents_at_epoch(stream_id, epoch)
                    .await
            }
        }
    }

    pub async fn get_max_timestamp_at_or_before_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<u64, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.get_max_timestamp_at_or_before_epoch(stream_id, epoch)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.get_max_timestamp_at_or_before_epoch(stream_id, epoch)
                    .await
            }
        }
    }

    pub async fn get_stream_replication_factor(
        &self,
        stream_id: StreamId,
    ) -> Result<u8, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_replication_factor(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_replication_factor(stream_id).await,
        }
    }

    pub async fn get_stream_cache_extents(&self, stream_id: StreamId) -> Result<u16, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_cache_extents(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_cache_extents(stream_id).await,
        }
    }

    pub async fn get_stream_capacity_bounds(
        &self,
        stream_id: StreamId,
    ) -> Result<(u32, u32), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_capacity_bounds(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_capacity_bounds(stream_id).await,
        }
    }

    pub async fn get_stream_growth_factor(&self, stream_id: StreamId) -> Result<u8, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_growth_factor(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_growth_factor(stream_id).await,
        }
    }

    pub async fn get_stream_epoch(&self, stream_id: StreamId) -> Result<Epoch, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_epoch(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_epoch(stream_id).await,
        }
    }

    // ── Node registry & metrics ──

    pub async fn register_node(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.register_node(
                    node_id,
                    addr,
                    heartbeat_interval_ms,
                    availability_zone,
                    placement_group,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.register_node(
                    node_id,
                    addr,
                    heartbeat_interval_ms,
                    availability_zone,
                    placement_group,
                )
                .await
            }
        }
    }

    pub async fn register_node_with_incarnation(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
    ) -> Result<(), StorageError> {
        self.register_node_with_capabilities(
            node_id,
            addr,
            heartbeat_interval_ms,
            availability_zone,
            placement_group,
            incarnation_id,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn register_node_with_capabilities(
        &self,
        node_id: &str,
        addr: &str,
        heartbeat_interval_ms: u32,
        availability_zone: &str,
        placement_group: &str,
        incarnation_id: u64,
        journal_enabled: bool,
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.register_node_with_capabilities(
                    node_id,
                    addr,
                    heartbeat_interval_ms,
                    availability_zone,
                    placement_group,
                    incarnation_id,
                    journal_enabled,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.register_node_with_capabilities(
                    node_id,
                    addr,
                    heartbeat_interval_ms,
                    availability_zone,
                    placement_group,
                    incarnation_id,
                    journal_enabled,
                )
                .await
            }
        }
    }

    pub async fn update_heartbeat(&self, node_id: &str) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.update_heartbeat(node_id).await,
            MetadataBackend::Raft(r) => r.update_heartbeat(node_id).await,
        }
    }

    pub async fn heartbeat_and_persist_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.heartbeat_and_persist_metrics(node_id, metrics).await,
            MetadataBackend::Raft(r) => r.heartbeat_and_persist_metrics(node_id, metrics).await,
        }
    }

    pub async fn get_alive_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_alive_nodes().await,
            MetadataBackend::Raft(r) => r.get_alive_nodes().await,
        }
    }

    pub async fn get_draining_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_draining_nodes().await,
            MetadataBackend::Raft(r) => r.get_draining_nodes().await,
        }
    }

    pub async fn get_expired_nodes(&self) -> Result<Vec<NodeRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_expired_nodes().await,
            MetadataBackend::Raft(r) => r.get_expired_nodes().await,
        }
    }

    pub async fn mark_node_dead(&self, node_id: &str) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.mark_node_dead(node_id).await,
            MetadataBackend::Raft(r) => r.mark_node_dead(node_id).await,
        }
    }

    pub async fn resolve_node(&self, target: &str) -> Result<Option<NodeRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.resolve_node(target).await,
            MetadataBackend::Raft(r) => r.resolve_node(target).await,
        }
    }

    pub async fn mark_node_draining(
        &self,
        node_id: &str,
        mode: common::types::IsolateMode,
    ) -> Result<NodeRow, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.mark_node_draining(node_id, mode).await,
            MetadataBackend::Raft(r) => r.mark_node_draining(node_id, mode).await,
        }
    }

    pub async fn mark_node_alive_from_draining(
        &self,
        node_id: &str,
    ) -> Result<NodeRow, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.mark_node_alive_from_draining(node_id).await,
            MetadataBackend::Raft(r) => r.mark_node_alive_from_draining(node_id).await,
        }
    }

    pub async fn get_active_streams_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_active_streams_on_node(node_addr).await,
            MetadataBackend::Raft(r) => r.get_active_streams_on_node(node_addr).await,
        }
    }

    pub async fn get_active_streams_on_draining_nodes(
        &self,
    ) -> Result<Vec<(StreamId, Epoch)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_active_streams_on_draining_nodes().await,
            MetadataBackend::Raft(r) => r.get_active_streams_on_draining_nodes().await,
        }
    }

    pub async fn has_draining_replica(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.has_draining_replica(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.has_draining_replica(stream_id, epoch).await,
        }
    }

    pub async fn get_unflushed_sealed_s3_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_unflushed_sealed_s3_extents_on_node(node_addr).await,
            MetadataBackend::Raft(r) => r.get_unflushed_sealed_s3_extents_on_node(node_addr).await,
        }
    }

    pub async fn is_node_draining(&self, node_id: &str) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.is_node_draining(node_id).await,
            MetadataBackend::Raft(r) => r.is_node_draining(node_id).await,
        }
    }

    pub async fn has_any_draining_node(&self) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.has_any_draining_node().await,
            MetadataBackend::Raft(r) => r.has_any_draining_node().await,
        }
    }

    pub async fn describe_nodes(
        &self,
        target: Option<&str>,
    ) -> Result<Vec<NodeDetail>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.describe_nodes(target).await,
            MetadataBackend::Raft(r) => r.describe_nodes(target).await,
        }
    }

    pub async fn persist_node_metrics(
        &self,
        node_id: &str,
        metrics: &NodeMetrics,
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.persist_node_metrics(node_id, metrics).await,
            MetadataBackend::Raft(r) => r.persist_node_metrics(node_id, metrics).await,
        }
    }

    pub async fn get_all_node_metrics(&self) -> Result<HashMap<String, NodeMetrics>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_all_node_metrics().await,
            MetadataBackend::Raft(r) => r.get_all_node_metrics().await,
        }
    }

    pub async fn get_primary_counts_by_addr(&self) -> Result<HashMap<String, u32>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_primary_counts_by_addr().await,
            MetadataBackend::Raft(r) => r.get_primary_counts_by_addr().await,
        }
    }

    pub async fn is_node_alive_by_addr(&self, addr: &str) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.is_node_alive_by_addr(addr).await,
            MetadataBackend::Raft(r) => r.is_node_alive_by_addr(addr).await,
        }
    }

    pub async fn get_stale_immutable_extents(
        &self,
        threshold_secs: u64,
    ) -> Result<Vec<StaleExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stale_immutable_extents(threshold_secs).await,
            MetadataBackend::Raft(r) => r.get_stale_immutable_extents(threshold_secs).await,
        }
    }

    // ── Leadership ──

    pub async fn try_acquire_leadership(
        &self,
        node_id: &str,
        peer_addr: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.try_acquire_leadership(node_id, peer_addr, lease_duration_secs)
                    .await
            }
            MetadataBackend::Raft(r) => r.try_acquire_leadership().await,
        }
    }

    pub async fn renew_leadership(
        &self,
        node_id: &str,
        peer_addr: &str,
        lease_duration_secs: u32,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.renew_leadership(node_id, peer_addr, lease_duration_secs)
                    .await
            }
            MetadataBackend::Raft(r) => r.renew_leadership().await,
        }
    }

    pub async fn release_leadership(&self, node_id: &str) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.release_leadership(node_id).await,
            MetadataBackend::Raft(r) => r.release_leadership().await,
        }
    }

    pub async fn get_leader_endpoint(&self) -> Result<Option<LeaderEndpoint>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_leader_endpoint().await,
            MetadataBackend::Raft(r) => r.get_leader_endpoint().await,
        }
    }

    pub async fn get_leader(&self) -> Result<Option<String>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_leader().await,
            MetadataBackend::Raft(r) => r.get_leader().await,
        }
    }

    // ── Epoch seal & extents ──

    #[allow(clippy::too_many_arguments)]
    pub async fn bump_epoch_and_seal_allocate(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &common::producer_state::ProducerStateUpdate,
        initial_activation: InitialActivation,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        self.commit_seal(
            stream_id,
            expected_epoch,
            extent_id,
            end_offset,
            first_timestamp_ms,
            max_timestamp_ms,
            nodes,
            reconciled_extents,
            producer_state,
            initial_activation,
            None,
            types::WalFenceCommit::default(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn commit_seal(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        nodes: &[(String, u8)],
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &common::producer_state::ProducerStateUpdate,
        initial_activation: InitialActivation,
        schedule: Option<&schedule::CommitGuard>,
        wal_fence: types::WalFenceCommit,
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.bump_epoch_and_seal_allocate_inner(
                    stream_id,
                    expected_epoch,
                    extent_id,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    nodes,
                    reconciled_extents,
                    producer_state,
                    false,
                    initial_activation,
                    schedule,
                    wal_fence,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.bump_epoch_and_seal_allocate_inner(
                    stream_id,
                    expected_epoch,
                    extent_id,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    nodes,
                    reconciled_extents,
                    producer_state,
                    false,
                    initial_activation,
                    schedule,
                    wal_fence,
                )
                .await
            }
        }
    }

    pub async fn bump_epoch_if_unready(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        nodes: &[(String, u8)],
    ) -> Result<(EpochSealResult, Option<AllocatedTransition>), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.bump_epoch_if_unready(stream_id, expected_epoch, extent_id, start_offset, nodes)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.bump_epoch_if_unready(stream_id, expected_epoch, extent_id, start_offset, nodes)
                    .await
            }
        }
    }

    pub async fn get_seal_context(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<SealContext>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_seal_context(stream_id, expected_epoch).await,
            MetadataBackend::Raft(r) => r.get_seal_context(stream_id, expected_epoch).await,
        }
    }

    pub async fn get_epoch_durable_floor(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
    ) -> Result<Option<EpochDurableFloor>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_epoch_durable_floor(stream_id, expected_epoch).await,
            MetadataBackend::Raft(r) => r.get_epoch_durable_floor(stream_id, expected_epoch).await,
        }
    }

    pub async fn get_allocation_snapshot(&self) -> Result<AllocationSnapshot, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_allocation_snapshot().await,
            MetadataBackend::Raft(r) => r.get_allocation_snapshot().await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_sealed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        sealed_extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        new_extent_id: ExtentId,
        producer_state: Option<&[u8]>,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.record_extent_sealed(
                    stream_id,
                    epoch,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id,
                    producer_state,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.record_extent_sealed(
                    stream_id,
                    epoch,
                    sealed_extent_id,
                    start_offset,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    new_extent_id,
                    producer_state,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn seal_epoch_only(
        &self,
        stream_id: StreamId,
        expected_epoch: Epoch,
        sealed_extent_id: ExtentId,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        reconciled_extents: &[(ExtentId, u64, u64, ExtentState, u64, u64)],
        producer_state: &common::producer_state::ProducerStateUpdate,
    ) -> Result<Option<(ExtentId, u64)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.seal_epoch_only(
                    stream_id,
                    expected_epoch,
                    sealed_extent_id,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    reconciled_extents,
                    producer_state,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.seal_epoch_only(
                    stream_id,
                    expected_epoch,
                    sealed_extent_id,
                    end_offset,
                    first_timestamp_ms,
                    max_timestamp_ms,
                    reconciled_extents,
                    producer_state,
                )
                .await
            }
        }
    }

    pub async fn get_immutable_extents_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_immutable_extents_for_epoch(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_immutable_extents_for_epoch(stream_id, epoch).await,
        }
    }

    pub async fn get_latest_immutable_extent_for_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.get_latest_immutable_extent_for_epoch(stream_id, epoch)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.get_latest_immutable_extent_for_epoch(stream_id, epoch)
                    .await
            }
        }
    }

    pub async fn get_mutable_extent(
        &self,
        stream_id: StreamId,
    ) -> Result<Option<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_mutable_extent(stream_id).await,
            MetadataBackend::Raft(r) => r.get_mutable_extent(stream_id).await,
        }
    }

    pub async fn get_latest_extent_at_epoch(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_latest_extent_at_epoch(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_latest_extent_at_epoch(stream_id, epoch).await,
        }
    }

    pub async fn get_extents(&self, stream_id: StreamId) -> Result<Vec<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_extents(stream_id).await,
            MetadataBackend::Raft(r) => r.get_extents(stream_id).await,
        }
    }

    pub async fn get_mutable_extents_on_node(
        &self,
        node_addr: &str,
    ) -> Result<Vec<ExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_mutable_extents_on_node(node_addr).await,
            MetadataBackend::Raft(r) => r.get_mutable_extents_on_node(node_addr).await,
        }
    }

    pub async fn get_replicas(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<StreamReplicaRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_replicas(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_replicas(stream_id, epoch).await,
        }
    }

    // ── Discovery & seek ──

    pub(crate) async fn get_replicas_with_node_state(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<(ReplicaDetail, NodeState)>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_replicas_with_node_state(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_replicas_with_node_state(stream_id, epoch).await,
        }
    }

    pub async fn get_replicas_with_liveness(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Vec<ReplicaDetail>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_replicas_with_liveness(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_replicas_with_liveness(stream_id, epoch).await,
        }
    }

    pub async fn describe_stream_extents(
        &self,
        stream_id: StreamId,
        count: u32,
    ) -> Result<Vec<ExtentInfo>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.describe_stream_extents(stream_id, count).await,
            MetadataBackend::Raft(r) => r.describe_stream_extents(stream_id, count).await,
        }
    }

    pub async fn describe_extent(
        &self,
        stream_id: StreamId,
        extent_id: ExtentId,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.describe_extent(stream_id, extent_id).await,
            MetadataBackend::Raft(r) => r.describe_extent(stream_id, extent_id).await,
        }
    }

    pub async fn seek_extent(
        &self,
        stream_id: StreamId,
        offset: u64,
    ) -> Result<Option<ExtentInfo>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.seek_extent(stream_id, offset).await,
            MetadataBackend::Raft(r) => r.seek_extent(stream_id, offset).await,
        }
    }

    pub async fn get_stream_epoch_bootstrap(
        &self,
        stream_id: StreamId,
    ) -> Result<EpochBootstrap, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_epoch_bootstrap(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_epoch_bootstrap(stream_id).await,
        }
    }

    pub async fn get_stream_timestamp_floor_and_trim(
        &self,
        stream_id: StreamId,
    ) -> Result<(u64, u64), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_stream_timestamp_floor_and_trim(stream_id).await,
            MetadataBackend::Raft(r) => r.get_stream_timestamp_floor_and_trim(stream_id).await,
        }
    }

    pub async fn seek_timestamp(
        &self,
        stream_id: StreamId,
        target_ts: u64,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.seek_timestamp(stream_id, target_ts).await,
            MetadataBackend::Raft(r) => r.seek_timestamp(stream_id, target_ts).await,
        }
    }

    #[doc(hidden)]
    pub async fn seek_timestamp_with_hook<F, Fut>(
        &self,
        stream_id: StreamId,
        target_ts: u64,
        after_sealed_query: F,
    ) -> Result<Option<SeekTimestampDbResult>, StorageError>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.seek_timestamp_with_hook(stream_id, target_ts, after_sealed_query)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.seek_timestamp_with_hook(stream_id, target_ts, after_sealed_query)
                    .await
            }
        }
    }

    // ── Progress, flush, reconcile, GC, metrics ──

    pub async fn record_extent_progress(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: u64,
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.record_extent_progress(stream_id, epoch, extent_id, current_offset)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.record_extent_progress(stream_id, epoch, extent_id, current_offset)
                    .await
            }
        }
    }

    pub async fn record_extent_progress_batch(
        &self,
        entries: &[ExtentProgressEntry],
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.record_extent_progress_batch(entries).await,
            MetadataBackend::Raft(r) => r.record_extent_progress_batch(entries).await,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_extent_flushed(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        s3_key: Option<&str>,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.record_extent_flushed(
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                    end_offset,
                    s3_key,
                    first_timestamp_ms,
                    max_timestamp_ms,
                )
                .await
            }
            MetadataBackend::Raft(r) => {
                r.record_extent_flushed(
                    stream_id,
                    epoch,
                    extent_id,
                    start_offset,
                    end_offset,
                    s3_key,
                    first_timestamp_ms,
                    max_timestamp_ms,
                )
                .await
            }
        }
    }

    pub async fn reconcile_extents(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        extents: &[(ExtentId, u64, u64, ExtentState)],
    ) -> Result<(), StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.reconcile_extents(stream_id, epoch, extents).await,
            MetadataBackend::Raft(r) => r.reconcile_extents(stream_id, epoch, extents).await,
        }
    }

    pub async fn prune_expired_metadata(
        &self,
        retention_secs: u64,
        batch_size: u32,
    ) -> Result<MetadataGcStats, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.prune_expired_metadata(retention_secs, batch_size).await,
            MetadataBackend::Raft(r) => r.prune_expired_metadata(retention_secs, batch_size).await,
        }
    }

    pub async fn get_inventory_metrics(&self) -> Result<ClusterInventorySnapshot, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_inventory_metrics().await,
            MetadataBackend::Raft(r) => r.get_inventory_metrics().await,
        }
    }

    // ── Epoch transitions ──

    pub async fn get_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_transition(stream_id, epoch, kind).await,
            MetadataBackend::Raft(r) => r.get_transition(stream_id, epoch, kind).await,
        }
    }

    pub async fn get_advance_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_advance_transition(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.get_advance_transition(stream_id, epoch).await,
        }
    }

    pub async fn get_transition_by_new_extent(
        &self,
        stream_id: StreamId,
        new_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.get_transition_by_new_extent(stream_id, new_extent_id)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.get_transition_by_new_extent(stream_id, new_extent_id)
                    .await
            }
        }
    }

    pub async fn list_non_terminal_transitions(
        &self,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.list_non_terminal_transitions(limit).await,
            MetadataBackend::Raft(r) => r.list_non_terminal_transitions(limit).await,
        }
    }

    pub async fn list_transitions_for_stream(
        &self,
        stream_id: StreamId,
        limit: u32,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.list_transitions_for_stream(stream_id, limit).await,
            MetadataBackend::Raft(r) => r.list_transitions_for_stream(stream_id, limit).await,
        }
    }

    pub async fn get_transition_events(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        kind: TransitionKind,
        limit: u32,
    ) -> Result<Vec<EpochTransitionEventRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.get_transition_events(stream_id, epoch, kind, limit).await
            }
            MetadataBackend::Raft(r) => {
                r.get_transition_events(stream_id, epoch, kind, limit).await
            }
        }
    }

    pub async fn is_epoch_ready(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.is_epoch_ready(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.is_epoch_ready(stream_id, epoch).await,
        }
    }

    pub async fn has_seal_only_transition(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.has_seal_only_transition(stream_id, epoch).await,
            MetadataBackend::Raft(r) => r.has_seal_only_transition(stream_id, epoch).await,
        }
    }

    pub async fn record_activation_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.record_activation_failure(row, error, reason, actor).await
            }
            MetadataBackend::Raft(r) => {
                r.record_activation_failure(row, error, reason, actor).await
            }
        }
    }

    pub async fn supersede_activation(
        &self,
        row: &EpochTransitionRow,
        reason: &str,
        actor: &str,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.supersede_activation(row, reason, actor).await,
            MetadataBackend::Raft(r) => r.supersede_activation(row, reason, actor).await,
        }
    }

    pub async fn mark_ready_if_current(
        &self,
        row: &EpochTransitionRow,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.mark_ready_if_current(row).await,
            MetadataBackend::Raft(r) => r.mark_ready_if_current(row).await,
        }
    }

    pub async fn complete_phase2(&self, row: &EpochTransitionRow) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.complete_phase2(row).await,
            MetadataBackend::Raft(r) => r.complete_phase2(row).await,
        }
    }

    pub async fn note_phase2_failure(
        &self,
        row: &EpochTransitionRow,
        error: &str,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.note_phase2_failure(row, error).await,
            MetadataBackend::Raft(r) => r.note_phase2_failure(row, error).await,
        }
    }

    pub async fn list_pending_phase2_up_to_epoch(
        &self,
        stream_id: StreamId,
        max_epoch: Epoch,
    ) -> Result<Vec<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.list_pending_phase2_up_to_epoch(stream_id, max_epoch)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.list_pending_phase2_up_to_epoch(stream_id, max_epoch)
                    .await
            }
        }
    }

    pub async fn get_pending_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<Option<EpochTransitionRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.get_pending_phase2_for_extent(stream_id, prev_extent_id)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.get_pending_phase2_for_extent(stream_id, prev_extent_id)
                    .await
            }
        }
    }

    pub async fn complete_phase2_for_extent(
        &self,
        stream_id: StreamId,
        prev_extent_id: ExtentId,
    ) -> Result<bool, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => {
                m.complete_phase2_for_extent(stream_id, prev_extent_id)
                    .await
            }
            MetadataBackend::Raft(r) => {
                r.complete_phase2_for_extent(stream_id, prev_extent_id)
                    .await
            }
        }
    }

    pub async fn get_commit_pending_extents(&self) -> Result<Vec<StaleExtentRow>, StorageError> {
        match &self.backend {
            MetadataBackend::MySql(m) => m.get_commit_pending_extents().await,
            MetadataBackend::Raft(r) => r.get_commit_pending_extents().await,
        }
    }
}
