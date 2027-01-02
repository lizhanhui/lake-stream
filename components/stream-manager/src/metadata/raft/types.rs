use std::fmt;

use base64::Engine as _;
use common::errors::{InternalSnafu, StorageError, StreamAlreadyExistsSnafu, UnknownStreamSnafu};
use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ExtentId, ExtentProgressEntry, ExtentState, NodeMetrics, NodeState, StreamId,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::fb::lake_stream::sm_raft as fb;
use crate::metadata::types::{
    ActivationState, EpochSealResult, EpochTransitionRow, MetadataGcStats, NodeRow, Phase2State,
    TransitionKind, WalFenceCommit,
};
use crate::metadata::{ExtentBounds, NodeRegistration, SealedEpochData, StreamSpec};

/// Peer node descriptor stored inside OpenRaft cluster membership.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SmPeerNode {
    /// Internal SM-to-SM TCP address (`host:raft_port`) for Raft consensus & forwarding.
    pub raft_addr: String,
    /// Public client / ExtentNode RPC address (`host:port`).
    pub rpc_addr: String,
}

impl fmt::Display for SmPeerNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SmPeerNode(raft={}, rpc={})",
            self.raft_addr, self.rpc_addr
        )
    }
}

/// Binary FlatBuffers `StampedCommand` carried inside OpenRaft log entries.
///
/// Serializes as base64 under Serde so `serde_json` OpenRaft envelopes remain
/// compact while RocksDB state-machine CFs and command payloads stay native
/// FlatBuffers binary.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RaftCommandData(pub Vec<u8>);

impl fmt::Display for RaftCommandData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RaftCommandData({} bytes)", self.0.len())
    }
}

impl Serialize for RaftCommandData {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let encoded = base64::engine::general_purpose::STANDARD.encode(&self.0);
        serializer.serialize_str(&encoded)
    }
}

impl<'de> Deserialize<'de> for RaftCommandData {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let encoded = String::deserialize(deserializer)?;
        base64::engine::general_purpose::STANDARD
            .decode(encoded.as_bytes())
            .map(RaftCommandData)
            .map_err(serde::de::Error::custom)
    }
}

/// Serializable mirror of [`NodeRow`] returned in [`RaftResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeRowWire {
    pub node_id: String,
    pub addr: String,
    pub heartbeat_interval_ms: i32,
    pub state: u8,
    #[serde(default)]
    pub drain_mode: Option<u8>,
    pub availability_zone: String,
    pub placement_group: String,
    pub incarnation_id: u64,
    #[serde(default)]
    pub journal_enabled: bool,
}

impl From<NodeRow> for NodeRowWire {
    fn from(n: NodeRow) -> Self {
        Self {
            node_id: n.node_id,
            addr: n.addr,
            heartbeat_interval_ms: n.heartbeat_interval_ms,
            state: n.state.as_u8(),
            drain_mode: n.drain_mode.map(|m| m.as_u8()),
            availability_zone: n.availability_zone,
            placement_group: n.placement_group,
            incarnation_id: n.incarnation_id,
            journal_enabled: n.journal_enabled,
        }
    }
}

impl From<NodeRowWire> for NodeRow {
    fn from(n: NodeRowWire) -> Self {
        Self {
            node_id: n.node_id,
            addr: n.addr,
            heartbeat_interval_ms: n.heartbeat_interval_ms,
            state: NodeState::from_u8(n.state).unwrap_or(NodeState::Unspecified),
            drain_mode: n.drain_mode.and_then(common::types::IsolateMode::from_u8),
            availability_zone: n.availability_zone,
            placement_group: n.placement_group,
            incarnation_id: n.incarnation_id,
            journal_enabled: n.journal_enabled,
        }
    }
}

/// Serializable mirror of [`AllocatedTransition`] returned in [`RaftResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AllocatedTransitionWire {
    pub transition: EpochTransitionRowWire,
    pub timestamp_floor_ms: u64,
    pub trim_offset: u64,
    pub producer_state: Option<Vec<u8>>,
    #[serde(default)]
    pub writer_token: u64,
}

impl From<AllocatedTransitionWire> for crate::metadata::types::AllocatedTransition {
    fn from(w: AllocatedTransitionWire) -> Self {
        Self {
            transition: w.transition.into(),
            bootstrap: crate::metadata::types::EpochBootstrap {
                timestamp_floor_ms: w.timestamp_floor_ms,
                trim_offset: w.trim_offset,
                producer_state: w
                    .producer_state
                    .filter(|v| !v.is_empty())
                    .map(bytes::Bytes::from),
                writer_token: w.writer_token,
            },
        }
    }
}

/// Serializable mirror of [`EpochSealResult`] returned in [`RaftResponse`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EpochSealResultWire {
    Sealed {
        new_epoch: u32,
        new_extent_id: u32,
        effective_sealed_extent_id: u32,
        effective_end_offset: u64,
        #[serde(default)]
        allocated: Option<Box<AllocatedTransitionWire>>,
    },
    EpochAlreadyAdvanced {
        current_epoch: u32,
        primary_addr: String,
    },
    ExtentAlreadyReady,
}

impl From<EpochSealResult> for EpochSealResultWire {
    fn from(r: EpochSealResult) -> Self {
        match r {
            EpochSealResult::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id,
                effective_end_offset,
            } => Self::Sealed {
                new_epoch: new_epoch.0,
                new_extent_id: new_extent_id.0,
                effective_sealed_extent_id: effective_sealed_extent_id.0,
                effective_end_offset,
                allocated: None,
            },
            EpochSealResult::EpochAlreadyAdvanced {
                current_epoch,
                primary_addr,
            } => Self::EpochAlreadyAdvanced {
                current_epoch: current_epoch.0,
                primary_addr,
            },
            EpochSealResult::ExtentAlreadyReady => Self::ExtentAlreadyReady,
        }
    }
}

impl EpochSealResultWire {
    pub fn into_result_and_allocated(
        self,
    ) -> (
        EpochSealResult,
        Option<crate::metadata::types::AllocatedTransition>,
    ) {
        match self {
            EpochSealResultWire::Sealed {
                new_epoch,
                new_extent_id,
                effective_sealed_extent_id,
                effective_end_offset,
                allocated,
            } => (
                EpochSealResult::Sealed {
                    new_epoch: Epoch(new_epoch),
                    new_extent_id: ExtentId(new_extent_id),
                    effective_sealed_extent_id: ExtentId(effective_sealed_extent_id),
                    effective_end_offset,
                },
                allocated.map(|c| (*c).into()),
            ),
            EpochSealResultWire::EpochAlreadyAdvanced {
                current_epoch,
                primary_addr,
            } => (
                EpochSealResult::EpochAlreadyAdvanced {
                    current_epoch: Epoch(current_epoch),
                    primary_addr,
                },
                None,
            ),
            EpochSealResultWire::ExtentAlreadyReady => (EpochSealResult::ExtentAlreadyReady, None),
        }
    }
}

impl From<EpochSealResultWire> for EpochSealResult {
    fn from(r: EpochSealResultWire) -> Self {
        r.into_result_and_allocated().0
    }
}

/// Serializable mirror of [`EpochTransitionRow`] returned by `ClaimActivation`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EpochTransitionRowWire {
    pub id: u64,
    pub stream_id: u32,
    pub epoch: u32,
    pub kind: u8,
    pub prev_extent_id: Option<u32>,
    pub prev_start_offset: Option<u64>,
    pub prev_end_offset: Option<u64>,
    pub new_extent_id: Option<u32>,
    pub activation: u8,
    pub phase2: u8,
    pub register_attempts: u32,
    pub phase2_attempts: u32,
    pub last_error: Option<String>,
    pub owner: Option<String>,
    pub version: u32,
    pub activation_version: u32,
    pub phase2_version: u32,
    pub updated_age_secs: i64,
    pub updated_age_ms: i64,
    pub created_age_ms: i64,
    pub lease_age_ms: i64,
}

impl From<EpochTransitionRow> for EpochTransitionRowWire {
    fn from(r: EpochTransitionRow) -> Self {
        Self {
            id: r.id,
            stream_id: r.stream_id.0,
            epoch: r.epoch.0,
            kind: r.kind.as_u8(),
            prev_extent_id: r.prev_extent_id.map(|e| e.0),
            prev_start_offset: r.prev_start_offset,
            prev_end_offset: r.prev_end_offset,
            new_extent_id: r.new_extent_id.map(|e| e.0),
            activation: r.activation.as_u8(),
            phase2: r.phase2.as_u8(),
            register_attempts: r.register_attempts,
            phase2_attempts: r.phase2_attempts,
            last_error: r.last_error,
            owner: r.owner,
            version: r.version,
            activation_version: r.activation_version,
            phase2_version: r.phase2_version,
            updated_age_secs: r.updated_age_secs,
            updated_age_ms: r.updated_age_ms,
            created_age_ms: r.created_age_ms,
            lease_age_ms: r.lease_age_ms,
        }
    }
}

impl From<EpochTransitionRowWire> for EpochTransitionRow {
    fn from(r: EpochTransitionRowWire) -> Self {
        Self {
            id: r.id,
            stream_id: StreamId(r.stream_id),
            epoch: Epoch(r.epoch),
            kind: TransitionKind::from_u8(r.kind).unwrap_or(TransitionKind::Advance),
            prev_extent_id: r.prev_extent_id.map(ExtentId),
            prev_start_offset: r.prev_start_offset,
            prev_end_offset: r.prev_end_offset,
            new_extent_id: r.new_extent_id.map(ExtentId),
            activation: ActivationState::from_u8(r.activation)
                .unwrap_or(ActivationState::NotApplicable),
            phase2: Phase2State::from_u8(r.phase2).unwrap_or(Phase2State::NotApplicable),
            register_attempts: r.register_attempts,
            phase2_attempts: r.phase2_attempts,
            last_error: r.last_error,
            owner: r.owner,
            version: r.version,
            activation_version: r.activation_version,
            phase2_version: r.phase2_version,
            updated_age_secs: r.updated_age_secs,
            updated_age_ms: r.updated_age_ms,
            created_age_ms: r.created_age_ms,
            lease_age_ms: r.lease_age_ms,
        }
    }
}

/// Serializable mirror of [`MetadataGcStats`].
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct MetadataGcStatsWire {
    pub extents_pruned: u64,
    pub replicas_pruned: u64,
    pub streams_trimmed: u64,
}

impl From<MetadataGcStats> for MetadataGcStatsWire {
    fn from(s: MetadataGcStats) -> Self {
        Self {
            extents_pruned: s.extents_pruned,
            replicas_pruned: s.replicas_pruned,
            streams_trimmed: s.streams_trimmed,
        }
    }
}

impl From<MetadataGcStatsWire> for MetadataGcStats {
    fn from(s: MetadataGcStatsWire) -> Self {
        Self {
            extents_pruned: s.extents_pruned,
            replicas_pruned: s.replicas_pruned,
            streams_trimmed: s.streams_trimmed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InitialExtentAllocationWire {
    Allocated {
        epoch: u32,
        extent_id: u32,
        allocated: Box<AllocatedTransitionWire>,
    },
    AlreadyAllocated {
        current_epoch: u32,
    },
}

impl From<InitialExtentAllocationWire> for crate::metadata::types::InitialExtentAllocation {
    fn from(w: InitialExtentAllocationWire) -> Self {
        match w {
            InitialExtentAllocationWire::Allocated {
                epoch,
                extent_id,
                allocated,
            } => Self::Allocated {
                epoch: Epoch(epoch),
                extent_id: ExtentId(extent_id),
                allocated: Box::new((*allocated).into()),
            },
            InitialExtentAllocationWire::AlreadyAllocated { current_epoch } => {
                Self::AlreadyAllocated {
                    current_epoch: Epoch(current_epoch),
                }
            }
        }
    }
}

/// Result returned from `RocksStateMachine::apply` to `Raft::client_write`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub enum RaftResponse {
    #[default]
    Unit,
    Bool(bool),
    StreamCreated {
        stream_id: u32,
        extent_id: u32,
        #[serde(default)]
        transition: Option<Box<EpochTransitionRowWire>>,
    },
    StreamDeclared {
        stream_id: u32,
        transition: Box<EpochTransitionRowWire>,
    },
    InitialExtentAllocated(InitialExtentAllocationWire),
    Node(Box<NodeRowWire>),
    EpochSeal(EpochSealResultWire),
    SealEpochOnly(Option<(u32, u64)>),
    GcStats(MetadataGcStatsWire),
    ErrStreamAlreadyExists(String),
    ErrUnknownStream(u32),
    ErrWriterFenced {
        stream_id: u32,
        message: String,
    },
    ErrInternal(String),
}

impl RaftResponse {
    pub fn into_error_or<T>(
        self,
        extract: impl FnOnce(Self) -> Result<T, Self>,
    ) -> Result<T, StorageError> {
        match self {
            Self::ErrStreamAlreadyExists(stream_name) => {
                Err(StreamAlreadyExistsSnafu { stream_name }.build())
            }
            Self::ErrUnknownStream(id) => Err(UnknownStreamSnafu {
                stream_id: StreamId(id),
            }
            .build()),
            Self::ErrWriterFenced { stream_id, message } => {
                Err(common::errors::WriterFencedSnafu {
                    stream_id: StreamId(stream_id),
                    message,
                }
                .build())
            }
            Self::ErrInternal(message) => Err(InternalSnafu { message }.build()),
            other => extract(other).map_err(|unexpected| {
                InternalSnafu {
                    message: format!("unexpected RaftResponse variant: {unexpected:?}"),
                }
                .build()
            }),
        }
    }
}

openraft::declare_raft_types!(
    pub SmRaftTypeConfig:
        D = RaftCommandData,
        R = RaftResponse,
        NodeId = u64,
        Node = SmPeerNode,
        LeaderId = openraft::impls::leader_id_std::LeaderId<u64, u64>,
);

pub type SmRaft = openraft::Raft<SmRaftTypeConfig, super::state_machine::RocksStateMachine>;

// ============================================================================
// FlatBuffers StampedCommand Builders
// ============================================================================

fn finish_stamped<'a>(
    mut b: flatbuffers::FlatBufferBuilder<'a>,
    now_ms: u64,
    payload_type: fb::RaftCommandPayload,
    payload: flatbuffers::WIPOffset<flatbuffers::UnionWIPOffset>,
) -> RaftCommandData {
    let root = fb::StampedCommand::create(
        &mut b,
        &fb::StampedCommandArgs {
            now_ms,
            payload_type,
            payload: Some(payload),
        },
    );
    b.finish(root, None);
    RaftCommandData(b.finished_data().to_vec())
}

fn encode_producer_state_update<'a>(
    b: &mut flatbuffers::FlatBufferBuilder<'a>,
    update: &ProducerStateUpdate,
) -> (
    u8,
    Option<flatbuffers::WIPOffset<flatbuffers::Vector<'a, u8>>>,
) {
    match update {
        ProducerStateUpdate::Preserve => (0, None),
        ProducerStateUpdate::Replace(None) => (1, None),
        ProducerStateUpdate::Replace(Some(bytes)) => (2, Some(b.create_vector(bytes.as_ref()))),
    }
}

pub fn build_cmd_create_stream(
    now_ms: u64,
    spec: &StreamSpec<'_>,
    start_offset: u64,
    nodes: &[(String, u8)],
    epoch: Epoch,
    initial_ready: bool,
    writer_token: u64,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(256);
    let name_off = b.create_string(spec.name);
    let mut node_offs = Vec::with_capacity(nodes.len());
    for (addr, role) in nodes {
        let addr_off = b.create_string(addr);
        node_offs.push(fb::ReplicaAssign::create(
            &mut b,
            &fb::ReplicaAssignArgs {
                addr: Some(addr_off),
                role: *role,
            },
        ));
    }
    let nodes_vec = b.create_vector(&node_offs);
    let cmd = fb::CmdCreateStream::create(
        &mut b,
        &fb::CmdCreateStreamArgs {
            name: Some(name_off),
            replication_factor: spec.replication_factor,
            storage_class: spec.storage_class.as_u8(),
            timestamp_type: spec.timestamp_type.as_u8(),
            min_capacity: spec.policy.min_capacity,
            max_capacity: spec.policy.max_capacity,
            cache: spec.policy.cache,
            scale_factor: spec.policy.scale_factor,
            enable_extent_pool: spec.policy.enable_extent_pool,
            start_offset,
            nodes: Some(nodes_vec),
            epoch: epoch.0,
            initial_ready,
            writer_token,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdCreateStream,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_delete_stream(now_ms: u64, stream_id: StreamId) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64);
    let cmd = fb::CmdDeleteStream::create(
        &mut b,
        &fb::CmdDeleteStreamArgs {
            stream_id: stream_id.0,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdDeleteStream,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_declare_stream(
    now_ms: u64,
    spec: &StreamSpec<'_>,
    writer_token: u64,
    topic_token: Option<common::topic_fence::TopicCreateToken>,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(224);
    let name_off = b.create_string(spec.name);
    let topic_ns_off = topic_token.map(|t| b.create_vector(&t.namespace_id));
    let topic_seq = topic_token.map_or(0, |t| t.provision_seq);
    let cmd = fb::CmdDeclareStream::create(
        &mut b,
        &fb::CmdDeclareStreamArgs {
            name: Some(name_off),
            replication_factor: spec.replication_factor,
            storage_class: spec.storage_class.as_u8(),
            timestamp_type: spec.timestamp_type.as_u8(),
            min_capacity: spec.policy.min_capacity,
            max_capacity: spec.policy.max_capacity,
            cache: spec.policy.cache,
            scale_factor: spec.policy.scale_factor,
            enable_extent_pool: spec.policy.enable_extent_pool,
            writer_token,
            topic_namespace_id: topic_ns_off,
            topic_provision_seq: topic_seq,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdDeclareStream,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_close_topic_creates(
    now_ms: u64,
    namespace_id: [u8; 16],
    provision_seq: u64,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let ns_off = b.create_vector(&namespace_id);
    let cmd = fb::CmdCloseTopicCreates::create(
        &mut b,
        &fb::CmdCloseTopicCreatesArgs {
            namespace_id: Some(ns_off),
            provision_seq,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdCloseTopicCreates,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_allocate_initial_extent(
    now_ms: u64,
    stream_id: StreamId,
    nodes: &[(String, u8)],
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(192);
    let mut node_offs = Vec::with_capacity(nodes.len());
    for (addr, role) in nodes {
        let addr_off = b.create_string(addr);
        node_offs.push(fb::ReplicaAssign::create(
            &mut b,
            &fb::ReplicaAssignArgs {
                addr: Some(addr_off),
                role: *role,
            },
        ));
    }
    let nodes_vec = b.create_vector(&node_offs);
    let cmd = fb::CmdAllocateInitialExtent::create(
        &mut b,
        &fb::CmdAllocateInitialExtentArgs {
            stream_id: stream_id.0,
            nodes: Some(nodes_vec),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdAllocateInitialExtent,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_register_node(now_ms: u64, reg: &NodeRegistration<'_>) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(256);
    let nid = b.create_string(reg.node_id);
    let addr_off = b.create_string(reg.addr);
    let az = b.create_string(reg.availability_zone);
    let pg = b.create_string(reg.placement_group);
    let cmd = fb::CmdRegisterNode::create(
        &mut b,
        &fb::CmdRegisterNodeArgs {
            node_id: Some(nid),
            addr: Some(addr_off),
            heartbeat_interval_ms: reg.heartbeat_interval_ms,
            availability_zone: Some(az),
            placement_group: Some(pg),
            incarnation_id: reg.incarnation_id,
            journal_enabled: reg.journal_enabled,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdRegisterNode,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_heartbeat_node(
    now_ms: u64,
    node_id: &str,
    metrics: Option<&NodeMetrics>,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(128);
    let nid = b.create_string(node_id);
    let m = metrics.copied().unwrap_or_default();
    let cmd = fb::CmdHeartbeatNode::create(
        &mut b,
        &fb::CmdHeartbeatNodeArgs {
            node_id: Some(nid),
            has_metrics: metrics.is_some(),
            available_memory_bytes: m.available_memory_bytes,
            total_memory_bytes: m.total_memory_bytes,
            appends_per_sec: m.appends_per_sec,
            active_extent_count: m.active_extent_count,
            bytes_written_per_sec: m.bytes_written_per_sec,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdHeartbeatNode,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_persist_node_metrics(
    now_ms: u64,
    node_id: &str,
    metrics: &NodeMetrics,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(128);
    let nid = b.create_string(node_id);
    let cmd = fb::CmdPersistNodeMetrics::create(
        &mut b,
        &fb::CmdPersistNodeMetricsArgs {
            node_id: Some(nid),
            available_memory_bytes: metrics.available_memory_bytes,
            total_memory_bytes: metrics.total_memory_bytes,
            appends_per_sec: metrics.appends_per_sec,
            active_extent_count: metrics.active_extent_count,
            bytes_written_per_sec: metrics.bytes_written_per_sec,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdPersistNodeMetrics,
        cmd.as_union_value(),
    )
}

pub(super) fn schedule_command(now: u64, data: &[u8], clear: bool) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::new();
    let fence = Some(b.create_vector(data));
    let cmd = fb::CmdScheduleIntent::create(&mut b, &fb::CmdScheduleIntentArgs { fence, clear });
    finish_stamped(
        b,
        now,
        fb::RaftCommandPayload::CmdScheduleIntent,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_mark_node_dead(now_ms: u64, node_id: &str) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let nid = b.create_string(node_id);
    let cmd = fb::CmdMarkNodeDead::create(&mut b, &fb::CmdMarkNodeDeadArgs { node_id: Some(nid) });
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdMarkNodeDead,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_mark_node_draining(
    now_ms: u64,
    node_id: &str,
    mode: common::types::IsolateMode,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let nid = b.create_string(node_id);
    let cmd = fb::CmdMarkNodeDraining::create(
        &mut b,
        &fb::CmdMarkNodeDrainingArgs {
            node_id: Some(nid),
            mode: mode.as_u8(),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdMarkNodeDraining,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_mark_node_alive_from_draining(now_ms: u64, node_id: &str) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let nid = b.create_string(node_id);
    let cmd = fb::CmdMarkNodeAliveFromDraining::create(
        &mut b,
        &fb::CmdMarkNodeAliveFromDrainingArgs { node_id: Some(nid) },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdMarkNodeAliveFromDraining,
        cmd.as_union_value(),
    )
}

/// Control flags and fencing payloads encoded into `CmdBumpEpochAndSealAllocate`.
#[derive(Debug, Clone, Copy)]
pub struct RaftSealCmdOptions<'a> {
    pub require_unready: bool,
    pub initial_ready: bool,
    pub schedule: Option<&'a [u8]>,
    pub wal_fence: WalFenceCommit,
}

pub fn build_cmd_bump_epoch_and_seal_allocate(
    now_ms: u64,
    stream_id: StreamId,
    expected_epoch: Epoch,
    sealed: &SealedEpochData<'_>,
    nodes: &[(String, u8)],
    options: RaftSealCmdOptions<'_>,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(512);
    let mut node_offs = Vec::with_capacity(nodes.len());
    for (addr, role) in nodes {
        let addr_off = b.create_string(addr);
        node_offs.push(fb::ReplicaAssign::create(
            &mut b,
            &fb::ReplicaAssignArgs {
                addr: Some(addr_off),
                role: *role,
            },
        ));
    }
    let nodes_vec = b.create_vector(&node_offs);

    let mut rec_offs = Vec::with_capacity(sealed.reconciled_extents.len());
    for &(eid, so, eo, st, fts, mts) in sealed.reconciled_extents {
        rec_offs.push(fb::ReconciledExtentInput::create(
            &mut b,
            &fb::ReconciledExtentInputArgs {
                extent_id: eid.0,
                start_offset: so,
                end_offset: eo,
                state: st.as_u8(),
                first_timestamp_ms: fts,
                max_timestamp_ms: mts,
            },
        ));
    }
    let rec_vec = b.create_vector(&rec_offs);
    let (ps_mode, ps_vec) = encode_producer_state_update(&mut b, sealed.producer_state);

    let schedule_guard = options.schedule.map(|g| b.create_vector(g));
    let cmd = fb::CmdBumpEpochAndSealAllocate::create(
        &mut b,
        &fb::CmdBumpEpochAndSealAllocateArgs {
            stream_id: stream_id.0,
            expected_epoch: expected_epoch.0,
            extent_id: sealed.extent_id.0,
            end_offset: sealed.end_offset,
            first_timestamp_ms: sealed.first_timestamp_ms,
            max_timestamp_ms: sealed.max_timestamp_ms,
            nodes: Some(nodes_vec),
            reconciled_extents: Some(rec_vec),
            producer_state_mode: ps_mode,
            producer_state: ps_vec,
            require_unready: options.require_unready,
            initial_ready: options.initial_ready,
            schedule_guard,
            wal_writer_token: options.wal_fence.new_writer_token,
            wal_mark_data_loss: options.wal_fence.mark_data_loss,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdBumpEpochAndSealAllocate,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_seal_epoch_only(
    now_ms: u64,
    stream_id: StreamId,
    expected_epoch: Epoch,
    sealed: &SealedEpochData<'_>,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(512);
    let mut rec_offs = Vec::with_capacity(sealed.reconciled_extents.len());
    for &(eid, so, eo, st, fts, mts) in sealed.reconciled_extents {
        rec_offs.push(fb::ReconciledExtentInput::create(
            &mut b,
            &fb::ReconciledExtentInputArgs {
                extent_id: eid.0,
                start_offset: so,
                end_offset: eo,
                state: st.as_u8(),
                first_timestamp_ms: fts,
                max_timestamp_ms: mts,
            },
        ));
    }
    let rec_vec = b.create_vector(&rec_offs);
    let (ps_mode, ps_vec) = encode_producer_state_update(&mut b, sealed.producer_state);

    let cmd = fb::CmdSealEpochOnly::create(
        &mut b,
        &fb::CmdSealEpochOnlyArgs {
            stream_id: stream_id.0,
            expected_epoch: expected_epoch.0,
            sealed_extent_id: sealed.extent_id.0,
            end_offset: sealed.end_offset,
            first_timestamp_ms: sealed.first_timestamp_ms,
            max_timestamp_ms: sealed.max_timestamp_ms,
            reconciled_extents: Some(rec_vec),
            producer_state_mode: ps_mode,
            producer_state: ps_vec,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdSealEpochOnly,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_record_extent_sealed(
    now_ms: u64,
    stream_id: StreamId,
    epoch: Epoch,
    sealed_extent_id: ExtentId,
    bounds: ExtentBounds,
    new_extent_id: ExtentId,
    producer_state: Option<&[u8]>,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(256);
    let (has_ps, ps_vec) = match producer_state {
        Some(bytes) if !bytes.is_empty() => (true, Some(b.create_vector(bytes))),
        _ => (false, None),
    };
    let cmd = fb::CmdRecordExtentSealed::create(
        &mut b,
        &fb::CmdRecordExtentSealedArgs {
            stream_id: stream_id.0,
            epoch: epoch.0,
            sealed_extent_id: sealed_extent_id.0,
            start_offset: bounds.start_offset,
            end_offset: bounds.end_offset,
            first_timestamp_ms: bounds.first_timestamp_ms,
            max_timestamp_ms: bounds.max_timestamp_ms,
            new_extent_id: new_extent_id.0,
            has_producer_state: has_ps,
            producer_state: ps_vec,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdRecordExtentSealed,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_record_extent_progress_batch(
    now_ms: u64,
    entries: &[ExtentProgressEntry],
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64 + entries.len() * 32);
    let mut offs = Vec::with_capacity(entries.len());
    for e in entries {
        offs.push(fb::ProgressEntryInput::create(
            &mut b,
            &fb::ProgressEntryInputArgs {
                stream_id: e.stream_id.0,
                epoch: e.epoch.0,
                extent_id: e.extent_id.0,
                current_offset: e.current_offset.0,
            },
        ));
    }
    let vec = b.create_vector(&offs);
    let cmd = fb::CmdRecordExtentProgressBatch::create(
        &mut b,
        &fb::CmdRecordExtentProgressBatchArgs { entries: Some(vec) },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdRecordExtentProgressBatch,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_record_extent_flushed(
    now_ms: u64,
    stream_id: StreamId,
    epoch: Epoch,
    extent_id: ExtentId,
    bounds: ExtentBounds,
    s3_key: &str,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(192);
    let key_off = b.create_string(s3_key);
    let cmd = fb::CmdRecordExtentFlushed::create(
        &mut b,
        &fb::CmdRecordExtentFlushedArgs {
            stream_id: stream_id.0,
            epoch: epoch.0,
            extent_id: extent_id.0,
            start_offset: bounds.start_offset,
            end_offset: bounds.end_offset,
            s3_key: Some(key_off),
            first_timestamp_ms: bounds.first_timestamp_ms,
            max_timestamp_ms: bounds.max_timestamp_ms,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdRecordExtentFlushed,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_reconcile_extents(
    now_ms: u64,
    stream_id: StreamId,
    epoch: Epoch,
    extents: &[(ExtentId, u64, u64, ExtentState)],
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(128 + extents.len() * 48);
    let mut offs = Vec::with_capacity(extents.len());
    for &(eid, so, eo, st) in extents {
        offs.push(fb::ReconciledExtentInput::create(
            &mut b,
            &fb::ReconciledExtentInputArgs {
                extent_id: eid.0,
                start_offset: so,
                end_offset: eo,
                state: st.as_u8(),
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
            },
        ));
    }
    let vec = b.create_vector(&offs);
    let cmd = fb::CmdReconcileExtents::create(
        &mut b,
        &fb::CmdReconcileExtentsArgs {
            stream_id: stream_id.0,
            epoch: epoch.0,
            extents: Some(vec),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdReconcileExtents,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_prune_expired_metadata(
    now_ms: u64,
    retention_secs: u64,
    batch_size: u32,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(64);
    let cmd = fb::CmdPruneExpiredMetadata::create(
        &mut b,
        &fb::CmdPruneExpiredMetadataArgs {
            retention_secs,
            batch_size,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdPruneExpiredMetadata,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_record_activation_failure(
    now_ms: u64,
    row: &EpochTransitionRow,
    error: &str,
    reason: &str,
    actor: &str,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(256);
    let err_off = b.create_string(error);
    let reason_off = b.create_string(reason);
    let actor_off = b.create_string(actor);
    let cmd = fb::CmdRecordActivationFailure::create(
        &mut b,
        &fb::CmdRecordActivationFailureArgs {
            stream_id: row.stream_id.0,
            epoch: row.epoch.0,
            kind: row.kind.as_u8(),
            expected_activation_version: row.activation_version,
            error: Some(err_off),
            reason: Some(reason_off),
            actor: Some(actor_off),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdRecordActivationFailure,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_supersede_activation(
    now_ms: u64,
    row: &EpochTransitionRow,
    reason: &str,
    actor: &str,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(192);
    let reason_off = b.create_string(reason);
    let actor_off = b.create_string(actor);
    let cmd = fb::CmdSupersedeActivation::create(
        &mut b,
        &fb::CmdSupersedeActivationArgs {
            stream_id: row.stream_id.0,
            epoch: row.epoch.0,
            kind: row.kind.as_u8(),
            expected_activation_version: row.activation_version,
            reason: Some(reason_off),
            actor: Some(actor_off),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdSupersedeActivation,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_mark_ready_if_current(now_ms: u64, row: &EpochTransitionRow) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let cmd = fb::CmdMarkReadyIfCurrent::create(
        &mut b,
        &fb::CmdMarkReadyIfCurrentArgs {
            stream_id: row.stream_id.0,
            epoch: row.epoch.0,
            kind: row.kind.as_u8(),
            expected_activation_version: row.activation_version,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdMarkReadyIfCurrent,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_complete_phase2(now_ms: u64, row: &EpochTransitionRow) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(96);
    let cmd = fb::CmdCompletePhase2::create(
        &mut b,
        &fb::CmdCompletePhase2Args {
            stream_id: row.stream_id.0,
            epoch: row.epoch.0,
            kind: row.kind.as_u8(),
            expected_phase2_version: row.phase2_version,
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdCompletePhase2,
        cmd.as_union_value(),
    )
}

pub fn build_cmd_note_phase2_failure(
    now_ms: u64,
    row: &EpochTransitionRow,
    error: &str,
) -> RaftCommandData {
    let mut b = flatbuffers::FlatBufferBuilder::with_capacity(192);
    let err_off = b.create_string(error);
    let cmd = fb::CmdNotePhase2Failure::create(
        &mut b,
        &fb::CmdNotePhase2FailureArgs {
            stream_id: row.stream_id.0,
            epoch: row.epoch.0,
            kind: row.kind.as_u8(),
            expected_phase2_version: row.phase2_version,
            error: Some(err_off),
        },
    );
    finish_stamped(
        b,
        now_ms,
        fb::RaftCommandPayload::CmdNotePhase2Failure,
        cmd.as_union_value(),
    )
}
