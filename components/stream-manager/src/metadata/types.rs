use common::producer_state::ProducerStateUpdate;
use common::types::{
    Epoch, ExtentId, ExtentInfo, ExtentPolicy, ExtentState, NodeState, Offset, StorageClass,
    StreamId, TimestampType,
};

use crate::metadata::schedule::CommitGuard;

/// Leader identity and internal peer endpoint (`raft_port`) used for
/// Follower-to-Leader RPC forwarding in both MySQL and Raft modes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderEndpoint {
    /// Leader's public RPC identity (`rpc_addr`).
    pub node_id: String,
    /// Leader's internal SM-to-SM peer RPC address (`host:raft_port`).
    pub peer_addr: String,
}

/// A row from the `stream` table.
#[derive(Debug, Clone)]
pub struct StreamRow {
    pub stream_id: StreamId,
    pub stream_name: String,
    pub replication_factor: u8,
    pub min_extent_capacity: u32,
    pub max_extent_capacity: u32,
    pub cache_extents: u16,
    pub extent_growth_factor: u8,
    pub enable_extent_pool: bool,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub trim_offset: u64,
    /// Managed WAL writer token (`0` for ordinary streams, `>= 1` for managed WAL streams).
    pub writer_token: u64,
    /// Sticky flag persisted if any data-loss recovery occurred on a managed WAL stream.
    pub wal_data_loss: bool,
    pub last_fenced_prev_epoch: u32,
    pub last_fenced_sealed_epoch: u32,
    pub last_fenced_committed_end: u64,
    /// Optional broker topic create-fence token (`(namespace_id, provision_seq)`).
    pub topic_token: Option<common::topic_fence::TopicCreateToken>,
}

impl StreamRow {
    pub fn to_describe_spec(&self) -> common::topic_fence::StreamDescribeSpec {
        common::topic_fence::StreamDescribeSpec {
            replication_factor: self.replication_factor,
            storage_class: self.storage_class,
            timestamp_type: self.timestamp_type,
            policy: common::types::ExtentPolicy {
                cache: self.cache_extents,
                min_capacity: self.min_extent_capacity,
                max_capacity: self.max_extent_capacity,
                scale_factor: self.extent_growth_factor,
                enable_extent_pool: self.enable_extent_pool,
            },
            topic_token: self.topic_token,
        }
    }
}

/// Optional atomic managed-WAL fence commit carried inside `bump_epoch_and_seal_allocate`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalFenceCommit {
    /// When non-zero, atomically compare-and-advance `stream.writer_token` to this strictly
    /// greater token and record `(expected_epoch, new_epoch, effective_end_offset)`.
    pub new_writer_token: u64,
    /// When `true` on a managed WAL stream, atomically persist sticky `wal_data_loss = true`.
    pub mark_data_loss: bool,
}

/// Summary counters returned by a single metadata retention GC pass (`CARBON-015`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetadataGcStats {
    pub extents_pruned: u64,
    pub replicas_pruned: u64,
    pub streams_trimmed: u64,
}

/// Point-in-time cluster metadata inventory snapshot for StreamManager metrics (`CARBON-015`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClusterInventorySnapshot {
    pub nodes_alive: u64,
    pub nodes_draining: u64,
    pub nodes_dead: u64,
    pub streams_total: u64,
    pub extents_mutable: u64,
    pub extents_immutable: u64,
    pub extents_flushed: u64,
}

/// Summary of a stream that currently has no `Active` extent, used by
/// `StreamController` to distinguish SM-fenced `SealedOnly` epochs from
/// healthy Primary backpressure `SealedOnly` streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedOnlyStreamInfo {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub replication_factor: u8,
    /// `true` iff StreamManager explicitly fenced this epoch via `seal_epoch_only`
    /// (e.g. `IsolateMode::Panic`), so reopening cannot resume in-place.
    pub epoch_sealed: bool,
    /// `true` iff this is an S3 stream with at least one unflushed `Sealed` extent.
    pub has_immutable_s3: bool,
    /// Seconds elapsed since the stream's latest extent seal/flush activity (or
    /// `stream.updated_at` if no extents exist).
    pub last_activity_age_secs: i64,
}

/// A row from the `extent` table.
#[derive(Debug, Clone)]
pub struct ExtentRow {
    pub extent_id: ExtentId,
    pub stream_id: StreamId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub state: ExtentState,
    pub epoch: Epoch,
    pub s3_key: Option<String>,
}

/// Kind of an `epoch_transition` row (stored TINYINT, see V1 schema).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionKind {
    /// Create a successor extent at `epoch + 1` (also used for initial creation,
    /// where `prev_extent_id IS NULL` and Phase 2 is `NotApplicable`).
    Advance,
    /// Seal `epoch` in place (`SealedOnly`): no successor extent is allocated.
    SealOnly,
}

impl TransitionKind {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Advance => 0,
            Self::SealOnly => 1,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Advance),
            1 => Some(Self::SealOnly),
            _ => None,
        }
    }
}

/// Activation axis of an epoch transition: whether the successor extent is
/// registered on all replicas and visible to clients.
///
/// With per-`StreamId` sequential execution (`StreamGate`) inside the
/// Single-Leader SM, intra-SM lease/claim states are unnecessary; failed
/// registration attempts remain in `Pending` with incremented
/// `register_attempts` and recorded `last_error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationState {
    NotApplicable,
    Pending,
    Ready,
    Superseded,
}

impl ActivationState {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::NotApplicable => 0,
            Self::Pending => 1,
            Self::Ready => 2,
            Self::Superseded => 3,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::NotApplicable),
            1 => Some(Self::Pending),
            2 => Some(Self::Ready),
            3 => Some(Self::Superseded),
            _ => None,
        }
    }
}

/// Initial activation state for a newly allocated `Advance` transition.
/// Production stream creation and epoch bumps always use `Pending`; test
/// fixtures seeding pre-registered streams use `Ready` atomically.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InitialActivation {
    Pending,
    Ready,
}

impl InitialActivation {
    pub fn as_activation_state(self) -> ActivationState {
        match self {
            Self::Pending => ActivationState::Pending,
            Self::Ready => ActivationState::Ready,
        }
    }

    pub fn is_ready(self) -> bool {
        matches!(self, Self::Ready)
    }
}

/// Phase 2 axis of an epoch transition: whether `SealExtentNodeCommit` has been
/// delivered for the sealed predecessor extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase2State {
    NotApplicable,
    Pending,
    Committed,
}

impl Phase2State {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::NotApplicable => 0,
            Self::Pending => 1,
            Self::Committed => 2,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::NotApplicable),
            1 => Some(Self::Pending),
            2 => Some(Self::Committed),
            _ => None,
        }
    }
}

/// Which axis of an epoch transition changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitionAxis {
    Activation,
    Phase2,
}

impl TransitionAxis {
    pub fn as_u8(self) -> u8 {
        match self {
            Self::Activation => 0,
            Self::Phase2 => 1,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Activation),
            1 => Some(Self::Phase2),
            _ => None,
        }
    }
}

/// Legal activation transitions. `Ready`/`Superseded`/`NotApplicable` are terminal
/// on this axis; `Pending -> Pending` records a failed registration attempt.
pub fn can_transition_activation(from: ActivationState, to: ActivationState) -> bool {
    use ActivationState::*;
    matches!(
        (from, to),
        (Pending, Ready) | (Pending, Superseded) | (Pending, Pending)
    )
}

/// Legal Phase 2 transitions: `Pending -> Committed` only.
pub fn can_transition_phase2(from: Phase2State, to: Phase2State) -> bool {
    matches!((from, to), (Phase2State::Pending, Phase2State::Committed))
}

/// Raw-value dispatch over both axes (unknown stored values are never legal).
pub fn can_transition(axis: TransitionAxis, from: u8, to: u8) -> bool {
    match axis {
        TransitionAxis::Activation => {
            match (ActivationState::from_u8(from), ActivationState::from_u8(to)) {
                (Some(f), Some(t)) => can_transition_activation(f, t),
                _ => false,
            }
        }
        TransitionAxis::Phase2 => match (Phase2State::from_u8(from), Phase2State::from_u8(to)) {
            (Some(f), Some(t)) => can_transition_phase2(f, t),
            _ => false,
        },
    }
}

/// A row from the `epoch_transition` table plus derived `updated_age_secs`.
#[derive(Debug, Clone)]
pub struct EpochTransitionRow {
    pub id: u64,
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub prev_extent_id: Option<ExtentId>,
    pub prev_start_offset: Option<u64>,
    pub prev_end_offset: Option<u64>,
    pub new_extent_id: Option<ExtentId>,
    pub activation: ActivationState,
    pub phase2: Phase2State,
    pub register_attempts: u32,
    pub phase2_attempts: u32,
    pub last_error: Option<String>,
    pub owner: Option<String>,
    pub version: u32,
    /// CAS guard for the activation axis only. Phase 2 updates never bump it,
    /// so a Phase 2 CAS cannot invalidate an in-flight registration claim.
    pub activation_version: u32,
    /// CAS guard for the Phase 2 axis only.
    pub phase2_version: u32,
    pub updated_age_secs: i64,
    pub updated_age_ms: i64,
    /// Age since the transition row was created (`created_at`).
    pub created_age_ms: i64,
    /// Legacy age derived from `lease_updated_at` (set on insert, never mutated).
    pub lease_age_ms: i64,
}

impl EpochTransitionRow {
    /// Terminal iff activation is Ready/Superseded/NotApplicable and Phase 2 is
    /// Committed/NotApplicable.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self.activation,
            ActivationState::Ready | ActivationState::Superseded | ActivationState::NotApplicable
        ) && matches!(
            self.phase2,
            Phase2State::Committed | Phase2State::NotApplicable
        )
    }

    /// Whether the successor extent of this transition is visible to clients.
    pub fn is_ready(&self) -> bool {
        self.activation == ActivationState::Ready
    }
}

/// A row from the `epoch_transition_event` table (append-only diagnosis log).
#[derive(Debug, Clone)]
pub struct EpochTransitionEventRow {
    pub axis: TransitionAxis,
    pub from_state: u8,
    pub to_state: u8,
    pub reason: Option<String>,
    pub actor: Option<String>,
    pub created_age_secs: i64,
}

/// Result of resolving a target millisecond timestamp against StreamManager metadata.
#[derive(Debug, Clone)]
pub struct SeekTimestampDbResult {
    pub trim_offset: u64,
    pub exact_match: Option<(Offset, Option<u64>)>,
    pub extents: Vec<ExtentInfo>,
}

/// A sealed extent that has been stuck past the staleness threshold.
#[derive(Debug, Clone)]
pub struct StaleExtentRow {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    pub start_offset: u64,
    pub end_offset: u64,
}

/// A row from the `stream_replica` table (keyed by stream_id + epoch).
#[derive(Debug, Clone)]
pub struct StreamReplicaRow {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub node_addr: String,
    pub role: u8,
}

/// Bootstrap metadata needed to register a newly allocated epoch on ExtentNodes
/// without extra metadata round-trips.
#[derive(Debug, Clone, Default)]
pub struct EpochBootstrap {
    pub timestamp_floor_ms: u64,
    pub trim_offset: u64,
    pub producer_state: Option<bytes::Bytes>,
    pub writer_token: u64,
}

/// Newly created `Advance` transition and epoch bootstrap returned atomically
/// by epoch-bump operations.
#[derive(Debug, Clone)]
pub struct AllocatedTransition {
    pub transition: EpochTransitionRow,
    pub bootstrap: EpochBootstrap,
}

/// Bundled pre-seal metadata snapshot loaded in a single backend read
/// (one RocksDB snapshot on Raft; concurrent pool queries on MySQL).
#[derive(Debug, Clone)]
pub struct SealContext {
    pub stream: StreamRow,
    pub current_epoch: Epoch,
    pub active_extent: Option<ExtentRow>,
    pub has_active_extent: bool,
    pub is_epoch_ready: bool,
    pub old_replicas: Vec<StreamReplicaRow>,
    pub has_unflushed_immutable_at_epoch: bool,
}

/// Durable metadata floor for an epoch whose in-memory replicas were all lost.
///
/// Used both by automatic all-`UnknownStream` recovery (`Memory` / `S3`) and
/// manual `RepairStream` force-seals when zero replicas respond with state.
#[derive(Debug, Clone)]
pub struct EpochDurableFloor {
    /// Target extent to pass to `bump_epoch_and_seal_allocate`:
    /// - Highest non-empty `Flushed` extent in `expected_epoch`, if any;
    /// - Otherwise the lowest-ID extent in `expected_epoch` (collapsed to empty
    ///   `Flushed` while higher-ID lost extents are pruned).
    pub sealed_extent_id: ExtentId,
    pub sealed_start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    /// Number of non-`Flushed` extents in `expected_epoch` whose RAM state will
    /// be pruned or collapsed to empty.
    pub lost_unflushed_extents: u32,
    /// Current `stream.producer_state` blob (if any) so the caller can truncate
    /// entries above `end_offset` before sealing.
    pub producer_state: Option<bytes::Bytes>,
}

/// Bundled allocator state loaded in a single backend read
/// (one RocksDB snapshot on Raft; concurrent pool queries on MySQL).
#[derive(Debug, Clone)]
pub struct AllocationSnapshot {
    pub alive_nodes: Vec<NodeRow>,
    pub node_metrics: std::collections::HashMap<String, common::types::NodeMetrics>,
    pub primary_counts: std::collections::HashMap<String, u32>,
}

/// Result of atomically allocating a declaratively created stream's initial
/// extent (`Epoch(0) -> Epoch(1)`, `ExtentId(1)`).
#[derive(Debug, Clone)]
pub enum InitialExtentAllocation {
    Allocated {
        epoch: Epoch,
        extent_id: ExtentId,
        allocated: Box<AllocatedTransition>,
    },
    AlreadyAllocated {
        current_epoch: Epoch,
    },
}

/// Cleanup targets for `DeleteStream`: all live replica addresses across any
/// epoch (including never-Ready `Pending` epochs) and all flushed S3 keys.
#[derive(Debug, Clone, Default)]
pub struct StreamCleanupTargets {
    pub alive_replica_addrs: Vec<String>,
    pub s3_keys: Vec<String>,
}

/// Result of an atomic epoch-bump + seal + successor allocation transaction.
#[derive(Debug, Clone)]
pub enum EpochSealResult {
    /// The stream advanced atomically from `expected_epoch` to `new_epoch`, the
    /// target extent was sealed (clamped >= any already-Flushed S3 offset), and
    /// a new active extent + replica set were created.
    Sealed {
        new_epoch: Epoch,
        new_extent_id: ExtentId,
        effective_sealed_extent_id: ExtentId,
        effective_end_offset: u64,
    },
    /// Another caller already advanced the stream past `expected_epoch`.
    EpochAlreadyAdvanced {
        current_epoch: Epoch,
        primary_addr: String,
    },
    /// Only returned by `bump_epoch_if_unready` when the target epoch's
    /// transition already reached activation `Ready` (or no live transition
    /// exists) before the transaction locked the stream.
    ExtentAlreadyReady,
}

/// A row from the `node` table.
#[derive(Debug, Clone)]
pub struct NodeRow {
    pub node_id: String,
    pub addr: String,
    pub heartbeat_interval_ms: i32,
    pub state: NodeState,
    pub drain_mode: Option<common::types::IsolateMode>,
    pub availability_zone: String,
    pub placement_group: String,
    /// Current registration incarnation (populated by `get_alive_nodes`, 0 otherwise).
    pub incarnation_id: u64,
    /// Whether this ExtentNode has an active local disk journal for `StorageClass::JournalS3`.
    pub journal_enabled: bool,
}

/// Cluster-wide S3 rolling-update / drain safety snapshot (`CARBON-009`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DrainSafetyStatus {
    /// Non-empty `Sealed` S3 extents that would have `<= 1` alive matching-incarnation
    /// replica (or `0` when excluding a target node), making another pod disruption unsafe.
    pub at_risk_sealed_s3_extents: u64,
    /// `Active` S3 extents that are unready (activation != Ready) or have fewer than
    /// write quorum (`RF/2 + 1`) alive matching-incarnation replicas.
    pub under_replicated_active_s3_extents: u64,
}

impl DrainSafetyStatus {
    pub fn is_safe(&self) -> bool {
        self.at_risk_sealed_s3_extents == 0 && self.under_replicated_active_s3_extents == 0
    }
}

/// Identifying coordinates and logical offset range of a sealed extent for
/// Phase 2 commit delivery and DR `FlushExtent` broadcasts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SealedExtentSpan {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    pub start_offset: u64,
    pub end_offset: u64,
}

/// Identifying coordinates and start offset of an extent targeted for seal
/// resolution or unready-epoch replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentTarget {
    pub stream_id: StreamId,
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub epoch: Epoch,
}

/// Offset and timestamp bounds of a sealed or flushed extent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExtentBounds {
    pub start_offset: u64,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
}

/// Extent tail, reconciled autonomous predecessors, and producer state
/// committed when sealing a stream epoch.
#[derive(Debug, Clone, Copy)]
pub struct SealedEpochData<'a> {
    pub extent_id: ExtentId,
    pub end_offset: u64,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
    pub reconciled_extents: &'a [(ExtentId, u64, u64, ExtentState, u64, u64)],
    pub producer_state: &'a ProducerStateUpdate,
}

/// Control flags and optional fencing guards for atomic epoch seal + allocation.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EpochSealOptions<'a> {
    pub require_unready: bool,
    pub initial_activation: InitialActivation,
    pub schedule: Option<&'a CommitGuard>,
    pub wal_fence: WalFenceCommit,
}

/// Desired stream specification passed when creating or declaring a stream.
#[derive(Debug, Clone, Copy)]
pub struct StreamSpec<'a> {
    pub name: &'a str,
    pub replication_factor: u8,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub policy: ExtentPolicy,
}

/// ExtentNode registration identity, topology, and storage capabilities.
#[derive(Debug, Clone, Copy)]
pub struct NodeRegistration<'a> {
    pub node_id: &'a str,
    pub addr: &'a str,
    pub heartbeat_interval_ms: u32,
    pub availability_zone: &'a str,
    pub placement_group: &'a str,
    pub incarnation_id: u64,
    pub journal_enabled: bool,
}

/// Parameters for inserting an audit event on an epoch transition.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TransitionEvent<'a> {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub axis: TransitionAxis,
    pub from_state: u8,
    pub to_state: u8,
    pub reason: &'a str,
    pub actor: &'a str,
}

/// Parameters for inserting a new `epoch_transition` row.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TransitionSpec<'a> {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub kind: TransitionKind,
    pub prev: Option<(ExtentId, u64, u64)>,
    pub new_extent_id: Option<ExtentId>,
    pub activation: ActivationState,
    pub phase2: Phase2State,
    pub actor: &'a str,
}

/// Parameters for a conditional CAS update on an `epoch_transition` activation axis.
#[derive(Debug, Clone)]
pub(crate) struct ActivationCas<'a> {
    pub to: ActivationState,
    pub owner: Option<Option<String>>,
    pub last_error: Option<Option<String>>,
    pub register_attempt_inc: u32,
    pub reason: &'a str,
    pub actor: &'a str,
}

/// Per-connection prepared-statement LRU cap for `sqlx::MySqlPool`.
///
/// OceanBase (MySQL-compatible mode) defaults to `open_cursors = 50` per session
/// and counts every server-side `COM_STMT_PREPARE` against that limit, whereas
/// `sqlx-mysql` defaults to `statement_cache_capacity = 100`. Capping the LRU at
/// `32` guarantees at most `33` open cursors per connection (leaving headroom for
/// internal / one-shot queries without requiring tenant-level DBA tuning) while
/// keeping hot steady-state queries cached.
pub const MYSQL_STATEMENT_CACHE_CAPACITY: usize = 32;
