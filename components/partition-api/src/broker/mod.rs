//! Shared broker metadata control-plane contract owned by Partition Manager.
//!
//! Pure DTOs, identity tokens, bounded limits, validation, and shared deterministic algorithms.
//! Contains no SQL, Kafka wire types, or broker crate dependencies.

pub mod algo;
pub mod atg;
pub mod groups;
pub mod registry;
pub mod routes;
pub mod staging;
pub mod topics;
pub mod validate;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use self::atg::*;
pub use self::groups::*;
pub use self::registry::*;
pub use self::routes::*;
pub use self::staging::*;
pub use self::topics::*;

/// Maximum encoded Raft command size for a single broker mutation (512 KiB).
pub const MAX_BROKER_COMMAND_BYTES: usize = 512 * 1024;
/// Maximum raw blob chunk size for staged uploads and chunked reads (64 KiB).
pub const MAX_BROKER_BLOB_CHUNK_BYTES: usize = 64 * 1024;
/// Maximum rows returned in a single paginated read response.
pub const MAX_BROKER_PAGE_ROWS: usize = 512;
/// Maximum encoded byte size of a single paginated read response (1 MiB).
pub const MAX_BROKER_PAGE_BYTES: usize = 1024 * 1024;
/// Proposed default logical mutation validity window (60 seconds).
pub const DEFAULT_BROKER_REQUEST_TTL_MS: u64 = 60_000;
/// Maximum number of death candidates evaluated per conditional GC request.
pub const MAX_DEATH_GC_CANDIDATES: usize = 256;
/// Disjoint Kafka `producer_id` block size reserved per atomic allocation.
pub const PRODUCER_ID_BLOCK_SIZE: i64 = 1_000;
/// Initial seed value for `broker_producer_id_block`.
pub const INITIAL_PRODUCER_ID_SEED: i64 = 1_000;
/// Minimum death age before a confirmed death record may be garbage collected (24 hours).
pub const DEATH_GC_MIN_AGE_MS: u64 = 24 * 60 * 60 * 1_000;

/// Positive broker ID paired with a nonzero process incarnation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Peer {
    pub broker_id: i32,
    pub incarnation_id: u64,
}

/// Caller identity for a broker metadata mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum BrokerCaller {
    /// Immutable registration attempt UUID for a booting broker process.
    Boot(Uuid),
    /// Currently registered live broker incarnation.
    Registered(Peer),
}

/// Admission isolation class used by PM ingress, forwarding lanes, and scheduling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum PmAdmissionClass {
    /// Placement, PS enrollment/heartbeats, broker policy/registration/renewal/stop/fence checks.
    Lifecycle = 0,
    /// Normal single-entity commands and bounded queries (topics, ATG steps, groups, offsets, route deltas).
    Ordinary = 1,
    /// Multi-page reloads, staged uploads/downloads, and bulk GC/purge transfers.
    Bulk = 2,
}

/// Default managed PS-KV table ID for MQTT route checkpoints.
pub const DEFAULT_MQTT_ROUTES_TABLE_ID: u32 = 2;
/// Default fixed bucket count for `mqtt_routes`.
pub const DEFAULT_MQTT_ROUTES_BUCKETS: u32 = 256;
/// Default managed PS-KV table ID for Kafka group member payloads.
pub const DEFAULT_KAFKA_GROUP_PAYLOADS_TABLE_ID: u32 = 3;
/// Default fixed bucket count for `kafka_group_payloads`.
pub const DEFAULT_KAFKA_GROUP_PAYLOADS_BUCKETS: u32 = 256;

/// Cluster-wide broker metadata policy persisted once at fresh PM initialization.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerPolicy {
    pub broker_ttl_ms: u64,
    pub atg_generalize_thresholds: Vec<u32>,
    pub max_clock_error_ms: u64,
    #[serde(default = "default_mqtt_routes_table_id")]
    pub mqtt_routes_table_id: u32,
    #[serde(default = "default_mqtt_routes_buckets")]
    pub mqtt_routes_buckets: u32,
    #[serde(default = "default_kafka_group_payloads_table_id")]
    pub kafka_group_payloads_table_id: u32,
    #[serde(default = "default_kafka_group_payloads_buckets")]
    pub kafka_group_payloads_buckets: u32,
    #[serde(default)]
    pub offload_dev_rf: u8,
}

fn default_mqtt_routes_table_id() -> u32 {
    DEFAULT_MQTT_ROUTES_TABLE_ID
}
fn default_mqtt_routes_buckets() -> u32 {
    DEFAULT_MQTT_ROUTES_BUCKETS
}
fn default_kafka_group_payloads_table_id() -> u32 {
    DEFAULT_KAFKA_GROUP_PAYLOADS_TABLE_ID
}
fn default_kafka_group_payloads_buckets() -> u32 {
    DEFAULT_KAFKA_GROUP_PAYLOADS_BUCKETS
}

impl Default for BrokerPolicy {
    fn default() -> Self {
        Self {
            broker_ttl_ms: 10_000,
            atg_generalize_thresholds: vec![100, 10],
            max_clock_error_ms: 250,
            mqtt_routes_table_id: DEFAULT_MQTT_ROUTES_TABLE_ID,
            mqtt_routes_buckets: DEFAULT_MQTT_ROUTES_BUCKETS,
            kafka_group_payloads_table_id: DEFAULT_KAFKA_GROUP_PAYLOADS_TABLE_ID,
            kafka_group_payloads_buckets: DEFAULT_KAFKA_GROUP_PAYLOADS_BUCKETS,
            offload_dev_rf: 0,
        }
    }
}

/// Result of `GetBrokerPolicy`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerPolicyResult {
    pub policy: BrokerPolicy,
    pub now_ms: u64,
    pub membership_epoch: u64,
    pub kafka_epoch: u64,
    pub ever_served_mqtt: bool,
}

/// Scoped pagination cursor bound to cluster, operation scope, read version, and last key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerCursor {
    pub scope: u8,
    pub read_version: u64,
    pub exclusive_last_key: Bytes,
}

/// Logical broker metadata call wrapped inside `PmRequest::Broker`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum BrokerCall {
    Query(BrokerQuery),
    Mutate(BrokerMutateRequest),
}

impl BrokerCall {
    pub fn admission_class(&self) -> PmAdmissionClass {
        match self {
            Self::Query(q) => q.admission_class(),
            Self::Mutate(m) => m.op.admission_class(),
        }
    }
}

/// Mutating broker metadata request carrying idempotency identity and finite expiry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerMutateRequest {
    pub request_id: Uuid,
    pub valid_until_ms: u64,
    pub caller: BrokerCaller,
    pub op: BrokerMutation,
}

/// Read-only broker metadata queries executed linearly on the PM leader.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrokerQuery {
    GetBrokerPolicy,
    GetRegistration {
        broker_id: i32,
    },
    LookupBoot {
        boot_id: Uuid,
    },
    ListLive {
        cursor: Option<BrokerCursor>,
    },
    CheckRegistration {
        peer: Peer,
    },
    ClusterNow,
    DeathAndNow {
        target: Peer,
    },
    ListDeathCandidates {
        after: Option<DeathCandidate>,
        limit: u32,
    },
    GetTopic {
        key: TopicLookupKey,
    },
    ListTopics {
        cursor: Option<BrokerCursor>,
    },
    GetTopicWork {
        topic_id: Uuid,
    },
    ListPendingTopics {
        cursor: Option<BrokerCursor>,
    },
    ListBindings {
        topic_id: Option<Uuid>,
        cursor: Option<BrokerCursor>,
    },
    ReadAtgPage {
        cursor: Option<BrokerCursor>,
    },
    ListPendingAtgStreams {
        cursor: Option<BrokerCursor>,
    },
    ReadGroup {
        group_id: String,
        version: Option<u64>,
        cursor: Option<BrokerCursor>,
    },
    ListGroups {
        cursor: Option<BrokerCursor>,
    },
    DescribeGroup {
        group_id: String,
        cursor: Option<BrokerCursor>,
    },
    FetchOffsets {
        group_id: String,
        requested: Option<Vec<OffsetFetchRequestTopic>>,
        cursor: Option<BrokerCursor>,
    },
    ListPendingRouteCleanups {
        cursor: Option<BrokerCursor>,
    },
    ListRetiredGroupUploads {
        cursor: Option<BrokerCursor>,
        limit: u32,
    },
    ReadBlobChunk(ReadBlobChunkRequest),
}

impl BrokerQuery {
    pub fn admission_class(&self) -> PmAdmissionClass {
        match self {
            Self::GetBrokerPolicy
            | Self::GetRegistration { .. }
            | Self::LookupBoot { .. }
            | Self::ListLive { .. }
            | Self::CheckRegistration { .. }
            | Self::ClusterNow
            | Self::DeathAndNow { .. } => PmAdmissionClass::Lifecycle,

            Self::GetTopic { .. }
            | Self::GetTopicWork { .. }
            | Self::DescribeGroup { .. }
            | Self::FetchOffsets {
                requested: Some(_), ..
            } => PmAdmissionClass::Ordinary,

            Self::ListDeathCandidates { .. }
            | Self::ListTopics { .. }
            | Self::ListPendingTopics { .. }
            | Self::ListBindings { .. }
            | Self::ReadAtgPage { .. }
            | Self::ListPendingAtgStreams { .. }
            | Self::ReadGroup { .. }
            | Self::ListGroups { .. }
            | Self::FetchOffsets {
                requested: None, ..
            }
            | Self::ListPendingRouteCleanups { .. }
            | Self::ListRetiredGroupUploads { .. }
            | Self::ReadBlobChunk(_) => PmAdmissionClass::Bulk,
        }
    }
}

/// Domain transitions executed atomically on the PM leader.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrokerMutation {
    // ── Registry & deaths ────────────────────────────────────────────────
    Register {
        requested_id: Option<i32>,
        observed_peer: Option<Peer>,
        incarnation_id: u64,
        advertisement: BrokerAdvertisement,
    },
    Renew {
        seq: u64,
    },
    Stop,
    ConfirmExpired {
        target: Peer,
    },
    CollectDeaths {
        candidates: Vec<DeathCandidate>,
    },

    // ── Topics & bindings ────────────────────────────────────────────────
    BeginTopic {
        op_id: Uuid,
        topic_id: Uuid,
        spec: TopicSpec,
    },
    RecordPartition {
        op_id: Uuid,
        topic_id: Uuid,
        partition_idx: i32,
        stream_id: u32,
    },
    PublishTopic {
        op_id: Uuid,
        topic_id: Uuid,
        bindings_gen: u64,
    },
    ChangeBindings {
        topic_id: Uuid,
        expected_bindings_version: u64,
        change: BindingChange,
    },
    SetPartitionStrategy {
        topic_id: Uuid,
        expected_topic_version: u64,
        strategy: u8,
    },
    AbortTopic {
        op_id: Uuid,
        topic_id: Uuid,
        expected_topic_version: u64,
    },
    BeginDelete {
        op_id: Uuid,
        topic_id: Uuid,
        expected_topic_version: u64,
    },
    RecordCreatesClosed {
        op_id: Uuid,
        topic_id: Uuid,
        token: ProvisioningToken,
    },
    RecordStreamRemoved {
        op_id: Uuid,
        topic_id: Uuid,
        partition_idx: i32,
        stream_id: Option<u32>,
    },
    PurgeTopicPage {
        op_id: Uuid,
        topic_id: Uuid,
        cursor: Option<BrokerCursor>,
    },
    FinishDelete {
        op_id: Uuid,
        topic_id: Uuid,
    },

    // ── Adaptive Trie Generalization ─────────────────────────────────────
    StepAtg {
        parent_node_id: u64,
        namespace: AtgNamespaceRoot,
        depth: u16,
        segment: String,
    },
    BeginAtgStream {
        parent_node_id: u64,
        route_hash: u64,
        route_pattern: String,
        spec: AtgStreamSpec,
    },
    PublishAtgStream {
        parent_node_id: u64,
        route_hash: u64,
        stream_id: u32,
    },

    // ── Kafka groups, offsets & producer IDs ─────────────────────────────
    AcquireGroup {
        group_id: String,
        kafka_epoch: u64,
        expected_claim_epoch: Option<u64>,
    },
    BeginGroupUpload {
        token: CoordinatorToken,
        base_version: u64,
        persist_seq: u64,
        upload_id: Uuid,
    },
    AbortGroupUpload {
        token: CoordinatorToken,
        upload_id: Uuid,
    },
    PutGroupSnapshot {
        token: CoordinatorToken,
        base_version: u64,
        persist_seq: u64,
        state_version: u64,
        header: GroupHeader,
        members: Vec<GroupMemberDescriptor>,
    },
    AckGroupUploadRetired {
        upload_id: Uuid,
    },
    CommitOffsets {
        token: CoordinatorToken,
        group_version: u64,
        expected_offset_revision: u64,
        generation_id: i32,
        member_id: String,
        group_instance_id: Option<String>,
        entries: Vec<OffsetCommitItem>,
    },
    ReserveProducerBlock,

    // ── MQTT route cleanup acknowledgement ───────────────────────────────
    RecordRoutesCleared {
        target: Peer,
        died_at_ms: u64,
    },

    // ── Bounded version staging ──────────────────────────────────────────
    BeginVersion(BeginVersionRequest),
    PutPart(PutPartRequest),
    CommitVersion(CommitVersionRequest),
    AbortVersion(AbortVersionRequest),
}

impl BrokerMutation {
    pub fn admission_class(&self) -> PmAdmissionClass {
        match self {
            Self::Register { .. }
            | Self::Renew { .. }
            | Self::Stop
            | Self::ConfirmExpired { .. } => PmAdmissionClass::Lifecycle,

            Self::CollectDeaths { .. }
            | Self::PurgeTopicPage { .. }
            | Self::BeginVersion(_)
            | Self::PutPart(_)
            | Self::CommitVersion(_)
            | Self::AbortVersion(_) => PmAdmissionClass::Bulk,

            Self::BeginTopic { .. }
            | Self::RecordPartition { .. }
            | Self::PublishTopic { .. }
            | Self::ChangeBindings { .. }
            | Self::SetPartitionStrategy { .. }
            | Self::AbortTopic { .. }
            | Self::BeginDelete { .. }
            | Self::RecordCreatesClosed { .. }
            | Self::RecordStreamRemoved { .. }
            | Self::FinishDelete { .. }
            | Self::StepAtg { .. }
            | Self::BeginAtgStream { .. }
            | Self::PublishAtgStream { .. }
            | Self::AcquireGroup { .. }
            | Self::BeginGroupUpload { .. }
            | Self::AbortGroupUpload { .. }
            | Self::PutGroupSnapshot { .. }
            | Self::AckGroupUploadRetired { .. }
            | Self::CommitOffsets { .. }
            | Self::ReserveProducerBlock
            | Self::RecordRoutesCleared { .. } => PmAdmissionClass::Ordinary,
        }
    }
}

/// Typed reply payload for a succeeded `BrokerCall`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrokerResult {
    Ack,
    BrokerPolicy(BrokerPolicyResult),
    Registration(Option<BrokerNodeRecord>),
    BootStatus(BootStatus),
    RegistrationStatus(RegistrationStatus),
    Register(RegisterOutcome),
    Renew(RenewOutcome),
    LivePeers(LivePeersPage),
    ClusterNow {
        now_ms: u64,
    },
    DeathAndNow(DeathAndNowResult),
    DeathCandidates(DeathCandidatesPage),
    CollectDeaths(CollectDeathsResult),
    TopicLookup(TopicLookupResult),
    Topics(TopicsPage),
    TopicWork(Option<TopicWorkRecord>),
    PendingTopics(PendingTopicsPage),
    Bindings(BindingsPage),
    BeginTopic(BeginTopicResult),
    RecordPartition(RecordPartitionResult),
    PublishTopic(PublishTopicResult),
    ChangeBindings(ChangeBindingsResult),
    PurgeTopicPage(PurgeTopicPageResult),
    StepAtg(StepAtgResult),
    BeginAtgStream(BeginAtgStreamResult),
    PublishAtgStream(PublishAtgStreamResult),
    AtgPage(AtgPage),
    PendingAtgStreams {
        streams: Vec<PendingAtgStreamRecord>,
        next: Option<BrokerCursor>,
    },
    AcquireGroup(AcquireGroupResult),
    ReadGroup(ReadGroupResult),
    PutGroupSnapshot(PutGroupSnapshotResult),
    ListedGroups(ListedGroupsPage),
    DescribedGroup(DescribedGroupResult),
    CommitOffsets(CommitOffsetsResult),
    FetchOffsets(FetchOffsetsPage),
    ProducerBlock(ProducerBlockResult),
    PendingRouteCleanups(PendingRouteCleanupsPage),
    RetiredGroupUploads(RetiredGroupUploadsPage),
    BeginVersion(BeginVersionResult),
    PutPart(PutPartResult),
    CommitVersion(CommitVersionResult),
    ReadBlobChunk(ReadBlobChunkResult),
}

/// Stable domain errors returned inside `BrokerReply::Rejected`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BrokerError {
    Busy,
    Fenced,
    NotCoordinator,
    Conflict {
        current_version: u64,
    },
    GroupVersionConflict {
        current_group_version: u64,
    },
    PersistSeqConflict {
        highest_persist_seq: u64,
    },
    UploadSuperseded {
        upload_id: Uuid,
    },
    StaleCursor,
    Exists,
    TopicAlreadyActive {
        topic_id: Uuid,
    },
    TopicInProgress {
        state: TopicState,
        topic_id: Uuid,
        op_id: Uuid,
    },
    NotFound,
    Invalid {
        message: String,
    },
    Capacity {
        message: String,
    },
    RequestMismatch,
    Expired,
    InvalidGroupId,
    UnknownMemberId,
    FencedInstanceId,
    IllegalGeneration,
    RebalanceInProgress,
    UnknownTopicOrPartition,
}

/// Wire reply envelope for `PmReply::Broker`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum BrokerReply {
    Ok { result: BrokerResult, replay: bool },
    Rejected(BrokerError),
}
