//! Kafka consumer-group, committed-offset, and producer-ID block DTOs for PM broker metadata.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BrokerCursor, Peer};

/// Payload encoding format version for offloaded Kafka group member payloads in PS-KV.
pub const GROUP_PAYLOAD_FORMAT_V1: u8 = 1;

/// Default grace period (ms) before a retired active Kafka group payload upload becomes eligible
/// for PS-KV deletion, giving concurrent cold `DescribeGroups` / failover readers a short window.
pub const GROUP_UPLOAD_RETIRE_GRACE_MS: u64 = 5_000;

/// Lifecycle state of a Kafka consumer group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum GroupStateKind {
    Empty = 0,
    PreparingRebalance = 1,
    CompletingRebalance = 2,
    Stable = 3,
    Dead = 4,
}

impl GroupStateKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Empty),
            1 => Some(Self::PreparingRebalance),
            2 => Some(Self::CompletingRebalance),
            3 => Some(Self::Stable),
            4 => Some(Self::Dead),
            _ => None,
        }
    }
}

/// Fenced coordinator claim token returned by `AcquireGroup`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CoordinatorToken {
    pub group_id: String,
    pub peer: Peer,
    pub coordinator_epoch: u64,
}

/// Integrity manifest pointing to immutable Kafka group member payload chunks in PS-KV.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupPayloadManifest {
    pub upload_id: Uuid,
    pub format: u8,
    pub total_bytes: u64,
    pub chunk_count: u32,
    pub sha256: [u8; 32],
}

/// Persisted header of a consumer group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupHeader {
    pub group_id: String,
    pub state: GroupStateKind,
    pub generation_id: i32,
    pub protocol_type: String,
    pub protocol_name: String,
    pub leader_id: String,
    /// `None` when the group snapshot has zero payload bytes (empty group or all empty payloads).
    pub manifest: Option<GroupPayloadManifest>,
}

/// Persisted member descriptor belonging to one group version.
///
/// Raw `subscription_meta` and `assignment` bytes are stored in PS-KV and addressed by byte
/// ranges within the group's [`GroupPayloadManifest`]. Explicit `*_present` flags preserve
/// SQL `NULL` (`false`) vs empty `b""` (`true`, `len = 0`) semantics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMemberDescriptor {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub sub_meta_present: bool,
    pub sub_meta_offset: u64,
    pub sub_meta_len: u32,
    pub assignment_present: bool,
    pub assignment_offset: u64,
    pub assignment_len: u32,
}

/// Result of `AcquireGroup`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireGroupResult {
    pub token: CoordinatorToken,
    pub group_version: u64,
    pub offset_revision: u64,
    pub highest_persist_seq: u64,
    /// `false` when the claim is unpublished (not yet visible to `ListGroups`).
    pub exists: bool,
}

/// Result of `ReadGroup(group, version)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadGroupResult {
    pub header: Option<GroupHeader>,
    pub group_version: u64,
    pub offset_revision: u64,
    pub members: Vec<GroupMemberDescriptor>,
    pub next: Option<BrokerCursor>,
}

/// Result of `PutGroupSnapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutGroupSnapshotResult {
    pub group_version: u64,
}

/// One retired PS-KV group payload upload eligible for `close_and_purge` + `AckGroupUploadRetired`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredGroupUpload {
    pub upload_id: Uuid,
    pub group_id: String,
    pub retired_at_ms: u64,
    pub eligible_after_ms: u64,
}

/// One page of `ListRetiredGroupUploads`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredGroupUploadsPage {
    pub entries: Vec<RetiredGroupUpload>,
    pub next: Option<BrokerCursor>,
}

/// Summary row returned by `ListGroups`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedGroupEntry {
    pub group_id: String,
    pub state: GroupStateKind,
    pub protocol_type: String,
}

/// One page of `ListGroups`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListedGroupsPage {
    pub groups_revision: u64,
    pub groups: Vec<ListedGroupEntry>,
    pub next: Option<BrokerCursor>,
}

/// Result of `DescribeGroup`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribedGroupResult {
    pub header: Option<GroupHeader>,
    pub group_version: u64,
    pub members: Vec<GroupMemberDescriptor>,
    pub next: Option<BrokerCursor>,
}

/// One ordered entry in `CommitOffsets`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetCommitItem {
    pub topic_id: Uuid,
    pub partition: i32,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: String,
}

/// Per-item outcome for `CommitOffsets`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum OffsetItemStatus {
    Ok = 0,
    UnknownTopicOrPartition = 1,
}

impl OffsetItemStatus {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Ok),
            1 => Some(Self::UnknownTopicOrPartition),
            _ => None,
        }
    }
}

/// Result of `CommitOffsets`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitOffsetsResult {
    pub group_version: u64,
    pub offset_revision: u64,
    pub item_statuses: Vec<OffsetItemStatus>,
}

/// Requested topic/partitions selector for `FetchOffsets`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffsetFetchRequestTopic {
    pub topic_name: String,
    pub partitions: Vec<i32>,
}

/// One fetched offset row (missing rows use `offset = -1`, `leader_epoch = -1`, `metadata = None`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchedOffsetRecord {
    pub topic_name: String,
    pub topic_id: Option<Uuid>,
    pub partition: i32,
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
}

/// One page of `FetchOffsets`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FetchOffsetsPage {
    pub offset_revision: u64,
    pub topic_visibility_revision: u64,
    pub entries: Vec<FetchedOffsetRecord>,
    pub next: Option<BrokerCursor>,
}

/// Disjoint reserved producer ID range `[start_inclusive, end_exclusive)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProducerBlockResult {
    pub start_inclusive: i64,
    pub end_exclusive: i64,
}
