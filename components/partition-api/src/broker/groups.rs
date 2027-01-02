//! Kafka consumer-group, committed-offset, and producer-ID block DTOs for PM broker metadata.

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{BrokerCursor, Peer};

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

/// Persisted header of a consumer group.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupHeader {
    pub group_id: String,
    pub state: GroupStateKind,
    pub generation_id: i32,
    pub protocol_type: String,
    pub protocol_name: String,
    pub leader_id: String,
}

/// Persisted member snapshot belonging to one group version.
///
/// Explicit `Option<Bytes>` preserves SQL `NULL` vs empty `b""` semantics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMemberRecord {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub subscription_meta: Option<Bytes>,
    pub assignment: Option<Bytes>,
}

/// Result of `AcquireGroup`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AcquireGroupResult {
    pub token: CoordinatorToken,
    pub group_version: u64,
    pub offset_revision: u64,
    /// `false` when the claim is unpublished (not yet visible to `ListGroups`).
    pub exists: bool,
}

/// Result of `ReadGroup(group, version)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadGroupResult {
    pub header: Option<GroupHeader>,
    pub group_version: u64,
    pub offset_revision: u64,
    pub members: Vec<GroupMemberRecord>,
    pub next: Option<BrokerCursor>,
}

/// Result of `PutGroupSnapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutGroupSnapshotResult {
    pub group_version: u64,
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
    pub members: Vec<GroupMemberRecord>,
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
