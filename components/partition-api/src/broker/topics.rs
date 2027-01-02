//! Topic lifecycle, partition manifest, and routing-binding DTOs for PM broker metadata.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::BrokerCursor;

/// Lifecycle state of a broker topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum TopicState {
    Provisioning = 0,
    Active = 1,
    Deleting = 2,
    Aborting = 3,
    Retired = 4,
}

impl TopicState {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Provisioning),
            1 => Some(Self::Active),
            2 => Some(Self::Deleting),
            3 => Some(Self::Aborting),
            4 => Some(Self::Retired),
            _ => None,
        }
    }
}

/// Durable SM create-fence token allocated once per `BeginTopic`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ProvisioningToken {
    pub namespace_id: Uuid,
    pub provision_seq: u64,
}

/// Immutable LakeStream extent provisioning parameters stored on topic/ATG specs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TopicExtentPolicy {
    pub min_capacity: u32,
    pub max_capacity: u32,
    pub cache: bool,
    pub scale_factor: u16,
    pub enable_extent_pool: bool,
}

/// Immutable provisioning parameters submitted with `BeginTopic`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicSpec {
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub storage_class: u8,
    pub timestamp_type: u8,
    pub retention_ms: i64,
    pub max_message_bytes: i32,
    pub mqtt_partition_strategy: u8,
    pub extent_policy: TopicExtentPolicy,
    pub default_filter: String,
    /// Inline custom exchange filters when small; empty when `staged_bindings_gen` is set.
    pub initial_custom_filters: Vec<String>,
    /// Optional pre-staged immutable binding generation for large filter sets.
    pub staged_bindings_gen: Option<u64>,
}

/// Partition-to-stream mapping recorded under a topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TopicPartitionRecord {
    pub partition_idx: i32,
    pub stream_id: u32,
}

/// Visible descriptor for an `Active` topic.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicDescriptor {
    pub topic_id: Uuid,
    pub name: String,
    pub num_partitions: i32,
    pub replication_factor: i16,
    pub storage_class: u8,
    pub timestamp_type: u8,
    pub retention_ms: i64,
    pub max_message_bytes: i32,
    pub mqtt_partition_strategy: u8,
    pub extent_policy: TopicExtentPolicy,
    pub state: TopicState,
    pub active_bindings_gen: u64,
    pub bindings_version: u64,
    pub topic_version: u64,
    pub partitions: Vec<TopicPartitionRecord>,
}

/// Nonterminal provisioning/aborting/deleting topic manifest for recovery paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicWorkRecord {
    pub topic_id: Uuid,
    pub op_id: Uuid,
    pub token: ProvisioningToken,
    pub state: TopicState,
    pub sm_creates_closed: bool,
    pub spec: TopicSpec,
    pub recorded_partitions: Vec<TopicPartitionRecord>,
    pub removed_partitions: Vec<i32>,
    pub topic_version: u64,
}

/// Destination category bound to a topic filter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum BindingDestinationType {
    Stream = 1,
    Queue = 2,
    Subscription = 3,
}

impl BindingDestinationType {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::Stream),
            2 => Some(Self::Queue),
            3 => Some(Self::Subscription),
            _ => None,
        }
    }
}

/// One persisted binding record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingRecord {
    pub binding_id: u64,
    pub destination_type: BindingDestinationType,
    pub destination_id: Uuid,
    pub bindings_gen: u64,
    pub topic_filter: String,
    pub is_default: bool,
}

/// Atomic mutation against a topic's non-default exchange bindings.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum BindingChange {
    Set(Vec<String>),
    Add(Vec<String>),
    Subtract(Vec<String>),
    Clear,
    /// Atomically flip `active_bindings_gen` to a finalized staged version.
    CommitStaged {
        bindings_gen: u64,
    },
}

/// Selector for `GetTopic`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TopicLookupKey {
    Name(String),
    Id(Uuid),
}

/// Result of `GetTopic`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicLookupResult {
    pub topic_visibility_revision: u64,
    pub topic: Option<TopicDescriptor>,
}

/// One page of `Active` topics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicsPage {
    pub topic_visibility_revision: u64,
    pub topics: Vec<TopicDescriptor>,
    pub next: Option<BrokerCursor>,
}

/// One page of nonterminal pending topic work records.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingTopicsPage {
    pub topics: Vec<TopicWorkRecord>,
    pub next: Option<BrokerCursor>,
}

/// One page of active bindings (either global reload or scoped to one topic).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BindingsPage {
    pub bindings_revision: u64,
    pub bindings: Vec<BindingRecord>,
    pub next: Option<BrokerCursor>,
}

/// Result of `BeginTopic`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginTopicResult {
    pub topic_id: Uuid,
    pub op_id: Uuid,
    pub token: ProvisioningToken,
    pub bindings_gen: u64,
    pub topic_version: u64,
}

/// Result of `RecordPartition`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordPartitionResult {
    pub recorded_count: u32,
    pub topic_version: u64,
}

/// Result of `PublishTopic`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublishTopicResult {
    pub topic_version: u64,
    pub topic_visibility_revision: u64,
    pub bindings_version: u64,
}

/// Result of `ChangeBindings` or `SetPartitionStrategy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangeBindingsResult {
    pub topic_version: u64,
    pub active_bindings_gen: u64,
    pub bindings_version: u64,
}

/// Result of `PurgeTopicPage`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PurgeTopicPageResult {
    pub offsets_deleted: u32,
    pub bindings_deleted: u32,
    pub partitions_deleted: u32,
    pub done: bool,
    pub next: Option<BrokerCursor>,
}
