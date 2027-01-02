//! Bounded version-staging DTOs for large atomic group snapshots and binding replacements.

use aws_lc_rs::digest;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::groups::{CoordinatorToken, GroupHeader};

/// Deterministic byte encoding of a binding part's custom filters for SHA-256 verification.
pub fn encode_binding_part_canonical(filters: &[String]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(filters.len() as u32).to_be_bytes());
    for f in filters {
        out.extend_from_slice(&(f.len() as u32).to_be_bytes());
        out.extend_from_slice(f.as_bytes());
    }
    out
}

/// SHA-256 digest of a typed binding part's custom filters.
pub fn sha256_binding_filters(filters: &[String]) -> [u8; 32] {
    let encoded = encode_binding_part_canonical(filters);
    digest::digest(&digest::SHA256, &encoded)
        .as_ref()
        .try_into()
        .expect("SHA-256 is 32 bytes")
}

/// Allowed domain targets for multi-part staged versions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum StagingKind {
    GroupSnapshot = 1,
    TopicBindings = 2,
}

impl StagingKind {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Self::GroupSnapshot),
            2 => Some(Self::TopicBindings),
            _ => None,
        }
    }
}

/// Request to start a staged upload under finite per-upload, per-owner and cluster quotas.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginVersionRequest {
    /// Owner scope key (`group_id` bytes for `GroupSnapshot`, `topic_id` 16 bytes for `TopicBindings`).
    pub owner_key: Bytes,
    pub kind: StagingKind,
    pub base_version: u64,
    pub expected_records: u32,
    pub expected_bytes: u64,
    /// Optional coordinator token when staging a group snapshot.
    pub coordinator_token: Option<CoordinatorToken>,
    /// Required for `StagingKind::TopicBindings`: binds create or replacement intent.
    pub operation_id: Option<Uuid>,
    /// For `StagingKind::TopicBindings`: `true` = pre-`BeginTopic` create intent (`base_version == 0`,
    /// topic absent); `false` = replacement on an `Active` topic matching `base_version`.
    pub is_create: bool,
    /// Required for `StagingKind::TopicBindings`: canonical protected default filter written once by PM.
    pub default_filter: Option<String>,
}

/// Result of `BeginVersion`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginVersionResult {
    pub staged_version: u64,
}

/// One sequential chunk/part uploaded into a staged version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPartRequest {
    pub owner_key: Bytes,
    pub kind: StagingKind,
    pub staged_version: u64,
    pub ordinal: u32,
    pub records_in_part: u32,
    /// Encoded records or raw blob chunk (bounded by `MAX_BROKER_BLOB_CHUNK_BYTES`).
    pub payload: Bytes,
    /// SHA-256 digest of `payload` (or canonical `filters` for `TopicBindings`) for duplicate-part verification.
    pub payload_sha256: [u8; 32],
    /// Normalized custom binding filters materialized directly into `broker_binding` for `TopicBindings`.
    pub filters: Vec<String>,
}

/// Result of `PutPart`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPartResult {
    pub staged_version: u64,
    pub next_ordinal: u32,
}

/// Finalize a complete staged version atomically.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitVersionRequest {
    pub owner_key: Bytes,
    pub kind: StagingKind,
    pub staged_version: u64,
    pub base_version: u64,
    /// Rolling SHA-256 digest across all uploaded parts in ordinal order.
    pub total_sha256: [u8; 32],
    /// Required for `StagingKind::GroupSnapshot`.
    pub coordinator_token: Option<CoordinatorToken>,
    /// Required for `StagingKind::GroupSnapshot`.
    pub state_version: Option<u64>,
    /// Required for `StagingKind::GroupSnapshot`.
    pub group_header: Option<GroupHeader>,
}

/// Result of `CommitVersion`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitVersionResult {
    pub committed_version: u64,
}

/// Abort an uncommitted staged version and release staging quota.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortVersionRequest {
    pub owner_key: Bytes,
    pub kind: StagingKind,
    pub staged_version: u64,
}

/// Read one chunk of a large immutable blob field by version and chunk ordinal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadBlobChunkRequest {
    pub owner_key: Bytes,
    pub kind: StagingKind,
    pub version: u64,
    pub record_key: Bytes,
    pub field_tag: u8,
    pub chunk_ordinal: u32,
}

/// Result of `ReadBlobChunk`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadBlobChunkResult {
    pub total_bytes: u64,
    pub chunk: Bytes,
    pub has_more: bool,
}
