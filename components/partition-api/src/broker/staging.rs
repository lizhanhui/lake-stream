//! Bounded multi-part version-staging DTOs for typed topic binding generations.

use aws_lc_rs::digest;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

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

/// Request to start a staged binding generation upload under finite per-upload, per-owner,
/// and cluster quotas.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginVersionRequest {
    pub topic_id: Uuid,
    pub base_version: u64,
    pub expected_records: u32,
    pub expected_bytes: u64,
    /// Binds create or replacement intent for idempotent claim verification.
    pub operation_id: Uuid,
    /// `true` = pre-`BeginTopic` create intent (`base_version == 0`, topic absent);
    /// `false` = replacement on an `Active` topic matching `base_version`.
    pub is_create: bool,
    /// Canonical protected default filter written once by PM under the hidden generation.
    pub default_filter: String,
}

/// Result of `BeginVersion`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginVersionResult {
    pub staged_version: u64,
}

/// One sequential part of normalized custom binding filters uploaded into a staged generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPartRequest {
    pub topic_id: Uuid,
    pub staged_version: u64,
    pub ordinal: u32,
    pub records_in_part: u32,
    /// SHA-256 digest of `encode_binding_part_canonical(&filters)` for duplicate-part verification.
    pub payload_sha256: [u8; 32],
    /// Normalized custom binding filters materialized directly into `pm_broker_binding`.
    pub filters: Vec<String>,
}

/// Result of `PutPart`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutPartResult {
    pub staged_version: u64,
    pub next_ordinal: u32,
}

/// Seal a complete staged binding generation without publishing it yet.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitVersionRequest {
    pub topic_id: Uuid,
    pub staged_version: u64,
    pub base_version: u64,
    /// Rolling SHA-256 digest across all uploaded parts' canonical encodings in ordinal order.
    pub total_sha256: [u8; 32],
}

/// Result of `CommitVersion`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitVersionResult {
    pub committed_version: u64,
}

/// Abort an unclaimed staged binding generation and release staging quota.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AbortVersionRequest {
    pub topic_id: Uuid,
    pub staged_version: u64,
}
