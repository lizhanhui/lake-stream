mod cluster;
mod stream_client;
#[cfg(test)]
mod tests;

use std::time::Duration;

use bytes::Bytes;
use common::config::{DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_SM_REQUEST_TIMEOUT_MS};
use common::types::{EntrySequence, Epoch, ExtentId, ExtentInfo, Offset, TimestampLookupResult};

pub use cluster::ClusterClient;
pub use stream_client::StreamClient;

/// Offset, count, byte cap, and optional S3 key parameters for bounded extent reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadBounds<'a> {
    pub offset: Offset,
    pub max_entries: u32,
    pub max_offset: u64,
    pub max_bytes: u32,
    pub s3_key: Option<&'a str>,
}

/// Parameters for querying the earliest record with `timestamp_ms >= target` on an ExtentNode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupTimestampRequest<'a> {
    pub timestamp_ms: u64,
    pub extent_id: Option<ExtentId>,
    pub min_offset: u64,
    pub max_offset: u64,
    pub s3_key: Option<&'a str>,
}

/// Default TCP connection budget for storage endpoints.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS);
/// Default per-request budget for storage RPCs.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_millis(DEFAULT_SM_REQUEST_TIMEOUT_MS);

/// Durable proof returned by StreamManager `FenceWalWriter` after sealing the
/// previous stream epoch under strict quorum, advancing `stream.writer_token`,
/// and confirming all successor replicas are `ActivationState::Ready`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalFenceProof {
    pub stream_id: common::types::StreamId,
    pub previous_epoch: Epoch,
    pub sealed_epoch: Epoch,
    pub committed_end: u64,
    pub writer_token: u64,
    pub primary_addr: String,
}

/// Result of a successful single-entry append: base logical offset, offset span,
/// stored timestamp (`LogAppendTime` or `CreateTime`), plus extent/epoch diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendResult {
    /// Base logical offset assigned to this entry.
    pub offset: Offset,
    /// Number of logical offsets spanned by this entry (always 1-based `>= 1`).
    pub offset_span: u32,
    /// Entry timestamp (Unix epoch milliseconds).
    pub timestamp_ms: u64,
    /// The extent the entry was written to (server-assigned, for diagnostics).
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    /// Inline stream `trim_offset` observed on the Primary.
    pub trim_offset: u64,
}

/// Input item for [`StreamClient::append_entries`] and [`ClusterClient::append_entries`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendEntryInput {
    pub payload: Bytes,
    /// Number of logical offsets spanned by this entry (`>= 1`).
    pub offset_span: u32,
    /// Client-supplied timestamp in Unix epoch milliseconds.
    ///
    /// Interpretation is governed by the stream's [`common::types::TimestampType`]:
    /// - [`common::types::TimestampType::LogAppendTime`]: ignored/overwritten by the Primary's monotonic clock.
    /// - [`common::types::TimestampType::CreateTime`]: stored verbatim (including `0` and out-of-order values).
    pub timestamp_ms: u64,
    /// Optional idempotent producer sequence metadata (`None` for non-idempotent writes).
    pub sequence: Option<EntrySequence>,
}

/// Result of a successful batch append: first assigned logical offset (`base_offset`),
/// `entry_count`, total logical `offset_span`, assigned/max `timestamp_ms`, and
/// extent/epoch diagnostics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppendBatchResult {
    pub base_offset: Offset,
    pub entry_count: u32,
    pub offset_span: u32,
    pub timestamp_ms: u64,
    pub extent_id: ExtentId,
    pub epoch: Epoch,
    /// Inline stream `trim_offset` observed on the Primary.
    pub trim_offset: u64,
}

/// Response from StreamManager `SeekTimestamp` (`0x36`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeekTimestampResolution {
    pub trim_offset: u64,
    pub exact_match: Option<(Offset, Option<u64>)>,
    pub extents: Vec<ExtentInfo>,
}

/// Response from ExtentNode `LookupTimestamp` (`0x0C`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupTimestampOutcome {
    /// Resolved directly by the ExtentNode (in RAM, S3, or live tail).
    Resolved(TimestampLookupResult),
    /// Primary has evicted/prior-epoch history that may contain `timestamp_ms`;
    /// caller should fall back to StreamManager `SeekTimestamp`.
    NeedSmFallback,
}
