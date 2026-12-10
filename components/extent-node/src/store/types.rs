use bytes::Bytes;
use common::types::{EntrySequence, Epoch, ExtentId, ROLE_PRIMARY, StreamId};
use tokio::sync::mpsc::Sender;

use rpc::frame::Frame;

/// Notification emitted by the Primary to update Stream Manager about extent state.
/// Sent to the SM connection task which forwards it as an UPDATE_EXTENT frame.
#[derive(Debug, Clone)]
pub enum ExtentUpdate {
    /// Extent reached write quorum after autonomous seal (`new_extent_id == 0`
    /// indicates a `SealedOnly` backpressure seal without successor).
    Sealed {
        stream_id: StreamId,
        sealed_extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        new_extent_id: ExtentId,
        new_extent_capacity: u32,
        epoch: Epoch,
        producer_state: Option<Bytes>,
    },
    /// Periodic progress report for an active extent (observability).
    Progress {
        stream_id: StreamId,
        extent_id: ExtentId,
        current_offset: u64,
        epoch: Epoch,
    },
    /// Extent was flushed to S3 (EN notifies SM after successful upload).
    Flushed {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        s3_key: String,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
    },
}

// ── Replica info ─────────────────────────────────────────────────────────────

/// Replication role and topology info for a single extent on this ExtentNode.
#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    /// Stream this extent belongs to.
    pub stream_id: StreamId,
    /// Extent this replica assignment covers.
    pub extent_id: ExtentId,
    /// Epoch in which this role assignment is valid.
    pub epoch: Epoch,
    /// 0 = Primary, 1+ = Secondary.
    pub role: u8,
    /// Total replication factor (used for quorum calculation).
    pub replication_factor: u8,
    /// All secondary addresses (Primary only). Empty for secondaries.
    pub replica_addrs: Vec<String>,
}

impl ReplicaInfo {
    pub fn is_primary(&self) -> bool {
        self.role == ROLE_PRIMARY
    }

    pub fn is_primary_at(&self, epoch: Epoch) -> bool {
        self.is_primary() && self.epoch == epoch
    }

    /// True if RF=1 (no secondaries needed). Immediate ACK.
    pub fn is_standalone(&self) -> bool {
        self.replication_factor <= 1 || self.replica_addrs.is_empty()
    }

    /// Number of secondary ACKs required for quorum.
    /// Formula: rf / 2 (integer division).
    /// RF=1: 0, RF=2: 1, RF=3: 1, RF=4: 2
    pub fn required_secondary_acks(&self) -> u32 {
        (self.replication_factor as u32) / 2
    }
}

// ── Pipelined group commit types ─────────────────────────────────────────────

/// A pending append job delegated from a follower to the active writer.
///
/// When a thread arrives at a stream and finds another writer already active
/// (via `in_flight` counter), it pushes an `AppendJob` into the stream's channel
/// and returns immediately. The active writer drains these jobs as a batch.
pub(crate) struct AppendJob {
    pub request_id: u32,
    pub stream_id: StreamId,
    /// Epoch under which this append was admitted by the Primary.
    pub epoch: Epoch,
    /// `0` for single-entry `Append`; `>= 1` for universally framed `AppendBatch`.
    pub entry_count: u32,
    /// Single-entry logical `offset_span` (ignored when `entry_count > 0`).
    pub offset_span: u32,
    /// Single-entry client-supplied timestamp in Unix epoch milliseconds
    /// (ignored when `entry_count > 0`). Interpretation is governed by the
    /// stream's `TimestampType` (`LogAppendTime` overwrites with Primary clock;
    /// `CreateTime` preserves verbatim, including `0`).
    pub timestamp_ms: u64,
    /// Single-entry idempotent producer sequence metadata (used when `entry_count == 0`).
    pub sequence: EntrySequence,
    /// Per-entry idempotent producer sequence metadata (used when `entry_count > 0`).
    pub sequences: Vec<EntrySequence>,
    pub payload: Bytes,
    /// Channel back to the client connection for sending response frames.
    /// `None` in test mode (no client connection).
    pub response_tx: Option<Sender<Frame>>,
}

const ROLE_LOCK_SHARDS: usize = 64;

#[repr(align(64))]
struct CachePaddedRwLock(parking_lot::RwLock<()>);

/// Read-mostly thread-sharded RwLock for `role_transition`.
///
/// Hot-path readers acquire only their thread-local cache-line-aligned shard
/// (zero cross-core cache-line contention even when all worker threads hammer
/// the same stream). Cold writers (`RegisterExtent`, `Seal`, `ForwardInitExtent`,
/// `Shutdown`) acquire all shards in ascending index order.
///
/// Because each shard uses writer-preferring `parking_lot::RwLock`, `read()` is
/// **non-recursive** and must never be nested on the same thread (pass resolved
/// state or use `_with_replica` / `_locked` helpers instead).
pub(crate) struct ShardedRwLock {
    shards: [CachePaddedRwLock; ROLE_LOCK_SHARDS],
}

pub(crate) struct ShardedRwLockWriteGuard<'a> {
    _guards: [parking_lot::RwLockWriteGuard<'a, ()>; ROLE_LOCK_SHARDS],
}

impl ShardedRwLock {
    pub(crate) fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| CachePaddedRwLock(parking_lot::RwLock::new(()))),
        }
    }

    #[inline(always)]
    fn shard_index() -> usize {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
        thread_local! {
            static SHARD: usize = NEXT_SHARD.fetch_add(1, Ordering::Relaxed) & (ROLE_LOCK_SHARDS - 1);
        }
        SHARD.with(|&idx| idx)
    }

    #[inline(always)]
    pub(crate) fn read(&self) -> parking_lot::RwLockReadGuard<'_, ()> {
        self.shards[Self::shard_index()].0.read()
    }

    pub(crate) fn write(&self) -> ShardedRwLockWriteGuard<'_> {
        ShardedRwLockWriteGuard {
            _guards: std::array::from_fn(|i| self.shards[i].0.write()),
        }
    }
}
