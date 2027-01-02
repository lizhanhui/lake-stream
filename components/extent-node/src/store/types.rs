use std::time::Duration;

use bytes::Bytes;
use common::types::{
    EntrySequence, Epoch, ExtentId, ExtentPolicy, Offset, ROLE_PRIMARY, StorageClass, StreamId,
    TimestampType,
};
use tokio::sync::mpsc::Sender;
use tokio::sync::oneshot;

use rpc::frame::Frame;

use crate::stream::{SealNotification, SealOutcome};

/// Urgent Primary-side trigger for quorum-blocking `RF = 2` Secondary failures.
///
/// Delivered off the hot path via a bounded non-blocking channel to the
/// ExtentNode heal sweeper task so `RF = 2` Secondary crashes (`Connection refused`)
/// and silent freezes (`replication_timeout`) invoke `HealReplica` (`0x1D`)
/// immediately instead of waiting `1.5 * heartbeat_interval_ms + check_interval`.
#[derive(Debug, Clone)]
pub(crate) enum UrgentHealEvent {
    /// Downstream TCP session to `secondary_addr` broke and the immediate
    /// reconnect attempt failed (e.g., peer crashed with `Connection refused`).
    PeerConnectFailed { secondary_addr: String },
    /// A replicated Primary stream (`RF >= 2`) expired at least one `PendingAck`
    /// after `replication_timeout` because write quorum could not be reached
    /// (e.g., `RF = 2` secondary lost or `RF >= 3` majority secondaries quarantined).
    QuorumTimeout {
        stream_id: StreamId,
        epoch: Epoch,
        secondary_addrs: Vec<String>,
    },
}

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
    ///
    /// Checks `replication_factor <= 1` strictly (not `replica_addrs.is_empty()`)
    /// so journal-replayed `RF >= 2` extents with empty peer addresses are never
    /// misclassified as standalone during seal or shutdown recovery.
    pub fn is_standalone(&self) -> bool {
        self.replication_factor <= 1
    }

    /// Number of secondary ACKs required for quorum.
    /// Formula: rf / 2 (integer division).
    /// RF=1: 0, RF=2: 1, RF=3: 1, RF=4: 2
    pub fn required_secondary_acks(&self) -> u32 {
        (self.replication_factor as u32) / 2
    }

    /// Zero-allocation `Copy` summary for hot-path Primary append handlers
    /// (avoids cloning `replica_addrs: Vec<String>` on every single append).
    #[inline]
    pub(crate) const fn write_replica(&self) -> PrimaryWriteReplica {
        PrimaryWriteReplica {
            extent_id: self.extent_id,
            replication_factor: self.replication_factor,
        }
    }
}

/// Stack-copied subset of [`ReplicaInfo`] needed by hot-path Primary appends.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PrimaryWriteReplica {
    pub extent_id: ExtentId,
    pub replication_factor: u8,
}

impl PrimaryWriteReplica {
    #[inline]
    pub const fn is_standalone(self) -> bool {
        self.replication_factor <= 1
    }

    #[inline]
    pub const fn required_secondary_acks(self) -> u32 {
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
    /// Managed WAL writer token carried by the client frame (`0` if unmanaged).
    pub writer_token: u64,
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
    /// Timestamp when the append request entered the ExtentNode handler (if latency stats enabled).
    pub received_at: Option<quanta::Instant>,
}

/// Secondary replication job queued onto `job_tx` only when `in_flight > 0`
/// (preserving strict FIFO order across `ForwardInitExtent -> Forward* ->
/// ForwardChecksum -> ForwardFlushed` while letting `admin_rx` fence ahead).
pub(crate) enum ForwardJob {
    InitExtent {
        frame: Frame,
    },
    Single {
        frame: Frame,
        reply: oneshot::Sender<Option<Frame>>,
    },
    Batch {
        frames: Vec<Frame>,
        reply: oneshot::Sender<Option<Frame>>,
    },
    BatchFrame {
        frame: Frame,
        reply: oneshot::Sender<Option<Frame>>,
    },
    Checksum {
        frame: Frame,
    },
    Flushed {
        frame: Frame,
        reply: oneshot::Sender<Frame>,
    },
}

/// FIFO data-plane job drained by the stream's single-writer `in_flight` leader.
#[allow(clippy::large_enum_variant)]
pub(crate) enum StreamJob {
    Append(AppendJob),
    Forward(ForwardJob),
}

/// High-priority per-stream control and housekeeping operation executed inside
/// the stream's single-writer `in_flight` pipeline (drained ahead of `job_rx`).
pub(crate) enum StreamOps {
    SealPrepare {
        request_id: u32,
        epoch: Epoch,
        extent_id_from: ExtentId,
        req_start_offset: u64,
        reply: oneshot::Sender<Frame>,
    },
    SealCommit {
        request_id: u32,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
        reply: oneshot::Sender<Frame>,
    },
    RegisterExtent {
        request_id: u32,
        extent_id: ExtentId,
        role: u8,
        start_offset: Offset,
        epoch: Epoch,
        replication_factor: u8,
        storage_class: StorageClass,
        timestamp_type: TimestampType,
        policy: ExtentPolicy,
        replica_addrs: Vec<String>,
        timestamp_floor_ms: u64,
        trim_offset: u64,
        writer_token: u64,
        decoded_producer_state: Option<crate::producer_state::ProducerStateTable>,
        reply: oneshot::Sender<Frame>,
    },
    FenceStaleEpoch {
        epoch: Epoch,
        reply: oneshot::Sender<()>,
    },
    Delete {
        reply: oneshot::Sender<(
            Vec<crate::extent::Extent>,
            Vec<crate::extent::ExtentWriter>,
            std::collections::VecDeque<crate::extent::ExtentWriter>,
        )>,
    },
    MarkExtentFlushed {
        extent_id: ExtentId,
        expected_epoch: Option<Epoch>,
        reply: oneshot::Sender<Option<bool>>,
    },
    ResumeDeferredSuccessor {
        reply: oneshot::Sender<Option<SealNotification>>,
    },
    ReleaseSpares {
        reply: oneshot::Sender<()>,
    },
    EvictExpiredFlushed {
        ttl: Duration,
        reply: oneshot::Sender<usize>,
    },
    CaptureProducerSnapshot {
        max_end_offset: Option<u64>,
        now_ms: u64,
        expiration_ms: u64,
        reply: oneshot::Sender<Option<Bytes>>,
    },
    ShutdownSealStandalone {
        epoch: Epoch,
        reply: oneshot::Sender<(SealOutcome, Option<Bytes>)>,
    },
    ShutdownSealReplicated {
        epoch: Epoch,
        target_end: u64,
        reply: oneshot::Sender<(SealOutcome, bool, Option<Bytes>)>,
    },
    /// Proactive local journal tail reclamation: seals `extent_id` if it is still
    /// the stream's active non-empty `Mutable` extent so it flushes to S3 and unpins.
    JournalReclaim {
        extent_id: ExtentId,
        reply: oneshot::Sender<SealOutcome>,
    },
}
