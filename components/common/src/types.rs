use std::fmt::{Display, Formatter, Result};

use bytes::Bytes;

/// Magic byte identifying our wire protocol.
pub const MAGIC: u8 = 0xEF;

/// Current protocol version (v3: length-field framing with FlatBuffers metadata).
pub const PROTOCOL_VERSION: u8 = 3;

/// Wire framing prefix length in bytes: `frame_length(4) + metadata_length(4) = 8`.
pub const HEADER_LEN: usize = 8;

/// Length of the leading `frame_length` u32 BE field.
pub const FRAME_LENGTH_FIELD_LEN: usize = 4;

/// Length of the `metadata_length` u32 BE field inside each frame.
pub const METADATA_LENGTH_FIELD_LEN: usize = 4;

/// Flag on all request-response opcodes: success response.
/// When clear (0x00) and FLAG_RESPONSE_ERROR also clear: request frame.
/// When set (0x01): success response frame.
/// Error responses use FLAG_RESPONSE_ERROR (0x80) instead.
pub const FLAG_RESPONSE: u8 = 0x01;

/// Flag on UPDATE_EXTENT: extent was sealed, new extent created (or SealedOnly with new_extent_id=0).
pub const FLAG_EXTENT_SEALED: u8 = 0x00;
/// Flag on UPDATE_EXTENT: extent was flushed to S3.
pub const FLAG_EXTENT_FLUSHED: u8 = 0x02;
/// Flag on UPDATE_EXTENT: progress report for an active extent (avoids 0x01 = FLAG_RESPONSE).
pub const FLAG_EXTENT_PROGRESS: u8 = 0x04;

/// Flag on FORWARD: normal per-record replication.
pub const FLAG_FORWARD_APPEND: u8 = 0x00;
/// Flag on FORWARD: init-extent notification (new extent metadata).
pub const FLAG_FORWARD_INIT_EXTENT: u8 = 0x01;
/// Flag on FORWARD: CRC32 checksum verification for sealed extent.
pub const FLAG_FORWARD_CHECKSUM: u8 = 0x02;
/// Flag on FORWARD: extent flushed to S3 notification (request).
pub const FLAG_FORWARD_FLUSHED: u8 = 0x03;
/// Flag on FORWARD: extent flushed acknowledgement (response).
pub const FLAG_FORWARD_FLUSHED_ACK: u8 = 0x04;

/// Flag on DESCRIBE_STREAM: lookup by stream name instead of stream_id.
/// When set, variable header carries [name_len:u16][name_bytes] after count.
/// Uses 0x02 (not 0x01) to avoid conflict with FLAG_RESPONSE.
pub const FLAG_DESCRIBE_STREAM_BY_NAME: u8 = 0x02;

/// Shared flag on response opcodes indicating the response carries an
/// opcode-specific error header instead of the success header layout.
pub const FLAG_RESPONSE_ERROR: u8 = 0x80;

/// Flag on APPEND: system-generated tick for capacity scaling.
/// When set, the append is synthetic (no payload), flagged for special handling.
/// Uses 0x02 (not 0x01) to avoid conflict with FLAG_RESPONSE.
pub const FLAG_SYSTEM_TICK: u8 = 0x02;

/// Flag on SEAL_EXTENT_NODE: phase 2 commit with authoritative committed offset.
/// SM broadcasts after computing quorum offset so replicas correct their local
/// seal point. Uses 0x02 (not 0x01) to avoid conflict with FLAG_RESPONSE.
pub const FLAG_SEAL_COMMIT: u8 = 0x02;

/// Flag on SEAL_EXTENT_NODE: phase 2 commit acknowledgement.
/// Sent by EN back to SM after processing SealExtentNodeCommit.
pub const FLAG_SEAL_COMMIT_RESP: u8 = 0x03;

/// Unique identifier for a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamId(pub u32);

impl Display for StreamId {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.0)
    }
}

/// Unique identifier for an extent within a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ExtentId(pub u32);

impl Display for ExtentId {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.0)
    }
}

/// Stream epoch. Identifies a replica set assignment. Bumped by Stream Manager
/// on node failure or rebalancing; within an epoch the Primary can autonomously
/// create extents on extent-full without SM involvement.
///
/// Newly created streams start at [`INITIAL_STREAM_EPOCH`] (`Epoch(1)`),
/// reserving `Epoch(0)` strictly for explicit unversioned append wildcards so
/// initial-epoch zombie writers are always fenced by `EpochStale` (`CARBON-011`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Epoch(pub u32);

/// Initial epoch assigned to every newly created stream (`CARBON-011`).
pub const INITIAL_STREAM_EPOCH: Epoch = Epoch(1);

impl Display for Epoch {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.0)
    }
}

/// Logical offset within a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Offset(pub u64);

impl Display for Offset {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.0)
    }
}

/// Unique identifier for an ExtentNode node (typically its listen address).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct NodeId(pub String);

impl Display for NodeId {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.0)
    }
}

/// Wire protocol operation codes, grouped by category with gaps for future growth.
///
/// All request-response opcodes use a single opcode with flags to distinguish
/// direction: flag=0x00 request, flag=0x01 (FLAG_RESPONSE) success response,
/// flag=0x80 (FLAG_RESPONSE_ERROR) error response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Opcode {
    // -- Data path (0x01-0x0F): Client <-> ExtentNode --
    /// Create a new stream. Flags: 0x00=request, 0x01=response, 0x80=error.
    CreateStream = 0x01,
    /// Append a message. Flags: 0x00=request, 0x01=ack, 0x80=error.
    Append = 0x03,
    /// Dedicated forward opcode for Primary→Secondary replication.
    /// Carries all metadata (including byte_pos) so the secondary writes
    /// each record at the exact same position as the primary.
    Forward = 0x05,
    /// Epoch-based seal: Client ↔ StreamManager.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    SealStreamManager = 0x06,
    /// Epoch-based seal: StreamManager ↔ ExtentNode.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    SealExtentNode = 0x07,
    /// Query max offset. Flags: 0x00=request, 0x01=response, 0x80=error.
    QueryOffset = 0x08,
    /// Read messages. Flags: 0x00=request, 0x01=response, 0x80=error.
    Read = 0x0A,
    /// Lookup offset by timestamp on ExtentNode. Flags: 0x00=request, 0x01=response, 0x80=error.
    LookupTimestamp = 0x0C,

    // -- Lifecycle (0x10-0x1F): ExtentNode <-> StreamManager --
    /// ExtentNode Connect. Flags: 0x00=request, 0x01=ack, 0x80=error.
    Connect = 0x10,
    /// ExtentNode Disconnect. Flags: 0x00=request, 0x01=ack, 0x80=error.
    Disconnect = 0x12,
    Heartbeat = 0x14,
    /// Register extent replica. Flags: 0x00=request, 0x01=ack, 0x80=error.
    RegisterExtent = 0x15,
    Watermark = 0x17,
    /// Ordered lifecycle update from EN to SM (Sealed / Progress / Flushed).
    /// Request-response: flags 0x00/0x02/0x04=request, 0x01=ack, 0x80=error.
    UpdateExtent = 0x18,
    /// SM queries an EN for all extents it holds for a stream (recovery path).
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    ReportExtents = 0x19,
    /// SM commands EN to flush a sealed extent to S3 (disaster recovery).
    /// Fire-and-forget: no response.
    FlushExtent = 0x1B,
    /// Primary EN reports stalled/quarantined minority Secondary replica(s) to SM
    /// for proactive epoch healing (`RF >= 3`).
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    HealReplica = 0x1D,

    // -- Management (0x30-0x3F): Client <-> StreamManager --
    /// Describe stream extents. Flags: 0x00=request, 0x01=response, 0x80=error.
    /// Request flag 0x02=by-name lookup (FLAG_DESCRIBE_STREAM_BY_NAME).
    DescribeStream = 0x30,
    /// Describe a single extent. Flags: 0x00=request, 0x01=response, 0x80=error.
    DescribeExtent = 0x32,
    /// Seek: resolve offset to extent. Flags: 0x00=request, 0x01=response, 0x80=error.
    Seek = 0x34,
    /// SeekTimestamp: resolve timestamp to extent/offset. Flags: 0x00=request, 0x01=response, 0x80=error.
    SeekTimestamp = 0x36,
    /// Describe one or all ExtentNodes (state, topology, metrics, drain status).
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    DescribeNode = 0x38,
    /// Isolate an ExtentNode (`Alive -> Draining`) and fail over its active streams.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    IsolateNode = 0x3A,
    /// Return a `Draining` ExtentNode back to `Alive`.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    UnisolateNode = 0x3C,
    /// Delete a stream and its metadata from StreamManager.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    DeleteStream = 0x3E,
    /// Describe a stream's persisted epoch-transition state machine rows
    /// (diagnosis: activation/Phase 2 states + event timeline).
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    DescribeTransitions = 0x40,
    /// Operator force-seal / repair for stream(s) that lost Primary and Secondary
    /// seal quorum (single stream or `--all`, optional `--dry-run`, `--accept-data-loss`).
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    RepairStream = 0x42,
    /// Managed WAL compare-and-advance writer fence: Client <-> StreamManager.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    FenceWalWriter = 0x44,
    /// Close a broker topic provisioning create token: Client <-> StreamManager.
    /// Flags: 0x00=request, 0x01=response, 0x80=error.
    CloseTopicCreates = 0x45,
}

impl Opcode {
    pub fn from_u8(value: u8) -> Option<Opcode> {
        match value {
            // Data path
            0x01 => Some(Opcode::CreateStream),
            0x03 => Some(Opcode::Append),
            0x05 => Some(Opcode::Forward),
            0x06 => Some(Opcode::SealStreamManager),
            0x07 => Some(Opcode::SealExtentNode),
            0x08 => Some(Opcode::QueryOffset),
            0x0A => Some(Opcode::Read),
            0x0C => Some(Opcode::LookupTimestamp),
            // Lifecycle
            0x10 => Some(Opcode::Connect),
            0x12 => Some(Opcode::Disconnect),
            0x14 => Some(Opcode::Heartbeat),
            0x15 => Some(Opcode::RegisterExtent),
            0x17 => Some(Opcode::Watermark),
            0x18 => Some(Opcode::UpdateExtent),
            0x19 => Some(Opcode::ReportExtents),
            0x1B => Some(Opcode::FlushExtent),
            0x1D => Some(Opcode::HealReplica),
            // Management
            0x30 => Some(Opcode::DescribeStream),
            0x32 => Some(Opcode::DescribeExtent),
            0x34 => Some(Opcode::Seek),
            0x36 => Some(Opcode::SeekTimestamp),
            0x38 => Some(Opcode::DescribeNode),
            0x3A => Some(Opcode::IsolateNode),
            0x3C => Some(Opcode::UnisolateNode),
            0x3E => Some(Opcode::DeleteStream),
            0x40 => Some(Opcode::DescribeTransitions),
            0x42 => Some(Opcode::RepairStream),
            0x44 => Some(Opcode::FenceWalWriter),
            0x45 => Some(Opcode::CloseTopicCreates),
            _ => None,
        }
    }
}

/// Storage class for a stream's sealed extents (ordered by durability tier).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[repr(u8)]
pub enum StorageClass {
    /// Sealed extents stay in memory only. Evicted when cache_extents limit is hit.
    /// Data is lost after eviction (acceptable for ephemeral workloads).
    Memory = 0,
    /// Sealed extents are uploaded to S3 for durability. Eviction only after flush.
    S3 = 1,
    /// Primary ExtentNode persists every append to a local NVMe/EBS ring-buffer
    /// journal (`io_uring` `O_DIRECT` + `RWF_DSYNC`) before acknowledging clients,
    /// in addition to Secondary RAM replication and S3 flush durability.
    JournalS3 = 2,
}

impl StorageClass {
    pub fn from_u8(value: u8) -> Option<StorageClass> {
        match value {
            0 => Some(StorageClass::Memory),
            1 => Some(StorageClass::S3),
            2 => Some(StorageClass::JournalS3),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }

    /// Whether sealed extents of this class must be durably flushed to S3 before eviction.
    #[inline]
    pub const fn uses_s3(self) -> bool {
        matches!(self, StorageClass::S3 | StorageClass::JournalS3)
    }

    /// Whether the Primary ExtentNode must persist appends to its local disk journal
    /// before acknowledging clients.
    #[inline]
    pub const fn uses_journal(self) -> bool {
        matches!(self, StorageClass::JournalS3)
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            StorageClass::Memory => "memory",
            StorageClass::S3 => "s3",
            StorageClass::JournalS3 => "journal_s3",
        }
    }

    pub fn from_config_str(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "memory" | "mem" | "0" => Some(StorageClass::Memory),
            "s3" | "1" => Some(StorageClass::S3),
            "journal_s3" | "journals3" | "journal-s3" | "2" => Some(StorageClass::JournalS3),
            _ => None,
        }
    }
}

impl Display for StorageClass {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        write!(f, "{}", self.as_str())
    }
}

/// Per-stream timestamp assignment policy (mirrors Kafka's `message.timestamp.type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum TimestampType {
    /// Server-assigned monotonic `LogAppendTime` (`max(unix_now_ms(), stream.last_timestamp_ms)`).
    /// Any client-provided timestamp on append is ignored and overwritten by the Primary.
    #[default]
    LogAppendTime = 0,
    /// Client-supplied `CreateTime` (e.g., Kafka `RecordBatch.maxTimestamp`).
    /// Stored verbatim (including `0` and out-of-order timestamps).
    CreateTime = 1,
}

impl TimestampType {
    pub fn from_u8(value: u8) -> Option<TimestampType> {
        match value {
            0 => Some(TimestampType::LogAppendTime),
            1 => Some(TimestampType::CreateTime),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Capacity-scaling policy for extents within a stream. Describes only
/// sizing/caching — no durability or identity semantics.
///
/// A zero on any field means "use the server default".
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExtentPolicy {
    /// Maximum extents to retain in memory for the stream (0 = default).
    pub cache: u16,
    /// Minimum extent capacity in bytes (0 = default).
    pub min_capacity: u32,
    /// Maximum extent capacity in bytes (0 = default).
    pub max_capacity: u32,
    /// Adaptive-growth multiplier on extent-full (0 = default).
    pub scale_factor: u8,
    /// Whether to retain recycled extents in `extent_pool` and eagerly pre-allocate
    /// a background standby arena for low-latency rollovers. Defaults to `false`
    /// to halve per-stream memory footprint on high-density / warm workloads.
    pub enable_extent_pool: bool,
}

/// Full per-stream configuration threaded through replica registration,
/// seal-and-new allocation, and forwarded extent init.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamConfig {
    pub stream_id: StreamId,
    pub replication_factor: u8,
    pub epoch: Epoch,
    pub storage_class: StorageClass,
    pub timestamp_type: TimestampType,
    pub policy: ExtentPolicy,
}

/// Lifecycle state of an extent in metadata.
///
/// - `Mutable` (`1`): accepting appends in RAM
/// - `Immutable` (`2`): frozen in RAM with finalized bounds/CRC32, awaiting S3 flush
///   (or terminal state for `StorageClass::Memory`)
/// - `Flushed` (`3`): durably persisted in S3/COS (`s3_key` populated), eligible for RAM eviction
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ExtentState {
    Unspecified = 0,
    Mutable = 1,
    Immutable = 2,
    Flushed = 3,
}

impl ExtentState {
    pub fn from_u8(value: u8) -> Option<ExtentState> {
        match value {
            0 => Some(ExtentState::Unspecified),
            1 => Some(ExtentState::Mutable),
            2 => Some(ExtentState::Immutable),
            3 => Some(ExtentState::Flushed),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Operational state of an ExtentNode node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[repr(u8)]
pub enum NodeState {
    Unspecified = 0,
    Alive = 1,
    Dead = 2,
    Draining = 3,
}

impl NodeState {
    pub fn from_u8(value: u8) -> Option<NodeState> {
        match value {
            0 => Some(NodeState::Unspecified),
            1 => Some(NodeState::Alive),
            2 => Some(NodeState::Dead),
            3 => Some(NodeState::Draining),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn as_str(self) -> &'static str {
        match self {
            NodeState::Unspecified => "Unspecified",
            NodeState::Alive => "Alive",
            NodeState::Dead => "Dead",
            NodeState::Draining => "Draining",
        }
    }
}

impl std::fmt::Display for NodeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Replication role constants used in `RegisterExtent` and replica metadata.
pub const ROLE_PRIMARY: u8 = 0;
pub const ROLE_SECONDARY: u8 = 1;

/// Runtime metrics reported by an ExtentNode in each heartbeat.
/// Used by StreamManager's allocator for load-aware extent placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize)]
pub struct NodeMetrics {
    /// Available (free) memory in bytes.
    pub available_memory_bytes: u64,
    /// Total system memory in bytes.
    pub total_memory_bytes: u64,
    /// Current append operations per second (measured over last heartbeat interval).
    pub appends_per_sec: u32,
    /// Number of active (non-sealed) extents hosted on this node.
    pub active_extent_count: u32,
    /// Bytes written per second (measured over last heartbeat interval).
    pub bytes_written_per_sec: u64,
}

/// Volatile Memory-class arena capacity advice carried in `Heartbeat` metadata.
/// Not persisted in Raft or MySQL `NodeMetrics`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ArenaReport {
    /// Configured per-node `max_memory_bytes` (`0` = unlimited).
    pub limit: u64,
    /// Sum of minimum retained windows across hosted Memory replicas on this node.
    pub windows: u64,
}

impl ArenaReport {
    pub fn remaining(self) -> u64 {
        if self.limit == 0 {
            u64::MAX
        } else {
            self.limit.saturating_sub(self.windows)
        }
    }

    pub fn multiplier(self) -> u32 {
        if self.limit == 0 || self.windows == 0 {
            return u32::MAX;
        }
        ((self.limit - self.limit.div_ceil(4)) / self.windows).clamp(1, u64::from(u32::MAX)) as u32
    }
}

/// Per-replica growth multiplier returned in `HeartbeatAck` metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArenaHint {
    pub addr: String,
    pub multiplier: u32,
}

/// Detailed status of an ExtentNode returned by `DescribeNode` / `UnisolateNode`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct NodeDetail {
    pub node_id: String,
    pub addr: String,
    pub state: NodeState,
    pub drain_mode: Option<IsolateMode>,
    pub availability_zone: String,
    pub placement_group: String,
    pub incarnation_id: u64,
    pub heartbeat_interval_ms: u32,
    pub last_heartbeat_age_ms: u64,
    pub metrics: Option<NodeMetrics>,
    pub active_primary_count: u32,
    pub active_secondary_count: u32,
    pub unflushed_immutable_s3_count: u32,
    pub at_risk_immutable_s3_count: u64,
    pub drain_safe: bool,
    /// Whether this ExtentNode has a local disk journal active for `StorageClass::JournalS3`.
    pub journal_enabled: bool,
}

impl NodeDetail {
    /// Whether an operator or CLI (`lsctl isolate --wait`, `wait_node_drained`)
    /// can consider this node completely drained and safe to decommission.
    pub fn is_drain_complete(&self) -> bool {
        self.state == NodeState::Draining && self.active_primary_count == 0 && self.drain_safe
    }

    /// Whether this node still hosts active replicas that must be evacuated or
    /// sealed by `NodeController` before `ExtentNode::stop()` closes TCP ingress
    /// (Step 1). Unlike [`Self::is_drain_complete`], this does not block shutdown
    /// on local S3 uploads (drained in Step 6) or unrelated cluster-wide degraded
    /// streams.
    pub fn has_blocking_active_extents(&self) -> bool {
        self.state == NodeState::Draining
            && (self.active_primary_count > 0
                || (self.active_secondary_count > 0 && !self.drain_safe))
    }
}

/// One event from a stream's epoch-transition timeline (`DescribeTransitions`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EpochTransitionEventInfo {
    pub axis: String,
    pub from_state: String,
    pub to_state: String,
    pub reason: Option<String>,
    pub actor: Option<String>,
    pub age_secs: i64,
}

/// Persisted epoch-transition state for one epoch, as returned by
/// `DescribeTransitions` (diagnosis surface for the SM seal state machine).
/// State fields are the Rust debug names of the SM-side enums (e.g.
/// `activation = "Ready"`, `phase2 = "Pending"`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct EpochTransitionInfo {
    pub stream_id: u32,
    pub epoch: u32,
    pub kind: String,
    pub activation: String,
    pub phase2: String,
    pub prev_extent_id: Option<u32>,
    pub prev_start_offset: Option<u64>,
    pub prev_end_offset: Option<u64>,
    pub new_extent_id: Option<u32>,
    pub register_attempts: u32,
    pub phase2_attempts: u32,
    pub last_error: Option<String>,
    pub owner: Option<String>,
    pub version: u32,
    pub updated_age_secs: i64,
    pub events: Vec<EpochTransitionEventInfo>,
}

/// Outcome of a `RepairStream` (`0x42`) inspection or force-seal operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[repr(u8)]
pub enum RepairOutcome {
    /// Sealed cleanly via Primary or intersecting Secondary quorum (zero data loss).
    RepairedZeroLoss = 0,
    /// Force-sealed from >= 1 surviving Secondary below quorum (potential data loss; DR S3 flush triggered).
    RepairedFromSurvivor = 1,
    /// Force-sealed to durable metadata floor with 0 surviving replicas (potential data loss).
    RepairedFromMetadataFloor = 2,
    /// Dry-run: stream appears recoverable without data loss.
    WouldRepairZeroLoss = 3,
    /// Dry-run: stream lacks Primary and Secondary seal quorum; force-repair would accept data loss.
    WouldRepairDataLoss = 4,
    /// Stream already has a live Primary and quorum; skipped without mutation.
    HealthySkipped = 5,
    /// Repair failed (see `detail`).
    Failed = 6,
}

impl RepairOutcome {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::RepairedZeroLoss),
            1 => Some(Self::RepairedFromSurvivor),
            2 => Some(Self::RepairedFromMetadataFloor),
            3 => Some(Self::WouldRepairZeroLoss),
            4 => Some(Self::WouldRepairDataLoss),
            5 => Some(Self::HealthySkipped),
            6 => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RepairedZeroLoss => "RepairedZeroLoss",
            Self::RepairedFromSurvivor => "RepairedFromSurvivor",
            Self::RepairedFromMetadataFloor => "RepairedFromMetadataFloor",
            Self::WouldRepairZeroLoss => "WouldRepairZeroLoss",
            Self::WouldRepairDataLoss => "WouldRepairDataLoss",
            Self::HealthySkipped => "HealthySkipped",
            Self::Failed => "Failed",
        }
    }
}

/// Per-stream result item returned by `RepairStream` (`0x42`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RepairStreamItem {
    pub stream_id: u32,
    pub stream_name: String,
    pub storage_class: StorageClass,
    pub old_epoch: u32,
    pub new_epoch: u32,
    pub sealed_end_offset: u64,
    pub new_primary_addr: String,
    pub outcome: RepairOutcome,
    pub data_loss: bool,
    pub detail: String,
}

/// Isolation policy for `IsolateNode` RPC (`0x3A`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize)]
#[repr(u8)]
pub enum IsolateMode {
    /// Planned evacuation (rolling upgrades / maintenance): evacuates streams with
    /// `>= RF/2 + 1` Alive peers and skips under-quorum streams without fencing.
    #[default]
    Planned = 0,
    /// Emergency / Spot-reclaim / `SIGTERM` evacuation with durability safety nets:
    /// evacuates streams with `>= RF/2 + 1` Alive peers, actively seals remaining
    /// under-quorum streams as `SealedOnly` so they flush to S3 immediately, and
    /// offloads sealed S3 uploads where the target node is Primary to a healthy
    /// Alive Secondary peer.
    Panic = 1,
}

impl IsolateMode {
    pub fn from_u8(value: u8) -> Option<IsolateMode> {
        match value {
            0 => Some(IsolateMode::Planned),
            1 => Some(IsolateMode::Panic),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn as_str(self) -> &'static str {
        match self {
            IsolateMode::Planned => "Planned",
            IsolateMode::Panic => "Panic",
        }
    }
}

impl std::fmt::Display for IsolateMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Outcome returned by StreamManager in response to `HealReplica` (`0x1D`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum HealReplicaAction {
    /// SM bumped the epoch (clearing quarantine on `N == RF` or replacing the
    /// stalled Secondary on `N > RF`).
    Healed = 0,
    /// No spare `Alive` node exists and the stalled Secondary is not a reachable
    /// `Alive` peer (e.g. `Dead`/`Draining` during a Model 1 rolling restart),
    /// or `RF < 3` — skipped without sealing.
    SkippedNoSpare = 1,
    /// The stream had already advanced past the reported epoch.
    SkippedStaleEpoch = 2,
}

impl HealReplicaAction {
    pub fn from_u8(value: u8) -> Option<HealReplicaAction> {
        match value {
            0 => Some(HealReplicaAction::Healed),
            1 => Some(HealReplicaAction::SkippedNoSpare),
            2 => Some(HealReplicaAction::SkippedStaleEpoch),
            _ => None,
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }

    pub fn as_str(self) -> &'static str {
        match self {
            HealReplicaAction::Healed => "Healed",
            HealReplicaAction::SkippedNoSpare => "SkippedNoSpare",
            HealReplicaAction::SkippedStaleEpoch => "SkippedStaleEpoch",
        }
    }
}

impl std::fmt::Display for HealReplicaAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Byte size of the universal inline entry header across `AppendBatch`, `Extent`
/// arenas, `ForwardBatch`, `ReadResp`, and S3 SST Data Blocks:
/// `[payload_len: u32 BE (4B)][timestamp_ms: u64 BE (8B)][offset_span: u32 BE (4B)]`.
pub const ENTRY_HEADER_SIZE: usize = 16;

/// RPC body ceiling, including encoded metadata and its length prefix.
pub const MAX_FRAME_BODY_LEN: usize = 64 * 1024 * 1024;

/// Reserve 1 KiB for the fixed FlatBuffers envelopes of Append, Forward and
/// ReadResp. A packed sequence vector additionally uses 16 bytes per slot.
/// Framed storage bytes already include ENTRY_HEADER_SIZE for each entry.
pub const fn max_framed_append_bytes(sequence_slots: usize) -> usize {
    (MAX_FRAME_BODY_LEN - 1024).saturating_sub(sequence_slots.saturating_mul(16))
}

/// A single stream entry returned by Read operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord {
    /// Base logical offset of this entry within the stream.
    pub offset: Offset,
    /// Number of logical offsets spanned by this entry (always 1-based `>= 1`;
    /// `1` for single records, `lastOffsetDelta + 1` for Kafka `RecordBatch`es).
    pub offset_span: u32,
    /// Timestamp (Unix epoch milliseconds): server-assigned `LogAppendTime` or
    /// client-supplied `CreateTime`.
    pub timestamp_ms: u64,
    /// Application payload bytes.
    pub payload: Bytes,
}

impl StreamRecord {
    /// Exclusive logical end offset of this entry (`offset + offset_span`).
    #[inline]
    pub fn next_offset(&self) -> Offset {
        Offset(self.offset.0.saturating_add(self.offset_span as u64))
    }
}

/// Result of resolving a target millisecond timestamp to a stream offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimestampLookupResult {
    /// - When `matched_timestamp_ms` is `Some(_)`: the smallest retained offset
    ///   (`>= trim_offset`) whose `record.timestamp_ms >= target_timestamp_ms`.
    /// - When `matched_timestamp_ms` is `None`: the stream's quorum-committed
    ///   exclusive tail (`next_offset`), meaning all existing records have
    ///   `timestamp_ms < target_timestamp_ms` (or the stream is empty).
    pub offset: Offset,
    /// Timestamp of the matched record at `offset`, or `None` if positioned at tail.
    pub matched_timestamp_ms: Option<u64>,
}

/// Compact extent summary carried in `SealExtentNodeResp.predecessors` and
/// `ReportExtentsResp.extents` for autonomous extent reconciliation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentSummary {
    pub extent_id: ExtentId,
    pub start_offset: u64,
    pub end_offset: u64,
    pub state: ExtentState,
    pub first_timestamp_ms: u64,
    pub max_timestamp_ms: u64,
}

/// Quorum-committed active extent progress entry carried in
/// `UpdateExtentProgressBatch.entries` (`CARBON-006`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExtentProgressEntry {
    pub stream_id: StreamId,
    pub epoch: Epoch,
    pub extent_id: ExtentId,
    pub current_offset: Offset,
}

/// Describes a single extent with its replica set — returned by management APIs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentInfo {
    pub extent_id: u32,
    pub start_offset: u64,
    pub end_offset: u64,
    pub state: ExtentState,
    pub epoch: Epoch,
    pub replicas: Vec<ReplicaDetail>,
    /// Authoritative S3 object key when `state == ExtentState::Flushed`, enabling
    /// stateless cold reads on any live ExtentNode regardless of replica restarts.
    pub s3_key: Option<String>,
    /// First entry timestamp (Unix ms, entry 0) in this extent (0 when empty/unsealed).
    pub first_timestamp_ms: u64,
    /// Maximum record timestamp (Unix ms) in this extent (0 when empty/unsealed).
    pub max_timestamp_ms: u64,
}

/// One replica of an extent with node health info.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaDetail {
    /// TCP address of the ExtentNode serving this replica (e.g., "host:port").
    pub node_addr: String,
    /// Replication role: 0 = Primary, 1+ = Secondary.
    pub role: u8,
    /// Whether the serving ExtentNode is currently alive (heartbeat active).
    pub is_alive: bool,
}

/// Optional idempotent producer sequence metadata attached to an `Append`/`AppendBatch`/
/// `Forward`/`ForwardBatch` entry (`producer_id == -1` denotes a non-idempotent write).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntrySequence {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
}

impl EntrySequence {
    pub const NONE: Self = Self {
        producer_id: -1,
        producer_epoch: -1,
        base_sequence: -1,
    };

    #[inline]
    pub const fn is_enabled(self) -> bool {
        self.producer_id >= 0
    }
}

impl Default for EntrySequence {
    fn default() -> Self {
        Self::NONE
    }
}

/// Error codes sent in Error response frames.
///
/// Note: Under the epoch-based seal model, extent-local states (`ExtentFull`,
/// `ExtentImmutable`) exist strictly as internal `StorageError` variants inside
/// ExtentNode — wire protocol errors speak in terms of epochs (`EpochSealed`,
/// `EpochStale`, `SealRequired`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum ErrorCode {
    Ok = 0,
    UnknownStream = 1,
    InvalidOffset = 2,
    EpochSealed = 3,
    InternalError = 4,
    EpochStale = 5,
    NotPrimary = 6,
    OutOfOrderSequence = 7,
    InvalidProducerEpoch = 8,
    UnknownProducerId = 9,
    ReplicationTimeout = 10,
    InvalidRequest = 11,
    PayloadTooLarge = 12,
    ResourceExhausted = 13,
    NodeShuttingDown = 14,
    UnknownNode = 15,
    SealRequired = 16,
    StreamAlreadyExists = 17,
    WriterFenced = 18,
}

impl ErrorCode {
    pub fn from_u16(value: u16) -> Option<ErrorCode> {
        match value {
            0 => Some(ErrorCode::Ok),
            1 => Some(ErrorCode::UnknownStream),
            2 => Some(ErrorCode::InvalidOffset),
            3 => Some(ErrorCode::EpochSealed),
            4 => Some(ErrorCode::InternalError),
            5 => Some(ErrorCode::EpochStale),
            6 => Some(ErrorCode::NotPrimary),
            7 => Some(ErrorCode::OutOfOrderSequence),
            8 => Some(ErrorCode::InvalidProducerEpoch),
            9 => Some(ErrorCode::UnknownProducerId),
            10 => Some(ErrorCode::ReplicationTimeout),
            11 => Some(ErrorCode::InvalidRequest),
            12 => Some(ErrorCode::PayloadTooLarge),
            13 => Some(ErrorCode::ResourceExhausted),
            14 => Some(ErrorCode::NodeShuttingDown),
            15 => Some(ErrorCode::UnknownNode),
            16 => Some(ErrorCode::SealRequired),
            17 => Some(ErrorCode::StreamAlreadyExists),
            18 => Some(ErrorCode::WriterFenced),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arena_report_replica_density_tiers_and_remaining() {
        for (count, min, tier) in [
            (25, 8, 64),
            (50, 8, 32),
            (125, 8, 16),
            (250, 8, 8),
            (500, 4, 4),
        ] {
            let report = ArenaReport {
                limit: 12 * 1024,
                windows: count * 4 * min,
            };
            assert_eq!(report.remaining(), report.limit - report.windows);
            assert_eq!(
                (min as u32 * report.multiplier()).min(64).ilog2(),
                (tier as u32).ilog2()
            );
        }
        assert_eq!(ArenaReport::default().remaining(), u64::MAX);
        assert_eq!(ArenaReport::default().multiplier(), u32::MAX);
    }
}
