use bytes::Bytes;
use common::types::{
    ArenaHint, ArenaReport, EntrySequence, Epoch, EpochTransitionInfo, ErrorCode, ExtentId,
    ExtentInfo, ExtentPolicy, ExtentProgressEntry, ExtentSummary, HealReplicaAction, IsolateMode,
    NodeDetail, NodeMetrics, Offset, Opcode, RepairStreamItem, StorageClass, StreamConfig,
    StreamId, TimestampType,
};

/// Fixed header fields present in every frame on the wire.
///
/// During encoding, `flags` is computed from `Option` fields in the variable
/// header (eliminating stale-flag bugs). During decoding, `flags` and `version`
/// are populated from the wire bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FixedHeader {
    pub opcode: Opcode,
    /// Protocol version. Set from the wire on decode; defaults to PROTOCOL_VERSION on encode.
    pub version: u8,
    /// Flags byte. Computed from Option fields on encode; set from wire on decode.
    pub flags: u8,
}

/// Opcode-specific variable header.
///
/// Each variant contains exactly the fields that are valid for that opcode,
/// enforced at compile time. Flag-dependent fields use `Option<T>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VariableHeader {
    Append {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        /// Number of logical offsets spanned by this entry (1-based `>= 1`).
        offset_span: u32,
        /// Client-supplied timestamp in Unix epoch milliseconds.
        ///
        /// Interpretation is governed by the stream's `TimestampType`:
        /// - `LogAppendTime`: ignored/overwritten by the Primary's monotonic clock.
        /// - `CreateTime`: stored verbatim (including `0` and out-of-order values).
        timestamp_ms: u64,
        /// Optional idempotent producer sequence metadata (`EntrySequence::NONE` when disabled).
        sequence: EntrySequence,
    },
    AppendAck {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        offset: Offset,
        offset_span: u32,
        timestamp_ms: u64,
        trim_offset: u64,
    },
    AppendAckError {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        error_code: ErrorCode,
        trim_offset: u64,
    },
    /// Batched append frame whose bulk payload contains `entry_count` contiguous
    /// universally framed entries (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`).
    AppendBatch {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        entry_count: u32,
        /// Optional per-entry idempotent producer sequence metadata (empty when all entries are
        /// non-idempotent; `len == entry_count` when any entry has `producer_id >= 0`).
        sequences: Vec<EntrySequence>,
    },
    /// Batch append acknowledgement returning the first assigned offset (`base_offset`),
    /// total `entry_count`, total logical `offset_span`, and the Primary-assigned `timestamp_ms`.
    AppendBatchAck {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        base_offset: Offset,
        entry_count: u32,
        offset_span: u32,
        timestamp_ms: u64,
        timestamp_type: TimestampType,
        trim_offset: u64,
    },
    Read {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        max_entries: u32,
        /// Exclusive logical offset upper bound (`0` = unbounded).
        max_offset: u64,
        /// Byte ceiling for bulk payload (`0` = server default 32 MiB cap).
        max_bytes: u32,
        /// Optional S3 object key supplied by callers (e.g. `ClusterClient::read`)
        /// for `Flushed` extents so any live ExtentNode can serve cold reads statelessly.
        s3_key: Option<String>,
    },
    ReadResp {
        request_id: u32,
        stream_id: StreamId,
        /// Actual floor-aligned base offset of the first emitted entry.
        base_offset: Offset,
        entry_count: u32,
        /// Quorum-committed exclusive tail offset (High Watermark) observed on the serving node.
        high_watermark: Offset,
        /// True when the served extent is already sealed or read from S3 (`KBC-002`).
        extent_sealed: bool,
        /// True iff the serving node is currently the unsealed Active Primary for the read extent (`KBC-002`).
        is_active_primary: bool,
    },
    ReadRespError {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        offset: Offset,
        error_code: ErrorCode,
    },
    SealStreamManagerRequest {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
    },
    SealStreamManagerResp {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
        new_epoch: Epoch,
        primary_addr: Bytes,
    },
    SealStreamManagerRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    SealExtentNodePrepare {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id_from: ExtentId,
        start_offset: u64,
    },
    SealExtentNodeResp {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: u64,
        end_offset: u64,
        /// Autonomous predecessor extents (`extent_id_from .. extent_id`) for SM reconciliation.
        predecessors: Vec<ExtentSummary>,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        /// Optional encoded `ProducerStateTable` snapshot at `end_offset`.
        producer_state: Option<Bytes>,
        /// True when the ExtentNode reconstructed this sealed epoch from its local
        /// `JournalS3` disk ring-buffer on startup rather than live in-memory state.
        recovered_from_journal: bool,
    },
    SealExtentNodeRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// Phase 2 seal commit (SealExtentNode, flag=0x02).
    /// SM broadcasts the authoritative committed offset so replicas commit
    /// their local seal point. Request-response with request_id.
    SealExtentNodeCommit {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    },
    /// Successful SealExtentNodeCommit response (flag=0x03).
    SealExtentNodeCommitResp {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    CreateStream {
        request_id: u32,
        stream_name: Bytes,
        replication_factor: u8,
        /// Storage class for sealed extents: S3 (0) or Memory (1).
        storage_class: StorageClass,
        /// Per-stream timestamp policy: LogAppendTime (0) or CreateTime (1).
        timestamp_type: TimestampType,
        /// Extent sizing/caching policy.
        policy: ExtentPolicy,
    },
    CreateStreamResp {
        request_id: u32,
        stream_id: StreamId,
    },
    CreateStreamRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
    QueryOffset {
        request_id: u32,
        stream_id: StreamId,
        /// When true, ExtentNode rejects the request with `NotPrimary` unless it is the
        /// current unsealed Primary replica for `stream_id` (`KBC-002`).
        require_active_primary: bool,
    },
    QueryOffsetResp {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
    },
    QueryOffsetRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// Lookup the smallest offset whose record timestamp >= `timestamp_ms` on an ExtentNode.
    /// When `extent_id` is `None`, queries the Primary across in-memory extents (fast path).
    /// When `extent_id` is `Some`, queries that specific extent (hot RAM or cold S3 via `s3_key`).
    LookupTimestamp {
        request_id: u32,
        stream_id: StreamId,
        timestamp_ms: u64,
        extent_id: Option<ExtentId>,
        min_offset: u64,
        max_offset: u64,
        s3_key: Option<String>,
    },
    LookupTimestampResp {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
        matched_timestamp_ms: Option<u64>,
        need_sm_fallback: bool,
    },
    LookupTimestampRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    Connect {
        request_id: u32,
        node_id: String,
        addr: String,
        heartbeat_interval_ms: u32,
        availability_zone: String,
        placement_group: String,
        /// Per-process incarnation ID generated once on ExtentNode startup.
        /// Changes across in-place restarts on the same `(node_id, addr)` so SM
        /// can detect lost in-memory state immediately (ISSUE3-001).
        incarnation_id: u64,
        /// Whether this ExtentNode has a local disk journal active for `StorageClass::JournalS3`.
        journal_enabled: bool,
    },
    ConnectAck {
        request_id: u32,
    },
    ConnectAckError {
        request_id: u32,
        error_code: ErrorCode,
    },
    Disconnect {
        request_id: u32,
        node_id: String,
    },
    DisconnectAck {
        request_id: u32,
    },
    DisconnectAckError {
        request_id: u32,
        error_code: ErrorCode,
    },
    Heartbeat {
        request_id: u32,
        node_id: String,
        metrics: NodeMetrics,
        arena: ArenaReport,
    },
    HeartbeatAck {
        request_id: u32,
        arena_hints: Vec<ArenaHint>,
    },
    HeartbeatError {
        request_id: u32,
        error_code: ErrorCode,
    },
    RegisterExtent {
        request_id: u32,
        extent_id: ExtentId,
        /// 0 = Primary, 1+ = Secondary.
        role: u8,
        /// SM-assigned authoritative start offset of the extent being registered.
        /// Extent Nodes must use this value instead of inferring it from local state.
        start_offset: Offset,
        /// Stream identity, replication, epoch, durability, and sizing policy.
        config: StreamConfig,
        /// Secondary replica addresses (non-empty for Primary when RF >= 2).
        replica_addrs: Vec<String>,
        /// Authoritative monotonic timestamp floor (`MAX(max_timestamp)` of prior sealed/flushed extents).
        timestamp_floor_ms: u64,
        /// Current stream `trim_offset` floor from retention GC.
        trim_offset: u64,
        /// Optional encoded `ProducerStateTable` snapshot carried across epoch transitions.
        producer_state: Option<Bytes>,
    },
    RegisterExtentAck {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    RegisterExtentAckError {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
    },
    Watermark {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        offset: Offset,
    },
    /// Extent sealed: Primary EN sealed a quorum-durable extent and optionally created a successor
    /// (`new_extent_id == ExtentId(0)` indicates a `SealedOnly` backpressure seal).
    /// Request-response (`UpdateExtentAck` / `UpdateExtentError`).
    UpdateExtentImmutable {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        sealed_extent_id: ExtentId,
        start_offset: Offset,
        end_offset: Offset,
        new_extent_id: ExtentId,
        /// Capacity of the newly created extent (may be different due to adaptive scaling).
        new_extent_capacity: u32,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
        /// Optional encoded `ProducerStateTable` snapshot checkpointed on autonomous rollover.
        producer_state: Option<Bytes>,
    },
    /// Active extent progress report (UpdateExtent, flag=0x04).
    /// Request-response periodic update of current offset for observability.
    UpdateExtentProgress {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        current_offset: Offset,
    },
    /// Batched active extent progress report across multiple Primary streams (`CARBON-006`).
    UpdateExtentProgressBatch {
        request_id: u32,
        entries: Vec<ExtentProgressEntry>,
    },
    /// Extent flushed to S3 (UpdateExtent, flag=0x02).
    /// Request-response: EN notifies SM after successful S3 upload of an already-Sealed extent.
    UpdateExtentFlushed {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extent_id: ExtentId,
        start_offset: Offset,
        end_offset: Offset,
        s3_key: Option<String>,
        first_timestamp_ms: u64,
        max_timestamp_ms: u64,
    },
    /// Successful acknowledgement for an `UpdateExtent*` lifecycle RPC.
    UpdateExtentAck {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        /// True when `epoch` matches the stream's current active epoch in SM.
        epoch_active: bool,
    },
    /// Error response for an `UpdateExtent*` lifecycle RPC.
    UpdateExtentError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// SM queries an EN for all extents it holds for a stream at a given epoch (0x19).
    ReportExtents {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
    },
    /// EN response to ReportExtents with extent state for reconciliation (0x1A).
    ReportExtentsResp {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        extents: Vec<ExtentSummary>,
    },
    ReportExtentsRespError {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        error_code: ErrorCode,
    },
    /// Per-record replication (Forward, flag=0x00).
    /// Carries byte_pos so the secondary writes each record at the exact same
    /// arena position as the primary.
    /// Fire-and-forget: no request_id; secondary responds with cumulative Watermark.
    Forward {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        offset: Offset,
        byte_pos: u64,
        offset_span: u32,
        timestamp_ms: u64,
        sequence: EntrySequence,
    },
    /// Batched primary→secondary replication frame whose bulk payload is a single
    /// contiguous zero-copy arena slice
    /// (`[payload_len: u32 BE][timestamp_ms: u64 BE][offset_span: u32 BE][payload]...`)
    /// containing `entry_count` entries spanning `offset_span` logical offsets.
    ForwardBatch {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: Offset,
        start_byte_pos: u64,
        entry_count: u32,
        offset_span: u32,
        sequences: Vec<EntrySequence>,
    },
    /// Init-extent notification (Forward, flag=0x01). No payload, no response.
    /// Sent once by primary when it starts using a new extent,
    /// before any Forward frames for that extent. Carries extent metadata
    /// so the secondary can create the extent with the correct capacity.
    ForwardInitExtent {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: Offset,
        extent_capacity: u32,
        cache_extents: u16,
        /// Minimum extent capacity for adaptive sizing on this stream.
        min_extent_capacity: u32,
        /// Maximum extent capacity for adaptive sizing on this stream.
        max_extent_capacity: u32,
        /// Growth factor for adaptive capacity scaling.
        extent_growth_factor: u8,
        /// Storage class for sealed extents: S3 (0) or Memory (1).
        storage_class: StorageClass,
        /// Per-stream timestamp policy: LogAppendTime (0) or CreateTime (1).
        timestamp_type: TimestampType,
        /// Whether extent-pool recycling and background standby arena pre-allocation are enabled.
        enable_extent_pool: bool,
    },
    /// CRC32 checksum verification (Forward, flag=0x02). Fire-and-forget.
    /// Sent by primary after sealing an extent so secondaries can verify
    /// data integrity of the replicated extent.
    ForwardChecksum {
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        checksum: u32,
        committed_bytes: u64,
    },
    /// Extent flushed to S3 notification (Forward, flag=0x03).
    /// Request-response: sent by SM to alive replicas after committing `UpdateExtentFlushed`.
    ForwardFlushed {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
    },
    /// Acknowledgement from replica after marking extent flushed (Forward, flag=0x04).
    ForwardFlushedAck {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    /// SM commands EN to flush a sealed extent to S3 (disaster recovery, 0x1B).
    /// Request-response: SM sends request, EN responds with Resp or RespError.
    FlushExtent {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        epoch: Epoch,
        start_offset: u64,
        end_offset: u64,
    },
    /// Successful FlushExtent response: EN accepted the flush (or already flushed).
    FlushExtentResp {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    /// Error FlushExtent response: EN could not process the flush.
    FlushExtentRespError {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
    },
    DescribeStream {
        request_id: u32,
        stream_id: StreamId,
        count: u32,
        /// Stream name for name-based lookup (FLAG_DESCRIBE_STREAM_BY_NAME).
        stream_name: Option<Bytes>,
    },
    DescribeStreamResp {
        request_id: u32,
        stream_id: StreamId,
        extents: Vec<ExtentInfo>,
    },
    DescribeStreamRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    DescribeExtent {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
    },
    DescribeExtentResp {
        request_id: u32,
        stream_id: StreamId,
        extents: Vec<ExtentInfo>,
    },
    DescribeExtentRespError {
        request_id: u32,
        stream_id: StreamId,
        extent_id: ExtentId,
        error_code: ErrorCode,
    },
    Seek {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
    },
    SeekResp {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
        extents: Vec<ExtentInfo>,
    },
    SeekRespError {
        request_id: u32,
        stream_id: StreamId,
        offset: Offset,
        error_code: ErrorCode,
    },
    SeekTimestamp {
        request_id: u32,
        stream_id: StreamId,
        timestamp_ms: u64,
    },
    SeekTimestampResp {
        request_id: u32,
        stream_id: StreamId,
        timestamp_ms: u64,
        trim_offset: u64,
        exact_match: Option<(Offset, Option<u64>)>,
        extents: Vec<ExtentInfo>,
    },
    SeekTimestampRespError {
        request_id: u32,
        stream_id: StreamId,
        timestamp_ms: u64,
        error_code: ErrorCode,
    },
    DescribeNode {
        request_id: u32,
        target: Option<String>,
    },
    DescribeNodeResp {
        request_id: u32,
        nodes: Vec<NodeDetail>,
    },
    DescribeNodeRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
    DescribeTransitions {
        request_id: u32,
        stream_id: StreamId,
        limit: u32,
    },
    DescribeTransitionsResp {
        request_id: u32,
        stream_id: StreamId,
        transitions: Vec<EpochTransitionInfo>,
    },
    DescribeTransitionsRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    RepairStream {
        request_id: u32,
        stream_id: StreamId,
        stream_name: Option<String>,
        all_stuck: bool,
        dry_run: bool,
        accept_data_loss: bool,
    },
    RepairStreamResp {
        request_id: u32,
        results: Vec<RepairStreamItem>,
    },
    RepairStreamRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
    IsolateNode {
        request_id: u32,
        target: String,
        mode: IsolateMode,
    },
    IsolateNodeResp {
        request_id: u32,
        node: NodeDetail,
    },
    IsolateNodeRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
    UnisolateNode {
        request_id: u32,
        target: String,
    },
    UnisolateNodeResp {
        request_id: u32,
        node: NodeDetail,
    },
    UnisolateNodeRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
    /// Primary EN reports stalled/quarantined minority Secondary replica(s) to SM
    /// for proactive epoch healing (`0x1D`, `RF >= 3`).
    HealReplica {
        request_id: u32,
        stream_id: StreamId,
        epoch: Epoch,
        stalled_addrs: Vec<String>,
    },
    /// Response from SM for `HealReplica`.
    HealReplicaResp {
        request_id: u32,
        stream_id: StreamId,
        new_epoch: Epoch,
        action: HealReplicaAction,
    },
    /// Error response from SM for `HealReplica`.
    HealReplicaRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// Delete a stream and its metadata from StreamManager (`0x3E`), or evict
    /// in-memory extents & delete flushed S3 objects on ExtentNode.
    DeleteStream {
        request_id: u32,
        stream_id: StreamId,
        s3_keys: Vec<String>,
    },
    /// Successful response from SM for `DeleteStream`.
    DeleteStreamResp {
        request_id: u32,
        stream_id: StreamId,
    },
    /// Error response from SM for `DeleteStream`.
    DeleteStreamRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// Managed WAL compare-and-advance writer fence request (`0x44`).
    FenceWalWriterRequest {
        request_id: u32,
        stream_id: StreamId,
        writer_token: u64,
        expected_min_committed_end: u64,
    },
    /// Managed WAL writer fence response carrying durable sealed boundary & successor primary.
    FenceWalWriterResp {
        request_id: u32,
        stream_id: StreamId,
        previous_epoch: Epoch,
        sealed_epoch: Epoch,
        committed_end: u64,
        writer_token: u64,
        primary_addr: String,
    },
    /// Managed WAL writer fence error response.
    FenceWalWriterRespError {
        request_id: u32,
        stream_id: StreamId,
        error_code: ErrorCode,
    },
    /// Close a broker topic provisioning create token (`0x45`).
    CloseTopicCreatesRequest {
        request_id: u32,
        namespace_id: [u8; 16],
        provision_seq: u64,
    },
    CloseTopicCreatesResp {
        request_id: u32,
    },
    CloseTopicCreatesRespError {
        request_id: u32,
        error_code: ErrorCode,
    },
}

impl VariableHeader {
    /// Return the opcode that corresponds to this variant.
    ///
    /// All variants in a request/response/error family return the same base opcode.
    /// The direction (request vs response vs error) is indicated by flags, not opcode.
    pub fn opcode(&self) -> Opcode {
        match self {
            VariableHeader::Append { .. }
            | VariableHeader::AppendAck { .. }
            | VariableHeader::AppendAckError { .. }
            | VariableHeader::AppendBatch { .. }
            | VariableHeader::AppendBatchAck { .. } => Opcode::Append,
            VariableHeader::Read { .. }
            | VariableHeader::ReadResp { .. }
            | VariableHeader::ReadRespError { .. } => Opcode::Read,
            VariableHeader::SealStreamManagerRequest { .. }
            | VariableHeader::SealStreamManagerResp { .. }
            | VariableHeader::SealStreamManagerRespError { .. } => Opcode::SealStreamManager,
            VariableHeader::SealExtentNodePrepare { .. }
            | VariableHeader::SealExtentNodeResp { .. }
            | VariableHeader::SealExtentNodeRespError { .. }
            | VariableHeader::SealExtentNodeCommit { .. }
            | VariableHeader::SealExtentNodeCommitResp { .. } => Opcode::SealExtentNode,
            VariableHeader::CreateStream { .. }
            | VariableHeader::CreateStreamResp { .. }
            | VariableHeader::CreateStreamRespError { .. } => Opcode::CreateStream,
            VariableHeader::QueryOffset { .. }
            | VariableHeader::QueryOffsetResp { .. }
            | VariableHeader::QueryOffsetRespError { .. } => Opcode::QueryOffset,
            VariableHeader::LookupTimestamp { .. }
            | VariableHeader::LookupTimestampResp { .. }
            | VariableHeader::LookupTimestampRespError { .. } => Opcode::LookupTimestamp,
            VariableHeader::Connect { .. }
            | VariableHeader::ConnectAck { .. }
            | VariableHeader::ConnectAckError { .. } => Opcode::Connect,
            VariableHeader::Disconnect { .. }
            | VariableHeader::DisconnectAck { .. }
            | VariableHeader::DisconnectAckError { .. } => Opcode::Disconnect,
            VariableHeader::Heartbeat { .. }
            | VariableHeader::HeartbeatAck { .. }
            | VariableHeader::HeartbeatError { .. } => Opcode::Heartbeat,
            VariableHeader::RegisterExtent { .. }
            | VariableHeader::RegisterExtentAck { .. }
            | VariableHeader::RegisterExtentAckError { .. } => Opcode::RegisterExtent,
            VariableHeader::Watermark { .. } => Opcode::Watermark,
            VariableHeader::UpdateExtentImmutable { .. }
            | VariableHeader::UpdateExtentProgress { .. }
            | VariableHeader::UpdateExtentProgressBatch { .. }
            | VariableHeader::UpdateExtentFlushed { .. }
            | VariableHeader::UpdateExtentAck { .. }
            | VariableHeader::UpdateExtentError { .. } => Opcode::UpdateExtent,
            VariableHeader::ReportExtents { .. }
            | VariableHeader::ReportExtentsResp { .. }
            | VariableHeader::ReportExtentsRespError { .. } => Opcode::ReportExtents,
            VariableHeader::Forward { .. }
            | VariableHeader::ForwardBatch { .. }
            | VariableHeader::ForwardInitExtent { .. }
            | VariableHeader::ForwardChecksum { .. }
            | VariableHeader::ForwardFlushed { .. }
            | VariableHeader::ForwardFlushedAck { .. } => Opcode::Forward,
            VariableHeader::FlushExtent { .. }
            | VariableHeader::FlushExtentResp { .. }
            | VariableHeader::FlushExtentRespError { .. } => Opcode::FlushExtent,
            VariableHeader::DescribeStream { .. }
            | VariableHeader::DescribeStreamResp { .. }
            | VariableHeader::DescribeStreamRespError { .. } => Opcode::DescribeStream,
            VariableHeader::DescribeExtent { .. }
            | VariableHeader::DescribeExtentResp { .. }
            | VariableHeader::DescribeExtentRespError { .. } => Opcode::DescribeExtent,
            VariableHeader::Seek { .. }
            | VariableHeader::SeekResp { .. }
            | VariableHeader::SeekRespError { .. } => Opcode::Seek,
            VariableHeader::SeekTimestamp { .. }
            | VariableHeader::SeekTimestampResp { .. }
            | VariableHeader::SeekTimestampRespError { .. } => Opcode::SeekTimestamp,
            VariableHeader::DescribeNode { .. }
            | VariableHeader::DescribeNodeResp { .. }
            | VariableHeader::DescribeNodeRespError { .. } => Opcode::DescribeNode,
            VariableHeader::IsolateNode { .. }
            | VariableHeader::IsolateNodeResp { .. }
            | VariableHeader::IsolateNodeRespError { .. } => Opcode::IsolateNode,
            VariableHeader::UnisolateNode { .. }
            | VariableHeader::UnisolateNodeResp { .. }
            | VariableHeader::UnisolateNodeRespError { .. } => Opcode::UnisolateNode,
            VariableHeader::HealReplica { .. }
            | VariableHeader::HealReplicaResp { .. }
            | VariableHeader::HealReplicaRespError { .. } => Opcode::HealReplica,
            VariableHeader::DeleteStream { .. }
            | VariableHeader::DeleteStreamResp { .. }
            | VariableHeader::DeleteStreamRespError { .. } => Opcode::DeleteStream,
            VariableHeader::DescribeTransitions { .. }
            | VariableHeader::DescribeTransitionsResp { .. }
            | VariableHeader::DescribeTransitionsRespError { .. } => Opcode::DescribeTransitions,
            VariableHeader::RepairStream { .. }
            | VariableHeader::RepairStreamResp { .. }
            | VariableHeader::RepairStreamRespError { .. } => Opcode::RepairStream,
            VariableHeader::FenceWalWriterRequest { .. }
            | VariableHeader::FenceWalWriterResp { .. }
            | VariableHeader::FenceWalWriterRespError { .. } => Opcode::FenceWalWriter,
            VariableHeader::CloseTopicCreatesRequest { .. }
            | VariableHeader::CloseTopicCreatesResp { .. }
            | VariableHeader::CloseTopicCreatesRespError { .. } => Opcode::CloseTopicCreates,
        }
    }
}
