//! PM control types shared by the manager, embedded servers and clients.
use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{Assignment, PartitionId, PartitionKey, RangePartition, TableId};

/// Serving lifetime measured from the start of an authoritative PM read.
pub const GRANT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Enrollment {
    pub endpoint: String,
    pub incarnation: Uuid,
    pub session: Uuid,
    /// Observed owner of the endpoint, or zero for a new endpoint.
    pub previous_id: u64,
    /// Frozen first observation, not the revision refreshed on each retry.
    pub observed_revision: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Server {
    pub id: u64,
    pub incarnation: Uuid,
    pub endpoint: String,
}

fn default_managed_failover() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub range: RangePartition,
    pub generation: Uuid,
    /// Immutable object prefix containing the partition binding.
    pub binding: String,
    /// Enables automatic PS failover with pre-open two-store fencing for this generation (default `true`).
    #[serde(default = "default_managed_failover")]
    pub managed_failover: bool,
}

/// Durable WAL requirements for a PM-configured table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableProfile {
    pub storage_class: u8,
    pub replication_factor: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    Bootstrap {
        table: TableId,
        partitions: Vec<PartitionSpec>,
    },
    /// Install the configured ranges and their WAL requirements atomically.
    BootstrapManaged {
        table: TableId,
        partitions: Vec<PartitionSpec>,
        profile: TableProfile,
    },
    /// Offline enrollment or unenrollment of a range generation for automatic failover.
    /// Rejected while any pending assignment or transfer is active for that range.
    SetManagedFailover {
        partition: PartitionId,
        enabled: bool,
    },
    Register(Server),
    Enroll {
        boot: Enrollment,
        /// Expired, unused registrations selected by the leader, never the broker.
        prune: Vec<u64>,
    },
    Assign {
        partition: PartitionId,
        expected_epoch: u64,
        server_id: u64,
        incarnation: Uuid,
    },
    /// A fresh process nonce must be committed before opening either storage layer.
    Claim {
        partition: PartitionId,
        operation: Uuid,
        session: Uuid,
        incarnation: Uuid,
    },
    BeginMove {
        partition: PartitionId,
        expected_epoch: u64,
        target: u64,
        incarnation: Uuid,
    },
    /// Automatic failover initiated after source PS liveness loss on a managed generation.
    /// Withdraws the route immediately without authorizing the target to open storage until
    /// `GrantFencing` (after serving-grant expiry) or `Release` completes.
    BeginFailover {
        partition: PartitionId,
        expected_epoch: u64,
        target: u64,
        incarnation: Uuid,
    },
    /// Authorizes the target of a withdrawn managed transfer to execute pre-open two-store
    /// fencing after the source PS serving grant plus clock margin has elapsed.
    GrantFencing {
        partition: PartitionId,
        operation: Uuid,
        source_epoch: u64,
    },
    /// Conditionally retargets an unclaimed provisional assignment (`session == None`) when
    /// the destination PS died before claiming, invalidating the old operation ID and
    /// allocating a fresh monotonic writer token while preserving exclusion and recovery floors.
    RetargetPending {
        partition: PartitionId,
        operation: Uuid,
        expected_target: u64,
        new_target: u64,
        new_incarnation: Uuid,
    },
    /// Persists durable SM WAL fence proof for a claimed provisional loader before `Db::build`,
    /// advancing the partition's monotonic recovery floor.
    RecordWalFence {
        partition: PartitionId,
        operation: Uuid,
        session: Uuid,
        fence: WalFenceEvidence,
    },
    /// Voluntary release is valid only from the recorded boot, after close.
    Release {
        partition: PartitionId,
        operation: Uuid,
        session: Uuid,
        revision: u64,
    },
    /// Operator-only acknowledgement; never inferred from heartbeat loss.
    ConfirmIsolation {
        partition: PartitionId,
        operation: Uuid,
        source_epoch: u64,
        wal_evidence: String,
        manifest_evidence: String,
    },
    Ready {
        session: Uuid,
        recovery: Option<Recovery>,
        partition: PartitionId,
        operation: Uuid,
        epoch: u64,
        server_id: u64,
        incarnation: Uuid,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Command {
    pub term: u64,
    pub request: Uuid,
    pub expected_revision: u64,
    pub change: Change,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Rejection {
    StaleTerm,
    StaleRevision,
    InvalidLayout,
    InvalidServer,
    UnknownPartition,
    AlreadyExists,
    Busy,
    StaleAssignment,
    InvalidRequest,
    RequestMismatch,
    Capacity,
}
pub type Outcome = Result<u64, Rejection>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pending {
    pub operation: Uuid,
    pub assignment: Assignment,
    pub session: Option<Uuid>,
    /// Monotonically increasing, single-use writer token persisted per generation.
    #[serde(default)]
    pub writer_token: u64,
    /// True when this provisional assignment is in fencing recovery mode (pre-open
    /// two-store fence required before serving).
    #[serde(default)]
    pub fencing: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WalFenceEvidence {
    pub stream_id: u32,
    pub previous_epoch: u32,
    pub sealed_epoch: u32,
    pub committed_end: u64,
    pub writer_token: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    pub stream_id: u32,
    pub previous_epoch: u32,
    pub sealed_epoch: u32,
    pub committed_end: u64,
    pub revision: u64,
    #[serde(default)]
    pub writer_token: u64,
    #[serde(default)]
    pub manifest_writer_epoch: u64,
    #[serde(default)]
    pub manifest_compactor_epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Exclusion {
    Drained {
        revision: u64,
    },
    External {
        wal_evidence: String,
        manifest_evidence: String,
    },
    /// Automatic failover authorization granted after route withdrawal + serving-grant expiry.
    /// Distinct from operator `External` evidence; never synthesized from missed heartbeats alone.
    AutoFencing {
        writer_token: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum TransferKind {
    #[default]
    Planned,
    Failover,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    pub operation: Uuid,
    #[serde(default)]
    pub kind: TransferKind,
    pub source: Assignment,
    pub source_session: Uuid,
    pub target: Assignment,
    #[serde(default)]
    pub target_writer_token: u64,
    pub exclusion: Option<Exclusion>,
    #[serde(default)]
    pub wal_fence: Option<WalFenceEvidence>,
    pub recovery: Option<Recovery>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMap {
    pub revision: u64,
    pub tables: BTreeMap<u32, Vec<PartitionSpec>>,
    /// Only PM-configured tables have profiles; admin bootstraps omit them.
    pub profiles: BTreeMap<u32, TableProfile>,
    pub servers: BTreeMap<u64, Server>,
    /// Active server IDs bound to boot sessions; manual registrations have no entry.
    pub enrolled: BTreeMap<u64, Uuid>,
    pub routes: BTreeMap<u64, Assignment>,
}
impl PartitionMap {
    /// Only published ranges resolve, never provisional assignments.
    pub fn lookup(&self, table: TableId, key: &PartitionKey) -> Option<&Assignment> {
        let ranges = self.tables.get(&table.0)?;
        let end = ranges.partition_point(|p| p.range.lower.as_ref().is_none_or(|lo| lo <= key));
        self.routes
            .get(&ranges.get(end.checked_sub(1)?)?.range.id.0)
    }
}

impl std::fmt::Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "PM request {} term {} at revision {}",
            self.request, self.term, self.expected_revision
        )
    }
}

/// A control snapshot for the serving and provisional owners. No PM retry journal.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Directory {
    pub heartbeat_timeout_ms: u64,
    pub term: u64,
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
    #[serde(default)]
    pub writer_tokens: BTreeMap<u64, u64>,
    #[serde(default)]
    pub recovery_floors: BTreeMap<u64, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub digest: [u8; 32],
    pub revision: u64,
    /// Range lifecycle receipts expire when the next operation supersedes this one.
    pub partition_id: Option<u64>,
}

/// Wire snapshot of the full PM catalog, including retry receipts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub pruned_through: u64,
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
    #[serde(default)]
    pub writer_tokens: BTreeMap<u64, u64>,
    #[serde(default)]
    pub recovery_floors: BTreeMap<u64, u64>,
    pub receipts: BTreeMap<Uuid, Receipt>,
}

/// Wire representation of a PM controller view (`term` + `CatalogSnapshot`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlView {
    pub term: u64,
    pub catalog: CatalogSnapshot,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PsRangeState {
    Serving,
    Loading,
    Failed,
    /// Inconsistent durable state; moving to another live PS cannot repair this generation.
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PsRangeStatus {
    pub partition_id: u64,
    pub epoch: u64,
    pub operation: Option<Uuid>,
    pub state: PsRangeState,
    pub error: String,
}

/// Ephemeral session-scoped PS liveness and capacity report forwarded to the PM leader.
/// Never persisted in the PM catalog receipt journal.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PsHeartbeat {
    pub server_id: u64,
    pub incarnation: Uuid,
    pub session: Uuid,
    pub endpoint: String,
    pub ready: bool,
    pub draining: bool,
    pub failure_domain: String,
    pub storage_class: u8,
    pub replication_factor: u8,
    pub capacity_ranges: u32,
    pub hosted_ranges: u32,
    pub supports_managed_failover: bool,
    pub ranges: Vec<PsRangeStatus>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum PmRequest {
    Directory {
        cluster: String,
    },
    Publish {
        cluster: String,
        command: Command,
    },
    Enroll {
        cluster: String,
        term: u64,
        expected_revision: u64,
        boot: Enrollment,
    },
    Heartbeat {
        cluster: String,
        report: PsHeartbeat,
    },
    Broker {
        cluster: String,
        call: crate::broker::BrokerCall,
    },
    View,
    Map,
    Execute(Command),
}

impl PmRequest {
    pub fn admission_class(&self) -> crate::broker::PmAdmissionClass {
        match self {
            Self::Broker { call, .. } => call.admission_class(),
            Self::Directory { .. }
            | Self::Publish { .. }
            | Self::Enroll { .. }
            | Self::Heartbeat { .. }
            | Self::View
            | Self::Map
            | Self::Execute(_) => crate::broker::PmAdmissionClass::Lifecycle,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PmControlRequest {
    pub deadline_ms: Option<u64>,
    pub request: PmRequest,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PmReply {
    Directory(Directory),
    View(ControlView),
    Map(PartitionMap),
    Outcome(Outcome),
    HeartbeatAck { term: u64 },
    Broker(crate::broker::BrokerReply),
    Unavailable,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PmPeer {
    pub id: u64,
    pub addr: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PmForward {
    pub cluster: String,
    pub target: u64,
    pub hop: u8,
    pub deadline_ms: u64,
    pub request: PmRequest,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum PmAnswer {
    Done(Box<PmReply>),
    Hint(PmPeer),
    Unavailable,
}
