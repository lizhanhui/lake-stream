//! PM control types shared by the manager, embedded servers and clients.
use crate::{Assignment, PartitionId, PartitionKey, RangePartition, TableId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Server {
    pub id: u64,
    pub incarnation: Uuid,
    pub endpoint: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSpec {
    pub range: RangePartition,
    pub generation: Uuid,
    /// Immutable object prefix containing the partition binding.
    pub binding: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Change {
    Bootstrap {
        table: TableId,
        partitions: Vec<PartitionSpec>,
    },
    Register(Server),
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recovery {
    pub stream_id: u32,
    pub previous_epoch: u32,
    pub sealed_epoch: u32,
    pub committed_end: u64,
    pub revision: u64,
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
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    pub operation: Uuid,
    pub source: Assignment,
    pub source_session: Uuid,
    pub target: Assignment,
    pub exclusion: Option<Exclusion>,
    pub recovery: Option<Recovery>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMap {
    pub revision: u64,
    pub tables: BTreeMap<u32, Vec<PartitionSpec>>,
    pub servers: BTreeMap<u64, Server>,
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
    pub term: u64,
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
}

/// Wire snapshot of the full PM catalog, including retry receipts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
    pub receipts: BTreeMap<Uuid, ([u8; 32], u64)>,
}

/// Wire representation of a PM controller view (`term` + `CatalogSnapshot`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlView {
    pub term: u64,
    pub catalog: CatalogSnapshot,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PmRequest {
    Directory { cluster: String },
    Publish { cluster: String, command: Command },
    View,
    Map,
    Execute(Command),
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
