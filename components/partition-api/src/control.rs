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
    Ready {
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

/// A control snapshot for explicitly configured static owners. No PM retry journal.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Directory {
    pub term: u64,
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
}
#[derive(Serialize, Deserialize)]
pub enum Lookup {
    Directory { cluster: String },
    Publish { cluster: String, command: Command },
}
#[derive(Serialize, Deserialize)]
pub enum ControlReply {
    Directory(Directory),
    Outcome(Outcome),
    Unavailable,
}
