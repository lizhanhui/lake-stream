//! Deterministic metadata transitions. No clocks, network calls or generated IDs here.
use partition_api::{Assignment, PartitionId, PartitionKey, RangePartition, TableId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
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

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    receipts: BTreeMap<Uuid, ([u8; 32], u64)>,
}

impl Catalog {
    pub(crate) fn apply(&mut self, cmd: Command, term: u64) -> Outcome {
        use Rejection::*;
        if cmd.term != term || term == 0 {
            return Err(StaleTerm);
        }
        if cmd.request.is_nil() {
            return Err(InvalidRequest);
        }
        // A new controller can retry the original intent without reusing the old term.
        let input = serde_json::to_vec(&(cmd.expected_revision, &cmd.change))
            .map_err(|_| InvalidRequest)?;
        let digest: [u8; 32] = Sha256::digest(input).into();
        if let Some((prior, rev)) = self.receipts.get(&cmd.request) {
            return if prior == &digest {
                Ok(*rev)
            } else {
                Err(RequestMismatch)
            };
        }
        if cmd.expected_revision != self.map.revision {
            return Err(StaleRevision);
        }
        let mut next = self.clone();
        next.transition(cmd.request, cmd.change)?;
        let revision = self.map.revision.checked_add(1).ok_or(Capacity)?;
        next.map.revision = revision;
        next.receipts.insert(cmd.request, (digest, revision));
        // Static M2.1 maps are deliberately bounded. Never commit an untransferable snapshot.
        if serde_json::to_vec(&next).map_err(|_| Capacity)?.len() > 2 * 1024 * 1024 {
            return Err(Capacity);
        }
        *self = next;
        Ok(revision)
    }

    fn transition(&mut self, request: Uuid, change: Change) -> Result<(), Rejection> {
        use Rejection::*;
        let map = &mut self.map;
        match change {
            Change::Bootstrap { table, partitions } => {
                if map.tables.contains_key(&table.0) {
                    return Err(AlreadyExists);
                }
                if partitions.is_empty() {
                    return Err(InvalidLayout);
                }
                let mut ids = BTreeSet::new();
                let mut generations = BTreeSet::new();
                let mut prefixes = BTreeSet::new();
                for p in map.tables.values().flatten().chain(&partitions) {
                    if !ids.insert(p.range.id.0)
                        || !generations.insert(p.generation)
                        || !prefixes.insert(&p.binding)
                    {
                        return Err(InvalidLayout);
                    }
                }
                for (i, p) in partitions.iter().enumerate() {
                    let range = &p.range;
                    if range.table != table
                        || range.validate().is_err()
                        || p.generation.is_nil()
                        || p.binding.trim().is_empty()
                        || (i == 0) != range.lower.is_none()
                        || (i + 1 == partitions.len()) != range.upper.is_none()
                        || (i > 0 && partitions[i - 1].range.upper != range.lower)
                    {
                        return Err(InvalidLayout);
                    }
                }
                map.tables.insert(table.0, partitions);
            }
            Change::Register(server) => {
                if server.id == 0
                    || server.incarnation.is_nil()
                    || server.endpoint.trim().is_empty()
                {
                    return Err(InvalidServer);
                }
                if map.servers.contains_key(&server.id) {
                    return Err(AlreadyExists);
                }
                if map
                    .servers
                    .values()
                    .any(|s| s.endpoint == server.endpoint || s.incarnation == server.incarnation)
                {
                    return Err(InvalidServer);
                }
                map.servers.insert(server.id, server);
            }
            Change::Assign {
                partition,
                expected_epoch,
                server_id,
                incarnation,
            } => {
                let id = partition.0;
                let p = map
                    .tables
                    .values()
                    .flatten()
                    .find(|p| p.range.id == partition)
                    .ok_or(UnknownPartition)?;
                if map
                    .servers
                    .get(&server_id)
                    .is_none_or(|s| s.incarnation != incarnation)
                {
                    return Err(InvalidServer);
                }
                // Static assignments only. No replacement until storage exclusion exists.
                if map.routes.contains_key(&id) || self.pending.contains_key(&id) {
                    return Err(Busy);
                }
                if expected_epoch != 0 {
                    return Err(StaleAssignment);
                }
                let assignment = Assignment {
                    range: p.range.clone(),
                    generation: p.generation,
                    server_id,
                    incarnation,
                    epoch: 1,
                };
                self.pending.insert(
                    id,
                    Pending {
                        operation: request,
                        assignment,
                    },
                );
            }
            Change::Ready {
                partition,
                operation,
                epoch,
                server_id,
                incarnation,
            } => {
                let pending = self.pending.get(&partition.0).ok_or(StaleAssignment)?;
                let a = &pending.assignment;
                if pending.operation != operation
                    || a.epoch != epoch
                    || a.server_id != server_id
                    || a.incarnation != incarnation
                {
                    return Err(StaleAssignment);
                }
                map.routes.insert(partition.0, a.clone());
                self.pending.remove(&partition.0);
            }
        }
        Ok(())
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
