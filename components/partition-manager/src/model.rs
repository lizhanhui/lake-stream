//! Deterministic metadata transitions. No clocks, network calls or generated IDs here.
use partition_api::Assignment;
pub use partition_api::control::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
    receipts: BTreeMap<Uuid, ([u8; 32], u64)>,
}

impl From<Catalog> for CatalogSnapshot {
    fn from(c: Catalog) -> Self {
        Self {
            map: c.map,
            pending: c.pending,
            sessions: c.sessions,
            transfers: c.transfers,
            receipts: c.receipts,
        }
    }
}

impl From<CatalogSnapshot> for Catalog {
    fn from(c: CatalogSnapshot) -> Self {
        Self {
            map: c.map,
            pending: c.pending,
            sessions: c.sessions,
            transfers: c.transfers,
            receipts: c.receipts,
        }
    }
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

    fn exclude(&mut self, id: u64, operation: Uuid, evidence: Exclusion) -> Result<(), Rejection> {
        let movement = self
            .transfers
            .get_mut(&id)
            .ok_or(Rejection::StaleAssignment)?;
        if movement.operation != operation || movement.exclusion.is_some() {
            return Err(Rejection::StaleAssignment);
        }
        movement.exclusion = Some(evidence);
        self.pending.insert(
            id,
            Pending {
                operation,
                assignment: movement.target.clone(),
                session: None,
            },
        );
        Ok(())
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

                if map.routes.contains_key(&id)
                    || self.pending.contains_key(&id)
                    || self.transfers.contains_key(&id)
                {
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
                        session: None,
                        assignment,
                    },
                );
            }
            Change::Claim {
                partition,
                operation,
                session,
                incarnation,
            } => {
                let pending = self.pending.get_mut(&partition.0).ok_or(StaleAssignment)?;
                if session.is_nil()
                    || pending.operation != operation
                    || pending.assignment.incarnation != incarnation
                {
                    return Err(StaleAssignment);
                }
                if pending.session.is_some() {
                    return Err(Busy);
                }
                pending.session = Some(session);
            }
            Change::BeginMove {
                partition,
                expected_epoch,
                target,
                incarnation,
            } => {
                let id = partition.0;
                if map
                    .servers
                    .get(&target)
                    .is_none_or(|s| s.incarnation != incarnation)
                {
                    return Err(InvalidServer);
                }
                // A failed provisional loader also owns a writer claim. It cannot
                // be replaced without running the same isolation protocol.
                let (source, source_session) = if let Some(a) = map.routes.remove(&id) {
                    (a, self.sessions.remove(&id).ok_or(StaleAssignment)?)
                } else {
                    let p = self.pending.remove(&id).ok_or(Busy)?;
                    (p.assignment, p.session.ok_or(Busy)?)
                };
                if expected_epoch != source.epoch || source.server_id == target {
                    return Err(StaleAssignment);
                }
                let target = Assignment {
                    epoch: source.epoch.checked_add(1).ok_or(Capacity)?,
                    server_id: target,
                    incarnation,
                    ..source.clone()
                };
                self.transfers.insert(
                    id,
                    Transfer {
                        operation: request,
                        source,
                        source_session,
                        target,
                        exclusion: None,
                        recovery: None,
                    },
                );
            }
            Change::Release {
                partition,
                operation,
                session,
                revision,
            } => {
                let movement = self.transfers.get(&partition.0).ok_or(StaleAssignment)?;
                if movement.source_session != session {
                    return Err(StaleAssignment);
                }
                return self.exclude(partition.0, operation, Exclusion::Drained { revision });
            }
            Change::ConfirmIsolation {
                partition,
                operation,
                source_epoch,
                wal_evidence,
                manifest_evidence,
            } => {
                let movement = self.transfers.get(&partition.0).ok_or(StaleAssignment)?;
                if movement.source.epoch != source_epoch
                    || wal_evidence.trim().is_empty()
                    || manifest_evidence.trim().is_empty()
                {
                    return Err(InvalidRequest);
                }
                return self.exclude(
                    partition.0,
                    operation,
                    Exclusion::External {
                        wal_evidence,
                        manifest_evidence,
                    },
                );
            }
            Change::Ready {
                session,
                recovery,
                partition,
                operation,
                epoch,
                server_id,
                incarnation,
            } => {
                let pending = self.pending.get(&partition.0).ok_or(StaleAssignment)?;
                let a = &pending.assignment;
                if pending.session != Some(session)
                    || pending.operation != operation
                    || a.epoch != epoch
                    || a.server_id != server_id
                    || a.incarnation != incarnation
                {
                    return Err(StaleAssignment);
                }
                if a.epoch > 1 {
                    let movement = self
                        .transfers
                        .get_mut(&partition.0)
                        .ok_or(StaleAssignment)?;
                    let report = recovery.ok_or(InvalidRequest)?;
                    if movement.target != *a
                        || movement.operation != operation
                        || report.sealed_epoch <= report.previous_epoch
                        || report.committed_end == 0
                    {
                        return Err(InvalidRequest);
                    }
                    if let Exclusion::Drained { revision } =
                        movement.exclusion.as_ref().ok_or(Busy)?
                        && report.revision < *revision
                    {
                        return Err(InvalidRequest);
                    }
                    movement.recovery = Some(report);
                } else if recovery.is_some() {
                    return Err(InvalidRequest);
                }
                self.sessions.insert(partition.0, session);
                map.routes.insert(partition.0, a.clone());
                self.pending.remove(&partition.0);
            }
        }
        Ok(())
    }
}
