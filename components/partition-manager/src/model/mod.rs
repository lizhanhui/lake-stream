//! Deterministic metadata transitions. No clocks, network calls or generated IDs here.
mod enrollment;

use std::collections::{BTreeMap, BTreeSet};

use aws_lc_rs::digest;
use common::config::MAX_REPLICATION_FACTOR;
use partition_api::Assignment;
pub use partition_api::control::*;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Catalog {
    pub map: PartitionMap,
    pub pending: BTreeMap<u64, Pending>,
    pub sessions: BTreeMap<u64, Uuid>,
    pub transfers: BTreeMap<u64, Transfer>,
    /// Monotonically increasing, single-use writer token per partition generation.
    #[serde(default)]
    pub writer_tokens: BTreeMap<u64, u64>,
    /// Highest committed WAL offset proven for each partition across recoveries.
    #[serde(default)]
    pub recovery_floors: BTreeMap<u64, u64>,
    // Highest enrollment revision removed from an endpoint that became vacant.
    pruned_through: u64,
    receipts: BTreeMap<Uuid, Receipt>,
}

impl From<Catalog> for CatalogSnapshot {
    fn from(c: Catalog) -> Self {
        Self {
            map: c.map,
            pending: c.pending,
            sessions: c.sessions,
            transfers: c.transfers,
            writer_tokens: c.writer_tokens,
            recovery_floors: c.recovery_floors,
            receipts: c.receipts,
            pruned_through: c.pruned_through,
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
            writer_tokens: c.writer_tokens,
            recovery_floors: c.recovery_floors,
            receipts: c.receipts,
            pruned_through: c.pruned_through,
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
        let digest: [u8; 32] = digest::digest(&digest::SHA256, &input)
            .as_ref()
            .try_into()
            .expect("SHA-256 digest is 32 bytes");
        if let Some(prior) = self.receipts.get(&cmd.request) {
            return if prior.digest == digest {
                Ok(prior.revision)
            } else {
                Err(RequestMismatch)
            };
        }
        if cmd.expected_revision != self.map.revision {
            return Err(StaleRevision);
        }
        let mut next = self.clone();
        // Only a successful operation rotation invalidates old retry receipts.
        // Old commands still fail revision CAS; writer proofs live in the catalog.
        let partition_id = match &cmd.change {
            Change::Assign { partition, .. }
            | Change::BeginMove { partition, .. }
            | Change::BeginFailover { partition, .. }
            | Change::RetargetPending { partition, .. } => {
                next.receipts
                    .retain(|_, r| r.partition_id != Some(partition.0));
                Some(partition.0)
            }
            Change::Claim { partition, .. }
            | Change::GrantFencing { partition, .. }
            | Change::RecordWalFence { partition, .. }
            | Change::Release { partition, .. }
            | Change::ConfirmIsolation { partition, .. }
            | Change::Ready { partition, .. } => Some(partition.0),
            _ => None,
        };
        next.transition(cmd.request, cmd.change)?;
        let revision = self.map.revision.checked_add(1).ok_or(Capacity)?;
        next.map.revision = revision;
        let receipt = Receipt {
            digest,
            revision,
            partition_id,
        };
        next.receipts.insert(cmd.request, receipt);
        // Static M2.1 maps are deliberately bounded. Never commit an untransferable snapshot.
        if serde_json::to_vec(&next).map_err(|_| Capacity)?.len() > 2 * 1024 * 1024 {
            return Err(Capacity);
        }
        *self = next;
        Ok(revision)
    }

    pub(crate) fn find_spec(
        &self,
        partition: partition_api::PartitionId,
    ) -> Option<&PartitionSpec> {
        self.map
            .tables
            .values()
            .flatten()
            .find(|p| p.range.id == partition)
    }

    fn find_spec_mut(
        &mut self,
        partition: partition_api::PartitionId,
    ) -> Option<&mut PartitionSpec> {
        self.map
            .tables
            .values_mut()
            .flatten()
            .find(|p| p.range.id == partition)
    }

    fn next_writer_token(&mut self, id: u64) -> Result<u64, Rejection> {
        let current = self.writer_tokens.get(&id).copied().unwrap_or(0);
        let next = current.checked_add(1).ok_or(Rejection::Capacity)?;
        self.writer_tokens.insert(id, next);
        Ok(next)
    }

    fn exclude(
        &mut self,
        id: u64,
        operation: Uuid,
        evidence: Exclusion,
        fencing: bool,
    ) -> Result<(), Rejection> {
        let movement = self
            .transfers
            .get_mut(&id)
            .ok_or(Rejection::StaleAssignment)?;
        if movement.operation != operation || movement.exclusion.is_some() {
            return Err(Rejection::StaleAssignment);
        }
        let writer_token = movement.target_writer_token;
        let assignment = movement.target.clone();
        movement.exclusion = Some(evidence);
        self.pending.insert(
            id,
            Pending {
                operation,
                assignment,
                session: None,
                writer_token,
                fencing,
            },
        );
        Ok(())
    }

    fn transition(&mut self, request: Uuid, change: Change) -> Result<(), Rejection> {
        use Rejection::*;
        match change {
            Change::BootstrapManaged {
                table,
                partitions,
                profile,
            } => {
                if table.0 == 0
                    || !matches!(profile.storage_class, 1 | 2)
                    || !(1..=MAX_REPLICATION_FACTOR)
                        .contains(&usize::from(profile.replication_factor))
                    || partitions
                        .iter()
                        .any(|p| !p.managed_failover || p.range.id.0 == 0)
                {
                    return Err(InvalidLayout);
                }
                self.transition(request, Change::Bootstrap { table, partitions })?;
                self.map.profiles.insert(table.0, profile);
            }
            Change::Bootstrap { table, partitions } => {
                if self.map.tables.contains_key(&table.0) {
                    return Err(AlreadyExists);
                }
                if partitions.is_empty() {
                    return Err(InvalidLayout);
                }
                let mut ids = BTreeSet::new();
                let mut generations = BTreeSet::new();
                let mut prefixes = BTreeSet::new();
                for p in self.map.tables.values().flatten().chain(&partitions) {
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
                self.map.tables.insert(table.0, partitions);
            }
            Change::SetManagedFailover { partition, enabled } => {
                let id = partition.0;
                if self.pending.contains_key(&id)
                    || self
                        .transfers
                        .get(&id)
                        .is_some_and(|t| t.recovery.is_none())
                {
                    return Err(Busy);
                }
                let table = self
                    .find_spec(partition)
                    .ok_or(UnknownPartition)?
                    .range
                    .table;
                if !enabled && self.map.profiles.contains_key(&table.0) {
                    return Err(InvalidLayout);
                }
                let spec = self.find_spec_mut(partition).ok_or(UnknownPartition)?;
                spec.managed_failover = enabled;
            }
            Change::Enroll { boot, prune } => self.enroll(request, boot, prune)?,
            Change::Register(server) => {
                if server.id == 0
                    || server.incarnation.is_nil()
                    || server.endpoint.trim().is_empty()
                {
                    return Err(InvalidServer);
                }
                if self
                    .map
                    .enrolled
                    .keys()
                    .next_back()
                    .is_some_and(|&last| server.id <= last)
                {
                    return Err(InvalidServer);
                }
                if self.map.servers.contains_key(&server.id) {
                    return Err(AlreadyExists);
                }
                if self
                    .map
                    .servers
                    .values()
                    .any(|s| s.endpoint == server.endpoint || s.incarnation == server.incarnation)
                {
                    return Err(InvalidServer);
                }
                self.map.servers.insert(server.id, server);
            }
            Change::Assign {
                partition,
                expected_epoch,
                server_id,
                incarnation,
            } => {
                let id = partition.0;
                let p = self
                    .map
                    .tables
                    .values()
                    .flatten()
                    .find(|p| p.range.id == partition)
                    .ok_or(UnknownPartition)?
                    .clone();
                if self
                    .map
                    .servers
                    .get(&server_id)
                    .is_none_or(|s| s.incarnation != incarnation)
                {
                    return Err(InvalidServer);
                }

                if self.map.routes.contains_key(&id)
                    || self.pending.contains_key(&id)
                    || self.transfers.contains_key(&id)
                {
                    return Err(Busy);
                }
                if expected_epoch != 0 {
                    return Err(StaleAssignment);
                }
                let assignment = Assignment {
                    range: p.range,
                    generation: p.generation,
                    server_id,
                    incarnation,
                    epoch: 1,
                };
                let writer_token = self.next_writer_token(id)?;
                self.pending.insert(
                    id,
                    Pending {
                        operation: request,
                        session: None,
                        assignment,
                        writer_token,
                        fencing: false,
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
                let owner = pending.assignment.server_id;
                if !self.map.servers.contains_key(&owner)
                    || self.map.enrolled.get(&owner).is_some_and(|s| *s != session)
                    || session.is_nil()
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
                if self
                    .map
                    .servers
                    .get(&target)
                    .is_none_or(|s| s.incarnation != incarnation)
                {
                    return Err(InvalidServer);
                }
                // A failed provisional loader also owns a writer claim. It cannot
                // be replaced without running the same isolation protocol.
                let (source, source_session) = if let Some(a) = self.map.routes.remove(&id) {
                    (a, self.sessions.remove(&id).ok_or(StaleAssignment)?)
                } else {
                    let p = self.pending.remove(&id).ok_or(Busy)?;
                    (p.assignment, p.session.ok_or(Busy)?)
                };
                if expected_epoch != source.epoch || source.server_id == target {
                    return Err(StaleAssignment);
                }
                let target_assignment = Assignment {
                    epoch: source.epoch.checked_add(1).ok_or(Capacity)?,
                    server_id: target,
                    incarnation,
                    ..source.clone()
                };
                let target_writer_token = self.next_writer_token(id)?;
                self.transfers.insert(
                    id,
                    Transfer {
                        operation: request,
                        kind: TransferKind::Planned,
                        source,
                        source_session,
                        target: target_assignment,
                        target_writer_token,
                        exclusion: None,
                        wal_fence: None,
                        recovery: None,
                    },
                );
            }
            Change::BeginFailover {
                partition,
                expected_epoch,
                target,
                incarnation,
            } => {
                let id = partition.0;
                let managed = self
                    .find_spec(partition)
                    .ok_or(UnknownPartition)?
                    .managed_failover;
                if !managed {
                    return Err(InvalidRequest);
                }
                if self
                    .map
                    .servers
                    .get(&target)
                    .is_none_or(|s| s.incarnation != incarnation)
                {
                    return Err(InvalidServer);
                }
                // If an active transfer already withdrew the route without an exclusion
                // or pending assignment, refuse a duplicate failover.
                if self.transfers.get(&id).is_some_and(|t| {
                    t.exclusion.is_none()
                        || (t.recovery.is_none() && !self.pending.contains_key(&id))
                }) {
                    return Err(Busy);
                }
                // Either a live serving route or a claimed provisional loader may have
                // mutated storage and must be fenced with a strictly higher writer token.
                let (source, source_session) = if let Some(a) = self.map.routes.remove(&id) {
                    (a, self.sessions.remove(&id).ok_or(StaleAssignment)?)
                } else {
                    let p = self.pending.remove(&id).ok_or(Busy)?;
                    (p.assignment, p.session.ok_or(Busy)?)
                };
                if expected_epoch != source.epoch || source.server_id == target {
                    return Err(StaleAssignment);
                }
                let target_assignment = Assignment {
                    epoch: source.epoch.checked_add(1).ok_or(Capacity)?,
                    server_id: target,
                    incarnation,
                    ..source.clone()
                };
                let target_writer_token = self.next_writer_token(id)?;
                self.transfers.insert(
                    id,
                    Transfer {
                        operation: request,
                        kind: TransferKind::Failover,
                        source,
                        source_session,
                        target: target_assignment,
                        target_writer_token,
                        exclusion: None,
                        wal_fence: None,
                        recovery: None,
                    },
                );
            }
            Change::GrantFencing {
                partition,
                operation,
                source_epoch,
            } => {
                let id = partition.0;
                let managed = self
                    .find_spec(partition)
                    .ok_or(UnknownPartition)?
                    .managed_failover;
                if !managed {
                    return Err(InvalidRequest);
                }
                let movement = self.transfers.get(&id).ok_or(StaleAssignment)?;
                if movement.operation != operation
                    || movement.source.epoch != source_epoch
                    || movement.exclusion.is_some()
                {
                    return Err(StaleAssignment);
                }
                let writer_token = movement.target_writer_token;
                if writer_token == 0 {
                    return Err(InvalidRequest);
                }
                return self.exclude(id, operation, Exclusion::AutoFencing { writer_token }, true);
            }
            Change::RetargetPending {
                partition,
                operation,
                expected_target,
                new_target,
                new_incarnation,
            } => {
                let id = partition.0;
                if new_target == expected_target {
                    return Err(InvalidRequest);
                }
                if self
                    .map
                    .servers
                    .get(&new_target)
                    .is_none_or(|s| s.incarnation != new_incarnation)
                {
                    return Err(InvalidServer);
                }
                let current = self.pending.get(&id).ok_or(StaleAssignment)?;
                if current.operation != operation || current.assignment.server_id != expected_target
                {
                    return Err(StaleAssignment);
                }
                if current.session.is_some() {
                    return Err(Busy);
                }
                if current.assignment.epoch > 1 {
                    let movement = self.transfers.get(&id).ok_or(StaleAssignment)?;
                    if movement.operation != operation
                        || movement.source.incarnation == new_incarnation
                    {
                        return Err(StaleAssignment);
                    }
                }
                let new_token = self.next_writer_token(id)?;
                let pending = self.pending.get_mut(&id).ok_or(StaleAssignment)?;
                pending.operation = request;
                pending.assignment.server_id = new_target;
                pending.assignment.incarnation = new_incarnation;
                pending.writer_token = new_token;
                let updated_assignment = pending.assignment.clone();
                if updated_assignment.epoch > 1 {
                    let movement = self.transfers.get_mut(&id).ok_or(StaleAssignment)?;
                    movement.operation = request;
                    movement.target = updated_assignment;
                    movement.target_writer_token = new_token;
                    movement.wal_fence = None;
                    if matches!(movement.exclusion, Some(Exclusion::AutoFencing { .. })) {
                        movement.exclusion = Some(Exclusion::AutoFencing {
                            writer_token: new_token,
                        });
                    }
                }
            }
            Change::RecordWalFence {
                partition,
                operation,
                session,
                fence,
            } => {
                let id = partition.0;
                let pending = self.pending.get(&id).ok_or(StaleAssignment)?;
                if !self.map.servers.contains_key(&pending.assignment.server_id)
                    || pending.operation != operation
                    || pending.session != Some(session)
                    || pending.writer_token == 0
                    || fence.writer_token != pending.writer_token
                {
                    return Err(StaleAssignment);
                }
                let floor = self.recovery_floors.get(&id).copied().unwrap_or(0);
                if fence.sealed_epoch <= fence.previous_epoch
                    || fence.committed_end == 0
                    || fence.committed_end < floor
                {
                    return Err(InvalidRequest);
                }
                let movement = self.transfers.get_mut(&id).ok_or(StaleAssignment)?;
                if movement.operation != operation || movement.target != pending.assignment {
                    return Err(StaleAssignment);
                }
                if let Some(existing) = &movement.wal_fence {
                    if existing != &fence {
                        return Err(StaleAssignment);
                    }
                    return Ok(());
                }
                self.recovery_floors
                    .insert(id, floor.max(fence.committed_end));
                movement.wal_fence = Some(fence);
            }
            Change::Release {
                partition,
                operation,
                session,
                revision,
            } => {
                let movement = self.transfers.get(&partition.0).ok_or(StaleAssignment)?;
                if movement.source_session != session
                    || !self.map.servers.contains_key(&movement.source.server_id)
                {
                    return Err(StaleAssignment);
                }
                return self.exclude(
                    partition.0,
                    operation,
                    Exclusion::Drained { revision },
                    false,
                );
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
                    false,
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
                let id = partition.0;
                let pending = self.pending.get(&id).ok_or(StaleAssignment)?;
                let a = &pending.assignment;
                if !self.map.servers.contains_key(&server_id)
                    || pending.session != Some(session)
                    || pending.operation != operation
                    || a.epoch != epoch
                    || a.server_id != server_id
                    || a.incarnation != incarnation
                {
                    return Err(StaleAssignment);
                }
                let expected_token = pending.writer_token;
                let floor = self.recovery_floors.get(&id).copied().unwrap_or(0);
                if a.epoch > 1 {
                    let movement = self.transfers.get_mut(&id).ok_or(StaleAssignment)?;
                    let report = recovery.ok_or(InvalidRequest)?;
                    if self.map.profiles.contains_key(&a.range.table.0)
                        && movement.wal_fence.is_none()
                    {
                        return Err(InvalidRequest);
                    }
                    if movement.target != *a
                        || movement.operation != operation
                        || report.sealed_epoch <= report.previous_epoch
                        || report.committed_end == 0
                        || report.committed_end < floor
                    {
                        return Err(InvalidRequest);
                    }
                    if expected_token > 0
                        && report.writer_token > 0
                        && report.writer_token != expected_token
                    {
                        return Err(StaleAssignment);
                    }
                    if let Some(fence) = &movement.wal_fence
                        && (report.stream_id != fence.stream_id
                            || report.previous_epoch != fence.previous_epoch
                            || report.sealed_epoch != fence.sealed_epoch
                            || report.committed_end != fence.committed_end
                            || report.writer_token != fence.writer_token)
                    {
                        return Err(InvalidRequest);
                    }
                    match movement.exclusion.as_ref().ok_or(Busy)? {
                        Exclusion::Drained { revision } if report.revision < *revision => {
                            return Err(InvalidRequest);
                        }
                        Exclusion::AutoFencing { writer_token }
                            if report.writer_token != *writer_token
                                || report.manifest_writer_epoch != *writer_token
                                || report.manifest_compactor_epoch == 0 =>
                        {
                            return Err(InvalidRequest);
                        }
                        _ => {}
                    }
                    self.recovery_floors
                        .insert(id, floor.max(report.committed_end));
                    movement.recovery = Some(report);
                } else if recovery.is_some() {
                    return Err(InvalidRequest);
                }
                self.sessions.insert(id, session);
                self.map.routes.insert(id, a.clone());
                self.pending.remove(&id);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod enrollment_tests;
#[cfg(test)]
mod tests;
