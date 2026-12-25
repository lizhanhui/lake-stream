//! Deterministic metadata transitions. No clocks, network calls or generated IDs here.
use aws_lc_rs::digest;
use partition_api::Assignment;
pub use partition_api::control::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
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
    receipts: BTreeMap<Uuid, ([u8; 32], u64)>,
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

    fn find_spec(&self, partition: partition_api::PartitionId) -> Option<&PartitionSpec> {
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
                let spec = self.find_spec_mut(partition).ok_or(UnknownPartition)?;
                spec.managed_failover = enabled;
            }
            Change::Register(server) => {
                if server.id == 0
                    || server.incarnation.is_nil()
                    || server.endpoint.trim().is_empty()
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
                if pending.operation != operation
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
                if movement.source_session != session {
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
                if pending.session != Some(session)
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
mod tests {
    use super::*;
    use partition_api::{PartitionId, RangePartition, TableId};

    fn apply_ok(catalog: &mut Catalog, term: u64, change: Change) -> (Uuid, u64) {
        let req = Uuid::new_v4();
        let rev = catalog
            .apply(
                Command {
                    term,
                    request: req,
                    expected_revision: catalog.map.revision,
                    change,
                },
                term,
            )
            .expect("expected transition to succeed");
        (req, rev)
    }

    fn apply_err(catalog: &mut Catalog, term: u64, change: Change) -> Rejection {
        catalog
            .apply(
                Command {
                    term,
                    request: Uuid::new_v4(),
                    expected_revision: catalog.map.revision,
                    change,
                },
                term,
            )
            .expect_err("expected transition rejection")
    }

    fn setup_catalog(managed_failover: bool) -> (Catalog, [Server; 3], Uuid) {
        let mut catalog = Catalog::default();
        let servers = [
            Server {
                id: 1,
                incarnation: Uuid::new_v4(),
                endpoint: "127.0.0.1:7911".into(),
            },
            Server {
                id: 2,
                incarnation: Uuid::new_v4(),
                endpoint: "127.0.0.1:7912".into(),
            },
            Server {
                id: 3,
                incarnation: Uuid::new_v4(),
                endpoint: "127.0.0.1:7913".into(),
            },
        ];
        apply_ok(
            &mut catalog,
            1,
            Change::Bootstrap {
                table: TableId(1),
                partitions: vec![PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(10),
                        table: TableId(1),
                        lower: None,
                        upper: None,
                    },
                    generation: Uuid::new_v4(),
                    binding: "file:///tmp/pm-test/10".into(),
                    managed_failover,
                }],
            },
        );
        for s in &servers {
            apply_ok(&mut catalog, 1, Change::Register(s.clone()));
        }
        let (op, _) = apply_ok(
            &mut catalog,
            1,
            Change::Assign {
                partition: PartitionId(10),
                expected_epoch: 0,
                server_id: servers[0].id,
                incarnation: servers[0].incarnation,
            },
        );
        assert_eq!(catalog.pending[&10].writer_token, 1);
        assert!(!catalog.pending[&10].fencing);
        let s1 = Uuid::new_v4();
        apply_ok(
            &mut catalog,
            1,
            Change::Claim {
                partition: PartitionId(10),
                operation: op,
                session: s1,
                incarnation: servers[0].incarnation,
            },
        );
        apply_ok(
            &mut catalog,
            1,
            Change::Ready {
                session: s1,
                recovery: None,
                partition: PartitionId(10),
                operation: op,
                epoch: 1,
                server_id: servers[0].id,
                incarnation: servers[0].incarnation,
            },
        );
        (catalog, servers, s1)
    }

    #[test]
    fn legacy_generation_rejects_automatic_failover_until_enrolled() {
        let (mut catalog, servers, _) = setup_catalog(false);
        assert_eq!(
            apply_err(
                &mut catalog,
                1,
                Change::BeginFailover {
                    partition: PartitionId(10),
                    expected_epoch: 1,
                    target: servers[1].id,
                    incarnation: servers[1].incarnation,
                },
            ),
            Rejection::InvalidRequest
        );
        // Offline enrollment enables managed failover when idle.
        apply_ok(
            &mut catalog,
            1,
            Change::SetManagedFailover {
                partition: PartitionId(10),
                enabled: true,
            },
        );
        let (op, _) = apply_ok(
            &mut catalog,
            1,
            Change::BeginFailover {
                partition: PartitionId(10),
                expected_epoch: 1,
                target: servers[1].id,
                incarnation: servers[1].incarnation,
            },
        );
        assert!(!catalog.map.routes.contains_key(&10));
        assert!(!catalog.pending.contains_key(&10));
        assert_eq!(catalog.transfers[&10].operation, op);
        assert_eq!(catalog.transfers[&10].target_writer_token, 2);
        // Cannot toggle enrollment while a transfer is active.
        assert_eq!(
            apply_err(
                &mut catalog,
                1,
                Change::SetManagedFailover {
                    partition: PartitionId(10),
                    enabled: false,
                },
            ),
            Rejection::Busy
        );
    }

    #[test]
    fn managed_failover_retarget_claimed_crash_and_floor_monotonicity() {
        let (mut catalog, servers, _) = setup_catalog(true);

        // 1. BeginFailover withdraws route without creating Pending yet.
        let (op1, _) = apply_ok(
            &mut catalog,
            1,
            Change::BeginFailover {
                partition: PartitionId(10),
                expected_epoch: 1,
                target: servers[1].id,
                incarnation: servers[1].incarnation,
            },
        );
        assert!(catalog.map.routes.is_empty());
        assert!(catalog.pending.is_empty());
        assert_eq!(catalog.transfers[&10].kind, TransferKind::Failover);
        assert_eq!(catalog.transfers[&10].target_writer_token, 2);

        // 2. After grant wait, GrantFencing inserts fencing Pending with AutoFencing exclusion.
        apply_ok(
            &mut catalog,
            1,
            Change::GrantFencing {
                partition: PartitionId(10),
                operation: op1,
                source_epoch: 1,
            },
        );
        assert!(catalog.pending[&10].fencing);
        assert_eq!(catalog.pending[&10].writer_token, 2);
        assert_eq!(
            catalog.transfers[&10].exclusion,
            Some(Exclusion::AutoFencing { writer_token: 2 })
        );

        // 3. Unclaimed target S2 dies -> RetargetPending moves to S3 with new op + token 3.
        let (op2, _) = apply_ok(
            &mut catalog,
            2,
            Change::RetargetPending {
                partition: PartitionId(10),
                operation: op1,
                expected_target: servers[1].id,
                new_target: servers[2].id,
                new_incarnation: servers[2].incarnation,
            },
        );
        assert_ne!(op2, op1);
        assert_eq!(catalog.pending[&10].operation, op2);
        assert_eq!(catalog.pending[&10].assignment.server_id, servers[2].id);
        assert_eq!(catalog.pending[&10].writer_token, 3);
        assert_eq!(
            catalog.transfers[&10].exclusion,
            Some(Exclusion::AutoFencing { writer_token: 3 })
        );

        // Stale S2 Claim with old op1 must fail.
        assert_eq!(
            apply_err(
                &mut catalog,
                2,
                Change::Claim {
                    partition: PartitionId(10),
                    operation: op1,
                    session: Uuid::new_v4(),
                    incarnation: servers[1].incarnation,
                },
            ),
            Rejection::StaleAssignment
        );

        // 4. S3 claims and records WAL fence at committed_end = 50, then crashes before Ready!
        let s3 = Uuid::new_v4();
        apply_ok(
            &mut catalog,
            2,
            Change::Claim {
                partition: PartitionId(10),
                operation: op2,
                session: s3,
                incarnation: servers[2].incarnation,
            },
        );
        // Once claimed, RetargetPending must be rejected with Busy.
        assert_eq!(
            apply_err(
                &mut catalog,
                2,
                Change::RetargetPending {
                    partition: PartitionId(10),
                    operation: op2,
                    expected_target: servers[2].id,
                    new_target: servers[1].id,
                    new_incarnation: servers[1].incarnation,
                },
            ),
            Rejection::Busy
        );
        apply_ok(
            &mut catalog,
            2,
            Change::RecordWalFence {
                partition: PartitionId(10),
                operation: op2,
                session: s3,
                fence: WalFenceEvidence {
                    stream_id: 77,
                    previous_epoch: 1,
                    sealed_epoch: 2,
                    committed_end: 50,
                    writer_token: 3,
                },
            },
        );
        assert_eq!(catalog.recovery_floors[&10], 50);

        // 5. S3 died while claimed -> BeginFailover treats S3 as a potential writer (epoch 3, token 4)!
        let (op3, _) = apply_ok(
            &mut catalog,
            3,
            Change::BeginFailover {
                partition: PartitionId(10),
                expected_epoch: 2,
                target: servers[1].id,
                incarnation: servers[1].incarnation,
            },
        );
        assert_eq!(catalog.transfers[&10].target.epoch, 3);
        assert_eq!(catalog.transfers[&10].target_writer_token, 4);

        apply_ok(
            &mut catalog,
            3,
            Change::GrantFencing {
                partition: PartitionId(10),
                operation: op3,
                source_epoch: 2,
            },
        );
        let s2_new = Uuid::new_v4();
        apply_ok(
            &mut catalog,
            3,
            Change::Claim {
                partition: PartitionId(10),
                operation: op3,
                session: s2_new,
                incarnation: servers[1].incarnation,
            },
        );

        // Regressed committed_end (49 < floor 50) must be rejected!
        assert_eq!(
            apply_err(
                &mut catalog,
                3,
                Change::RecordWalFence {
                    partition: PartitionId(10),
                    operation: op3,
                    session: s2_new,
                    fence: WalFenceEvidence {
                        stream_id: 77,
                        previous_epoch: 2,
                        sealed_epoch: 3,
                        committed_end: 49,
                        writer_token: 4,
                    },
                },
            ),
            Rejection::InvalidRequest
        );

        apply_ok(
            &mut catalog,
            3,
            Change::RecordWalFence {
                partition: PartitionId(10),
                operation: op3,
                session: s2_new,
                fence: WalFenceEvidence {
                    stream_id: 77,
                    previous_epoch: 2,
                    sealed_epoch: 3,
                    committed_end: 55,
                    writer_token: 4,
                },
            },
        );

        // Missing compactor epoch or wrong manifest_writer_epoch must be rejected on Ready.
        assert_eq!(
            apply_err(
                &mut catalog,
                3,
                Change::Ready {
                    session: s2_new,
                    recovery: Some(Recovery {
                        stream_id: 77,
                        previous_epoch: 2,
                        sealed_epoch: 3,
                        committed_end: 55,
                        revision: 12,
                        writer_token: 4,
                        manifest_writer_epoch: 4,
                        manifest_compactor_epoch: 0,
                    }),
                    partition: PartitionId(10),
                    operation: op3,
                    epoch: 3,
                    server_id: servers[1].id,
                    incarnation: servers[1].incarnation,
                },
            ),
            Rejection::InvalidRequest
        );

        // Complete valid Ready publishes epoch 3 on S2!
        apply_ok(
            &mut catalog,
            3,
            Change::Ready {
                session: s2_new,
                recovery: Some(Recovery {
                    stream_id: 77,
                    previous_epoch: 2,
                    sealed_epoch: 3,
                    committed_end: 55,
                    revision: 12,
                    writer_token: 4,
                    manifest_writer_epoch: 4,
                    manifest_compactor_epoch: 2,
                }),
                partition: PartitionId(10),
                operation: op3,
                epoch: 3,
                server_id: servers[1].id,
                incarnation: servers[1].incarnation,
            },
        );
        assert_eq!(catalog.map.routes[&10].server_id, servers[1].id);
        assert_eq!(catalog.map.routes[&10].epoch, 3);
        assert_eq!(catalog.recovery_floors[&10], 55);
    }
}
