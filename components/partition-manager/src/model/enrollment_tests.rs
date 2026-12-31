use partition_api::{PartitionId, RangePartition, TableId};

use super::*;

fn boot(previous_id: u64) -> Enrollment {
    Enrollment {
        endpoint: "127.0.0.1:7910".into(),
        previous_id,
        observed_revision: previous_id,
        incarnation: Uuid::new_v4(),
        session: Uuid::new_v4(),
    }
}

fn enroll(boot: Enrollment) -> Change {
    Change::Enroll {
        boot,
        prune: vec![],
    }
}

fn issue(catalog: &mut Catalog, change: Change) -> Outcome {
    let request = match &change {
        Change::Enroll { boot, .. } => boot.incarnation,
        _ => Uuid::new_v4(),
    };
    let cmd = Command {
        term: 1,
        expected_revision: catalog.map.revision,
        request,
        change,
    };
    catalog.apply(cmd, 1)
}

#[test]
fn repeated_boot_retires_unreferenced_identity_and_receipt_without_reusing_ids() {
    let mut c = Catalog::default();
    let first = boot(0);
    issue(&mut c, enroll(first.clone())).unwrap();
    let mut old = first.clone();
    for id in 1..=12_000 {
        assert_eq!(c.map.servers.len(), 1);
        assert_eq!(c.map.servers[&id].incarnation, old.incarnation);
        assert_eq!(c.map.enrolled[&id], old.session);
        old = boot(id);
        issue(&mut c, enroll(old.clone())).unwrap();
    }
    assert_eq!(c.map.enrolled.len(), 1);
    assert_eq!(c.receipts.len(), 1);
    assert!(serde_json::to_vec(&c).unwrap().len() < 2048);
    assert!(issue(&mut c, enroll(first)).is_err());
    assert_eq!(c.map.servers[&12_001].incarnation, old.incarnation);
}

fn serving() -> (Catalog, Enrollment, Change, Change) {
    let mut c = Catalog::default();
    let old = boot(0);
    issue(&mut c, enroll(old.clone())).unwrap();
    let table = TableId(1);
    let partition = PartitionId(1);
    let spec = PartitionSpec {
        range: RangePartition {
            id: partition,
            table,
            lower: None,
            upper: None,
        },
        managed_failover: true,
        binding: "file:///tmp/range".into(),
        generation: Uuid::new_v4(),
    };
    let profile = TableProfile {
        storage_class: 2,
        replication_factor: 3,
    };
    let bootstrap = Change::BootstrapManaged {
        table,
        partitions: vec![spec],
        profile,
    };
    issue(&mut c, bootstrap).unwrap();
    let assign = Change::Assign {
        partition,
        expected_epoch: 0,
        server_id: 1,
        incarnation: old.incarnation,
    };
    issue(&mut c, assign).unwrap();
    let operation = c.pending[&1].operation;
    let claim = Change::Claim {
        partition,
        operation,
        session: old.session,
        incarnation: old.incarnation,
    };
    issue(&mut c, claim.clone()).unwrap();
    let ready = Change::Ready {
        partition,
        operation,
        session: old.session,
        incarnation: old.incarnation,
        epoch: 1,
        server_id: 1,
        recovery: None,
    };
    issue(&mut c, ready.clone()).unwrap();
    (c, old, claim, ready)
}

#[test]
fn replacement_withdraws_routes_and_rejects_delayed_publications() {
    let (mut c, old, claim, ready) = serving();
    let partition = PartitionId(1);
    let source = c.map.routes[&1].clone();
    let fresh = boot(1);
    issue(&mut c, enroll(fresh.clone())).unwrap();
    assert!(c.map.routes.is_empty() && c.sessions.is_empty());
    assert_eq!(c.pending[&1].assignment, source);
    assert_eq!(c.pending[&1].session, Some(old.session));
    assert!(issue(&mut c, claim).is_err());
    assert!(issue(&mut c, ready).is_err());
    let retired_ready = Change::Ready {
        partition,
        operation: c.pending[&1].operation,
        session: old.session,
        incarnation: old.incarnation,
        epoch: 1,
        server_id: 1,
        recovery: None,
    };
    assert!(issue(&mut c, retired_ready).is_err());
    let takeover = Change::BeginFailover {
        partition,
        expected_epoch: 1,
        target: 2,
        incarnation: fresh.incarnation,
    };
    issue(&mut c, takeover).unwrap();
    let movement = &c.transfers[&1];
    assert_eq!(movement.source, source);
    assert_eq!(movement.target.epoch, 2);
    assert_eq!(movement.target_writer_token, 2);
    let release = Change::Release {
        partition,
        operation: movement.operation,
        session: old.session,
        revision: 0,
    };
    assert!(issue(&mut c, release).is_err());
    assert!(c.transfers[&1].exclusion.is_none());
    assert!(c.pending.is_empty());
}
#[test]
fn repeated_recovery_keeps_only_current_range_receipts() {
    let (mut c, _, _, _) = serving();
    let partition = PartitionId(1);
    let mut previous_ready = None;
    for epoch in 2..=512 {
        let next = boot(epoch - 1);
        issue(&mut c, enroll(next.clone())).unwrap();
        let incarnation = next.incarnation;
        let session = next.session;
        let takeover = Change::BeginFailover {
            partition,
            expected_epoch: epoch - 1,
            target: epoch,
            incarnation,
        };
        issue(&mut c, takeover).unwrap();
        let operation = c.transfers[&1].operation;
        let grant = Change::GrantFencing {
            partition,
            operation,
            source_epoch: epoch - 1,
        };
        issue(&mut c, grant).unwrap();
        let claim = Change::Claim {
            partition,
            operation,
            session,
            incarnation,
        };
        issue(&mut c, claim).unwrap();
        let fence = WalFenceEvidence {
            stream_id: 1,
            previous_epoch: epoch as u32 - 1,
            sealed_epoch: epoch as u32,
            committed_end: epoch,
            writer_token: epoch,
        };
        let record = Change::RecordWalFence {
            partition,
            operation,
            session,
            fence: fence.clone(),
        };
        issue(&mut c, record).unwrap();
        let recovery = Recovery {
            stream_id: 1,
            previous_epoch: fence.previous_epoch,
            sealed_epoch: fence.sealed_epoch,
            committed_end: epoch,
            revision: epoch,
            writer_token: epoch,
            manifest_writer_epoch: epoch,
            manifest_compactor_epoch: epoch,
        };
        let change = Change::Ready {
            partition,
            operation,
            session,
            incarnation,
            epoch,
            server_id: epoch,
            recovery: Some(recovery),
        };
        let ready = Command {
            term: 1,
            request: Uuid::new_v4(),
            expected_revision: c.map.revision,
            change,
        };
        let revision = c.apply(ready.clone(), 1).unwrap();
        assert_eq!(c.apply(ready.clone(), 1), Ok(revision));
        assert_eq!(c.recovery_floors[&1], epoch);
        assert_eq!(c.writer_tokens[&1], epoch);
        assert_eq!(c.transfers[&1].wal_fence.as_ref(), Some(&fence));
        assert!(
            c.receipts.len() <= 7,
            "{} receipts at epoch {epoch}",
            c.receipts.len()
        );
        assert!(serde_json::to_vec(&c).unwrap().len() < 8192);
        if let Some(old) = previous_ready.replace(ready) {
            assert_eq!(c.apply(old, 1), Err(Rejection::StaleRevision));
        }
    }
}

#[test]
fn address_churn_protects_writers_and_rejects_replayed_vacant_endpoint_boots() {
    let (mut c, _, _, _) = serving();
    let mut first_idle = boot(0);
    first_idle.endpoint = "idle:7910".into();
    first_idle.observed_revision = c.map.revision;
    let invalid = Change::Enroll {
        boot: first_idle.clone(),
        prune: vec![1],
    };
    assert_eq!(issue(&mut c, invalid), Err(Rejection::Busy));
    issue(&mut c, enroll(first_idle.clone())).unwrap();
    for id in 2..=1024 {
        let mut next = boot(0);
        next.endpoint = format!("ps-{id}:7910");
        next.observed_revision = c.map.revision;
        let change = Change::Enroll {
            boot: next,
            prune: vec![id],
        };
        issue(&mut c, change).unwrap();
        assert_eq!(c.map.routes[&1].server_id, 1);
        assert_eq!(c.map.servers.len(), 2);
        assert!(c.map.enrolled.contains_key(&(id + 1)));
        assert!(serde_json::to_vec(&c).unwrap().len() < 4096);
    }
    assert_eq!(
        issue(&mut c, enroll(first_idle)),
        Err(Rejection::StaleAssignment)
    );
}
