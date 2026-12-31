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

#[test]
fn managed_bootstrap_is_atomic_and_idempotent_across_leaders() {
    let mut catalog = Catalog::default();
    let table = TableId(1);
    let spec = PartitionSpec {
        range: RangePartition {
            table,
            id: PartitionId(1),
            lower: None,
            upper: None,
        },
        generation: Uuid::new_v4(),
        binding: "s3://bucket/range".into(),
        managed_failover: true,
    };
    let bootstrap = |replication_factor| Change::BootstrapManaged {
        table,
        partitions: vec![spec.clone()],
        profile: TableProfile {
            storage_class: 2,
            replication_factor,
        },
    };
    assert_eq!(
        apply_err(&mut catalog, 1, bootstrap(6)),
        Rejection::InvalidLayout
    );
    assert_eq!(catalog, Catalog::default());
    let mut command = Command {
        term: 1,
        request: Uuid::new_v4(),
        expected_revision: 0,
        change: bootstrap(3),
    };
    assert_eq!(catalog.apply(command.clone(), 1), Ok(1));
    let committed = catalog.clone();
    command.term = 2;
    assert_eq!(catalog.apply(command.clone(), 2), Ok(1));
    command.request = Uuid::new_v4();
    assert_eq!(catalog.apply(command, 2), Err(Rejection::StaleRevision));
    assert_eq!(catalog, committed);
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
