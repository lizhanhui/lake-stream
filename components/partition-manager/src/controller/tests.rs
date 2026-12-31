use partition_api::control::{PartitionSpec, PsRangeStatus, Server};
use partition_api::{RangePartition, TableId};

use super::*;
use crate::{Rejection, TableProfile};

fn apply_ok(catalog: &mut Catalog, term: u64, change: Change) -> Uuid {
    let req = Uuid::new_v4();
    catalog
        .apply(
            Command {
                term,
                request: req,
                expected_revision: catalog.map.revision,
                change,
            },
            term,
        )
        .expect("apply change");
    req
}

fn hb(server: &Server, session: Uuid, domain: &str, sc: u8, ready: bool) -> PsHeartbeat {
    PsHeartbeat {
        server_id: server.id,
        incarnation: server.incarnation,
        session,
        endpoint: server.endpoint.clone(),
        ready,
        draining: false,
        failure_domain: domain.into(),
        storage_class: sc,
        replication_factor: 2,
        capacity_ranges: 8,
        hosted_ranges: 0,
        supports_managed_failover: true,
        ranges: vec![],
    }
}

fn serving_range(table: TableId) -> (Catalog, [Server; 3], Uuid) {
    let mut catalog = Catalog::default();
    let s1 = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7901".into(),
    };
    let s2 = Server {
        id: 2,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7902".into(),
    };
    let s3 = Server {
        id: 3,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7903".into(),
    };
    apply_ok(
        &mut catalog,
        1,
        Change::Bootstrap {
            table,
            partitions: vec![PartitionSpec {
                range: RangePartition {
                    id: PartitionId(10),
                    table,
                    lower: None,
                    upper: None,
                },
                generation: Uuid::new_v4(),
                binding: "file:///tmp/ctrl/10".into(),
                managed_failover: true,
            }],
        },
    );
    for s in [&s1, &s2, &s3] {
        apply_ok(&mut catalog, 1, Change::Register(s.clone()));
    }
    let op = apply_ok(
        &mut catalog,
        1,
        Change::Assign {
            partition: PartitionId(10),
            expected_epoch: 0,
            server_id: s1.id,
            incarnation: s1.incarnation,
        },
    );
    let sess1 = Uuid::new_v4();
    apply_ok(
        &mut catalog,
        1,
        Change::Claim {
            partition: PartitionId(10),
            operation: op,
            session: sess1,
            incarnation: s1.incarnation,
        },
    );
    apply_ok(
        &mut catalog,
        1,
        Change::Ready {
            session: sess1,
            recovery: None,
            partition: PartitionId(10),
            operation: op,
            epoch: 1,
            server_id: s1.id,
            incarnation: s1.incarnation,
        },
    );

    (catalog, [s1, s2, s3], sess1)
}

#[test]
fn reconciler_waits_grace_and_grant_expiry_and_prefers_distinct_domain() {
    let (mut catalog, [s1, s2, s3], sess1) = serving_range(TableId(1));
    let liveness = LivenessTracker::default();
    let metrics = FailoverMetrics::default();
    let cfg = FailoverConfig {
        enabled: true,
        reconcile_interval_ms: 100,
        heartbeat_timeout_ms: 1_000,
        grant_expiry_wait_ms: 5_500,
        max_concurrent_recoveries: 2,
        retry_backoff_ms: 500,
    };
    let t0 = Instant::now();
    let sess2 = Uuid::new_v4();
    let sess3 = Uuid::new_v4();
    liveness.record_heartbeat(1, hb(&s1, sess1, "az-a", 2, true), t0);
    liveness.record_heartbeat(1, hb(&s2, sess2, "az-a", 2, true), t0);
    liveness.record_heartbeat(1, hb(&s3, sess3, "az-b", 2, true), t0);

    // Healthy at t0 + 500ms -> no failover.
    assert!(
        plan_reconcile_step(
            1,
            &catalog,
            &liveness,
            &metrics,
            &cfg,
            t0 + Duration::from_millis(500)
        )
        .is_none()
    );

    // Refresh s2 & s3 at t0 + 1200ms while s1 goes silent -> BeginFailover picks s3 (distinct az-b!).
    let t1 = t0 + Duration::from_millis(1200);
    liveness.record_heartbeat(1, hb(&s2, sess2, "az-a", 2, true), t1);
    liveness.record_heartbeat(1, hb(&s3, sess3, "az-b", 2, true), t1);
    let begin = plan_reconcile_step(1, &catalog, &liveness, &metrics, &cfg, t1)
        .expect("expected BeginFailover");
    assert_eq!(
        begin,
        Change::BeginFailover {
            partition: PartitionId(10),
            expected_epoch: 1,
            target: s3.id,
            incarnation: s3.incarnation,
        }
    );
    let move_op = apply_ok(&mut catalog, 1, begin);

    // Before grant_expiry_wait_ms (5.5s), GrantFencing MUST NOT be emitted!
    assert!(
        plan_reconcile_step(
            1,
            &catalog,
            &liveness,
            &metrics,
            &cfg,
            t1 + Duration::from_secs(4)
        )
        .is_none()
    );

    // Leadership change to term 2 restarts the grant expiry wait!
    let t2 = t1 + Duration::from_secs(5);
    assert!(plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t2).is_none());
    assert!(
        plan_reconcile_step(
            2,
            &catalog,
            &liveness,
            &metrics,
            &cfg,
            t2 + Duration::from_secs(4)
        )
        .is_none()
    );

    // After full 5.5s under term 2, GrantFencing fires!
    let t3 = t2 + Duration::from_millis(5_600);
    let grant = plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t3)
        .expect("expected GrantFencing");
    assert_eq!(
        grant,
        Change::GrantFencing {
            partition: PartitionId(10),
            operation: move_op,
            source_epoch: 1,
        }
    );
    apply_ok(&mut catalog, 2, grant);

    // If s3 claims and reports PsRangeState::Failed, reconciler issues a new BeginFailover to s2!
    apply_ok(
        &mut catalog,
        2,
        Change::Claim {
            partition: PartitionId(10),
            operation: move_op,
            session: sess3,
            incarnation: s3.incarnation,
        },
    );
    liveness.record_heartbeat(2, hb(&s2, sess2, "az-a", 2, true), t3);
    let mut s3_failed = hb(&s3, sess3, "az-b", 2, true);
    s3_failed.ranges.push(PsRangeStatus {
        partition_id: 10,
        epoch: 2,
        operation: Some(move_op),
        state: PsRangeState::Failed,
        error: "storage failure".into(),
    });
    liveness.record_heartbeat(2, s3_failed, t3);
    let retry = plan_reconcile_step(2, &catalog, &liveness, &metrics, &cfg, t3)
        .expect("expected BeginFailover after claimed load failure");
    assert_eq!(
        retry,
        Change::BeginFailover {
            partition: PartitionId(10),
            expected_epoch: 2,
            target: s2.id,
            incarnation: s2.incarnation,
        }
    );
}

#[test]
fn fresh_leader_retargets_live_preclaim_failures_without_revisiting_rejected_hosts() {
    let (mut catalog, [owner, weak, other], _) = serving_range(TableId(20));
    let spare = Server {
        id: 4,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:7904".into(),
    };
    apply_ok(&mut catalog, 1, Change::Register(spare.clone()));
    let begin = Change::BeginFailover {
        partition: PartitionId(10),
        expected_epoch: 1,
        target: weak.id,
        incarnation: weak.incarnation,
    };
    let operation = apply_ok(&mut catalog, 1, begin);
    let grant = Change::GrantFencing {
        partition: PartitionId(10),
        operation,
        source_epoch: 1,
    };
    apply_ok(&mut catalog, 1, grant);

    // A fresh PM has no storage hints for the lost owner. Both lower-ID hosts
    // are live but can only host the MQTT table at their replication factor.
    let tracker = LivenessTracker::default();
    let metrics = FailoverMetrics::default();
    let cfg = FailoverConfig {
        retry_backoff_ms: 20,
        ..Default::default()
    };
    let now = Instant::now();
    let plan =
        |catalog: &Catalog, now| plan_reconcile_step(2, catalog, &tracker, &metrics, &cfg, now);
    let mut first = hb(&weak, Uuid::new_v4(), "", 2, true);
    let mut second = hb(&other, Uuid::new_v4(), "", 2, true);
    tracker.record_heartbeat(2, second.clone(), now);
    let mut failure = PsRangeStatus {
        partition_id: 10,
        epoch: 2,
        operation: Some(operation),
        state: PsRangeState::Failed,
        error: "insufficient WAL replication".into(),
    };
    first.ranges.push(failure.clone());
    let mut stale = first.clone();
    stale.ranges[0].operation = Some(Uuid::new_v4());
    tracker.record_heartbeat(2, stale, now);
    assert!(plan(&catalog, now).is_none());
    let mut stale = first.clone();
    stale.ranges[0].epoch += 1;
    tracker.record_heartbeat(2, stale, now);
    assert!(plan(&catalog, now).is_none());
    let mut stale = first.clone();
    stale.endpoint = owner.endpoint;
    tracker.record_heartbeat(2, stale, now);
    assert!(plan(&catalog, now).is_none());

    tracker.record_heartbeat(2, first.clone(), now);
    let retry = plan(&catalog, now).expect("unclaimed failure should retarget");
    assert!(matches!(
        retry,
        Change::RetargetPending { new_target: 3, .. }
    ));
    let next = apply_ok(&mut catalog, 2, retry);
    assert_ne!(next, operation);
    first.ranges.clear();
    tracker.record_heartbeat(2, first, now);
    failure.operation = Some(next);
    second.ranges.push(failure);
    tracker.record_heartbeat(2, second, now);
    assert!(
        plan(&catalog, now).is_none(),
        "must not rotate back to the first rejected host"
    );
    assert_eq!(metrics.snapshot().blocked_no_spare_total, 1);
    let mut healthy = hb(&spare, Uuid::new_v4(), "", 2, true);
    healthy.replication_factor = 3;
    tracker.record_heartbeat(2, healthy, now);
    assert!(plan(&catalog, now).is_none(), "respect backoff");
    let retry = plan(&catalog, now + Duration::from_millis(21)).unwrap();
    assert!(matches!(
        retry,
        Change::RetargetPending { new_target: 4, .. }
    ));
    apply_ok(&mut catalog, 2, retry);
    let pending = &catalog.pending[&10];
    assert_eq!(pending.assignment.epoch, 2);
    assert_eq!(pending.writer_token, 4);
    assert!(pending.fencing && pending.session.is_none());
    assert!(!catalog.map.routes.contains_key(&10));
}

#[test]
fn configured_placement_checks_profile_on_first_assignment_retarget_and_failover() {
    let (mut catalog, [weak, eligible, spare], _) = serving_range(TableId(20));
    catalog.map.routes.clear();
    catalog.sessions.clear();
    catalog.writer_tokens.clear();
    let profile = TableProfile {
        storage_class: 2,
        replication_factor: 3,
    };
    catalog.map.profiles.insert(20, profile);
    let disable = Change::SetManagedFailover {
        partition: PartitionId(10),
        enabled: false,
    };
    let cmd = Command {
        term: 1,
        expected_revision: catalog.map.revision,
        request: Uuid::new_v4(),
        change: disable,
    };
    assert_eq!(catalog.apply(cmd, 1), Err(Rejection::InvalidLayout));
    let tracker = LivenessTracker::default();
    let metrics = FailoverMetrics::default();
    let cfg = FailoverConfig {
        heartbeat_timeout_ms: 500,
        retry_backoff_ms: 10,
        ..Default::default()
    };
    let start = Instant::now();
    let mut now = start;
    let plan = |c: &Catalog, time| plan_reconcile_step(1, c, &tracker, &metrics, &cfg, time);
    let under_replicated = hb(&weak, Uuid::new_v4(), "", 2, true);
    tracker.record_heartbeat(1, under_replicated.clone(), now);
    let mut first = hb(&eligible, Uuid::new_v4(), "", 1, true);
    first.replication_factor = 3;
    tracker.record_heartbeat(1, first.clone(), now);
    assert!(plan(&catalog, now).is_none());
    assert!(metrics.snapshot().blocked_partitions.contains_key(&10));
    now += Duration::from_millis(20);
    first.storage_class = 2;
    tracker.record_heartbeat(1, first.clone(), now);
    let assign = plan(&catalog, now).expect("eligible initial owner");
    assert!(matches!(
        assign,
        Change::Assign {
            server_id: 2,
            expected_epoch: 0,
            ..
        }
    ));
    let operation = apply_ok(&mut catalog, 1, assign);
    assert!(catalog.map.routes.is_empty());
    assert!(plan(&catalog, now).is_none());
    let mut healthy = hb(&spare, Uuid::new_v4(), "", 2, true);
    healthy.replication_factor = 3;
    tracker.record_heartbeat(1, healthy.clone(), now);
    for (rf, supported) in [(2, true), (3, false)] {
        let mut changed = first.clone();
        changed.replication_factor = rf;
        changed.supports_managed_failover = supported;
        tracker.record_heartbeat(1, changed, now);
        assert!(matches!(
            plan(&catalog, now),
            Some(Change::RetargetPending { new_target: 3, .. })
        ));
    }
    first.ranges.push(PsRangeStatus {
        partition_id: 10,
        epoch: 1,
        operation: Some(operation),
        state: PsRangeState::Failed,
        error: "load rejected".into(),
    });
    tracker.record_heartbeat(1, first, now);
    let retry = plan(&catalog, now).expect("unclaimed initial target rejected");
    assert!(matches!(
        retry,
        Change::RetargetPending { new_target: 3, .. }
    ));
    let operation = apply_ok(&mut catalog, 1, retry);
    let claim = Change::Claim {
        partition: PartitionId(10),
        operation,
        incarnation: spare.incarnation,
        session: healthy.session,
    };
    apply_ok(&mut catalog, 1, claim);
    // Restart the PM without source hints; a claimed creator may already be a writer.
    let cold = LivenessTracker::default();
    cold.sync_term(2, now);
    now += Duration::from_secs(1);
    cold.record_heartbeat(2, under_replicated, now);
    let mut replacement = hb(&eligible, Uuid::new_v4(), "", 2, true);
    replacement.replication_factor = 3;
    cold.record_heartbeat(2, replacement, now);
    let step = plan_reconcile_step(2, &catalog, &cold, &metrics, &cfg, now).unwrap();
    assert!(matches!(
        step,
        Change::BeginFailover {
            expected_epoch: 1,
            target: 2,
            ..
        }
    ));
    apply_ok(&mut catalog, 2, step);
    assert_eq!(catalog.transfers[&10].target.epoch, 2);
    assert!(catalog.transfers[&10].exclusion.is_none());
}

#[test]
fn blocked_storage_does_not_rotate_writers_or_starve_other_recoveries() {
    let (mut catalog, [source, loader, spare], _) = serving_range(TableId(1));
    let tracker = LivenessTracker::default();
    let metrics = FailoverMetrics::default();
    let cfg = FailoverConfig {
        max_concurrent_recoveries: 1,
        ..Default::default()
    };
    let start = Instant::now();
    tracker.sync_term(1, start);
    let now = start + Duration::from_millis(cfg.heartbeat_timeout_ms + 1);
    let mut report = hb(&loader, Uuid::new_v4(), "", 2, true);
    tracker.record_heartbeat(1, hb(&spare, Uuid::new_v4(), "", 2, true), now);
    let table = TableId(20);
    let partition = PartitionId(20);
    let spec = PartitionSpec {
        range: RangePartition {
            id: partition,
            table,
            lower: None,
            upper: None,
        },
        binding: "s3://bucket/blocked".to_owned(),
        generation: Uuid::new_v4(),
        managed_failover: true,
    };
    let profile = TableProfile {
        storage_class: 2,
        replication_factor: 2,
    };
    let bootstrap = Change::BootstrapManaged {
        table,
        partitions: vec![spec],
        profile,
    };
    apply_ok(&mut catalog, 1, bootstrap);
    let assign = Change::Assign {
        partition,
        expected_epoch: 0,
        server_id: source.id,
        incarnation: source.incarnation,
    };
    let operation = apply_ok(&mut catalog, 1, assign);
    let claim = Change::Claim {
        partition,
        operation,
        session: Uuid::new_v4(),
        incarnation: source.incarnation,
    };
    apply_ok(&mut catalog, 1, claim);
    let begin = Change::BeginFailover {
        partition,
        expected_epoch: 1,
        target: loader.id,
        incarnation: loader.incarnation,
    };
    let operation = apply_ok(&mut catalog, 1, begin);
    let grant = Change::GrantFencing {
        partition,
        operation,
        source_epoch: 1,
    };
    apply_ok(&mut catalog, 1, grant);
    let claim = Change::Claim {
        partition,
        operation,
        session: report.session,
        incarnation: loader.incarnation,
    };
    apply_ok(&mut catalog, 1, claim);
    let blocked = PsRangeStatus {
        partition_id: 20,
        epoch: 2,
        operation: Some(operation),
        state: PsRangeState::Blocked,
        error: "missing database manifest".into(),
    };
    report.ranges.push(blocked);
    tracker.record_heartbeat(1, report.clone(), now);
    let plan = |time| plan_reconcile_step(1, &catalog, &tracker, &metrics, &cfg, time);
    assert!(matches!(
        plan(now),
        Some(Change::BeginFailover {
            partition: PartitionId(10),
            ..
        })
    ));
    assert!(metrics.snapshot().blocked_partitions[&20].contains("missing database manifest"));
    assert_eq!(metrics.snapshot().active_recoveries, 0);

    // A delayed report for a prior operation must not block the new writer.
    report.ranges[0].operation = Some(Uuid::new_v4());
    tracker.record_heartbeat(1, report, now);
    assert!(plan(now).is_none());
    assert!(!metrics.snapshot().blocked_partitions.contains_key(&20));
    assert_eq!(metrics.snapshot().active_recoveries, 1);
}

#[test]
fn pending_transfer_reserves_one_slot_without_blocking_unrelated_first_placement() {
    let (mut catalog, [_, loading, idle], _) = serving_range(TableId(1));
    let transfer = Change::BeginFailover {
        partition: PartitionId(10),
        expected_epoch: 1,
        target: loading.id,
        incarnation: loading.incarnation,
    };
    apply_ok(&mut catalog, 1, transfer);
    let spec = PartitionSpec {
        range: RangePartition {
            table: TableId(20),
            id: PartitionId(20),
            lower: None,
            upper: None,
        },
        binding: "s3://bucket/queue".to_owned(),
        generation: Uuid::new_v4(),
        managed_failover: true,
    };
    let profile = TableProfile {
        storage_class: 2,
        replication_factor: 3,
    };
    let bootstrap = Change::BootstrapManaged {
        table: TableId(20),
        partitions: vec![spec],
        profile,
    };
    apply_ok(&mut catalog, 1, bootstrap);
    let now = Instant::now();
    let tracker = LivenessTracker::default();
    let metrics = FailoverMetrics::default();
    let cfg = FailoverConfig {
        max_concurrent_recoveries: 1,
        ..Default::default()
    };
    for host in [&loading, &idle] {
        let mut report = hb(host, Uuid::new_v4(), "", 2, true);
        report.capacity_ranges = 1;
        report.replication_factor = 3;
        tracker.record_heartbeat(1, report, now);
    }
    let step = plan_reconcile_step(1, &catalog, &tracker, &metrics, &cfg, now);
    assert!(matches!(
        step,
        Some(Change::Assign {
            server_id: 3,
            partition: PartitionId(20),
            ..
        })
    ));
}
