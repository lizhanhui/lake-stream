use super::*;
use partition_api::control::{PsRangeStatus, Server};
use partition_api::{RangePartition, TableId};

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
