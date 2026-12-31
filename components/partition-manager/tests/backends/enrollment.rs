use std::sync::Arc;

use super::*;

fn boot(previous_id: u64) -> Enrollment {
    Enrollment {
        endpoint: "127.0.0.1:7910".into(),
        incarnation: Uuid::new_v4(),
        session: Uuid::new_v4(),
        previous_id,
        observed_revision: previous_id,
    }
}

fn enroll(view: &ControlView, boot: &Enrollment) -> Request {
    Request::Enroll {
        cluster: "conformance".into(),
        term: view.term,
        expected_revision: view.catalog.map.revision,
        boot: boot.clone(),
    }
}

fn heartbeat(id: u64, boot: &Enrollment) -> Request {
    let report = PsHeartbeat {
        server_id: id,
        incarnation: boot.incarnation,
        endpoint: boot.endpoint.clone(),
        session: boot.session,
        ready: true,
        draining: false,
        failure_domain: String::new(),
        storage_class: 2,
        replication_factor: 3,
        capacity_ranges: 1,
        hosted_ranges: 0,
        supports_managed_failover: true,
        ranges: vec![],
    };
    Request::Heartbeat {
        cluster: "conformance".into(),
        report,
    }
}

async fn exercise(mut nodes: Vec<PartitionManager>) {
    let first = leader(&nodes).await;
    let old_leader = nodes.remove(first);
    let peers: Vec<_> = nodes.into_iter().map(Arc::new).collect();
    let ingress = Ingress::start(peers[0].clone()).await;
    let empty = ingress.view(0).await;
    let old = boot(0);
    let mut foreign = enroll(&empty, &old);
    if let Request::Enroll { cluster, .. } = &mut foreign {
        *cluster = "other".to_owned();
    }
    assert!(matches!(
        ingress.call(foreign, false).await,
        Reply::Unavailable
    ));
    let injected = command(
        empty.term,
        0,
        Change::Enroll {
            boot: old.clone(),
            prune: vec![],
        },
    );
    assert!(matches!(
        ingress.call(Request::Execute(injected), false).await,
        Reply::Outcome(Err(Rejection::InvalidRequest))
    ));
    let request = enroll(&empty, &old);
    let (a, b) = tokio::join!(
        ingress.call(request.clone(), false),
        ingress.call(request.clone(), false)
    );
    for result in [a, b] {
        assert!(matches!(result, Reply::Outcome(Ok(1))), "{result:?}");
    }
    let registered = ingress.view(0).await;
    assert_eq!(registered.catalog.map.enrolled[&1], old.session);
    let hb = heartbeat(1, &old);
    assert!(matches!(
        ingress.call(hb.clone(), false).await,
        Reply::HeartbeatAck { .. }
    ));
    let new = boot(1);
    assert!(matches!(
        ingress.call(enroll(&registered, &new), false).await,
        Reply::Outcome(Err(Rejection::Busy))
    ));
    old_leader.stop().await.unwrap();
    let elected = ingress.view(empty.term).await;
    assert_eq!(elected.catalog.map, registered.catalog.map);
    let retry = enroll(&elected, &old);
    assert!(matches!(
        ingress.call(retry, false).await,
        Reply::Outcome(Ok(1))
    ));
    let restart = enroll(&elected, &new);
    assert!(matches!(
        ingress.call(restart.clone(), false).await,
        Reply::Outcome(Err(Rejection::Busy))
    ));
    timeout(Duration::from_secs(6), async {
        loop {
            match ingress.call(restart.clone(), false).await {
                Reply::Outcome(Ok(2)) => break,
                Reply::Outcome(Err(Rejection::Busy)) => sleep(Duration::from_millis(40)).await,
                other => panic!("unexpected enrollment result {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    let replaced = ingress.view(0).await;
    assert_eq!(replaced.catalog.map.servers.len(), 1);
    assert_eq!(
        replaced.catalog.map.servers[&2].incarnation,
        new.incarnation
    );
    assert!(matches!(
        ingress.call(hb, false).await,
        Reply::Outcome(Err(Rejection::InvalidServer))
    ));
    assert!(matches!(
        ingress.call(enroll(&replaced, &old), false).await,
        Reply::Outcome(Err(Rejection::StaleAssignment))
    ));
    let mut forged = new.clone();
    forged.session = Uuid::new_v4();
    assert!(matches!(
        ingress.call(heartbeat(2, &forged), false).await,
        Reply::Outcome(Err(Rejection::InvalidServer))
    ));
    assert!(matches!(
        ingress.call(heartbeat(2, &new), false).await,
        Reply::HeartbeatAck { .. }
    ));
    assert_eq!(ingress.view(0).await.catalog, replaced.catalog);
    // A restart on a different address can reclaim an expired, idle registration,
    // but its original absent-endpoint intent must never be accepted again.
    sleep(Duration::from_millis(900)).await;
    let mut moved = boot(0);
    moved.observed_revision = replaced.catalog.map.revision;
    moved.endpoint = "127.0.0.1:7911".into();
    assert!(matches!(
        ingress.call(enroll(&replaced, &moved), false).await,
        Reply::Outcome(Ok(3))
    ));
    let after = ingress.view(0).await;
    assert_eq!(after.catalog.map.enrolled.len(), 1);
    assert_eq!(after.catalog.map.enrolled[&3], moved.session);
    assert!(matches!(
        ingress.call(enroll(&after, &old), false).await,
        Reply::Outcome(Err(Rejection::StaleAssignment))
    ));
    for peer in peers {
        peer.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_guards_reenrollment_across_leader_change() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = Vec::new();
    for (mut cfg, socket) in configs_with_listeners(dir.path(), 3).await {
        cfg.failover.heartbeat_timeout_ms = 800;
        nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(socket))
                .await
                .unwrap(),
        );
    }
    exercise(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_guards_reenrollment_across_leader_change() {
    let mysql = MysqlConfig::default();
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mut nodes = Vec::new();
    for node_id in 1..=3 {
        let mut cfg = PartitionManagerConfig {
            cluster: "conformance".into(),
            metadata_backend: MetadataBackendKind::Mysql,
            node_id,
            peer_addr: "127.0.0.1:0".into(),
            lease_ms: 800,
            mysql: mysql.clone(),
            ..Default::default()
        };
        cfg.failover.heartbeat_timeout_ms = 800;
        nodes.push(PartitionManager::start(cfg).await.unwrap());
    }
    exercise(nodes).await;
    guard.release().await;
}
