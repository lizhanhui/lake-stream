use std::sync::Arc;

use super::*;

const TABLES: &str = r#"
[failover]
reconcile_interval_ms = 50
retry_backoff_ms = 100
[[tables]]
id = 1
base_url = "s3://bucket/mqtt"
storage_class = "journal_s3"
replication_factor = 2
[[tables.ranges]]
id = 1
[[tables]]
id = 20
base_url = "s3://bucket/sqs"
storage_class = "journal_s3"
replication_factor = 3
[[tables.ranges]]
id = 2
"#;

async fn exercise(mut nodes: Vec<PartitionManager>) {
    let first = leader(&nodes).await;
    let old = nodes.remove(first);
    let initial = timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(view) = old.view().await
                && view.catalog.map.tables.len() == 2
            {
                break view;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(initial.catalog.map.revision, 2);
    assert_eq!(initial.catalog.map.profiles[&20].replication_factor, 3);
    assert!(initial.catalog.pending.is_empty());
    old.stop().await.unwrap();
    let elected = leader(&nodes).await;
    let pm = nodes.remove(elected);
    let follower = Arc::new(nodes.pop().unwrap());
    let ingress = Ingress::start(follower.clone()).await;
    let restored = ingress.view(initial.term).await;
    assert_eq!(restored.catalog.map, initial.catalog.map);
    let term = restored.term;
    let mut rev = 2;
    let server = |id| Server {
        id,
        incarnation: Uuid::new_v4(),
        endpoint: format!("127.0.0.1:{}", 7900 + id),
    };
    let weak = server(1);
    let strong = server(2);
    for host in [&weak, &strong] {
        let register = command(term, rev, Change::Register(host.clone()));
        rev += 1;
        assert_eq!(pm.execute(register.clone()).await.unwrap(), Ok(rev));
        assert_eq!(pm.execute(register).await.unwrap(), Ok(rev));
    }
    let session = Uuid::new_v4();
    let mut owner_report = None;
    for (host, rf) in [(&weak, 2), (&strong, 3)] {
        let report = PsHeartbeat {
            server_id: host.id,
            incarnation: host.incarnation,
            endpoint: host.endpoint.clone(),
            session: if rf == 3 { session } else { Uuid::new_v4() },
            ready: true,
            draining: false,
            failure_domain: String::new(),
            storage_class: 2,
            replication_factor: rf,
            capacity_ranges: if rf == 3 { 1 } else { 2 },
            hosted_ranges: 0,
            supports_managed_failover: true,
            ranges: vec![],
        };
        if rf == 3 {
            owner_report = Some(report.clone());
        }
        let request = Request::Heartbeat {
            cluster: "conformance".into(),
            report,
        };
        assert!(
            matches!(ingress.call(request, false).await, Reply::HeartbeatAck { term: t } if t == term)
        );
    }
    let placed = timeout(Duration::from_secs(5), async {
        loop {
            let view = ingress.view(initial.term).await;
            if view.catalog.pending.len() == 2 {
                break view.catalog;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(placed.map.tables, initial.catalog.map.tables);
    assert!(placed.map.routes.is_empty());
    assert_eq!(placed.pending[&1].assignment.server_id, weak.id);
    assert_eq!(placed.pending[&2].assignment.server_id, strong.id);
    let operation = placed.pending[&2].operation;
    let partition = PartitionId(2);
    let claim = Change::Claim {
        partition,
        operation,
        incarnation: strong.incarnation,
        session,
    };
    let mut report = owner_report.unwrap();
    for rf in [2, 3] {
        report.replication_factor = rf;
        let heartbeat = Request::Heartbeat {
            cluster: "conformance".into(),
            report: report.clone(),
        };
        assert!(matches!(
            ingress.call(heartbeat, false).await,
            Reply::HeartbeatAck { .. }
        ));
        if rf == 2 {
            let invalid = command(term, placed.map.revision, claim.clone());
            assert_eq!(
                pm.execute(invalid).await.unwrap(),
                Err(Rejection::InvalidServer)
            );
        }
    }
    rev = exec_ok(&pm, term, placed.map.revision, claim).await;
    let ready = Change::Ready {
        partition,
        operation,
        incarnation: strong.incarnation,
        server_id: strong.id,
        epoch: 1,
        session,
        recovery: None,
    };
    rev = exec_ok(&pm, term, rev, ready).await;
    let invalid_move = Change::BeginMove {
        partition,
        expected_epoch: 1,
        target: weak.id,
        incarnation: weak.incarnation,
    };
    assert_eq!(
        pm.execute(command(term, rev, invalid_move)).await.unwrap(),
        Err(Rejection::InvalidServer)
    );
    assert_eq!(
        pm.view().await.unwrap().catalog.map.routes[&2].server_id,
        strong.id
    );
    follower.stop().await.unwrap();
    pm.stop().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_reconciles_managed_tables_across_election() {
    let dir = tempfile::tempdir().unwrap();
    let desired: PartitionManagerConfig = toml::from_str(TABLES).unwrap();
    let mut nodes = Vec::new();
    for (mut cfg, listener) in configs_with_listeners(dir.path(), 3).await {
        cfg.tables = desired.tables.clone();
        cfg.failover = desired.failover.clone();
        nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    exercise(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_reconciles_managed_tables_across_election() {
    let mut cfg: PartitionManagerConfig = toml::from_str(TABLES).unwrap();
    cfg.metadata_backend = MetadataBackendKind::Mysql;
    cfg.cluster = "conformance".into();
    cfg.peer_addr = "127.0.0.1:0".into();
    cfg.lease_ms = 800;
    let guard = MysqlTestGuard::acquire_and_reset(&cfg.mysql).await;
    let mut nodes = Vec::new();
    for id in 1..=3 {
        cfg.node_id = id;
        nodes.push(PartitionManager::start(cfg.clone()).await.unwrap());
    }
    exercise(nodes).await;
    guard.release().await;
}
