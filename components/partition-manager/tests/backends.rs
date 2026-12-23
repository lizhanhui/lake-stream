use partition_api::{PartitionId, PartitionKey, RangePartition, TableId};
use partition_manager::*;
use tokio::time::{Duration, sleep, timeout};
use uuid::Uuid;

fn layout(split: &'static str) -> Change {
    let table = TableId(1);
    let part = |id, lower, upper| PartitionSpec {
        range: RangePartition {
            id: PartitionId(id),
            table,
            lower,
            upper,
        },
        generation: Uuid::from_u128(id.into()),
        binding: format!("s3://pm-test/{id}"),
    };
    Change::Bootstrap {
        table,
        partitions: vec![
            part(10, None, Some(PartitionKey::new(1, "m"))),
            part(11, Some(PartitionKey::new(1, split)), None),
        ],
    }
}
fn command(term: u64, revision: u64, change: Change) -> Command {
    Command {
        term,
        request: Uuid::from_u128(u128::from(revision) + 100),
        expected_revision: revision,
        change,
    }
}
fn assign() -> Change {
    Change::Assign {
        partition: PartitionId(11),
        expected_epoch: 0,
        server_id: 7,
        incarnation: Uuid::from_u128(44),
    }
}
async fn prepare(pm: &Manager) -> u64 {
    let view = pm.view().await.unwrap();
    assert_eq!(view.catalog.map.revision, 0, "use an empty PM schema");
    let t = view.term;
    for invalid in ["a", "z"] {
        assert_eq!(
            pm.execute(command(t, 0, layout(invalid))).await.unwrap(),
            Err(Rejection::InvalidLayout)
        );
    }
    let bootstrap = command(t, 0, layout("m"));
    assert_eq!(pm.execute(bootstrap.clone()).await.unwrap(), Ok(1));
    assert_eq!(pm.execute(bootstrap).await.unwrap(), Ok(1));
    assert_eq!(
        pm.execute(command(t, 0, layout("z"))).await.unwrap(),
        Err(Rejection::RequestMismatch)
    );
    let server = Server {
        id: 7,
        incarnation: Uuid::from_u128(44),
        endpoint: "127.0.0.1:9880".into(),
    };
    assert_eq!(
        pm.execute(command(t, 1, Change::Register(server)))
            .await
            .unwrap(),
        Ok(2)
    );
    assert_eq!(pm.execute(command(t, 2, assign())).await.unwrap(), Ok(3));
    let catalog = pm.view().await.unwrap().catalog;
    assert_eq!(catalog.pending.len(), 1);
    assert!(catalog.map.routes.is_empty());
    t
}
async fn resume(pm: &Manager, old: u64) {
    let view = pm.view().await.unwrap();
    let term = view.term;
    assert!(term > old);
    let pending = &view.catalog.pending[&11];
    assert_eq!(
        pm.execute(command(old, 2, assign())).await.unwrap(),
        Err(Rejection::StaleTerm)
    );
    assert_eq!(pm.execute(command(term, 2, assign())).await.unwrap(), Ok(3));
    let ready = |epoch| Change::Ready {
        partition: PartitionId(11),
        operation: pending.operation,
        server_id: 7,
        incarnation: Uuid::from_u128(44),
        epoch,
    };
    assert_eq!(
        pm.execute(command(term, 3, ready(2))).await.unwrap(),
        Err(Rejection::StaleAssignment)
    );
    let cmd = command(term, 3, ready(1));
    let mut stale = cmd.clone();
    stale.request = Uuid::new_v4();
    assert_eq!(pm.execute(cmd.clone()).await.unwrap(), Ok(4));
    assert_eq!(pm.execute(cmd).await.unwrap(), Ok(4));
    assert_eq!(
        pm.execute(stale).await.unwrap(),
        Err(Rejection::StaleRevision)
    );
    assert_eq!(
        pm.execute(command(term, 4, assign())).await.unwrap(),
        Err(Rejection::Busy)
    );
    let catalog = pm.view().await.unwrap().catalog;
    assert!(catalog.pending.is_empty());
    assert!(
        catalog
            .map
            .lookup(TableId(1), &PartitionKey::new(1, "l"))
            .is_none()
    );
    assert_eq!(
        catalog.map.lookup(TableId(1), &PartitionKey::new(1, "m")),
        Some(&pending.assignment)
    );
}
async fn leader(nodes: &[Manager]) -> usize {
    timeout(Duration::from_secs(15), async {
        loop {
            for (index, pm) in nodes.iter().enumerate() {
                if matches!(timeout(Duration::from_secs(1), pm.view()).await, Ok(Ok(_))) {
                    return index;
                }
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("no PM leader")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a disposable empty MySQL schema in PM_TEST_URL"]
async fn mysql_failover() {
    let cfg = Config::Mysql {
        cluster: "conformance".into(),
        url_env: "PM_TEST_URL".into(),
        lease_ms: 900,
    };
    let first = Manager::start(cfg.clone()).await.unwrap();
    let second = Manager::start(cfg).await.unwrap();
    assert!(second.view().await.is_err());
    let old = prepare(&first).await;
    first.stop().await.unwrap();
    leader(std::slice::from_ref(&second)).await;
    resume(&second, old).await;
    second.stop().await.unwrap();
}

fn configs(dir: &std::path::Path, n: u64) -> Vec<Config> {
    let ports: Vec<_> = (0..n)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let peers: Vec<_> = ports
        .iter()
        .zip(1..)
        .map(|(p, id)| Peer {
            id,
            addr: p.local_addr().unwrap().to_string(),
        })
        .collect();
    (1..=n)
        .map(|id| Config::Raft {
            cluster: "conformance".into(),
            node_id: id,
            peers: peers.clone(),
            data_dir: dir.join(id.to_string()),
            bootstrap: id == 1,
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_failover() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = vec![];
    for cfg in configs(dir.path(), 3).into_iter().rev() {
        nodes.push(Manager::start(cfg).await.unwrap());
    }
    let index = leader(&nodes).await;
    let old = prepare(&nodes[index]).await;
    assert!(nodes[(index + 1) % 3].view().await.is_err());
    nodes.remove(index).stop().await.unwrap();
    let index = leader(&nodes).await;
    resume(&nodes[index], old).await;
    for pm in nodes {
        pm.stop().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_reopen_with_pending_operation() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = configs(dir.path(), 1).pop().unwrap();
    let pm = Manager::start(cfg.clone()).await.unwrap();
    leader(std::slice::from_ref(&pm)).await;
    let old = prepare(&pm).await;
    pm.stop().await.unwrap();
    drop(pm);
    let pm = Manager::start(cfg).await.unwrap();
    leader(std::slice::from_ref(&pm)).await;
    resume(&pm, old).await;
    pm.stop().await.unwrap();
}
