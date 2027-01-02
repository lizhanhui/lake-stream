//! Disposable two-broker test. Run through slatedb-wal/tests/local_cluster.py.
use std::{
    env, fs,
    path::Path,
    process::{Child, Command as Process},
    sync::Arc,
    time::Duration,
};

use broker_core::{
    BrokerContext,
    config::{BoundBrokerPorts, BrokerConfig},
    partition::PartitionConfig,
};
use partition_client::{
    Error, Key, Managers, PageLimit, PartitionClient, PartitionId, PartitionKey, Query,
    RangePartition, Scan, TableId,
    control::{self, Change, Command, PartitionSpec, Rejection, Server},
    fb_codec::pm,
    rpc::{self, Auth},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use uuid::Uuid;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

async fn bootstrap(pm: &Managers, change: Change) {
    // A PS can claim an earlier assignment between our directory read and Execute.
    for _ in 0..8 {
        match execute(pm, change.clone()).await {
            control::PmReply::Outcome(Ok(_)) => return,
            control::PmReply::Outcome(Err(Rejection::StaleRevision)) => continue,
            reply => panic!("unexpected PM response: {reply:?}"),
        }
    }
    panic!("unable to commit PM command due to concurrent PS updates");
}

async fn execute(pm: &Managers, change: Change) -> control::PmReply {
    let d = pm.directory().await.unwrap();
    let command = Command {
        term: d.term,
        request: Uuid::new_v4(),
        expected_revision: d.map.revision,
        change,
    };
    let data = pm::encode_control_request(&control::PmControlRequest {
        deadline_ms: None,
        request: control::PmRequest::Execute(command),
    });
    let mut io = TcpStream::connect(&pm.endpoints[0]).await.unwrap();
    io.write_u32(data.len() as u32).await.unwrap();
    io.write_all(&data).await.unwrap();
    let n = io.read_u32().await.unwrap();
    assert!(n < 4096);
    let mut data = vec![0; n as usize];
    io.read_exact(&mut data).await.unwrap();
    pm::decode_control_reply(&data).unwrap()
}

async fn broker(pm: &Managers, broker_id: i32, sm: &str, rf: u8) -> Arc<BrokerContext> {
    let cfg = BrokerConfig {
        broker_id,
        cluster_id: pm.cluster.clone(),
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm.into()],
        partition: PartitionConfig {
            manager_addrs: pm.endpoints.clone(),
            lifecycle_manager_addrs: pm.lifecycle_endpoints.clone(),
            timeout_ms: 5_000,
            rpc_key_env: "PS_TEST_KEY".into(),
            replication_factor: rf,
            max_in_flight: 1,
            keepalive_ms: 200,
            concurrency: 4,
            ..Default::default()
        },
        ..Default::default()
    };
    BrokerContext::start(cfg, BoundBrokerPorts::default())
        .await
        .unwrap()
}

async fn wait_for_grants(ctx: &BrokerContext, expected: &[(u64, u64)]) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while ctx.hosted_status() != expected {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "expected grants {expected:?}, got {:?}",
            ctx.hosted_status()
        )
    });
}

async fn exercise(pm: ChildGuard, managers: Managers, sm: &str, dir: &Path, rf: u8) {
    let table = TableId(1);
    let part = |id, lower, upper| PartitionSpec {
        range: RangePartition {
            id: PartitionId(id),
            table,
            lower,
            upper,
        },
        generation: Uuid::new_v4(),
        binding: format!("file://{}/{id}", dir.display()),
        managed_failover: true,
    };
    let bound = |s| Some(PartitionKey::new(1, s));
    bootstrap(
        &managers,
        Change::Bootstrap {
            table,
            partitions: vec![
                part(1, None, bound("g")),
                part(2, bound("g"), bound("q")),
                part(3, bound("q"), None),
            ],
        },
    )
    .await;
    let a = broker(&managers, 1, sm, rf).await;
    let b = broker(&managers, 2, sm, rf).await;
    let first = a.partition_identity();
    let second = b.partition_identity();
    for (id, s) in [(1, first), (2, second), (3, first)] {
        bootstrap(
            &managers,
            Change::Assign {
                partition: PartitionId(id),
                expected_epoch: 0,
                server_id: s.id,
                incarnation: s.incarnation,
            },
        )
        .await;
    }
    wait_for_grants(&a, &[(1, 1), (3, 1)]).await;
    wait_for_grants(&b, &[(2, 1)]).await;
    let left = &a.kv;
    let right = &b.kv;
    let key = |s| Key::new(table, 1, s, "row");
    // A's cached map predates B's readiness. Its first remote call must refresh.
    assert!(left.get(&key("g")).await.unwrap().is_none());
    let map = managers.directory().await.unwrap().map;
    assert_eq!(map.routes.len(), 3);
    let auth = Auth::new(env::var("PS_TEST_KEY").unwrap()).unwrap();
    let mut stale = map.clone();
    stale.routes.get_mut(&2).unwrap().epoch += 1;
    let stale_client =
        PartitionClient::routed(managers.clone(), stale, None, auth.clone(), 5000).unwrap();
    let id = Uuid::new_v4();
    assert_eq!(
        stale_client
            .put_if_absent(id, key("g"), "middle".into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        right
            .put_if_absent(id, key("g"), "middle".into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(right.get(&key("g")).await.unwrap().unwrap().value, "middle");
    assert!(matches!(
        left.delete(id, key("g")).await,
        Err(Error::RequestMismatch { .. })
    ));
    for topic in ["a", "b", "q"] {
        right
            .put(Uuid::new_v4(), key(topic), topic.into())
            .await
            .unwrap();
        assert_eq!(left.get(&key(topic)).await.unwrap().unwrap().value, topic);
    }
    let rows = left
        .multi_get(&[key("q"), key("g"), key("a"), key("g"), key("x")])
        .await
        .unwrap();
    assert_eq!(rows[1], rows[3]);
    assert!(rows[4].is_none());
    assert_eq!(rows[0].as_ref().unwrap().value, "q");
    assert_eq!(rows[2].as_ref().unwrap().value, "a");
    let query = Query {
        table,
        scan: Scan::Prefix {
            namespace: 1,
            prefix: Default::default(),
        },
    };
    let mut cursor = None;
    let mut keys = Vec::new();
    loop {
        let page = right
            .scan(
                query.clone(),
                PageLimit {
                    items: 1,
                    ..Default::default()
                },
                cursor,
            )
            .await
            .unwrap();
        keys.extend(page.rows.into_iter().map(|(k, _)| k.partition.key));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(keys, ["a", "b", "g", "q"]);
    // Forward a committed request but drop its first reply. The retry must
    // reach the actual owner with the original operation ID and return revision 2.
    let proxy = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut proxied = map;
    let endpoint = second.endpoint.clone();
    proxied.servers.get_mut(&second.id).unwrap().endpoint = proxy.local_addr().unwrap().to_string();
    let retry =
        PartitionClient::routed(managers.clone(), proxied, None, auth.clone(), 5000).unwrap();
    let relay = tokio::spawn(async move {
        for attempt in 0..2 {
            let (mut from, _) = proxy.accept().await.unwrap();
            let req = auth.receive_request(&mut from).await.unwrap();
            let mut dest = TcpStream::connect(&endpoint).await.unwrap();
            auth.send_request(&mut dest, &req).await.unwrap();
            let reply = auth.receive_reply(&mut dest).await.unwrap();
            assert!(matches!(reply.result, Ok(rpc::Response::Revision(2))));
            if attempt == 1 {
                auth.send_reply(&mut from, &reply).await.unwrap();
            }
        }
    });
    assert_eq!(
        retry
            .compare_and_set(Uuid::new_v4(), key("g"), 1, "new".into())
            .await
            .unwrap(),
        2
    );
    relay.await.unwrap();
    assert_eq!(right.get(&key("g")).await.unwrap().unwrap().value, "new");
    let partition = PartitionId(2);
    let move_to = |expected_epoch, server: &Server| Change::BeginMove {
        partition,
        expected_epoch,
        target: server.id,
        incarnation: server.incarnation,
    };
    bootstrap(&managers, move_to(1, first)).await;
    let moved = wait_for(&managers, 2).await;
    wait_for_grants(&a, &[(1, 1), (2, 2), (3, 1)]).await;
    let transfer = &moved.transfers[&2];
    assert!(matches!(
        transfer.exclusion,
        Some(control::Exclusion::Drained { revision: 2 })
    ));
    let report = transfer.recovery.as_ref().unwrap();
    assert!(report.sealed_epoch > report.previous_epoch && report.committed_end > 0);
    assert_eq!(right.get(&key("g")).await.unwrap().unwrap().value, "new");
    assert_eq!(
        left.put_if_absent(id, key("g"), "middle".into())
            .await
            .unwrap(),
        1
    );
    assert_eq!(right.get(&key("q")).await.unwrap().unwrap().value, "q");
    let child = ChildGuard(
        Process::new(env::current_exe().unwrap())
            .arg("--target")
            .arg(sm)
            .arg(rf.to_string())
            .arg(&managers.endpoints[0])
            .spawn()
            .unwrap(),
    );
    // This disposable PM has only the two parent brokers and the child.
    let target = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let map = managers.directory().await.unwrap().map;
            if let Some(server) = map
                .servers
                .into_values()
                .find(|s| s.id != first.id && s.id != second.id)
            {
                return server;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("child did not enroll with PM");
    bootstrap(&managers, move_to(2, &target)).await;
    wait_for(&managers, 3).await;
    // PM publishes Ready before the child activates its local serving grant.
    tokio::time::timeout(Duration::from_secs(30), async {
        while left.get(&key("g")).await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("child did not serve partition 2 at epoch 3");
    let receipt = Uuid::new_v4();
    assert_eq!(
        left.compare_and_set(receipt, key("g"), 2, "survive".into())
            .await
            .unwrap(),
        3
    );
    let pid = child.0.id();
    drop(child);
    assert!(left.get(&key("g")).await.is_err());
    bootstrap(&managers, move_to(3, second)).await;
    let blocked = managers.directory().await.unwrap();
    assert!(!blocked.pending.contains_key(&2) && !blocked.map.routes.contains_key(&2));
    assert!(right.get(&key("g")).await.is_err());
    // In this isolated fixture the child was the only process for its PS and its
    // manifest writes were local filesystem calls. Never infer this from a timeout.
    bootstrap(
        &managers,
        Change::ConfirmIsolation {
            partition,
            operation: blocked.transfers[&2].operation,
            source_epoch: 3,
            wal_evidence: format!("test writer {pid} killed and reaped, no restart"),
            manifest_evidence: format!("exclusive file store; process {pid} reaped"),
        },
    )
    .await;
    let recovered = wait_for(&managers, 4).await;
    wait_for_grants(&b, &[(2, 4)]).await;
    assert_eq!(
        recovered.transfers[&2].recovery.as_ref().unwrap().revision,
        3
    );
    assert_eq!(
        right.get(&key("g")).await.unwrap().unwrap().value,
        "survive"
    );
    assert_eq!(
        left.compare_and_set(receipt, key("g"), 2, "survive".into())
            .await
            .unwrap(),
        3
    );
    drop(pm);
    assert!(managers.directory().await.is_err());
    assert_eq!(
        left.compare_and_set(Uuid::new_v4(), key("g"), 3, "warm".into())
            .await
            .unwrap(),
        4
    );
    assert_eq!(right.get(&key("g")).await.unwrap().unwrap().value, "warm");
    tokio::time::sleep(partition_server::GRANT + Duration::from_millis(500)).await;
    assert!(right.get(&key("g")).await.is_err());
    assert!(left.delete(Uuid::new_v4(), key("g")).await.is_err());
    assert!(left.get(&key("a")).await.is_err());
    b.stop().await;
    a.stop().await;
    println!(
        "RF{rf}: graceful moves, abrupt PS exit, isolation gate, replay, retry and expired-grant rejection passed"
    );
}

async fn wait_for(pm: &Managers, epoch: u64) -> control::Directory {
    for _ in 0..300 {
        let d = pm.directory().await.unwrap();
        if d.map.routes.get(&2).is_some_and(|a| a.epoch == epoch) {
            return d;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("handoff stalled before epoch {epoch}")
}

#[tokio::main(worker_threads = 6)]
async fn main() {
    let args: Vec<_> = env::args().collect();
    if args[1] == "--target" {
        let managers = Managers {
            cluster: "partition-test".into(),
            endpoints: vec![args[4].clone()],
            lifecycle_endpoints: vec![args[5].clone()],
        };
        let _owner = broker(&managers, 3, &args[2], args[3].parse().unwrap()).await;
        std::future::pending::<()>().await;
        return;
    }
    let dir = Path::new(&args[2]);
    let mut ports = vec![];
    for _ in 0..3 {
        ports.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addr = |index: usize| ports[index].local_addr().unwrap().to_string();
    let managers = Managers {
        cluster: "partition-test".into(),
        endpoints: vec![addr(0)],
        lifecycle_endpoints: vec![addr(2)],
    };
    let cfg = dir.join("pm.toml");
    fs::write(
        &cfg,
        format!(
            r#"listen = "{}"
lifecycle_listen = "{}"
cluster = "partition-test"
metadata_backend = "raft"
raft_node_id = 1
raft_bootstrap = true
raft_data_dir = "{}/pm"
[[raft_peers]]
node_id = 1
raft_addr = "{}"
"#,
            addr(0),
            addr(2),
            dir.display(),
            addr(1)
        ),
    )
    .unwrap();
    drop(ports);
    let pm = ChildGuard(
        Process::new(env::var_os("PM_BINARY").unwrap())
            .arg(cfg)
            .spawn()
            .unwrap(),
    );
    for _ in 0..100 {
        if managers.directory().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    exercise(pm, managers, &args[1], dir, args[3].parse().unwrap()).await;
}
