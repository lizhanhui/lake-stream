//! Disposable two-broker test. Run through slatedb-wal/tests/local_cluster.py.
use broker_core::{
    BrokerContext,
    config::{BoundBrokerPorts, BrokerConfig},
};
use broker_kv::{
    control::{Change, Command, PartitionSpec, Server},
    rpc::Auth,
    *,
};
use std::{
    env, fs,
    path::Path,
    process::{Child, Command as Process},
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use uuid::Uuid;

struct Pm(Child);
impl Drop for Pm {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
async fn bootstrap(pm: &Managers, change: Change) {
    let d = pm.directory().await.unwrap();
    let command = Command {
        term: d.term,
        request: Uuid::new_v4(),
        expected_revision: d.map.revision,
        change,
    };
    let data = serde_json::to_vec(&serde_json::json!({"Execute":command})).unwrap();
    let mut io = TcpStream::connect(&pm.endpoints[0]).await.unwrap();
    io.write_u32(data.len() as u32).await.unwrap();
    io.write_all(&data).await.unwrap();
    let n = io.read_u32().await.unwrap();
    assert!(n < 4096);
    let mut data = vec![0; n as usize];
    io.read_exact(&mut data).await.unwrap();
    let reply: control::ControlReply = serde_json::from_slice(&data).unwrap();
    assert!(matches!(reply, control::ControlReply::Outcome(Ok(_))));
}

async fn broker(pm: &Managers, s: &Server, ids: &[u64], sm: &str, rf: u8) -> Arc<BrokerContext> {
    let parts = ids
        .iter()
        .map(|id| format!(r#"{{ id={id}, mode="create" }}"#))
        .collect::<Vec<_>>()
        .join(",");
    let mut cfg: BrokerConfig = toml::from_str(&format!(
        r#"
        broker_id={}
        cluster_id="partition-test"
        bind_ip="127.0.0.1"
        advertise_host="127.0.0.1"
        health_port=0
        stream_manager_addrs=["{sm}"]
        [partition]
        managers={{cluster="partition-test",endpoints=["{}"]}}
        timeout_ms=5000
        rpc_key_env="PS_TEST_KEY"
        [partition.host]
        server={{id={},incarnation="{}",endpoint="{}"}}
        listen="{}"
        partitions=[{parts}]
        replication_factor={rf}
        max_in_flight=1
        keepalive_ms=200
        concurrency=4
    "#,
        s.id, pm.endpoints[0], s.id, s.incarnation, s.endpoint, s.endpoint
    ))
    .unwrap();
    cfg.mysql_password = env::var("MYSQL_PASSWORD").unwrap();
    cfg.mysql_database = env::var("MYSQL_DATABASE").unwrap();
    BrokerContext::start(cfg, BoundBrokerPorts::default())
        .await
        .unwrap()
}

async fn exercise(pm: Pm, managers: Managers, sm: &str, dir: &Path, rf: u8, servers: [Server; 2]) {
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
    for s in &servers {
        bootstrap(&managers, Change::Register(s.clone())).await;
    }
    for (id, s) in [(1, &servers[0]), (2, &servers[1]), (3, &servers[0])] {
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
    let a = broker(&managers, &servers[0], &[1, 3], sm, rf).await;
    let b = broker(&managers, &servers[1], &[2], sm, rf).await;
    let left = a.kv.as_ref().unwrap();
    let right = b.kv.as_ref().unwrap();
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
    // Stop PM to prove both reads and writes use the warm map.
    drop(pm);
    assert!(managers.directory().await.is_err());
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
        Err(Error::RequestMismatch)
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
    let endpoint = servers[1].endpoint.clone();
    proxied.servers.get_mut(&2).unwrap().endpoint = proxy.local_addr().unwrap().to_string();
    let retry = PartitionClient::routed(managers, proxied, None, auth.clone(), 5000).unwrap();
    let relay = tokio::spawn(async move {
        for attempt in 0..2 {
            let (mut from, _) = proxy.accept().await.unwrap();
            let req: rpc::Request = auth.receive(&mut from, true).await.unwrap();
            let mut dest = TcpStream::connect(&endpoint).await.unwrap();
            auth.send(&mut dest, &req, true).await.unwrap();
            let reply: rpc::Reply = auth.receive(&mut dest, false).await.unwrap();
            assert!(matches!(reply.result, Ok(rpc::Response::Revision(2))));
            if attempt == 1 {
                auth.send(&mut from, &reply, false).await.unwrap();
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
    b.stop().await;
    assert!(matches!(
        left.get(&key("g")).await,
        Err(Error::Unavailable | Error::Closed)
    ));
    assert!(left.get(&key("a")).await.unwrap().is_some());
    a.stop().await;
    println!(
        "RF{rf}: two broker contexts, three ranges: refresh, warm PM outage, scans, retry and owner loss passed"
    );
}

#[tokio::main(worker_threads = 6)]
async fn main() {
    let args: Vec<_> = env::args().collect();
    let dir = Path::new(&args[2]);
    let mut ports = vec![];
    for _ in 0..4 {
        ports.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addr = |index: usize| ports[index].local_addr().unwrap().to_string();
    let servers = [1, 2].map(|id| Server {
        id,
        incarnation: Uuid::new_v4(),
        endpoint: addr(id as usize),
    });
    let managers = Managers {
        cluster: "partition-test".into(),
        endpoints: vec![addr(0)],
    };
    let cfg = dir.join("pm.toml");
    fs::write(
        &cfg,
        format!(
            r#"listen="{}"
[metadata]
cluster="partition-test"
backend="raft"
node_id=1
bootstrap=true
data_dir="{}/pm"
peers=[{{id=1,addr="{}"}}]
"#,
            addr(0),
            dir.display(),
            addr(3)
        ),
    )
    .unwrap();
    drop(ports);
    let pm = Pm(Process::new(env::var_os("PM_BINARY").unwrap())
        .arg(cfg)
        .spawn()
        .unwrap());
    for _ in 0..100 {
        if managers.directory().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    exercise(
        pm,
        managers,
        &args[1],
        dir,
        args[3].parse().unwrap(),
        servers,
    )
    .await;
}
