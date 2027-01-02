use std::path::Path;

use partition_api::{PartitionId, PartitionKey, RangePartition, TableId};
use partition_manager::*;
use sqlx::Connection;
use tokio::sync::{Mutex, MutexGuard};
use tokio::time::{Duration, sleep, timeout};
use uuid::Uuid;

#[path = "backends/broker.rs"]
mod broker;
#[path = "backends/enrollment.rs"]
mod enrollment;
#[path = "backends/failover.rs"]
mod failover;
#[path = "backends/groups_and_offsets.rs"]
mod groups_and_offsets;
#[path = "backends/managed.rs"]
mod managed;
#[path = "backends/moves.rs"]
mod moves;
#[path = "backends/routes.rs"]
mod routes;
#[path = "backends/topics_and_atg.rs"]
mod topics_and_atg;

use failover::exercise_auto_failover_with_forwarded_heartbeats;
use moves::exercise_move_phases_across_leader_changes;

static MYSQL_TEST_LOCK: Mutex<()> = Mutex::const_new(());

/// Serializes tests that share the singleton `partition_manager` table in MySQL,
/// both across worker threads in the same binary (`cargo test`) and across
/// separate test processes (`cargo nextest`).
struct MysqlTestGuard {
    conn: Option<sqlx::MySqlConnection>,
    _in_process: MutexGuard<'static, ()>,
}

impl MysqlTestGuard {
    async fn acquire_and_reset(mysql: &MysqlConfig) -> Self {
        let in_process = MYSQL_TEST_LOCK.lock().await;
        let mut conn = sqlx::MySqlConnection::connect(&mysql.url())
            .await
            .expect("failed to connect to MySQL for PM test cleanup");
        let acquired: Option<i32> = sqlx::query_scalar("SELECT GET_LOCK('pm_test_mysql', 60)")
            .fetch_one(&mut conn)
            .await
            .expect("acquire MySQL PM test lock");
        assert_eq!(acquired, Some(1), "timed out acquiring MySQL PM test lock");
        for table in [
            "pm_broker_shared_sub_route",
            "pm_broker_sub_route",
            "pm_broker_route_head",
            "pm_broker_committed_offset",
            "pm_broker_group_member",
            "pm_broker_consumer_group",
            "pm_broker_atg_stream",
            "pm_broker_atg_branch",
            "pm_broker_atg_node",
            "pm_broker_binding",
            "pm_broker_topic_removed_part",
            "pm_broker_partition",
            "pm_broker_topic",
            "pm_broker_staged_part",
            "pm_broker_staged_version",
            "pm_broker_incarnation_death",
            "pm_broker_boot",
            "pm_broker_node",
            "pm_broker_receipt",
            "pm_broker_counters",
            "pm_broker_policy",
            "partition_manager",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
                .execute(&mut conn)
                .await
                .unwrap_or_else(|e| panic!("drop {table}: {e}"));
        }
        Self {
            conn: Some(conn),
            _in_process: in_process,
        }
    }

    async fn release(mut self) {
        if let Some(mut conn) = self.conn.take() {
            let _ = sqlx::query("SELECT RELEASE_LOCK('pm_test_mysql')")
                .execute(&mut conn)
                .await;
            let _ = conn.close().await;
        }
    }
}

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
        managed_failover: false,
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
async fn prepare(pm: &PartitionManager) -> u64 {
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
async fn resume(pm: &PartitionManager, old: u64) {
    let view = pm.view().await.unwrap();
    let term = view.term;
    assert!(term > old);
    let pending = &view.catalog.pending[&11];
    assert_eq!(
        pm.execute(command(old, 2, assign())).await.unwrap(),
        Err(Rejection::StaleTerm)
    );
    assert_eq!(pm.execute(command(term, 2, assign())).await.unwrap(), Ok(3));
    let session = Uuid::new_v4();
    let claim = Change::Claim {
        partition: PartitionId(11),
        session,
        operation: pending.operation,
        incarnation: Uuid::from_u128(44),
    };
    assert_eq!(
        pm.execute(command(term, 3, claim.clone())).await.unwrap(),
        Ok(4)
    );
    assert_eq!(
        pm.execute(command(term, 4, claim)).await.unwrap(),
        Err(Rejection::Busy)
    );
    let ready = |epoch| Change::Ready {
        session,
        recovery: None,
        partition: PartitionId(11),
        operation: pending.operation,
        server_id: 7,
        incarnation: Uuid::from_u128(44),
        epoch,
    };
    assert_eq!(
        pm.execute(command(term, 4, ready(2))).await.unwrap(),
        Err(Rejection::StaleAssignment)
    );
    let cmd = command(term, 4, ready(1));
    let mut stale = cmd.clone();
    stale.request = Uuid::new_v4();
    assert_eq!(pm.execute(cmd.clone()).await.unwrap(), Ok(5));
    assert_eq!(pm.execute(cmd).await.unwrap(), Ok(5));
    assert_eq!(
        pm.execute(stale).await.unwrap(),
        Err(Rejection::StaleRevision)
    );
    assert_eq!(
        pm.execute(command(term, 5, assign())).await.unwrap(),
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
    let partition = PartitionId(11);
    let incarnation = Uuid::new_v4();
    let target = Server {
        id: 8,
        incarnation,
        endpoint: "127.0.0.1:9881".into(),
    };
    assert_eq!(
        pm.execute(command(term, 5, Change::Register(target)))
            .await
            .unwrap(),
        Ok(6)
    );
    let begin = command(
        term,
        6,
        Change::BeginMove {
            partition,
            expected_epoch: 1,
            target: 8,
            incarnation,
        },
    );
    let operation = begin.request;
    assert_eq!(pm.execute(begin.clone()).await.unwrap(), Ok(7));
    assert_eq!(pm.execute(begin).await.unwrap(), Ok(7));
    let withdrawn = pm.view().await.unwrap().catalog;
    assert!(withdrawn.pending.is_empty() && withdrawn.map.routes.is_empty());
    assert_eq!(
        pm.execute(command(term, 7, assign())).await.unwrap(),
        Err(Rejection::Busy)
    );
    let isolate = Change::ConfirmIsolation {
        partition,
        operation,
        source_epoch: 1,
        wal_evidence: "old WAL isolated".into(),
        manifest_evidence: String::new(),
    };
    assert_eq!(
        pm.execute(command(term, 7, isolate)).await.unwrap(),
        Err(Rejection::InvalidRequest)
    );
    let release = |session| Change::Release {
        partition,
        operation,
        session,
        revision: 12,
    };
    assert_eq!(
        pm.execute(command(term, 7, release(Uuid::new_v4())))
            .await
            .unwrap(),
        Err(Rejection::StaleAssignment)
    );
    assert_eq!(
        pm.execute(command(term, 7, release(session)))
            .await
            .unwrap(),
        Ok(8)
    );
    assert_eq!(
        pm.execute(command(term, 8, ready(1))).await.unwrap(),
        Err(Rejection::StaleAssignment)
    );
    let new_session = Uuid::new_v4();
    let claim = Change::Claim {
        partition,
        operation,
        session: new_session,
        incarnation,
    };
    assert_eq!(pm.execute(command(term, 8, claim)).await.unwrap(), Ok(9));
    let finish = |revision| Change::Ready {
        partition,
        operation,
        session: new_session,
        server_id: 8,
        epoch: 2,
        incarnation,
        recovery: Some(Recovery {
            stream_id: 9,
            previous_epoch: 3,
            sealed_epoch: 4,
            committed_end: 40,
            revision,
            writer_token: 0,
            manifest_writer_epoch: 0,
            manifest_compactor_epoch: 0,
        }),
    };
    assert_eq!(
        pm.execute(command(term, 9, finish(11))).await.unwrap(),
        Err(Rejection::InvalidRequest)
    );
    assert_eq!(
        pm.execute(command(term, 9, finish(12))).await.unwrap(),
        Ok(10)
    );
    let final_state = pm.view().await.unwrap().catalog;
    assert_eq!(final_state.map.routes[&11].epoch, 2);
    assert_eq!(
        final_state.map.routes[&11].generation,
        pending.assignment.generation
    );
    assert_eq!(final_state.sessions[&11], new_session);
    assert_eq!(
        final_state.transfers[&11]
            .recovery
            .as_ref()
            .unwrap()
            .revision,
        12
    );
}
async fn leader(nodes: &[PartitionManager]) -> usize {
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
async fn mysql_failover() {
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;

    let cfg = |node_id| PartitionManagerConfig {
        cluster: "conformance".into(),
        metadata_backend: MetadataBackendKind::Mysql,
        node_id,
        peer_addr: "127.0.0.1:0".into(),
        lease_ms: 900,
        mysql: mysql.clone(),
        ..PartitionManagerConfig::default()
    };
    let mut nodes = vec![];
    for id in 1..=3 {
        nodes.push(PartitionManager::start(cfg(id)).await.unwrap());
    }
    through_followers(nodes).await;
    guard.release().await;
}

async fn configs_with_listeners(
    dir: &std::path::Path,
    n: u64,
) -> Vec<(PartitionManagerConfig, tokio::net::TcpListener)> {
    let mut listeners = Vec::with_capacity(n as usize);
    for _ in 0..n {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let peers: Vec<_> = listeners
        .iter()
        .zip(1..)
        .map(|(l, id)| RaftPeerConfig {
            node_id: id,
            raft_addr: l.local_addr().unwrap().to_string(),
            rpc_addr: String::new(),
        })
        .collect();
    (1..=n)
        .zip(listeners)
        .map(|(id, listener)| {
            (
                PartitionManagerConfig {
                    cluster: "conformance".into(),
                    metadata_backend: MetadataBackendKind::Raft,
                    raft_bootstrap: id == 1,
                    raft: RaftConfig {
                        raft_node_id: id,
                        raft_data_dir: dir.join(id.to_string()).to_string_lossy().to_string(),
                        raft_peers: peers.clone(),
                        raft_heartbeat_interval_ms: 100,
                        raft_election_timeout_min_ms: 350,
                        raft_election_timeout_max_ms: 700,
                        raft_snapshot_logs_threshold: 128,
                        ..RaftConfig::default()
                    },
                    ..PartitionManagerConfig::default()
                },
                listener,
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_failover() {
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = vec![];
    for (cfg, listener) in configs_with_listeners(dir.path(), 3)
        .await
        .into_iter()
        .rev()
    {
        nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    through_followers(nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_reopen_with_pending_operation() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = PartitionManagerConfig {
        cluster: "conformance".into(),
        metadata_backend: MetadataBackendKind::Raft,
        raft_bootstrap: true,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_data_dir: dir.path().join("1").to_string_lossy().to_string(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: "127.0.0.1:0".into(),
                rpc_addr: String::new(),
            }],
            raft_heartbeat_interval_ms: 100,
            raft_election_timeout_min_ms: 350,
            raft_election_timeout_max_ms: 700,
            raft_snapshot_logs_threshold: 128,
            ..RaftConfig::default()
        },
        ..PartitionManagerConfig::default()
    };
    let pm = PartitionManager::start(cfg.clone()).await.unwrap();
    leader(std::slice::from_ref(&pm)).await;
    let old = prepare(&pm).await;
    pm.stop().await.unwrap();
    drop(pm);
    let pm = PartitionManager::start(cfg).await.unwrap();
    leader(std::slice::from_ref(&pm)).await;
    resume(&pm, old).await;
    pm.stop().await.unwrap();
}

// Bind control listeners only on followers. The client never learns a leader address.
struct Ingress {
    addr: std::net::SocketAddr,
    task: tokio::task::JoinHandle<Result<()>>,
}
impl Drop for Ingress {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl Ingress {
    async fn start(pm: std::sync::Arc<PartitionManager>) -> Self {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        Self {
            addr: socket.local_addr().unwrap(),
            task: tokio::spawn(serve(socket, pm)),
        }
    }
    async fn call(&self, request: Request, expired: bool) -> Reply {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let deadline_ms = if expired {
            0
        } else {
            partition_api::rpc::now_ms().unwrap() + 2000
        };
        let frame = partition_api::fb_codec::pm::encode_control_request(
            &partition_api::control::PmControlRequest {
                deadline_ms: Some(deadline_ms),
                request,
            },
        );
        timeout(Duration::from_secs(3), async {
            let mut io = tokio::net::TcpStream::connect(self.addr).await.unwrap();
            io.write_u32(frame.len() as u32).await.unwrap();
            io.write_all(&frame).await.unwrap();
            let n = io.read_u32().await.unwrap() as usize;
            assert!(n <= 4 * 1024 * 1024);
            let mut data = vec![0; n];
            io.read_exact(&mut data).await.unwrap();
            partition_api::fb_codec::pm::decode_control_reply(&data).unwrap()
        })
        .await
        .unwrap()
    }
    async fn view(&self, after: u64) -> ControlView {
        timeout(Duration::from_secs(10), async {
            loop {
                if let Reply::View(v) = self.call(Request::View, false).await
                    && v.term > after
                {
                    return v;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("same PM endpoint did not recover")
    }
    async fn check_reads(&self, term: u64, revision: u64) {
        let Reply::Map(map) = self.call(Request::Map, false).await else {
            panic!("map unavailable")
        };
        let Reply::Directory(d) = self
            .call(
                Request::Directory {
                    cluster: "conformance".into(),
                },
                false,
            )
            .await
        else {
            panic!("directory unavailable")
        };
        assert_eq!(map, d.map);
        assert_eq!(map.revision, revision);
        assert_eq!(d.term, term);
        assert!(matches!(
            self.call(
                Request::Directory {
                    cluster: "foreign".into()
                },
                false
            )
            .await,
            Reply::Unavailable
        ));
    }
}

async fn through_followers(mut nodes: Vec<PartitionManager>) {
    use std::sync::Arc;
    let index = leader(&nodes).await;
    let original = nodes.remove(index);
    let old = prepare(&original).await;
    let mut followers = vec![];
    for node in nodes {
        assert!(node.view().await.is_err());
        let node = Arc::new(node);
        let ingress = Ingress::start(node.clone()).await;
        let view = ingress.view(0).await;
        assert_eq!(view.term, old);
        ingress.check_reads(old, 3).await;
        let execute = Request::Execute(command(old, 2, assign()));
        assert!(matches!(
            ingress.call(execute.clone(), true).await,
            Reply::Unavailable
        ));
        assert!(matches!(
            ingress.call(execute, false).await,
            Reply::Outcome(Ok(3))
        ));
        let wrong = Change::Claim {
            partition: PartitionId(11),
            operation: Uuid::new_v4(),
            session: Uuid::new_v4(),
            incarnation: Uuid::from_u128(44),
        };
        let publish = Request::Publish {
            cluster: "conformance".into(),
            command: command(old, 3, wrong),
        };
        assert!(matches!(
            ingress.call(publish, false).await,
            Reply::Outcome(Err(Rejection::StaleAssignment))
        ));
        followers.push((node, ingress));
    }
    original.stop().await.unwrap();
    let term = followers[0].1.view(old).await.term;
    let leader_idx = usize::from(followers[0].0.view().await.is_err());
    let (new_leader, _) = followers.remove(leader_idx);
    let (follower, ingress) = followers.pop().unwrap();
    assert!(follower.view().await.is_err());
    assert_eq!(ingress.view(old).await.term, term);
    ingress.check_reads(term, 3).await;
    assert!(matches!(
        ingress
            .call(Request::Execute(command(old, 2, assign())), false)
            .await,
        Reply::Outcome(Err(Rejection::StaleTerm))
    ));
    resume(&new_leader, old).await;
    let partition = PartitionId(10);
    let incarnation = Uuid::from_u128(44);
    let assign = command(
        term,
        10,
        Change::Assign {
            partition,
            expected_epoch: 0,
            server_id: 7,
            incarnation,
        },
    );
    let operation = assign.request;
    let write = Request::Execute(assign);
    assert!(matches!(
        ingress.call(write.clone(), true).await,
        Reply::Unavailable
    ));
    ingress.check_reads(term, 10).await;
    assert!(matches!(
        ingress.call(write, false).await,
        Reply::Outcome(Ok(11))
    ));
    let session = Uuid::new_v4();
    let claim = Request::Publish {
        cluster: "conformance".into(),
        command: command(
            term,
            11,
            Change::Claim {
                partition,
                operation,
                session,
                incarnation,
            },
        ),
    };
    for _ in 0..2 {
        assert!(matches!(
            ingress.call(claim.clone(), false).await,
            Reply::Outcome(Ok(12))
        ));
    }
    ingress.check_reads(term, 12).await;
    assert_eq!(
        new_leader.view().await.unwrap().catalog.pending[&10].session,
        Some(session)
    );
    assert!(follower.view().await.is_err());
    drop(ingress);
    follower.stop().await.unwrap();
    new_leader.stop().await.unwrap();
}

async fn exec_ok(pm: &PartitionManager, term: u64, rev: u64, change: Change) -> u64 {
    let res = pm
        .execute(Command {
            term,
            request: Uuid::new_v4(),
            expected_revision: rev,
            change,
        })
        .await
        .unwrap();
    res.expect("expected PM command to succeed")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_move_phase_failover_parity() {
    // 1. Run on MySQL backend (4 nodes).
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;

    let mysql_cfg = |node_id: u64| PartitionManagerConfig {
        cluster: "parity-m5".into(),
        metadata_backend: MetadataBackendKind::Mysql,
        node_id,
        peer_addr: "127.0.0.1:0".into(),
        lease_ms: 800,
        mysql: mysql.clone(),
        ..PartitionManagerConfig::default()
    };
    let mut mysql_nodes = Vec::new();
    for id in 1..=4 {
        mysql_nodes.push(PartitionManager::start(mysql_cfg(id)).await.unwrap());
    }
    let mysql_result = exercise_move_phases_across_leader_changes(mysql_nodes, |_| {
        let cfg = mysql_cfg(99);
        async move { PartitionManager::start(cfg).await.unwrap() }
    })
    .await;
    guard.release().await;

    // 2. Run the EXACT SAME trace on a 5-voter OpenRaft + RocksDB group!
    let dir = tempfile::tempdir().unwrap();
    let raft_entries = configs_with_listeners(dir.path(), 5).await;
    let raft_cfgs: Vec<PartitionManagerConfig> =
        raft_entries.iter().map(|(c, _)| c.clone()).collect();
    let mut raft_nodes = Vec::new();
    for (cfg, listener) in raft_entries {
        raft_nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    let raft_result = exercise_move_phases_across_leader_changes(raft_nodes, |stopped_idx| {
        let mut cfg = raft_cfgs[stopped_idx].clone();
        cfg.raft_bootstrap = false;
        async move { PartitionManager::start(cfg).await.unwrap() }
    })
    .await;

    assert_eq!(
        mysql_result, raft_result,
        "MySQL and OpenRaft backends must reach identical map revisions and assignment epochs"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_automatic_failover_with_forwarded_heartbeats() {
    let failover = FailoverConfig {
        enabled: true,
        reconcile_interval_ms: 80,
        heartbeat_timeout_ms: 600,
        grant_expiry_wait_ms: 700,
        max_concurrent_recoveries: 2,
        retry_backoff_ms: 200,
    };

    // 1. MySQL backend (3 nodes).
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mut mysql_nodes = Vec::new();
    for id in 1..=3 {
        mysql_nodes.push(
            PartitionManager::start(PartitionManagerConfig {
                cluster: "auto-failover".into(),
                metadata_backend: MetadataBackendKind::Mysql,
                node_id: id,
                peer_addr: "127.0.0.1:0".into(),
                lease_ms: 800,
                mysql: mysql.clone(),
                failover: failover.clone(),
                ..PartitionManagerConfig::default()
            })
            .await
            .unwrap(),
        );
    }
    let mysql_res =
        exercise_auto_failover_with_forwarded_heartbeats("auto-failover", mysql_nodes).await;
    guard.release().await;

    // 2. OpenRaft + RocksDB backend (3 voters).
    let dir = tempfile::tempdir().unwrap();
    let mut raft_nodes = Vec::new();
    for (mut cfg, listener) in configs_with_listeners(dir.path(), 3).await {
        cfg.cluster = "auto-failover".into();
        cfg.failover = failover.clone();
        raft_nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    let raft_res =
        exercise_auto_failover_with_forwarded_heartbeats("auto-failover", raft_nodes).await;

    assert_eq!(mysql_res, raft_res);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_broker_registry_and_staging_parity() {
    // 1. MySQL backend (3 nodes).
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mut mysql_nodes = Vec::new();
    for id in 1..=3 {
        mysql_nodes.push(
            PartitionManager::start(PartitionManagerConfig {
                cluster: "broker-m2".into(),
                metadata_backend: MetadataBackendKind::Mysql,
                node_id: id,
                peer_addr: "127.0.0.1:0".into(),
                lease_ms: 1_200,
                mysql: mysql.clone(),
                ..PartitionManagerConfig::default()
            })
            .await
            .unwrap(),
        );
    }
    let mysql_summary =
        broker::exercise_broker_registry_and_staging("broker-m2", mysql_nodes).await;
    guard.release().await;

    // 2. OpenRaft + RocksDB backend (3 voters).
    let dir = tempfile::tempdir().unwrap();
    let mut raft_nodes = Vec::new();
    for (mut cfg, listener) in configs_with_listeners(dir.path(), 3).await {
        cfg.cluster = "broker-m2".into();
        raft_nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    let raft_summary = broker::exercise_broker_registry_and_staging("broker-m2", raft_nodes).await;

    assert_eq!(
        mysql_summary, raft_summary,
        "MySQL and OpenRaft backends must produce identical broker registry and staging outcomes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_lagging_voter_catches_up_from_over_8mib_chunked_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let entries = configs_with_listeners(dir.path(), 3).await;
    let (configs, listeners): (Vec<_>, Vec<_>) = entries.into_iter().unzip();
    broker::exercise_raft_lagging_voter_large_snapshot_catchup(dir.path(), configs, listeners)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_topics_bindings_and_atg_parity() {
    let policy = BrokerMetadataConfig {
        broker_ttl_ms: 10_000,
        atg_generalize_thresholds: vec![2, 0],
        max_clock_error_ms: 250,
        ..BrokerMetadataConfig::default()
    };

    // 1. MySQL backend (3 nodes).
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mut mysql_nodes = Vec::new();
    for id in 1..=3 {
        mysql_nodes.push(
            PartitionManager::start(PartitionManagerConfig {
                cluster: "topics-m4".into(),
                metadata_backend: MetadataBackendKind::Mysql,
                node_id: id,
                peer_addr: "127.0.0.1:0".into(),
                lease_ms: 1_200,
                mysql: mysql.clone(),
                broker_metadata: policy.clone(),
                ..PartitionManagerConfig::default()
            })
            .await
            .unwrap(),
        );
    }
    let mysql_summary =
        topics_and_atg::exercise_topics_bindings_and_atg("topics-m4", mysql_nodes).await;
    guard.release().await;

    // 2. OpenRaft + RocksDB backend (3 voters).
    let dir = tempfile::tempdir().unwrap();
    let mut raft_nodes = Vec::new();
    for (mut cfg, listener) in configs_with_listeners(dir.path(), 3).await {
        cfg.cluster = "topics-m4".into();
        cfg.broker_metadata = policy.clone();
        raft_nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    let raft_summary =
        topics_and_atg::exercise_topics_bindings_and_atg("topics-m4", raft_nodes).await;

    assert_eq!(
        mysql_summary, raft_summary,
        "MySQL and OpenRaft backends must produce identical topic, binding, and ATG outcomes"
    );
}

async fn start_three_mysql_nodes(cluster: &str, mysql: &MysqlConfig) -> Vec<PartitionManager> {
    let mut nodes = Vec::with_capacity(3);
    for id in 1..=3 {
        nodes.push(
            PartitionManager::start(PartitionManagerConfig {
                cluster: cluster.into(),
                metadata_backend: MetadataBackendKind::Mysql,
                node_id: id,
                peer_addr: "127.0.0.1:0".into(),
                lease_ms: 1_200,
                mysql: mysql.clone(),
                ..PartitionManagerConfig::default()
            })
            .await
            .unwrap(),
        );
    }
    nodes
}

async fn start_three_raft_nodes(cluster: &str, dir: &Path) -> Vec<PartitionManager> {
    let mut nodes = Vec::with_capacity(3);
    for (mut cfg, listener) in configs_with_listeners(dir, 3).await {
        cfg.cluster = cluster.into();
        nodes.push(
            PartitionManager::start_with_peer_listener(cfg, Some(listener))
                .await
                .unwrap(),
        );
    }
    nodes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_groups_offsets_and_producers_parity() {
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mysql_nodes = start_three_mysql_nodes("groups-m5", &mysql).await;
    let mysql_summary =
        groups_and_offsets::exercise_groups_offsets_and_producers("groups-m5", mysql_nodes).await;
    guard.release().await;

    let dir = tempfile::tempdir().unwrap();
    let raft_nodes = start_three_raft_nodes("groups-m5", dir.path()).await;
    let raft_summary =
        groups_and_offsets::exercise_groups_offsets_and_producers("groups-m5", raft_nodes).await;

    assert_eq!(
        mysql_summary, raft_summary,
        "MySQL and OpenRaft backends must produce identical group, offset, and producer-block outcomes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mysql_and_raft_mqtt_routes_parity() {
    let mysql = MysqlConfig {
        mysql_max_connections: 8,
        ..MysqlConfig::default()
    };
    let guard = MysqlTestGuard::acquire_and_reset(&mysql).await;
    let mysql_nodes = start_three_mysql_nodes("routes-m6", &mysql).await;
    let mysql_summary = routes::exercise_mqtt_routes("routes-m6", mysql_nodes).await;
    guard.release().await;

    let dir = tempfile::tempdir().unwrap();
    let raft_nodes = start_three_raft_nodes("routes-m6", dir.path()).await;
    let raft_summary = routes::exercise_mqtt_routes("routes-m6", raft_nodes).await;

    assert_eq!(
        mysql_summary, raft_summary,
        "MySQL and OpenRaft backends must produce identical MQTT route checkpoint outcomes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_lifecycle_listener_survives_general_ingress_saturation() {
    let dir = tempfile::tempdir().unwrap();
    let raft_nodes = start_three_raft_nodes("sat-c1", dir.path()).await;
    broker::exercise_lifecycle_listener_isolation_under_general_saturation(raft_nodes).await;
}
