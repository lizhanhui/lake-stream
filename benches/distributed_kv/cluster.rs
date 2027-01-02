use std::fmt::Write as _;
use std::net::TcpListener as StdTcpListener;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{
    ExtentNodeConfig, ObjectStorageConfig, PartitionBound, PartitionRangeConfig,
    PartitionTableConfig, PartitionWalClass,
};
use common::types::NodeState;
use extent_node::ExtentNode;
use partition_client::{
    Managers, PartitionClient, PartitionId, PartitionKey, RangePartition,
    control::{Change, Command, PartitionSpec, PsHeartbeat, Rejection, Server},
    rpc::Auth,
};
use partition_server::{GRANT, HostConfig, ManagedOpen, PartitionServer, WalStorageClass};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::process::{Child, Command as TokioCommand};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::{BENCH_CLUSTER, BenchParams, NS, TABLE, range_prefix};

fn allocate_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn find_workspace_bin(name: &str) -> PathBuf {
    let exe = std::env::current_exe().expect("current_exe");
    // Benches live in `target/<profile>/deps/<bench>-<hash>`; bins live in `target/<profile>/<name>`.
    for ancestor in exe.ancestors().skip(1).take(3) {
        let candidate = ancestor.join(name);
        if candidate.is_file() {
            return candidate;
        }
    }
    panic!(
        "workspace binary `{name}` not found near {}; run `cargo build --release --locked -p {name}` first",
        exe.display()
    );
}

pub(super) struct ManagedChild {
    child: Child,
}

impl ManagedChild {
    pub(super) async fn stop(mut self) {
        let _ = self.child.start_kill();
        let _ = self.child.wait().await;
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

pub(super) struct HostedNode {
    pub(super) server: Server,
    pub(super) ps: Arc<PartitionServer>,
    pub(super) listener_task: JoinHandle<()>,
    pub(super) client: PartitionClient,
}

pub(super) struct BenchCluster {
    pub(super) sm: ManagedChild,
    pub(super) ens: Vec<ExtentNode>,
    pub(super) pm: ManagedChild,
    pub(super) nodes: Vec<HostedNode>,
    pub(super) _tmp: TempDir,
}

async fn pm_exec(managers: &Managers, change: Change) {
    for _ in 0..32 {
        let dir = managers.directory().await.expect("pm directory");
        let cmd = Command {
            term: dir.term,
            request: Uuid::new_v4(),
            expected_revision: dir.map.revision,
            change: change.clone(),
        };
        match managers.publish(cmd).await.expect("pm publish") {
            Ok(_) => return,
            Err(Rejection::StaleRevision | Rejection::StaleTerm) => continue,
            Err(r) => panic!("PM command rejected: {r:?}"),
        }
    }
    panic!("PM command exhausted retries");
}

impl BenchCluster {
    pub(super) async fn start(params: &BenchParams) -> Self {
        let tmp = TempDir::new().expect("create bench tempdir");
        let extents_dir = tmp.path().join("extents");
        let kv_dir = tmp.path().join("kv");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&kv_dir).unwrap();

        let sm_port = allocate_port();
        let sm_health_port = allocate_port();
        let sm_raft_port = allocate_port();
        let sm_addr = format!("127.0.0.1:{sm_port}");
        let sm_raft_dir = tmp.path().join("sm-raft");
        let sm_cfg_path = tmp.path().join("sm.toml");
        let sm_toml = format!(
            r#"bind_ip = "127.0.0.1"
advertise_ip = "127.0.0.1"
port = {sm_port}
health_port = {sm_health_port}
controller_interval_ms = 500
metadata_backend = "raft"
raft_bootstrap = true
raft_node_id = 1
raft_data_dir = {sm_raft_dir:?}

[[raft_peers]]
node_id = 1
raft_addr = "127.0.0.1:{sm_raft_port}"
rpc_addr = "{sm_addr}"
"#
        );
        std::fs::write(&sm_cfg_path, sm_toml).unwrap();
        let sm_child = TokioCommand::new(find_workspace_bin("stream-manager"))
            .arg("--config")
            .arg(&sm_cfg_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn stream-manager");
        let sm = ManagedChild { child: sm_child };

        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Ok(sc) =
                StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                    .await
                && sc.describe_node(None).await.is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let extents_url = url::Url::from_directory_path(&extents_dir)
            .unwrap()
            .to_string();
        let mut ens = Vec::with_capacity(params.rf as usize);
        for idx in 1..=params.rf {
            ens.push(
                ExtentNode::start(ExtentNodeConfig {
                    node_id: format!("en-kv-bench-{idx}"),
                    bind_ip: "127.0.0.1".into(),
                    port: 0,
                    metrics_port: 0,
                    stream_manager_addrs: vec![sm_addr.clone()],
                    heartbeat_interval_ms: 1_000,
                    flush_interval_secs: 600,
                    object_storage: ObjectStorageConfig {
                        object_store_url: extents_url.clone(),
                        s3_namespace: "kv-bench".into(),
                        ..Default::default()
                    },
                    journal_path: tmp
                        .path()
                        .join(format!("journal-{idx}"))
                        .to_string_lossy()
                        .into_owned(),
                    journal_size_bytes: 128 * 1024 * 1024,
                    journal_io_depth: 32,
                    journal_direct_io: true,
                    ..Default::default()
                })
                .await,
            );
        }
        loop {
            if let Ok(sc) =
                StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                    .await
                && let Ok(nodes) = sc.describe_node(None).await
                && nodes.iter().filter(|n| n.state == NodeState::Alive).count()
                    >= params.rf as usize
            {
                break;
            }
            assert!(Instant::now() < deadline, "ExtentNodes failed to register");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let pm_port = allocate_port();
        let pm_lifecycle_port = allocate_port();
        let pm_raft_port = allocate_port();
        let pm_addr = format!("127.0.0.1:{pm_port}");
        let pm_lifecycle_addr = format!("127.0.0.1:{pm_lifecycle_port}");
        let managed_wal = match params.storage_class {
            WalStorageClass::JournalS3 => Some(PartitionWalClass::JournalS3),
            WalStorageClass::S3 => Some(PartitionWalClass::S3),
            WalStorageClass::Memory => None,
        };
        let tables = match managed_wal {
            Some(wal_class) => {
                let mut ranges = Vec::with_capacity(params.ranges);
                for idx in 0..params.ranges {
                    let lower = (idx > 0).then(|| PartitionBound {
                        namespace: NS,
                        key: range_prefix(idx).into_bytes(),
                    });
                    let upper = (idx + 1 < params.ranges).then(|| PartitionBound {
                        namespace: NS,
                        key: range_prefix(idx + 1).into_bytes(),
                    });
                    ranges.push(PartitionRangeConfig {
                        id: (idx + 1) as u64,
                        lower,
                        upper,
                    });
                }
                vec![PartitionTableConfig {
                    id: TABLE.0,
                    base_url: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
                    storage_class: wal_class,
                    replication_factor: params.rf,
                    ranges,
                }]
            }
            None => Vec::new(),
        };

        let pm_raft_dir = tmp.path().join("pm-raft");
        let pm_cfg_path = tmp.path().join("pm.toml");
        let mut pm_toml = format!(
            r#"listen = "{pm_addr}"
lifecycle_listen = "{pm_lifecycle_addr}"
cluster = {BENCH_CLUSTER:?}
metadata_backend = "raft"
raft_bootstrap = true
raft_node_id = 1
raft_data_dir = {pm_raft_dir:?}

[[raft_peers]]
node_id = 1
raft_addr = "127.0.0.1:{pm_raft_port}"
rpc_addr = ""

[failover]
enabled = {fo_enabled}
reconcile_interval_ms = 100
"#,
            fo_enabled = managed_wal.is_some(),
        );
        for table in &tables {
            let sc = match table.storage_class {
                PartitionWalClass::S3 => "s3",
                PartitionWalClass::JournalS3 => "journal_s3",
            };
            let _ = write!(
                pm_toml,
                r#"
[[tables]]
id = {id}
base_url = {base_url:?}
storage_class = "{sc}"
replication_factor = {rf}
"#,
                id = table.id,
                base_url = table.base_url,
                rf = table.replication_factor,
            );
            for range in &table.ranges {
                let _ = writeln!(pm_toml, "\n[[tables.ranges]]\nid = {}", range.id);
                if let Some(lower) = &range.lower {
                    let _ = writeln!(
                        pm_toml,
                        "[tables.ranges.lower]\nnamespace = {}\nkey = {:?}",
                        lower.namespace, lower.key
                    );
                }
                if let Some(upper) = &range.upper {
                    let _ = writeln!(
                        pm_toml,
                        "[tables.ranges.upper]\nnamespace = {}\nkey = {:?}",
                        upper.namespace, upper.key
                    );
                }
            }
        }
        std::fs::write(&pm_cfg_path, pm_toml).unwrap();
        let pm_child = TokioCommand::new(find_workspace_bin("partition-manager"))
            .arg(&pm_cfg_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .expect("spawn partition-manager");
        let pm = ManagedChild { child: pm_child };

        let managers = Managers {
            cluster: BENCH_CLUSTER.into(),
            endpoints: vec![pm_addr.clone()],
            lifecycle_endpoints: vec![pm_lifecycle_addr.clone()],
        };
        while managers.directory().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        if managed_wal.is_some() {
            while !managers
                .directory()
                .await
                .is_ok_and(|d| d.map.tables.contains_key(&TABLE.0))
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        } else {
            let mut specs = Vec::with_capacity(params.ranges);
            for idx in 0..params.ranges {
                let pid = (idx + 1) as u64;
                let dir = kv_dir.join(format!("range-{pid}"));
                std::fs::create_dir_all(&dir).unwrap();
                let lower = (idx > 0).then(|| PartitionKey::new(NS, range_prefix(idx)));
                let upper =
                    (idx + 1 < params.ranges).then(|| PartitionKey::new(NS, range_prefix(idx + 1)));
                specs.push(PartitionSpec {
                    range: RangePartition {
                        id: PartitionId(pid),
                        table: TABLE,
                        lower,
                        upper,
                    },
                    generation: Uuid::new_v4(),
                    binding: url::Url::from_directory_path(&dir).unwrap().to_string(),
                    managed_failover: false,
                });
            }
            pm_exec(
                &managers,
                Change::Bootstrap {
                    table: TABLE,
                    partitions: specs,
                },
            )
            .await;
        }

        let auth = Auth::new(format!(
            "{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        ))
        .unwrap();
        let cluster_client = Arc::new(ClusterClient::new(vec![sm_addr.clone()]));

        let mut server_listeners = Vec::with_capacity(params.servers);
        let mut servers = Vec::with_capacity(params.servers);
        let mut sessions = Vec::with_capacity(params.servers);
        for _ in 0..params.servers {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ep = listener.local_addr().unwrap().to_string();
            let session = Uuid::new_v4();
            let boot = managers.prepare_enrollment(ep, session).await.unwrap();
            let (srv, _) = managers.enroll(&boot).await.unwrap();
            let _ = managers
                .heartbeat(PsHeartbeat {
                    server_id: srv.id,
                    incarnation: srv.incarnation,
                    session,
                    endpoint: srv.endpoint.clone(),
                    ready: true,
                    draining: false,
                    failure_domain: String::new(),
                    storage_class: params.storage_class.as_storage_class().as_u8(),
                    replication_factor: params.rf,
                    capacity_ranges: 64,
                    hosted_ranges: 0,
                    supports_managed_failover: managed_wal.is_some(),
                    ranges: Vec::new(),
                })
                .await;
            server_listeners.push(listener);
            servers.push(srv);
            sessions.push(session);
        }

        if managed_wal.is_some() {
            while !managers
                .directory()
                .await
                .is_ok_and(|d| d.pending.len() == params.ranges)
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        } else {
            for idx in 0..params.ranges {
                let pid = (idx + 1) as u64;
                let owner = &servers[idx % params.servers];
                pm_exec(
                    &managers,
                    Change::Assign {
                        partition: PartitionId(pid),
                        expected_epoch: 0,
                        server_id: owner.id,
                        incarnation: owner.incarnation,
                    },
                )
                .await;
            }
        }

        let mut hosted_nodes = Vec::with_capacity(params.servers);
        for ((srv, session), listener) in servers.into_iter().zip(sessions).zip(server_listeners) {
            let host_cfg = HostConfig {
                server: srv.clone(),
                listen: srv.endpoint.clone(),
                replication_factor: params.rf,
                max_in_flight: params.wal_in_flight,
                keepalive_ms: 60_000,
                concurrency: 64,
                l0_flush_interval_secs: 300,
                storage_class: params.storage_class,
                failure_domain: String::new(),
                capacity_ranges: 0,
                receipt_ttl_ms: 0,
                slatedb: partition_server::SlateDbConfig::default(),
                db_cache: None,
            };
            let ps = Arc::new(PartitionServer::new(64).unwrap());

            let initial_dir = managers.directory().await.unwrap();
            let my_pids: Vec<u64> = initial_dir
                .pending
                .values()
                .filter(|p| p.assignment.server_id == srv.id)
                .map(|p| p.assignment.range.id.0)
                .collect();
            for pid in my_pids {
                let dir_snap = managers.directory().await.unwrap();
                let pending = dir_snap.pending[&pid].clone();
                pm_exec(
                    &managers,
                    Change::Claim {
                        partition: PartitionId(pid),
                        operation: pending.operation,
                        session,
                        incarnation: srv.incarnation,
                    },
                )
                .await;
                let managed = managed_wal.map(|_| ManagedOpen {
                    writer_token: pending.writer_token,
                    recovery_floor: dir_snap.recovery_floors.get(&pid).copied().unwrap_or(0),
                    pre_fenced: None,
                });
                let loaded = host_cfg
                    .load_managed(
                        &dir_snap.map,
                        pending.assignment.clone(),
                        BENCH_CLUSTER,
                        cluster_client.clone(),
                        managed,
                    )
                    .await
                    .unwrap();
                pm_exec(
                    &managers,
                    Change::Ready {
                        partition: PartitionId(pid),
                        epoch: pending.assignment.epoch,
                        server_id: srv.id,
                        incarnation: srv.incarnation,
                        session,
                        operation: pending.operation,
                        recovery: loaded.recovery.clone(),
                    },
                )
                .await;
                ps.activate(loaded, Instant::now() + GRANT * 120)
                    .await
                    .unwrap();
            }
            let listener_task = ps.listen(listener, auth.clone());
            hosted_nodes.push((srv, ps, listener_task));
        }

        let final_map = managers.directory().await.unwrap().map;
        let nodes = hosted_nodes
            .into_iter()
            .map(|(server, ps, listener_task)| {
                let client = PartitionClient::routed(
                    managers.clone(),
                    final_map.clone(),
                    Some((server.clone(), ps.clone())),
                    auth.clone(),
                    10_000,
                )
                .unwrap();
                HostedNode {
                    server,
                    ps,
                    listener_task,
                    client,
                }
            })
            .collect();

        Self {
            sm,
            ens,
            pm,
            nodes,
            _tmp: tmp,
        }
    }
}
