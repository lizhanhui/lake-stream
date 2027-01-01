use std::sync::Arc;
use std::time::{Duration, Instant};

use client::ClusterClient;
use common::config::{
    ExtentNodeConfig, FailoverConfig, MetadataBackendKind, ObjectStorageConfig, PartitionBound,
    PartitionManagerConfig, PartitionRangeConfig, PartitionTableConfig, PartitionWalClass,
    RaftConfig, RaftPeerConfig, StreamManagerConfig,
};
use extent_node::ExtentNode;
use partition_client::{
    Managers, PartitionClient, PartitionId, PartitionKey, RangePartition,
    control::{Change, Command, PartitionSpec, PsHeartbeat, Server},
    rpc::Auth,
};
use partition_manager::PartitionManager;
use partition_server::{GRANT, HostConfig, ManagedOpen, PartitionServer, WalStorageClass};
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::{BENCH_CLUSTER, BenchParams, NS, TABLE, range_prefix};

pub(super) struct HostedNode {
    pub(super) server: Server,
    pub(super) ps: Arc<PartitionServer>,
    pub(super) listener_task: JoinHandle<()>,
    pub(super) client: PartitionClient,
}

pub(super) struct BenchCluster {
    pub(super) sm: StreamManager,
    pub(super) ens: Vec<ExtentNode>,
    pub(super) pm: Arc<PartitionManager>,
    pub(super) pm_task: JoinHandle<()>,
    pub(super) nodes: Vec<HostedNode>,
    pub(super) _tmp: TempDir,
}

async fn pm_exec(pm: &PartitionManager, change: Change) {
    let view = pm.view().await.expect("pm view");
    let res = pm
        .execute(Command {
            term: view.term,
            request: Uuid::new_v4(),
            expected_revision: view.catalog.map.revision,
            change,
        })
        .await
        .expect("pm execute");
    assert!(res.is_ok(), "PM command rejected: {res:?}");
}

impl BenchCluster {
    pub(super) async fn start(params: &BenchParams) -> Self {
        let tmp = TempDir::new().expect("create bench tempdir");
        let extents_dir = tmp.path().join("extents");
        let kv_dir = tmp.path().join("kv");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&kv_dir).unwrap();

        let sm = StreamManager::start(StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            advertise_ip: "127.0.0.1".into(),
            port: 0,
            health_port: 0,
            controller_interval_ms: 500,
            leadership_lease_duration_secs: 10,
            metadata_backend: MetadataBackendKind::Raft,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_port: 0,
                raft_data_dir: tmp.path().join("sm-raft").to_string_lossy().into_owned(),
                raft_peers: vec![],
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
        let sm_addr = sm.addr().to_string();

        let sm_meta = sm.metadata_store();
        let deadline = Instant::now() + Duration::from_secs(15);
        while !matches!(sm_meta.get_leader().await, Ok(Some(_))) {
            assert!(
                Instant::now() < deadline,
                "SM Raft leader election timed out"
            );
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
        while sm_meta
            .get_alive_nodes()
            .await
            .map(|n| n.len())
            .unwrap_or(0)
            < params.rf as usize
        {
            assert!(Instant::now() < deadline, "ExtentNodes failed to register");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pm_addr = pm_listener.local_addr().unwrap().to_string();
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
        let pm = Arc::new(
            PartitionManager::start(PartitionManagerConfig {
                listen: pm_addr.clone(),
                cluster: BENCH_CLUSTER.into(),
                metadata_backend: MetadataBackendKind::Raft,
                raft_bootstrap: true,
                raft: RaftConfig {
                    raft_node_id: 1,
                    raft_data_dir: tmp.path().join("pm-raft").to_string_lossy().into_owned(),
                    raft_peers: vec![RaftPeerConfig {
                        node_id: 1,
                        raft_addr: "127.0.0.1:0".into(),
                        rpc_addr: String::new(),
                    }],
                    ..Default::default()
                },
                failover: FailoverConfig {
                    enabled: managed_wal.is_some(),
                    reconcile_interval_ms: 100,
                    ..Default::default()
                },
                tables,
                ..Default::default()
            })
            .await
            .unwrap(),
        );
        let pm_task = {
            let pm_c = pm.clone();
            tokio::spawn(async move {
                let _ = partition_manager::serve(pm_listener, pm_c).await;
            })
        };
        while pm.view().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        if managed_wal.is_some() {
            while !pm
                .view()
                .await
                .is_ok_and(|v| v.catalog.map.tables.contains_key(&TABLE.0))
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
                &pm,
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
        let managers = Managers {
            cluster: BENCH_CLUSTER.into(),
            endpoints: vec![pm_addr.clone()],
        };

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
            while !pm
                .view()
                .await
                .is_ok_and(|v| v.catalog.pending.len() == params.ranges)
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        } else {
            for idx in 0..params.ranges {
                let pid = (idx + 1) as u64;
                let owner = &servers[idx % params.servers];
                pm_exec(
                    &pm,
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
                    &pm,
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
                    &pm,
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
            pm_task,
            nodes,
            _tmp: tmp,
        }
    }
}
