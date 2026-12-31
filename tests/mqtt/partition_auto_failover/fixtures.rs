use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::{BrokerContext, BrokerStartOptions};
use broker_kv::Managers;
use client::StreamClient;
use common::config::{
    ExtentNodeConfig, FailoverConfig, MetadataBackendKind, ObjectStorageConfig,
    PartitionManagerConfig, PartitionTableConfig, RaftConfig, RaftPeerConfig, StreamManagerConfig,
};
use common::types::{NodeState, StorageClass};
use extent_node::ExtentNode;
use partition_api::control::Server;
use partition_manager::PartitionManager;
use partition_server::{HostConfig, HostedRange, WalStorageClass};
use stream_manager::StreamManager;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use url::Url;

use crate::helpers::{TEST_CLUSTER_ID, TEST_PS_RPC_KEY_ENV};

pub(super) fn failover_config() -> FailoverConfig {
    FailoverConfig {
        enabled: true,
        reconcile_interval_ms: 100,
        heartbeat_timeout_ms: 1_200,
        grant_expiry_wait_ms: 5_200,
        max_concurrent_recoveries: 2,
        retry_backoff_ms: 300,
    }
}

pub(super) async fn start_isolated_raft_sm(tmp: &Path) -> (StreamManager, String) {
    let raft_dir = tmp.join("sm-raft");
    fs::create_dir_all(&raft_dir).unwrap();
    let config = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 300,
        metadata_backend: MetadataBackendKind::Raft,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_port: 0,
            raft_data_dir: raft_dir.to_string_lossy().into_owned(),
            raft_peers: vec![],
            ..Default::default()
        },
        ..Default::default()
    };
    let sm = StreamManager::start(config).await;
    let addr = sm.addr().to_string();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(sc) =
            StreamClient::connect(&addr, Duration::from_secs(1), Duration::from_secs(2)).await
            && sc.describe_node(None).await.is_ok()
        {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    (sm, addr)
}

pub(super) async fn wait_en_alive(sm_addr: &str, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Ok(sc) =
            StreamClient::connect(sm_addr, Duration::from_secs(1), Duration::from_secs(2)).await
            && let Ok(nodes) = sc.describe_node(None).await
            && nodes.iter().filter(|n| n.state == NodeState::Alive).count() >= count
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "ExtentNodes did not become Alive on SM"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

pub(super) async fn start_en_pair(
    tmp: &Path,
    sm_addr: &str,
    prefix: &str,
    use_journal: bool,
) -> (ExtentNode, ExtentNode) {
    let extents_dir = tmp.join("extents");
    fs::create_dir_all(&extents_dir).unwrap();
    let extents_url = Url::from_directory_path(&extents_dir).unwrap().to_string();
    let make_cfg = |idx: usize| ExtentNodeConfig {
        node_id: format!("en-{prefix}-{idx}"),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms: 500,
        flush_interval_secs: 600,
        object_storage: ObjectStorageConfig {
            object_store_url: extents_url.clone(),
            s3_namespace: prefix.into(),
            ..Default::default()
        },
        journal_path: if use_journal {
            tmp.join(format!("journal-{idx}"))
                .to_string_lossy()
                .into_owned()
        } else {
            String::new()
        },
        journal_size_bytes: 32 * 1024 * 1024,
        journal_io_depth: 16,
        journal_direct_io: false,
        ..ExtentNodeConfig::default()
    };
    let en1 = ExtentNode::start(make_cfg(1)).await;
    let en2 = ExtentNode::start(make_cfg(2)).await;
    wait_en_alive(sm_addr, 2).await;
    (en1, en2)
}

pub(super) async fn start_failover_pm(
    tmp: &Path,
    failover: FailoverConfig,
    tables: Vec<PartitionTableConfig>,
) -> (Arc<PartitionManager>, String, JoinHandle<()>) {
    let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pm_addr = pm_listener.local_addr().unwrap().to_string();
    let config = PartitionManagerConfig {
        listen: pm_addr.clone(),
        cluster: TEST_CLUSTER_ID.into(),
        metadata_backend: MetadataBackendKind::Raft,
        raft_bootstrap: true,
        raft: RaftConfig {
            raft_node_id: 1,
            raft_data_dir: tmp.join("pm-raft").to_string_lossy().into_owned(),
            raft_peers: vec![RaftPeerConfig {
                node_id: 1,
                raft_addr: "127.0.0.1:0".into(),
                rpc_addr: String::new(),
            }],
            ..Default::default()
        },
        failover,
        tables,
        ..Default::default()
    };
    let pm = Arc::new(PartitionManager::start(config).await.unwrap());
    let pm_task = {
        let pm_c = pm.clone();
        tokio::spawn(async move {
            let _ = partition_manager::serve(pm_listener, pm_c).await;
        })
    };
    while pm.view().await.is_err() {
        sleep(Duration::from_millis(50)).await;
    }
    (pm, pm_addr, pm_task)
}

pub(super) struct PsBrokerConfig<'a> {
    pub(super) broker_id: i32,
    pub(super) srv: Server,
    pub(super) ps_listener: TcpListener,
    pub(super) partitions: Vec<HostedRange>,
    pub(super) sm_addr: &'a str,
    pub(super) pm_addr: &'a str,
    pub(super) wal_class: WalStorageClass,
    pub(super) domain: &'a str,
}

pub(super) async fn start_ps_broker(cfg: PsBrokerConfig<'_>) -> Arc<BrokerContext> {
    let PsBrokerConfig {
        broker_id,
        srv,
        ps_listener,
        partitions,
        sm_addr,
        pm_addr,
        wal_class,
        domain,
    } = cfg;
    let listen = ps_listener.local_addr().unwrap().to_string();
    let config = BrokerConfig {
        broker_id,
        cluster_id: TEST_CLUSTER_ID.into(),
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        mqtt_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        default_replication_factor: 2,
        default_storage_class: StorageClass::JournalS3.as_u8(),
        partition: Some(PartitionConfig {
            managers: Managers {
                cluster: TEST_CLUSTER_ID.into(),
                endpoints: vec![pm_addr.to_string()],
            },
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            timeout_ms: 5_000,
            host: Some(HostConfig {
                server: srv,
                listen,
                partitions,
                replication_factor: 2,
                max_in_flight: 1,
                keepalive_ms: 2_000,
                concurrency: 8,
                l0_flush_interval_secs: 0,
                storage_class: wal_class,
                failure_domain: domain.to_string(),
                capacity_ranges: 8,
                receipt_ttl_ms: 0,
            }),
        }),
        ..Default::default()
    };
    let ports = BoundBrokerPorts {
        kafka_port: 0,
        mqtt_port: 0,
        mesh_port: 0,
    };
    let options = BrokerStartOptions {
        security: None,
        ps_listener: Some(ps_listener),
    };
    BrokerContext::start_with_options(config, ports, options)
        .await
        .unwrap()
}
