//! Dedicated MQTT interoperability & Model-Based Testing (MBT) integration test target.
//!
//! Kept `#[ignore]`d by default so `cargo test` stays fast and Python-free, while
//! `cargo clippy --workspace --all-targets` continues checking all test code and the
//! dedicated `mqtt-interop` CI job executes:
//!   `cargo test --locked --test mqtt_interop -- --ignored --nocapture`
//!
//! Covers:
//! 1. Unmodified upstream Eclipse Paho `client_test.py` (MQTT 3.1.1 — 11 tests) via the
//!    `tests/paho_mqtt_testing` git submodule.
//! 2. Unmodified upstream Eclipse Paho `client_test5.py` (MQTT 5.0 — 27 tests) via the
//!    `tests/paho_mqtt_testing` git submodule.
//! 3. Deterministic, seeded Rust Model-Based Testing (MBT) state-machine suites for both
//!    single-broker and 2-broker cluster topologies (MQTT 3.1.1 & 5.0).

mod support;

#[path = "mqtt_interop/mbt/mod.rs"]
mod mbt;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::security::{
    AclOperation, AclResource, AllowAnonymousAuthenticator, Authorizer, AuthzDecision,
    NoopAuditSink, Principal, SecurityServices,
};
use broker_kv::Managers;
use common::config::{
    ExtentNodeConfig, MetadataBackendKind, ObjectStorageConfig, PartitionManagerConfig, RaftConfig,
    RaftPeerConfig, StreamManagerConfig,
};
use common::types::StorageClass;
use extent_node::ExtentNode;
use partition_api::{
    PartitionId, PartitionKey, RangePartition, TableId,
    control::{Change, Command as PmCommand, PartitionSpec, Server},
};
use partition_manager::PartitionManager;
use partition_server::{HostConfig, HostedRange, OpenMode};
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use protocol_mqtt::retained::NS_NORMAL;
use serial_test::serial;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::process::Command;
use tokio::task::JoinHandle;
use uuid::Uuid;

const INTEROP_PS_RPC_KEY_ENV: &str = "LAKE_MQTT_INTEROP_PS_KEY";
const INTEROP_CLUSTER_ID: &str = "lake-stream-cluster";

fn ensure_interop_ps_rpc_key() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        if std::env::var(INTEROP_PS_RPC_KEY_ENV)
            .map(|v| v.len() >= 32)
            .unwrap_or(false)
        {
            return;
        }
        let key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        // SAFETY: initialized once under `OnceLock` at serial test startup before PS workers read it.
        unsafe {
            std::env::set_var(INTEROP_PS_RPC_KEY_ENV, key);
        }
    });
}

fn free_loopback_addr() -> String {
    free_loopback_addrs(1).pop().unwrap()
}

/// Bind `count` ephemeral loopback sockets simultaneously before dropping so the
/// kernel guarantees pairwise distinct ports (preventing port reuse across back-to-back calls).
fn free_loopback_addrs(count: usize) -> Vec<String> {
    let listeners: Vec<std::net::TcpListener> = (0..count)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port"))
        .collect();
    listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect()
}

/// Minimal test authorizer matching Eclipse Paho's `test_subscribe_failure` expectation:
/// denies `SUBSCRIBE` on exact filter `"test/nosubscribe"` while allowing all other
/// topics/filters (including `#` and `+/+` used by Paho's cleanup and wildcard tests).
#[derive(Debug, Clone, Copy, Default)]
struct PahoNoSubscribeAuthorizer;

#[async_trait::async_trait]
impl Authorizer for PahoNoSubscribeAuthorizer {
    fn is_allow_all(&self) -> bool {
        false
    }

    async fn authorize(
        &self,
        _principal: &Principal,
        op: AclOperation,
        resource: &AclResource,
    ) -> AuthzDecision {
        if op == AclOperation::Read
            && matches!(resource, AclResource::TopicFilter(f) if f == "test/nosubscribe")
        {
            AuthzDecision::Deny {
                reason: "test/nosubscribe is forbidden".into(),
            }
        } else {
            AuthzDecision::Allow
        }
    }
}

pub(crate) struct InteropBrokerNode {
    pub(crate) ctx: Arc<BrokerContext>,
    pub(crate) kafka: KafkaServer,
    pub(crate) mqtt: MqttServer,
}

impl InteropBrokerNode {
    pub(crate) fn mqtt_addr(&self) -> SocketAddr {
        self.mqtt.addr()
    }

    pub(crate) async fn stop(self) {
        self.mqtt.stop().await;
        self.kafka.stop().await;
        self.ctx.stop().await;
    }
}

pub(crate) struct InteropCluster {
    pub(crate) sm: StreamManager,
    pub(crate) ens: Vec<ExtentNode>,
    pub(crate) pm: Arc<PartitionManager>,
    pub(crate) pm_serve_task: JoinHandle<()>,
    pub(crate) brokers: Vec<InteropBrokerNode>,
    pub(crate) _tmp_dir: TempDir,
}

impl InteropCluster {
    pub(crate) async fn start(
        num_brokers: usize,
        configure: impl Fn(&mut BrokerConfig),
        security: Option<Arc<SecurityServices>>,
    ) -> Self {
        support::init_logging("warn");
        ensure_interop_ps_rpc_key();
        let tmp_dir = TempDir::new().expect("create interop tempdir");
        let extents_dir = tmp_dir.path().join("extents");
        let kv_dir = tmp_dir.path().join("kv");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&kv_dir).unwrap();

        let sm_cfg = StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            health_port: 0,
            controller_interval_ms: 1_000,
            // Production default. A 3s lease expires when the CI runner stalls
            // inside a debug-mode quorum append, and the checker then failover-
            // storms every stream while the Paho client is waiting for CONNACK.
            leadership_lease_duration_secs: 10,
            ..Default::default()
        };
        let mysql_url = sm_cfg.mysql_url();
        let meta = support::clean_database(&mysql_url).await;

        let sm = StreamManager::start(sm_cfg).await;
        let sm_addr = sm.addr().to_string();
        let _leader = support::poll_leader(&meta, Duration::from_secs(10)).await;

        let extents_url = url::Url::from_directory_path(&extents_dir)
            .unwrap()
            .to_string();
        let mut ens = Vec::new();
        for idx in 1..=2 {
            let en = ExtentNode::start(ExtentNodeConfig {
                node_id: format!("en-mqtt-interop-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                // StreamManager treats a node as dead after 1.5× this interval.
                // 500ms (750ms expiry) false-fails both extent nodes on a loaded
                // GitHub runner; the resulting failover stalls MQTT CONNACK past
                // the Paho client's read deadline. Match the production default.
                heartbeat_interval_ms: 5_000,
                flush_interval_secs: 600,
                object_storage: ObjectStorageConfig {
                    object_store_url: extents_url.clone(),
                    s3_namespace: "mqtt-interop".into(),
                    ..Default::default()
                },
                journal_path: tmp_dir
                    .path()
                    .join(format!("journal-{idx}"))
                    .to_string_lossy()
                    .into_owned(),
                journal_size_bytes: 32 * 1024 * 1024,
                journal_io_depth: 16,
                journal_direct_io: false,
                ..Default::default()
            })
            .await;
            ens.push(en);
        }
        support::poll_alive_nodes(&meta, ens.len(), Duration::from_secs(10)).await;

        let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pm_addr = pm_listener.local_addr().unwrap().to_string();
        let pm_raft_addr = free_loopback_addr();
        let pm = Arc::new(
            PartitionManager::start(PartitionManagerConfig {
                listen: pm_addr.clone(),
                cluster: INTEROP_CLUSTER_ID.into(),
                metadata_backend: MetadataBackendKind::Raft,
                raft_bootstrap: true,
                raft: RaftConfig {
                    raft_node_id: 1,
                    raft_data_dir: tmp_dir.path().join("pm").to_string_lossy().into_owned(),
                    raft_peers: vec![RaftPeerConfig {
                        node_id: 1,
                        raft_addr: pm_raft_addr,
                        rpc_addr: String::new(),
                    }],
                    ..Default::default()
                },
                ..Default::default()
            })
            .await
            .expect("start interop PM"),
        );
        let pm_serve_task = {
            let pm_c = pm.clone();
            tokio::spawn(async move {
                let _ = partition_manager::serve(pm_listener, pm_c).await;
            })
        };
        let pm_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while pm.view().await.is_err() {
            assert!(
                tokio::time::Instant::now() < pm_deadline,
                "interop PM Raft leader election timed out"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let pm_exec = |change: Change| {
            let pm = pm.clone();
            async move {
                let view = pm.view().await.unwrap();
                let res = pm
                    .execute(PmCommand {
                        term: view.term,
                        request: Uuid::new_v4(),
                        expected_revision: view.catalog.map.revision,
                        change,
                    })
                    .await
                    .unwrap();
                assert!(res.is_ok(), "interop PM command rejected: {res:?}");
            }
        };

        let table = TableId(1);
        let spec = |id: u64, lower: Option<PartitionKey>, upper: Option<PartitionKey>| {
            let dir = kv_dir.join(format!("range-{id}"));
            std::fs::create_dir_all(&dir).unwrap();
            PartitionSpec {
                range: RangePartition {
                    id: PartitionId(id),
                    table,
                    lower,
                    upper,
                },
                generation: Uuid::new_v4(),
                binding: url::Url::from_directory_path(&dir).unwrap().to_string(),
                managed_failover: true,
            }
        };
        pm_exec(Change::Bootstrap {
            table,
            partitions: vec![
                spec(1, None, Some(PartitionKey::new(NS_NORMAL, "m"))),
                spec(2, Some(PartitionKey::new(NS_NORMAL, "m")), None),
            ],
        })
        .await;

        let endpoints = free_loopback_addrs(num_brokers);
        let mut servers = Vec::with_capacity(num_brokers);
        for (idx, endpoint) in (1..=num_brokers).zip(endpoints) {
            let srv = Server {
                id: idx as u64,
                incarnation: Uuid::new_v4(),
                endpoint,
            };
            pm_exec(Change::Register(srv.clone())).await;
            servers.push(srv);
        }
        let assignments: Vec<(u64, usize)> = if num_brokers >= 2 {
            vec![(1, 0), (2, 1)]
        } else {
            vec![(1, 0), (2, 0)]
        };
        for &(pid, b_idx) in &assignments {
            let srv = &servers[b_idx];
            pm_exec(Change::Assign {
                partition: PartitionId(pid),
                expected_epoch: 0,
                server_id: srv.id,
                incarnation: srv.incarnation,
            })
            .await;
        }

        let mut brokers = Vec::with_capacity(num_brokers);
        for (idx, ps_srv) in servers.iter().enumerate() {
            let kafka_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ports = BoundBrokerPorts {
                kafka_port: kafka_listener.local_addr().unwrap().port(),
                mqtt_port: mqtt_listener.local_addr().unwrap().port(),
                mesh_port: 0,
            };
            let hosted_ids: Vec<HostedRange> = assignments
                .iter()
                .filter(|&&(_, b_idx)| b_idx == idx)
                .map(|&(pid, _)| HostedRange {
                    id: pid,
                    mode: OpenMode::Create,
                })
                .collect();
            let srv = ps_srv.clone();
            let mut cfg = BrokerConfig {
                broker_id: (idx + 1) as i32,
                cluster_id: INTEROP_CLUSTER_ID.into(),
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: ports.kafka_port,
                mqtt_port: ports.mqtt_port,
                mesh_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 1_000,
                broker_ttl_ms: 10_000,
                default_replication_factor: 2,
                default_storage_class: StorageClass::Memory.as_u8(),
                atg_generalize_thresholds: vec![100, 10],
                partition: Some(PartitionConfig {
                    managers: Managers {
                        cluster: INTEROP_CLUSTER_ID.into(),
                        endpoints: vec![pm_addr.clone()],
                    },
                    rpc_key_env: INTEROP_PS_RPC_KEY_ENV.into(),
                    timeout_ms: 5_000,
                    host: Some(HostConfig {
                        listen: srv.endpoint.clone(),
                        server: srv,
                        partitions: hosted_ids,
                        replication_factor: 2,
                        max_in_flight: 1,
                        keepalive_ms: 5_000,
                        concurrency: 8,
                        l0_flush_interval_secs: 300,
                        storage_class: Default::default(),
                        failure_domain: String::new(),
                        capacity_ranges: 0,
                    }),
                }),
                ..Default::default()
            };
            configure(&mut cfg);
            let ctx = BrokerContext::start_with_options(
                cfg,
                ports,
                broker_core::BrokerStartOptions {
                    security: security.clone(),
                },
            )
            .await
            .expect("start BrokerContext");
            let kafka = KafkaServer::start_with_context(kafka_listener, ctx.clone())
                .expect("start KafkaServer");
            let mqtt = MqttServer::start_with_context(mqtt_listener, ctx.clone())
                .await
                .expect("start MqttServer");
            brokers.push(InteropBrokerNode { ctx, kafka, mqtt });
        }

        for b in &brokers {
            let _ = b.ctx.registry.refresh_now().await;
        }

        Self {
            sm,
            ens,
            pm,
            pm_serve_task,
            brokers,
            _tmp_dir: tmp_dir,
        }
    }

    pub(crate) fn broker(&self, idx: usize) -> &InteropBrokerNode {
        &self.brokers[idx]
    }

    pub(crate) async fn stop(mut self) {
        for b in self.brokers.drain(..) {
            b.stop().await;
        }
        self.pm_serve_task.abort();
        let _ = self.pm.stop().await;
        for en in self.ens.drain(..) {
            en.stop().await;
        }
        self.sm.stop().await;
    }
}

fn paho_security() -> Arc<SecurityServices> {
    Arc::new(SecurityServices {
        authenticator: Arc::new(AllowAnonymousAuthenticator::new(true)),
        enhanced_authenticator: None,
        authorizer: Arc::new(PahoNoSubscribeAuthorizer),
        audit: Arc::new(NoopAuditSink),
    })
}

async fn run_paho_python_suite(suite: &str, mqtt_addr: SocketAddr) {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let submodule_check = manifest_dir
        .join("tests")
        .join("paho_mqtt_testing")
        .join("interoperability")
        .join("client_test5.py");
    assert!(
        submodule_check.is_file(),
        "Eclipse Paho test submodule not initialized at {}. \
         Run `git submodule update --init tests/paho_mqtt_testing`.",
        submodule_check.display()
    );

    let runner = manifest_dir
        .join("tests")
        .join("mqtt_interop")
        .join("run_paho_interop.py");
    assert!(runner.is_file(), "missing Paho runner {}", runner.display());

    println!("--- Paho {suite} starting ---");
    let mut child = Command::new("python3")
        .arg("-u")
        .arg("-B")
        .arg(&runner)
        .arg("--host")
        .arg(mqtt_addr.ip().to_string())
        .arg("--port")
        .arg(mqtt_addr.port().to_string())
        .arg("--suite")
        .arg(suite)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .expect("failed to spawn python3 for Paho interop suite");

    let suite_timeout = Duration::from_secs(300);
    let status = match tokio::time::timeout(suite_timeout, child.wait()).await {
        Ok(res) => res.expect("failed waiting for Paho interop python3 process"),
        Err(_) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            panic!(
                "Eclipse Paho `{suite}` interoperability suite timed out after {}s",
                suite_timeout.as_secs()
            );
        }
    };

    assert!(
        status.success(),
        "Eclipse Paho `{suite}` interoperability suite failed with status {status:?}",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[ignore = "runs external Python Eclipse Paho MQTT 3.1.1 suite (~45s); invoke via `cargo test --test mqtt_interop -- --ignored --nocapture`"]
async fn paho_mqtt_v311_conformance() {
    let cluster = InteropCluster::start(
        1,
        |cfg| {
            cfg.mqtt_default_receive_maximum = 20;
            cfg.mqtt_max_packet_bytes = 16_384;
            cfg.mqtt_server_keep_alive_secs = Some(60);
        },
        Some(paho_security()),
    )
    .await;

    run_paho_python_suite("v311", cluster.broker(0).mqtt_addr()).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[ignore = "runs external Python Eclipse Paho MQTT 5.0 suite (~90s); invoke via `cargo test --test mqtt_interop -- --ignored --nocapture`"]
async fn paho_mqtt_v5_conformance() {
    let cluster = InteropCluster::start(
        1,
        |cfg| {
            cfg.mqtt_default_receive_maximum = 20;
            cfg.mqtt_max_packet_bytes = 16_384;
            cfg.mqtt_server_keep_alive_secs = Some(60);
        },
        Some(paho_security()),
    )
    .await;

    run_paho_python_suite("v5", cluster.broker(0).mqtt_addr()).await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[ignore = "runs seeded Rust MQTT 3.1.1 & 5.0 Model-Based Testing suite; invoke via `cargo test --test mqtt_interop -- --ignored --nocapture`"]
async fn rust_mbt_single_broker_v311_and_v5() {
    mbt::run_single_broker_suite().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
#[ignore = "runs seeded Rust MQTT 3.1.1 & 5.0 multi-broker Model-Based Testing suite; invoke via `cargo test --test mqtt_interop -- --ignored --nocapture`"]
async fn rust_mbt_multi_broker_cluster() {
    mbt::run_multi_broker_suite().await;
}
