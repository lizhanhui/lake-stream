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
use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::security::{
    AclOperation, AclResource, AllowAnonymousAuthenticator, Authorizer, AuthzDecision,
    NoopAuditSink, Principal, SecurityServices,
};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::StorageClass;
use extent_node::ExtentNode;
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::net::TcpListener;
use tokio::process::Command;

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
    pub(crate) brokers: Vec<InteropBrokerNode>,
}

impl InteropCluster {
    pub(crate) async fn start(
        num_brokers: usize,
        configure: impl Fn(&mut BrokerConfig),
        security: Option<Arc<SecurityServices>>,
    ) -> Self {
        support::init_logging("warn");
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
                ..Default::default()
            })
            .await;
            ens.push(en);
        }
        support::poll_alive_nodes(&meta, ens.len(), Duration::from_secs(10)).await;

        let mut brokers = Vec::with_capacity(num_brokers);
        for idx in 1..=num_brokers {
            let kafka_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ports = BoundBrokerPorts {
                kafka_port: kafka_listener.local_addr().unwrap().port(),
                mqtt_port: mqtt_listener.local_addr().unwrap().port(),
                mesh_port: 0,
            };
            let mut cfg = BrokerConfig {
                broker_id: idx as i32,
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
                default_storage_class: StorageClass::Memory.as_u8(), // Memory for fast hermetic tests
                atg_generalize_thresholds: vec![100, 10],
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

        Self { sm, ens, brokers }
    }

    pub(crate) fn broker(&self, idx: usize) -> &InteropBrokerNode {
        &self.brokers[idx]
    }

    pub(crate) async fn stop(mut self) {
        for b in self.brokers.drain(..) {
            b.stop().await;
        }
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
