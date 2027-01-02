#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_core::{BrokerContext, BrokerStartOptions};
use bytes::Bytes;
use common::config::{
    ExtentNodeConfig, FailoverConfig, ObjectStorageConfig, PartitionBound, PartitionRangeConfig,
    PartitionTableConfig, PartitionWalClass,
};
use common::types::StorageClass;
use extent_node::ExtentNode;
use partition_api::{
    PartitionId,
    control::{Change, Server},
};
use partition_client::Managers;
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    ConnectPacket, MqttFrameReader, Packet, ProtocolVersion, QoS, WillMessage, write_packet,
};
use protocol_mqtt::retained::NS_NORMAL;
use protocol_mqtt::will::{NS_WILL, WillPair, WillStep, WorkState};
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use crate::support;

#[path = "../support/kafka_wire.rs"]
mod kafka_wire;
pub(crate) use kafka_wire::{RawKafkaClient, encode_kafka_batch};

pub(crate) const TEST_PS_RPC_KEY_ENV: &str = "LAKE_MQTT_TEST_PS_KEY";
pub(crate) const TEST_CLUSTER_ID: &str = "lake-stream-cluster";

pub(crate) fn ensure_test_ps_rpc_key() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        if std::env::var(TEST_PS_RPC_KEY_ENV)
            .map(|v| v.len() >= 32)
            .unwrap_or(false)
        {
            return;
        }
        let key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        // SAFETY: initialized once under `OnceLock` at serial test startup before PS workers read it.
        unsafe {
            std::env::set_var(TEST_PS_RPC_KEY_ENV, key);
        }
    });
}

pub(crate) struct UnifiedBrokerNode {
    pub(crate) ctx: Arc<BrokerContext>,
    pub(crate) kafka: KafkaServer,
    pub(crate) mqtt: MqttServer,
}

impl UnifiedBrokerNode {
    pub(crate) fn kafka_addr(&self) -> SocketAddr {
        self.kafka.addr()
    }

    pub(crate) fn mqtt_addr(&self) -> SocketAddr {
        self.mqtt.addr()
    }

    pub(crate) async fn armed_will(&self, client_id: &str) -> Uuid {
        let store = self.mqtt.state_store();
        let lease = store.load_session(client_id).await.unwrap().unwrap();
        assert!(lease.connected);
        let id = lease
            .active_will_id
            .expect("CONNACK requires a Will reference");
        let work = store.load_will_work(client_id, id).await.unwrap().unwrap();
        assert_eq!(work.client_id, client_id);
        assert_eq!(work.session_epoch, Some(lease.session_epoch));
        assert_eq!(work.state, WorkState::Armed);
        id
    }

    pub(crate) async fn wait_will_step(
        &self,
        client_id: &str,
        id: Uuid,
        step: WillStep,
    ) -> WillPair {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let pair = self
                    .mqtt
                    .will_store()
                    .load(client_id, id)
                    .await
                    .unwrap()
                    .unwrap();
                if pair.progress.step == step {
                    return pair;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Will {id} did not reach {step:?}"))
    }

    /// SQL removal is the last boundary. Check for orphan rows independently so
    /// a missing work record cannot disguise incomplete KV cleanup.
    pub(crate) async fn wait_will_removed(&self, client_id: &str, id: Uuid) {
        let store = self.mqtt.state_store();
        tokio::time::timeout(Duration::from_secs(20), async {
            while store.load_will_work(client_id, id).await.unwrap().is_some() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Will {id} not cleaned up"));
        assert!(
            self.mqtt
                .will_store()
                .load(client_id, id)
                .await
                .unwrap()
                .is_none()
        );
        assert_ne!(
            store
                .load_session(client_id)
                .await
                .unwrap()
                .and_then(|s| s.active_will_id),
            Some(id)
        );
    }

    pub(crate) async fn stop(self) {
        self.mqtt.stop().await;
        self.kafka.stop().await;
        self.ctx.stop().await;
    }
}

pub(crate) struct UnifiedTestCluster {
    pub(crate) sm: support::DisposableSm,
    pub(crate) ens: Vec<ExtentNode>,
    pub(crate) pm: Managers,
    pub(crate) pm_handle: Option<support::DisposablePm>,
    pub(crate) pm_addr: String,
    pub(crate) pm_lifecycle_addr: String,
    pub(crate) ps_servers: Vec<Server>,
    pub(crate) brokers: Vec<Option<UnifiedBrokerNode>>,
    pub(crate) sm_addr: String,
    pub(crate) tmp_dir: TempDir,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TestKv {
    Routed,
    SplitWills,
    /// Broker 2 cannot admit retained messages but must recover them for peers.
    RetainDisabledPeer,
}

impl UnifiedTestCluster {
    pub(crate) async fn start(num_brokers: usize, atg_thresholds: Vec<u32>) -> Self {
        Self::start_with_options(num_brokers, atg_thresholds, None).await
    }

    pub(crate) async fn start_with_security(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Arc<broker_core::security::SecurityServices>,
    ) -> Self {
        Self::start_with_options(num_brokers, atg_thresholds, Some(security)).await
    }

    pub(crate) async fn start_with_options(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Option<Arc<broker_core::security::SecurityServices>>,
    ) -> Self {
        Self::start_with_kv(num_brokers, atg_thresholds, security, TestKv::Routed).await
    }

    pub(crate) async fn start_with_ttl(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        broker_ttl_ms: u64,
    ) -> Self {
        Self::start_with_kv_and_ttl(
            num_brokers,
            atg_thresholds,
            None,
            TestKv::Routed,
            broker_ttl_ms,
        )
        .await
    }

    pub(crate) async fn start_with_kv(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Option<Arc<broker_core::security::SecurityServices>>,
        kv: TestKv,
    ) -> Self {
        Self::start_with_kv_and_ttl(num_brokers, atg_thresholds, security, kv, 3_500).await
    }

    async fn start_with_kv_and_ttl(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Option<Arc<broker_core::security::SecurityServices>>,
        kv: TestKv,
        broker_ttl_ms: u64,
    ) -> Self {
        assert!(!matches!(kv, TestKv::SplitWills | TestKv::RetainDisabledPeer) || num_brokers >= 2);
        support::init_logging("warn");
        ensure_test_ps_rpc_key();
        let tmp_dir = TempDir::new().expect("create test tempdir");
        let extents_dir = tmp_dir.path().join("extents");
        let kv_dir = tmp_dir.path().join("kv");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&kv_dir).unwrap();

        let sm = support::DisposableSm::start().await;
        let sm_addr = sm.addr().to_string();

        let extents_url = url::Url::from_directory_path(&extents_dir)
            .unwrap()
            .to_string();
        let mut ens = Vec::new();
        for idx in 1..=2 {
            let en = ExtentNode::start(ExtentNodeConfig {
                node_id: format!("en-mqtt-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
                replication_timeout_ms: 3_000,
                flush_interval_secs: 600,
                object_storage: ObjectStorageConfig {
                    object_store_url: extents_url.clone(),
                    s3_namespace: "mqtt-test".into(),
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
        sm.wait_alive_nodes(ens.len(), Duration::from_secs(10))
            .await;

        // Every UnifiedTestCluster (single- and multi-broker) exercises PM-owned
        // managed table layout creation (`BootstrapManaged` + `map.profiles`) and
        // automatic placement across auto-enrolled broker PSs.
        let mut ranges = if num_brokers >= 2 {
            let factory = PartitionBound {
                namespace: NS_NORMAL,
                key: b"factory/".to_vec(),
            };
            let ret = PartitionBound {
                namespace: NS_NORMAL,
                key: b"ret/".to_vec(),
            };
            vec![
                PartitionRangeConfig {
                    id: 1,
                    lower: None,
                    upper: Some(factory.clone()),
                },
                PartitionRangeConfig {
                    id: 2,
                    lower: Some(factory),
                    upper: Some(ret.clone()),
                },
                PartitionRangeConfig {
                    id: 3,
                    lower: Some(ret),
                    upper: None,
                },
            ]
        } else {
            let split = PartitionBound {
                namespace: NS_NORMAL,
                key: b"m".to_vec(),
            };
            vec![
                PartitionRangeConfig {
                    id: 1,
                    lower: None,
                    upper: Some(split.clone()),
                },
                PartitionRangeConfig {
                    id: 2,
                    lower: Some(split),
                    upper: None,
                },
            ]
        };
        if kv == TestKv::SplitWills {
            // NS_WILL keys carry a 2-byte lowercase hex bucket prefix ("00".."ff"), so "8" splits 50/50.
            let split = PartitionBound {
                namespace: NS_WILL,
                key: b"8".to_vec(),
            };
            ranges.last_mut().unwrap().upper = Some(split.clone());
            ranges.push(PartitionRangeConfig {
                id: 4,
                lower: Some(split),
                upper: None,
            });
        }
        let routes_dir = tmp_dir.path().join("mqtt-routes-kv");
        std::fs::create_dir_all(&routes_dir).expect("create mqtt-routes-kv dir");
        let expected_ranges = ranges.len();
        let managed_tables = vec![
            PartitionTableConfig {
                id: 1,
                base_url: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
                storage_class: PartitionWalClass::JournalS3,
                replication_factor: 2,
                ranges,
            },
            PartitionTableConfig {
                id: 2,
                base_url: url::Url::from_directory_path(&routes_dir)
                    .unwrap()
                    .to_string(),
                storage_class: PartitionWalClass::JournalS3,
                replication_factor: 2,
                ranges: vec![PartitionRangeConfig {
                    id: 100,
                    lower: None,
                    upper: None,
                }],
            },
        ];
        let failover = FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 1_500,
            grant_expiry_wait_ms: 5_500,
            ..Default::default()
        };
        let pm_handle = support::DisposablePm::start_with_offload(
            TEST_CLUSTER_ID,
            failover,
            managed_tables,
            broker_ttl_ms,
            &atg_thresholds,
            2,
        )
        .await;
        let pm = pm_handle.managers.clone();
        let pm_addr = pm_handle.addr.clone();
        let pm_lifecycle_addr = pm_handle.lifecycle_addr.clone();

        let mut contexts = Vec::with_capacity(num_brokers);
        let mut ps_servers = Vec::with_capacity(num_brokers);
        for idx in 0..num_brokers {
            let ps_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let kafka_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ports = BoundBrokerPorts {
                kafka_port: kafka_listener.local_addr().unwrap().port(),
                mqtt_port: mqtt_listener.local_addr().unwrap().port(),
                mesh_port: 0,
            };
            let cfg = BrokerConfig {
                broker_id: (idx + 1) as i32,
                cluster_id: TEST_CLUSTER_ID.into(),
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: ports.kafka_port,
                mqtt_port: ports.mqtt_port,
                mqtt_retain_available: kv != TestKv::RetainDisabledPeer || idx != 1,
                mesh_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 400,
                default_replication_factor: 2,
                default_storage_class: StorageClass::Memory.as_u8(),
                partition: PartitionConfig {
                    manager_addrs: vec![pm_addr.clone()],
                    lifecycle_manager_addrs: vec![pm_lifecycle_addr.clone()],
                    rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                    timeout_ms: 5_000,
                    replication_factor: 2,
                    max_in_flight: 1,
                    keepalive_ms: 5_000,
                    concurrency: 64,
                    l0_flush_interval_secs: 300,
                    ..Default::default()
                },
                ..Default::default()
            };
            let options = BrokerStartOptions {
                security: security.clone(),
                ps_listener: Some(ps_listener),
            };
            let ctx = BrokerContext::start_with_options(cfg, ports, options)
                .await
                .expect("start BrokerContext");
            ps_servers.push(ctx.partition_identity().clone());
            contexts.push((ctx, kafka_listener, mqtt_listener));
        }

        // Wait for PM automatic placement and local serving-grant activation across all ranges.
        pm_handle.wait_table_routes(1, expected_ranges).await;
        pm_handle.wait_table_routes(2, 1).await;
        let expected_total = expected_ranges + 1;
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let total: usize = contexts
                    .iter()
                    .map(|(c, _, _)| c.hosted_status().len())
                    .sum();
                if total == expected_total {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("brokers did not activate initial PM-placed serving grants");

        let mut brokers = Vec::with_capacity(num_brokers);
        for (ctx, kafka_listener, mqtt_listener) in contexts {
            let kafka = KafkaServer::start_with_context(kafka_listener, ctx.clone())
                .expect("start KafkaServer");
            let mqtt = MqttServer::start_with_context(mqtt_listener, ctx.clone())
                .await
                .expect("start MqttServer");
            brokers.push(Some(UnifiedBrokerNode { ctx, kafka, mqtt }));
        }

        // Refresh topology across all pods so BrokerMesh sees every peer's mesh_port immediately,
        // and wait for async MQTT route hydration to open admission.
        for b in brokers.iter().flatten() {
            let _ = b.ctx.registry.refresh_now().await;
        }
        for b in brokers.iter().flatten() {
            assert!(
                b.ctx.wait_route_admission(Duration::from_secs(10)).await,
                "broker {} did not open MQTT route admission",
                b.ctx.registry.local().broker_id
            );
        }

        Self {
            sm,
            ens,
            pm,
            pm_handle: Some(pm_handle),
            pm_addr,
            pm_lifecycle_addr,
            ps_servers,
            brokers,
            sm_addr,
            tmp_dir,
        }
    }

    pub(crate) async fn pm_exec(pm: &Managers, change: Change) {
        support::pm_exec_via(pm, change).await;
    }

    pub(crate) async fn owner_idx(&self, partition_id: u64) -> usize {
        let dir = self.pm.directory().await.expect("pm directory");
        let server_id = dir
            .map
            .routes
            .get(&partition_id)
            .expect("active route")
            .server_id;
        self.ps_servers
            .iter()
            .position(|s| s.id == server_id)
            .expect("route owner in cluster")
    }

    pub(crate) async fn begin_move(&self, partition_id: u64, target_broker_idx: usize) -> u64 {
        let dir = self.pm.directory().await.expect("pm directory");
        let current_epoch = dir
            .map
            .routes
            .get(&partition_id)
            .expect("active route")
            .epoch;
        let target = &self.ps_servers[target_broker_idx];
        Self::pm_exec(
            &self.pm,
            Change::BeginMove {
                partition: PartitionId(partition_id),
                expected_epoch: current_epoch,
                target: target.id,
                incarnation: target.incarnation,
            },
        )
        .await;
        current_epoch + 1
    }

    pub(crate) async fn wait_partition_epoch(
        &self,
        target: &BrokerContext,
        partition_id: u64,
        target_epoch: u64,
    ) {
        support::wait_for_grants(target, &[(partition_id, target_epoch)]).await;
        let dir = self.pm.directory().await.expect("pm directory");
        let route = &dir.map.routes[&partition_id];
        let owner = target.partition_identity();
        assert_eq!(route.epoch, target_epoch);
        assert_eq!(route.server_id, owner.id);
        assert_eq!(route.incarnation, owner.incarnation);
    }

    pub(crate) fn partition_config(&self) -> PartitionConfig {
        PartitionConfig {
            manager_addrs: vec![self.pm_addr.clone()],
            lifecycle_manager_addrs: vec![self.pm_lifecycle_addr.clone()],
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            timeout_ms: 5_000,
            replication_factor: 2,
            ..Default::default()
        }
    }

    pub(crate) fn broker(&self, idx: usize) -> &UnifiedBrokerNode {
        self.brokers[idx].as_ref().expect("broker stopped")
    }

    pub(crate) async fn stop_pm(&mut self) {
        if let Some(pm) = self.pm_handle.take() {
            pm.stop().await;
        }
    }

    pub(crate) async fn stop(mut self) {
        for b in self.brokers.drain(..).flatten() {
            b.stop().await;
        }
        self.stop_pm().await;
        for en in self.ens.drain(..) {
            en.stop().await;
        }
        self.sm.stop().await;
    }
}

/// Low-level raw MQTT wire client for injecting mid-handshake disconnects (QoS 2 failover, takeover).
pub(crate) struct RawMqttClient {
    stream: TcpStream,
    reader: MqttFrameReader,
    version: ProtocolVersion,
}

pub(crate) fn test_will(topic: &str, payload: &'static [u8]) -> WillMessage {
    WillMessage {
        topic: topic.to_owned(),
        payload: Bytes::from_static(payload),
        qos: QoS::AtLeastOnce,
        retain: false,
        delay_interval_secs: 0,
        message_expiry_interval_secs: None,
        payload_format_indicator: None,
        content_type: None,
        response_topic: None,
        correlation_data: None,
        user_properties: Vec::new(),
    }
}

impl RawMqttClient {
    pub(crate) async fn connect_will(addr: SocketAddr, client_id: &str, will: WillMessage) -> Self {
        let mut client = Self::connect_tcp(addr, ProtocolVersion::V5).await;
        client
            .send(&Packet::Connect(ConnectPacket {
                version: ProtocolVersion::V5,
                client_id: client_id.into(),
                clean_start: true,
                keep_alive: 60,
                will: Some(will),
                ..Default::default()
            }))
            .await;
        assert!(
            matches!(client.recv(Duration::from_secs(5)).await, Some(Packet::ConnAck(a)) if a.reason_code == 0)
        );
        client
    }

    pub(crate) async fn connect_tcp(addr: SocketAddr, version: ProtocolVersion) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect mqtt tcp");
        stream.set_nodelay(true).unwrap();
        Self {
            stream,
            reader: MqttFrameReader::new(16 * 1024 * 1024),
            version,
        }
    }

    pub(crate) async fn send(&mut self, pkt: &Packet) {
        write_packet(&mut self.stream, self.version, pkt)
            .await
            .expect("write mqtt packet");
    }

    pub(crate) async fn send_many(&mut self, pkts: &[Packet]) {
        use bytes::BytesMut;
        use protocol_mqtt::codec::encode_packet_with_policy;
        use tokio::io::AsyncWriteExt;

        let mut buf = BytesMut::with_capacity(pkts.len() * 64);
        for pkt in pkts {
            encode_packet_with_policy(self.version, pkt, true, None, &mut buf)
                .expect("encode mqtt packet");
        }
        self.stream
            .write_all(&buf)
            .await
            .expect("write mqtt packet batch");
        self.stream.flush().await.expect("flush mqtt packet batch");
    }

    pub(crate) async fn recv(&mut self, timeout: Duration) -> Option<Packet> {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if let Some(pkt) = self
                .reader
                .try_decode(Some(self.version))
                .expect("decode mqtt packet")
            {
                return Some(pkt);
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return None;
            }
            match tokio::time::timeout(rem, self.reader.read_more(&mut self.stream)).await {
                Ok(Ok(0)) => return None,
                Ok(Ok(_)) => {}
                Ok(Err(_)) | Err(_) => return None,
            }
        }
    }
}
