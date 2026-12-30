#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use broker_core::partition::PartitionConfig;
use broker_kv::Managers;
use bytes::{BufMut, Bytes, BytesMut};
use common::config::{
    ExtentNodeConfig, MetadataBackendKind, ObjectStorageConfig, PartitionManagerConfig, RaftConfig,
    RaftPeerConfig, StreamManagerConfig,
};
use common::types::StorageClass;
use extent_node::ExtentNode;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType as KafkaTimestampType,
};
use partition_api::{
    PartitionId, PartitionKey, RangePartition, TableId,
    control::{Change, Command, PartitionSpec, Server},
};
use partition_manager::PartitionManager;
use partition_server::{HostConfig, HostedRange, LocalConfig, OpenMode};
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{
    ConnectPacket, MqttFrameReader, Packet, ProtocolVersion, QoS, WillMessage, write_packet,
};
use protocol_mqtt::retained::NS_NORMAL;
use protocol_mqtt::will::{NS_WILL, WillPair, WillStep, WorkState};
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::support;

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
    pub(crate) sm: StreamManager,
    pub(crate) ens: Vec<ExtentNode>,
    pub(crate) pm: Arc<PartitionManager>,
    pub(crate) pm_serve_task: JoinHandle<()>,
    pub(crate) pm_addr: String,
    pub(crate) ps_servers: Vec<Server>,
    pub(crate) brokers: Vec<Option<UnifiedBrokerNode>>,
    pub(crate) mysql_url: String,
    pub(crate) sm_addr: String,
    pub(crate) tmp_dir: TempDir,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TestKv {
    Local,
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

    pub(crate) async fn start_with_kv(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Option<Arc<broker_core::security::SecurityServices>>,
        kv: TestKv,
    ) -> Self {
        assert!(kv != TestKv::Local || num_brokers == 1);
        assert!(!matches!(kv, TestKv::SplitWills | TestKv::RetainDisabledPeer) || num_brokers >= 2);
        support::init_logging("warn");
        ensure_test_ps_rpc_key();
        let tmp_dir = TempDir::new().expect("create test tempdir");
        let extents_dir = tmp_dir.path().join("extents");
        let kv_dir = tmp_dir.path().join("kv");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&kv_dir).unwrap();

        let sm_cfg = StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            health_port: 0,
            controller_interval_ms: 500,
            leadership_lease_duration_secs: 3,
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
                node_id: format!("en-mqtt-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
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
        support::poll_alive_nodes(&meta, ens.len(), Duration::from_secs(10)).await;

        // Start in-process PartitionManager (Raft backend in TempDir).
        let pm_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pm_addr = pm_listener.local_addr().unwrap().to_string();
        let pm_cfg = PartitionManagerConfig {
            listen: pm_addr.clone(),
            cluster: TEST_CLUSTER_ID.into(),
            metadata_backend: MetadataBackendKind::Raft,
            raft_bootstrap: true,
            raft: RaftConfig {
                raft_node_id: 1,
                raft_data_dir: tmp_dir.path().join("pm").to_string_lossy().into_owned(),
                raft_peers: vec![RaftPeerConfig {
                    node_id: 1,
                    raft_addr: "127.0.0.1:0".into(),
                    rpc_addr: String::new(),
                }],
                ..Default::default()
            },
            ..Default::default()
        };
        let pm = Arc::new(PartitionManager::start(pm_cfg).await.expect("start PM"));
        let pm_task_clone = pm.clone();
        let pm_serve_task = tokio::spawn(async move {
            let _ = partition_manager::serve(pm_listener, pm_task_clone).await;
        });
        let pm_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while pm.view().await.is_err() {
            assert!(
                tokio::time::Instant::now() < pm_deadline,
                "PM Raft leader election timed out"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        // Bootstrap multi-range retained Object Table (TableId(1)) and register PS per broker.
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
        let mut partitions = if num_brokers >= 2 {
            vec![
                spec(1, None, Some(PartitionKey::new(NS_NORMAL, "factory/"))),
                spec(
                    2,
                    Some(PartitionKey::new(NS_NORMAL, "factory/")),
                    Some(PartitionKey::new(NS_NORMAL, "ret/")),
                ),
                spec(3, Some(PartitionKey::new(NS_NORMAL, "ret/")), None),
            ]
        } else {
            vec![
                spec(1, None, Some(PartitionKey::new(NS_NORMAL, "m"))),
                spec(2, Some(PartitionKey::new(NS_NORMAL, "m")), None),
            ]
        };
        if kv == TestKv::SplitWills {
            // NS_WILL keys carry a 2-byte lowercase hex bucket prefix ("00".."ff"), so "8" splits 50/50.
            let split = PartitionKey::new(NS_WILL, "8");
            partitions.last_mut().unwrap().range.upper = Some(split.clone());
            partitions.push(spec(4, Some(split), None));
        }
        Self::pm_exec(&pm, Change::Bootstrap { table, partitions }).await;

        let mut ps_servers = Vec::with_capacity(num_brokers);
        let mut ps_listeners = Vec::with_capacity(num_brokers);
        for idx in 1..=num_brokers {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = listener.local_addr().unwrap().to_string();
            let srv = Server {
                id: idx as u64,
                incarnation: Uuid::new_v4(),
                endpoint,
            };
            Self::pm_exec(&pm, Change::Register(srv.clone())).await;
            ps_servers.push(srv);
            ps_listeners.push(listener);
        }

        // Assign each initial range to a broker PS.
        let initial_assignments: Vec<(u64, usize)> = match kv {
            TestKv::Local => vec![],
            TestKv::SplitWills => vec![(1, 0), (2, 1), (3, 0), (4, 1)],
            TestKv::Routed if num_brokers == 1 => vec![(1, 0), (2, 0)],
            TestKv::Routed | TestKv::RetainDisabledPeer => vec![(1, 0), (2, 1), (3, 0)],
        };
        for &(pid, b_idx) in &initial_assignments {
            let srv = &ps_servers[b_idx];
            Self::pm_exec(
                &pm,
                Change::Assign {
                    partition: PartitionId(pid),
                    expected_epoch: 0,
                    server_id: srv.id,
                    incarnation: srv.incarnation,
                },
            )
            .await;
        }

        let mut brokers = Vec::with_capacity(num_brokers);
        for (idx, (ps_srv, ps_listener)) in ps_servers.iter().zip(ps_listeners).enumerate() {
            let kafka_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mqtt_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ports = BoundBrokerPorts {
                kafka_port: kafka_listener.local_addr().unwrap().port(),
                mqtt_port: mqtt_listener.local_addr().unwrap().port(),
                mesh_port: 0,
            };
            let hosted_ids: Vec<HostedRange> = initial_assignments
                .iter()
                .filter(|&&(_, b_idx)| b_idx == idx)
                .map(|&(pid, _)| HostedRange {
                    id: pid,
                    mode: OpenMode::Create,
                })
                .collect();
            let srv = ps_srv.clone();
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
                broker_ttl_ms: 2_500,
                default_replication_factor: 2,
                default_storage_class: StorageClass::Memory.as_u8(),
                atg_generalize_thresholds: atg_thresholds.clone(),
                local_kv: (kv == TestKv::Local).then(|| LocalConfig {
                    mode: OpenMode::Create,
                    object_store_url: url::Url::from_directory_path(&kv_dir).unwrap().to_string(),
                    generation: Uuid::new_v4().to_string(),
                    range: RangePartition {
                        id: PartitionId(1),
                        table,
                        lower: None,
                        upper: None,
                    },
                    replication_factor: 2,
                    max_in_flight: 1,
                    keepalive_ms: 5_000,
                    storage_class: Default::default(),
                    receipt_ttl_ms: 0,
                }),
                partition: (kv != TestKv::Local).then_some(PartitionConfig {
                    managers: Managers {
                        cluster: TEST_CLUSTER_ID.into(),
                        endpoints: vec![pm_addr.clone()],
                    },
                    rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
                    timeout_ms: 5_000,
                    host: Some(HostConfig {
                        listen: srv.endpoint.clone(),
                        server: srv,
                        partitions: hosted_ids,
                        replication_factor: 2,
                        max_in_flight: 1,
                        keepalive_ms: 5_000,
                        concurrency: 64,
                        l0_flush_interval_secs: 300,
                        storage_class: Default::default(),
                        failure_domain: String::new(),
                        capacity_ranges: 0,
                        receipt_ttl_ms: 0,
                    }),
                }),
                ..Default::default()
            };
            let ctx = BrokerContext::start_with_options(
                cfg,
                ports,
                broker_core::BrokerStartOptions {
                    security: security.clone(),
                    ps_listener: Some(ps_listener),
                },
            )
            .await
            .expect("start BrokerContext");
            let kafka = KafkaServer::start_with_context(kafka_listener, ctx.clone())
                .expect("start KafkaServer");
            let mqtt = MqttServer::start_with_context(mqtt_listener, ctx.clone())
                .await
                .expect("start MqttServer");
            brokers.push(Some(UnifiedBrokerNode { ctx, kafka, mqtt }));
        }

        // Refresh topology across all pods so BrokerMesh sees every peer's mesh_port immediately.
        for b in brokers.iter().flatten() {
            let _ = b.ctx.registry.refresh_now().await;
        }

        Self {
            sm,
            ens,
            pm,
            pm_serve_task,
            pm_addr,
            ps_servers,
            brokers,
            mysql_url,
            sm_addr,
            tmp_dir,
        }
    }

    pub(crate) async fn pm_exec(pm: &PartitionManager, change: Change) {
        let view = pm.view().await.expect("pm view");
        let cmd = Command {
            term: view.term,
            request: Uuid::new_v4(),
            expected_revision: view.catalog.map.revision,
            change,
        };
        let outcome = pm.execute(cmd).await.expect("pm execute");
        assert!(outcome.is_ok(), "PM command rejected: {outcome:?}");
    }

    pub(crate) async fn begin_move(&self, partition_id: u64, target_broker_idx: usize) -> u64 {
        let view = self.pm.view().await.expect("pm view");
        let current_epoch = view
            .catalog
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

    pub(crate) async fn wait_partition_epoch(&self, partition_id: u64, target_epoch: u64) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let view = self.pm.view().await.expect("pm view");
            if view
                .catalog
                .map
                .routes
                .get(&partition_id)
                .is_some_and(|a| a.epoch >= target_epoch)
            {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for partition {partition_id} to reach epoch {target_epoch}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    pub(crate) fn client_partition_config(&self) -> PartitionConfig {
        PartitionConfig {
            managers: Managers {
                cluster: TEST_CLUSTER_ID.into(),
                endpoints: vec![self.pm_addr.clone()],
            },
            rpc_key_env: TEST_PS_RPC_KEY_ENV.into(),
            timeout_ms: 5_000,
            host: None,
        }
    }

    pub(crate) fn broker(&self, idx: usize) -> &UnifiedBrokerNode {
        self.brokers[idx].as_ref().expect("broker stopped")
    }

    pub(crate) async fn stop(mut self) {
        for b in self.brokers.drain(..).flatten() {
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

/// Minimal async Kafka TCP wire client for cross-protocol Produce / Fetch verification.
pub(crate) struct RawKafkaClient {
    stream: TcpStream,
    corr_id: i32,
}

impl RawKafkaClient {
    pub(crate) async fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect kafka");
        stream.set_nodelay(true).unwrap();
        Self { stream, corr_id: 1 }
    }

    pub(crate) async fn call<Req: Encodable, Resp: Decodable>(
        &mut self,
        api_key: ApiKey,
        api_version: i16,
        req: &Req,
    ) -> Resp {
        let corr = self.corr_id;
        self.corr_id += 1;

        let req_hdr_ver = api_key.request_header_version(api_version);
        let resp_hdr_ver = api_key.response_header_version(api_version);

        let hdr = RequestHeader::default()
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(corr)
            .with_client_id(Some(StrBytes::from_static_str("mqtt-test-kafka")));

        let mut buf = BytesMut::new();
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver).unwrap();
        req.encode(&mut buf, api_version).unwrap();
        let len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());

        self.stream.write_all(&buf).await.unwrap();
        self.stream.flush().await.unwrap();

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).await.unwrap();
        let resp_len = u32::from_be_bytes(len_buf) as usize;
        let mut resp_bytes = BytesMut::zeroed(resp_len);
        self.stream.read_exact(&mut resp_bytes).await.unwrap();
        let mut resp_buf = resp_bytes.freeze();

        let resp_hdr = ResponseHeader::decode(&mut resp_buf, resp_hdr_ver).unwrap();
        assert_eq!(resp_hdr.correlation_id, corr);
        Resp::decode(&mut resp_buf, api_version).unwrap()
    }
}

pub(crate) fn encode_kafka_batch(records: &[(i64, &str, &str)], compression: Compression) -> Bytes {
    let kafka_recs: Vec<Record> = records
        .iter()
        .enumerate()
        .map(|(i, (ts, k, v))| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: -1,
            producer_epoch: -1,
            timestamp_type: KafkaTimestampType::Creation,
            offset: i as i64,
            sequence: i as i32,
            timestamp: *ts,
            key: Some(Bytes::copy_from_slice(k.as_bytes())),
            value: Some(Bytes::copy_from_slice(v.as_bytes())),
            headers: IndexMap::new(),
        })
        .collect();
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        &kafka_recs,
        &RecordEncodeOptions {
            version: 2,
            compression,
        },
    )
    .unwrap();
    buf.freeze()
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
