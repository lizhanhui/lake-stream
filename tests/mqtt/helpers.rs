#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use broker_core::BrokerContext;
use broker_core::config::{BoundBrokerPorts, BrokerConfig};
use bytes::{BufMut, Bytes, BytesMut};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use extent_node::ExtentNode;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::{ApiKey, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType as KafkaTimestampType,
};
use kv_store::KvStore;
use kv_store::memory::MemoryKvStore;
use protocol_kafka::KafkaServer;
use protocol_mqtt::MqttServer;
use protocol_mqtt::codec::{MqttFrameReader, Packet, ProtocolVersion, write_packet};
use stream_manager::StreamManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::support;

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

    pub(crate) async fn stop(self) {
        self.mqtt.stop().await;
        self.kafka.stop().await;
        self.ctx.stop().await;
    }
}

pub(crate) struct UnifiedTestCluster {
    pub(crate) sm: StreamManager,
    pub(crate) ens: Vec<ExtentNode>,
    pub(crate) brokers: Vec<Option<UnifiedBrokerNode>>,
    pub(crate) kv: Arc<dyn KvStore>,
    pub(crate) mysql_url: String,
    pub(crate) sm_addr: String,
}

impl UnifiedTestCluster {
    pub(crate) async fn start(num_brokers: usize, atg_thresholds: Vec<u32>) -> Self {
        let kv: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new());
        Self::start_with_kv(num_brokers, atg_thresholds, kv).await
    }

    pub(crate) async fn start_with_kv(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        kv: Arc<dyn KvStore>,
    ) -> Self {
        Self::start_with_options(num_brokers, atg_thresholds, kv, None).await
    }

    pub(crate) async fn start_with_security(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        security: Arc<broker_core::security::SecurityServices>,
    ) -> Self {
        let kv: Arc<dyn KvStore> = Arc::new(MemoryKvStore::new());
        Self::start_with_options(num_brokers, atg_thresholds, kv, Some(security)).await
    }

    pub(crate) async fn start_with_options(
        num_brokers: usize,
        atg_thresholds: Vec<u32>,
        kv: Arc<dyn KvStore>,
        security: Option<Arc<broker_core::security::SecurityServices>>,
    ) -> Self {
        support::init_logging("warn");
        let sm_cfg = StreamManagerConfig {
            bind_ip: "127.0.0.1".into(),
            port: 0,
            health_port: 0,
            heartbeat_check_interval_ms: 500,
            leadership_lease_duration_secs: 3,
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
                node_id: format!("en-mqtt-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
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
            let cfg = BrokerConfig {
                broker_id: idx as i32,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: ports.kafka_port,
                mqtt_port: ports.mqtt_port,
                mesh_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 400,
                broker_ttl_ms: 2_500,
                default_replication_factor: 2,
                default_storage_class: 1, // Memory for fast hermetic tests
                atg_generalize_thresholds: atg_thresholds.clone(),
                ..Default::default()
            };
            let ctx = BrokerContext::start_with_options(
                cfg,
                ports,
                broker_core::BrokerStartOptions {
                    kv: Some(kv.clone()),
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
            brokers.push(Some(UnifiedBrokerNode { ctx, kafka, mqtt }));
        }

        // Refresh topology across all pods so BrokerMesh sees every peer's mesh_port immediately.
        for b in brokers.iter().flatten() {
            let _ = b.ctx.registry.refresh_now().await;
        }

        Self {
            sm,
            ens,
            brokers,
            kv,
            mysql_url,
            sm_addr,
        }
    }

    pub(crate) fn broker(&self, idx: usize) -> &UnifiedBrokerNode {
        self.brokers[idx].as_ref().expect("broker stopped")
    }

    pub(crate) async fn stop(mut self) {
        for b in self.brokers.drain(..).flatten() {
            b.stop().await;
        }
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

impl RawMqttClient {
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
