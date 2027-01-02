#![allow(dead_code)]

use std::time::Duration;

use broker_core::config::BrokerConfig;
use bytes::{BufMut, Bytes, BytesMut};
use common::config::{
    ExtentNodeConfig, FailoverConfig, ObjectStorageConfig, PartitionRangeConfig,
    PartitionTableConfig, PartitionWalClass,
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
use protocol_kafka::KafkaServer;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::support;

pub(crate) struct TestCluster {
    pub(crate) sm: support::DisposableSm,
    pub(crate) pm: support::DisposablePm,
    pub(crate) ens: Vec<ExtentNode>,
    pub(crate) brokers: Vec<Option<KafkaServer>>,
    pub(crate) sm_addr: String,
    pub(crate) tmp_dir: TempDir,
}

impl TestCluster {
    pub(crate) async fn start(num_brokers: usize, cache_extents: u16) -> Self {
        support::init_logging("warn");
        let tmp_dir = TempDir::new().expect("create kafka test tmp dir");
        let extents_dir = tmp_dir.path().join("extents");
        let payloads_dir = tmp_dir.path().join("kafka-group-payloads");
        std::fs::create_dir_all(&extents_dir).unwrap();
        std::fs::create_dir_all(&payloads_dir).unwrap();
        let extents_url = url::Url::from_directory_path(&extents_dir)
            .unwrap()
            .to_string();

        let sm = support::DisposableSm::start().await;
        let sm_addr = sm.addr().to_string();
        let managed_tables = vec![PartitionTableConfig {
            id: 3,
            base_url: url::Url::from_directory_path(&payloads_dir)
                .unwrap()
                .to_string(),
            storage_class: PartitionWalClass::JournalS3,
            replication_factor: 2,
            ranges: vec![PartitionRangeConfig {
                id: 300,
                lower: None,
                upper: None,
            }],
        }];
        let failover = FailoverConfig {
            enabled: true,
            reconcile_interval_ms: 100,
            heartbeat_timeout_ms: 1_500,
            grant_expiry_wait_ms: 5_500,
            ..Default::default()
        };
        let pm = support::DisposablePm::start_with_offload(
            "lake-stream-cluster",
            failover,
            managed_tables,
            10_000,
            &[1000, 100],
            2,
        )
        .await;

        let mut ens = Vec::new();
        for idx in 1..=2 {
            let en = ExtentNode::start(ExtentNodeConfig {
                node_id: format!("en-kafka-{idx}"),
                bind_ip: "127.0.0.1".into(),
                port: 0,
                metrics_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
                replication_timeout_ms: 3_000,
                flush_interval_secs: 600,
                object_storage: ObjectStorageConfig {
                    object_store_url: extents_url.clone(),
                    s3_namespace: "kafka-test".into(),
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

        // Wait for both ExtentNodes to register with StreamManager.
        sm.wait_alive_nodes(ens.len(), Duration::from_secs(10))
            .await;

        let mut brokers = Vec::with_capacity(num_brokers);
        for idx in 1..=num_brokers {
            let b_cfg = BrokerConfig {
                broker_id: idx as i32,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                mqtt_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
                default_replication_factor: 2,
                default_cache_extents: cache_extents,
                default_storage_class: StorageClass::Memory.as_u8(), // StorageClass::Memory for fast hermetic tests
                group_initial_rebalance_delay_ms: 30,
                partition: pm.partition_config(2),
                ..Default::default()
            };
            let server = KafkaServer::start(b_cfg)
                .await
                .expect("failed to start broker");
            brokers.push(Some(server));
        }

        // Wait for PM automatic placement of Table 3 (`kafka_group_payloads`) and grant activation
        // whenever at least one broker PS host was started.
        if num_brokers > 0 {
            pm.wait_table_routes(3, 1).await;
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let total: usize = brokers
                        .iter()
                        .flatten()
                        .map(|b| b.context().hosted_status().len())
                        .sum();
                    if total >= 1 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("brokers did not activate Table 3 kafka_group_payloads grant");
        }

        // Refresh topology across brokers so every broker sees all live peers immediately.
        for b in brokers.iter().flatten() {
            let _ = b.context().registry.refresh_now().await;
        }

        Self {
            sm,
            pm,
            ens,
            brokers,
            sm_addr,
            tmp_dir,
        }
    }

    pub(crate) fn broker_config(&self, broker_id: i32, replication_factor: u8) -> BrokerConfig {
        BrokerConfig {
            broker_id,
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            mqtt_port: 0,
            health_port: 0,
            stream_manager_addrs: vec![self.sm_addr.clone()],
            default_storage_class: StorageClass::Memory.as_u8(),
            default_replication_factor: replication_factor,
            partition: self.pm.partition_config(replication_factor),
            ..Default::default()
        }
    }

    pub(crate) fn broker_addr(&self, idx: usize) -> String {
        self.brokers[idx]
            .as_ref()
            .expect("broker stopped")
            .addr()
            .to_string()
    }

    pub(crate) fn bootstrap_servers(&self) -> String {
        self.brokers
            .iter()
            .flatten()
            .map(|b| b.addr().to_string())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub(crate) async fn stop(mut self) {
        for server in self.brokers.drain(..).flatten() {
            server.stop().await;
        }
        self.pm.stop().await;
        for en in self.ens.drain(..) {
            en.stop().await;
        }
        self.sm.stop().await;
        let _ = &self.sm_addr;
    }
}

/// Minimal async Kafka TCP wire client using `kafka-protocol` for direct protocol testing.
pub(crate) struct RawKafkaClient {
    pub(crate) stream: TcpStream,
    pub(crate) corr_id: i32,
}

impl RawKafkaClient {
    pub(crate) async fn connect(addr: &str) -> Self {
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
            .with_client_id(Some(StrBytes::from_static_str("test-client")));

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

    pub(crate) async fn send_fire_and_forget<Req: Encodable>(
        &mut self,
        api_key: ApiKey,
        api_version: i16,
        req: &Req,
    ) {
        let corr = self.corr_id;
        self.corr_id += 1;
        let req_hdr_ver = api_key.request_header_version(api_version);
        let hdr = RequestHeader::default()
            .with_request_api_key(api_key as i16)
            .with_request_api_version(api_version)
            .with_correlation_id(corr)
            .with_client_id(Some(StrBytes::from_static_str("test-client")));

        let mut buf = BytesMut::new();
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver).unwrap();
        req.encode(&mut buf, api_version).unwrap();
        let len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&len.to_be_bytes());

        self.stream.write_all(&buf).await.unwrap();
        self.stream.flush().await.unwrap();
    }
}

pub(crate) fn encode_batch(records: &[(i64, &str, &str)], compression: Compression) -> Bytes {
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

pub(crate) fn encode_idempotent_batch(
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    records: &[(i64, &str, &str)],
    compression: Compression,
) -> Bytes {
    let kafka_recs: Vec<Record> = records
        .iter()
        .enumerate()
        .map(|(i, (ts, k, v))| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id,
            producer_epoch,
            timestamp_type: KafkaTimestampType::Creation,
            offset: i as i64,
            sequence: common::producer_state::increment_sequence(base_sequence, i as i32),
            timestamp: *ts,
            key: Some(Bytes::from(k.to_string())),
            value: Some(Bytes::from(v.to_string())),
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
