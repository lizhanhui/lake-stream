mod support;

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use broker_core::config::BrokerConfig;
use bytes::{BufMut, Bytes, BytesMut};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use confluent_kafka::admin::{AdminClient, AdminClientConfig, NewTopic};
use confluent_kafka::common::TopicPartition;
use confluent_kafka::common::serialization::{StringDeserializer, StringSerializer};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};
use extent_node::ExtentNode;
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::leave_group_request::MemberIdentity;
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse, DescribeGroupsRequest, DescribeGroupsResponse,
    FetchRequest, FetchResponse, FindCoordinatorRequest, FindCoordinatorResponse, GroupId,
    HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, LeaveGroupRequest,
    LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse, ListOffsetsRequest,
    ListOffsetsResponse, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader,
    SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType as KafkaTimestampType,
};
use protocol_kafka::KafkaServer;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

struct TestCluster {
    sm: StreamManager,
    ens: Vec<ExtentNode>,
    brokers: Vec<Option<KafkaServer>>,
    mysql_url: String,
    sm_addr: String,
}

impl TestCluster {
    async fn start(num_brokers: usize) -> Self {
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
                node_id: format!("en-kafka-{idx}"),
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

        // Wait for both ExtentNodes to register with StreamManager.
        tokio::time::sleep(Duration::from_millis(600)).await;

        let mut brokers = Vec::with_capacity(num_brokers);
        for idx in 1..=num_brokers {
            let b_cfg = BrokerConfig {
                broker_id: idx as i32,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                heartbeat_interval_ms: 500,
                broker_ttl_ms: 3_000,
                default_replication_factor: 2,
                default_storage_class: 1, // StorageClass::Memory for fast hermetic tests
                group_initial_rebalance_delay_ms: 30,
                ..Default::default()
            };
            let server = KafkaServer::start(b_cfg)
                .await
                .expect("failed to start lake-broker");
            brokers.push(Some(server));
        }

        // Refresh topology across brokers so every broker sees all live peers immediately.
        for b in brokers.iter().flatten() {
            let _ = b.context().registry.refresh_now().await;
        }

        Self {
            sm,
            ens,
            brokers,
            mysql_url,
            sm_addr,
        }
    }

    fn broker_addr(&self, idx: usize) -> String {
        self.brokers[idx]
            .as_ref()
            .expect("broker stopped")
            .addr()
            .to_string()
    }

    fn bootstrap_servers(&self) -> String {
        self.brokers
            .iter()
            .flatten()
            .map(|b| b.addr().to_string())
            .collect::<Vec<_>>()
            .join(",")
    }

    async fn stop(mut self) {
        for b in self.brokers.drain(..) {
            if let Some(server) = b {
                server.stop().await;
            }
        }
        for en in self.ens.drain(..) {
            en.stop().await;
        }
        self.sm.stop().await;
        let _ = (&self.mysql_url, &self.sm_addr);
    }
}

/// Minimal async Kafka TCP wire client using `kafka-protocol` for direct protocol testing.
struct RawKafkaClient {
    stream: TcpStream,
    corr_id: i32,
}

impl RawKafkaClient {
    async fn connect(addr: &str) -> Self {
        let stream = TcpStream::connect(addr).await.expect("connect kafka");
        stream.set_nodelay(true).unwrap();
        Self { stream, corr_id: 1 }
    }

    async fn call<Req: Encodable, Resp: Decodable>(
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

    async fn send_fire_and_forget<Req: Encodable>(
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

fn encode_batch(records: &[(i64, &str, &str)], compression: Compression) -> Bytes {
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

/// Real-client E2E compatibility test using Confluent's official Rust Kafka client
/// (`confluent-kafka` 1.1.0, Apache Kafka 4.4.0 protocol) against a 2-broker + 2-EN LakeStream cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_confluent_kafka_e2e_admin_produce_consume_all_codecs() {
    let cluster = TestCluster::start(2).await;
    let bootstrap = cluster.bootstrap_servers();

    // 1. AdminClient: CreateTopics, ListTopics, DescribeTopics, DeleteTopics + immediate recreate.
    let mut admin_props = HashMap::new();
    admin_props.insert("bootstrap.servers".into(), bootstrap.clone());
    let admin = AdminClient::create(AdminClientConfig::new(&admin_props).unwrap()).unwrap();

    let topic_name = "orders.created";
    admin
        .create_topics(&[NewTopic::with_num_partitions_replication_factor(
            topic_name,
            Some(3),
            Some(2),
        )])
        .all()
        .get()
        .await
        .expect("AdminClient create_topics failed");

    let names = admin.list_topics().names().get().await.unwrap();
    assert!(
        names.contains(topic_name),
        "topic missing from list_topics: {names:?}"
    );

    // Delete and immediately recreate the same topic name to verify clean metadata & stream cleanup.
    admin
        .delete_topics_with_string_slice(&[topic_name.to_string()])
        .all()
        .get()
        .await
        .expect("AdminClient delete_topics failed");
    admin
        .create_topics(&[NewTopic::with_num_partitions_replication_factor(
            topic_name,
            Some(3),
            Some(2),
        )])
        .all()
        .get()
        .await
        .expect("AdminClient recreate topic failed");

    // 2. KafkaProducer: produce records across all 5 compression codecs (non-idempotent MVP mode).
    let mut expected: BTreeMap<(i32, i64), (String, String)> = BTreeMap::new();
    for (codec_idx, codec) in ["none", "gzip", "snappy", "lz4", "zstd"].iter().enumerate() {
        let mut prod_props = HashMap::new();
        prod_props.insert("bootstrap.servers".into(), bootstrap.clone());
        prod_props.insert("enable.idempotence".into(), "false".into());
        prod_props.insert("acks".into(), "all".into());
        prod_props.insert("compression.type".into(), (*codec).into());
        prod_props.insert("linger.ms".into(), "0".into());

        let producer: KafkaProducer<String, String> = KafkaProducer::new(
            ProducerConfig::new(&prod_props).unwrap(),
            StringSerializer::new(),
            StringSerializer::new(),
        )
        .unwrap();

        for p in 0..3 {
            let key = format!("k-{codec}-{p}");
            let val = format!("v-{codec_idx}-partition-{p}-payload");
            let rec = ProducerRecord::with_partition_key(
                topic_name.to_string(),
                Some(p),
                Some(key.clone()),
                Some(val.clone()),
            )
            .unwrap();
            let meta = producer
                .send(rec)
                .await
                .unwrap_or_else(|e| panic!("produce send failed for codec={codec} p={p}: {e:?}"))
                .get()
                .await
                .unwrap_or_else(|e| panic!("produce ack failed for codec={codec} p={p}: {e:?}"));
            assert_eq!(meta.partition(), p);
            assert!(meta.offset() >= 0);
            expected.insert((p, meta.offset()), (key, val));
        }
        producer.close().await.unwrap();
    }
    assert_eq!(expected.len(), 15);

    // 3. KafkaConsumer: assign all 3 partitions, seek to beginning, and poll all 15 records.
    let mut cons_props = HashMap::new();
    cons_props.insert("bootstrap.servers".into(), bootstrap.clone());
    cons_props.insert("group.protocol".into(), "consumer".into());
    cons_props.insert("group.id".into(), "confluent-manual-reader".into());
    cons_props.insert("auto.offset.reset".into(), "earliest".into());
    cons_props.insert("enable.auto.commit".into(), "false".into());

    let mut consumer: KafkaConsumer<String, String> = KafkaConsumer::new(
        ConsumerConfig::new(&cons_props).unwrap(),
        StringDeserializer::new(),
        StringDeserializer::new(),
    )
    .unwrap();

    let tps = vec![
        TopicPartition::new(topic_name, 0),
        TopicPartition::new(topic_name, 1),
        TopicPartition::new(topic_name, 2),
    ];
    consumer.assign(tps.clone()).await.unwrap();
    consumer.seek_to_beginning(&tps).await.unwrap();

    let mut received: BTreeMap<(i32, i64), (String, String)> = BTreeMap::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while received.len() < expected.len() && Instant::now() < deadline {
        let records = consumer.poll(Duration::from_millis(200)).await.unwrap();
        for rec in &records {
            let k = rec.key().cloned().unwrap_or_default();
            let v = rec.value().cloned().unwrap_or_default();
            received.insert((rec.partition(), rec.offset()), (k, v));
        }
    }

    assert_eq!(
        received, expected,
        "consumed records did not match produced records"
    );

    // Produce 3 more records and poll again so the consumer performs hot-tail Fetches
    // that hit `PartitionExtentCache` directly (0 StreamManager/MySQL calls).
    {
        let mut prod_props = HashMap::new();
        prod_props.insert("bootstrap.servers".into(), bootstrap.clone());
        prod_props.insert("enable.idempotence".into(), "false".into());
        prod_props.insert("acks".into(), "all".into());
        let producer: KafkaProducer<String, String> = KafkaProducer::new(
            ProducerConfig::new(&prod_props).unwrap(),
            StringSerializer::new(),
            StringSerializer::new(),
        )
        .unwrap();
        for p in 0..3 {
            let key = format!("hot-k-{p}");
            let val = format!("hot-v-{p}");
            let rec = ProducerRecord::with_partition_key(
                topic_name.to_string(),
                Some(p),
                Some(key.clone()),
                Some(val.clone()),
            )
            .unwrap();
            let meta = producer.send(rec).await.unwrap().get().await.unwrap();
            expected.insert((p, meta.offset()), (key, val));
        }
        producer.close().await.unwrap();
    }

    let deadline2 = Instant::now() + Duration::from_secs(10);
    while received.len() < expected.len() && Instant::now() < deadline2 {
        let records = consumer.poll(Duration::from_millis(200)).await.unwrap();
        for rec in &records {
            let k = rec.key().cloned().unwrap_or_default();
            let v = rec.value().cloned().unwrap_or_default();
            received.insert((rec.partition(), rec.offset()), (k, v));
        }
    }
    assert_eq!(received, expected);

    // Verify hot Fetch extent cache hits occurred (bypassing SM/MySQL).
    let total_cache_hits: u64 = cluster
        .brokers
        .iter()
        .flatten()
        .map(|b| {
            b.context()
                .metrics
                .extent_cache_hits_total
                .load(std::sync::atomic::Ordering::Relaxed)
        })
        .sum();
    assert!(
        total_cache_hits >= 3,
        "expected >= 3 PartitionExtentCache hits during hot-tail Fetch, got {total_cache_hits}"
    );

    consumer.close().await.unwrap();
    admin.close().await;
    cluster.stop().await;
}

/// Direct wire-protocol test verifying:
/// - `CreateTopics` config validation (`LogAppendTime` accepted, `cleanup.policy=compact` rejected)
/// - `Fetch` long-poll wakeup via `PartitionNotifier` (`max_wait_ms` + `min_bytes`)
/// - `ListOffsets` (`EARLIEST`, `LATEST` quorum HWM, `BY_TIMESTAMP` on both CreateTime & LogAppendTime)
/// - `Produce` `acks=0` fire-and-forget + `Fetch` `OFFSET_OUT_OF_RANGE`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_kafka_wire_long_poll_list_offsets_and_log_append_time() {
    let cluster = TestCluster::start(1).await;
    let addr = cluster.broker_addr(0);
    let mut client = RawKafkaClient::connect(&addr).await;

    // ApiVersions v3
    let api_resp: ApiVersionsResponse = client
        .call(ApiKey::ApiVersions, 3, &ApiVersionsRequest::default())
        .await;
    assert_eq!(api_resp.error_code, 0);
    assert!(
        api_resp
            .api_keys
            .iter()
            .any(|k| k.api_key == ApiKey::Produce as i16)
    );
    assert!(
        api_resp
            .api_keys
            .iter()
            .any(|k| k.api_key == ApiKey::JoinGroup as i16)
    );

    // CreateTopics v7: 1) LogAppendTime topic, 2) CreateTime topic, 3) invalid cleanup.policy=compact
    let ct_req = CreateTopicsRequest::default().with_topics(vec![
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("lat-topic")))
            .with_num_partitions(1)
            .with_replication_factor(2)
            .with_configs(vec![
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("message.timestamp.type"))
                    .with_value(Some(StrBytes::from_static_str("LogAppendTime"))),
            ]),
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
            .with_num_partitions(1)
            .with_replication_factor(2)
            .with_configs(vec![
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("message.timestamp.type"))
                    .with_value(Some(StrBytes::from_static_str("CreateTime"))),
            ]),
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_static_str("compact-rejected")))
            .with_num_partitions(1)
            .with_replication_factor(2)
            .with_configs(vec![
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("cleanup.policy"))
                    .with_value(Some(StrBytes::from_static_str("compact"))),
            ]),
    ]);
    let ct_resp: CreateTopicsResponse = client.call(ApiKey::CreateTopics, 7, &ct_req).await;
    assert_eq!(ct_resp.topics[0].error_code, 0);
    assert_eq!(ct_resp.topics[1].error_code, 0);
    assert_eq!(ct_resp.topics[2].error_code, 40); // INVALID_CONFIG

    // Long-poll Fetch v12 on empty `lat-topic` with max_wait_ms=2500; produce from second socket after 100ms.
    let prod_addr = addr.clone();
    let producer_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut pcli = RawKafkaClient::connect(&prod_addr).await;
        let batch = encode_batch(
            &[(1000, "k0", "hello-0"), (1001, "k1", "hello-1")],
            Compression::Lz4,
        );
        let preq = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("lat-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let presp: ProduceResponse = pcli.call(ApiKey::Produce, 9, &preq).await;
        let pr = &presp.responses[0].partition_responses[0];
        assert_eq!(pr.error_code, 0);
        assert_eq!(pr.base_offset, 0);
        assert!(
            pr.log_append_time_ms > 1_700_000_000_000,
            "expected server LogAppendTime"
        );
        pr.log_append_time_ms
    });

    let t0 = Instant::now();
    let freq = FetchRequest::default()
        .with_max_wait_ms(2500)
        .with_min_bytes(1)
        .with_max_bytes(1024 * 1024)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("lat-topic")))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(0)
                        .with_fetch_offset(0)
                        .with_partition_max_bytes(1024 * 1024),
                ]),
        ]);
    let fresp: FetchResponse = client.call(ApiKey::Fetch, 12, &freq).await;
    let elapsed = t0.elapsed();
    let server_lat_ts = producer_task.await.unwrap();

    assert!(
        elapsed < Duration::from_millis(1200),
        "long-poll Fetch should wake immediately upon Produce, took {elapsed:?}"
    );
    let pd = &fresp.responses[0].partitions[0];
    assert_eq!(pd.error_code, 0);
    assert_eq!(pd.high_watermark, 2);
    let mut rec_bytes = pd.records.clone().unwrap();
    let decoded = RecordBatchDecoder::decode(&mut rec_bytes).unwrap();
    assert_eq!(decoded.records.len(), 2);
    assert_eq!(decoded.records[0].offset, 0);
    assert_eq!(decoded.records[1].offset, 1);
    assert_eq!(
        decoded.records[0].timestamp_type,
        KafkaTimestampType::LogAppend
    );

    // Produce to `ct-topic` with explicit CreateTime timestamps and test ListOffsets (EARLIEST, LATEST, BY_TIMESTAMP).
    let b1 = encode_batch(&[(5000, "a", "1"), (5100, "b", "2")], Compression::None);
    let b2 = encode_batch(&[(9000, "c", "3")], Compression::Zstd);
    let mut combined = BytesMut::new();
    combined.extend_from_slice(&b1);
    combined.extend_from_slice(&b2);
    let preq = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(combined.freeze())),
                ]),
        ]);
    let presp: ProduceResponse = client.call(ApiKey::Produce, 9, &preq).await;
    assert_eq!(presp.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(presp.responses[0].partition_responses[0].base_offset, 0);
    assert_eq!(
        presp.responses[0].partition_responses[0].log_append_time_ms,
        -1
    );

    // ListOffsets: EARLIEST (-2) -> 0, LATEST (-1) -> 3, ts=6000 -> offset 2 (ts=9000), ts=99999 -> (-1, -1)
    for (query_ts, expect_off, expect_ts) in [
        (-2i64, 0i64, -1i64),
        (-1, 3, -1),
        (6000, 2, 9000),
        (99999, -1, -1),
    ] {
        let lo_req = ListOffsetsRequest::default().with_topics(vec![
            ListOffsetsTopic::default()
                .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
                .with_partitions(vec![
                    ListOffsetsPartition::default()
                        .with_partition_index(0)
                        .with_timestamp(query_ts),
                ]),
        ]);
        let lo_resp: ListOffsetsResponse = client.call(ApiKey::ListOffsets, 6, &lo_req).await;
        let lp = &lo_resp.topics[0].partitions[0];
        assert_eq!(lp.error_code, 0);
        assert_eq!(
            lp.offset, expect_off,
            "ListOffsets({query_ts}) offset mismatch"
        );
        assert_eq!(
            lp.timestamp, expect_ts,
            "ListOffsets({query_ts}) ts mismatch"
        );
    }

    // ListOffsets by timestamp on LogAppendTime topic
    let lo_lat: ListOffsetsResponse = client
        .call(
            ApiKey::ListOffsets,
            6,
            &ListOffsetsRequest::default().with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("lat-topic")))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(server_lat_ts),
                    ]),
            ]),
        )
        .await;
    assert_eq!(lo_lat.topics[0].partitions[0].offset, 0);
    assert_eq!(lo_lat.topics[0].partitions[0].timestamp, server_lat_ts);

    // Fetch beyond HWM returns OFFSET_OUT_OF_RANGE (1)
    let oor_resp: FetchResponse = client
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("ct-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(999)
                                .with_partition_max_bytes(1024),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oor_resp.responses[0].partitions[0].error_code, 1);

    // Produce with acks=0 sends no response frame and persists record
    let b3 = encode_batch(&[(12000, "d", "4")], Compression::None);
    client
        .send_fire_and_forget(
            ApiKey::Produce,
            9,
            &ProduceRequest::default()
                .with_acks(0)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(b3)),
                        ]),
                ]),
        )
        .await;
    // Follow on the same socket — verifies no stray ProduceResponse corrupted the TCP stream
    // and that the fire-and-forget acks=0 append completes durably.
    let ack0_deadline = Instant::now() + Duration::from_secs(5);
    let mut latest_off = 0i64;
    while Instant::now() < ack0_deadline {
        let lo_after: ListOffsetsResponse = client
            .call(
                ApiKey::ListOffsets,
                6,
                &ListOffsetsRequest::default().with_topics(vec![
                    ListOffsetsTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
                        .with_partitions(vec![
                            ListOffsetsPartition::default()
                                .with_partition_index(0)
                                .with_timestamp(-1),
                        ]),
                ]),
            )
            .await;
        latest_off = lo_after.topics[0].partitions[0].offset;
        if latest_off == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(latest_off, 4);

    // DeleteTopics v6
    let del_resp: DeleteTopicsResponse = client
        .call(
            ApiKey::DeleteTopics,
            6,
            &DeleteTopicsRequest::default().with_topics(vec![
                kafka_protocol::messages::delete_topics_request::DeleteTopicState::default()
                    .with_name(Some(TopicName(StrBytes::from_static_str("ct-topic")))),
            ]),
        )
        .await;
    assert_eq!(del_resp.responses[0].error_code, 0);

    cluster.stop().await;
}

/// Classic Consumer Group E2E test over a 2-broker cluster verifying:
/// - `FindCoordinator` rendezvous routing
/// - KIP-394 `MEMBER_ID_REQUIRED` + concurrent 2-member `JoinGroup` / `SyncGroup` rebalance
/// - `Heartbeat`, `OffsetCommit`, `OffsetFetch`, `DescribeGroups`, `ListGroups`
/// - `LeaveGroup` triggering `REBALANCE_IN_PROGRESS` for remaining member
/// - Seamless coordinator failover when stopping the owning `lake-broker` pod
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_kafka_classic_consumer_groups_rebalance_and_broker_failover() {
    let mut cluster = TestCluster::start(2).await;
    let addr0 = cluster.broker_addr(0);

    let mut admin_cli = RawKafkaClient::connect(&addr0).await;
    let ct_resp: CreateTopicsResponse = admin_cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("events")))
                    .with_num_partitions(2)
                    .with_replication_factor(2),
            ]),
        )
        .await;
    assert_eq!(ct_resp.topics[0].error_code, 0);

    let group_id = "cg-mvp-test";

    // 1. FindCoordinator v4 -> locate rendezvous owner broker for `group_id`.
    let fc_resp: FindCoordinatorResponse = admin_cli
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(group_id)]),
        )
        .await;
    assert_eq!(fc_resp.coordinators.len(), 1);
    let coord = &fc_resp.coordinators[0];
    assert_eq!(coord.error_code, 0);
    let owner_broker_id = coord.node_id.0;
    let owner_addr = format!("{}:{}", coord.host.as_str(), coord.port);

    // 2. KIP-394 JoinGroup v7 with empty member_id -> MEMBER_ID_REQUIRED (79) + assigned member_id.
    let mut c1 = RawKafkaClient::connect(&owner_addr).await;
    let mut c2 = RawKafkaClient::connect(&owner_addr).await;

    let make_join = |mid: &str, meta: &'static [u8]| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_member_id(StrBytes::from_string(mid.to_string()))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(meta)),
            ])
    };

    let j1_init: JoinGroupResponse = c1.call(ApiKey::JoinGroup, 7, &make_join("", b"sub1")).await;
    assert_eq!(j1_init.error_code, 79); // MEMBER_ID_REQUIRED
    let m1 = j1_init.member_id.to_string();
    assert!(!m1.is_empty());

    let j2_init: JoinGroupResponse = c2.call(ApiKey::JoinGroup, 7, &make_join("", b"sub2")).await;
    assert_eq!(j2_init.error_code, 79);
    let m2 = j2_init.member_id.to_string();
    assert!(!m2.is_empty());

    // Both consumers join concurrently within the initial rebalance delay window.
    let j1_req = make_join(&m1, b"sub1");
    let j2_req = make_join(&m2, b"sub2");
    let (j1, j2): (JoinGroupResponse, JoinGroupResponse) = tokio::join!(
        c1.call(ApiKey::JoinGroup, 7, &j1_req),
        c2.call(ApiKey::JoinGroup, 7, &j2_req),
    );
    assert_eq!(j1.error_code, 0);
    assert_eq!(j2.error_code, 0);
    assert_eq!(j1.generation_id, j2.generation_id);
    assert!(j1.generation_id >= 1);
    let gen1 = j1.generation_id;
    let leader_id = j1.leader.to_string();
    assert_eq!(leader_id, j2.leader.to_string());

    // Leader received both members; follower received empty list.
    if leader_id == m1 {
        assert_eq!(j1.members.len(), 2);
        assert!(j2.members.is_empty());
    } else {
        assert_eq!(j2.members.len(), 2);
        assert!(j1.members.is_empty());
    }

    // 3. SyncGroup v5: leader distributes distinct partition assignments, follower receives its assignment.
    let leader_assignments = vec![
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m1.clone()))
            .with_assignment(Bytes::from_static(b"assign-p0")),
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m2.clone()))
            .with_assignment(Bytes::from_static(b"assign-p1")),
    ];

    let sync1 = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
        .with_generation_id(gen1)
        .with_member_id(StrBytes::from_string(m1.clone()))
        .with_assignments(if leader_id == m1 {
            leader_assignments.clone()
        } else {
            Vec::new()
        });
    let sync2 = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
        .with_generation_id(gen1)
        .with_member_id(StrBytes::from_string(m2.clone()))
        .with_assignments(if leader_id == m2 {
            leader_assignments
        } else {
            Vec::new()
        });

    let (s1, s2): (SyncGroupResponse, SyncGroupResponse) = tokio::join!(
        c1.call(ApiKey::SyncGroup, 5, &sync1),
        c2.call(ApiKey::SyncGroup, 5, &sync2),
    );
    assert_eq!(s1.error_code, 0);
    assert_eq!(s2.error_code, 0);
    assert_eq!(s1.assignment, Bytes::from_static(b"assign-p0"));
    assert_eq!(s2.assignment, Bytes::from_static(b"assign-p1"));

    // 4. Heartbeat v4 -> ERR_NONE.
    let hb: HeartbeatResponse = c1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(gen1)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb.error_code, 0);

    // 5. OffsetCommit v8 + OffsetFetch v8 + DescribeGroups v5 + ListGroups v4.
    let oc_resp: OffsetCommitResponse = c1
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id_or_member_epoch(gen1)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(42)
                                .with_committed_leader_epoch(1)
                                .with_committed_metadata(Some(StrBytes::from_static_str("ckpt-0"))),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_resp.topics[0].partitions[0].error_code, 0);

    let of_resp: OffsetFetchResponse = c1
        .call(
            ApiKey::OffsetFetch,
            8,
            &OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("events")))
                            .with_partition_indexes(vec![0, 1]),
                    ])),
            ]),
        )
        .await;
    let g_off = &of_resp.groups[0];
    assert_eq!(g_off.error_code, 0);
    let mut fetched_map = HashMap::new();
    for p in &g_off.topics[0].partitions {
        fetched_map.insert(p.partition_index, p.committed_offset);
    }
    assert_eq!(fetched_map.get(&0), Some(&42));
    assert_eq!(fetched_map.get(&1), Some(&-1));

    let dg_resp: DescribeGroupsResponse = c1
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_resp.groups[0].error_code, 0);
    assert_eq!(dg_resp.groups[0].group_state.as_str(), "Stable");
    assert_eq!(dg_resp.groups[0].members.len(), 2);

    let lg_resp: ListGroupsResponse = c1
        .call(ApiKey::ListGroups, 4, &ListGroupsRequest::default())
        .await;
    assert_eq!(lg_resp.error_code, 0);
    assert!(
        lg_resp
            .groups
            .iter()
            .any(|g| g.group_id.0.as_str() == group_id)
    );

    // 6. c2 leaves -> c1's Heartbeat receives REBALANCE_IN_PROGRESS (27), c1 re-joins -> gen2.
    let leave_resp: LeaveGroupResponse = c2
        .call(
            ApiKey::LeaveGroup,
            4,
            &LeaveGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_members(vec![
                    MemberIdentity::default().with_member_id(StrBytes::from_string(m2)),
                ]),
        )
        .await;
    assert_eq!(leave_resp.error_code, 0);
    assert_eq!(leave_resp.members[0].error_code, 0);

    let hb_rebal: HeartbeatResponse = c1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(gen1)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb_rebal.error_code, 27); // REBALANCE_IN_PROGRESS

    let j1_gen2: JoinGroupResponse = c1
        .call(ApiKey::JoinGroup, 7, &make_join(&m1, b"sub1"))
        .await;
    assert_eq!(j1_gen2.error_code, 0);
    assert_eq!(j1_gen2.generation_id, gen1 + 1);
    assert_eq!(j1_gen2.members.len(), 1);

    // 7. Coordinator failover: stop the owning broker and fail over to the surviving broker.
    let owner_idx = (owner_broker_id - 1) as usize;
    let survivor_idx = if owner_idx == 0 { 1 } else { 0 };
    let stopped_broker = cluster.brokers[owner_idx].take().unwrap();
    stopped_broker.stop().await;

    let survivor_addr = cluster.broker_addr(survivor_idx);
    let mut fail_cli = RawKafkaClient::connect(&survivor_addr).await;

    let fc2: FindCoordinatorResponse = fail_cli
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str(group_id)]),
        )
        .await;
    assert_eq!(fc2.coordinators[0].error_code, 0);
    assert_eq!(fc2.coordinators[0].node_id.0, (survivor_idx + 1) as i32);

    // Committed offset 42 survived coordinator failover via MySQL!
    let of_after: OffsetFetchResponse = fail_cli
        .call(
            ApiKey::OffsetFetch,
            8,
            &OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("events")))
                            .with_partition_indexes(vec![0]),
                    ])),
            ]),
        )
        .await;
    assert_eq!(of_after.groups[0].error_code, 0);
    assert_eq!(
        of_after.groups[0].topics[0].partitions[0].committed_offset,
        42
    );

    // New JoinGroup on survivor advances generation monotonically (> gen1 + 1).
    let j_fail_init: JoinGroupResponse = fail_cli
        .call(ApiKey::JoinGroup, 7, &make_join("", b"sub-after-failover"))
        .await;
    assert_eq!(j_fail_init.error_code, 79);
    let m_after = j_fail_init.member_id.to_string();
    let j_fail: JoinGroupResponse = fail_cli
        .call(
            ApiKey::JoinGroup,
            7,
            &make_join(&m_after, b"sub-after-failover"),
        )
        .await;
    assert_eq!(j_fail.error_code, 0);
    assert!(
        j_fail.generation_id > j1_gen2.generation_id,
        "generation must advance monotonically across coordinator failover: {} <= {}",
        j_fail.generation_id,
        j1_gen2.generation_id
    );

    cluster.stop().await;
}
