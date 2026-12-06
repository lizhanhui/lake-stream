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
        for server in self.brokers.drain(..).flatten() {
            server.stop().await;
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
        CreatableTopic::default()
            .with_name(TopicName(StrBytes::from_static_str(
                "custom-retention-rejected",
            )))
            .with_num_partitions(1)
            .with_replication_factor(2)
            .with_configs(vec![
                CreatableTopicConfig::default()
                    .with_name(StrBytes::from_static_str("retention.ms"))
                    .with_value(Some(StrBytes::from_static_str("12345"))),
            ]),
    ]);
    let ct_resp: CreateTopicsResponse = client.call(ApiKey::CreateTopics, 7, &ct_req).await;
    assert_eq!(ct_resp.topics[0].error_code, 0);
    assert_eq!(ct_resp.topics[1].error_code, 0);
    assert_eq!(ct_resp.topics[2].error_code, 40); // INVALID_CONFIG (cleanup.policy=compact)
    assert_eq!(ct_resp.topics[3].error_code, 40); // INVALID_CONFIG (custom retention.ms, KB-002)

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
    let raw_lat = pd.records.clone().unwrap();
    // KB-006: Assert numeric `maxTimestamp` inside the raw RecordBatch v2 header (`bytes[35..43]`)
    // matches the server-assigned LogAppendTime (this is what Java & librdkafka read for LogAppendTime).
    let raw_max_ts = i64::from_be_bytes(raw_lat[35..43].try_into().unwrap());
    assert_eq!(raw_max_ts, server_lat_ts);
    let mut rec_bytes = raw_lat;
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

    // KB-007: OffsetCommit while in CompletingRebalance (before SyncGroup) must fail with REBALANCE_IN_PROGRESS (27).
    let oc_rebal: OffsetCommitResponse = c1
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id_or_member_epoch(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("events")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(50),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_rebal.topics[0].partitions[0].error_code, 27);

    // Complete SyncGroup for gen2 so the group is persisted as Stable with member `m1`.
    let s1_gen2: SyncGroupResponse = c1
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone()))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from_string(m1.clone()))
                        .with_assignment(Bytes::from_static(b"assign-p0-p1")),
                ]),
        )
        .await;
    assert_eq!(s1_gen2.error_code, 0);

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

    // KB-003: DescribeGroups on the cold survivor MUST return persisted member `m1` from MySQL!
    let dg_after: DescribeGroupsResponse = fail_cli
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default()
                .with_groups(vec![GroupId(StrBytes::from_static_str(group_id))]),
        )
        .await;
    assert_eq!(dg_after.groups[0].error_code, 0);
    assert_eq!(dg_after.groups[0].group_state.as_str(), "Stable");
    assert_eq!(dg_after.groups[0].members.len(), 1);
    assert_eq!(
        dg_after.groups[0].members[0].member_id.as_str(),
        m1.as_str()
    );

    // KB-003: Existing member `m1`'s Heartbeat succeeds with ERR_NONE on the new coordinator
    // without losing its membership or assignment!
    let hb_after_failover: HeartbeatResponse = fail_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(group_id)))
                .with_generation_id(j1_gen2.generation_id)
                .with_member_id(StrBytes::from_string(m1.clone())),
        )
        .await;
    assert_eq!(hb_after_failover.error_code, 0);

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

    // KIP-345 static membership fast-rejoin preserves generation without triggering a rebalance (`KB-007`).
    let static_gid = "cg-static-kip345";
    let static_join = |mid: &str| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_member_id(StrBytes::from_string(mid.to_string()))
            .with_group_instance_id(Some(StrBytes::from_static_str("inst-1")))
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"static-sub")),
            ])
    };
    let sj1: JoinGroupResponse = fail_cli.call(ApiKey::JoinGroup, 7, &static_join("")).await;
    assert_eq!(sj1.error_code, 0);
    let sgen = sj1.generation_id;
    let sm1 = sj1.member_id.to_string();
    let ss1: SyncGroupResponse = fail_cli
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
                .with_generation_id(sgen)
                .with_member_id(StrBytes::from_string(sm1.clone()))
                .with_group_instance_id(Some(StrBytes::from_static_str("inst-1")))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(StrBytes::from_string(sm1.clone()))
                        .with_assignment(Bytes::from_static(b"static-assign")),
                ]),
        )
        .await;
    assert_eq!(ss1.error_code, 0);

    // Static member restarts with empty member_id and same group_instance_id -> keeps generation!
    let sj2: JoinGroupResponse = fail_cli.call(ApiKey::JoinGroup, 7, &static_join("")).await;
    assert_eq!(sj2.error_code, 0);
    assert_eq!(
        sj2.generation_id, sgen,
        "KIP-345 static rejoin must keep generation"
    );
    assert_ne!(sj2.member_id.as_str(), sm1.as_str());
    // Old member_id is now fenced (`FENCED_INSTANCE_ID = 82`).
    let hb_fenced: HeartbeatResponse = fail_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(static_gid)))
                .with_generation_id(sgen)
                .with_member_id(StrBytes::from_string(sm1))
                .with_group_instance_id(Some(StrBytes::from_static_str("inst-1"))),
        )
        .await;
    assert_eq!(hb_fenced.error_code, 82);

    cluster.stop().await;
}

/// Regression test covering `KB-003` (incarnation fencing -> NOT_COORDINATOR),
/// `KB-005` (`/readyz` check + per-API error & latency Prometheus metrics),
/// `KB-006` (KIP-74 multi-partition `max_bytes` cap + idempotent producer opt-out failure).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_fencing_readiness_kip74_metrics_and_idempotence_opt_out() {
    let cluster = TestCluster::start(1).await;
    let addr = cluster.broker_addr(0);
    let broker_ctx = cluster.brokers[0].as_ref().unwrap().context().clone();

    // 1. Healthy broker passes full readiness check (MySQL + incarnation + StreamManager).
    broker_core::metrics::check_readiness(&broker_ctx)
        .await
        .expect("healthy broker must be ready");

    // 2. KIP-74 multi-partition `max_bytes` cap test.
    let mut cli = RawKafkaClient::connect(&addr).await;
    let ct: CreateTopicsResponse = cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("kip74-topic")))
                    .with_num_partitions(2)
                    .with_replication_factor(2),
            ]),
        )
        .await;
    assert_eq!(ct.topics[0].error_code, 0);

    let big_payload = "x".repeat(400);
    for p in 0..2 {
        let b = encode_batch(&[(1000, "k", &big_payload)], Compression::None);
        let pr: ProduceResponse = cli
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("kip74-topic")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(p)
                                    .with_records(Some(b)),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }

    // Request both partitions with response `max_bytes = 50` (smaller than one 470B batch):
    // KIP-74 guarantees partition 0 STILL gets its complete batch, while partition 1 is capped empty!
    let fresp: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(50)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("kip74-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024),
                            FetchPartition::default()
                                .with_partition(1)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024),
                        ]),
                ]),
        )
        .await;
    assert!(
        !fresp.responses[0].partitions[0]
            .records
            .as_ref()
            .unwrap()
            .is_empty()
    );
    assert!(
        fresp.responses[0].partitions[1]
            .records
            .as_ref()
            .unwrap()
            .is_empty()
    );
    // KB2-001: Byte-capped unread partition 1 MUST still report its real high_watermark (1),
    // NOT fetch_offset (0), so consumers know unread data remains!
    assert_eq!(fresp.responses[0].partitions[1].error_code, 0);
    assert_eq!(fresp.responses[0].partitions[1].high_watermark, 1);
    assert_eq!(fresp.responses[0].partitions[1].log_start_offset, 0);

    // KBC-009: A second Fetch on the same connection rotates the first-served partition so
    // partition 1 is not starved when `max_bytes` only fits one batch.
    let fresp2: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(50)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("kip74-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024),
                            FetchPartition::default()
                                .with_partition(1)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024),
                        ]),
                ]),
        )
        .await;
    assert!(
        fresp2.responses[0].partitions[0]
            .records
            .as_ref()
            .unwrap()
            .is_empty(),
        "second rotated Fetch must serve partition 1 first and cap partition 0"
    );
    assert!(
        !fresp2.responses[0].partitions[1]
            .records
            .as_ref()
            .unwrap()
            .is_empty(),
        "second rotated Fetch must serve partition 1 without starvation"
    );
    assert_eq!(fresp2.responses[0].partitions[0].high_watermark, 1);

    // 3. KB-005: Per-API labeled Prometheus metrics & latency histograms are populated.
    let prom = broker_ctx.metrics.render_prometheus();
    assert!(
        prom.contains("lake_broker_kafka_api_responses_total{api=\"Produce\",error_code=\"0\"}")
    );
    assert!(prom.contains("lake_broker_kafka_request_duration_us_count{api=\"Fetch\"}"));

    // 4. KB-006: Default idempotent confluent-kafka producer fails cleanly when InitProducerId is omitted.
    {
        let mut prod_props = HashMap::new();
        prod_props.insert("bootstrap.servers".into(), addr.clone());
        prod_props.insert("enable.idempotence".into(), "true".into());
        prod_props.insert("max.block.ms".into(), "1500".into());
        let producer: KafkaProducer<String, String> = KafkaProducer::new(
            ProducerConfig::new(&prod_props).unwrap(),
            StringSerializer::new(),
            StringSerializer::new(),
        )
        .unwrap();
        let rec = ProducerRecord::with_partition_key(
            "kip74-topic".to_string(),
            Some(0),
            Some("k".to_string()),
            Some("v".to_string()),
        )
        .unwrap();
        let send_outcome = tokio::time::timeout(Duration::from_secs(4), async {
            match producer.send(rec).await {
                Ok(fut) => fut.get().await.map(|_| ()),
                Err(e) => Err(e),
            }
        })
        .await
        .expect("idempotent producer should fail fast instead of hanging");
        assert!(
            send_outcome.is_err(),
            "idempotent producer must fail cleanly when InitProducerId is omitted"
        );
        let _ = producer.close().await;
    }

    // 5. KB-003 & KB-005: Incarnation fencing in MySQL causes heartbeat to detect loss,
    // `/readyz` to return Err (503), and coordinator RPCs to return NOT_COORDINATOR (16).
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&cluster.mysql_url)
        .await
        .unwrap();
    sqlx::query("UPDATE broker_node SET incarnation_id = incarnation_id + 1 WHERE broker_id = 1")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;

    // Wait for background heartbeat tick (500ms) to detect fencing.
    let fence_deadline = Instant::now() + Duration::from_secs(3);
    while broker_ctx.registry.is_registered_alive() && Instant::now() < fence_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !broker_ctx.registry.is_registered_alive(),
        "fenced broker must mark itself not alive"
    );
    assert!(
        broker_core::metrics::check_readiness(&broker_ctx)
            .await
            .is_err(),
        "fenced broker must fail /readyz"
    );

    let j_fenced: JoinGroupResponse = cli
        .call(
            ApiKey::JoinGroup,
            7,
            &JoinGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("fenced-group")))
                .with_session_timeout_ms(10_000)
                .with_rebalance_timeout_ms(10_000)
                .with_protocol_type(StrBytes::from_static_str("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range"))
                        .with_metadata(Bytes::from_static(b"sub")),
                ]),
        )
        .await;
    assert_eq!(j_fenced.error_code, 16); // NOT_COORDINATOR

    cluster.stop().await;
}

/// Regression test for Kubernetes `Deployment` + shared VIP mode (`KB-008`):
/// - Two stateless `lake-broker` pods both advertise the same virtual VIP (`kafka.vip.local:9092`)
///   in `Metadata` and `FindCoordinator`, while registering their own internal addresses in MySQL.
/// - Consumer 1 connects to Broker 0 while Consumer 2 connects to Broker 1 (simulating L4 VIP load
///   balancing landing on different pods!).
/// - Non-owner pods transparently forward `JoinGroup`/`SyncGroup`/`Heartbeat`/`OffsetCommit`/`OffsetFetch`
///   to the rendezvous owner pod so both consumers join the same generation and receive assignments!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_stateless_deployment_vip_mode_and_coordinator_forwarding() {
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
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-vip-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..Default::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut brokers = Vec::new();
    for _ in 0..2 {
        let srv = KafkaServer::start(BrokerConfig {
            broker_id: 0, // auto-allocated per pod, just like Kubernetes Deployment
            bind_ip: "127.0.0.1".into(),
            advertise_host: Some("127.0.0.1".into()),
            kafka_port: 0,
            advertise_vip: Some("kafka.vip.local".into()),
            advertise_vip_port: Some(9092),
            health_port: 0,
            stream_manager_addrs: vec![sm_addr.clone()],
            default_replication_factor: 1,
            default_storage_class: 1,
            group_initial_rebalance_delay_ms: 40,
            ..Default::default()
        })
        .await
        .expect("start vip broker");
        brokers.push(srv);
    }
    for b in &brokers {
        let _ = b.context().registry.refresh_now().await;
    }

    let mut cli0 = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let mut cli1 = RawKafkaClient::connect(&brokers[1].addr().to_string()).await;

    // 1. Metadata & FindCoordinator from EITHER pod advertise the single shared VIP (not pod IPs!).
    let md: kafka_protocol::messages::MetadataResponse = cli0
        .call(
            ApiKey::Metadata,
            12,
            &kafka_protocol::messages::MetadataRequest::default(),
        )
        .await;
    assert_eq!(md.brokers.len(), 1);
    assert_eq!(md.brokers[0].node_id.0, 1);
    assert_eq!(md.brokers[0].host.as_str(), "kafka.vip.local");
    assert_eq!(md.brokers[0].port, 9092);

    let fc: FindCoordinatorResponse = cli1
        .call(
            ApiKey::FindCoordinator,
            4,
            &FindCoordinatorRequest::default()
                .with_key_type(0)
                .with_coordinator_keys(vec![StrBytes::from_static_str("vip-group")]),
        )
        .await;
    assert_eq!(fc.coordinators[0].node_id.0, 1);
    assert_eq!(fc.coordinators[0].host.as_str(), "kafka.vip.local");
    assert_eq!(fc.coordinators[0].port, 9092);

    // 2. Consumer 1 hits Broker 0 and Consumer 2 hits Broker 1 -> transparent pod-to-pod forwarding
    // converges both consumers onto the single rendezvous coordinator owner!
    let make_join = |mid: &str, meta: &'static [u8]| {
        JoinGroupRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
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

    let j1_init: JoinGroupResponse = cli0.call(ApiKey::JoinGroup, 7, &make_join("", b"s1")).await;
    assert_eq!(j1_init.error_code, 79);
    let m1 = j1_init.member_id.to_string();

    let j2_init: JoinGroupResponse = cli1.call(ApiKey::JoinGroup, 7, &make_join("", b"s2")).await;
    assert_eq!(j2_init.error_code, 79);
    let m2 = j2_init.member_id.to_string();

    let j1_req = make_join(&m1, b"s1");
    let j2_req = make_join(&m2, b"s2");
    let (j1, j2): (JoinGroupResponse, JoinGroupResponse) = tokio::join!(
        cli0.call(ApiKey::JoinGroup, 7, &j1_req),
        cli1.call(ApiKey::JoinGroup, 7, &j2_req),
    );
    assert_eq!(j1.error_code, 0);
    assert_eq!(j2.error_code, 0);
    assert_eq!(j1.generation_id, j2.generation_id);
    assert_eq!(j1.leader, j2.leader);

    let leader = j1.leader.to_string();
    let assigns = vec![
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m1.clone()))
            .with_assignment(Bytes::from_static(b"vip-p0")),
        SyncGroupRequestAssignment::default()
            .with_member_id(StrBytes::from_string(m2.clone()))
            .with_assignment(Bytes::from_static(b"vip-p1")),
    ];
    let s1_req = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
        .with_generation_id(j1.generation_id)
        .with_member_id(StrBytes::from_string(m1.clone()))
        .with_assignments(if leader == m1 {
            assigns.clone()
        } else {
            vec![]
        });
    let s2_req = SyncGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
        .with_generation_id(j2.generation_id)
        .with_member_id(StrBytes::from_string(m2.clone()))
        .with_assignments(if leader == m2 { assigns } else { vec![] });
    let (s1, s2): (SyncGroupResponse, SyncGroupResponse) = tokio::join!(
        cli0.call(ApiKey::SyncGroup, 5, &s1_req),
        cli1.call(ApiKey::SyncGroup, 5, &s2_req),
    );
    assert_eq!(s1.error_code, 0);
    assert_eq!(s2.error_code, 0);
    assert_eq!(s1.assignment, Bytes::from_static(b"vip-p0"));
    assert_eq!(s2.assignment, Bytes::from_static(b"vip-p1"));

    // Heartbeat from either pod succeeds via transparent forwarding!
    let hb0: HeartbeatResponse = cli0
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j1.generation_id)
                .with_member_id(StrBytes::from_string(m1)),
        )
        .await;
    assert_eq!(hb0.error_code, 0);
    let hb1: HeartbeatResponse = cli1
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j2.generation_id)
                .with_member_id(StrBytes::from_string(m2)),
        )
        .await;
    assert_eq!(hb1.error_code, 0);

    // KB2-002: Verify 1-hop loop guard + forwarded error-code metrics accounting.
    let non_owner_idx = if brokers[0]
        .context()
        .registry
        .is_local_group_coordinator("vip-group")
    {
        1
    } else {
        0
    };
    let non_owner_addr = brokers[non_owner_idx].addr().to_string();

    // 1) Forwarded Heartbeat with unknown member_id -> returns UNKNOWN_MEMBER_ID (25) AND records error_code=25 on forwarding pod!
    let mut non_owner_cli = RawKafkaClient::connect(&non_owner_addr).await;
    let bad_hb: HeartbeatResponse = non_owner_cli
        .call(
            ApiKey::Heartbeat,
            4,
            &HeartbeatRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
                .with_generation_id(j1.generation_id)
                .with_member_id(StrBytes::from_static_str("nonexistent-member")),
        )
        .await;
    assert_eq!(bad_hb.error_code, 25);
    let prom_fwd = brokers[non_owner_idx].context().metrics.render_prometheus();
    assert!(
        prom_fwd
            .contains("lake_broker_kafka_api_responses_total{api=\"Heartbeat\",error_code=\"25\"}"),
        "KB2-002: forwarded error code must be counted in forwarding broker metrics: {prom_fwd}"
    );

    // 2) Connection prefixed with INTERNAL_FORWARD_MAGIC to non-owner pod MUST NOT forward again
    //    (1-hop cap -> returns NOT_COORDINATOR = 16 directly instead of looping!).
    {
        let mut raw_stream = TcpStream::connect(&non_owner_addr).await.unwrap();
        raw_stream.set_nodelay(true).unwrap();
        raw_stream
            .write_all(&protocol_kafka::forward::INTERNAL_FORWARD_MAGIC)
            .await
            .unwrap();
        let req_hdr_ver = ApiKey::Heartbeat.request_header_version(4);
        let resp_hdr_ver = ApiKey::Heartbeat.response_header_version(4);
        let hdr = RequestHeader::default()
            .with_request_api_key(ApiKey::Heartbeat as i16)
            .with_request_api_version(4)
            .with_correlation_id(99)
            .with_client_id(Some(StrBytes::from_static_str("hop-test")));
        let body = HeartbeatRequest::default()
            .with_group_id(GroupId(StrBytes::from_static_str("vip-group")))
            .with_generation_id(j1.generation_id)
            .with_member_id(StrBytes::from_static_str("m-hop"));
        let mut buf = BytesMut::new();
        buf.put_u32(0);
        hdr.encode(&mut buf, req_hdr_ver).unwrap();
        body.encode(&mut buf, 4).unwrap();
        let flen = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&flen.to_be_bytes());
        raw_stream.write_all(&buf).await.unwrap();
        raw_stream.flush().await.unwrap();

        let mut lbuf = [0u8; 4];
        raw_stream.read_exact(&mut lbuf).await.unwrap();
        let rlen = u32::from_be_bytes(lbuf) as usize;
        let mut rbytes = BytesMut::zeroed(rlen);
        raw_stream.read_exact(&mut rbytes).await.unwrap();
        let mut rbuf = rbytes.freeze();
        let rhdr = ResponseHeader::decode(&mut rbuf, resp_hdr_ver).unwrap();
        assert_eq!(rhdr.correlation_id, 99);
        let rresp = HeartbeatResponse::decode(&mut rbuf, 4).unwrap();
        assert_eq!(
            rresp.error_code, 16,
            "KB2-002: second-hop forwarded connection must return NOT_COORDINATOR without forwarding"
        );
    }

    for b in brokers {
        b.stop().await;
    }
    en.stop().await;
    sm.stop().await;
}

/// Regression test covering `KB-001` (cold S3 Fetch returns live stream HWM, NOT flushed extent's
/// `end_offset`), `KB-002` (after retention GC advances `trim_offset`, Fetch returns `OFFSET_OUT_OF_RANGE`
/// below trim and `log_start_offset == trim_offset` on Fetch & Produce), and `KB-004` (`DeleteTopics`
/// deletes S3 objects and evicts EN memory).
///
/// Runs against local S3 (e.g. PGSTY Silo on `:9000` via `AWS_ENDPOINT_URL`) and skips cleanly if
/// S3 is not configured/reachable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_s3_cold_fetch_hwm_trim_offset_and_delete_cleanup() {
    support::init_logging("warn");
    if std::env::var_os("AWS_ENDPOINT_URL").is_none() && std::env::var_os("AWS_PROFILE").is_none() {
        eprintln!("skipping S3 cold Kafka Fetch test: set AWS_ENDPOINT_URL + credentials to run");
        return;
    }

    let bucket = std::env::var("S3_BUCKET").unwrap_or_else(|_| "lake-stream-test".to_string());
    let namespace = format!("kafka-s3-test-{}", std::process::id());
    let probe_cfg = ExtentNodeConfig {
        s3_bucket: bucket.clone(),
        s3_namespace: namespace.clone(),
        s3_path_style: true,
        ..Default::default()
    };
    let s3 = extent_node::s3::S3Client::new(&probe_cfg)
        .await
        .expect("S3Client init");
    if s3
        .upload(&format!("{namespace}/_probe"), Bytes::from_static(b"ok"))
        .await
        .is_err()
    {
        eprintln!("skipping S3 cold Kafka Fetch test: S3 endpoint unreachable");
        return;
    }
    let _ = s3.delete_object(&format!("{namespace}/_probe")).await;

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
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-kafka-s3-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        s3_bucket: bucket,
        s3_namespace: namespace,
        s3_path_style: true,
        s3_compression: "lz4".into(),
        flushed_cache_ttl_secs: 1,
        ..Default::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let broker = KafkaServer::start(BrokerConfig {
        broker_id: 1,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        default_replication_factor: 1,
        default_storage_class: 0, // StorageClass::S3
        ..Default::default()
    })
    .await
    .expect("start broker");

    let mut cli = RawKafkaClient::connect(&broker.addr().to_string()).await;
    let ct: CreateTopicsResponse = cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
        )
        .await;
    assert_eq!(ct.topics[0].error_code, 0);

    // Produce 5 single-record batches in epoch 1 (offsets 0..5).
    for i in 0..5 {
        let b = encode_batch(&[(1000 + i, "k", &format!("cold-{i}"))], Compression::None);
        let pr: ProduceResponse = cli
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(b)),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }

    // Seal epoch 1, wait for S3 flush + TTL eviction from EN RAM.
    let topic_info = broker
        .context()
        .catalog
        .get_topic("cold-s3-topic")
        .await
        .unwrap()
        .unwrap();
    let stream_id = topic_info.stream_id_for_partition(0).unwrap();
    let sm_cli = client::StreamClient::connect(&sm_addr).await.unwrap();
    let (ep2, _) = sm_cli
        .seal(stream_id, common::types::Epoch(1))
        .await
        .unwrap();
    assert_eq!(ep2, common::types::Epoch(2));

    let flush_deadline = Instant::now() + Duration::from_secs(15);
    let mut flushed_s3_key = None;
    while Instant::now() < flush_deadline {
        let exts = sm_cli.describe_stream(stream_id, 0).await.unwrap();
        if let Some(flushed) = exts
            .iter()
            .find(|e| e.state == common::types::ExtentState::Flushed && e.s3_key.is_some())
        {
            flushed_s3_key = flushed.s3_key.clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let flushed_s3_key = flushed_s3_key.expect("extent 1 must flush to S3");

    // Produce 5 more batches in epoch 2 (offsets 5..10), then let extent 1 evict from EN RAM.
    for i in 5..10 {
        let b = encode_batch(&[(2000 + i, "k", &format!("hot-{i}"))], Compression::None);
        let pr: ProduceResponse = cli
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(b)),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    // Verify Metadata v7 advertises epoch 2 after producing in epoch 2 (`KB2-004`).
    let md_before: kafka_protocol::messages::MetadataResponse = cli
        .call(
            ApiKey::Metadata,
            7,
            &kafka_protocol::messages::MetadataRequest::default().with_topics(Some(vec![
                kafka_protocol::messages::metadata_request::MetadataRequestTopic::default()
                    .with_name(Some(TopicName(StrBytes::from_static_str("cold-s3-topic")))),
            ])),
        )
        .await;
    assert_eq!(md_before.topics[0].partitions[0].leader_epoch, 2);

    // 1. KB-001: Cold S3 Fetch of offset=0 with small max_bytes (returns 1 batch strictly from
    // Flushed extent [0..5)) MUST report high_watermark == 10 (live stream tail), NOT 5!
    let cold_fetch: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(10) // KIP-74 returns exactly 1 batch from S3 extent [0..5)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(10),
                        ]),
                ]),
        )
        .await;
    let cold_pd = &cold_fetch.responses[0].partitions[0];
    assert_eq!(cold_pd.error_code, 0);
    assert_eq!(
        cold_pd.high_watermark, 10,
        "KB-001: cold S3 Fetch must publish live stream HWM (10), not flushed extent end (5)"
    );
    assert_eq!(cold_pd.log_start_offset, 0);
    assert!(!cold_pd.records.as_ref().unwrap().is_empty());

    // KB2-004: Historical cold Fetch from epoch 1 extent MUST NOT regress Metadata leader_epoch below 2!
    let md_after_cold: kafka_protocol::messages::MetadataResponse = cli
        .call(
            ApiKey::Metadata,
            7,
            &kafka_protocol::messages::MetadataRequest::default().with_topics(Some(vec![
                kafka_protocol::messages::metadata_request::MetadataRequestTopic::default()
                    .with_name(Some(TopicName(StrBytes::from_static_str("cold-s3-topic")))),
            ])),
        )
        .await;
    assert_eq!(
        md_after_cold.topics[0].partitions[0].leader_epoch, 2,
        "KB2-004: cold read of epoch 1 extent must not lower advertised leader_epoch"
    );

    // 2. KB-002: Run StreamManager retention GC to trim extent 1 (trim_offset -> 5).
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET flushed_at = NOW(3) - INTERVAL 7200 SECOND WHERE stream_id = ? AND state = 3",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    let gc = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc.extents_pruned, 1);

    // Expire broker's 5s trim TTL immediately to assert immediate post-TTL behavior.
    broker
        .context()
        .log_manager
        .invalidate_trim_cache(stream_id);

    // Fetch below trim_offset (0 < 5) must return OFFSET_OUT_OF_RANGE (1)!
    let trimmed_fetch: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    assert_eq!(trimmed_fetch.responses[0].partitions[0].error_code, 1);

    // Fetch at trim_offset (5) succeeds with log_start_offset == 5 and high_watermark == 10!
    let retained_fetch: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(5)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    let ret_pd = &retained_fetch.responses[0].partitions[0];
    assert_eq!(ret_pd.error_code, 0);
    assert_eq!(ret_pd.log_start_offset, 5);
    assert_eq!(ret_pd.high_watermark, 10);

    // ProduceResponse also reports log_start_offset == 5, matching ListOffsets(-2) == 5!
    let pr_after_trim: ProduceResponse = cli
        .call(
            ApiKey::Produce,
            9,
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("cold-s3-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(encode_batch(
                                    &[(3000, "k", "after-trim")],
                                    Compression::None,
                                ))),
                        ]),
                ]),
        )
        .await;
    assert_eq!(
        pr_after_trim.responses[0].partition_responses[0].log_start_offset,
        5
    );

    // KB2-003: Also seal epoch 2 so a live flushed S3 object exists at DeleteTopics time,
    // then verify DeleteTopics deletes the S3 object itself (without manual cleanup)!
    let (ep3, _) = sm_cli
        .seal(stream_id, common::types::Epoch(2))
        .await
        .unwrap();
    assert_eq!(ep3, common::types::Epoch(3));
    let flush2_deadline = Instant::now() + Duration::from_secs(15);
    let mut flushed_s3_key_2 = None;
    while Instant::now() < flush2_deadline {
        let exts = sm_cli.describe_stream(stream_id, 0).await.unwrap();
        if let Some(flushed) = exts
            .iter()
            .find(|e| e.state == common::types::ExtentState::Flushed && e.s3_key.is_some())
        {
            flushed_s3_key_2 = flushed.s3_key.clone();
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let flushed_s3_key_2 = flushed_s3_key_2.expect("extent 2 must flush to S3");
    assert!(s3.exists(&flushed_s3_key_2).await);

    let del_resp: DeleteTopicsResponse = cli
        .call(
            ApiKey::DeleteTopics,
            6,
            &DeleteTopicsRequest::default().with_topics(vec![
                kafka_protocol::messages::delete_topics_request::DeleteTopicState::default()
                    .with_name(Some(TopicName(StrBytes::from_static_str("cold-s3-topic")))),
            ]),
        )
        .await;
    assert_eq!(del_resp.responses[0].error_code, 0);
    assert!(
        !s3.exists(&flushed_s3_key_2).await,
        "KB2-003: DeleteTopics must delete flushed S3 objects before returning success"
    );
    // Clean up trimmed extent 1 object from earlier GC step.
    let _ = s3.delete_object(&flushed_s3_key).await;

    broker.stop().await;
    en.stop().await;
    sm.stop().await;
}

/// Verifies cancellation-safe pipelined TCP framing under fragmented writes (`KBC-001`)
/// and Slowloris partial-frame read timeout without upfront 50 MiB allocation (`KBC-007`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_pipelined_fragmented_tcp_requests_and_slowloris_timeout() {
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
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-pipe-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..Default::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let broker = KafkaServer::start(BrokerConfig {
        broker_id: 1,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        default_replication_factor: 1,
        default_storage_class: 1,
        frame_read_timeout_ms: 350,
        // Tight 8 KiB in-flight request budget (`< 16 * 3.1 KiB = ~50 KiB`) exercises
        // `in_flight_byte_sem` exhaustion on a single pipelined socket to verify that
        // waiting for permits never blocks `in_flight.next()` from draining & releasing permits!
        max_in_flight_request_bytes: 8 * 1024,
        max_request_bytes: 8 * 1024,
        ..Default::default()
    })
    .await
    .expect("start broker");

    let addr = broker.addr().to_string();
    let mut setup_cli = RawKafkaClient::connect(&addr).await;
    let ct: CreateTopicsResponse = setup_cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("pipelined-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
        )
        .await;
    assert_eq!(ct.topics[0].error_code, 0);

    // 1. Pipeline 16 multi-KiB ProduceRequests over one TCP socket, writing in fragmented
    //    100-byte chunks with yields so earlier in-flight responses complete mid-read (`KBC-001`).
    let num_reqs = 16i32;
    let stream = TcpStream::connect(&addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut rd, mut wr) = stream.into_split();

    let writer_task = tokio::spawn(async move {
        let req_hdr_ver = ApiKey::Produce.request_header_version(9);
        let payload = "p".repeat(3000);
        for i in 0..num_reqs {
            let batch = encode_batch(&[(1000 + i as i64, "k", &payload)], Compression::None);
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("pipelined-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(9)
                .with_correlation_id(100 + i)
                .with_client_id(Some(StrBytes::from_static_str("pipe-writer")));
            let mut frame = BytesMut::new();
            frame.put_u32(0);
            hdr.encode(&mut frame, req_hdr_ver).unwrap();
            req.encode(&mut frame, 9).unwrap();
            let flen = (frame.len() - 4) as u32;
            frame[0..4].copy_from_slice(&flen.to_be_bytes());

            for chunk in frame.chunks(100) {
                wr.write_all(chunk).await.unwrap();
                tokio::task::yield_now().await;
            }
        }
        wr.flush().await.unwrap();
    });

    let resp_hdr_ver = ApiKey::Produce.response_header_version(9);
    for i in 0..num_reqs {
        let mut lbuf = [0u8; 4];
        rd.read_exact(&mut lbuf).await.unwrap();
        let rlen = u32::from_be_bytes(lbuf) as usize;
        let mut body = BytesMut::zeroed(rlen);
        rd.read_exact(&mut body).await.unwrap();
        let mut rbuf = body.freeze();
        let rhdr = ResponseHeader::decode(&mut rbuf, resp_hdr_ver).unwrap();
        assert_eq!(
            rhdr.correlation_id,
            100 + i,
            "pipelined responses must arrive in strict FIFO order"
        );
        let presp = ProduceResponse::decode(&mut rbuf, 9).unwrap();
        let pr = &presp.responses[0].partition_responses[0];
        assert_eq!(pr.error_code, 0);
        assert_eq!(pr.base_offset, i as i64);
    }
    writer_task.await.unwrap();

    // 2. Single-socket burst exceeding `max_in_flight_request_bytes` (8 KiB budget vs 8 * ~3.2 KiB = ~26 KiB
    //    written in one burst BEFORE reading any response): verifies `pending_frame` + `tokio::select!`
    //    semaphore acquisition never blocks `in_flight.next()` from draining & releasing permits!
    {
        let burst_reqs = 8i32;
        let mut burst_stream = TcpStream::connect(&addr).await.unwrap();
        burst_stream.set_nodelay(true).unwrap();
        let req_hdr_ver = ApiKey::Produce.request_header_version(9);
        let payload = "b".repeat(3000);
        let mut all_frames = BytesMut::new();
        for i in 0..burst_reqs {
            let batch = encode_batch(&[(2000 + i as i64, "k", &payload)], Compression::None);
            let req = ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("pipelined-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(9)
                .with_correlation_id(200 + i)
                .with_client_id(Some(StrBytes::from_static_str("burst-writer")));
            let mut frame = BytesMut::new();
            frame.put_u32(0);
            hdr.encode(&mut frame, req_hdr_ver).unwrap();
            req.encode(&mut frame, 9).unwrap();
            let flen = (frame.len() - 4) as u32;
            frame[0..4].copy_from_slice(&flen.to_be_bytes());
            all_frames.extend_from_slice(&frame);
        }
        burst_stream.write_all(&all_frames).await.unwrap();
        burst_stream.flush().await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            for i in 0..burst_reqs {
                let mut lbuf = [0u8; 4];
                burst_stream.read_exact(&mut lbuf).await.unwrap();
                let rlen = u32::from_be_bytes(lbuf) as usize;
                let mut body = BytesMut::zeroed(rlen);
                burst_stream.read_exact(&mut body).await.unwrap();
                let mut rbuf = body.freeze();
                let rhdr = ResponseHeader::decode(&mut rbuf, resp_hdr_ver).unwrap();
                assert_eq!(rhdr.correlation_id, 200 + i);
                let presp = ProduceResponse::decode(&mut rbuf, 9).unwrap();
                assert_eq!(presp.responses[0].partition_responses[0].error_code, 0);
            }
        })
        .await
        .expect("byte-budget backpressured burst must drain without self-deadlock");
    }

    // 3. Pipeline > MAX_IN_FLIGHT_PER_CONN (34 frames) behind a 600ms long-poll Fetch (> 350ms
    //    frame_read_timeout_ms): verifies server-side pipeline backpressure pauses the Slowloris
    //    timer instead of falsely disconnecting a healthy client!
    {
        let mut bp_stream = TcpStream::connect(&addr).await.unwrap();
        bp_stream.set_nodelay(true).unwrap();
        let mut buf = BytesMut::new();

        // Frame #0: long-poll Fetch waiting 600ms (> 350ms frame_read_timeout_ms) for unreachable min_bytes.
        let f_hdr = RequestHeader::default()
            .with_request_api_key(ApiKey::Fetch as i16)
            .with_request_api_version(12)
            .with_correlation_id(300)
            .with_client_id(Some(StrBytes::from_static_str("bp-client")));
        let f_req = FetchRequest::default()
            .with_max_wait_ms(600)
            .with_min_bytes(1024 * 1024)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str("pipelined-topic")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(24) // at current HWM -> waits full 600ms
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let mut f_frame = BytesMut::new();
        f_frame.put_u32(0);
        f_hdr
            .encode(&mut f_frame, ApiKey::Fetch.request_header_version(12))
            .unwrap();
        f_req.encode(&mut f_frame, 12).unwrap();
        let flen = (f_frame.len() - 4) as u32;
        f_frame[0..4].copy_from_slice(&flen.to_be_bytes());
        buf.extend_from_slice(&f_frame);

        // Frames #1..=33: 33 ApiVersions requests buffered right behind Frame #0 (total = 34 > 32).
        for idx in 1..=33i32 {
            let av_hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::ApiVersions as i16)
                .with_request_api_version(3)
                .with_correlation_id(300 + idx)
                .with_client_id(Some(StrBytes::from_static_str("bp-client")));
            let mut av_frame = BytesMut::new();
            av_frame.put_u32(0);
            av_hdr
                .encode(&mut av_frame, ApiKey::ApiVersions.request_header_version(3))
                .unwrap();
            ApiVersionsRequest::default()
                .encode(&mut av_frame, 3)
                .unwrap();
            let alen = (av_frame.len() - 4) as u32;
            av_frame[0..4].copy_from_slice(&alen.to_be_bytes());
            buf.extend_from_slice(&av_frame);
        }
        bp_stream.write_all(&buf).await.unwrap();
        bp_stream.flush().await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            // Read Fetch response (corr=300) + 33 ApiVersions responses (corr=301..=333).
            for expected_corr in 300..=333i32 {
                let mut lbuf = [0u8; 4];
                bp_stream.read_exact(&mut lbuf).await.unwrap();
                let rlen = u32::from_be_bytes(lbuf) as usize;
                let mut body = BytesMut::zeroed(rlen);
                bp_stream.read_exact(&mut body).await.unwrap();
                let mut rbuf = body.freeze();
                let hdr_ver = if expected_corr == 300 {
                    ApiKey::Fetch.response_header_version(12)
                } else {
                    0
                };
                let rhdr = ResponseHeader::decode(&mut rbuf, hdr_ver).unwrap();
                assert_eq!(rhdr.correlation_id, expected_corr);
            }
        })
        .await
        .expect("backpressured complete frames must not trigger false Slowloris timeout");
    }

    // 4. Genuine Slowloris partial-frame timeout: send 4 KiB length prefix (<= 8 KiB max_request_bytes)
    //    + 16 bytes and stall -> must close after ~350ms `frame_read_timeout_ms` (`KBC-007`).
    let slow_t0 = Instant::now();
    let mut slow = TcpStream::connect(&addr).await.unwrap();
    let mut slow_bytes = BytesMut::new();
    slow_bytes.put_u32(4 * 1024);
    slow_bytes.extend_from_slice(&[0u8; 16]);
    slow.write_all(&slow_bytes).await.unwrap();
    slow.flush().await.unwrap();
    let mut probe = [0u8; 1];
    let closed = tokio::time::timeout(Duration::from_secs(3), slow.read(&mut probe))
        .await
        .expect("broker must close slowloris connection on partial frame read timeout");
    assert!(
        slow_t0.elapsed() >= Duration::from_millis(250),
        "slowloris close must come from partial-frame timer (~350ms), not frame-size rejection"
    );
    assert!(
        matches!(closed, Ok(0) | Err(_)),
        "expected EOF/reset from slowloris timeout, got {closed:?}"
    );

    broker.stop().await;
    en.stop().await;
    sm.stop().await;
}

/// Verifies that after sealing & migrating an Active Primary extent onto new ExtentNodes while
/// the former Primary stays alive, a warm broker's `PartitionExtentCache` and `query_primary_offset`
/// immediately invalidate and serve the new epoch (`KBC-002`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_fetch_and_list_offsets_recover_after_primary_extent_seal_and_migration() {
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
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let mut ens = Vec::new();
    for idx in 1..=3 {
        let en = ExtentNode::start(ExtentNodeConfig {
            node_id: format!("en-mig-{idx}"),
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
    tokio::time::sleep(Duration::from_millis(600)).await;

    let mut brokers = Vec::new();
    for idx in 1..=2 {
        brokers.push(
            KafkaServer::start(BrokerConfig {
                broker_id: idx,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 2,
                default_storage_class: 1,
                ..Default::default()
            })
            .await
            .expect("start broker"),
        );
    }

    let mut b1 = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let mut b2 = RawKafkaClient::connect(&brokers[1].addr().to_string()).await;

    let ct: CreateTopicsResponse = b1
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("migrate-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(2),
            ]),
        )
        .await;
    assert_eq!(ct.topics[0].error_code, 0);

    // 1. Produce offsets 0..5 and Fetch on Broker 1 so Broker 1 caches Epoch 1 Active extent & route.
    for i in 0..5 {
        let pr: ProduceResponse = b1
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("migrate-topic")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(encode_batch(
                                        &[(1000 + i, "k", &format!("e1-{i}"))],
                                        Compression::None,
                                    ))),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }
    let warm_fetch: FetchResponse = b1
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("migrate-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    assert_eq!(warm_fetch.responses[0].partitions[0].high_watermark, 5);

    // 2. Isolate Epoch 1's Primary EN (keeping the process alive!) so Epoch 2 moves Primary elsewhere.
    let topic_info = brokers[0]
        .context()
        .catalog
        .get_topic("migrate-topic")
        .await
        .unwrap()
        .unwrap();
    let stream_id = topic_info.stream_id_for_partition(0).unwrap();
    let sm_cli = client::StreamClient::connect(&sm_addr).await.unwrap();
    let exts = sm_cli.describe_stream(stream_id, 1).await.unwrap();
    let old_primary_addr = exts[0]
        .replicas
        .iter()
        .find(|r| r.role == common::types::ROLE_PRIMARY)
        .unwrap()
        .node_addr
        .clone();
    let iso = sm_cli.isolate_node(&old_primary_addr).await.unwrap();
    assert_eq!(iso.streams_sealed, 1);

    // 3. Produce offsets 5..10 via Broker 2 (so Broker 1's cache is completely untouched!).
    for i in 5..10 {
        let pr: ProduceResponse = b2
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str("migrate-topic")))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(encode_batch(
                                        &[(2000 + i, "k", &format!("e2-{i}"))],
                                        Compression::None,
                                    ))),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(pr.responses[0].partition_responses[0].error_code, 0);
    }

    // 4. Broker 1 (with stale active_extent + stale route pointing at alive old Primary) must:
    //    (a) publish live HWM (10, NOT 5!) even on a non-empty byte-capped Fetch(0) served from
    //        the newly-sealed Epoch 1 extent,
    //    (b) NOT stall at offset 5 on Fetch(5), and
    //    (c) NOT freeze at 5 on ListOffsets(-1) (`KBC-002`)!
    let capped_stale_fetch: FetchResponse = b1
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(10)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("migrate-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(10),
                        ]),
                ]),
        )
        .await;
    let capped_pd = &capped_stale_fetch.responses[0].partitions[0];
    assert_eq!(capped_pd.error_code, 0);
    assert_eq!(
        capped_pd.high_watermark, 10,
        "byte-capped Fetch on newly-sealed cached Active extent must publish live HWM (10), not old Primary's (5)"
    );
    assert!(!capped_pd.records.as_ref().unwrap().is_empty());

    let lo_after: ListOffsetsResponse = b1
        .call(
            ApiKey::ListOffsets,
            6,
            &ListOffsetsRequest::default().with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("migrate-topic")))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(-1),
                    ]),
            ]),
        )
        .await;
    assert_eq!(lo_after.topics[0].partitions[0].error_code, 0);
    assert_eq!(lo_after.topics[0].partitions[0].offset, 10);

    let fetch_after: FetchResponse = b1
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("migrate-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(5)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    let pd = &fetch_after.responses[0].partitions[0];
    assert_eq!(pd.error_code, 0);
    assert_eq!(pd.high_watermark, 10);
    let mut rec_bytes = pd.records.clone().unwrap();
    let decoded = RecordBatchDecoder::decode_all(&mut rec_bytes).unwrap();
    let total_recs: usize = decoded.iter().map(|rs| rs.records.len()).sum();
    assert_eq!(total_recs, 5);
    assert_eq!(decoded[0].records[0].offset, 5);

    for b in brokers {
        b.stop().await;
    }
    for en in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// Verifies `KBC-003` (`MEDIUMBLOB` > 100 KiB assignments), `KBC-004` (KIP-345 static waiter
/// fencing with `FENCED_INSTANCE_ID (82)` + strict `OffsetCommit` checks), `KBC-006` (VIP batched
/// multi-group `OffsetFetch` v8 & `DescribeGroups` v5 across distinct owning pods), and `KBC-009`
/// (`FindCoordinator` key_type rejection, invalid `acks`, transactional/control/0-record batches,
/// and non-amplified `min_bytes` long-poll metrics).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_coordinator_large_blob_fencing_vip_batching_and_protocol_validation() {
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
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-kbc-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..Default::default()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let mut brokers = Vec::new();
    for _ in 0..2 {
        brokers.push(
            KafkaServer::start(BrokerConfig {
                broker_id: 0,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                advertise_vip: Some("kafka.vip.local".into()),
                advertise_vip_port: Some(9092),
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 1,
                default_storage_class: 1,
                group_initial_rebalance_delay_ms: 30,
                ..Default::default()
            })
            .await
            .expect("start broker"),
        );
    }
    for b in &brokers {
        let _ = b.context().registry.refresh_now().await;
    }

    let mut cli = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let ct: CreateTopicsResponse = cli
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
        )
        .await;
    assert_eq!(ct.topics[0].error_code, 0);

    // 1. KBC-009: FindCoordinator(key_type = 1 TRANSACTION) returns COORDINATOR_NOT_AVAILABLE (15).
    let fc_txn: FindCoordinatorResponse = cli
        .call(
            ApiKey::FindCoordinator,
            3,
            &FindCoordinatorRequest::default()
                .with_key_type(1)
                .with_key(StrBytes::from_static_str("txn-1")),
        )
        .await;
    assert_eq!(fc_txn.error_code, 15);

    // 2. KBC-009: Produce(acks = 2) returns INVALID_REQUIRED_ACKS (21).
    let valid_batch = encode_batch(&[(1000, "k", "payload-100")], Compression::None);
    let pr_bad_acks: ProduceResponse = cli
        .call(
            ApiKey::Produce,
            9,
            &ProduceRequest::default()
                .with_acks(2)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(valid_batch.clone())),
                        ]),
                ]),
        )
        .await;
    assert_eq!(
        pr_bad_acks.responses[0].partition_responses[0].error_code,
        21
    );

    // 3. KBC-009: Transactional batch (attributes bit 4) rejected with CORRUPT_MESSAGE (2).
    let mut txn_batch = BytesMut::from(&valid_batch[..]);
    let attrs = u16::from_be_bytes(txn_batch[21..23].try_into().unwrap()) | (1 << 4);
    txn_batch[21..23].copy_from_slice(&attrs.to_be_bytes());
    let crc = crc32c::crc32c(&txn_batch[21..]);
    txn_batch[17..21].copy_from_slice(&crc.to_be_bytes());
    let pr_txn: ProduceResponse = cli
        .call(
            ApiKey::Produce,
            9,
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(txn_batch.freeze())),
                        ]),
                ]),
        )
        .await;
    assert_eq!(pr_txn.responses[0].partition_responses[0].error_code, 2);

    // 4. KBC-009: Partial `min_bytes` Fetch increments `fetch_bytes_total` only once for final response.
    let pr_ok: ProduceResponse = cli
        .call(
            ApiKey::Produce,
            9,
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(valid_batch)),
                        ]),
                ]),
        )
        .await;
    assert_eq!(pr_ok.responses[0].partition_responses[0].error_code, 0);

    let before_bytes = brokers[0]
        .context()
        .metrics
        .fetch_bytes_total
        .load(std::sync::atomic::Ordering::Relaxed);
    let f_min: FetchResponse = cli
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(220)
                .with_min_bytes(4096)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    let emitted_len = f_min.responses[0].partitions[0]
        .records
        .as_ref()
        .unwrap()
        .len() as u64;
    let after_bytes = brokers[0]
        .context()
        .metrics
        .fetch_bytes_total
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        after_bytes - before_bytes,
        emitted_len,
        "fetch_bytes_total must only count the final emitted response once"
    );

    // 5. KBC-003 (MEDIUMBLOB > 100 KiB) & KBC-004 (strict OffsetCommit & static waiter fencing).
    let large_assignment = Bytes::from(vec![0xABu8; 100 * 1024]);
    let big_gid = "cg-large-blob";
    let j_big: JoinGroupResponse = cli
        .call(
            ApiKey::JoinGroup,
            7,
            &JoinGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(big_gid)))
                .with_session_timeout_ms(10_000)
                .with_rebalance_timeout_ms(10_000)
                .with_group_instance_id(Some(StrBytes::from_static_str("big-inst")))
                .with_protocol_type(StrBytes::from_static_str("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range"))
                        .with_metadata(Bytes::from_static(b"sub-big")),
                ]),
        )
        .await;
    assert_eq!(j_big.error_code, 0);
    let s_big: SyncGroupResponse = cli
        .call(
            ApiKey::SyncGroup,
            5,
            &SyncGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(big_gid)))
                .with_generation_id(j_big.generation_id)
                .with_member_id(j_big.member_id.clone())
                .with_group_instance_id(Some(StrBytes::from_static_str("big-inst")))
                .with_assignments(vec![
                    SyncGroupRequestAssignment::default()
                        .with_member_id(j_big.member_id.clone())
                        .with_assignment(large_assignment.clone()),
                ]),
        )
        .await;
    assert_eq!(s_big.error_code, 0);
    assert_eq!(s_big.assignment, large_assignment);

    // KBC-004: OffsetCommit with generation >= 0 and empty member_id -> UNKNOWN_MEMBER_ID (25).
    let oc_empty_mid: OffsetCommitResponse = cli
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(big_gid)))
                .with_generation_id_or_member_epoch(j_big.generation_id)
                .with_member_id(StrBytes::from_static_str(""))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(1),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_empty_mid.topics[0].partitions[0].error_code, 25);

    // KBC-004: Standalone OffsetCommit (generation_id = -1) on Stable group -> ILLEGAL_GENERATION (22).
    let oc_standalone: OffsetCommitResponse = cli
        .call(
            ApiKey::OffsetCommit,
            8,
            &OffsetCommitRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(big_gid)))
                .with_generation_id_or_member_epoch(-1)
                .with_member_id(StrBytes::from_static_str(""))
                .with_topics(vec![
                    OffsetCommitRequestTopic::default()
                        .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                        .with_partitions(vec![
                            OffsetCommitRequestPartition::default()
                                .with_partition_index(0)
                                .with_committed_offset(1),
                        ]),
                ]),
        )
        .await;
    assert_eq!(oc_standalone.topics[0].partitions[0].error_code, 22);

    // KBC-004: Static consumer A blocked in PreparingRebalance is fenced with FENCED_INSTANCE_ID (82)
    // when replacement static consumer B joins with the same group_instance_id!
    let fence_gid = "cg-static-waiter-fence";
    let mut c_other = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let mut c_static_a = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;
    let mut c_static_b = RawKafkaClient::connect(&brokers[0].addr().to_string()).await;

    let j_other_init: JoinGroupResponse = c_other
        .call(
            ApiKey::JoinGroup,
            7,
            &JoinGroupRequest::default()
                .with_group_id(GroupId(StrBytes::from_static_str(fence_gid)))
                .with_session_timeout_ms(10_000)
                .with_rebalance_timeout_ms(10_000)
                .with_protocol_type(StrBytes::from_static_str("consumer"))
                .with_protocols(vec![
                    JoinGroupRequestProtocol::default()
                        .with_name(StrBytes::from_static_str("range"))
                        .with_metadata(Bytes::from_static(b"s-other")),
                ]),
        )
        .await;
    let m_other = j_other_init.member_id.to_string();
    let j_other_req = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(fence_gid)))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_member_id(StrBytes::from_string(m_other.clone()))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"s-other")),
        ]);
    let j_a_req = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(fence_gid)))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_group_instance_id(Some(StrBytes::from_static_str("inst-overlap")))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"s-a")),
        ]);
    let (jo1, ja1): (JoinGroupResponse, JoinGroupResponse) = tokio::join!(
        c_other.call(ApiKey::JoinGroup, 7, &j_other_req),
        c_static_a.call(ApiKey::JoinGroup, 7, &j_a_req),
    );
    assert_eq!(jo1.error_code, 0);
    assert_eq!(ja1.error_code, 0);

    // Static A triggers PreparingRebalance (waiting on `c_other`), then Static B replaces `inst-overlap`:
    // Static A MUST receive FENCED_INSTANCE_ID (82), NOT REBALANCE_IN_PROGRESS (27)!
    let j_a_rejoin = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(fence_gid)))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_member_id(ja1.member_id.clone())
        .with_group_instance_id(Some(StrBytes::from_static_str("inst-overlap")))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"s-a-v2")),
        ]);
    let j_b_replace = JoinGroupRequest::default()
        .with_group_id(GroupId(StrBytes::from_static_str(fence_gid)))
        .with_session_timeout_ms(10_000)
        .with_rebalance_timeout_ms(10_000)
        .with_group_instance_id(Some(StrBytes::from_static_str("inst-overlap")))
        .with_protocol_type(StrBytes::from_static_str("consumer"))
        .with_protocols(vec![
            JoinGroupRequestProtocol::default()
                .with_name(StrBytes::from_static_str("range"))
                .with_metadata(Bytes::from_static(b"s-b")),
        ]);
    let a_task = tokio::spawn(async move {
        c_static_a
            .call::<_, JoinGroupResponse>(ApiKey::JoinGroup, 7, &j_a_rejoin)
            .await
    });
    // Wait deterministically until Static A's rejoin has transitioned the group into
    // PreparingRebalance (parked awaiting `c_other`), avoiding sleep-based race conditions.
    let prep_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let dg: DescribeGroupsResponse = cli
            .call(
                ApiKey::DescribeGroups,
                5,
                &DescribeGroupsRequest::default()
                    .with_groups(vec![GroupId(StrBytes::from_static_str(fence_gid))]),
            )
            .await;
        if dg
            .groups
            .first()
            .is_some_and(|g| g.group_state.as_str() == "PreparingRebalance")
        {
            break;
        }
        assert!(
            Instant::now() < prep_deadline,
            "timed out waiting for group '{fence_gid}' to enter PreparingRebalance"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Spawn Static B's replacement BEFORE `c_other` rejoins, and wait for Static A to be
    // fenced first so `c_other` cannot race ahead and complete Static A's rebalance with code 0.
    let b_task = tokio::spawn(async move {
        c_static_b
            .call::<_, JoinGroupResponse>(ApiKey::JoinGroup, 7, &j_b_replace)
            .await
    });
    let a_resp = tokio::time::timeout(Duration::from_secs(5), a_task)
        .await
        .expect("Static A waiter must be fenced promptly upon Static B rejoin")
        .unwrap();
    assert_eq!(
        a_resp.error_code, 82,
        "KBC-004: displaced static waiter must receive FENCED_INSTANCE_ID (82)"
    );
    let other_resp: JoinGroupResponse = c_other.call(ApiKey::JoinGroup, 7, &j_other_req).await;
    let b_resp = b_task.await.unwrap();
    assert_eq!(b_resp.error_code, 0);
    assert_eq!(other_resp.error_code, 0);

    // 6. KBC-006: VIP batched multi-group OffsetFetch (v8) and DescribeGroups (v5) spanning BOTH pods!
    let mut g_on_0 = None;
    let mut g_on_1 = None;
    let id0 = brokers[0].context().registry.local().broker_id;
    let id1 = brokers[1].context().registry.local().broker_id;
    for i in 0..100 {
        let candidate = format!("vip-batch-group-{i}");
        let owner = brokers[0]
            .context()
            .registry
            .owner_for_group(&candidate)
            .broker_id;
        if owner == id0 && g_on_0.is_none() {
            g_on_0 = Some(candidate);
        } else if owner == id1 && g_on_1.is_none() {
            g_on_1 = Some(candidate);
        }
        if g_on_0.is_some() && g_on_1.is_some() {
            break;
        }
    }
    let g0 = g_on_0.expect("find group owned by broker 0");
    let g1 = g_on_1.expect("find group owned by broker 1");

    // Commit distinct standalone offsets (on Empty groups) via Broker 0 for BOTH g0 and g1!
    for (gid, off) in [(&g0, 11i64), (&g1, 22i64)] {
        let oc: OffsetCommitResponse = cli
            .call(
                ApiKey::OffsetCommit,
                8,
                &OffsetCommitRequest::default()
                    .with_group_id(GroupId(StrBytes::from_string(gid.clone())))
                    .with_generation_id_or_member_epoch(-1)
                    .with_topics(vec![
                        OffsetCommitRequestTopic::default()
                            .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                            .with_partitions(vec![
                                OffsetCommitRequestPartition::default()
                                    .with_partition_index(0)
                                    .with_committed_offset(off),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(oc.topics[0].partitions[0].error_code, 0);
    }

    // Batched OffsetFetch v8 for [g0, g1] in ONE request to Broker 0 -> both succeed with exact offsets!
    let of_batch: OffsetFetchResponse = cli
        .call(
            ApiKey::OffsetFetch,
            8,
            &OffsetFetchRequest::default().with_groups(vec![
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_string(g0.clone())))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                            .with_partition_indexes(vec![0]),
                    ])),
                OffsetFetchRequestGroup::default()
                    .with_group_id(GroupId(StrBytes::from_string(g1.clone())))
                    .with_topics(Some(vec![
                        OffsetFetchRequestTopics::default()
                            .with_name(TopicName(StrBytes::from_static_str("val-topic")))
                            .with_partition_indexes(vec![0]),
                    ])),
            ]),
        )
        .await;
    assert_eq!(of_batch.groups.len(), 2);
    assert_eq!(of_batch.groups[0].error_code, 0);
    assert_eq!(
        of_batch.groups[0].topics[0].partitions[0].committed_offset,
        11
    );
    assert_eq!(of_batch.groups[1].error_code, 0);
    assert_eq!(
        of_batch.groups[1].topics[0].partitions[0].committed_offset,
        22
    );

    // Batched DescribeGroups v5 for [g0, g1] in ONE request to Broker 0 -> both succeed!
    let dg_batch: DescribeGroupsResponse = cli
        .call(
            ApiKey::DescribeGroups,
            5,
            &DescribeGroupsRequest::default().with_groups(vec![
                GroupId(StrBytes::from_string(g0)),
                GroupId(StrBytes::from_string(g1)),
            ]),
        )
        .await;
    assert_eq!(dg_batch.groups.len(), 2);
    assert_eq!(dg_batch.groups[0].error_code, 0);
    assert_eq!(dg_batch.groups[1].error_code, 0);

    for b in brokers {
        b.stop().await;
    }
    en.stop().await;
    sm.stop().await;
}
