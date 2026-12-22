use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use bytes::BytesMut;
use confluent_kafka::admin::{AdminClient, AdminClientConfig, NewTopic};
use confluent_kafka::common::TopicPartition;
use confluent_kafka::common::serialization::{StringDeserializer, StringSerializer};
use confluent_kafka::consumer::{Consumer, ConsumerConfig, KafkaConsumer};
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, RecordBatchDecoder, TimestampType as KafkaTimestampType,
};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, TestCluster, encode_batch};

/// Real-client E2E compatibility test using Confluent's official Rust Kafka client
/// (`confluent-kafka` 1.1.0, Apache Kafka 4.4.0 protocol) against a 2-broker + 2-EN LakeStream cluster.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_confluent_kafka_e2e_admin_produce_consume_all_codecs() {
    let cluster = TestCluster::start(2, 0).await;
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
    let cluster = TestCluster::start(1, 0).await;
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
    // Kafka Produce accepts exactly one encoded RecordBatch per partition; concatenated batches return INVALID_RECORD (87).
    let b1 = encode_batch(&[(5000, "a", "1"), (5100, "b", "2")], Compression::None);
    let b2 = encode_batch(&[(9000, "c", "3")], Compression::Zstd);
    let mut combined = BytesMut::new();
    combined.extend_from_slice(&b1);
    combined.extend_from_slice(&b2);
    let reject_req = ProduceRequest::default()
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
    let reject_resp: ProduceResponse = client.call(ApiKey::Produce, 9, &reject_req).await;
    assert_eq!(
        reject_resp.responses[0].partition_responses[0].error_code,
        87
    );

    for (batch, expected_base_offset) in [(b1, 0i64), (b2, 2i64)] {
        let preq = ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName(StrBytes::from_static_str("ct-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]);
        let presp: ProduceResponse = client.call(ApiKey::Produce, 9, &preq).await;
        assert_eq!(presp.responses[0].partition_responses[0].error_code, 0);
        assert_eq!(
            presp.responses[0].partition_responses[0].base_offset,
            expected_base_offset
        );
        assert_eq!(
            presp.responses[0].partition_responses[0].log_append_time_ms,
            -1
        );
    }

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
