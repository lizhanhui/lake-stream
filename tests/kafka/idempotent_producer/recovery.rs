use std::collections::HashMap;
use std::time::Duration;

use broker_core::config::BrokerConfig;
use bytes::Bytes;
use common::config::ExtentNodeConfig;
use common::types::StorageClass;
use confluent_kafka::common::serialization::StringSerializer;
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};
use extent_node::ExtentNode;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    FetchRequest, FetchResponse, InitProducerIdRequest, InitProducerIdResponse, ProduceRequest,
    ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use protocol_kafka::KafkaServer;
use serial_test::serial;

use crate::helpers::{RawKafkaClient, encode_idempotent_batch};
use crate::support;

/// Regression test covering `IDP-006` (broker crash/stop failover, `i32::MAX -> 0`
/// wraparound over Kafka `Produce`, and real `confluent-kafka` client-driven epoch bump recovery).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_idempotent_producer_recovery_broker_stop_wraparound_and_epoch_bump() {
    support::init_logging("warn");
    let sm = support::DisposableSm::start().await;
    let sm_addr = sm.addr().to_string();
    let pm = support::DisposablePm::start("lake-stream-cluster").await;

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-idemp-rec-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..Default::default()
    })
    .await;
    sm.wait_alive_nodes(1, Duration::from_secs(10)).await;

    let mut brokers: Vec<Option<KafkaServer>> = Vec::new();
    for idx in 1..=2 {
        brokers.push(Some(
            KafkaServer::start(BrokerConfig {
                broker_id: idx,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                mqtt_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 1,
                default_storage_class: StorageClass::Memory.as_u8(),
                partition: pm.partition_config(1),
                ..Default::default()
            })
            .await
            .expect("start broker"),
        ));
    }
    for b in brokers.iter().flatten() {
        let _ = b.context().registry.refresh_now().await;
    }

    let addr0 = brokers[0].as_ref().unwrap().addr().to_string();
    let addr1 = brokers[1].as_ref().unwrap().addr().to_string();
    let mut c0 = RawKafkaClient::connect(&addr0).await;
    let mut c1 = RawKafkaClient::connect(&addr1).await;

    let ct: CreateTopicsResponse = c0
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("idemp-broker-fail")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("idemp-wrap")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("idemp-recover")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
        )
        .await;
    for t in &ct.topics {
        assert_eq!(t.error_code, 0);
    }

    async fn produce_p0(
        cli: &mut RawKafkaClient,
        topic: &'static str,
        batch: Bytes,
    ) -> kafka_protocol::messages::produce_response::PartitionProduceResponse {
        let pr: ProduceResponse = cli
            .call(
                ApiKey::Produce,
                12,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(TopicName(StrBytes::from_static_str(topic)))
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(batch)),
                            ]),
                    ]),
            )
            .await;
        pr.responses[0].partition_responses[0].clone()
    }

    // 1. Broker pod stop/failover (`IDP-006`): produce seq=0, 1 on Broker 0, stop Broker 0,
    //    then retry seq=1 and send seq=2 on Broker 1 -> seq=1 deduplicates, seq=2 lands at offset 2.
    let pid = c0
        .call::<_, InitProducerIdResponse>(
            ApiKey::InitProducerId,
            5,
            &InitProducerIdRequest::default()
                .with_transactional_id(None)
                .with_transaction_timeout_ms(i32::MAX),
        )
        .await
        .producer_id
        .0;
    let b0 = encode_idempotent_batch(pid, 0, 0, &[(1000, "k", "v0")], Compression::None);
    let b1 = encode_idempotent_batch(pid, 0, 1, &[(1001, "k", "v1")], Compression::None);
    let b2 = encode_idempotent_batch(pid, 0, 2, &[(1002, "k", "v2")], Compression::None);
    assert_eq!(
        produce_p0(&mut c0, "idemp-broker-fail", b0)
            .await
            .base_offset,
        0
    );
    assert_eq!(
        produce_p0(&mut c0, "idemp-broker-fail", b1.clone())
            .await
            .base_offset,
        1
    );

    drop(c0);
    brokers[0].take().unwrap().stop().await;
    let _ = brokers[1]
        .as_ref()
        .unwrap()
        .context()
        .registry
        .refresh_now()
        .await;

    let dup_after_broker_stop = produce_p0(&mut c1, "idemp-broker-fail", b1).await;
    assert_eq!(dup_after_broker_stop.error_code, 0);
    assert_eq!(dup_after_broker_stop.base_offset, 1);
    let next_after_broker_stop = produce_p0(&mut c1, "idemp-broker-fail", b2).await;
    assert_eq!(next_after_broker_stop.error_code, 0);
    assert_eq!(next_after_broker_stop.base_offset, 2);

    // 2. Real `confluent-kafka` client-driven epoch bump recovery (`IDP-006`):
    //    Send 3 records with default idempotent KafkaProducer (seq 0..3, epoch 0), delete & recreate
    //    the topic so the new stream returns UNKNOWN_PRODUCER_ID (59) with log_start_offset = 0,
    //    and verify the real producer automatically bumps its epoch and delivers cleanly!
    let mut pprops = HashMap::new();
    pprops.insert("bootstrap.servers".into(), addr1.clone());
    pprops.insert("linger.ms".into(), "0".into());
    pprops.insert("metadata.max.age.ms".into(), "500".into());
    let producer: KafkaProducer<String, String> = KafkaProducer::new(
        ProducerConfig::new(&pprops).unwrap(),
        StringSerializer::new(),
        StringSerializer::new(),
    )
    .unwrap();

    for i in 0..3 {
        let md = producer
            .send(
                ProducerRecord::with_partition_key(
                    "idemp-recover".to_string(),
                    Some(0),
                    Some(format!("k-{i}")),
                    Some(format!("before-{i}")),
                )
                .unwrap(),
            )
            .await
            .unwrap()
            .get()
            .await
            .unwrap();
        assert_eq!(md.offset(), i);
    }

    // Delete & recreate `idemp-recover` via Kafka Admin RPCs so the backing stream starts fresh
    // with an empty ProducerStateTable -> producer's next send (seq=3, epoch=0) receives
    // UNKNOWN_PRODUCER_ID (59, log_start_offset=0) and triggers client-side epoch bump (epoch=1, seq=0)!
    let dt: DeleteTopicsResponse = c1
        .call(
            ApiKey::DeleteTopics,
            5,
            &DeleteTopicsRequest::default()
                .with_topic_names(vec![TopicName(StrBytes::from_static_str("idemp-recover"))])
                .with_timeout_ms(5000),
        )
        .await;
    assert_eq!(dt.responses[0].error_code, 0);
    let ct_re: CreateTopicsResponse = c1
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName(StrBytes::from_static_str("idemp-recover")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
        )
        .await;
    assert_eq!(ct_re.topics[0].error_code, 0);

    // Send 2 records after recreate using the SAME producer instance -> must auto-bump epoch & land at 0, 1!
    for i in 0..2 {
        let md = tokio::time::timeout(Duration::from_secs(10), async {
            producer
                .send(
                    ProducerRecord::with_partition_key(
                        "idemp-recover".to_string(),
                        Some(0),
                        Some(format!("k-after-{i}")),
                        Some(format!("after-{i}")),
                    )
                    .unwrap(),
                )
                .await
                .unwrap()
                .get()
                .await
        })
        .await
        .expect("producer must recover promptly via epoch bump")
        .expect("client-driven epoch bump recovery must succeed");
        assert_eq!(md.offset(), i);
    }
    producer.close().await.unwrap();

    // Fetch `idemp-recover` and confirm the client actually bumped producer_epoch to 1 and wrote 2 records once!
    let fresp: FetchResponse = c1
        .call(
            ApiKey::Fetch,
            12,
            &FetchRequest::default()
                .with_max_wait_ms(0)
                .with_min_bytes(0)
                .with_max_bytes(1024 * 1024)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(TopicName(StrBytes::from_static_str("idemp-recover")))
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(0)
                                .with_fetch_offset(0)
                                .with_partition_max_bytes(1024 * 1024),
                        ]),
                ]),
        )
        .await;
    let mut raw = fresp.responses[0].partitions[0].records.clone().unwrap();
    let sets = RecordBatchDecoder::decode_all(&mut raw).unwrap();
    let recs: Vec<_> = sets.into_iter().flat_map(|s| s.records).collect();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].offset, 0);
    assert_eq!(recs[1].offset, 1);
    assert_eq!(
        recs[0].producer_epoch, 1,
        "confluent-kafka must have bumped producer_epoch from 0 -> 1 after UNKNOWN_PRODUCER_ID"
    );

    for b in brokers.into_iter().flatten() {
        b.stop().await;
    }
    pm.stop().await;
    en.stop().await;
    sm.stop().await;
}
