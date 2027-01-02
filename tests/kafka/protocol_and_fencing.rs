use std::collections::HashMap;
use std::time::{Duration, Instant};

use broker_core::config::BrokerConfig;
use bytes::{Bytes, BytesMut};
use common::config::ExtentNodeConfig;
use common::types::StorageClass;
use confluent_kafka::common::serialization::StringSerializer;
use confluent_kafka::producer::{KafkaProducer, Producer, ProducerConfig, ProducerRecord};
use extent_node::ExtentNode;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::join_group_request::JoinGroupRequestProtocol;
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::sync_group_request::SyncGroupRequestAssignment;
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, DescribeGroupsRequest,
    DescribeGroupsResponse, FetchRequest, FetchResponse, FindCoordinatorRequest,
    FindCoordinatorResponse, GroupId, JoinGroupRequest, JoinGroupResponse, OffsetCommitRequest,
    OffsetCommitResponse, OffsetFetchRequest, OffsetFetchResponse, ProduceRequest, ProduceResponse,
    SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use protocol_kafka::KafkaServer;
use serial_test::serial;

use crate::helpers::{RawKafkaClient, TestCluster, encode_batch};
use crate::support;

/// Regression test covering `KB-003` (incarnation fencing -> NOT_COORDINATOR),
/// `KB-005` (`/readyz` check + per-API error & latency Prometheus metrics),
/// `KB-006` (KIP-74 multi-partition `max_bytes` cap + idempotent producer opt-out failure).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_fencing_readiness_kip74_metrics_and_idempotence_opt_out() {
    let cluster = TestCluster::start(1, 0).await;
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

    // 4. Default idempotent confluent-kafka producer (`enable.idempotence=true`) works out-of-the-box!
    {
        let mut prod_props = HashMap::new();
        prod_props.insert("bootstrap.servers".into(), addr.clone());
        prod_props.insert("enable.idempotence".into(), "true".into());
        let producer: KafkaProducer<String, String> = KafkaProducer::new(
            ProducerConfig::new(&prod_props).unwrap(),
            StringSerializer::new(),
            StringSerializer::new(),
        )
        .unwrap();
        let rec = ProducerRecord::with_partition_key(
            "kip74-topic".to_string(),
            Some(0),
            Some("k-idemp".to_string()),
            Some("v-idemp".to_string()),
        )
        .unwrap();
        let meta = tokio::time::timeout(Duration::from_secs(5), async {
            producer.send(rec).await.unwrap().get().await
        })
        .await
        .expect("idempotent producer should complete promptly")
        .expect("default idempotent producer must succeed out-of-the-box");
        assert_eq!(meta.offset(), 1);
        let _ = producer.close().await;
    }

    // 5. KB-003 & KB-005: Incarnation fencing via PM takeover (a new process reclaiming
    // broker_id = 1) causes heartbeat to detect loss, `/readyz` to return Err (503), and
    // coordinator RPCs to return NOT_COORDINATOR (16).
    let old_incarnation = broker_ctx
        .registry
        .live_brokers()
        .into_iter()
        .find(|b| b.broker_id == 1)
        .expect("broker 1 must be live before takeover")
        .incarnation_id;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let takeover_adv = partition_api::broker::BrokerAdvertisement {
        host: "127.0.0.1".into(),
        kafka_port: 19092,
        mqtt_port: 0,
        mesh_port: 0,
        ps_endpoint: String::new(),
        sqs_enabled: false,
        rack: String::new(),
    };
    cluster
        .pm
        .broker_client()
        .register(
            uuid::Uuid::new_v4(),
            now_ms + 30_000,
            uuid::Uuid::new_v4(),
            Some(1),
            Some(partition_api::broker::Peer {
                broker_id: 1,
                incarnation_id: old_incarnation,
            }),
            old_incarnation + 1,
            takeover_adv,
        )
        .await
        .expect("reclaim broker_id = 1 to fence incarnation");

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

/// Verifies `KBC-003` (`MEDIUMBLOB` > 100 KiB assignments), `KBC-004` (KIP-345 static waiter
/// fencing with `FENCED_INSTANCE_ID (82)` + strict `OffsetCommit` checks), `KBC-006` (VIP batched
/// multi-group `OffsetFetch` v8 & `DescribeGroups` v5 across distinct owning pods), and `KBC-009`
/// (`FindCoordinator` key_type rejection, invalid `acks`, transactional/control/0-record batches,
/// and non-amplified `min_bytes` long-poll metrics).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn test_coordinator_large_blob_fencing_vip_batching_and_protocol_validation() {
    support::init_logging("warn");
    let tmp_dir = tempfile::TempDir::new().expect("create kbc tmp dir");
    let extents_dir = tmp_dir.path().join("extents");
    let payloads_dir = tmp_dir.path().join("kafka-group-payloads");
    std::fs::create_dir_all(&extents_dir).unwrap();
    std::fs::create_dir_all(&payloads_dir).unwrap();
    let extents_url = url::Url::from_directory_path(&extents_dir)
        .unwrap()
        .to_string();

    let sm = support::DisposableSm::start().await;
    let sm_addr = sm.addr().to_string();

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-kbc-1".into(),
        bind_ip: "127.0.0.1".into(),
        port: 0,
        metrics_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        replication_timeout_ms: 3_000,
        flush_interval_secs: 600,
        object_storage: common::config::ObjectStorageConfig {
            object_store_url: extents_url,
            s3_namespace: "kbc-test".into(),
            ..Default::default()
        },
        journal_path: tmp_dir
            .path()
            .join("journal-1")
            .to_string_lossy()
            .into_owned(),
        journal_size_bytes: 32 * 1024 * 1024,
        journal_io_depth: 16,
        journal_direct_io: false,
        ..Default::default()
    })
    .await;
    sm.wait_alive_nodes(1, Duration::from_secs(10)).await;

    let managed_tables = vec![common::config::PartitionTableConfig {
        id: 3,
        base_url: url::Url::from_directory_path(&payloads_dir)
            .unwrap()
            .to_string(),
        storage_class: common::config::PartitionWalClass::JournalS3,
        replication_factor: 1,
        ranges: vec![common::config::PartitionRangeConfig {
            id: 300,
            lower: None,
            upper: None,
        }],
    }];
    let failover = common::config::FailoverConfig {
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
        1,
    )
    .await;
    let mut brokers = Vec::new();
    for _ in 0..2 {
        brokers.push(
            KafkaServer::start(BrokerConfig {
                broker_id: 0,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                mqtt_port: 0,
                advertise_vip: Some("kafka.vip.local".into()),
                advertise_vip_port: Some(9092),
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 1,
                default_storage_class: StorageClass::Memory.as_u8(),
                group_initial_rebalance_delay_ms: 30,
                partition: pm.partition_config(1),
                ..Default::default()
            })
            .await
            .expect("start broker"),
        );
    }
    pm.wait_table_routes(3, 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let total: usize = brokers
                .iter()
                .map(|b| b.context().hosted_status().len())
                .sum();
            if total >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("kbc brokers did not activate Table 3 grant");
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
    let crc = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, &txn_batch[21..]) as u32;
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
            .expect("live Kafka group coordinator")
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
    pm.stop().await;
    en.stop().await;
    sm.stop().await;
}
