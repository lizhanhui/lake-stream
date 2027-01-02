use std::time::{Duration, Instant};

use broker_core::record_batch::{TOPIC_HEADER_KEY, decode_record_batch_to_canonical};
use broker_core::routing::{MqttPartitionStrategy, murmur2_topic_partition};
use bytes::Bytes;
use kafka_protocol::messages::alter_configs_request::{
    AlterConfigsResource as LegacyAlterRes, AlterableConfig as LegacyAlterCfg,
};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource as IncAlterRes, AlterableConfig as IncAlterCfg,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    AlterConfigsRequest, AlterConfigsResponse, ApiKey, CreateTopicsRequest, CreateTopicsResponse,
    DeleteTopicsRequest, DeleteTopicsResponse, FetchRequest, FetchResponse,
    IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse, ProduceRequest,
    ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::Compression;
use protocol_kafka::admin_client::KafkaAdminClient;
use protocol_mqtt::codec::{
    AckPacket, ConnectPacket, Packet, ProtocolVersion, PublishPacket, PublishProperties, QoS,
    SubscribeFilter, SubscribePacket,
};
use serial_test::serial;

use crate::helpers::{RawKafkaClient, RawMqttClient, UnifiedTestCluster, encode_kafka_batch};

fn connect_v5(client_id: &str) -> Packet {
    Packet::Connect(ConnectPacket {
        version: ProtocolVersion::V5,
        client_id: client_id.into(),
        clean_start: true,
        keep_alive: 30,
        username: None,
        password: None,
        will: None,
        session_expiry_interval: 0,
        receive_maximum: None,
        maximum_packet_size: None,
        topic_alias_maximum: 0,
        request_problem_information: true,
        user_properties: Vec::new(),
        ..Default::default()
    })
}

async fn fetch_partition_records(
    kafka: &mut RawKafkaClient,
    topic: &str,
    partition: i32,
    offset: i64,
    max_wait_ms: i32,
) -> Vec<(i64, broker_core::record_batch::CanonicalMessage)> {
    let req = FetchRequest::default()
        .with_max_wait_ms(max_wait_ms)
        .with_min_bytes(1)
        .with_max_bytes(4 * 1024 * 1024)
        .with_topics(vec![
            FetchTopic::default()
                .with_topic(TopicName(StrBytes::from_string(topic.to_string())))
                .with_partitions(vec![
                    FetchPartition::default()
                        .with_partition(partition)
                        .with_fetch_offset(offset)
                        .with_partition_max_bytes(4 * 1024 * 1024),
                ]),
        ]);
    let resp: FetchResponse = kafka.call(ApiKey::Fetch, 11, &req).await;
    let part = &resp.responses[0].partitions[0];
    assert_eq!(part.error_code, 0);
    match part.records.clone() {
        Some(mut raw) if !raw.is_empty() => {
            // A Kafka FetchResponse can contain multiple concatenated `RecordBatch v2` frames
            // (one per single-record MQTT publish); decode all batches sequentially.
            let mut all = Vec::new();
            while !raw.is_empty() {
                let batch_len = i32::from_be_bytes(raw[8..12].try_into().unwrap()) as usize + 12;
                let one = raw.split_to(batch_len);
                all.extend(decode_record_batch_to_canonical(one).unwrap());
            }
            all
        }
        _ => Vec::new(),
    }
}

async fn create_topic_with_configs(
    kafka: &mut RawKafkaClient,
    name: &str,
    partitions: i32,
    configs: &[(&str, &str)],
) -> i16 {
    let cfgs: Vec<CreatableTopicConfig> = configs
        .iter()
        .map(|(k, v)| {
            CreatableTopicConfig::default()
                .with_name(StrBytes::from_string((*k).to_string()))
                .with_value(Some(StrBytes::from_string((*v).to_string())))
        })
        .collect();
    let req = CreateTopicsRequest::default()
        .with_timeout_ms(5000)
        .with_topics(vec![
            CreatableTopic::default()
                .with_name(TopicName(StrBytes::from_string(name.to_string())))
                .with_num_partitions(partitions)
                .with_replication_factor(2)
                .with_configs(cfgs),
        ]);
    let resp: CreateTopicsResponse = kafka.call(ApiKey::CreateTopics, 5, &req).await;
    resp.topics[0].error_code
}

/// 1:1 shared stream (`home/room/23` <-> `home.room.23`): QoS 0, 1, and 2 MQTT publishes on
/// Broker 1 immediately wake a long-polling Kafka `Fetch` on Broker 2 via `PartitionHwmAdvance`
/// with zero ATG streams created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn shared_stream_qos0_1_2_immediate_cross_broker_fetch_wakeup() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    let mut kafka_b1 = RawKafkaClient::connect(b1.kafka_addr()).await;
    assert_eq!(
        create_topic_with_configs(&mut kafka_b1, "home.room.23", 1, &[]).await,
        0
    );
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Start a long-polling Kafka Fetch(max_wait_ms = 5000) on Broker 2 BEFORE publishing on Broker 1.
    let b2_kafka_addr = b2.kafka_addr();
    let fetch_task = tokio::spawn(async move {
        let mut kafka_b2 = RawKafkaClient::connect(b2_kafka_addr).await;
        let t0 = Instant::now();
        let recs = fetch_partition_records(&mut kafka_b2, "home.room.23", 0, 0, 5000).await;
        (recs, t0.elapsed(), kafka_b2)
    });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Publish QoS 0, QoS 1, and QoS 2 to `home/room/23` on Broker 1!
    let mut pub_c = RawMqttClient::connect_tcp(b1.mqtt_addr(), ProtocolVersion::V5).await;
    pub_c.send(&connect_v5("home-pub")).await;
    let _ = pub_c.recv(Duration::from_secs(3)).await;

    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "home/room/23".into(),
            packet_id: None,
            payload: Bytes::from_static(b"qos0-val"),
            properties: PublishProperties::default(),
        }))
        .await;

    // Confirm Broker 2 long-polling Fetch woke up immediately (far below the 5000ms max_wait_ms!).
    let (first_recs, elapsed, mut kafka_b2) = fetch_task.await.unwrap();
    assert!(
        elapsed < Duration::from_millis(1000),
        "cross-broker Fetch wakeup took {elapsed:?} (expected fast PartitionHwmAdvance wakeup)"
    );
    assert_eq!(first_recs.len(), 1);
    assert_eq!(
        first_recs[0].1.key.as_deref(),
        Some(b"home/room/23".as_slice())
    );
    assert_eq!(
        first_recs[0].1.value.as_deref(),
        Some(b"qos0-val".as_slice())
    );

    // Now publish QoS 1 and QoS 2 and verify both land on the exact same shared stream.
    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "home/room/23".into(),
            packet_id: Some(10),
            payload: Bytes::from_static(b"qos1-val"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_c.recv(Duration::from_secs(3)).await,
        Some(Packet::PubAck(AckPacket { packet_id: 10, .. }))
    ));

    pub_c
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "home/room/23".into(),
            packet_id: Some(11),
            payload: Bytes::from_static(b"qos2-val"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_c.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(AckPacket { packet_id: 11, .. }))
    ));
    pub_c
        .send(&Packet::PubRel(AckPacket {
            packet_id: 11,
            reason_code: 0,
            reason_string: None,
        }))
        .await;
    assert!(matches!(
        pub_c.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(AckPacket { packet_id: 11, .. }))
    ));

    let next_recs = fetch_partition_records(&mut kafka_b2, "home.room.23", 0, 1, 1000).await;
    assert_eq!(next_recs.len(), 2);
    assert_eq!(
        next_recs[0].1.value.as_deref(),
        Some(b"qos1-val".as_slice())
    );
    assert_eq!(
        next_recs[1].1.value.as_deref(),
        Some(b"qos2-val".as_slice())
    );

    // Verify 0 ATG streams were created because 1:1 shared stream handled all publishes.
    let atg_page = match cluster
        .pm
        .broker_metadata()
        .query(
            partition_api::broker::BrokerQuery::ReadAtgPage { cursor: None },
            None,
        )
        .await
        .unwrap()
    {
        partition_api::broker::BrokerResult::AtgPage(p) => p,
        other => panic!("unexpected ATG query reply: {other:?}"),
    };
    let atg_cnt = atg_page
        .entries
        .iter()
        .filter(|e| e.terminal_stream_id.is_some())
        .count();
    assert_eq!(
        atg_cnt, 0,
        "1:1 shared stream must not provision ATG streams"
    );

    cluster.stop().await;
}

/// Exchange multi-filter fan-out across 3 Kafka topics: verifies per-topic deduplication when
/// multiple filters on one topic match, parallel fan-out, and `topic` / `client_id` / `round_robin`
/// partition key policies across QoS 0, 1, and 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn exchange_multi_filter_dedup_parallel_fanout_and_partition_keys() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    let mut kafka_b1 = RawKafkaClient::connect(b1.kafka_addr()).await;
    assert_eq!(
        create_topic_with_configs(
            &mut kafka_b1,
            "iot.home",
            4,
            &[
                ("mqtt.bindings", "home/+/temp,home/room-23/#"),
                ("mqtt.partition.key", "topic"),
            ],
        )
        .await,
        0
    );
    assert_eq!(
        create_topic_with_configs(
            &mut kafka_b1,
            "iot.devices",
            4,
            &[
                ("mqtt.bindings", "home/#"),
                ("mqtt.partition.key", "client_id"),
            ],
        )
        .await,
        0
    );
    assert_eq!(
        create_topic_with_configs(
            &mut kafka_b1,
            "iot.spread",
            4,
            &[
                ("mqtt.bindings", "spread/+"),
                ("mqtt.partition.key", "round_robin"),
            ],
        )
        .await,
        0
    );

    // Wait briefly for `MeshMsg::BindingInvalidate` to propagate to Broker 2 automatically.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Publish QoS 0, QoS 1, and QoS 2 to `home/room-23/temp` on Broker 2 (matches BOTH filters on
    // `iot.home` AND matches `iot.devices`).
    let mut pub_b2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    pub_b2.send(&connect_v5("sensor-device-7")).await;
    let _ = pub_b2.recv(Duration::from_secs(3)).await;

    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "home/room-23/temp".into(),
            packet_id: None,
            payload: Bytes::from_static(b"t0"),
            properties: PublishProperties::default(),
        }))
        .await;
    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "home/room-23/temp".into(),
            packet_id: Some(1),
            payload: Bytes::from_static(b"t1"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::PubAck(_))
    ));
    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::ExactlyOnce,
            retain: false,
            topic: "home/room-23/temp".into(),
            packet_id: Some(2),
            payload: Bytes::from_static(b"t2"),
            properties: PublishProperties::default(),
        }))
        .await;
    assert!(matches!(
        pub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::PubRec(_))
    ));
    pub_b2
        .send(&Packet::PubRel(AckPacket {
            packet_id: 2,
            reason_code: 0,
            reason_string: None,
        }))
        .await;
    assert!(matches!(
        pub_b2.recv(Duration::from_secs(3)).await,
        Some(Packet::PubComp(_))
    ));

    // Also publish 8 pipelined QoS 0 messages to `spread/hot` to verify `round_robin`.
    for i in 0..8 {
        pub_b2
            .send(&Packet::Publish(PublishPacket {
                dup: false,
                qos: QoS::AtMostOnce,
                retain: false,
                topic: "spread/hot".into(),
                packet_id: None,
                payload: Bytes::from(format!("rr-{i}")),
                properties: PublishProperties::default(),
            }))
            .await;
    }
    // Graceful disconnect flushes the pipelined QoS 0 worker before teardown.
    pub_b2.send(&Packet::Disconnect(Default::default())).await;
    drop(pub_b2);
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify `iot.home` (partition key = `topic`, deduplicated across 2 overlapping filters -> 3 records).
    let expected_home_p = murmur2_topic_partition(b"home/room-23/temp", 4);
    let mut home_total = 0usize;
    for p in 0..4 {
        let recs = fetch_partition_records(&mut kafka_b1, "iot.home", p, 0, 100).await;
        if p == expected_home_p {
            assert_eq!(
                recs.len(),
                3,
                "overlapping filters on one topic must deduplicate"
            );
            assert_eq!(
                recs[0].1.key.as_deref(),
                Some(b"home/room-23/temp".as_slice())
            );
            home_total += recs.len();
        } else {
            assert!(recs.is_empty());
        }
    }
    assert_eq!(home_total, 3);

    // Verify `iot.devices` (partition key = `client_id` -> `sensor-device-7`, preserves `__ls_topic`).
    let expected_dev_p = murmur2_topic_partition(b"sensor-device-7", 4);
    let dev_recs =
        fetch_partition_records(&mut kafka_b1, "iot.devices", expected_dev_p, 0, 100).await;
    assert_eq!(dev_recs.len(), 3);
    assert_eq!(
        dev_recs[0].1.key.as_deref(),
        Some(b"sensor-device-7".as_slice())
    );
    assert!(dev_recs[0].1.headers.iter().any(|(k, v)| {
        k == TOPIC_HEADER_KEY && v.as_deref() == Some(b"home/room-23/temp".as_slice())
    }));

    // Verify `iot.spread` (`round_robin` spread 8 messages evenly across all 4 partitions: 2 each).
    for p in 0..4 {
        let recs = fetch_partition_records(&mut kafka_b1, "iot.spread", p, 0, 100).await;
        assert_eq!(
            recs.len(),
            2,
            "round_robin must distribute 8 messages evenly across 4 partitions (p={p})"
        );
    }

    cluster.stop().await;
}

/// Dynamic binding administration via `KafkaAdminClient` (`lsctl binding` backend), `AlterConfigs`,
/// `IncrementalAlterConfigs` (`validate_only` & `$share` rejection), `DeleteTopics` cleanup, and
/// Kafka `Produce` -> `$share` MQTT subscriber immediate delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn dynamic_alter_lsctl_admin_delete_cleanup_and_kafka_to_shared_mqtt() {
    let cluster = UnifiedTestCluster::start(2, vec![100, 10]).await;
    let b1 = cluster.broker(0);
    let b2 = cluster.broker(1);

    let mut kafka_b1 = RawKafkaClient::connect(b1.kafka_addr()).await;
    assert_eq!(
        create_topic_with_configs(&mut kafka_b1, "dyn.exchange", 1, &[]).await,
        0
    );

    // 1. Validate `$share` rejection and `validate_only = true` in IncrementalAlterConfigs.
    let bad_req = IncrementalAlterConfigsRequest::default()
        .with_validate_only(false)
        .with_resources(vec![
            IncAlterRes::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("dyn.exchange"))
                .with_configs(vec![
                    IncAlterCfg::default()
                        .with_name(StrBytes::from_static_str("mqtt.bindings"))
                        .with_config_operation(2)
                        .with_value(Some(StrBytes::from_static_str("$share/g/garage/#"))),
                ]),
        ]);
    let bad_resp: IncrementalAlterConfigsResponse = kafka_b1
        .call(ApiKey::IncrementalAlterConfigs, 1, &bad_req)
        .await;
    assert_eq!(bad_resp.responses[0].error_code, 40); // INVALID_CONFIG

    let val_only_req = IncrementalAlterConfigsRequest::default()
        .with_validate_only(true)
        .with_resources(vec![
            IncAlterRes::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("dyn.exchange"))
                .with_configs(vec![
                    IncAlterCfg::default()
                        .with_name(StrBytes::from_static_str("mqtt.bindings"))
                        .with_config_operation(2)
                        .with_value(Some(StrBytes::from_static_str("dryrun/#"))),
                ]),
        ]);
    let val_resp: IncrementalAlterConfigsResponse = kafka_b1
        .call(ApiKey::IncrementalAlterConfigs, 1, &val_only_req)
        .await;
    assert_eq!(val_resp.responses[0].error_code, 0);

    // 2. Use `KafkaAdminClient` (same client used by `lsctl binding`) to add, inspect, and remove!
    let mut admin =
        KafkaAdminClient::connect_any(&[b1.kafka_addr().to_string()], Duration::from_secs(5))
            .await
            .unwrap();
    let initial_view = admin.describe_topic_bindings("dyn.exchange").await.unwrap();
    assert_eq!(initial_view.default_binding, "dyn/exchange");
    assert!(initial_view.exchange_bindings.is_empty());

    admin
        .append_topic_bindings(
            "dyn.exchange",
            &["garage/#".into(), "yard/+/light".into()],
            Some(MqttPartitionStrategy::ClientId),
        )
        .await
        .unwrap();
    let updated = admin.describe_topic_bindings("dyn.exchange").await.unwrap();
    assert_eq!(
        updated.exchange_bindings,
        vec!["garage/#".to_string(), "yard/+/light".to_string()]
    );
    assert_eq!(updated.partition_key, "client_id");
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Publish QoS 0 on Broker 2 -> immediately lands in `dyn.exchange`!
    let mut pub_b2 = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    pub_b2.send(&connect_v5("garage-ctrl")).await;
    let _ = pub_b2.recv(Duration::from_secs(3)).await;
    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "garage/door".into(),
            packet_id: None,
            payload: Bytes::from_static(b"open"),
            properties: PublishProperties::default(),
        }))
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    let recs = fetch_partition_records(&mut kafka_b1, "dyn.exchange", 0, 0, 500).await;
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].1.value.as_deref(), Some(b"open".as_slice()));
    assert_eq!(recs[0].1.key.as_deref(), Some(b"garage-ctrl".as_slice()));

    // Remove `garage/#` via `KafkaAdminClient` -> subsequent `garage/door` publishes must NOT forward!
    admin
        .remove_topic_bindings("dyn.exchange", &["garage/#".into()])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "garage/door".into(),
            packet_id: None,
            payload: Bytes::from_static(b"closed"),
            properties: PublishProperties::default(),
        }))
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let after_remove = fetch_partition_records(&mut kafka_b1, "dyn.exchange", 0, 1, 100).await;
    assert!(
        after_remove.is_empty(),
        "removed binding must stop forwarding immediately"
    );

    // Test legacy `AlterConfigs` (API 33) replacing bindings with `patio/#`.
    let legacy_req = AlterConfigsRequest::default()
        .with_validate_only(false)
        .with_resources(vec![
            LegacyAlterRes::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("dyn.exchange"))
                .with_configs(vec![
                    LegacyAlterCfg::default()
                        .with_name(StrBytes::from_static_str("mqtt.bindings"))
                        .with_value(Some(StrBytes::from_static_str("patio/#"))),
                ]),
        ]);
    let legacy_resp: AlterConfigsResponse =
        kafka_b1.call(ApiKey::AlterConfigs, 2, &legacy_req).await;
    assert_eq!(legacy_resp.responses[0].error_code, 0);
    tokio::time::sleep(Duration::from_millis(60)).await;

    pub_b2
        .send(&Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtMostOnce,
            retain: false,
            topic: "patio/heater".into(),
            packet_id: None,
            payload: Bytes::from_static(b"on"),
            properties: PublishProperties::default(),
        }))
        .await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let patio_recs = fetch_partition_records(&mut kafka_b1, "dyn.exchange", 0, 1, 500).await;
    assert_eq!(patio_recs.len(), 1);
    assert_eq!(patio_recs[0].1.value.as_deref(), Some(b"on".as_slice()));

    // Delete topic -> verify all broker bindings are cleaned up in PM.
    let del_req = DeleteTopicsRequest::default()
        .with_timeout_ms(5000)
        .with_topic_names(vec![TopicName(StrBytes::from_static_str("dyn.exchange"))]);
    let del_resp: DeleteTopicsResponse = kafka_b1.call(ApiKey::DeleteTopics, 5, &del_req).await;
    assert_eq!(del_resp.responses[0].error_code, 0);
    let bindings_snap = match cluster
        .pm
        .broker_metadata()
        .query(
            partition_api::broker::BrokerQuery::ListBindings {
                topic_id: None,
                cursor: None,
            },
            None,
        )
        .await
        .unwrap()
    {
        partition_api::broker::BrokerResult::Bindings(b) => b,
        other => panic!("unexpected bindings query reply: {other:?}"),
    };
    assert_eq!(bindings_snap.bindings.len(), 0);

    // 3. Kafka `Produce` -> `$share/pool/cmd/+` MQTT subscriber immediate delivery!
    let mut shared_sub = RawMqttClient::connect_tcp(b2.mqtt_addr(), ProtocolVersion::V5).await;
    shared_sub.send(&connect_v5("shared-worker-1")).await;
    let _ = shared_sub.recv(Duration::from_secs(3)).await;
    shared_sub
        .send(&Packet::Subscribe(SubscribePacket {
            packet_id: 1,
            subscription_identifier: None,
            filters: vec![SubscribeFilter {
                filter: "$share/pool/cmd/+".into(),
                max_qos: QoS::AtLeastOnce,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            }],
        }))
        .await;
    assert!(matches!(
        shared_sub.recv(Duration::from_secs(3)).await,
        Some(Packet::SubAck(_))
    ));
    tokio::time::sleep(Duration::from_millis(60)).await;

    let batch = encode_kafka_batch(&[(1_700_000_000_001, "k", "do-reboot")], Compression::None);
    let prod_req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(5000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(StrBytes::from_static_str("cmd.reboot")))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch)),
                ]),
        ]);
    let prod_resp: ProduceResponse = kafka_b1.call(ApiKey::Produce, 9, &prod_req).await;
    assert_eq!(prod_resp.responses[0].partition_responses[0].error_code, 0);

    match shared_sub.recv(Duration::from_secs(3)).await {
        Some(Packet::Publish(p)) => {
            assert_eq!(p.topic, "cmd/reboot");
            assert_eq!(p.payload.as_ref(), b"do-reboot");
        }
        other => panic!("expected Kafka -> $share MQTT PUBLISH, got {other:?}"),
    }

    cluster.stop().await;
}
