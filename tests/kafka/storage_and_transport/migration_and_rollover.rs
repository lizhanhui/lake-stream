use std::time::Duration;

use broker_core::config::BrokerConfig;
use bytes::{BufMut, BytesMut};
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::StorageClass;
use extent_node::ExtentNode;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsRequest, CreateTopicsResponse, FetchRequest, FetchResponse,
    ListOffsetsRequest, ListOffsetsResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use protocol_kafka::KafkaServer;
use serial_test::serial;
use stream_manager::StreamManager;

use crate::helpers::{RawKafkaClient, encode_batch};
use crate::support;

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
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..Default::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    let _ = support::poll_leader(&meta, Duration::from_secs(10)).await;
    let pm = support::DisposablePm::start("lake-stream-cluster").await;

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
    support::poll_alive_nodes(&meta, ens.len(), Duration::from_secs(10)).await;

    let mut brokers = Vec::new();
    for idx in 1..=2 {
        brokers.push(
            KafkaServer::start(BrokerConfig {
                broker_id: idx,
                bind_ip: "127.0.0.1".into(),
                advertise_host: Some("127.0.0.1".into()),
                kafka_port: 0,
                mqtt_port: 0,
                health_port: 0,
                stream_manager_addrs: vec![sm_addr.clone()],
                default_replication_factor: 2,
                default_storage_class: StorageClass::Memory.as_u8(),
                partition: pm.partition_config(2),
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
    let sm_cli = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let exts = sm_cli
        .describe_stream(stream_id, 1, sm_cli.request_timeout())
        .await
        .unwrap();
    let old_primary_addr = exts[0]
        .replicas
        .iter()
        .find(|r| r.role == common::types::ROLE_PRIMARY)
        .unwrap()
        .node_addr
        .clone();
    let iso = sm_cli
        .isolate_node(&old_primary_addr, common::types::IsolateMode::Planned)
        .await
        .unwrap();
    assert_eq!(iso.state, common::types::NodeState::Draining);
    sm_cli
        .wait_node_drained(
            &iso.node_id,
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
        .unwrap();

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
    pm.stop().await;
    for en in ens {
        en.stop().await;
    }
    sm.stop().await;
}

/// A fresh Seek can still return the just-sealed predecessor. Exercise the actual
/// broker read path, including trim discovery, the cache and the Kafka batch header.
#[tokio::test]
async fn fetch_rollover_reseeks_until_successor_or_bounded_error() {
    use broker_core::{errors::BrokerError, storage::PartitionLogManager};
    use common::errors::StorageError;
    use common::types::{
        Epoch, ExtentId, ExtentInfo, ExtentState, Offset, ROLE_PRIMARY, ReplicaDetail, StreamId,
        TimestampType,
    };
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use rpc::frame::{Frame, VariableHeader};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_util::codec::Framed;

    let sm = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let en = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = en.local_addr().unwrap().to_string();
    let client = client::ClusterClient::new(vec![sm.local_addr().unwrap().to_string()]);
    let log = PartitionLogManager::new(Arc::new(client), Default::default());
    let sid = StreamId(3);
    let manager = tokio::spawn(async move {
        let mut io = Framed::new(sm.accept().await.unwrap().0, FrameCodec);
        let mut seeks = 0;
        while let Some(Ok(req)) = io.next().await {
            let request_id = req.request_id();
            let resp = match req.variable_header {
                VariableHeader::SeekTimestamp { timestamp_ms, .. } => {
                    VariableHeader::SeekTimestampResp {
                        request_id,
                        stream_id: sid,
                        timestamp_ms,
                        trim_offset: 0,
                        exact_match: None,
                        extents: vec![],
                    }
                }
                VariableHeader::DescribeStream { .. } => VariableHeader::DescribeStreamResp {
                    request_id,
                    stream_id: sid,
                    extents: vec![],
                },
                VariableHeader::QueryOffset { .. } => VariableHeader::QueryOffsetResp {
                    request_id,
                    stream_id: sid,
                    offset: Offset(64),
                },
                VariableHeader::Seek { offset, .. } => {
                    seeks += 1;
                    // A metadata gap can follow a stale predecessor before the successor appears.
                    if seeks == 3 || offset.0 != 63 && offset.0 != 64 {
                        io.send(Frame::seek_resp_error(
                            request_id,
                            sid,
                            offset,
                            common::types::ErrorCode::InvalidOffset,
                            "no covering extent",
                        ))
                        .await
                        .unwrap();
                        continue;
                    }
                    let id = if seeks <= 2 { 1 } else { 2 };
                    VariableHeader::SeekResp {
                        request_id,
                        stream_id: sid,
                        offset,
                        extents: vec![ExtentInfo {
                            extent_id: id,
                            start_offset: if id == 1 { 0 } else { 63 },
                            end_offset: 0,
                            epoch: Epoch(2),
                            state: ExtentState::Mutable,
                            replicas: vec![ReplicaDetail {
                                node_addr: addr.clone(),
                                role: ROLE_PRIMARY,
                                is_alive: true,
                            }],
                            s3_key: None,
                            first_timestamp_ms: 0,
                            max_timestamp_ms: 0,
                        }],
                    }
                }
                other => panic!("unexpected metadata request: {other:?}"),
            };
            io.send(Frame::new(resp, None)).await.unwrap();
        }
    });
    let node = tokio::spawn(async move {
        let mut io = Framed::new(en.accept().await.unwrap().0, FrameCodec);
        while let Some(Ok(req)) = io.next().await {
            let VariableHeader::Read {
                extent_id, offset, ..
            } = req.variable_header
            else {
                panic!("expected read")
            };
            let live = extent_id == ExtentId(2) && offset == Offset(63);
            let payload = live.then(|| {
                let batch = encode_batch(&[(1000, "k", "successor")], Compression::None);
                let mut bytes = BytesMut::new();
                bytes.put_u32(batch.len() as u32);
                bytes.put_u64(1000);
                bytes.put_u32(1);
                bytes.extend_from_slice(&batch);
                bytes.freeze()
            });
            io.send(Frame::new(
                VariableHeader::ReadResp {
                    request_id: req.request_id(),
                    stream_id: sid,
                    base_offset: offset,
                    entry_count: u32::from(live),
                    high_watermark: Offset(if live { 64 } else { 99 }),
                    extent_sealed: !live,
                    is_active_primary: live,
                },
                payload,
            ))
            .await
            .unwrap();
        }
    });
    let fetch = |offset| log.fetch_partition(sid, TimestampType::CreateTime, offset, 4096);
    let result = fetch(63).await.unwrap();
    assert_eq!(result.high_watermark, 64);
    assert_eq!(
        i64::from_be_bytes(result.records[..8].try_into().unwrap()),
        63
    );
    let err = tokio::time::timeout(Duration::from_secs(2), fetch(64))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        err,
        BrokerError::Storage {
            source: StorageError::ExtentImmutable {
                extent_id: ExtentId(2),
                ..
            },
            ..
        }
    ));
    let gap = tokio::time::timeout(Duration::from_secs(2), fetch(62))
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        gap,
        BrokerError::FetchMetadataTimeout { offset: 62, .. }
    ));
    assert!(matches!(
        fetch(65).await,
        Err(BrokerError::OffsetOutOfRange {
            offset: 65,
            high: 64,
            ..
        })
    ));
    manager.abort();
    node.abort();
}

/// A stale broker cache must not turn dropped Memory data into a retry loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial]
async fn memory_rollover_exposes_retained_start_to_fetch_and_list_offsets() {
    let cluster = crate::helpers::TestCluster::start(2, 1).await;
    let mut writer = RawKafkaClient::connect(&cluster.broker_addr(0)).await;
    let mut reader = RawKafkaClient::connect(&cluster.broker_addr(1)).await;
    let name = TopicName(StrBytes::from_static_str("memory-window"));
    let created: CreateTopicsResponse = writer
        .call(
            ApiKey::CreateTopics,
            7,
            &CreateTopicsRequest::default().with_topics(vec![
                CreatableTopic::default()
                    .with_name(name.clone())
                    .with_num_partitions(1)
                    .with_replication_factor(2),
            ]),
        )
        .await;
    assert_eq!(created.topics[0].error_code, 0);
    let fetch = |offset| {
        FetchRequest::default()
            .with_max_wait_ms(0)
            .with_min_bytes(0)
            .with_max_bytes(1024 * 1024)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(name.clone())
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(offset)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ])
    };
    let payload = "x".repeat(512 * 1024);
    // Fifteen batches fit in the initial 8 MiB extent; the sixteenth rolls over.
    for i in 0..16 {
        let batch = encode_batch(&[(1000 + i, "k", &payload)], Compression::None);
        let response: ProduceResponse = writer
            .call(
                ApiKey::Produce,
                9,
                &ProduceRequest::default()
                    .with_acks(-1)
                    .with_timeout_ms(5000)
                    .with_topic_data(vec![
                        TopicProduceData::default()
                            .with_name(name.clone())
                            .with_partition_data(vec![
                                PartitionProduceData::default()
                                    .with_index(0)
                                    .with_records(Some(batch)),
                            ]),
                    ]),
            )
            .await;
        assert_eq!(response.responses[0].partition_responses[0].error_code, 0);
        if i == 0 {
            let warm: FetchResponse = reader.call(ApiKey::Fetch, 12, &fetch(0)).await;
            assert_eq!(warm.responses[0].partitions[0].error_code, 0);
        }
    }
    let sid = cluster.brokers[0]
        .as_ref()
        .unwrap()
        .context()
        .catalog
        .get_topic("memory-window")
        .await
        .unwrap()
        .unwrap()
        .stream_id_for_partition(0)
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while cluster
            .sm
            .metadata_store()
            .get_stream(sid)
            .await
            .unwrap()
            .unwrap()
            .trim_offset
            == 0
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("rollover must publish the Memory floor");
    let expired: FetchResponse = reader.call(ApiKey::Fetch, 12, &fetch(0)).await;
    let pd = &expired.responses[0].partitions[0];
    assert_eq!(
        (pd.error_code, pd.log_start_offset, pd.high_watermark),
        (1, 15, 16)
    );
    let earliest: ListOffsetsResponse = reader
        .call(
            ApiKey::ListOffsets,
            6,
            &ListOffsetsRequest::default().with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(name.clone())
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(-2),
                    ]),
            ]),
        )
        .await;
    let start = &earliest.topics[0].partitions[0];
    assert_eq!((start.error_code, start.offset), (0, 15));
    let retained: FetchResponse = reader.call(ApiKey::Fetch, 12, &fetch(start.offset)).await;
    let pd = &retained.responses[0].partitions[0];
    assert_eq!(
        (pd.error_code, pd.log_start_offset, pd.high_watermark),
        (0, 15, 16)
    );
    assert!(!pd.records.as_ref().unwrap().is_empty());
    cluster.stop().await;
}
