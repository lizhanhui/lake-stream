use std::time::{Duration, Instant};

use broker_core::config::BrokerConfig;
use bytes::{BufMut, Bytes, BytesMut};
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::StorageClass;
use extent_node::ExtentNode;
use kafka_protocol::messages::create_topics_request::CreatableTopic;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, CreateTopicsRequest, CreateTopicsResponse, DeleteTopicsRequest,
    DeleteTopicsResponse, FetchRequest, FetchResponse, ListOffsetsRequest, ListOffsetsResponse,
    ProduceRequest, ProduceResponse, RequestHeader, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, StrBytes};
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use protocol_kafka::KafkaServer;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::helpers::{RawKafkaClient, encode_batch};
use crate::support;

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
    if std::env::var_os("AWS_ENDPOINT_URL").is_none() {
        eprintln!("skipping S3 cold Kafka Fetch test: set AWS_ENDPOINT_URL + credentials to run");
        return;
    }

    let bucket = std::env::var("S3_BUCKET").unwrap_or_else(|_| "lake-stream-test".to_string());
    let namespace = format!("kafka-s3-test-{}", std::process::id());
    let probe_cfg = common::config::ObjectStorageConfig {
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
        controller_interval_ms: 500,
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
        object_storage: common::config::ObjectStorageConfig {
            s3_bucket: bucket,
            s3_namespace: namespace,
            s3_path_style: true,
            s3_compression: "lz4".into(),
            ..Default::default()
        },
        flushed_cache_ttl_secs: 1,
        ..Default::default()
    })
    .await;
    support::poll_alive_nodes(&meta, 1, Duration::from_secs(10)).await;

    let broker = KafkaServer::start(BrokerConfig {
        broker_id: 1,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        default_replication_factor: 1,
        default_storage_class: StorageClass::S3.as_u8(),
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
    let sm_cli = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let (ep2, _) = sm_cli
        .seal(stream_id, common::types::Epoch(1))
        .await
        .unwrap();
    assert_eq!(ep2, common::types::Epoch(2));

    let flush_deadline = Instant::now() + Duration::from_secs(15);
    let mut flushed_s3_key = None;
    while Instant::now() < flush_deadline {
        let exts = sm_cli
            .describe_stream(stream_id, 0, sm_cli.request_timeout())
            .await
            .unwrap();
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
        let exts = sm_cli
            .describe_stream(stream_id, 0, sm_cli.request_timeout())
            .await
            .unwrap();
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
        controller_interval_ms: 500,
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
    support::poll_alive_nodes(&meta, 1, Duration::from_secs(10)).await;

    let broker = KafkaServer::start(BrokerConfig {
        broker_id: 1,
        bind_ip: "127.0.0.1".into(),
        advertise_host: Some("127.0.0.1".into()),
        kafka_port: 0,
        health_port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        default_replication_factor: 1,
        default_storage_class: StorageClass::Memory.as_u8(),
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
        controller_interval_ms: 500,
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
    support::poll_alive_nodes(&meta, ens.len(), Duration::from_secs(10)).await;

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
                default_storage_class: StorageClass::Memory.as_u8(),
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
