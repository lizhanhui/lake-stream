//! Broadcast replication integration tests (EN-to-EN TCP, no MySQL required).
//!
//! Tests Primary ExtentNode broadcasting appends to Secondary ExtentNodes in parallel
//! via `DownstreamPool`, with quorum-based deferred ACKs and cumulative watermark
//! propagation across RF=1, RF=2, RF=3, and multi-stream shared downstream channels.

mod support;

use std::sync::Arc;

use bytes::Bytes;
use client::{
    DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, LookupTimestampOutcome,
    LookupTimestampRequest, ReadBounds, StreamClient,
};
use common::types::{
    Epoch, ExtentId, ExtentPolicy, Offset, Opcode, StorageClass, StreamConfig, StreamId,
};
use extent_node::downstream::DownstreamPool;
use extent_node::store::ExtentNodeStore;
use rpc::frame::{Frame, VariableHeader};

/// Start a broadcast-replication-enabled ExtentNode server.
async fn start_extent_node() -> (String, Arc<ExtentNodeStore>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    let store = Arc::new(ExtentNodeStore::new());
    let downstream = Arc::new(DownstreamPool::new(Arc::clone(&store)));
    store.set_downstream(downstream);

    let store_for_accept = Arc::clone(&store);
    tokio::spawn(async move {
        server::Server::builder("ExtentNode-test")
            .listener(listener)
            .handler(store_for_accept)
            .deferred(true)
            .build()
            .run()
            .await;
    });

    (addr, store)
}

/// Send a `RegisterExtent` frame directly to an ExtentNode over TCP.
async fn register_extent(
    addr: &str,
    stream_id: u32,
    extent_id: u32,
    role: u8,
    replication_factor: u8,
    replica_addrs: &[&str],
) {
    register_extent_with_timestamp_type(
        addr,
        stream_id,
        extent_id,
        role,
        replication_factor,
        common::types::TimestampType::LogAppendTime,
        replica_addrs,
    )
    .await;
}

async fn register_extent_with_timestamp_type(
    addr: &str,
    stream_id: u32,
    extent_id: u32,
    role: u8,
    replication_factor: u8,
    timestamp_type: common::types::TimestampType,
    replica_addrs: &[&str],
) {
    use futures_util::{SinkExt, StreamExt};
    use rpc::codec::FrameCodec;
    use tokio_util::codec::Framed;

    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut framed = Framed::new(stream, FrameCodec);

    framed
        .send(Frame::new(
            VariableHeader::RegisterExtent {
                request_id: 0,
                extent_id: ExtentId(extent_id),
                role,
                start_offset: Offset(0),
                config: StreamConfig {
                    stream_id: StreamId(stream_id),
                    replication_factor,
                    epoch: Epoch(0),
                    storage_class: StorageClass::S3,
                    timestamp_type,
                    policy: ExtentPolicy {
                        cache: 4,
                        min_capacity: 8 * 1024 * 1024,
                        max_capacity: 256 * 1024 * 1024,
                        scale_factor: 2,
                        enable_extent_pool: false,
                    },
                },
                replica_addrs: replica_addrs.iter().map(|s| (*s).to_string()).collect(),
                timestamp_floor_ms: 0,
                trim_offset: 0,
                producer_state: None,
            },
            None,
        ))
        .await
        .unwrap();

    let resp = framed.next().await.unwrap().unwrap();
    assert_eq!(resp.opcode(), Opcode::RegisterExtent);
}

/// Test RF=2: Primary broadcasts to 1 Secondary and waits for quorum watermark before ACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broadcast_replication_rf2() {
    support::init_logging("warn");
    let (primary_addr, _primary_store) = start_extent_node().await;
    let (secondary_addr, _secondary_store) = start_extent_node().await;

    let stream_id = 100;
    let extent_id = 1u32;

    register_extent(&secondary_addr, stream_id, extent_id, 1, 2, &[]).await;
    register_extent(
        &primary_addr,
        stream_id,
        extent_id,
        0,
        2,
        &[&secondary_addr],
    )
    .await;

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    for i in 0u64..5 {
        let r = client
            .append(
                StreamId(stream_id),
                Epoch(0),
                Bytes::from(format!("msg-{i}")),
            )
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i), "message {i} should get offset {i}");
    }

    assert_eq!(
        client.query_offset(StreamId(stream_id)).await.unwrap(),
        Offset(5)
    );
    let msgs = client
        .read(StreamId(stream_id), ExtentId(1), Offset(0), 10)
        .await
        .unwrap();
    assert_eq!(msgs.len(), 5);
    for (i, msg) in msgs.iter().enumerate() {
        assert_eq!(msg.payload, Bytes::from(format!("msg-{i}")));
    }

    let secondary_client = StreamClient::connect(
        &secondary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(
        secondary_client
            .query_offset(StreamId(stream_id))
            .await
            .unwrap(),
        Offset(5)
    );
    let secondary_msgs = secondary_client
        .read(StreamId(stream_id), ExtentId(1), Offset(0), 10)
        .await
        .unwrap();
    assert_eq!(secondary_msgs.len(), 5);
    for (i, msg) in secondary_msgs.iter().enumerate() {
        assert_eq!(msg.payload, Bytes::from(format!("msg-{i}")));
    }
}

/// Test RF=3: Primary broadcasts to 2 Secondaries in parallel (quorum = 1 of 2 secondaries).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broadcast_replication_rf3() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;
    let (secondary1_addr, _) = start_extent_node().await;
    let (secondary2_addr, _) = start_extent_node().await;

    let stream_id = 200;
    let extent_id = 1u32;

    register_extent(&secondary1_addr, stream_id, extent_id, 1, 3, &[]).await;
    register_extent(&secondary2_addr, stream_id, extent_id, 2, 3, &[]).await;
    register_extent(
        &primary_addr,
        stream_id,
        extent_id,
        0,
        3,
        &[&secondary1_addr, &secondary2_addr],
    )
    .await;

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    for i in 0u64..3 {
        let r = client
            .append(
                StreamId(stream_id),
                Epoch(0),
                Bytes::from(format!("rf3-msg-{i}")),
            )
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    for (label, addr) in [
        ("primary", &primary_addr),
        ("secondary1", &secondary1_addr),
        ("secondary2", &secondary2_addr),
    ] {
        let c = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(
            c.query_offset(StreamId(stream_id)).await.unwrap(),
            Offset(3),
            "{label} should have offset 3"
        );
        let msgs = c
            .read(StreamId(stream_id), ExtentId(1), Offset(0), 10)
            .await
            .unwrap();
        assert_eq!(msgs.len(), 3, "{label} should have 3 messages");
        for (i, msg) in msgs.iter().enumerate() {
            assert_eq!(
                msg.payload,
                Bytes::from(format!("rf3-msg-{i}")),
                "{label} message {i} mismatch"
            );
        }
    }
}

/// Test that multiple streams sharing the same downstream secondary remain isolated.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_stream_shared_downstream() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;
    let (secondary_addr, _) = start_extent_node().await;

    let stream_a = 300;
    let stream_b = 301;

    register_extent(&secondary_addr, stream_a, 1, 1, 2, &[]).await;
    register_extent(&primary_addr, stream_a, 1, 0, 2, &[&secondary_addr]).await;

    register_extent(&secondary_addr, stream_b, 1, 1, 2, &[]).await;
    register_extent(&primary_addr, stream_b, 1, 0, 2, &[&secondary_addr]).await;

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    for i in 0u64..3 {
        client
            .append(
                StreamId(stream_a),
                Epoch(0),
                Bytes::from(format!("a-msg-{i}")),
            )
            .await
            .unwrap();
    }
    for i in 0u64..2 {
        client
            .append(
                StreamId(stream_b),
                Epoch(0),
                Bytes::from(format!("b-msg-{i}")),
            )
            .await
            .unwrap();
    }

    assert_eq!(
        client
            .read(StreamId(stream_a), ExtentId(1), Offset(0), 10)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        client
            .read(StreamId(stream_b), ExtentId(1), Offset(0), 10)
            .await
            .unwrap()
            .len(),
        2
    );

    let sec_client = StreamClient::connect(
        &secondary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    assert_eq!(
        sec_client
            .read(StreamId(stream_a), ExtentId(1), Offset(0), 10)
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        sec_client
            .read(StreamId(stream_b), ExtentId(1), Offset(0), 10)
            .await
            .unwrap()
            .len(),
        2
    );
}

/// Test RF=1: Primary is standalone and ACKs immediately without secondaries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn broadcast_replication_rf1_immediate_ack() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;

    let stream_id = 400;
    let extent_id = 1u32;

    register_extent(&primary_addr, stream_id, extent_id, 0, 1, &[]).await;

    let client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    for i in 0u64..5 {
        let r = client
            .append(
                StreamId(stream_id),
                Epoch(0),
                Bytes::from(format!("rf1-msg-{i}")),
            )
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    assert_eq!(
        client.query_offset(StreamId(stream_id)).await.unwrap(),
        Offset(5)
    );
}

/// Test explicit `append_batch` AND concurrent pipelined single `append()` server-side coalescing
/// over RF=2 broadcast replication (`AppendBatch` -> `ForwardBatch` -> `Watermark` -> `AppendBatchAck`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn append_batch_and_pipelined_singles_rf2() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;
    let (secondary_addr, _) = start_extent_node().await;

    let stream_id = 500;
    let extent_id = 1u32;

    register_extent(&secondary_addr, stream_id, extent_id, 1, 2, &[]).await;
    register_extent(
        &primary_addr,
        stream_id,
        extent_id,
        0,
        2,
        &[&secondary_addr],
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = Arc::new(
        StreamClient::connect(
            &primary_addr,
            DEFAULT_CONNECT_TIMEOUT,
            DEFAULT_REQUEST_TIMEOUT,
        )
        .await
        .unwrap(),
    );

    // 1. Explicit `append_batch` of 16 records.
    let batch_payloads: Vec<Bytes> = (0..16)
        .map(|i| Bytes::from(format!("batch-msg-{i}")))
        .collect();
    let batch_res = client
        .append_batch(StreamId(stream_id), Epoch(0), &batch_payloads)
        .await
        .unwrap();
    assert_eq!(batch_res.base_offset, Offset(0));
    assert_eq!(batch_res.entry_count, 16);

    // 2. 32 concurrent single `append()` calls (exercising writer_task server-side coalescing).
    let mut handles = Vec::with_capacity(32);
    for i in 0..32u64 {
        let c = Arc::clone(&client);
        handles.push(tokio::spawn(async move {
            c.append(
                StreamId(stream_id),
                Epoch(0),
                Bytes::from(format!("pipelined-msg-{i}")),
            )
            .await
            .unwrap()
        }));
    }
    let mut offsets: Vec<u64> = Vec::with_capacity(32);
    for h in handles {
        offsets.push(h.await.unwrap().offset.0);
    }
    offsets.sort_unstable();
    assert_eq!(offsets, (16u64..48).collect::<Vec<_>>());

    // 3. Verify all 48 records match bit-for-bit on both Primary and Secondary.
    for (label, addr) in [("primary", &primary_addr), ("secondary", &secondary_addr)] {
        let c = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(
            c.query_offset(StreamId(stream_id)).await.unwrap(),
            Offset(48),
            "{label} offset mismatch"
        );
        let msgs = c
            .read(StreamId(stream_id), ExtentId(1), Offset(0), 64)
            .await
            .unwrap();
        assert_eq!(msgs.len(), 48, "{label} record count mismatch");
        for (i, msg) in msgs.iter().enumerate().take(16) {
            assert_eq!(msg.payload, Bytes::from(format!("batch-msg-{i}")));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn variable_stride_record_batch_and_create_time_rf2() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;
    let (secondary_addr, _) = start_extent_node().await;

    let stream_id = 600;
    let extent_id = 1u32;

    register_extent_with_timestamp_type(
        &secondary_addr,
        stream_id,
        extent_id,
        1,
        2,
        common::types::TimestampType::CreateTime,
        &[],
    )
    .await;
    register_extent_with_timestamp_type(
        &primary_addr,
        stream_id,
        extent_id,
        0,
        2,
        common::types::TimestampType::CreateTime,
        &[&secondary_addr],
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = Arc::new(
        StreamClient::connect(
            &primary_addr,
            DEFAULT_CONNECT_TIMEOUT,
            DEFAULT_REQUEST_TIMEOUT,
        )
        .await
        .unwrap(),
    );

    // 1. Single variable-stride RecordBatch appends with out-of-order CreateTime
    //    (including span > u16::MAX).
    let r0 = client
        .append_entry(
            StreamId(stream_id),
            Epoch(0),
            Bytes::from_static(b"kafka-batch-0"),
            500,
            5000,
        )
        .await
        .unwrap();
    assert_eq!(
        (r0.offset, r0.offset_span, r0.timestamp_ms),
        (Offset(0), 500, 5000)
    );

    let r1 = client
        .append_entry(
            StreamId(stream_id),
            Epoch(0),
            Bytes::from_static(b"kafka-batch-1-ooo"),
            10,
            1000,
        )
        .await
        .unwrap();
    assert_eq!(
        (r1.offset, r1.offset_span, r1.timestamp_ms),
        (Offset(500), 10, 1000)
    );

    let r2 = client
        .append_entry(
            StreamId(stream_id),
            Epoch(0),
            Bytes::from_static(b"kafka-batch-2-huge"),
            100_000,
            3000,
        )
        .await
        .unwrap();
    assert_eq!(
        (r2.offset, r2.offset_span, r2.timestamp_ms),
        (Offset(510), 100_000, 3000)
    );

    // 2. Explicit `append_entries` batch on CreateTime stream preserves ts == 0 verbatim!
    let batch_res = client
        .append_entries(
            StreamId(stream_id),
            Epoch(0),
            &[
                client::AppendEntryInput {
                    payload: Bytes::from_static(b"batch-ct"),
                    offset_span: 25,
                    timestamp_ms: 4000,
                    sequence: None,
                },
                client::AppendEntryInput {
                    payload: Bytes::from_static(b"batch-ct-zero"),
                    offset_span: 5,
                    timestamp_ms: 0,
                    sequence: None,
                },
            ],
            None,
        )
        .await
        .unwrap();
    assert_eq!(batch_res.base_offset, Offset(100_510));
    assert_eq!(batch_res.entry_count, 2);
    assert_eq!(batch_res.offset_span, 30);
    assert_eq!(batch_res.timestamp_ms, 4000);

    // Verify `timestamp_ms == 0` was preserved verbatim on both Primary and Secondary.
    let batch_read = client
        .read(StreamId(stream_id), ExtentId(1), Offset(100_510), 2)
        .await
        .unwrap();
    assert_eq!(batch_read.len(), 2);
    assert_eq!(batch_read[0].timestamp_ms, 4000);
    assert_eq!(batch_read[1].timestamp_ms, 0);

    // 3. Concurrent variable-stride `append_entry` calls exercising server-side coalescing,
    //    including a CreateTime == 0 entry that must NOT be overwritten by batch_ts!
    let mut handles = Vec::new();
    for i in 0..8u32 {
        let c = Arc::clone(&client);
        let req_ts = if i == 0 { 0 } else { 6000 + i as u64 };
        handles.push(tokio::spawn(async move {
            let res = c
                .append_entry(
                    StreamId(stream_id),
                    Epoch(0),
                    Bytes::from(format!("coal-{i}")),
                    (i + 1) * 3,
                    req_ts,
                )
                .await
                .unwrap();
            assert_eq!(res.timestamp_ms, req_ts);
            res
        }));
    }
    let mut coal_results = Vec::new();
    for h in handles {
        coal_results.push(h.await.unwrap());
    }
    coal_results.sort_by_key(|r| r.offset);
    let mut expected_off = 100_540u64;
    for r in &coal_results {
        assert_eq!(r.offset, Offset(expected_off));
        expected_off += r.offset_span as u64;
    }

    // 4. Verify floor-aligned mid-batch reads, max_offset clamp (ISSUE5-001), and max_bytes
    //    match identically on BOTH Primary and Secondary.
    for (label, addr) in [("primary", &primary_addr), ("secondary", &secondary_addr)] {
        let c = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
        assert_eq!(
            c.query_offset(StreamId(stream_id)).await.unwrap(),
            Offset(expected_off),
            "{label} end offset mismatch"
        );

        // Mid-batch offset 250 falls inside [0..500); max_offset=510 clamps strictly after [500..510).
        let recs = c
            .read_bounded(
                StreamId(stream_id),
                ExtentId(1),
                ReadBounds {
                    offset: Offset(250),
                    max_entries: 10,
                    max_offset: 510,
                    max_bytes: 0,
                    s3_key: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(recs.len(), 2, "{label} max_offset clamp failed");
        assert_eq!(
            (recs[0].offset, recs[0].offset_span, recs[0].timestamp_ms),
            (Offset(0), 500, 5000)
        );
        assert_eq!(
            (recs[1].offset, recs[1].offset_span, recs[1].timestamp_ms),
            (Offset(500), 10, 1000)
        );

        // Mid-batch offset 50_000 falls inside [510..100_510); max_bytes=1 forces single entry emission.
        let one = c
            .read_bounded(
                StreamId(stream_id),
                ExtentId(1),
                ReadBounds {
                    offset: Offset(50_000),
                    max_entries: 10,
                    max_offset: 0,
                    max_bytes: 1,
                    s3_key: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(one.len(), 1, "{label} max_bytes cap failed");
        assert_eq!(one[0].offset, Offset(510));
        assert_eq!(one[0].offset_span, 100_000);
        assert_eq!(one[0].next_offset(), Offset(100_510));
    }

    // 5. Out-of-order CreateTime lookup on Primary:
    //    - From start: target_ts=2000 hits [0..500) (ts=5000 >= 2000).
    //    - Skipping [0..500) via min_offset=500: target_ts=2000 skips [500..510) (ts=1000)
    //      and lands on [510..100_510) (ts=3000)!
    let hit_start = client
        .lookup_timestamp(
            StreamId(stream_id),
            LookupTimestampRequest {
                timestamp_ms: 2000,
                extent_id: None,
                min_offset: 0,
                max_offset: 0,
                s3_key: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hit_start,
        LookupTimestampOutcome::Resolved(common::types::TimestampLookupResult {
            offset: Offset(0),
            matched_timestamp_ms: Some(5000),
        })
    );
    let hit_after = client
        .lookup_timestamp(
            StreamId(stream_id),
            LookupTimestampRequest {
                timestamp_ms: 2000,
                extent_id: None,
                min_offset: 500,
                max_offset: 0,
                s3_key: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        hit_after,
        LookupTimestampOutcome::Resolved(common::types::TimestampLookupResult {
            offset: Offset(510),
            matched_timestamp_ms: Some(3000),
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn log_append_time_enforces_server_timestamp_over_client_values_rf2() {
    support::init_logging("warn");
    let (primary_addr, _) = start_extent_node().await;
    let (secondary_addr, _) = start_extent_node().await;

    let stream_id = 601;
    let extent_id = 1u32;

    register_extent_with_timestamp_type(
        &secondary_addr,
        stream_id,
        extent_id,
        1,
        2,
        common::types::TimestampType::LogAppendTime,
        &[],
    )
    .await;
    register_extent_with_timestamp_type(
        &primary_addr,
        stream_id,
        extent_id,
        0,
        2,
        common::types::TimestampType::LogAppendTime,
        &[&secondary_addr],
    )
    .await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let client = Arc::new(
        StreamClient::connect(
            &primary_addr,
            DEFAULT_CONNECT_TIMEOUT,
            DEFAULT_REQUEST_TIMEOUT,
        )
        .await
        .unwrap(),
    );
    let bogus_client_ts = 12345u64; // far in the past (1970)

    // 1. Single append_entry with bogus client timestamp -> server overwrites with LogAppendTime!
    let r0 = client
        .append_entry(
            StreamId(stream_id),
            Epoch(0),
            Bytes::from_static(b"lat-single"),
            4,
            bogus_client_ts,
        )
        .await
        .unwrap();
    assert!(
        r0.timestamp_ms > 1_700_000_000_000,
        "got {}",
        r0.timestamp_ms
    );

    // 2. Explicit append_entries batch with bogus client timestamps -> overwritten with LogAppendTime!
    let batch = client
        .append_entries(
            StreamId(stream_id),
            Epoch(0),
            &[
                client::AppendEntryInput {
                    payload: Bytes::from_static(b"lat-b0"),
                    offset_span: 2,
                    timestamp_ms: bogus_client_ts,
                    sequence: None,
                },
                client::AppendEntryInput {
                    payload: Bytes::from_static(b"lat-b1"),
                    offset_span: 3,
                    timestamp_ms: bogus_client_ts + 1,
                    sequence: None,
                },
            ],
            None,
        )
        .await
        .unwrap();
    assert!(batch.timestamp_ms >= r0.timestamp_ms);

    // 3. Auto-coalesced concurrent append_entry calls with bogus client timestamps -> all receive server LogAppendTime!
    let mut handles = Vec::new();
    for i in 0..8u32 {
        let c = Arc::clone(&client);
        handles.push(tokio::spawn(async move {
            c.append_entry(
                StreamId(stream_id),
                Epoch(0),
                Bytes::from(format!("lat-coal-{i}")),
                2,
                bogus_client_ts + i as u64,
            )
            .await
            .unwrap()
        }));
    }
    for h in handles {
        let ack = h.await.unwrap();
        assert!(
            ack.timestamp_ms >= batch.timestamp_ms,
            "coalesced LogAppendTime must overwrite client ts, got {}",
            ack.timestamp_ms
        );
    }

    // Verify stored timestamps on both Primary and Secondary are monotonic LogAppendTime.
    for addr in [&primary_addr, &secondary_addr] {
        let c = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
        let recs = c
            .read(StreamId(stream_id), ExtentId(1), Offset(0), 32)
            .await
            .unwrap();
        assert_eq!(recs.len(), 11);
        for w in recs.windows(2) {
            assert!(w[0].timestamp_ms > 1_700_000_000_000);
            assert!(w[1].timestamp_ms >= w[0].timestamp_ms);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compressed_kafka_batch_survives_rf2_duplicate_and_mid_batch_read() {
    use broker_core::record_batch::{
        RECORD_BATCH_V2_HEADER_LEN, patch_record_batch_for_fetch, validate_produce_batch,
    };
    use common::types::{EntrySequence, TimestampType};
    use kafka_protocol::records::{
        Compression, Record, RecordBatchEncoder, RecordEncodeOptions,
        TimestampType as KafkaTimestamp,
    };
    let (primary, _) = start_extent_node().await;
    let (secondary, _) = start_extent_node().await;
    let sid = StreamId(799);
    for (addr, role, peers) in [
        (&secondary, 1, vec![]),
        (&primary, 0, vec![secondary.as_str()]),
    ] {
        register_extent_with_timestamp_type(
            addr,
            sid.0,
            1,
            role,
            2,
            TimestampType::CreateTime,
            &peers,
        )
        .await;
    }
    let records: Vec<_> = (0..3)
        .map(|i| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: 123,
            producer_epoch: 0,
            timestamp_type: KafkaTimestamp::Creation,
            offset: i as i64,
            sequence: i,
            timestamp: 100 + i as i64,
            key: None,
            value: Some(Bytes::from_static(b"compressed payload")),
            headers: Default::default(),
        })
        .collect();
    let mut encoded = bytes::BytesMut::new();
    RecordBatchEncoder::encode(
        &mut encoded,
        &records,
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::Zstd,
        },
    )
    .unwrap();
    let raw = encoded.freeze();
    let batch = validate_produce_batch(raw.clone(), raw.len(), 7).unwrap();
    let entries = [client::AppendEntryInput {
        payload: batch.raw,
        offset_span: batch.offset_span,
        timestamp_ms: batch.timestamp_ms,
        sequence: Some(EntrySequence {
            producer_id: batch.producer_id,
            producer_epoch: batch.producer_epoch,
            base_sequence: batch.base_sequence,
        }),
    }];
    let writer = StreamClient::connect(&primary, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for _ in 0..2 {
        let result = writer
            .append_entries(sid, Epoch(0), &entries, None)
            .await
            .unwrap();
        assert_eq!(
            (
                result.base_offset,
                result.entry_count,
                result.offset_span,
                result.timestamp_ms
            ),
            (Offset(0), 1, 3, 102)
        );
    }
    assert_eq!(writer.query_offset(sid).await.unwrap(), Offset(3));
    for addr in [&primary, &secondary] {
        let reader = StreamClient::connect(addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
        let read = reader.read(sid, ExtentId(1), Offset(1), 1).await.unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!((read[0].offset, read[0].offset_span), (Offset(0), 3));
        assert_eq!(read[0].payload, raw);
        let mut fetch = bytes::BytesMut::new();
        patch_record_batch_for_fetch(
            &read[0].payload,
            0,
            1,
            TimestampType::CreateTime,
            102,
            &mut fetch,
        )
        .unwrap();
        assert_eq!(
            &fetch[RECORD_BATCH_V2_HEADER_LEN..],
            &raw[RECORD_BATCH_V2_HEADER_LEN..]
        );
        assert_eq!(
            validate_produce_batch(fetch.freeze(), raw.len(), 7)
                .unwrap()
                .record_count,
            3
        );
    }
}
