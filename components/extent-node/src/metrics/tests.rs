use super::*;
use bytes::Bytes;
use common::types::{Epoch, ExtentId, ExtentPolicy, Offset, StorageClass, StreamConfig, StreamId};
use rpc::frame::{Frame, VariableHeader};
use server::handler::RequestHandler;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

#[test]
fn unavailable_system_sampler_returns_empty_metrics() {
    let sampler = ResourceSampler {
        sys: Mutex::new(None),
        pid: Pid::from_u32(std::process::id()),
    };
    let sample = sampler.sample();
    assert_eq!(sample.host_memory_total_bytes, 0);
    assert_eq!(sample.host_memory_available_bytes, 0);
    assert_eq!(sample.process_rss_bytes, 0);
    assert_eq!(sample.cpu_cores, 1);
    assert_eq!(sample.host_cpu_usage_ratio, 0.0);
    assert_eq!(sample.process_cpu_usage_ratio, 0.0);
}

#[tokio::test]
async fn collect_and_serve_prometheus_metrics_endpoint() {
    let mut store = ExtentNodeStore::new();
    store.set_max_memory_bytes(64 * 1024 * 1024);
    let store = Arc::new(store);

    // Register a primary stream with 4 KiB extent and append 2 records.
    let reg = Frame::new(
        VariableHeader::RegisterExtent {
            request_id: 1,
            extent_id: ExtentId(1),
            role: 0,
            start_offset: Offset(0),
            config: StreamConfig {
                stream_id: StreamId(10),
                replication_factor: 1,
                epoch: Epoch(0),
                storage_class: StorageClass::S3,
                timestamp_type: common::types::TimestampType::LogAppendTime,
                policy: ExtentPolicy {
                    cache: 2,
                    min_capacity: 4096,
                    max_capacity: 8192,
                    scale_factor: 2,
                    enable_extent_pool: false,
                },
            },
            replica_addrs: Vec::new(),
            timestamp_floor_ms: 0,
            trim_offset: 0,
            producer_state: None,
        },
        None,
    );
    store.handle_frame(reg, None).await;
    for req_id in 2..=3u32 {
        store
            .handle_frame(
                Frame::new(
                    VariableHeader::Append {
                        request_id: req_id,
                        stream_id: StreamId(10),
                        epoch: Epoch(0),
                        offset_span: 1,
                        timestamp_ms: 0,
                        sequence: common::types::EntrySequence::NONE,
                    },
                    Some(Bytes::from_static(b"hello-metrics")),
                ),
                None,
            )
            .await;
    }

    let sampler = Arc::new(ResourceSampler::new());
    let labels = NodeMetricLabels {
        node_id: "en-test-1".to_string(),
        availability_zone: "az-1".to_string(),
        placement_group: "pg-1".to_string(),
    };

    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let (addr, handle) = spawn_prometheus_server(
        "127.0.0.1:0",
        Arc::clone(&store),
        Arc::clone(&sampler),
        labels,
        shutdown_rx,
    )
    .await
    .expect("bind metrics server");

    let mut conn = TcpStream::connect(addr).await.unwrap();
    conn.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    conn.read_to_string(&mut resp).await.unwrap();

    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(resp.contains(
        "en_memory_budget_bytes{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\"} 67108864"
    ));
    assert!(resp.contains(
        "en_memory_arena_active_bytes{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\"} 4096"
    ));
    assert!(resp.contains(
        "en_streams_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 1"
    ));
    assert!(resp.contains(
        "en_extents_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",state=\"active\"} 1"
    ));
    assert!(resp.contains(
        "en_appends_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 2"
    ));
    assert!(resp.contains(
        "en_append_bytes_total{node_id=\"en-test-1\",az=\"az-1\",pg=\"pg-1\",role=\"primary\"} 26"
    ));
    assert!(resp.contains("en_memory_host_total_bytes{"));
    assert!(resp.contains("en_memory_process_rss_bytes{"));

    let _ = shutdown_tx.send(());
    handle.await.unwrap();
}
