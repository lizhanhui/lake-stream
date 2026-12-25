//! Integration tests for graceful shutdown S3 flush draining, immediate
//! Disconnect during slow S3 uploads (CARBON-004), and `/readyz`-gated
//! rolling restarts (CARBON-009).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::StreamManagerConfig;
use common::types::{ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use extent_node::s3_codec::S3ExtentFooter;
use log::info;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::sleep;

use crate::helpers::{
    en_config_with_s3, s3_client_for_test, s3_test_config, setup_cluster_with_s3,
    verify_s3_connectivity,
};
use crate::support;

// ─── Test 6: Graceful SIGTERM shutdown drains sealed S3 flushes before exit ─

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn graceful_shutdown_drains_sealed_s3_flushes_before_exit() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    // Single RF=1 S3 node so there is NO secondary DR fallback: the ONLY way
    // the sealed extents reach S3 and SM marks them Flushed is if Primary's
    // graceful `stop()` drains its S3 flusher + UpdateExtentFlushed before Disconnect.
    let (sm, sm_addr, mut en_map, _store) =
        setup_cluster_with_s3(1, &bucket, &namespace, path_style).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "test-graceful-shutdown-s3-drain",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 2048,
                max_capacity: 2048,
                cache: 4,
                scale_factor: 2,
                enable_extent_pool: false,
            },
        )
        .await
        .expect("create_stream");
    let (_eid, epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready");

    // Append enough records to trigger multiple autonomous extent seals back-to-back,
    // then seal via SM and IMMEDIATELY call `primary_en.stop().await` without waiting.
    let en_client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let payload = Bytes::from(vec![b'x'; 256]);
    for _ in 0..20 {
        en_client
            .append(stream_id, epoch, payload.clone())
            .await
            .expect("append");
    }
    sm_client.seal(stream_id, epoch).await.expect("seal");

    let primary_en = en_map.remove(&primary_addr).expect("primary EN in map");
    primary_en.stop().await;

    // Immediately after `stop()` returns, every sealed extent must ALREADY be
    // Flushed in SM metadata and readable from S3 (no secondary exists to DR-flush).
    let extents = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let flushed_extents: Vec<_> = extents
        .iter()
        .filter(|e| e.state == ExtentState::Flushed)
        .collect();
    let sealed_remaining: Vec<_> = extents
        .iter()
        .filter(|e| e.state == ExtentState::Immutable)
        .collect();
    assert!(
        !flushed_extents.is_empty(),
        "expected at least one flushed extent after graceful shutdown; extents={extents:?}"
    );
    assert!(
        sealed_remaining.is_empty(),
        "graceful shutdown must drain all sealed extents before exit; remaining sealed={sealed_remaining:?}"
    );

    let mut total_records = 0u32;
    for ext in &flushed_extents {
        let key = ext
            .s3_key
            .as_deref()
            .expect("flushed extent must carry s3_key");
        assert!(s3.exists(key).await, "S3 object {key} must exist");
        let data = s3.get_object(key).await.expect("get_object");
        let header = S3ExtentFooter::decode(&data).expect("decode header");
        total_records += header.entry_count;
        let _ = s3.delete_object(key).await;
    }
    assert_eq!(
        total_records, 20,
        "all 20 appended records must be durably flushed to S3 before stop() returns"
    );

    sm.stop().await;
    info!("[test] graceful_shutdown_drains_sealed_s3_flushes_before_exit: PASSED");
}

// ─── Test 8: Graceful stop disconnects immediately (<1s) while slow S3 upload drains RF=1 active extent (CARBON-004) ─

/// CARBON-004 regression: graceful `ExtentNode::stop()` disconnects immediately (<1s) while flushing RF=1 active S3 extents.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn graceful_stop_disconnects_immediately_and_flushes_rf1_active_s3_extent() {
    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    // Resolve upstream S3 host:port (e.g. "http://127.0.0.1:9000" -> "127.0.0.1:9000").
    let orig_endpoint =
        std::env::var("AWS_ENDPOINT_URL").unwrap_or_else(|_| "http://127.0.0.1:9000".to_string());
    let upstream_host_port = orig_endpoint
        .strip_prefix("http://")
        .unwrap_or(&orig_endpoint)
        .trim_end_matches('/')
        .to_string();

    // Spawn a transparent TCP proxy to Silo that injects a 3-second delay on S3 PUT uploads
    // once `delay_puts` is armed.
    let delay_puts = Arc::new(AtomicBool::new(false));
    let delay_puts_srv = Arc::clone(&delay_puts);
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let upstream_for_proxy = upstream_host_port.clone();
    let proxy_task = tokio::spawn(async move {
        while let Ok((mut client_sock, _)) = proxy_listener.accept().await {
            let upstream = upstream_for_proxy.clone();
            let flag = Arc::clone(&delay_puts_srv);
            tokio::spawn(async move {
                let mut peek_buf = [0u8; 8];
                if let Ok(n) = client_sock.peek(&mut peek_buf).await
                    && n >= 4
                    && &peek_buf[..4] == b"PUT "
                    && flag.load(Ordering::Acquire)
                {
                    sleep(Duration::from_secs(3)).await;
                }
                if let Ok(mut upstream_sock) = tokio::net::TcpStream::connect(&upstream).await {
                    let _ =
                        tokio::io::copy_bidirectional(&mut client_sock, &mut upstream_sock).await;
                } else {
                    let mut drain = [0u8; 64];
                    let _ = client_sock.read(&mut drain).await;
                }
            });
        }
    });

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 250,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 5000,
        ..StreamManagerConfig::default()
    };
    let store = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&store, Duration::from_secs(5)).await;

    let sm_addrs = vec![sm_addr.clone()];
    // Start en1 pointing at the 3s-PUT-delay proxy via explicit config (no env mutation).
    let mut en1_cfg = en_config_with_s3(&sm_addrs, &bucket, &namespace, path_style);
    en1_cfg.object_storage.s3_endpoint = format!("http://{proxy_addr}");
    let en1 = ExtentNode::start(en1_cfg).await;
    let en1_addr = en1.addr().to_string();
    sleep(Duration::from_millis(600)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // 1. Create RF=1 S3 stream while ONLY en1 is alive -> guaranteed on en1!
    let s_rf1 = cluster
        .create_stream(
            "carbon004-rf1-active-s3",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, _, pri_rf1) = cluster
        .wait_stream_ready(s_rf1, cluster.request_timeout())
        .await
        .unwrap();
    assert_eq!(pri_rf1, en1_addr);

    // Append 15 records into s_rf1's Active extent WITHOUT calling sm.seal()!
    for i in 0..15u64 {
        let r = cluster
            .append(s_rf1, Bytes::from(format!("rf1-active-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Start en2 and en3 and wait until all 3 nodes are alive AND have reported
    // their first metrics heartbeat (`heartbeat_interval_ms = 1000`), so no
    // node sits at the neutral 0.5 no-metrics score and drops mid-placement.
    let en2 = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &bucket, &namespace, path_style,
    ))
    .await;
    let en2_addr = en2.addr().to_string();
    let en3 = ExtentNode::start(en_config_with_s3(
        &sm_addrs, &bucket, &namespace, path_style,
    ))
    .await;
    let en3_addr = en3.addr().to_string();

    let metrics_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < metrics_deadline {
        let alive = store.get_alive_nodes().await.unwrap().len();
        let metrics = store.get_all_node_metrics().await.unwrap().len();
        if alive >= 3 && metrics >= 3 {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        store.get_alive_nodes().await.unwrap().len(),
        3,
        "all 3 ExtentNodes must register before placing s_rf2"
    );
    assert_eq!(
        store.get_all_node_metrics().await.unwrap().len(),
        3,
        "all 3 ExtentNodes must report metrics before placing s_rf2"
    );

    // Bring en2 and en3 up to en1's primary count (en1 already holds s_rf1)
    // using RF=1 Memory dummy streams, then create candidate RF=2 S3 streams
    // until one lands with its Primary on en1 (stopping en1 must trigger
    // primary failover rather than under-replication seal on a secondary).
    // At a (1, 1, 1) tie, each non-en1 winner gains +0.15 primary penalty,
    // guaranteeing en1 wins within at most 3 attempts.
    let mut en1_primaries = 1u32;
    let mut en2_primaries = 0u32;
    let mut en3_primaries = 0u32;
    let mut dummy = 0u32;
    while (en2_primaries < en1_primaries || en3_primaries < en1_primaries) && dummy < 16 {
        let dummy_sid = cluster
            .create_stream(
                &format!("carbon004-dummy-{dummy}"),
                1,
                StorageClass::Memory,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, pri) = cluster
            .wait_stream_ready(dummy_sid, cluster.request_timeout())
            .await
            .unwrap();
        if pri == en1_addr {
            en1_primaries += 1;
        } else if pri == en2_addr {
            en2_primaries += 1;
        } else if pri == en3_addr {
            en3_primaries += 1;
        }
        dummy += 1;
    }

    let mut s_rf2 = None;
    let mut last_pri = String::new();
    for attempt in 0..8u32 {
        let sid = cluster
            .create_stream(
                &format!("carbon004-rf2-failover-{attempt}"),
                2,
                StorageClass::S3,
                common::types::TimestampType::LogAppendTime,
                ExtentPolicy::default(),
            )
            .await
            .unwrap();
        let (_, _, pri) = cluster
            .wait_stream_ready(sid, cluster.request_timeout())
            .await
            .unwrap();
        info!(
            "[test] s_rf2 attempt={attempt} primary={pri} (en1={en1_addr}, dummies={dummy}, counts=({en1_primaries},{en2_primaries},{en3_primaries}))"
        );
        last_pri = pri;
        if last_pri == en1_addr {
            s_rf2 = Some(sid);
            break;
        }
    }
    let s_rf2 = s_rf2.unwrap_or_else(|| {
        panic!(
            "CARBON-004 requires s_rf2 primary on en1 ({en1_addr}), last attempt landed on {last_pri}"
        )
    });
    for i in 0..10u64 {
        let r = cluster
            .append(s_rf2, Bytes::from(format!("rf2-before-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // 2. Arm the 3s S3 PUT delay on en1 and initiate graceful `en1.stop()`.
    delay_puts.store(true, Ordering::Release);
    let stop_started = tokio::time::Instant::now();
    let stop_handle = tokio::spawn(async move {
        en1.stop().await;
    });

    // Criterion (a): SM MUST mark en1 Dead in < 1s WITHOUT waiting for the 3s S3 PUT!
    let dead_deadline = stop_started + Duration::from_millis(950);
    let mut marked_dead_at = None;
    while tokio::time::Instant::now() < dead_deadline {
        if !store.is_node_alive_by_addr(&en1_addr).await.unwrap() {
            marked_dead_at = Some(stop_started.elapsed());
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let dead_elapsed = marked_dead_at.expect(
        "CARBON-004(a): en1 must be marked Dead within <1s during graceful stop despite 3s S3 upload",
    );
    assert!(
        !stop_handle.is_finished(),
        "en1.stop() should still be draining the 3s S3 PUT when Disconnect completed at {dead_elapsed:?}"
    );
    info!("[test] en1 marked Dead in {dead_elapsed:?} while 3s S3 PUT still in flight");

    // Verify s_rf2 remains writable (fails over onto en2/en3 without waiting 3s!).
    let r_during = cluster
        .append(s_rf2, Bytes::from_static(b"rf2-during-en1-s3-drain"))
        .await
        .expect("s_rf2 append must succeed while en1 is draining S3");
    assert_eq!(r_during.offset, Offset(10));

    // Criterion (b): Wait for en1.stop() to finish (~3s) and verify s_rf1's Active
    // extent was sealed, uploaded to S3, and marked Flushed in MySQL!
    stop_handle.await.unwrap();

    let rf1_exts = sm_client
        .describe_stream(s_rf1, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let flushed_ext = rf1_exts
        .iter()
        .find(|e| e.state == ExtentState::Flushed)
        .unwrap_or_else(|| {
            panic!(
                "CARBON-004(b): RF=1 S3 active extent must be Flushed in MySQL when stop() returns: {rf1_exts:?}"
            )
        });
    assert_eq!(flushed_ext.start_offset, 0);
    assert_eq!(flushed_ext.end_offset, 15);
    let s3_key_rf1 = flushed_ext
        .s3_key
        .as_deref()
        .expect("Flushed RF=1 extent must carry s3_key");
    assert!(
        s3.exists(s3_key_rf1).await,
        "S3 object {s3_key_rf1} must exist"
    );
    let raw_obj = s3.get_object(s3_key_rf1).await.unwrap();
    let hdr = S3ExtentFooter::decode(&raw_obj).unwrap();
    assert_eq!(hdr.entry_count, 15);

    // Cold read all 15 RF=1 records via surviving en2/en3!
    let cold_recs = cluster
        .read(s_rf1, Offset(0), 15)
        .await
        .expect("stateless S3 cold read on surviving ENs must return all 15 RF=1 records");
    assert_eq!(cold_recs.len(), 15);
    for (i, rec) in cold_recs.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("rf1-active-{i}").as_bytes());
    }

    let _ = s3.delete_object(s3_key_rf1).await;
    for e in sm_client
        .describe_stream(s_rf2, 0, sm_client.request_timeout())
        .await
        .unwrap()
    {
        if let Some(ref k) = e.s3_key {
            let _ = s3.delete_object(k).await;
        }
    }
    proxy_task.abort();
    en2.stop().await;
    en3.stop().await;
    sm.stop().await;
    info!("[test] graceful_stop_disconnects_immediately_and_flushes_rf1_active_s3_extent: PASSED");
}

// ─── Test 10: Rolling restart across 3 ExtentNodes gated by /readyz (CARBON-009) ─

/// CARBON-009 regression: 3-node rolling restart gated by `/readyz` preserves 100% of RF=2 S3 writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn rolling_restart_readyz_gate_preserves_all_rf2_s3_writes() {
    async fn http_get_status(addr: std::net::SocketAddr, path: &str) -> (u16, String) {
        let mut conn = tokio::net::TcpStream::connect(addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        conn.write_all(req.as_bytes()).await.unwrap();
        let mut raw = String::new();
        conn.read_to_string(&mut raw).await.unwrap();
        let code = raw
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .unwrap_or(0);
        (code, raw)
    }

    support::init_logging("info");
    let (bucket, namespace, path_style) = s3_test_config();
    let s3 = s3_client_for_test(&bucket, &namespace, path_style).await;
    verify_s3_connectivity(&s3, &namespace).await;

    let sm_health_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        health_port: 0,
        controller_interval_ms: 300,
        leadership_lease_duration_secs: 3,
        flush_staleness_threshold_ms: 2000,
        ..StreamManagerConfig::default()
    };
    let meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let sm = StreamManager::start_with_listeners(
        sm_cfg,
        stream_manager::StreamManagerListeners {
            health: Some(sm_health_listener),
            ..Default::default()
        },
    )
    .await;
    let sm_addr = sm.addr().to_string();
    let sm_health_addr = sm
        .health_addr()
        .expect("StreamManager health server must be bound");
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    // Verify SM /healthz and /readyz return 200 OK.
    assert_eq!(http_get_status(sm_health_addr, "/healthz").await.0, 200);
    assert_eq!(http_get_status(sm_health_addr, "/readyz").await.0, 200);

    let sm_addrs = vec![sm_addr.clone()];
    let sm_health_addrs = vec![sm_health_addr.to_string()];
    let start_en = |node_id: &str| {
        let mut cfg = en_config_with_s3(&sm_addrs, &bucket, &namespace, path_style);
        cfg.node_id = node_id.to_string();
        cfg.metrics_port = 0;
        cfg.stream_manager_health_addrs = sm_health_addrs.clone();
        async move {
            let metrics_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            ExtentNode::start_with_listeners(
                cfg,
                extent_node::ExtentNodeListeners {
                    metrics: Some(metrics_listener),
                    ..Default::default()
                },
            )
            .await
        }
    };

    let mut pods: Vec<(String, Option<ExtentNode>)> = vec![
        ("roll-en-0".into(), None),
        ("roll-en-1".into(), None),
        ("roll-en-2".into(), None),
    ];
    for (nid, slot) in &mut pods {
        *slot = Some(start_en(nid).await);
    }
    sleep(Duration::from_millis(700)).await;

    let cluster = ClusterClient::connect(&sm_addr).await.unwrap();
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    let stream_id = cluster
        .create_stream(
            "carbon009-rolling-restart-rf2",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();

    let mut next_expected: u64 = 0;
    let mut append_wave = |count: u64| {
        let start = next_expected;
        next_expected += count;
        start..next_expected
    };

    // Initial wave before rolling restart.
    for i in append_wave(10) {
        let r = cluster
            .append(stream_id, Bytes::from(format!("roll-msg-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Verify `/readyz` blocks (503) if an S3 Sealed extent has only 1 surviving copy:
    // check directly via `?exclude_node=` against a replica hosting the active RF=2 extent!
    let initial_exts = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let active_primary_addr = initial_exts[0]
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    let active_primary_nid = pods
        .iter()
        .find(|(_, en)| en.as_ref().unwrap().addr().to_string() == active_primary_addr)
        .unwrap()
        .0
        .clone();
    let (exclude_code, exclude_body) = http_get_status(
        sm_health_addr,
        &format!("/cluster/drain-safe?exclude_node={active_primary_nid}"),
    )
    .await;
    assert_eq!(
        exclude_code, 503,
        "excluding RF=2 active replica must report unsafe (503): {exclude_body}"
    );

    // Perform a full 3-pod StatefulSet rolling restart (roll-en-2 -> roll-en-1 -> roll-en-0),
    // waiting strictly on each restarted pod's `/readyz` == 200 OK before rolling the next pod!
    for idx in (0..3).rev() {
        let nid = pods[idx].0.clone();
        info!("[test] rolling restart step: stopping {nid}");
        pods[idx].1.take().unwrap().stop().await;

        // Restart fresh empty pod with same node_id.
        pods[idx].1 = Some(start_en(&nid).await);
        let ready_addr = pods[idx].1.as_ref().unwrap().metrics_addr().unwrap();

        // Wait until `/readyz` returns 200 OK (proving failover completed AND all
        // single-copy Sealed S3 extents reached Flushed!).
        let ready_deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let (code, body) = http_get_status(ready_addr, "/readyz").await;
            if code == 200 {
                info!("[test] {nid} /readyz returned 200 OK");
                break;
            }
            assert!(
                tokio::time::Instant::now() < ready_deadline,
                "timed out waiting for {nid} /readyz == 200 OK; last response: {code} {body}"
            );
            sleep(Duration::from_millis(150)).await;
        }

        // Write a new wave of records after each pod rolls!
        for i in append_wave(10) {
            let r = cluster
                .append(stream_id, Bytes::from(format!("roll-msg-{i}")))
                .await
                .unwrap_or_else(|e| panic!("append {i} after rolling {nid} failed: {e}"));
            assert_eq!(r.offset, Offset(i));
        }
    }

    // Verify 100% of sealed extents reached Flushed and 0 acknowledged records were lost!
    let final_exts = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    let sealed_unflushed: Vec<_> = final_exts
        .iter()
        .filter(|e| e.state == ExtentState::Immutable && e.end_offset > e.start_offset)
        .collect();
    assert!(
        sealed_unflushed.is_empty(),
        "CARBON-009: every sealed extent must reach Flushed during rolling restart: {final_exts:?}"
    );

    let all_recs = cluster
        .read(stream_id, Offset(0), next_expected as u16)
        .await
        .expect("all records written across 3-pod rolling restart must be readable");
    assert_eq!(all_recs.len(), next_expected as usize);
    for (i, rec) in all_recs.iter().enumerate() {
        assert_eq!(rec.payload.as_ref(), format!("roll-msg-{i}").as_bytes());
    }

    for ext in &final_exts {
        if let Some(ref k) = ext.s3_key {
            let _ = s3.delete_object(k).await;
        }
    }
    for (_, en) in pods {
        if let Some(en) = en {
            en.stop().await;
        }
    }
    sm.stop().await;
    info!(
        "[test] rolling_restart_readyz_gate_preserves_all_rf2_s3_writes: PASSED ({next_expected} records verified)"
    );
}
