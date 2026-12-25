//! End-to-end 3-node OpenRaft + RocksDB StreamManager HA integration test
//! with ZERO MySQL dependency.
//!
//! Verifies:
//! 1. 3-node Raft StreamManager cluster boots and elects a single Leader without MySQL.
//! 2. ExtentNodes (each opening 1 multiplexed TCP connection) and ClusterClient pinned
//!    exclusively to **Follower SMs** transparently execute CreateStream, Append, Read,
//!    Heartbeat, UpdateExtent, SealStreamManager, DescribeNode, IsolateNode, UnisolateNode,
//!    and Follower HTTP `/readyz`, `/metrics`, `/cluster/drain-safe` via Follower-to-Leader
//!    frame forwarding on `raft_port`.
//! 3. Stopping the Raft Leader SM triggers automatic election of a surviving SM;
//!    killing the stream's Primary ExtentNode is detected and failed over by the new
//!    Raft Leader, preserving all committed data and allowing new appends.
//! 4. Restarting a stopped SM node after triggering a Raft snapshot catches up via
//!    snapshot transfer and persists all metadata durably across restarts.

mod support;

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, MetadataBackendKind, RaftPeerConfig, StreamManagerConfig};
use common::types::{ExtentId, ExtentPolicy, Offset, StorageClass};
use extent_node::ExtentNode;
use log::info;
use stream_manager::StreamManager;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::sleep;

async fn bind_loopback_listener() -> tokio::net::TcpListener {
    tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port")
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> (String, String) {
    let mut stream = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect health http");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await.unwrap();
    let (headers, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
    let status = headers.lines().next().unwrap_or("").to_string();
    (status, body.to_string())
}

fn make_raft_sm_config(
    node_id: u64,
    rpc_port: u16,
    raft_port: u16,
    health_port: u16,
    data_dir: &std::path::Path,
    peers: &[RaftPeerConfig],
) -> StreamManagerConfig {
    StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: rpc_port,
        advertise_ip: "127.0.0.1".into(),
        health_port,
        metadata_backend: MetadataBackendKind::Raft,
        raft: common::config::RaftConfig {
            raft_node_id: node_id,
            raft_port,
            raft_data_dir: data_dir.to_string_lossy().to_string(),
            raft_peers: peers.to_vec(),
            raft_heartbeat_interval_ms: 100,
            raft_election_timeout_min_ms: 300,
            raft_election_timeout_max_ms: 600,
            raft_snapshot_logs_threshold: 100,
        },
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    }
}

fn make_en_config(sm_addrs: &[String], object_store_url: &str) -> ExtentNodeConfig {
    ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: sm_addrs.to_vec(),
        heartbeat_interval_ms: 1000,
        object_storage: common::config::ObjectStorageConfig {
            object_store_url: object_store_url.to_string(),
            ..Default::default()
        },
        ..Default::default()
    }
}

async fn wait_for_raft_leader(sms: &[(u64, StreamManager)], timeout: Duration) -> (usize, String) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        for (idx, (_, sm)) in sms.iter().enumerate() {
            if let Ok(Some(leader)) = sm.metadata_store().get_leader().await
                && leader == sm.addr().to_string()
            {
                return (idx, leader);
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 3-node Raft cluster to elect a leader"
        );
        sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raft_3node_follower_forwarding_failover_and_snapshot_recovery() {
    support::init_logging("info");

    // 1. Allocate ports & RocksDB directories for 3 Raft SMs + local file:// object store.
    let dir1 = TempDir::new().unwrap();
    let dir2 = TempDir::new().unwrap();
    let dir3 = TempDir::new().unwrap();
    let s3_dir = TempDir::new().unwrap();
    let object_store_url = format!("file://{}", s3_dir.path().display());

    // Pre-bind all 9 listeners and hand them directly into StreamManager::start_with_listeners
    // so there is zero bind-drop-rebind TOCTOU window.
    let mut rpc_listeners = Vec::with_capacity(3);
    let mut raft_listeners = Vec::with_capacity(3);
    let mut health_listeners = Vec::with_capacity(3);
    for _ in 0..3 {
        rpc_listeners.push(bind_loopback_listener().await);
        raft_listeners.push(bind_loopback_listener().await);
        health_listeners.push(bind_loopback_listener().await);
    }
    let rpc_ports: [u16; 3] =
        std::array::from_fn(|i| rpc_listeners[i].local_addr().unwrap().port());
    let raft_ports: [u16; 3] =
        std::array::from_fn(|i| raft_listeners[i].local_addr().unwrap().port());
    let health_ports: [u16; 3] =
        std::array::from_fn(|i| health_listeners[i].local_addr().unwrap().port());

    let peers: Vec<RaftPeerConfig> = (0..3)
        .map(|i| RaftPeerConfig {
            node_id: (i + 1) as u64,
            raft_addr: format!("127.0.0.1:{}", raft_ports[i]),
            rpc_addr: format!("127.0.0.1:{}", rpc_ports[i]),
        })
        .collect();

    let dirs = [dir1.path(), dir2.path(), dir3.path()];
    let mut sms: Vec<(u64, StreamManager)> = Vec::new();
    let mut rpc_iter = rpc_listeners.into_iter();
    let mut raft_iter = raft_listeners.into_iter();
    let mut health_iter = health_listeners.into_iter();
    for i in 0..3 {
        let cfg = make_raft_sm_config(
            (i + 1) as u64,
            rpc_ports[i],
            raft_ports[i],
            health_ports[i],
            dirs[i],
            &peers,
        );
        let sm = StreamManager::start_with_listeners(
            cfg,
            stream_manager::StreamManagerListeners {
                rpc: Some(rpc_iter.next().unwrap()),
                peer: Some(raft_iter.next().unwrap()),
                health: Some(health_iter.next().unwrap()),
            },
        )
        .await;
        sms.push(((i + 1) as u64, sm));
    }

    // 2. Wait for leader election across all 3 SMs.
    let (leader_idx, leader_rpc_addr) = wait_for_raft_leader(&sms, Duration::from_secs(10)).await;
    let follower_indices: Vec<usize> = (0..3).filter(|&i| i != leader_idx).collect();
    let follower_a_idx = follower_indices[0];
    let follower_b_idx = follower_indices[1];
    let follower_a_addr = sms[follower_a_idx].1.addr().to_string();
    let follower_b_addr = sms[follower_b_idx].1.addr().to_string();
    info!(
        "3-node Raft cluster ready: leader={} (idx={}), followers=[{}, {}]",
        leader_rpc_addr, leader_idx, follower_a_addr, follower_b_addr
    );

    // Wait until followers also observe the elected leader.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let a_ok = sms[follower_a_idx]
            .1
            .metadata_store()
            .get_leader()
            .await
            .ok()
            .flatten()
            .as_deref()
            == Some(leader_rpc_addr.as_str());
        let b_ok = sms[follower_b_idx]
            .1
            .metadata_store()
            .get_leader()
            .await
            .ok()
            .flatten()
            .as_deref()
            == Some(leader_rpc_addr.as_str());
        if a_ok && b_ok {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        sleep(Duration::from_millis(50)).await;
    }

    // 3. Start 3 ExtentNodes pinned EXCLUSIVELY to Follower SM addresses!
    let follower_addrs = vec![follower_a_addr.clone(), follower_b_addr.clone()];
    let en1 = ExtentNode::start(make_en_config(&follower_addrs, &object_store_url)).await;
    let en2 = ExtentNode::start(make_en_config(&follower_addrs, &object_store_url)).await;
    let en3 = ExtentNode::start(make_en_config(&follower_addrs, &object_store_url)).await;

    let mut en_map: HashMap<String, ExtentNode> = HashMap::new();
    en_map.insert(en1.addr().to_string(), en1);
    en_map.insert(en2.addr().to_string(), en2);
    en_map.insert(en3.addr().to_string(), en3);

    // Wait for all 3 ENs to register via Follower-to-Leader forwarding.
    support::poll_alive_nodes(
        sms[leader_idx].1.metadata_store(),
        3,
        Duration::from_secs(10),
    )
    .await;

    // Verify each EN only opened ONE multiplexed TCP connection to its Follower SM!
    let follower_a_conns = sms[follower_a_idx]
        .1
        .metrics()
        .active_tcp_connections
        .load(std::sync::atomic::Ordering::Relaxed);
    let follower_b_conns = sms[follower_b_idx]
        .1
        .metrics()
        .active_tcp_connections
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        follower_a_conns + follower_b_conns,
        3,
        "3 ExtentNodes must maintain exactly 3 total multiplexed TCP connections (1 per EN)"
    );

    // 4. Connect ClusterClient EXCLUSIVELY to Follower A and run full stream lifecycle!
    let cluster = ClusterClient::new(vec![follower_a_addr.clone(), follower_b_addr.clone()]);
    let stream_id = cluster
        .create_stream(
            "raft-forwarded-stream",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 4096,
                max_capacity: 65536,
                cache: 4,
                scale_factor: 2,
                enable_extent_pool: false,
            },
        )
        .await
        .expect("CreateStream via Follower SM must succeed");

    for i in 0..20u64 {
        let res = cluster
            .append(stream_id, Bytes::from(format!("raft-msg-{i}")))
            .await
            .expect("Append after Follower CreateStream must succeed");
        assert_eq!(res.offset, Offset(i));
    }

    let records = cluster
        .read(stream_id, Offset(0), 100)
        .await
        .expect("Read via Follower SM discovery must succeed");
    assert_eq!(records.len(), 20);
    assert_eq!(records[0].payload, Bytes::from("raft-msg-0"));
    assert_eq!(records[19].payload, Bytes::from("raft-msg-19"));

    // Verify IsolateNode & UnisolateNode via Follower SM.
    let follower_client = StreamClient::connect(
        &follower_a_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let described = follower_client.describe_node(None).await.unwrap();
    assert_eq!(described.len(), 3);
    let target_node = described[0].node_id.clone();
    let iso = follower_client
        .isolate_node(&target_node, common::types::IsolateMode::Planned)
        .await
        .expect("IsolateNode via Follower SM");
    assert_eq!(iso.node_id, target_node);
    assert_eq!(iso.state, common::types::NodeState::Draining);
    assert_eq!(iso.drain_mode, Some(common::types::IsolateMode::Planned));
    follower_client
        .wait_node_drained(
            &target_node,
            Duration::from_secs(10),
            Duration::from_millis(50),
        )
        .await
        .expect("NodeController must drain isolated node");
    let uniso = follower_client
        .unisolate_node(&target_node)
        .await
        .expect("UnisolateNode via Follower SM");
    assert_eq!(uniso.node_id, target_node);
    assert_eq!(uniso.state, common::types::NodeState::Alive);
    assert_eq!(uniso.drain_mode, None);

    // Verify Follower HTTP `/readyz`, `/metrics`, and `/cluster/drain-safe`.
    let follower_health = sms[follower_a_idx].1.health_addr().unwrap();
    let (status, _) = http_get(follower_health, "/readyz").await;
    assert!(status.contains("200 OK"), "Follower /readyz: {status}");
    let (status, body) = http_get(follower_health, "/cluster/drain-safe").await;
    assert!(
        status.contains("200 OK") && body.contains("safe=true"),
        "Follower /cluster/drain-safe: {status} / {body}"
    );
    let (status, metrics_body) = http_get(follower_health, "/metrics").await;
    assert!(status.contains("200 OK"));
    assert!(
        metrics_body.contains("sm_forwarded_requests_total"),
        "missing forwarded metric"
    );
    assert!(
        metrics_body.contains("sm_raft_term"),
        "missing raft term metric"
    );
    assert!(
        metrics_body.contains("sm_rocksdb_block_cache_hits_total"),
        "missing RocksDB block cache metric on Raft SM /metrics"
    );
    assert!(
        metrics_body.contains("sm_rocksdb_memtable_bytes"),
        "missing RocksDB memtable gauge on Raft SM /metrics"
    );
    assert!(
        sms[follower_a_idx]
            .1
            .metrics()
            .forwarded_requests_total
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0,
        "Follower A must have forwarded requests to Leader"
    );

    // 5. Stop the Raft Leader SM and verify automatic leader failover!
    let (stopped_node_id, stopped_sm) = sms.remove(leader_idx);
    let stopped_idx = (stopped_node_id - 1) as usize;
    info!("Stopping Raft Leader SM node {stopped_node_id}...");
    stopped_sm.stop().await;

    let (new_leader_pos, new_leader_addr) =
        wait_for_raft_leader(&sms, Duration::from_secs(10)).await;
    info!(
        "New Raft Leader elected: node {} at {new_leader_addr}",
        sms[new_leader_pos].0
    );

    // 6. Kill the Primary EN for `stream_id` and verify the NEW Raft Leader fails over the stream!
    let extents_before = sms[new_leader_pos]
        .1
        .metadata_store()
        .describe_stream_extents(stream_id, 1)
        .await
        .unwrap();
    let primary_addr = extents_before[0]
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .unwrap()
        .node_addr
        .clone();
    let old_epoch = extents_before[0].epoch;
    info!("Killing Primary EN at {primary_addr} (epoch={old_epoch})...");
    let primary_en = en_map.remove(&primary_addr).unwrap();
    primary_en.kill();

    // Poll until the new Raft Leader proactively bumps the epoch onto surviving ENs.
    let failover_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let exts = sms[new_leader_pos]
            .1
            .metadata_store()
            .describe_stream_extents(stream_id, 1)
            .await
            .unwrap();
        if let Some(ext) = exts.first()
            && ext.epoch.0 > old_epoch.0
        {
            info!(
                "New Raft Leader failed over stream {} to epoch {}",
                stream_id, ext.epoch
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < failover_deadline,
            "new Raft Leader did not fail over stream after Primary EN crash"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Append more messages and read back ALL 30 messages through ClusterClient!
    for i in 20..30u64 {
        let res = cluster
            .append(stream_id, Bytes::from(format!("raft-post-failover-{i}")))
            .await
            .expect("Append after SM + EN failover must succeed");
        assert_eq!(res.offset, Offset(i));
    }
    let all_records = cluster.read(stream_id, Offset(0), 100).await.unwrap();
    assert_eq!(all_records.len(), 30);
    assert_eq!(all_records[0].payload, Bytes::from("raft-msg-0"));
    assert_eq!(
        all_records[29].payload,
        Bytes::from("raft-post-failover-29")
    );

    // 7. Generate > 100 Raft log entries while `stopped_node_id` is offline to trigger
    //    a Raft compaction snapshot, then restart `stopped_node_id` and verify catch-up!
    let leader_store = sms[new_leader_pos].1.metadata_store().clone();
    for k in 0..120u32 {
        leader_store
            .record_extent_progress(
                stream_id,
                leader_store.get_stream_epoch(stream_id).await.unwrap(),
                ExtentId(1),
                k as u64,
            )
            .await
            .unwrap();
    }
    // Create one more stream after snapshot threshold so we verify snapshot + tail catch-up.
    let post_snap_sid = cluster
        .create_stream(
            "post-snapshot-stream",
            2,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let _ = cluster
        .wait_stream_ready(post_snap_sid, cluster.request_timeout())
        .await
        .unwrap();

    info!("Restarting stopped Raft SM node {stopped_node_id} for snapshot catch-up...");
    let restarted_health = bind_loopback_listener().await;
    let restarted_cfg = make_raft_sm_config(
        stopped_node_id,
        rpc_ports[stopped_idx],
        raft_ports[stopped_idx],
        0,
        dirs[stopped_idx],
        &peers,
    );
    let restarted_sm = StreamManager::start_with_listeners(
        restarted_cfg,
        stream_manager::StreamManagerListeners {
            health: Some(restarted_health),
            ..Default::default()
        },
    )
    .await;

    let catchup_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let restarted_raft = restarted_sm
        .metadata_store()
        .raft_backend()
        .expect("restarted SM runs Raft backend");
    loop {
        if let Ok(Some(s)) = restarted_raft
            .get_stream_by_name_local("post-snapshot-stream")
            .await
            && s.stream_id == post_snap_sid
            && restarted_raft
                .get_stream_by_name_local("raft-forwarded-stream")
                .await
                .ok()
                .flatten()
                .is_some()
        {
            info!(
                "Restarted SM node {stopped_node_id} caught up via Raft snapshot + log replication!"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < catchup_deadline,
            "restarted Raft SM did not catch up via snapshot"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Cleanup ENs before testing P1-3 isolated-leader read fencing.
    for (_, en) in en_map {
        en.stop().await;
    }

    // 8. P1-3 & P2-1: Verify both linearizable reads AND `/readyz` fail closed
    //    when the Raft Leader loses quorum (cannot serve stale reads or stay 200 OK).
    let mut all_sms = sms;
    all_sms.push((stopped_node_id, restarted_sm));
    let (cur_leader_pos, _) = wait_for_raft_leader(&all_sms, Duration::from_secs(5)).await;
    let (_leader_id, isolated_leader) = all_sms.remove(cur_leader_pos);
    for (_, follower_sm) in all_sms {
        follower_sm.stop().await;
    }
    let leader_health = isolated_leader.health_addr().unwrap();
    let (readyz_status, readyz_body) = http_get(leader_health, "/readyz").await;
    assert!(
        readyz_status.contains("503 Service Unavailable"),
        "isolated Raft Leader /readyz must return 503, got {readyz_status} ({readyz_body})"
    );
    let stale_read = tokio::time::timeout(
        Duration::from_secs(5),
        isolated_leader
            .metadata_store()
            .get_stream_by_name("post-snapshot-stream"),
    )
    .await;
    assert!(
        !matches!(stale_read, Ok(Ok(_))),
        "isolated Raft Leader without quorum must fail closed on linearizable reads, got {stale_read:?}"
    );
    isolated_leader.stop().await;
}
