//! Multi-SM leadership failover integration test.
//!
//! Verifies that two StreamManagers can compete for a single leadership lease,
//! that the follower takes over when the leader stops, and that the new leader
//! handles ExtentNode failures correctly (seal + re-allocate).
//!
//! MySQL connection: mysql://root:password@localhost:3306/lake_stream

mod support;

use std::time::Duration;

use serial_test::serial;

use bytes::Bytes;
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use log::info;
use stream_manager::StreamManager;
use tokio::time::sleep;

/// Build a StreamManager config with fast timings for testing.
fn sm_config() -> StreamManagerConfig {
    StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 1000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    }
}

/// Build an ExtentNode config with fast timings for testing.
fn en_config(sm_addrs: &[String]) -> ExtentNodeConfig {
    ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: sm_addrs.to_vec(),
        heartbeat_interval_ms: 2000,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn multi_sm_leadership_failover() {
    support::init_logging("info");

    let config = sm_config();
    let meta = support::clean_database(&config.mysql_url()).await;

    // ── Phase 1: Start SM-1, verify it acquires leadership ──────────────

    info!("Phase 1: starting SM-1");
    let sm1 = StreamManager::start(sm_config()).await;
    let sm1_addr = sm1.addr().to_string();

    let leader = support::poll_leader(&meta, Duration::from_secs(5)).await;
    assert_eq!(leader, sm1_addr, "SM-1 should be the initial leader");
    info!("Phase 1: SM-1 is leader at {sm1_addr}");

    // ── Phase 2: Start SM-2, verify SM-1 still leads ───────────────────

    info!("Phase 2: starting SM-2");
    let sm2 = StreamManager::start(sm_config()).await;
    let sm2_addr = sm2.addr().to_string();

    // Give SM-2 time to attempt acquisition and fail.
    sleep(Duration::from_secs(2)).await;
    let leader = support::poll_leader(&meta, Duration::from_secs(2)).await;
    assert_eq!(
        leader, sm1_addr,
        "SM-1 should still be leader after SM-2 starts"
    );
    info!("Phase 2: SM-1 still leads, SM-2 is follower at {sm2_addr}");

    // ── Phase 3: Start 3 ExtentNodes (connected to both SMs) ───────────

    info!("Phase 3: starting 3 ExtentNodes");
    let both_sm_addrs = vec![sm1_addr.clone(), sm2_addr.clone()];
    let en1 = ExtentNode::start(en_config(&both_sm_addrs)).await;
    let en2 = ExtentNode::start(en_config(&both_sm_addrs)).await;
    let en3 = ExtentNode::start(en_config(&both_sm_addrs)).await;
    info!(
        "Phase 3: ENs started at {}, {}, {}",
        en1.addr(),
        en2.addr(),
        en3.addr()
    );

    // Collect ENs into a map so we can kill by address later.
    let mut en_map: std::collections::HashMap<String, ExtentNode> =
        std::collections::HashMap::new();
    en_map.insert(en1.addr().to_string(), en1);
    en_map.insert(en2.addr().to_string(), en2);
    en_map.insert(en3.addr().to_string(), en3);

    // Wait for EN heartbeats to register with SM and become "alive".
    // EN heartbeat interval is 2s; wait long enough for at least one heartbeat
    // round plus the SM heartbeat check to see them.
    sleep(Duration::from_secs(4)).await;

    // ── Phase 4: Create stream via standby SM-2 (verifying MySQL Follower -> Leader forwarding) ──

    info!("Phase 4: creating stream via standby SM-2 and appending data");
    let sm_client =
        StreamClient::connect(&sm2_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .expect("connect to standby SM-2");
    let stream_id = sm_client
        .create_stream(
            "failover-test",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy {
                min_capacity: 8 * 1024 * 1024,
                max_capacity: 256 * 1024 * 1024,
                cache: 4,
                scale_factor: 0,
                enable_extent_pool: false,
            },
        )
        .await
        .expect("create_stream via standby SM-2");
    let (_extent_id, epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready via standby SM-2");
    assert!(
        sm2.metrics()
            .forwarded_requests_total
            .load(std::sync::atomic::Ordering::Relaxed)
            > 0,
        "standby MySQL SM-2 must forward requests to active leader SM-1"
    );
    info!("Phase 4: stream={stream_id}, primary={primary_addr}");

    // Connect to the Primary EN and append messages.
    let en_client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("connect to primary EN");
    let num_messages = 10u64;
    for i in 0..num_messages {
        en_client
            .append(stream_id, epoch, Bytes::from(format!("msg-{i}")))
            .await
            .unwrap_or_else(|e| panic!("append msg-{i} failed: {e}"));
    }
    info!("Phase 4: appended {num_messages} messages");

    // ── Phase 5: Stop SM-1 (leader), verify SM-2 takes over ────────────

    info!("Phase 5: stopping SM-1 (leader)");
    sm1.stop().await;

    // SM-1 releases lease on graceful stop; SM-2 should pick it up quickly.
    support::poll_leader_is(&meta, &sm2_addr, Duration::from_secs(5)).await;
    info!("Phase 5: SM-2 is now leader");

    // ── Phase 6: Kill the Primary EN, verify SM-2 handles failover ────

    // Kill the primary EN abruptly (no Disconnect frame) so SM-2 detects it
    // via expired heartbeat and triggers seal + re-allocate.
    info!("Phase 6: killing primary EN at {primary_addr}");
    let primary_en = en_map
        .remove(&primary_addr)
        .expect("primary EN not found in map");
    primary_en.kill();

    // Wait for SM-2 to detect dead node and run failover.
    // EN heartbeat=2000ms, expiry threshold=3s (1.5×), SM check=1000ms.
    // Wait for SM to mark the dead EN, then trigger client-driven seal.
    sleep(Duration::from_secs(6)).await;

    // Client-driven seal: seal the stream at its initial epoch.
    let sm2_client =
        StreamClient::connect(&sm2_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .expect("connect to SM-2");
    let seal_result = sm2_client.seal(stream_id, Epoch(1)).await;
    info!("Phase 6: seal result: {:?}", seal_result);

    let extents = sm2_client
        .describe_stream(stream_id, 100, sm2_client.request_timeout())
        .await
        .expect("describe_stream after failover");

    info!(
        "Phase 6: stream has {} extent(s) after failover",
        extents.len()
    );
    for ext in &extents {
        info!(
            "  extent={} state={:?} start={} end={} epoch={:?} replicas={}",
            ext.extent_id,
            ext.state,
            ext.start_offset,
            ext.end_offset,
            ext.epoch,
            ext.replicas.len(),
        );
    }

    // Verify: at least one sealed extent and one active extent.
    let sealed_count = extents
        .iter()
        .filter(|e| e.state == ExtentState::Immutable)
        .count();
    let active_count = extents
        .iter()
        .filter(|e| e.state == ExtentState::Mutable)
        .count();
    assert!(
        sealed_count >= 1,
        "expected at least 1 sealed extent after failover, got {sealed_count}"
    );
    assert!(
        active_count >= 1,
        "expected at least 1 active extent after failover, got {active_count}"
    );

    // ── Phase 7: Verify data integrity ──────────────────────────────────

    info!("Phase 7: verifying data integrity");
    // The sealed extent should still be readable from surviving replicas.
    let sealed_extent = extents
        .iter()
        .find(|e| e.state == ExtentState::Immutable)
        .expect("no sealed extent found");
    // Find a live replica for the sealed extent.
    let live_replica = sealed_extent
        .replicas
        .iter()
        .find(|r| r.is_alive)
        .expect("no live replica for sealed extent");

    let reader = StreamClient::connect(
        &live_replica.node_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("connect to live replica for read");
    let messages = reader
        .read(
            stream_id,
            common::types::ExtentId(sealed_extent.extent_id),
            Offset(sealed_extent.start_offset),
            num_messages as u16,
        )
        .await
        .expect("read messages from sealed extent");
    assert_eq!(
        messages.len(),
        num_messages as usize,
        "should read back all {num_messages} messages"
    );
    for (i, msg) in messages.iter().enumerate() {
        assert_eq!(
            msg.payload.as_ref(),
            format!("msg-{i}").as_bytes(),
            "message {i} content mismatch"
        );
    }
    info!("Phase 7: all {num_messages} messages verified");

    // ── Cleanup ─────────────────────────────────────────────────────────

    info!("Cleanup: stopping remaining nodes");
    sm2.stop().await;
    for (_addr, en) in en_map {
        en.stop().await;
    }
    info!("Test complete");
}

/// P1-1 regression: when the old MySQL leader's controller does not renew
/// before its 2s lease expires and a standby SM takes over, the old leader's
/// local `LeaderLeaseState` deadline expires strictly before MySQL's `lease_until`
/// and subsequent client requests hitting the old leader forward to the new leader
/// instead of executing locally.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn mysql_expired_lease_forwards_from_old_leader_without_split_execution() {
    support::init_logging("info");

    let base_cfg = sm_config();
    let meta = support::clean_database(&base_cfg.mysql_url()).await;

    // SM-1 acquires a 2s lease on boot, with a 60s heartbeat_check_interval so it
    // does NOT renew (simulating a leader stalled past its lease window).
    let sm1 = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 60_000,
        leadership_lease_duration_secs: 2,
        ..StreamManagerConfig::default()
    })
    .await;
    let sm1_addr = sm1.addr().to_string();
    assert_eq!(
        support::poll_leader(&meta, Duration::from_secs(3)).await,
        sm1_addr
    );

    // SM-2 polls every 250ms and takes over once SM-1's 2s lease expires.
    let sm2 = StreamManager::start(StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 250,
        leadership_lease_duration_secs: 2,
        ..StreamManagerConfig::default()
    })
    .await;
    let sm2_addr = sm2.addr().to_string();

    support::poll_leader_is(&meta, &sm2_addr, Duration::from_secs(6)).await;

    // Client RPC sent directly to old leader SM-1 must forward to new leader SM-2
    // rather than executing locally on SM-1's expired in-memory flag.
    let sm1_client =
        StreamClient::connect(&sm1_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .expect("connect to old leader SM-1");
    sm1_client
        .connect_extent_node("en-lease-test", "127.0.0.1:49999", 5000, "", "")
        .await
        .expect("Connect forwarded from expired old leader SM-1 to SM-2");
    let nodes = sm1_client
        .describe_node(Some("en-lease-test"))
        .await
        .expect("DescribeNode forwarded from expired old leader SM-1 to SM-2");
    assert_eq!(nodes.len(), 1);
    assert!(
        sm1.metrics()
            .forwarded_requests_total
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 2,
        "expired old MySQL leader SM-1 must forward requests to new leader SM-2"
    );

    sm1.stop().await;
    sm2.stop().await;
}
