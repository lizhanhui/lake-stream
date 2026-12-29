//! End-to-end integration tests for StreamManager atomicity and `ClusterClient`:
//! - Atomic `CreateStream` compensating rollback on Primary registration failure
//! - `ClusterClient` pooled connection routing for append, read, and epoch refresh
//! - Fenced atomic epoch CAS + single-transaction seal/allocate (no concurrent double bump)
//! - Reconciliation repairing `start_offset = 0` placeholders with authoritative offsets
//! - S3 metadata fields (`s3_key` and `flushed_at`) persisted on extent flush

mod support;

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use sqlx::Row;
use stream_manager::StreamManager;
use stream_manager::metadata::ExtentBounds;
use tokio::time::sleep;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cluster_client_and_sm_atomicity() {
    support::init_logging("warn");

    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 1000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // ── 1. Declarative CreateStream stays Pending when Primary is unreachable & reconciles once healthy ENs join ──
    meta.register_node("dead-en", "127.0.0.1:1", 60_000, "", "")
        .await
        .expect("register dead node");

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let pending_sid = sm_client
        .create_stream(
            "atomic-create-test",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("declarative CreateStream must succeed even when Primary is unreachable");
    assert!(
        meta.get_stream_by_name("atomic-create-test")
            .await
            .unwrap()
            .is_some(),
        "declarative CreateStream must keep stream reserved without rollback"
    );
    assert!(
        sm_client
            .describe_stream(pending_sid, 1, sm_client.request_timeout())
            .await
            .unwrap()
            .is_empty(),
        "unready stream must report empty extent list on DescribeStream"
    );

    // Mark the bogus node dead and start 2 real ExtentNodes.
    meta.mark_node_dead("dead-en").await.unwrap();
    let en_cfg = || ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 2000,
        ..Default::default()
    };
    let en1 = ExtentNode::start(en_cfg()).await;
    let en2 = ExtentNode::start(en_cfg()).await;
    sleep(Duration::from_secs(1)).await;

    // Pending stream reconciles automatically once healthy ENs connect.
    let (_pending_eid, _pending_ep, _pending_pri) = sm_client
        .wait_stream_ready(pending_sid, Duration::from_secs(5))
        .await
        .expect("pending stream must reconcile to Ready once healthy ENs join");

    // ── 2. ClusterClient automatic routing + pooled connections ──
    let cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("ClusterClient connect");
    let stream_id = cluster
        .create_stream(
            "cluster-routed-test",
            2,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("ClusterClient create_stream should succeed");
    let (extent_id, epoch, _primary) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .expect("stream must become ready");
    assert_eq!(epoch, Epoch(1));

    for i in 0..5u64 {
        let res = cluster
            .append(stream_id, Bytes::from(format!("payload-{i}")))
            .await
            .expect("ClusterClient routed append");
        assert_eq!(res.offset, Offset(i));
    }

    let read_back = cluster
        .read(stream_id, Offset(0), 5)
        .await
        .expect("ClusterClient routed read");
    assert_eq!(read_back.len(), 5);
    assert_eq!(read_back[0].payload.as_ref(), b"payload-0");
    assert_eq!(read_back[4].payload.as_ref(), b"payload-4");

    // ── 3. Concurrent epoch seals fence cleanly (no double bump) ──
    let c1 = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let c2 = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    let (r1, r2) = tokio::join!(c1.seal(stream_id, Epoch(1)), c2.seal(stream_id, Epoch(1)));
    let (ep1, _) = r1.expect("first concurrent seal should succeed");
    let (ep2, _) = r2.expect("second concurrent seal should observe advanced epoch");
    assert_eq!(ep1, Epoch(2), "epoch should advance strictly once");
    assert_eq!(ep2, Epoch(2), "concurrent seal must not double-bump epoch");
    assert_eq!(
        meta.get_stream_epoch(stream_id).await.unwrap(),
        Epoch(2),
        "DB stream.epoch must be 2, never 3"
    );

    // ClusterClient transparently refreshes its route on the new epoch.
    let after_seal = cluster
        .append(stream_id, Bytes::from_static(b"after-seal"))
        .await
        .expect("ClusterClient should refresh route and append on new epoch");
    assert_eq!(after_seal.epoch, Epoch(2));
    assert_eq!(after_seal.offset, Offset(5));

    // Cross-extent read via ClusterClient spans sealed extent 1 [0..5) and active extent 2 [5..6).
    let across = cluster
        .read(stream_id, Offset(0), 10)
        .await
        .expect("ClusterClient::read should continue across extent boundaries");
    assert_eq!(across.len(), 6);
    assert_eq!(across[0].payload.as_ref(), b"payload-0");
    assert_eq!(across[4].payload.as_ref(), b"payload-4");
    assert_eq!(across[5].payload.as_ref(), b"after-seal");

    // ── 4. record_extent_sealed stores explicit start_offset directly ──
    assert!(
        meta.record_extent_sealed(
            stream_id,
            Epoch(2),
            ExtentId(10),
            ExtentBounds {
                start_offset: 500,
                end_offset: 600,
                first_timestamp_ms: 1_000,
                max_timestamp_ms: 2_000,
            },
            ExtentId(11),
            None,
        )
        .await
        .unwrap()
    );
    meta.reconcile_extents(
        stream_id,
        Epoch(2),
        &[(ExtentId(10), 500, 600, ExtentState::Immutable)],
    )
    .await
    .unwrap();
    let extents = meta.get_extents(stream_id).await.unwrap();
    let ext10 = extents
        .iter()
        .find(|e| e.extent_id == ExtentId(10))
        .expect("extent 10 exists");
    assert_eq!(
        ext10.start_offset, 500,
        "record_extent_sealed must persist explicit start_offset=500"
    );

    // ── 5. record_extent_flushed persists s3_key and flushed_at ──
    let expected_key = format!("prod/data/{}/0_5.dat", stream_id.0);
    meta.record_extent_flushed(
        stream_id,
        Epoch(1),
        extent_id,
        ExtentBounds {
            start_offset: 0,
            end_offset: 5,
            ..Default::default()
        },
        Some(&expected_key),
    )
    .await
    .unwrap();

    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    let row = sqlx::query(
        "SELECT s3_key, flushed_at IS NOT NULL AS has_flushed_at FROM extent WHERE stream_id = ? AND extent_id = ?",
    )
    .bind(stream_id.0)
    .bind(extent_id.0 as i64)
    .fetch_one(&pool)
    .await
    .unwrap();
    let stored_key: Option<String> = row.get("s3_key");
    let has_flushed_at: i32 = row.get("has_flushed_at");
    assert_eq!(stored_key.as_deref(), Some(expected_key.as_str()));
    assert_eq!(has_flushed_at, 1);
    pool.close().await;

    en1.stop().await;
    en2.stop().await;
    sm.stop().await;
}

/// End-to-end verification that ExtentNode `Connect` persists `availability_zone`
/// and `placement_group` via FlatBuffers metadata into MySQL (`V6` migration) and
/// `StreamManager` spreads RF=3 replica sets across distinct AZs and placement groups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn topology_aware_connect_and_replica_spreading() {
    let sm_cfg = StreamManagerConfig {
        port: 0,
        controller_interval_ms: 1000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // Start 4 ExtentNodes on 127.0.0.1 with distinct (AZ, PG) topology:
    //   en-az1-pg1 (az-1, pg-1)
    //   en-az1-pg2 (az-1, pg-2)
    //   en-az2-pg1 (az-2, pg-1)
    //   en-az3-pg1 (az-3, pg-1)
    let mut nodes = Vec::new();
    for (id, az, pg) in [
        ("en-az1-pg1", "az-1", "pg-1"),
        ("en-az1-pg2", "az-1", "pg-2"),
        ("en-az2-pg1", "az-2", "pg-1"),
        ("en-az3-pg1", "az-3", "pg-1"),
    ] {
        let en = ExtentNode::start(ExtentNodeConfig {
            node_id: id.to_string(),
            availability_zone: az.to_string(),
            placement_group: pg.to_string(),
            bind_ip: "127.0.0.1".to_string(),
            port: 0,
            advertise_ip: "127.0.0.1".to_string(),
            stream_manager_addrs: vec![sm_addr.clone()],
            heartbeat_interval_ms: 500,
            ..ExtentNodeConfig::default()
        })
        .await;
        nodes.push(en);
    }

    // Wait for all 4 nodes to register via FlatBuffers Connect.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let alive = meta.get_alive_nodes().await.unwrap();
        if alive.len() == 4 {
            let az_pg: std::collections::HashMap<String, (String, String)> = alive
                .iter()
                .map(|n| {
                    (
                        n.node_id.clone(),
                        (n.availability_zone.clone(), n.placement_group.clone()),
                    )
                })
                .collect();
            assert_eq!(az_pg["en-az1-pg1"], ("az-1".into(), "pg-1".into()));
            assert_eq!(az_pg["en-az1-pg2"], ("az-1".into(), "pg-2".into()));
            assert_eq!(az_pg["en-az2-pg1"], ("az-2".into(), "pg-1".into()));
            assert_eq!(az_pg["en-az3-pg1"], ("az-3".into(), "pg-1".into()));
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 4 nodes to register"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    // Build addr -> AZ lookup from MySQL node registry.
    let alive = meta.get_alive_nodes().await.unwrap();
    let addr_to_az: std::collections::HashMap<String, String> = alive
        .into_iter()
        .map(|n| (n.addr, n.availability_zone))
        .collect();

    // Create an RF=3 stream: replicas MUST span all 3 distinct AZs (az-1, az-2, az-3).
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "topology-spread-rf3",
            3,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create RF=3 stream");
    let (_, ep, _) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait RF=3 stream ready");

    let replicas = meta.get_replicas(stream_id, ep).await.unwrap();
    assert_eq!(replicas.len(), 3);
    let mut picked_azs: Vec<String> = replicas
        .iter()
        .map(|r| addr_to_az[&r.node_addr].clone())
        .collect();
    picked_azs.sort();
    picked_azs.dedup();
    assert_eq!(
        picked_azs,
        vec!["az-1".to_string(), "az-2".to_string(), "az-3".to_string()],
        "RF=3 replica set must spread across all 3 distinct availability zones"
    );

    for en in nodes {
        en.stop().await;
    }
    sm.stop().await;
}

/// Regression test for ISSUE-002 (P1): `ClusterClient::append` and `append_batch`
/// must not self-deadlock on an uncached stream route (cold lookup calling `refresh_route`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn cluster_client_cold_route_append_does_not_deadlock() {
    lake_stream::telemetry::init_logging("warn");
    let mysql_url = StreamManagerConfig::default().mysql_url();
    let _meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(StreamManagerConfig {
        port: 0,
        ..Default::default()
    })
    .await;
    let sm_addr = sm.addr().to_string();

    let en = ExtentNode::start(ExtentNodeConfig {
        node_id: "en-cold-route".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 500,
        ..Default::default()
    })
    .await;

    tokio::time::sleep(Duration::from_millis(700)).await;

    // Create stream via SM directly so a fresh ClusterClient has NO cached route.
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "cold-route-stream",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");

    let cold_client = ClusterClient::connect(&sm_addr).await.unwrap();
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        cold_client.append(stream_id, Bytes::from_static(b"cold-single")),
    )
    .await
    .expect("cold-route append must not self-deadlock")
    .expect("cold-route append should succeed");
    assert_eq!(res.offset, Offset(0));

    let cold_batch_client = ClusterClient::connect(&sm_addr).await.unwrap();
    let batch_res = tokio::time::timeout(
        Duration::from_secs(5),
        cold_batch_client.append_batch(
            stream_id,
            &[
                Bytes::from_static(b"cold-batch-0"),
                Bytes::from_static(b"cold-batch-1"),
            ],
        ),
    )
    .await
    .expect("cold-route append_batch must not self-deadlock")
    .expect("cold-route append_batch should succeed");
    assert_eq!(batch_res.base_offset, Offset(1));
    assert_eq!(batch_res.entry_count, 2);

    en.stop().await;
    sm.stop().await;
}
