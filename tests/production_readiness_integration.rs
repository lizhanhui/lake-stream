//! End-to-end integration tests for production-readiness fixes:
//! - Findings 5 & 6: Fenced atomic epoch CAS + single-transaction seal/allocate (no double bump)
//! - Findings 8 & 17: Atomic CreateStream with compensating rollback on Primary registration failure
//! - Finding 18: Reconciliation replaces zero start_offset placeholder with authoritative offset
//! - Finding 25: ClusterClient pooled connection routing for append and read
//! - Finding 30: S3 metadata fields (`s3_key` and `flushed_at`) persisted on flush

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass};
use extent_node::ExtentNode;
use serial_test::serial;
use sqlx::Row;
use stream_manager::StreamManager;
use stream_manager::metadata::MetadataStore;
use tokio::time::sleep;

async fn clean_database(mysql_url: &str) {
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(mysql_url)
        .await
        .expect("failed to connect for cleanup");
    for table in &[
        "stream_replica",
        "extent",
        "stream_sequence",
        "stream",
        "node_metrics",
        "stream_manager_leadership",
        "node",
        "refinery_schema_history",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(format!("DROP TABLE IF EXISTS {table}")))
            .execute(&pool)
            .await
            .unwrap_or_else(|e| panic!("drop {table}: {e}"));
    }
    pool.close().await;

    let store = MetadataStore::connect(mysql_url)
        .await
        .expect("connect for migration");
    store.migrate().await.expect("migration failed");
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn production_readiness_sm_atomicity_and_cluster_client() {
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        heartbeat_check_interval_ms: 1000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    clean_database(&mysql_url).await;

    let meta = MetadataStore::connect(&mysql_url)
        .await
        .expect("metadata connect");

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();

    // ── 1. Findings 8 & 17: CreateStream fails & rolls back when Primary is unreachable ──
    // Register a bogus dead-port node directly in metadata so placement picks it,
    // then verify CreateStream fails AND does not leave the stream name orphaned.
    meta.register_node("dead-en", "127.0.0.1:1", 60_000)
        .await
        .expect("register dead node");

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let failed_create = sm_client
        .create_stream(
            "atomic-create-test",
            1,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await;
    assert!(
        failed_create.is_err(),
        "CreateStream must fail when RegisterExtent to Primary fails"
    );
    assert!(
        meta.get_stream_by_name("atomic-create-test")
            .await
            .unwrap()
            .is_none(),
        "failed CreateStream must roll back stream metadata so retries work"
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

    // ── 2. Finding 25: ClusterClient automatic routing + pooled connections ──
    let cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("ClusterClient connect");
    let (stream_id, extent_id, epoch, _primary) = cluster
        .create_stream(
            "atomic-create-test",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .expect("retry CreateStream with same name should succeed");
    assert_eq!(epoch, Epoch(0));

    for i in 0..5u64 {
        let res = cluster
            .append(stream_id, Bytes::from(format!("payload-{i}")))
            .await
            .expect("ClusterClient routed append");
        assert_eq!(res.offset, Offset(i));
    }

    // Read via ClusterClient (seeks on SM and reads from pooled EN connection).
    let read_back = cluster
        .read(stream_id, Offset(0), 5)
        .await
        .expect("ClusterClient routed read");
    assert_eq!(read_back.len(), 5);
    assert_eq!(read_back[0].as_ref(), b"payload-0");
    assert_eq!(read_back[4].as_ref(), b"payload-4");

    // ── 3. Findings 5 & 6: Concurrent epoch seals fence cleanly (no double bump) ──
    let c1 = StreamClient::connect(&sm_addr).await.unwrap();
    let c2 = StreamClient::connect(&sm_addr).await.unwrap();
    let (r1, r2) = tokio::join!(c1.seal(stream_id, Epoch(0)), c2.seal(stream_id, Epoch(0)));
    let (ep1, _) = r1.expect("first concurrent seal should succeed");
    let (ep2, _) = r2.expect("second concurrent seal should observe advanced epoch");
    assert_eq!(ep1, Epoch(1), "epoch should advance strictly once");
    assert_eq!(ep2, Epoch(1), "concurrent seal must not double-bump epoch");
    assert_eq!(
        meta.get_stream_epoch(stream_id).await.unwrap(),
        Epoch(1),
        "DB stream.epoch must be 1, never 2"
    );

    // ClusterClient should transparently discover the new epoch on next append.
    let after_seal = cluster
        .append(stream_id, Bytes::from_static(b"after-seal"))
        .await
        .expect("ClusterClient should refresh route and append on new epoch");
    assert_eq!(after_seal.epoch, Epoch(1));
    assert_eq!(after_seal.offset, Offset(5));

    // ── 4. Finding 18: reconcile_extents repairs start_offset=0 placeholder ──
    // Insert a placeholder sealed extent with start_offset=0 via out-of-order record_extent_sealed,
    // then reconcile with authoritative start_offset=500.
    meta.record_extent_sealed(stream_id, Epoch(1), ExtentId(10), 600, ExtentId(11))
        .await
        .unwrap();
    meta.reconcile_extents(
        stream_id,
        Epoch(1),
        &[(ExtentId(10), 500, 600, ExtentState::Sealed)],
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
        "reconcile_extents must replace zero start_offset placeholder"
    );

    // ── 5. Finding 30: record_extent_flushed_with_key persists s3_key and flushed_at ──
    let expected_key = format!("prod/data/{}/0_5.dat", stream_id.0);
    meta.record_extent_flushed_with_key(stream_id, Epoch(0), extent_id, 0, 5, &expected_key)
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
