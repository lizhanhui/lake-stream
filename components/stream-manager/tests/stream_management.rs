//! Control-plane stream management integration tests.
//!
//! Exercises StreamManager + RF=2 ExtentNodes end-to-end against MySQL:
//! - `StreamClient::open()` (create-if-absent, idempotent re-open, primary cache)
//! - `describe_stream_by_name()` (found and `UnknownStream`)
//! - `create_stream()` validation (rejects `replication_factor = 0`)
//! - `append`, `query_offset`, multi-epoch `seal`
//! - `describe_stream` (full + paginated + empty) and `describe_extent` (found + missing)
//! - Node disconnect liveness propagation (`is_alive = false`) in `describe_*` and `seek`
//! - `seek` across sealed extent boundaries and active tail

mod support;

use std::time::Duration;

use bytes::Bytes;
use client::{DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::errors::StorageError;
use common::types::{Epoch, ExtentId, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use tokio::time::sleep;

fn sm_config() -> StreamManagerConfig {
    StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 1000,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    }
}

fn en_config(sm_addr: &str) -> ExtentNodeConfig {
    ExtentNodeConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.to_string()],
        heartbeat_interval_ms: 2000,
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn stream_management_lifecycle_open_describe_and_seek() {
    support::init_logging("warn");

    let cfg = sm_config();
    let meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en1 = ExtentNode::start(en_config(&sm_addr)).await;
    // Part 3 specifically tests direct `Disconnect` liveness propagation on an
    // `Active` tail extent (without `IsolateMode::Panic` `SealedOnly` evacuation).
    let mut en2_cfg = en_config(&sm_addr);
    en2_cfg.shutdown_isolate_timeout_secs = 0;
    let en2 = ExtentNode::start(en2_cfg).await;
    let en1_addr = en1.addr().to_string();
    let en2_addr = en2.addr().to_string();

    // Wait for both ENs to register via heartbeat.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if meta.get_alive_nodes().await.unwrap().len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 2 ExtentNodes to register"
        );
        sleep(Duration::from_millis(100)).await;
    }

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // ── Part 1: open() create-if-absent, idempotency, primary cache, describe_by_name ──
    let stream_id = sm_client
        .open(
            "managed-stream",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert!(stream_id.0 > 0, "stream_id should be non-zero");

    let cached_primary = sm_client
        .cached_primary(stream_id)
        .await
        .expect("primary address should be cached after open");
    assert!(
        cached_primary == en1_addr || cached_primary == en2_addr,
        "cached primary {cached_primary} must be one of the registered ENs"
    );

    // Re-opening the same name returns the existing StreamId and cached primary.
    let reopened_id = sm_client
        .open(
            "managed-stream",
            2,
            StorageClass::S3,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(reopened_id, stream_id);
    assert_eq!(
        sm_client.cached_primary(reopened_id).await.as_deref(),
        Some(cached_primary.as_str())
    );

    // Opening a distinct name allocates a distinct StreamId.
    let other_stream_id = sm_client
        .open("other-stream", 2, StorageClass::S3, ExtentPolicy::default())
        .await
        .unwrap();
    assert_ne!(other_stream_id, stream_id);
    assert!(sm_client.cached_primary(other_stream_id).await.is_some());

    // describe_stream_by_name resolves the created stream and rejects nonexistent names.
    let (resolved_id, initial_extents) = sm_client
        .describe_stream_by_name("managed-stream", 0)
        .await
        .unwrap();
    assert_eq!(resolved_id, stream_id);
    assert_eq!(initial_extents.len(), 1);
    let first_extent_id = ExtentId(initial_extents[0].extent_id);

    let missing_name = sm_client.describe_stream_by_name("nonexistent", 0).await;
    assert!(
        matches!(missing_name, Err(StorageError::UnknownStream { .. })),
        "expected UnknownStream for nonexistent name, got: {missing_name:?}"
    );

    // Unknown stream_id returns UnknownStream; missing extent_id returns error.
    let missing_id = sm_client
        .describe_stream(StreamId(99_999), 0, sm_client.request_timeout())
        .await;
    assert!(
        matches!(missing_id, Err(StorageError::UnknownStream { .. })),
        "expected UnknownStream for nonexistent stream_id, got: {missing_id:?}"
    );
    assert!(
        sm_client
            .describe_extent(stream_id, ExtentId(9_999))
            .await
            .is_err()
    );

    // ── Part 2: Append, query_offset, multi-epoch seals, describe pagination ──
    let en_client = StreamClient::connect(
        &cached_primary,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    for i in 0u64..5 {
        let r = en_client
            .append(stream_id, Epoch(1), Bytes::from(format!("msg-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Active extent metadata still reports offset 0 prior to seal.
    assert_eq!(sm_client.query_offset(stream_id).await.unwrap(), Offset(0));

    // Verify RF=2 replica metadata on active extent.
    let active = sm_client
        .describe_stream(stream_id, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].extent_id, first_extent_id.0);
    assert_eq!(active[0].state, ExtentState::Mutable);
    assert_eq!(active[0].replicas.len(), 2);
    assert!(
        active[0]
            .replicas
            .iter()
            .any(|r| r.role == 0 && r.node_addr == cached_primary)
    );
    assert!(
        active[0]
            .replicas
            .iter()
            .any(|r| r.role == 1 && r.node_addr != cached_primary)
    );
    assert!(active[0].replicas.iter().all(|r| r.is_alive));

    // Seal epoch 1 -> epoch 2.
    let (epoch2, primary2) = sm_client.seal(stream_id, Epoch(1)).await.unwrap();
    assert_eq!(epoch2, Epoch(2));
    assert_eq!(sm_client.query_offset(stream_id).await.unwrap(), Offset(5));
    let second_extent_id = sm_client
        .describe_stream(stream_id, 1, sm_client.request_timeout())
        .await
        .unwrap()[0]
        .extent_id;

    // Append 10 messages at epoch 2 and seal epoch 2 -> epoch 3.
    let en_client1 =
        StreamClient::connect(&primary2, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    for i in 0u64..10 {
        let r = en_client1
            .append(stream_id, epoch2, Bytes::from(format!("msg2-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(5 + i));
    }
    let (epoch3, _primary3) = sm_client.seal(stream_id, epoch2).await.unwrap();
    assert_eq!(epoch3, Epoch(3));
    assert_eq!(sm_client.query_offset(stream_id).await.unwrap(), Offset(15));
    let third_extent_id = sm_client
        .describe_stream(stream_id, 1, sm_client.request_timeout())
        .await
        .unwrap()[0]
        .extent_id;

    // describe_stream(count=0) returns all 3 extents ordered DESC.
    let all = sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(
        (
            all[0].extent_id,
            all[0].state,
            all[0].start_offset,
            all[0].end_offset
        ),
        (third_extent_id, ExtentState::Mutable, 15, 15)
    );
    assert_eq!(
        (
            all[1].extent_id,
            all[1].state,
            all[1].start_offset,
            all[1].end_offset
        ),
        (second_extent_id, ExtentState::Immutable, 5, 15)
    );
    assert_eq!(
        (
            all[2].extent_id,
            all[2].state,
            all[2].start_offset,
            all[2].end_offset
        ),
        (first_extent_id.0, ExtentState::Immutable, 0, 5)
    );
    for ext in &all {
        assert_eq!(ext.replicas.len(), 2);
        assert!(ext.replicas.iter().any(|r| r.role == 0));
        assert!(ext.replicas.iter().any(|r| r.role == 1));
        assert!(ext.replicas.iter().all(|r| r.is_alive));
    }

    // Pagination: count=1 and count=2.
    let top1 = sm_client
        .describe_stream(stream_id, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(top1.len(), 1);
    assert_eq!(top1[0].extent_id, third_extent_id);
    let top2 = sm_client
        .describe_stream(stream_id, 2, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0].extent_id, third_extent_id);
    assert_eq!(top2[1].extent_id, second_extent_id);

    // describe_extent on sealed and active extents.
    let ext1 = sm_client
        .describe_extent(stream_id, first_extent_id)
        .await
        .unwrap();
    assert_eq!(
        (ext1.state, ext1.start_offset, ext1.end_offset),
        (ExtentState::Immutable, 0, 5)
    );
    let ext3 = sm_client
        .describe_extent(stream_id, ExtentId(third_extent_id))
        .await
        .unwrap();
    assert_eq!(
        (ext3.state, ext3.start_offset, ext3.end_offset),
        (ExtentState::Mutable, 15, 15)
    );

    // ── Part 3: Disconnect liveness propagation and seek boundaries ──
    let dead_addr = en2_addr.clone();
    en2.stop().await;

    // Wait briefly for graceful Disconnect to commit node state = Dead.
    let dead_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let ext = sm_client
            .describe_extent(stream_id, first_extent_id)
            .await
            .unwrap();
        if ext
            .replicas
            .iter()
            .any(|r| r.node_addr == dead_addr && !r.is_alive)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < dead_deadline,
            "timed out waiting for disconnected node to appear dead"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // describe_stream & describe_extent reflect is_alive=false for dead EN, true for surviving EN.
    for ext in sm_client
        .describe_stream(stream_id, 0, sm_client.request_timeout())
        .await
        .unwrap()
    {
        assert_eq!(ext.replicas.len(), 2);
        for r in &ext.replicas {
            assert_eq!(r.is_alive, r.node_addr != dead_addr);
        }
    }

    // seek across sealed boundaries and active tail.
    for (offset, expected_eid, expected_state) in [
        (0, first_extent_id.0, ExtentState::Immutable),
        (3, first_extent_id.0, ExtentState::Immutable),
        (4, first_extent_id.0, ExtentState::Immutable),
        (5, second_extent_id, ExtentState::Immutable),
        (12, second_extent_id, ExtentState::Immutable),
        (14, second_extent_id, ExtentState::Immutable),
        (15, third_extent_id, ExtentState::Mutable),
        (999, third_extent_id, ExtentState::Mutable),
    ] {
        let s = sm_client.seek(stream_id, Offset(offset)).await.unwrap();
        assert_eq!(s.extent_id, expected_eid, "seek({offset}) extent mismatch");
        assert_eq!(s.state, expected_state, "seek({offset}) state mismatch");
        assert_eq!(s.replicas.len(), 2);
        for r in &s.replicas {
            assert_eq!(r.is_alive, r.node_addr != dead_addr);
        }
    }

    en1.stop().await;
    sm.stop().await;
}

/// CreateStream with replication_factor=0 must be rejected.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn create_stream_rejects_rf_zero() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let client = StreamClient::connect(
        &sm.addr().to_string(),
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .expect("connect to SM");

    let err = client
        .create_stream(
            "test-rf-zero",
            0,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect_err("CreateStream with replication_factor=0 must fail");

    let msg = format!("{err}").to_lowercase();
    assert!(
        msg.contains("replication_factor") || msg.contains("replication factor"),
        "error should mention replication_factor; got: {msg}"
    );

    sm.stop().await;
}

/// CARBON-011: Newly created streams start at Epoch(1) so initial-epoch zombie
/// writers are fenced with `EpochStale` even if the original Primary is later
/// re-elected Primary in a newer epoch (e.g. Epoch(3)).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn initial_epoch_zombie_writer_fenced_when_primary_reelected() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(600)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let stream_id = sm_client
        .create_stream(
            "carbon011-initial-epoch-fencing",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    let (_e1, initial_epoch, primary_addr) = sm_client
        .wait_stream_ready(stream_id, sm_client.request_timeout())
        .await
        .expect("wait_stream_ready");
    assert_eq!(initial_epoch, Epoch(1));

    let zombie_client = StreamClient::connect(
        &primary_addr,
        DEFAULT_CONNECT_TIMEOUT,
        DEFAULT_REQUEST_TIMEOUT,
    )
    .await
    .unwrap();
    let r0 = zombie_client
        .append(stream_id, initial_epoch, Bytes::from_static(b"ep1-rec-0"))
        .await
        .expect("initial epoch append must succeed");
    assert_eq!(r0.offset, Offset(0));

    // Seal twice so the single node becomes Primary again at Epoch(3).
    let (ep2, p2) = sm_client.seal(stream_id, initial_epoch).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    let (ep3, p3) = sm_client.seal(stream_id, ep2).await.unwrap();
    assert_eq!(ep3, Epoch(3));
    assert_eq!(p2, primary_addr);
    assert_eq!(p3, primary_addr);

    // Zombie writer still carrying initial_epoch (Epoch(1)) MUST be fenced with EpochStale!
    let err = zombie_client
        .append(stream_id, initial_epoch, Bytes::from_static(b"zombie"))
        .await
        .expect_err("initial-epoch zombie write must be rejected with EpochStale");
    assert!(
        matches!(err, common::errors::StorageError::EpochStale { .. }),
        "expected EpochStale, got {err:?}"
    );
    // Also verify batch append path fences initial_epoch.
    let batch_err = zombie_client
        .append_batch(
            stream_id,
            initial_epoch,
            &[
                Bytes::from_static(b"zombie-b1"),
                Bytes::from_static(b"zombie-b2"),
            ],
        )
        .await
        .expect_err("initial-epoch zombie batch must be rejected with EpochStale");
    assert!(
        matches!(batch_err, common::errors::StorageError::EpochStale { .. }),
        "expected EpochStale for batch, got {batch_err:?}"
    );

    // Current epoch (Epoch(3)) writes continue cleanly at offset 1 (zombie never mutated!).
    let r1 = zombie_client
        .append(stream_id, ep3, Bytes::from_static(b"ep3-rec-1"))
        .await
        .expect("Epoch(3) append must succeed");
    assert_eq!(r1.offset, Offset(1));
    assert_eq!(r1.epoch, Epoch(3));

    en.stop().await;
    sm.stop().await;
}

/// CARBON-014: `SM::handle_query_offset` must return `StorageError::UnknownStream`
/// for a nonexistent stream ID instead of silently returning `Offset(0)`, while
/// continuing to return `Offset(0)` for an existing empty stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn sm_query_offset_returns_unknown_stream_for_missing_stream() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(600)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();

    // Nonexistent stream must fail with UnknownStream.
    let err = sm_client
        .query_offset(StreamId(999_999))
        .await
        .expect_err("query_offset for nonexistent stream must return UnknownStream");
    assert!(
        matches!(err, common::errors::StorageError::UnknownStream { .. }),
        "CARBON-014: expected StorageError::UnknownStream, got {err:?}"
    );

    // Existing empty stream still returns Offset(0).
    let sid = sm_client
        .create_stream(
            "carbon014-empty-stream",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(sm_client.query_offset(sid).await.unwrap(), Offset(0));

    en.stop().await;
    sm.stop().await;
}

/// CARBON-015: Metadata retention GC prunes a strict contiguous prefix of expired
/// `Flushed` extents (and `StorageClass::Memory` `Sealed` extents), never skips over
/// an unflushed `Sealed` extent (preventing offset holes), advances `stream.trim_offset`,
/// cleans up orphaned historical `stream_replica` rows, rejects `Seek` below `trim_offset`
/// with `InvalidOffset`, and scopes `describe_stream_extents(count=1)` cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn metadata_retention_gc_contiguous_trim_memory_sealed_and_seek() {
    support::init_logging("warn");

    let cfg = sm_config();
    let mysql_url = cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(600)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(2)
        .connect(&mysql_url)
        .await
        .unwrap();

    // ── Part 1: S3 stream contiguous prefix trim + no-hole guarantee ──
    let s3_sid = sm_client
        .create_stream(
            "carbon015-s3-gc",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (e1, ep1, pri) = sm_client
        .wait_stream_ready(s3_sid, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(e1, ExtentId(1));
    assert_eq!(ep1, Epoch(1));

    let en_client = StreamClient::connect(&pri, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for i in 0..10u64 {
        let r = en_client
            .append(s3_sid, ep1, Bytes::from(format!("s3-e1-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }

    // Seal epoch 1 -> epoch 2 (E1=[0,10) Sealed, E2=[10,..) Active).
    let (ep2, _) = sm_client.seal(s3_sid, ep1).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    for i in 10..20u64 {
        let r = en_client
            .append(s3_sid, ep2, Bytes::from(format!("s3-e2-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    // Seal epoch 2 -> epoch 3 (E2=[10,20) Sealed, E3=[20,..) Active).
    let (ep3, _) = sm_client.seal(s3_sid, ep2).await.unwrap();
    assert_eq!(ep3, Epoch(3));
    for i in 20..30u64 {
        let r = en_client
            .append(s3_sid, ep3, Bytes::from(format!("s3-e3-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    // Seal epoch 3 -> epoch 4 (E3=[20,30) Sealed, E4=[30,..) Active).
    let (ep4, _) = sm_client.seal(s3_sid, ep3).await.unwrap();
    assert_eq!(ep4, Epoch(4));

    // Mark E1 and E3 as expired Flushed (2 hours ago), but leave E2 as unflushed Sealed.
    sqlx::query(
        "UPDATE extent SET state = 3, s3_key = 'test/e1', flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
    )
    .bind(s3_sid.0)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE extent SET state = 3, s3_key = 'test/e3', flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 3",
    )
    .bind(s3_sid.0)
    .execute(&pool)
    .await
    .unwrap();

    // First GC pass (retention = 60s): MUST prune E1 only, stopping before unflushed Sealed E2!
    let stats1 = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(
        stats1.extents_pruned, 1,
        "only E1 may be pruned before Sealed E2"
    );
    assert_eq!(
        stats1.replicas_pruned, 1,
        "orphaned epoch 1 replica must be pruned"
    );
    assert_eq!(stats1.streams_trimmed, 1);

    let s3_row = meta.get_stream(s3_sid).await.unwrap().unwrap();
    assert_eq!(s3_row.trim_offset, 10);

    // Seek below trim_offset (0..10) must fail with InvalidOffset; offset 10 still resolves to E2.
    let err = sm_client
        .seek(s3_sid, Offset(5))
        .await
        .expect_err("seek below trim_offset must fail");
    assert!(
        matches!(err, StorageError::InvalidOffset { .. }),
        "expected InvalidOffset below trim floor, got {err:?}"
    );
    let e2_info = sm_client.seek(s3_sid, Offset(10)).await.unwrap();
    assert_eq!(e2_info.extent_id, 2);

    // Now mark E2 as expired Flushed and run GC again: E2 and E3 both prune contiguously,
    // advancing trim_offset to 30 while preserving Active E4 (epoch 4).
    sqlx::query(
        "UPDATE extent SET state = 3, s3_key = 'test/e2', flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 2",
    )
    .bind(s3_sid.0)
    .execute(&pool)
    .await
    .unwrap();

    let stats2 = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(
        stats2.extents_pruned, 2,
        "E2 and E3 should prune contiguously"
    );
    assert_eq!(
        stats2.replicas_pruned, 2,
        "orphaned epoch 2 and epoch 3 replicas must be pruned"
    );

    let s3_row2 = meta.get_stream(s3_sid).await.unwrap().unwrap();
    assert_eq!(s3_row2.trim_offset, 30);

    let remaining = sm_client
        .describe_stream(s3_sid, 0, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].extent_id, 4);
    assert_eq!(remaining[0].epoch, Epoch(4));
    assert_eq!(remaining[0].replicas.len(), 1);

    // Scoped DescribeStream(count = 1) returns only the active extent with its epoch's replica.
    let latest = sm_client
        .describe_stream(s3_sid, 1, sm_client.request_timeout())
        .await
        .unwrap();
    assert_eq!(latest.len(), 1);
    assert_eq!(latest[0].extent_id, 4);
    assert_eq!(latest[0].replicas.len(), 1);

    // Seek at 29 fails with InvalidOffset; Seek at 30 returns Active E4.
    let err29 = sm_client.seek(s3_sid, Offset(29)).await.unwrap_err();
    assert!(matches!(err29, StorageError::InvalidOffset { .. }));
    let e4_info = sm_client.seek(s3_sid, Offset(30)).await.unwrap();
    assert_eq!(e4_info.extent_id, 4);

    // ── Part 2: StorageClass::Memory stream prunes expired Sealed extents ──
    let mem_sid = sm_client
        .create_stream(
            "carbon015-mem-gc",
            1,
            StorageClass::Memory,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_m1, mem_ep1, mem_pri) = sm_client
        .wait_stream_ready(mem_sid, sm_client.request_timeout())
        .await
        .unwrap();
    let mem_en = StreamClient::connect(&mem_pri, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .unwrap();
    for i in 0..5u64 {
        let r = mem_en
            .append(mem_sid, mem_ep1, Bytes::from(format!("mem-{i}")))
            .await
            .unwrap();
        assert_eq!(r.offset, Offset(i));
    }
    let (mem_ep2, _) = sm_client.seal(mem_sid, mem_ep1).await.unwrap();
    assert_eq!(mem_ep2, Epoch(2));

    // Backdate Memory Sealed E1 past retention TTL (never Flushed).
    sqlx::query(
        "UPDATE extent SET immutable_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
    )
    .bind(mem_sid.0)
    .execute(&pool)
    .await
    .unwrap();

    let mem_stats = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(
        mem_stats.extents_pruned, 1,
        "expired Memory Sealed extent must be pruned"
    );
    assert_eq!(
        mem_stats.replicas_pruned, 1,
        "orphaned Memory epoch 1 replica must be pruned"
    );

    let mem_row = meta.get_stream(mem_sid).await.unwrap().unwrap();
    assert_eq!(mem_row.trim_offset, 5);
    let mem_err = sm_client.seek(mem_sid, Offset(2)).await.unwrap_err();
    assert!(matches!(mem_err, StorageError::InvalidOffset { .. }));
    let mem_active = sm_client.seek(mem_sid, Offset(5)).await.unwrap();
    assert_eq!(mem_active.extent_id, 2);

    pool.close().await;
    en.stop().await;
    sm.stop().await;
}

/// CARBON-015: StreamManager exposes Prometheus `GET /metrics` alongside `/healthz`
/// and `/readyz` on its existing `health_port`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn sm_metrics_and_health_http_scrape() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    support::init_logging("warn");

    // Pre-bind an ephemeral local port for health/metrics HTTP (no drop/rebind TOCTOU).
    let health_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

    let mut cfg = sm_config();
    cfg.health_port = 0;
    cfg.metadata_retention_secs = 60;
    cfg.metadata_gc_interval_secs = 1;
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start_with_listeners(
        cfg,
        stream_manager::StreamManagerListeners {
            health: Some(health_listener),
            ..Default::default()
        },
    )
    .await;
    let sm_addr = sm.addr().to_string();
    let health_addr = sm
        .health_addr()
        .expect("SM health/metrics server must bind");

    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(700)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let sid = sm_client
        .create_stream(
            "carbon015-metrics",
            1,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_eid, ep1, _) = sm_client
        .wait_stream_ready(sid, sm_client.request_timeout())
        .await
        .unwrap();
    let (_ep2, _) = sm_client.seal(sid, ep1).await.unwrap();
    sleep(Duration::from_millis(1200)).await;

    let http_get = |path: &'static str| async move {
        let mut sock = tokio::net::TcpStream::connect(health_addr).await.unwrap();
        let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        sock.write_all(req.as_bytes()).await.unwrap();
        let mut resp = String::new();
        sock.read_to_string(&mut resp).await.unwrap();
        resp
    };

    let healthz = http_get("/healthz").await;
    assert!(healthz.starts_with("HTTP/1.1 200 OK"), "healthz: {healthz}");
    assert!(healthz.ends_with("ok\n"));

    let readyz = http_get("/readyz").await;
    assert!(readyz.starts_with("HTTP/1.1 200 OK"), "readyz: {readyz}");

    let metrics = http_get("/metrics").await;
    assert!(metrics.starts_with("HTTP/1.1 200 OK"), "metrics: {metrics}");
    assert!(metrics.contains("text/plain; version=0.0.4"));
    for expected in [
        "sm_is_leader{",
        "sm_leadership_transitions_total{",
        "sm_nodes_count{",
        "sm_streams_total{",
        "sm_extents_count{",
        "sm_failovers_total{",
        "sm_seal_phase1_duration_us_count{",
        "sm_seal_total_duration_us_count{",
        "sm_unrecoverable_sealed_extents_total{",
        "sm_gc_runs_total{",
        "sm_gc_extents_pruned_total{",
        "sm_rpc_requests_total{",
        "sm_mysql_errors_total{",
        "sm_tcp_connections_active{",
    ] {
        assert!(
            metrics.contains(expected),
            "SM /metrics missing `{expected}`:\n{metrics}"
        );
    }

    en.stop().await;
    sm.stop().await;
}

/// Regression test (`IDP-002`): corrupt `producer_state` blobs fail `bump_epoch_and_seal_allocate`,
/// and snapshots whose batches all sit beyond `effective_end_offset` truncate to empty and clear
/// `stream.producer_state` to `NULL`.
#[tokio::test]
#[serial]
async fn test_producer_state_blob_corrupt_rejection_and_truncate_to_empty_clear() {
    use common::producer_state::{ProducerStateTable, ProducerStateUpdate};
    use common::types::{EntrySequence, ExtentId, TimestampType};
    use stream_manager::metadata::{
        EpochSealResult, ExtentBounds, InitialActivation, SealedEpochData, StreamSpec,
    };

    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig::default();
    let meta = support::clean_database(&sm_cfg.mysql_url()).await;
    let en_addr = "127.0.0.1:19999".to_string();
    meta.register_node("en-ps-1", &en_addr, 5000, "", "")
        .await
        .unwrap();
    let (sid, _ext, _tr) = meta
        .create_stream_with_initial_extent(
            &StreamSpec {
                name: "ps-blob-test",
                replication_factor: 1,
                storage_class: StorageClass::Memory,
                timestamp_type: TimestampType::CreateTime,
                policy: ExtentPolicy::default(),
            },
            0,
            &[(en_addr.clone(), 0)],
            Epoch(1),
            InitialActivation::Ready,
        )
        .await
        .unwrap();

    let mut old_tbl = ProducerStateTable::new();
    old_tbl.record_committed(
        EntrySequence {
            producer_id: 9000,
            producer_epoch: 0,
            base_sequence: 0,
        },
        0,
        2,
        1000,
        10,
        0,
    );
    let old_blob = old_tbl.encode_snapshot(None, 10, 0).unwrap();
    meta.record_extent_sealed(
        sid,
        Epoch(1),
        ExtentId(1),
        ExtentBounds {
            start_offset: 0,
            end_offset: 2,
            first_timestamp_ms: 1000,
            max_timestamp_ms: 1001,
        },
        ExtentId(2),
        Some(&old_blob),
    )
    .await
    .unwrap();
    assert!(
        meta.get_stream_epoch_bootstrap(sid)
            .await
            .unwrap()
            .producer_state
            .is_some()
    );

    let mut bad_blob = old_blob.to_vec();
    *bad_blob.last_mut().unwrap() ^= 0xFF;
    assert!(
        meta.bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            &SealedEpochData {
                extent_id: ExtentId(2),
                end_offset: 2,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Replace(Some(Bytes::from(bad_blob))),
            },
            &[(en_addr.clone(), 0)],
            InitialActivation::Pending,
        )
        .await
        .is_err(),
        "IDP-002: corrupt producer_state blob must fail bump_epoch_and_seal_allocate"
    );

    let mut future_tbl = ProducerStateTable::new();
    future_tbl.record_committed(
        EntrySequence {
            producer_id: 9999,
            producer_epoch: 0,
            base_sequence: 0,
        },
        8,
        2,
        2000,
        20,
        0,
    );
    let future_blob = future_tbl.encode_snapshot(None, 20, 0).unwrap();
    let (sealed_ep2, _) = meta
        .bump_epoch_and_seal_allocate(
            sid,
            Epoch(1),
            &SealedEpochData {
                extent_id: ExtentId(2),
                end_offset: 2,
                first_timestamp_ms: 0,
                max_timestamp_ms: 0,
                reconciled_extents: &[],
                producer_state: &ProducerStateUpdate::Replace(Some(future_blob)),
            },
            &[(en_addr, 0)],
            InitialActivation::Pending,
        )
        .await
        .unwrap();
    assert!(matches!(
        sealed_ep2,
        EpochSealResult::Sealed {
            new_epoch: Epoch(2),
            ..
        }
    ));
    assert!(
        meta.get_stream_epoch_bootstrap(sid)
            .await
            .unwrap()
            .producer_state
            .is_none(),
        "IDP-002: truncate-to-empty snapshot must clear stream.producer_state to NULL"
    );
}
