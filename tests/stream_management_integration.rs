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
use client::StreamClient;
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
        heartbeat_check_interval_ms: 1000,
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

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn stream_management_lifecycle_open_describe_and_seek() {
    support::init_logging("warn");

    let cfg = sm_config();
    let meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en1 = ExtentNode::start(en_config(&sm_addr)).await;
    let en2 = ExtentNode::start(en_config(&sm_addr)).await;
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

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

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

    // Unknown stream_id returns empty extent list; missing extent_id returns error.
    assert!(
        sm_client
            .describe_stream(StreamId(99_999), 0)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        sm_client
            .describe_extent(stream_id, ExtentId(9_999))
            .await
            .is_err()
    );

    // ── Part 2: Append, query_offset, multi-epoch seals, describe pagination ──
    let en_client = StreamClient::connect(&cached_primary).await.unwrap();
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
    let active = sm_client.describe_stream(stream_id, 1).await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].extent_id, first_extent_id.0);
    assert_eq!(active[0].state, ExtentState::Active);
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
    let second_extent_id = sm_client.describe_stream(stream_id, 1).await.unwrap()[0].extent_id;

    // Append 10 messages at epoch 2 and seal epoch 2 -> epoch 3.
    let en_client1 = StreamClient::connect(&primary2).await.unwrap();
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
    let third_extent_id = sm_client.describe_stream(stream_id, 1).await.unwrap()[0].extent_id;

    // describe_stream(count=0) returns all 3 extents ordered DESC.
    let all = sm_client.describe_stream(stream_id, 0).await.unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(
        (
            all[0].extent_id,
            all[0].state,
            all[0].start_offset,
            all[0].end_offset
        ),
        (third_extent_id, ExtentState::Active, 15, 15)
    );
    assert_eq!(
        (
            all[1].extent_id,
            all[1].state,
            all[1].start_offset,
            all[1].end_offset
        ),
        (second_extent_id, ExtentState::Sealed, 5, 15)
    );
    assert_eq!(
        (
            all[2].extent_id,
            all[2].state,
            all[2].start_offset,
            all[2].end_offset
        ),
        (first_extent_id.0, ExtentState::Sealed, 0, 5)
    );
    for ext in &all {
        assert_eq!(ext.replicas.len(), 2);
        assert!(ext.replicas.iter().any(|r| r.role == 0));
        assert!(ext.replicas.iter().any(|r| r.role == 1));
        assert!(ext.replicas.iter().all(|r| r.is_alive));
    }

    // Pagination: count=1 and count=2.
    let top1 = sm_client.describe_stream(stream_id, 1).await.unwrap();
    assert_eq!(top1.len(), 1);
    assert_eq!(top1[0].extent_id, third_extent_id);
    let top2 = sm_client.describe_stream(stream_id, 2).await.unwrap();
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
        (ExtentState::Sealed, 0, 5)
    );
    let ext3 = sm_client
        .describe_extent(stream_id, ExtentId(third_extent_id))
        .await
        .unwrap();
    assert_eq!(
        (ext3.state, ext3.start_offset, ext3.end_offset),
        (ExtentState::Active, 15, 15)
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
    for ext in sm_client.describe_stream(stream_id, 0).await.unwrap() {
        assert_eq!(ext.replicas.len(), 2);
        for r in &ext.replicas {
            assert_eq!(r.is_alive, r.node_addr != dead_addr);
        }
    }

    // seek across sealed boundaries and active tail.
    for (offset, expected_eid, expected_state) in [
        (0, first_extent_id.0, ExtentState::Sealed),
        (3, first_extent_id.0, ExtentState::Sealed),
        (4, first_extent_id.0, ExtentState::Sealed),
        (5, second_extent_id, ExtentState::Sealed),
        (12, second_extent_id, ExtentState::Sealed),
        (14, second_extent_id, ExtentState::Sealed),
        (15, third_extent_id, ExtentState::Active),
        (999, third_extent_id, ExtentState::Active),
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
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn create_stream_rejects_rf_zero() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let client = StreamClient::connect(&sm.addr().to_string())
        .await
        .expect("connect to SM");

    let err = client
        .create_stream("test-rf-zero", 0, StorageClass::S3, ExtentPolicy::default())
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
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_011_initial_epoch_zombie_writer_fenced_when_primary_reelected() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(600)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();
    let (stream_id, _e1, initial_epoch, primary_addr) = sm_client
        .create_stream(
            "carbon011-initial-epoch-fencing",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .expect("create_stream");
    assert_eq!(initial_epoch, Epoch(1));

    let zombie_client = StreamClient::connect(&primary_addr).await.unwrap();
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
#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn carbon_014_sm_query_offset_returns_unknown_stream_for_missing_stream() {
    support::init_logging("warn");

    let cfg = sm_config();
    let _meta = support::clean_database(&cfg.mysql_url()).await;

    let sm = StreamManager::start(cfg).await;
    let sm_addr = sm.addr().to_string();
    let en = ExtentNode::start(en_config(&sm_addr)).await;
    sleep(Duration::from_millis(600)).await;

    let sm_client = StreamClient::connect(&sm_addr).await.unwrap();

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
    let (sid, _eid, _ep, _p) = sm_client
        .create_stream(
            "carbon014-empty-stream",
            1,
            StorageClass::Memory,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    assert_eq!(sm_client.query_offset(sid).await.unwrap(), Offset(0));

    en.stop().await;
    sm.stop().await;
}
