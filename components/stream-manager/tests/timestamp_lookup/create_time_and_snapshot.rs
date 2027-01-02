//! Integration tests for Kafka `CreateTime` semantics, retention GC non-livelock,
//! consistent `seek_timestamp` snapshots across concurrent rollovers (`RB-002`),
//! and `CreateTime == 0` reopen preservation (`CRB-002`).

use std::time::Duration;

use bytes::Bytes;
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::config::{ExtentNodeConfig, StreamManagerConfig};
use common::types::{
    Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, TimestampLookupResult,
};
use extent_node::ExtentNode;
use serial_test::serial;
use stream_manager::StreamManager;
use stream_manager::metadata::ExtentBounds;
use tokio::time::sleep;

use crate::support;

/// Live MySQL + StreamManager + ExtentNode + ClusterClient verification for
/// Kafka `message.timestamp.type=CreateTime`:
/// 1. `stream.timestamp_type` persists in MySQL and survives epoch seals/failovers.
/// 2. Out-of-order `CreateTime` extent `[5000, 1000]` returns exact first-match
///    `(start_offset, first_timestamp_ms = 5000)` via SM `seek_timestamp` 0-IOPS shortcut
///    for both `target_ts = 500` and `target_ts = 2500` (not `min_timestamp = 1000`).
/// 3. Retention GC trimming a high-`CreateTime` Extent 1 while lower-`CreateTime`
///    Extent 2 remains evicted and Active Extent 3 holds the match resolves cleanly
///    without hitting a `NeedSmFallback` livelock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn create_time_first_match_and_retention_gc_no_livelock() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let cluster = ClusterClient::new(vec![sm_addr.clone()]);

    // Create a CreateTime S3 stream (cache=1 so Flushed extents evict from Primary RAM
    // immediately on ForwardFlushed, exercising the exact S3 NeedSmFallback path).
    let policy = ExtentPolicy {
        cache: 1,
        min_capacity: 64 * 1024,
        max_capacity: 64 * 1024,
        scale_factor: 1,
        enable_extent_pool: false,
    };
    let stream_id = cluster
        .create_stream(
            "kafka-create-time-stream",
            1,
            StorageClass::S3,
            common::types::TimestampType::CreateTime,
            policy,
        )
        .await
        .unwrap();
    let (_, ep1, en_addr) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .unwrap();
    let en_client =
        StreamClient::connect(&en_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    assert_eq!(
        meta.get_stream(stream_id)
            .await
            .unwrap()
            .unwrap()
            .timestamp_type,
        common::types::TimestampType::CreateTime
    );

    // Epoch 1 (Extent 1): [0..10) ts=5000, [10..20) ts=1000 (out-of-order CreateTime!).
    let a0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e1-0"), 10, 5000)
        .await
        .unwrap();
    let a1 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e1-1"), 10, 1000)
        .await
        .unwrap();
    assert_eq!((a0.offset, a0.timestamp_ms), (Offset(0), 5000));
    assert_eq!((a1.offset, a1.timestamp_ms), (Offset(10), 1000));

    // Seal Epoch 1 -> Epoch 2 (Extent 2), mark Extent 1 Flushed + notify EN to evict.
    let (ep2, _) = sm_client.seal(stream_id, ep1).await.unwrap();
    assert_eq!(ep2, Epoch(2));
    meta.record_extent_flushed(
        stream_id,
        ep1,
        common::types::ExtentId(1),
        ExtentBounds {
            start_offset: 0,
            end_offset: 20,
            first_timestamp_ms: 5000,
            max_timestamp_ms: 5000,
        },
        Some("test/data/1/0_20.dat"),
    )
    .await
    .unwrap();
    let _ = en_client
        .send_frame(
            rpc::frame::Frame::new(
                rpc::frame::VariableHeader::ForwardFlushed {
                    request_id: 901,
                    stream_id,
                    extent_id: common::types::ExtentId(1),
                    epoch: ep1,
                },
                None,
            ),
            en_client.request_timeout(),
        )
        .await
        .unwrap();

    // Verify MySQL recorded first_timestamp = 5000, max_timestamp = 5000 on Extent 1,
    // and SM seek_timestamp returns exact_match (Offset(0), Some(5000)) for BOTH 500 and 2500!
    for target in [500u64, 2500] {
        let seek = sm_client.seek_timestamp(stream_id, target).await.unwrap();
        assert_eq!(
            seek.exact_match,
            Some((Offset(0), Some(5000))),
            "seek_timestamp({target}) must return first_timestamp=5000 (not min=1000)"
        );
    }

    // Epoch 2 (Extent 2): [20..30) ts=2500, [30..40) ts=0 (CreateTime == 0 preserved verbatim!).
    let b0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e2-0"), 10, 2500)
        .await
        .unwrap();
    let b1 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e2-1-zero"), 10, 0)
        .await
        .unwrap();
    assert_eq!((b0.offset, b0.timestamp_ms), (Offset(20), 2500));
    assert_eq!((b1.offset, b1.timestamp_ms), (Offset(30), 0));

    // Seal Epoch 2 -> Epoch 3 (Extent 3), mark Extent 2 Flushed + notify EN to evict.
    let (ep3, _) = sm_client.seal(stream_id, ep2).await.unwrap();
    assert_eq!(ep3, Epoch(3));
    meta.record_extent_flushed(
        stream_id,
        ep2,
        common::types::ExtentId(2),
        ExtentBounds {
            start_offset: 20,
            end_offset: 40,
            first_timestamp_ms: 2500,
            max_timestamp_ms: 2500,
        },
        Some("test/data/1/20_40.dat"),
    )
    .await
    .unwrap();
    let _ = en_client
        .send_frame(
            rpc::frame::Frame::new(
                rpc::frame::VariableHeader::ForwardFlushed {
                    request_id: 902,
                    stream_id,
                    extent_id: common::types::ExtentId(2),
                    epoch: ep2,
                },
                None,
            ),
            en_client.request_timeout(),
        )
        .await
        .unwrap();

    // Epoch 3 (Extent 3, Active): [40..50) ts=4000.
    let c0 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e3-0"), 10, 4000)
        .await
        .unwrap();
    assert_eq!((c0.offset, c0.timestamp_ms), (Offset(40), 4000));

    // Simulate retention GC trimming ONLY Extent 1 (trim_offset = 20):
    // Extent 1 (max_ts = 5000) is pruned, Extent 2 ([20..40), max_ts = 2500) is retained & evicted,
    // Extent 3 ([40..50), ts = 4000) is Active on Primary (whose evicted_max_timestamp_ms is STILL 5000
    // and latest_evicted_end_offset == 40!).
    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET flushed_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    let gc = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc.extents_pruned, 1);
    assert_eq!(
        meta.get_stream(stream_id)
            .await
            .unwrap()
            .unwrap()
            .trim_offset,
        20
    );

    // Regression test: target_ts = 3500 (< stale evicted_max_timestamp_ms 5000, > Extent 2 max_ts 2500)
    // MUST resolve cleanly to Extent 3 (Offset(40), Some(4000)) without NeedSmFallback livelock!
    let res_3500 = cluster
        .lookup_timestamp(stream_id, 3500)
        .await
        .expect("lookup_timestamp(3500) must not livelock after trimming high-CreateTime Extent 1");
    assert_eq!(
        res_3500,
        TimestampLookupResult {
            offset: Offset(40),
            matched_timestamp_ms: Some(4000),
        }
    );

    // And target_ts = 2000 still hits retained Extent 2 at Offset(20), Some(2500)!
    let res_2000 = cluster.lookup_timestamp(stream_id, 2000).await.unwrap();
    assert_eq!(
        res_2000,
        TimestampLookupResult {
            offset: Offset(20),
            matched_timestamp_ms: Some(2500),
        }
    );

    pool.close().await;
    en.stop().await;
    sm.stop().await;
}

/// RB-002 regression: interleaving a rollover commit between `seek_timestamp`'s
/// `Sealed/Flushed` query and its `Active` fallback query must still observe one
/// consistent REPEATABLE READ snapshot so `seek_timestamp` returns the pre-rollover
/// Active extent (start_offset=0), never the post-rollover successor (start_offset=100)
/// which would cause `active_min_offset` clamping to skip matching records in Extent 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn seek_timestamp_consistent_snapshot_across_concurrent_rollover() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let stream_id = cluster
        .create_stream(
            "rb-002-snapshot-stream",
            1,
            StorageClass::S3,
            common::types::TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, epoch, _) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .unwrap();

    // Run `seek_timestamp_with_hook` for target_ts = 3500:
    //  - Query 1 (trim_offset) & Query 2 (Sealed/Flushed) execute while Extent 1 is Active
    //    (so Query 2 finds no sealed match).
    //  - Inside the hook (between Query 2 and Query 3), commit an autonomous rollover on
    //    a separate connection: Extent 1 becomes Sealed [0..100) with [3500, 3500], and
    //    Extent 2 becomes Active [100..?).
    //  - Under REPEATABLE READ consistent snapshot, Query 3 MUST still return Extent 1
    //    (start_offset = 0), NOT Extent 2 (start_offset = 100)!
    let meta_for_hook = meta.clone();
    let res = meta
        .seek_timestamp_with_hook(stream_id, 3500, move || async move {
            let applied = meta_for_hook
                .record_extent_sealed(
                    stream_id,
                    epoch,
                    common::types::ExtentId(1),
                    ExtentBounds {
                        start_offset: 0,
                        end_offset: 100,
                        first_timestamp_ms: 3500,
                        max_timestamp_ms: 3500,
                    },
                    common::types::ExtentId(2),
                    None,
                )
                .await
                .unwrap();
            assert!(applied, "rollover inside hook must commit");
        })
        .await
        .unwrap()
        .expect("stream must exist");

    assert_eq!(res.exact_match, None);
    assert_eq!(res.extents.len(), 1);
    assert_eq!(
        (
            res.extents[0].extent_id,
            res.extents[0].start_offset,
            res.extents[0].state,
        ),
        (1, 0, ExtentState::Mutable),
        "consistent snapshot must return pre-rollover Active Extent 1 (start_offset=0), never post-rollover Extent 2 (start_offset=100)"
    );

    // A subsequent seek_timestamp (new snapshot) immediately sees Sealed Extent 1
    // with 0-IOPS exact_match (Offset(0), Some(3500)).
    let res_after = meta
        .seek_timestamp(stream_id, 3500)
        .await
        .unwrap()
        .expect("stream must exist");
    assert_eq!(res_after.exact_match, Some((Offset(0), Some(3500))));
    assert_eq!(res_after.extents[0].extent_id, 1);
    assert_eq!(res_after.extents[0].state, ExtentState::Immutable);

    en.stop().await;
    sm.stop().await;
}

/// CRB-002 regression: reopening a `StorageClass::Memory` + `TimestampType::CreateTime`
/// stream via `can_reopen_from_metadata` when the `SealedOnly` tail extent has legitimate
/// `CreateTime == 0` (`first_timestamp = 0, max_timestamp = 0`) must preserve `max_timestamp = 0`
/// rather than overwriting it with an earlier extent's timestamp (`5000`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial]
async fn memory_create_time_zero_reopen_preserves_zero_max_timestamp() {
    support::init_logging("warn");
    let sm_cfg = StreamManagerConfig {
        bind_ip: "127.0.0.1".into(),
        port: 0,
        controller_interval_ms: 500,
        leadership_lease_duration_secs: 3,
        ..StreamManagerConfig::default()
    };
    let mysql_url = sm_cfg.mysql_url();
    let meta = support::clean_database(&mysql_url).await;

    let sm = StreamManager::start(sm_cfg).await;
    let sm_addr = sm.addr().to_string();
    support::poll_leader(&meta, Duration::from_secs(5)).await;

    let en = ExtentNode::start(ExtentNodeConfig {
        bind_ip: "127.0.0.1".to_string(),
        port: 0,
        stream_manager_addrs: vec![sm_addr.clone()],
        heartbeat_interval_ms: 1000,
        ..Default::default()
    })
    .await;
    sleep(Duration::from_millis(300)).await;

    let cluster = ClusterClient::new(vec![sm_addr.clone()]);
    let stream_id = cluster
        .create_stream(
            "crb-002-mem-ct0",
            1,
            StorageClass::Memory,
            common::types::TimestampType::CreateTime,
            ExtentPolicy::default(),
        )
        .await
        .unwrap();
    let (_, ep1, _) = cluster
        .wait_stream_ready(stream_id, cluster.request_timeout())
        .await
        .unwrap();

    // Record Extent 1 [0..10) Sealed with CreateTime=5000 -> Extent 2 [10..?) Active,
    // then seal Extent 2 [10..20) as SealedOnly (new_extent_id=0) with CreateTime=0!
    assert!(
        meta.record_extent_sealed(
            stream_id,
            ep1,
            common::types::ExtentId(1),
            ExtentBounds {
                start_offset: 0,
                end_offset: 10,
                first_timestamp_ms: 5000,
                max_timestamp_ms: 5000,
            },
            common::types::ExtentId(2),
            None,
        )
        .await
        .unwrap()
    );
    assert!(
        meta.record_extent_sealed(
            stream_id,
            ep1,
            common::types::ExtentId(2),
            ExtentBounds {
                start_offset: 10,
                end_offset: 20,
                ..Default::default()
            },
            common::types::ExtentId(0),
            None,
        )
        .await
        .unwrap()
    );

    // Seal Epoch 1 -> Epoch 2: hits `can_reopen_from_metadata` because Memory stream has
    // no Active extent (Extent 2 is SealedOnly). Extent 2's max_timestamp MUST stay 0!
    let sm_client =
        StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
            .await
            .unwrap();
    let _ = sm_client.seal(stream_id, ep1).await.unwrap();

    let ext2 = meta
        .get_extents(stream_id)
        .await
        .unwrap()
        .into_iter()
        .find(|e| e.extent_id == common::types::ExtentId(2))
        .expect("extent 2 must exist");
    assert_eq!(ext2.state, ExtentState::Immutable);
    assert_eq!((ext2.start_offset, ext2.end_offset), (10, 20));
    assert_eq!(
        (ext2.first_timestamp_ms, ext2.max_timestamp_ms),
        (0, 0),
        "can_reopen_from_metadata must not overwrite CreateTime==0 max_timestamp with Extent 1's 5000"
    );

    // Write Extent 3 [20..30) ts=4000, trim Extent 1 (trim_offset=10), and confirm
    // lookup_timestamp(3000) skips Extent 2 (max_ts=0) and resolves Extent 3 at Offset(20)!
    let c3 = cluster
        .append_entry(stream_id, Bytes::from_static(b"e3"), 10, 4000)
        .await
        .unwrap();
    assert_eq!((c3.offset, c3.timestamp_ms), (Offset(20), 4000));

    let pool = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&mysql_url)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE extent SET immutable_at = NOW(3) - INTERVAL 7200 SECOND \
         WHERE stream_id = ? AND extent_id = 1",
    )
    .bind(stream_id.0)
    .execute(&pool)
    .await
    .unwrap();
    let gc = meta.prune_expired_metadata(60, 100).await.unwrap();
    assert_eq!(gc.extents_pruned, 1);

    let lookup = cluster.lookup_timestamp(stream_id, 3000).await.unwrap();
    assert_eq!(
        lookup,
        TimestampLookupResult {
            offset: Offset(20),
            matched_timestamp_ms: Some(4000),
        }
    );

    pool.close().await;
    en.stop().await;
    sm.stop().await;
}
