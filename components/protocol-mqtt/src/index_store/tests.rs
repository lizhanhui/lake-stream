use std::sync::Arc;
use std::time::Duration;

use broker_kv::{PartitionClient, PartitionId, RangePartition, TableId};
use common::types::StreamId;
use object_store::memory::InMemory;
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};
use uuid::Uuid;

use crate::session_store::{SessionRoot, WillDecision};
use crate::will::WorkState;

use super::IndexStore;

const TABLE: TableId = TableId(1);

async fn mem_index() -> Arc<IndexStore> {
    let db = Db::builder("index-store-tests", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let ps = Arc::new(
        PartitionStore::from_db(
            db,
            RangePartition {
                id: PartitionId(1),
                table: TABLE,
                lower: None,
                upper: None,
            },
        )
        .await
        .unwrap(),
    );
    IndexStore::new(PartitionClient::local(ps), TABLE)
}

#[tokio::test]
async fn share_cursor_monotonic_cas_and_all_kv_indexes_roundtrip() {
    let idx = mem_index().await;

    // 1. M6b NS_SHARE_CURSOR monotonic GREATEST
    assert_eq!(
        idx.get_share_cursor("workers", "jobs/#", StreamId(3))
            .await
            .unwrap(),
        None
    );
    idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 50, 1000)
        .await
        .unwrap();
    idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 25, 1001)
        .await
        .unwrap();
    assert_eq!(
        idx.get_share_cursor("workers", "jobs/#", StreamId(3))
            .await
            .unwrap(),
        Some(50)
    );
    idx.upsert_share_cursor_monotonic("workers", "jobs/#", StreamId(3), 75, 1002)
        .await
        .unwrap();
    assert_eq!(
        idx.get_share_cursor("workers", "jobs/#", StreamId(3))
            .await
            .unwrap(),
        Some(75)
    );

    // 2. M6c Session owner + expiry monotonic projection
    let gen1 = Uuid::new_v4();
    let conn_root = SessionRoot {
        generation: gen1,
        session_epoch: 1,
        broker_id: 2,
        incarnation_id: 99,
        conn_id: 7,
        connected: true,
        expiry_secs: 60,
        disconnected_at_ms: 0,
        expires_at_ms: None,
        active_will: None,
    };
    assert!(idx.sync_session_index("c1", &conn_root, 10).await.unwrap());
    // Re-syncing the exact same revision (e.g. concurrent evicted-broker reconcile) is idempotent.
    assert!(idx.sync_session_index("c1", &conn_root, 10).await.unwrap());
    assert_eq!(
        idx.list_connected_owners(None, 16).await.unwrap(),
        vec![(2, 99)]
    );
    assert_eq!(
        idx.list_connected_sessions_by_broker(2, 99, None, 16)
            .await
            .unwrap()
            .len(),
        1
    );

    // Disconnect moves pointer from Owner -> Expiry; stale rev 5 is ignored!
    let disc_root = SessionRoot {
        connected: false,
        disconnected_at_ms: 5000,
        expires_at_ms: Some(15_000),
        ..conn_root.clone()
    };
    assert!(idx.sync_session_index("c1", &disc_root, 12).await.unwrap());
    assert!(!idx.sync_session_index("c1", &conn_root, 5).await.unwrap());
    assert!(
        idx.list_connected_owners(None, 16)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        idx.list_expired_sessions(14_999, None, 16)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        idx.list_expired_sessions(15_000, None, 16)
            .await
            .unwrap()
            .len(),
        1
    );
    idx.delete_session_index_up_to("c1", 12).await.unwrap();
    assert!(
        idx.list_expired_sessions(99_999, None, 16)
            .await
            .unwrap()
            .is_empty()
    );

    // 3. M6c Will work & wake queue + Staging owner index
    let wid = Uuid::new_v4();
    idx.reserve_will("c2", wid, 10, 1000, Some(3), Some(42))
        .await
        .unwrap();
    assert_eq!(
        idx.list_staging_wills_by_owner(3, 42, 16)
            .await
            .unwrap()
            .len(),
        1
    );
    let due_staging = idx
        .list_will_work(WorkState::Staging, 31_000, None, 16)
        .await
        .unwrap();
    assert_eq!(due_staging.rows.len(), 1);
    idx.sync_will_work_from_decision(
        "c2",
        wid,
        WillDecision::Ready {
            generation: gen1,
            session_epoch: 1,
            closed_at_ms: 2000,
            due_at_ms: 2000,
        },
        20,
        2000,
    )
    .await
    .unwrap();
    assert!(
        idx.list_staging_wills_by_owner(3, 42, 16)
            .await
            .unwrap()
            .is_empty()
    );
    let due_ready = idx
        .list_will_work(WorkState::Ready, 2000, None, 16)
        .await
        .unwrap();
    assert_eq!(due_ready.rows.len(), 1);
    assert!(
        idx.queue_will_cleanup(&due_ready.rows[0], 2001)
            .await
            .unwrap()
    );
    let cleanup = idx.load_will_work("c2", wid).await.unwrap().unwrap();
    assert!(idx.remove_will_work(&cleanup).await.unwrap());
    assert!(idx.load_will_work("c2", wid).await.unwrap().is_none());

    // 4. M6c Generation purge queue
    idx.enqueue_purge_work("c1", gen1, 500, 500).await.unwrap();
    assert_eq!(idx.count_purge_work().await.unwrap(), 1);
    let due_purge = idx.list_due_purge_work(500, None, 16).await.unwrap();
    assert_eq!(due_purge.len(), 1);
    idx.retry_purge_work("c1", gen1, 900).await.unwrap();
    assert!(
        idx.list_due_purge_work(899, None, 16)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        idx.list_due_purge_work(900, None, 16).await.unwrap().len(),
        1
    );
    idx.remove_purge_work("c1", gen1).await.unwrap();
    assert_eq!(idx.count_purge_work().await.unwrap(), 0);
}

#[tokio::test]
async fn multi_shard_scans_merge_dedup_respect_global_limit_and_trim_superseded_reconcile() {
    let idx = mem_index().await;
    let mut shards_hit = std::collections::HashSet::new();

    // Populate 60 clients spanning multiple logical shards across 2 owners + expiry + wills + purges.
    let mut will_items = Vec::new();
    for i in 0..60u64 {
        let cid = format!("device-{i:06}");
        shards_hit.insert(crate::client_hash::index_shard(&cid));
        let gen_id = Uuid::new_v4();
        let connected = i < 40;
        let broker_id = if i % 2 == 0 { 1 } else { 2 };
        let inc = if broker_id == 1 { 100 } else { 200 };
        let root = SessionRoot {
            generation: gen_id,
            session_epoch: 1,
            broker_id,
            incarnation_id: inc,
            conn_id: i + 1,
            connected,
            expiry_secs: 60,
            disconnected_at_ms: if connected { 0 } else { 1000 },
            expires_at_ms: if connected { None } else { Some(10_000 + i) },
            active_will: None,
        };
        assert!(idx.sync_session_index(&cid, &root, 10 + i).await.unwrap());
        // `sync_session_index_if_stale` is a no-op when C is already at exact revision.
        assert!(
            idx.sync_session_index_if_stale(&cid, &root, 10 + i)
                .await
                .unwrap()
        );
        if i < 15 {
            let wid = Uuid::new_v4();
            idx.reserve_will(&cid, wid, 5, 1_000 + i, Some(broker_id), Some(inc))
                .await
                .unwrap();
            will_items.push((cid.clone(), wid));
        }
        if i >= 45 {
            idx.enqueue_purge_work(&cid, gen_id, 500, 1_000 + i)
                .await
                .unwrap();
        }
    }
    assert!(
        shards_hit.len() >= 15,
        "60 common-prefix clients must span many NS_INDEX shards, hit {}",
        shards_hit.len()
    );

    // Owner discovery deduplicates across all shards.
    assert_eq!(
        idx.list_connected_owners(None, 16).await.unwrap(),
        vec![(1, 100), (2, 200)]
    );
    assert_eq!(
        idx.list_connected_owners(Some((1, 100)), 16).await.unwrap(),
        vec![(2, 200)]
    );

    // Connected sessions per broker respect global limit and return sorted client IDs.
    let b1_limited = idx
        .list_connected_sessions_by_broker(1, 100, None, 7)
        .await
        .unwrap();
    assert_eq!(b1_limited.len(), 7);
    assert!(b1_limited.windows(2).all(|w| w[0].0 < w[1].0));
    assert_eq!(
        idx.list_connected_sessions_by_broker(1, 100, None, 100)
            .await
            .unwrap()
            .len(),
        20
    );

    // Expired sessions merge in (expires_at_ms, client_id) order and respect global limit.
    let expired_limited = idx.list_expired_sessions(99_999, None, 5).await.unwrap();
    assert_eq!(expired_limited.len(), 5);
    assert!(
        expired_limited
            .windows(2)
            .all(|w| w[0].1.expires_at_ms <= w[1].1.expires_at_ms)
    );
    assert_eq!(
        idx.list_expired_sessions(99_999, None, 100)
            .await
            .unwrap()
            .len(),
        20
    );

    // Will staging work + existing_will_ids + single-shard expire helper.
    assert_eq!(idx.count_will_work().await.unwrap(), 15);
    let present = idx.existing_will_ids(&will_items).await.unwrap();
    assert_eq!(present.len(), 15);
    let staging_page = idx
        .list_will_work(WorkState::Staging, 50_000, None, 6)
        .await
        .unwrap();
    assert_eq!(staging_page.rows.len(), 6);
    assert!(staging_page.next.is_some());
    assert_eq!(
        idx.expire_staging_wills_for_client("device-000000", 42)
            .await
            .unwrap(),
        1
    );

    // Purge queue respects global limit and exact count across shards.
    assert_eq!(idx.count_purge_work().await.unwrap(), 15);
    assert_eq!(
        idx.list_due_purge_work(5_000, None, 4).await.unwrap().len(),
        4
    );
    assert_eq!(
        idx.list_due_purge_work(5_000, None, 100)
            .await
            .unwrap()
            .len(),
        15
    );
}
