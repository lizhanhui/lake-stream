use std::sync::Arc;
use std::time::Duration;

use common::types::StreamId;
use object_store::memory::InMemory;
use partition_client::{PartitionClient, PartitionId, RangePartition, TableId};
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
    IndexStore::new(PartitionClient::direct(ps), TABLE)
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

#[tokio::test]
async fn list_due_purge_work_cross_shard_pagination_preserves_cid_len_order() {
    let idx = mem_index().await;
    // Varying ClientID lengths at the exact same `next_wake_ms`: lexicographical `"aa" < "b"`,
    // but on-disk `purge_wake_key` orders by `(wake, cid_len, client_id, gen)` so `"b"` (len 1)
    // precedes `"aa"` (len 2).
    let client_ids = [
        "b", "z", "aa", "bb", "a", "ccc", "dddd", "xy", "m", "alpha-01",
    ];
    let mut expected = Vec::new();
    for cid in client_ids {
        let gen_id = Uuid::new_v4();
        idx.enqueue_purge_work(cid, gen_id, 100, 1_000)
            .await
            .unwrap();
        expected.push((1_000u64, cid.len(), cid.to_owned(), gen_id));
    }
    expected.sort();

    // Paginate 1 item at a time with non-None `after` cursor and assert zero skips/duplicates.
    let mut collected = Vec::new();
    let mut after: Option<(u64, String, Uuid)> = None;
    loop {
        let page = idx
            .list_due_purge_work(
                1_000,
                after.as_ref().map(|(w, c, g)| (*w, c.as_str(), *g)),
                1,
            )
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        assert_eq!(page.len(), 1);
        let item = page.into_iter().next().unwrap();
        after = Some((item.next_wake_ms, item.client_id.clone(), item.generation));
        collected.push((
            item.next_wake_ms,
            item.client_id.len(),
            item.client_id,
            item.generation,
        ));
    }
    assert_eq!(collected, expected);
}

#[tokio::test]
async fn staging_wills_are_isolated_from_sessions_and_ordered_oldest_first_across_shards() {
    let idx = mem_index().await;
    let broker_id = 7;
    let inc = 77;

    // Pick two ClientIDs on different shards (one on a lower shard, one on a higher shard).
    let mut low_cid = String::new();
    let mut high_cid = String::new();
    for n in 0..500u32 {
        let cid = format!("will-cli-{n:03}");
        let s = crate::client_hash::index_shard(&cid);
        if low_cid.is_empty() && s <= 2 {
            low_cid = cid;
        } else if high_cid.is_empty() && s >= 20 {
            high_cid = cid;
        }
        if !low_cid.is_empty() && !high_cid.is_empty() {
            break;
        }
    }
    assert!(!low_cid.is_empty() && !high_cid.is_empty());
    let high_shard = crate::client_hash::index_shard(&high_cid);

    // Populate > 30 ordinary `b's'` session rows in `high_shard` lexicographically BEFORE `high_cid`,
    // exceeding `limit * 2` when `limit = 2`.
    let mut inserted_in_high_shard = 0usize;
    for n in 0..2000u32 {
        let cid = format!("000-sess-{n:04}");
        if crate::client_hash::index_shard(&cid) != high_shard {
            continue;
        }
        let root = SessionRoot {
            generation: Uuid::new_v4(),
            session_epoch: 1,
            broker_id,
            incarnation_id: inc,
            conn_id: u64::from(n) + 1,
            connected: true,
            expiry_secs: 60,
            disconnected_at_ms: 0,
            expires_at_ms: None,
            active_will: None,
        };
        idx.sync_session_index(&cid, &root, u64::from(n) + 1)
            .await
            .unwrap();
        inserted_in_high_shard += 1;
        if inserted_in_high_shard >= 30 {
            break;
        }
    }
    assert!(inserted_in_high_shard >= 30);

    // Stage 3 newer Wills on the lower shard and 1 OLDER Will on `high_shard`.
    for i in 0..3u64 {
        idx.reserve_will(
            &low_cid,
            Uuid::new_v4(),
            5,
            2_000 + i,
            Some(broker_id),
            Some(inc),
        )
        .await
        .unwrap();
    }
    let oldest_wid = Uuid::new_v4();
    idx.reserve_will(&high_cid, oldest_wid, 5, 1_000, Some(broker_id), Some(inc))
        .await
        .unwrap();

    // Even with `limit = 2` (and 30 `b's'` rows ahead in `high_shard`), the oldest staging Will
    // on `high_shard` is discovered and returned first!
    let top2 = idx
        .list_staging_wills_by_owner(broker_id, inc, 2)
        .await
        .unwrap();
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0].will_id, oldest_wid);
    assert_eq!(top2[0].client_id, high_cid);
    assert_eq!(
        idx.list_staging_wills_by_owner_in_shard(high_shard, broker_id, inc, 2)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn multi_range_routed_bootstrap_topology_supports_paginated_scans_and_fail_closed_owners() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Instant;

    use partition_client::control::{PartitionMap, Server};
    use partition_client::rpc::{Auth, Dispatch, Request, Response};
    use partition_client::{Assignment, Managers, UnavailableSnafu};
    use partition_server::{GRANT, Loaded, PartitionServer};

    use crate::client_hash::build_mqtt_bootstrap_ranges;
    use crate::index_store::NS_INDEX;

    struct FaultableDispatch {
        inner: Arc<PartitionServer>,
        fail_partition_id: AtomicU64,
    }

    #[async_trait::async_trait]
    impl Dispatch for FaultableDispatch {
        async fn dispatch(&self, req: Request) -> partition_client::Result<Response> {
            let fault = self.fail_partition_id.load(Ordering::SeqCst);
            if fault != 0 && req.assignment.range.id.0 == fault {
                return UnavailableSnafu.fail();
            }
            self.inner.dispatch(req).await
        }
    }

    let plan = build_mqtt_bootstrap_ranges(5, TABLE, "memory://range-{id}");
    assert_eq!(plan.len(), 12);

    let server = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:1".into(),
    };
    let ps = Arc::new(PartitionServer::new(256).unwrap());
    let mut specs = Vec::with_capacity(plan.len());
    let mut routes = BTreeMap::new();
    let mut first_index_range_id = 0u64;

    for (spec, _) in plan {
        let range = spec.range.clone();
        if first_index_range_id == 0
            && range
                .lower
                .as_ref()
                .is_some_and(|k| k.namespace == NS_INDEX)
        {
            first_index_range_id = range.id.0;
        }
        let db = Db::builder(
            format!("multi-range-{}", range.id.0),
            Arc::new(InMemory::new()),
        )
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
        let store = PartitionStore::from_db(db, range.clone()).await.unwrap();
        let assignment = Assignment {
            range: range.clone(),
            generation: spec.generation,
            server_id: server.id,
            incarnation: server.incarnation,
            epoch: 1,
        };
        ps.activate(
            Loaded {
                assignment: assignment.clone(),
                store,
                recovery: None,
            },
            Instant::now() + GRANT * 10,
        )
        .await
        .unwrap();
        routes.insert(range.id.0, assignment);
        specs.push(spec);
    }

    let mut map = PartitionMap {
        revision: 1,
        ..Default::default()
    };
    map.tables.insert(TABLE.0, specs);
    map.servers.insert(server.id, server.clone());
    map.routes = routes;

    let dispatcher = Arc::new(FaultableDispatch {
        inner: ps,
        fail_partition_id: AtomicU64::new(0),
    });
    let auth = Auth::new(Uuid::new_v4().simple().to_string()).unwrap();
    let client = PartitionClient::routed(
        Managers {
            cluster: "test".into(),
            endpoints: vec!["127.0.0.1:1".into()],
            lifecycle_endpoints: vec!["127.0.0.1:2".into()],
        },
        map,
        Some((server, dispatcher.clone())),
        auth,
        5_000,
    )
    .unwrap();
    let idx = IndexStore::new(client, TABLE);

    // Populate 30 clients across all 5 NS_INDEX physical ranges (connected, expired, wills, purges).
    for i in 0..30u64 {
        let cid = format!("mr-cli-{i:03}");
        let gen_id = Uuid::new_v4();
        let connected = i < 15;
        let root = SessionRoot {
            generation: gen_id,
            session_epoch: 1,
            broker_id: if i % 2 == 0 { 1 } else { 2 },
            incarnation_id: if i % 2 == 0 { 10 } else { 20 },
            conn_id: i + 1,
            connected,
            expiry_secs: 60,
            disconnected_at_ms: if connected { 0 } else { 100 },
            expires_at_ms: if connected { None } else { Some(5_000 + i) },
            active_will: None,
        };
        idx.sync_session_index(&cid, &root, 100 + i).await.unwrap();
        if i < 10 {
            idx.reserve_will(&cid, Uuid::new_v4(), 5, 1_000 + i, Some(1), Some(10))
                .await
                .unwrap();
        }
        if i >= 20 {
            idx.enqueue_purge_work(&cid, gen_id, 500, 2_000 + i)
                .await
                .unwrap();
        }
    }

    // 1. Paginated connected sessions with non-None `after`.
    let mut b1_cids = Vec::new();
    let mut after_cid: Option<String> = None;
    loop {
        let page = idx
            .list_connected_sessions_by_broker(1, 10, after_cid.as_deref(), 3)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        after_cid = page.last().map(|(c, _)| c.clone());
        b1_cids.extend(page.into_iter().map(|(c, _)| c));
    }
    assert_eq!(b1_cids.len(), 8);
    assert!(b1_cids.windows(2).all(|w| w[0] < w[1]));

    // 2. Paginated expired sessions with non-None `after`.
    let mut exp_cids = Vec::new();
    let mut after_exp: Option<(u64, String)> = None;
    loop {
        let page = idx
            .list_expired_sessions(9_999, after_exp.as_ref().map(|(e, c)| (*e, c.as_str())), 4)
            .await
            .unwrap();
        if page.is_empty() {
            break;
        }
        after_exp = page
            .last()
            .and_then(|(c, l)| Some((l.expires_at_ms?, c.clone())));
        exp_cids.extend(page.into_iter().map(|(c, _)| c));
    }
    assert_eq!(exp_cids.len(), 15);

    // 3. Paginated Will work with non-None `after`.
    let mut will_ids = Vec::new();
    let mut after_will: Option<(u64, Uuid)> = None;
    loop {
        let page = idx
            .list_will_work(WorkState::Staging, 50_000, after_will, 3)
            .await
            .unwrap();
        will_ids.extend(page.rows.into_iter().map(|w| w.will_id));
        after_will = page.next;
        if after_will.is_none() {
            break;
        }
    }
    assert_eq!(will_ids.len(), 10);

    // 4. Connected owners succeeds across all 5 NS_INDEX ranges, then FAILS CLOSED when 1 range fails!
    assert_eq!(
        idx.list_connected_owners(None, 16).await.unwrap(),
        vec![(1, 10), (2, 20)]
    );
    dispatcher
        .fail_partition_id
        .store(first_index_range_id, Ordering::SeqCst);
    assert!(
        idx.list_connected_owners(None, 16).await.is_err(),
        "list_connected_owners must fail closed when any NS_INDEX shard range is unavailable"
    );
}
