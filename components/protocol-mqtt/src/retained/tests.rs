use super::codec::RetainedRecordValue;
use super::scan::{FilterPlan, plan_filter_query};
use super::*;

use broker_core::errors::BrokerError;
use broker_core::record_batch::MqttRecordMetadata;
use broker_core::routing::TopicFilter;
use bytes::Bytes;
use object_store::memory::InMemory;
use partition_client::{
    Assignment, Partition, PartitionId, PartitionKey, RangePartition,
    control::{PartitionMap, PartitionSpec, Server},
    rpc::{Auth, Dispatch, Operation, Request, Response},
};
use partition_client::{Cursor, Key, Mutation, PageLimit, PartitionClient, Query, Record, TableId};
use partition_server::PartitionStore;
use slatedb_wal::slatedb::{Db, config::Settings};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use uuid::Uuid;

const TEST_TABLE: TableId = TableId(1);

async fn open_in_memory_range(range: RangePartition) -> Arc<PartitionStore> {
    let db = Db::builder(
        format!("ret-test-{}", range.id.0),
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
    let store = PartitionStore::from_db(db, range).await.unwrap();
    Arc::new(store)
}

/// Multi-range in-memory dispatcher routing across multiple `PartitionStore` instances.
struct MultiRangeDispatcher {
    stores: BTreeMap<u64, Arc<PartitionStore>>,
}

#[async_trait::async_trait]
impl Dispatch for MultiRangeDispatcher {
    async fn dispatch(&self, req: Request) -> partition_client::Result<Response> {
        let store = self
            .stores
            .get(&req.assignment.range.id.0)
            .ok_or_else(|| partition_client::StaleRouteSnafu.build())?;
        match req.op {
            Operation::Get(k) => store.get(&k).await.map(Response::Record),
            Operation::MultiGet { keys, .. } => store.multi_get(&keys).await.map(Response::Records),
            Operation::Write { id, ops } => {
                store.write_batch(id, &ops).await.map(Response::Revision)
            }
            Operation::Scan {
                query,
                limit,
                cursor,
                ..
            } => store
                .scan(query, limit, cursor.map(|c| Cursor::Local(*c)))
                .await
                .map(|p| Response::Page(Box::new(p))),
        }
    }
}

async fn build_multi_range_retained(page_items: usize) -> Arc<RetainedStore> {
    // Mirror the exact 4-range layout from docs/plan/partition-layer.md section 7:
    //   101: -inf .. (1, "factory/")
    //   102: (1, "factory/") .. (1, "home/")
    //   103: (1, "home/") .. (1, "vehicle/")
    //   104: (1, "vehicle/") .. +inf   (also covers NS_SYSTEM = 2!)
    let ranges = vec![
        RangePartition {
            id: PartitionId(101),
            table: TEST_TABLE,
            lower: None,
            upper: Some(PartitionKey::new(NS_NORMAL, "factory/")),
        },
        RangePartition {
            id: PartitionId(102),
            table: TEST_TABLE,
            lower: Some(PartitionKey::new(NS_NORMAL, "factory/")),
            upper: Some(PartitionKey::new(NS_NORMAL, "home/")),
        },
        RangePartition {
            id: PartitionId(103),
            table: TEST_TABLE,
            lower: Some(PartitionKey::new(NS_NORMAL, "home/")),
            upper: Some(PartitionKey::new(NS_NORMAL, "vehicle/")),
        },
        RangePartition {
            id: PartitionId(104),
            table: TEST_TABLE,
            lower: Some(PartitionKey::new(NS_NORMAL, "vehicle/")),
            upper: None,
        },
    ];

    let server = Server {
        id: 1,
        incarnation: Uuid::new_v4(),
        endpoint: "127.0.0.1:1".into(),
    };
    let mut map = PartitionMap {
        revision: 1,
        ..Default::default()
    };
    map.servers.insert(1, server.clone());
    let mut specs = Vec::new();
    let mut stores = BTreeMap::new();
    for r in ranges {
        let generation = Uuid::new_v4();
        let id = r.id.0;
        specs.push(PartitionSpec {
            range: r.clone(),
            generation,
            binding: format!("mem://{id}"),
            managed_failover: false,
        });
        map.routes.insert(
            id,
            Assignment {
                range: r.clone(),
                generation,
                server_id: 1,
                incarnation: server.incarnation,
                epoch: 1,
            },
        );
        stores.insert(id, open_in_memory_range(r).await);
    }
    map.tables.insert(TEST_TABLE.0, specs);

    let auth = Auth::new("0123456789abcdef0123456789abcdef").unwrap();
    let client = PartitionClient::routed(
        partition_client::Managers {
            cluster: "test".into(),
            endpoints: vec!["127.0.0.1:1".into()],
            lifecycle_endpoints: vec!["127.0.0.1:2".into()],
        },
        map,
        Some((server, Arc::new(MultiRangeDispatcher { stores }))),
        auth,
        5_000,
    )
    .unwrap();

    RetainedStore::new(
        client,
        RetainedConfig {
            table_id: TEST_TABLE,
            scan_page_items: page_items,
            scan_page_bytes: 1024 * 1024,
        },
    )
}

#[test]
fn filter_plan_handles_exact_parent_plus_hash_and_dollar_isolation() {
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("factory/7/temp").unwrap()),
        FilterPlan::Exact {
            topic: "factory/7/temp".into()
        }
    );
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("factory/#").unwrap()),
        FilterPlan::Scan {
            namespace: NS_NORMAL,
            exact_parent: Some("factory".into()),
            prefix: Bytes::from_static(b"factory/"),
            upper_bound: Bytes::from_static(b"factory0"),
        }
    );
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("factory/+/temp").unwrap()),
        FilterPlan::Scan {
            namespace: NS_NORMAL,
            exact_parent: None,
            prefix: Bytes::from_static(b"factory/"),
            upper_bound: Bytes::from_static(b"factory0"),
        }
    );
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("#").unwrap()),
        FilterPlan::Scan {
            namespace: NS_NORMAL,
            exact_parent: None,
            prefix: Bytes::new(),
            upper_bound: Bytes::from_static(&[0xFF]),
        }
    );
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("$SYS/#").unwrap()),
        FilterPlan::Scan {
            namespace: NS_SYSTEM,
            exact_parent: Some("$SYS".into()),
            prefix: Bytes::from_static(b"$SYS/"),
            upper_bound: Bytes::from_static(b"$SYS0"),
        }
    );
    assert_eq!(
        plan_filter_query(&TopicFilter::parse("/#").unwrap()),
        FilterPlan::Scan {
            namespace: NS_NORMAL,
            exact_parent: None,
            prefix: Bytes::from_static(b"/"),
            upper_bound: Bytes::from_static(b"0"),
        }
    );
}

#[tokio::test]
async fn multi_range_wildcards_parent_case_empty_levels_and_dollar_isolation() {
    let store = build_multi_range_retained(2).await;
    let meta = |qos: u8| MqttRecordMetadata {
        qos,
        retain: true,
        content_type: Some("text/plain".into()),
        user_properties: vec![("k".into(), "v".into())],
        ..Default::default()
    };

    let topics = [
        // Range 101 (< "factory/")
        ("Factory/1/temp", b"upper-case".as_slice(), 1),
        ("a//b", b"empty-mid".as_slice(), 0),
        ("/leading", b"lead-slash".as_slice(), 2),
        ("trailing/", b"trail-slash".as_slice(), 1),
        ("factory", b"parent-in-101".as_slice(), 1),
        // Range 102 ("factory/" .. "home/")
        ("factory/", b"empty-child".as_slice(), 0),
        ("factory/7/temp", b"72F".as_slice(), 1),
        ("factory/8/humidity", b"50%".as_slice(), 0),
        ("factory/9/temp", b"68F".as_slice(), 2),
        // Range 103 ("home/" .. "vehicle/")
        ("home/kitchen/temp", b"21C".as_slice(), 1),
        // Range 104 (>= "vehicle/", includes NS_SYSTEM)
        ("vehicle/v1/speed", b"80".as_slice(), 0),
        ("$SYS/broker/uptime", b"42".as_slice(), 0),
        ("$SYS", b"sys-parent".as_slice(), 0),
    ];

    for (t, p, q) in topics {
        store
            .put_or_delete(t, Bytes::copy_from_slice(p), meta(q))
            .await
            .unwrap();
    }

    // Exact lookup preserves case, metadata, and QoS.
    let got = store.get("Factory/1/temp").await.unwrap().unwrap();
    assert_eq!(got.payload.as_ref(), b"upper-case");
    assert_eq!(got.meta.qos, 1);
    assert_eq!(got.meta.content_type.as_deref(), Some("text/plain"));
    assert!(store.get("factory/1/temp").await.unwrap().is_none());

    // `factory/#` MUST include exact parent `factory` from range 101 AND children from 102!
    let f_hash: Vec<String> = store
        .query(&TopicFilter::parse("factory/#").unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.topic)
        .collect();
    assert_eq!(
        f_hash,
        vec![
            "factory",
            "factory/",
            "factory/7/temp",
            "factory/8/humidity",
            "factory/9/temp",
        ]
    );

    // `factory/+/temp` matches only 3-level temp topics in range 102.
    let f_plus: Vec<String> = store
        .query(&TopicFilter::parse("factory/+/temp").unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.topic)
        .collect();
    assert_eq!(f_plus, vec!["factory/7/temp", "factory/9/temp"]);

    // `#` covers all non-`$` topics across ranges 101..104, excluding `$SYS*` ([MQTT-4.7.2-1]).
    let all_normal: Vec<String> = store
        .query(&TopicFilter::parse("#").unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.topic)
        .collect();
    assert_eq!(all_normal.len(), 11);
    assert!(!all_normal.iter().any(|t| t.starts_with('$')));
    assert!(all_normal.contains(&"a//b".to_string()));
    assert!(all_normal.contains(&"/leading".to_string()));
    assert!(all_normal.contains(&"trailing/".to_string()));

    // `$SYS/#` returns both `$SYS` and `$SYS/broker/uptime` from NS_SYSTEM.
    let sys_all: Vec<String> = store
        .query(&TopicFilter::parse("$SYS/#").unwrap())
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.topic)
        .collect();
    assert_eq!(sys_all, vec!["$SYS", "$SYS/broker/uptime"]);

    // Live count includes both namespaces (11 + 2 = 13).
    assert_eq!(store.count_live().await.unwrap(), 13);

    // Zero-length publish deletes retained record.
    store
        .put_or_delete("factory/7/temp", Bytes::new(), meta(1))
        .await
        .unwrap();
    assert!(store.get("factory/7/temp").await.unwrap().is_none());
    assert_eq!(store.count_live().await.unwrap(), 12);
}

#[tokio::test]
async fn stale_cursor_restarts_without_duplicate_delivery_or_starvation() {
    let store = build_multi_range_retained(1).await;
    let meta = MqttRecordMetadata {
        qos: 1,
        retain: true,
        ..Default::default()
    };
    for i in 0..6 {
        store
            .put_or_delete(
                &format!("factory/{i}/temp"),
                Bytes::from(format!("v{i}")),
                meta.clone(),
            )
            .await
            .unwrap();
    }

    let filter = TopicFilter::parse("factory/#").unwrap();
    let mut stream = store.open_query_stream(&filter).await.unwrap();
    let mut seen = Vec::new();
    let mut step = 0;
    while let Some(page) = stream.next_page().await.unwrap() {
        for item in page {
            seen.push(item.topic);
        }
        // Mutate the SAME range (102) between EVERY page to force StaleCursor on every step!
        if step < 6 {
            store
                .put_or_delete(
                    "factory/0/temp",
                    Bytes::from(format!("mut-{step}")),
                    meta.clone(),
                )
                .await
                .unwrap();
            step += 1;
        }
    }
    assert_eq!(
        seen,
        vec![
            "factory/0/temp",
            "factory/1/temp",
            "factory/2/temp",
            "factory/3/temp",
            "factory/4/temp",
            "factory/5/temp",
        ]
    );
}

#[tokio::test]
async fn expired_cleanup_is_conditional_and_preserves_racing_publish() {
    let store = build_multi_range_retained(16).await;
    let now = unix_now_ms();
    let expiring_meta = MqttRecordMetadata {
        qos: 1,
        retain: true,
        expiry_at_ms: Some(now + 60_000),
        ..Default::default()
    };
    let old_rev = store
        .put_or_delete("race/topic", Bytes::from_static(b"old"), expiring_meta)
        .await
        .unwrap();

    // Simulate Broker B replacing `race/topic` with a fresh non-expiring retained message
    // while Broker A is about to clean up `old_rev` after observing it expired!
    let fresh_meta = MqttRecordMetadata {
        qos: 1,
        retain: true,
        expiry_at_ms: None,
        ..Default::default()
    };
    let new_rev = store
        .put_or_delete(
            "race/topic",
            Bytes::from_static(b"fresh-from-b"),
            fresh_meta,
        )
        .await
        .unwrap();
    assert!(new_rev > old_rev);

    // Conditional cleanup targeting `old_rev` MUST conflict (return Ok(false)) and leave
    // Broker B's newer value completely intact!
    assert!(
        !store
            .cleanup_expired_revision("race/topic", old_rev)
            .await
            .unwrap()
    );
    let live = store.get("race/topic").await.unwrap().unwrap();
    assert_eq!(live.revision, new_rev);
    assert_eq!(live.payload.as_ref(), b"fresh-from-b");

    // Now verify `get_at` with a future read_time hides an expired record and cleans it up.
    let short_meta = MqttRecordMetadata {
        qos: 0,
        retain: true,
        expiry_at_ms: Some(now + 5_000),
        ..Default::default()
    };
    store
        .put_or_delete("exp/only", Bytes::from_static(b"temp"), short_meta)
        .await
        .unwrap();
    assert!(
        store
            .get_at("exp/only", now + 10_000)
            .await
            .unwrap()
            .is_none()
    );
    // The physical row is gone and its generation advanced:
    assert!(
        store
            .get_at("exp/only", now + 1_000)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn durable_intent_prevents_stale_overwrite_and_resurrection() {
    let store = build_multi_range_retained(16).await;
    let meta = MqttRecordMetadata {
        qos: 2,
        retain: true,
        ..Default::default()
    };
    let ts = unix_now_ms();

    // Case 1: Intent commits, response is "lost", another client writes newer value V2,
    // then original intent is retried -> receipt HIT preserves V2!
    let intent1 = store.prepare_intent("intent/t", ts).await.unwrap();
    let rev1 = match store
        .apply_intent(
            "intent/t",
            Bytes::from_static(b"v1"),
            meta.clone(),
            &intent1,
        )
        .await
        .unwrap()
    {
        ApplyIntentOutcome::Applied(r) => r,
        other => panic!("expected Applied, got {other:?}"),
    };
    store
        .put_or_delete("intent/t", Bytes::from_static(b"v2-newer"), meta.clone())
        .await
        .unwrap();
    // Late retry of intent1 returns original rev1 via receipt and MUST NOT overwrite v2-newer!
    assert_eq!(
        store
            .apply_intent(
                "intent/t",
                Bytes::from_static(b"v1"),
                meta.clone(),
                &intent1
            )
            .await
            .unwrap(),
        ApplyIntentOutcome::Applied(rev1)
    );
    assert_eq!(
        store
            .get("intent/t")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"v2-newer"
    );

    // Case 2: Intent committed, then topic was DELETED, then late retry arrives ->
    // receipt HIT MUST NOT resurrect the deleted topic!
    store
        .put_or_delete("intent/t", Bytes::new(), meta.clone())
        .await
        .unwrap();
    assert_eq!(
        store
            .apply_intent(
                "intent/t",
                Bytes::from_static(b"v1"),
                meta.clone(),
                &intent1
            )
            .await
            .unwrap(),
        ApplyIntentOutcome::Applied(rev1)
    );
    assert!(store.get("intent/t").await.unwrap().is_none());

    // Case 3: Broker crashed BEFORE intent reached KV; meanwhile another client wrote V3;
    // then retry runs -> generation conflicts -> Superseded, V3 preserved!
    let intent_crashed = store.prepare_intent("intent/t", ts).await.unwrap();
    assert!(intent_crashed.observed_rev > rev1);
    store
        .put_or_delete(
            "intent/t",
            Bytes::from_static(b"v3-concurrent"),
            meta.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        store
            .apply_intent(
                "intent/t",
                Bytes::from_static(b"stale-v0"),
                meta.clone(),
                &intent_crashed,
            )
            .await
            .unwrap(),
        ApplyIntentOutcome::Superseded
    );
    assert_eq!(
        store
            .get("intent/t")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"v3-concurrent"
    );
}

#[tokio::test]
async fn pending_intent_cannot_resurrect_an_absent_topic_after_put_delete_or_expiry() {
    let store = build_multi_range_retained(1).await;
    let ts = unix_now_ms();
    let metadata = MqttRecordMetadata {
        retain: true,
        ..Default::default()
    };
    let payload = Bytes::from_static(b"delayed");
    for topic in ["gone", "expired", "$SYS/cleared"] {
        let stale = store.prepare_intent(topic, ts).await.unwrap();
        assert_eq!(stale.observed_rev, 0);
        if topic == "expired" {
            let mut expiring = metadata.clone();
            expiring.expiry_at_ms = Some(ts + 60_000);
            let rev = store
                .put_or_delete(topic, payload.clone(), expiring)
                .await
                .unwrap();
            assert!(store.get_at(topic, ts + 60_001).await.unwrap().is_none());
            assert!(store.generation(topic).await.unwrap() > rev);
        } else {
            if topic == "gone" {
                store
                    .put_or_delete(topic, payload.clone(), metadata.clone())
                    .await
                    .unwrap();
            }
            store
                .put_or_delete(topic, Bytes::new(), metadata.clone())
                .await
                .unwrap();
        }
        assert_eq!(
            store
                .apply_intent(topic, payload.clone(), metadata.clone(), &stale)
                .await
                .unwrap(),
            ApplyIntentOutcome::Superseded
        );
        assert!(store.get(topic).await.unwrap().is_none());
    }
    assert_eq!(store.count_live().await.unwrap(), 0);
}

#[tokio::test]
async fn guard_pages_are_not_delivered_or_counted_and_preserve_scan_cursors() {
    let store = build_multi_range_retained(1).await;
    // More than the total stale-cursor retry budget even at one row per page.
    for i in 0..70 {
        let payload = if i % 2 == 0 {
            Bytes::new()
        } else {
            Bytes::from_static(b"x")
        };
        store
            .put_or_delete(&format!("factory/{i}"), payload, Default::default())
            .await
            .unwrap();
    }
    let live = store
        .query(&TopicFilter::parse("factory/#").unwrap())
        .await
        .unwrap();
    assert_eq!(live.len(), 35);
    assert!(live.windows(2).all(|pair| pair[0].topic < pair[1].topic));
    assert_eq!(store.count_live().await.unwrap(), 35);
}

#[tokio::test]
async fn unguarded_value_is_readable_and_first_mutation_installs_generation() {
    let store = build_multi_range_retained(1).await;
    let topic = "legacy";
    let ts = unix_now_ms();
    let old = RetainedRecordValue {
        timestamp_ms: ts,
        metadata: Default::default(),
        payload: Bytes::from_static(b"legacy"),
    };
    let key = topic_key(TEST_TABLE, topic);
    store
        .require_kv()
        .unwrap()
        .put(Uuid::new_v4(), key, old.encode())
        .await
        .unwrap();
    assert_eq!(
        store.get(topic).await.unwrap().unwrap().payload,
        old.payload
    );
    let intent = store.prepare_intent(topic, ts).await.unwrap();
    assert_eq!(intent.observed_rev, 0);
    let outcome = store
        .apply_intent(topic, Bytes::new(), old.metadata, &intent)
        .await
        .unwrap();
    let ApplyIntentOutcome::Applied(rev) = outcome else {
        panic!("legacy deletion failed")
    };
    assert_eq!(store.generation(topic).await.unwrap(), rev);
    assert!(store.get(topic).await.unwrap().is_none());
}

#[tokio::test]
async fn retained_wal_budget_includes_guard_at_exact_boundary() {
    let store = build_multi_range_retained(1).await;
    let key = topic_key(TEST_TABLE, "boundary/topic");
    let metadata = MqttRecordMetadata::default();
    let overhead = estimate_retained_put_wal_bytes(&key, 17 + metadata.encode().len());
    let max_payload = MAX_WAL_FRAME_BYTES - overhead;
    store
        .put_or_delete(
            "boundary/topic",
            Bytes::from(vec![1; max_payload]),
            metadata.clone(),
        )
        .await
        .unwrap();
    let err = store
        .put_or_delete(
            "boundary/topic",
            Bytes::from(vec![1; max_payload + 1]),
            metadata,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, BrokerError::MessageTooLarge { actual_bytes, .. } if actual_bytes == MAX_WAL_FRAME_BYTES + 1)
    );
}

#[tokio::test]
async fn oversized_batch_is_rejected_before_reaching_slatedb() {
    let store = build_multi_range_retained(16).await;
    let meta = MqttRecordMetadata {
        qos: 1,
        retain: true,
        ..Default::default()
    };
    let huge = Bytes::from(vec![b'x'; MAX_WAL_FRAME_BYTES]);
    let err = store
        .put_or_delete("big/topic", huge, meta.clone())
        .await
        .unwrap_err();
    assert!(matches!(err, BrokerError::MessageTooLarge { .. }));
    // Shard remains completely healthy and usable after invalid oversized input!
    store
        .put_or_delete("big/topic", Bytes::from_static(b"ok"), meta)
        .await
        .unwrap();
    assert_eq!(
        store
            .get("big/topic")
            .await
            .unwrap()
            .unwrap()
            .payload
            .as_ref(),
        b"ok"
    );
}

#[tokio::test]
async fn failed_mid_stream_page_propagates_error_instead_of_partial_results() {
    struct FailSecondScan {
        inner: Arc<PartitionStore>,
        scans: AtomicUsize,
    }
    #[async_trait::async_trait]
    impl Partition for FailSecondScan {
        async fn get(&self, key: &Key) -> partition_client::Result<Option<Record>> {
            self.inner.get(key).await
        }
        async fn multi_get(&self, keys: &[Key]) -> partition_client::Result<Vec<Option<Record>>> {
            self.inner.multi_get(keys).await
        }
        async fn write_batch(&self, id: Uuid, ops: &[Mutation]) -> partition_client::Result<u64> {
            self.inner.write_batch(id, ops).await
        }
        async fn scan(
            &self,
            query: Query,
            limit: PageLimit,
            cursor: Option<Cursor>,
        ) -> partition_client::Result<partition_client::Page> {
            if self.scans.fetch_add(1, Ordering::SeqCst) >= 1 {
                return partition_client::UnavailableSnafu.fail();
            }
            self.inner.scan(query, limit, cursor).await
        }
    }

    let inner = open_in_memory_range(RangePartition {
        id: PartitionId(1),
        table: TEST_TABLE,
        lower: None,
        upper: None,
    })
    .await;
    let client = PartitionClient::direct(Arc::new(FailSecondScan {
        inner,
        scans: AtomicUsize::new(0),
    }));
    let store = RetainedStore::new(
        client,
        RetainedConfig {
            table_id: TEST_TABLE,
            scan_page_items: 1,
            scan_page_bytes: 1024 * 1024,
        },
    );
    let meta = MqttRecordMetadata {
        qos: 0,
        retain: true,
        ..Default::default()
    };
    store
        .put_or_delete("a/1", Bytes::from_static(b"1"), meta.clone())
        .await
        .unwrap();
    store
        .put_or_delete("a/2", Bytes::from_static(b"2"), meta)
        .await
        .unwrap();

    let filter = TopicFilter::parse("a/#").unwrap();
    let mut stream = store.open_query_stream(&filter).await.unwrap();
    assert_eq!(stream.next_page().await.unwrap().unwrap().len(), 1);
    assert!(stream.next_page().await.is_err());
}
