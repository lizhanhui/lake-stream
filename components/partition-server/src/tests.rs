use super::*;
use bytes::Bytes;
use uuid::Uuid;
const TABLE: TableId = TableId(11);
fn full() -> RangePartition {
    RangePartition {
        id: PartitionId(17),
        table: TABLE,
        lower: None,
        upper: None,
    }
}
fn rows(ns: u16, prefix: &'static [u8]) -> Query {
    Query {
        table: TABLE,
        scan: Scan::Rows {
            partition: PartitionKey::new(ns, "route"),
            prefix: Bytes::from_static(prefix),
        },
    }
}
use object_store::memory::InMemory;
use slatedb_wal::slatedb::{Db, config::Settings};
use std::{sync::Arc, time::Duration};

async fn store() -> PartitionStore {
    open_range(full()).await
}
pub(super) async fn open_range(range: RangePartition) -> PartitionStore {
    let db = Db::builder("tests", Arc::new(InMemory::new()))
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    PartitionStore::from_db(db, range).await.unwrap()
}
fn key(k: &'static str) -> Key {
    Key::new(TABLE, 1, "route", k)
}

#[tokio::test]
async fn conditional_batch_all_or_nothing_and_replay() {
    let db = store().await;
    let id = Uuid::new_v4();
    let batch = [
        Mutation::put(key("a"), "first"),
        Mutation::put(key("b"), "paired").when(Condition::Absent),
    ];
    let rev = db.write_batch(id, &batch).await.unwrap();
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[Mutation::delete(key("a")), batch[1].clone()]
        )
        .await,
        Err(Error::Conflict { index: 1, .. })
    ));
    assert_eq!(db.get(&key("a")).await.unwrap().unwrap().value, "first");
    db.compare_and_set(Uuid::new_v4(), key("a"), rev, "new".into())
        .await
        .unwrap();
    assert_eq!(db.write_batch(id, &batch).await.unwrap(), rev);
    assert!(matches!(
        db.delete(id, key("a")).await,
        Err(Error::RequestMismatch { .. })
    ));
    let rows = db
        .multi_get(&[key("b"), key("missing"), key("a"), key("a")])
        .await
        .unwrap();
    assert_eq!(rows[0].as_ref().unwrap().revision, rev);
    assert!(rows[1].is_none());
    assert_eq!(rows[2], rows[3]);
    assert_eq!(rows[2].as_ref().unwrap().value, "new");
    db.close().await.unwrap();
    assert!(matches!(db.get(&key("a")).await, Err(Error::Closed { .. })));
}

#[tokio::test]
async fn only_one_cas_wins_and_recreate_rejects_old_revision() {
    let db = store().await;
    let rev = db
        .put_if_absent(Uuid::new_v4(), key("a"), Bytes::new())
        .await
        .unwrap();
    let update = || db.compare_and_set(Uuid::new_v4(), key("a"), rev, "new".into());
    let (a, b) = tokio::join!(update(), update());
    let winner = match (a, b) {
        (Ok(n), Err(Error::Conflict { .. })) | (Err(Error::Conflict { .. }), Ok(n)) => n,
        pair => panic!("unexpected results {pair:?}"),
    };
    db.delete_if_version(Uuid::new_v4(), key("a"), winner)
        .await
        .unwrap();
    let latest = db
        .put_if_absent(Uuid::new_v4(), key("a"), Bytes::new())
        .await
        .unwrap();
    assert!(latest > winner);
    assert!(matches!(
        db.delete_if_version(Uuid::new_v4(), key("a"), winner).await,
        Err(Error::Conflict { .. })
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn delete_if_version_cleans_expired_revision_without_clobbering_newer_put() {
    let db = store().await;
    // Write an already-expired record at rev 1.
    let exp_rev = db
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(key("exp"), "stale").expires_at(1)],
        )
        .await
        .unwrap();
    assert!(db.get(&key("exp")).await.unwrap().is_none());
    // CAS put against an expired revision must still conflict.
    assert!(matches!(
        db.compare_and_set(Uuid::new_v4(), key("exp"), exp_rev, "cas".into())
            .await,
        Err(Error::Conflict { .. })
    ));
    // Conditional delete against the observed expired revision physically removes it.
    let del_rev = db
        .delete_if_version(Uuid::new_v4(), key("exp"), exp_rev)
        .await
        .unwrap();
    assert!(del_rev > exp_rev);
    // Second conditional delete conflicts because the record is gone.
    assert!(matches!(
        db.delete_if_version(Uuid::new_v4(), key("exp"), exp_rev)
            .await,
        Err(Error::Conflict { .. })
    ));

    // Now test expiring record replaced by a newer live publish before conditional cleanup.
    let old_rev = db
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(key("race"), "old").expires_at(1)],
        )
        .await
        .unwrap();
    let new_rev = db
        .put(Uuid::new_v4(), key("race"), "fresh".into())
        .await
        .unwrap();
    assert!(new_rev > old_rev);
    assert!(matches!(
        db.delete_if_version(Uuid::new_v4(), key("race"), old_rev)
            .await,
        Err(Error::Conflict { .. })
    ));
    assert_eq!(db.get(&key("race")).await.unwrap().unwrap().value, "fresh");
    db.close().await.unwrap();
}

#[tokio::test]
async fn group_commit_preserves_single_cas_winner_and_in_wave_receipt_dedup() {
    let db = Arc::new(store().await);
    let rev0 = db
        .put(Uuid::new_v4(), key("hot"), "init".into())
        .await
        .unwrap();

    // 1. 16 concurrent CAS mutations on the same key in the same group-commit wave -> strictly 1 winner!
    let mut cas_tasks = Vec::new();
    for i in 0..16u8 {
        let db = Arc::clone(&db);
        cas_tasks.push(tokio::spawn(async move {
            db.compare_and_set(
                Uuid::new_v4(),
                key("hot"),
                rev0,
                Bytes::from(format!("winner-{i}")),
            )
            .await
        }));
    }
    let mut winners = 0usize;
    let mut conflicts = 0usize;
    for task in cas_tasks {
        match task.await.unwrap() {
            Ok(r) => {
                assert!(r > rev0);
                winners += 1;
            }
            Err(Error::Conflict { .. }) => conflicts += 1,
            Err(e) => panic!("unexpected error in concurrent CAS: {e}"),
        }
    }
    assert_eq!(winners, 1, "exactly one CAS may win in a coalesced wave");
    assert_eq!(conflicts, 15);

    // 2. 16 concurrent retries of the EXACT same operation ID in the same wave -> all return identical rev!
    let dup_id = Uuid::new_v4();
    let mut dup_tasks = Vec::new();
    for _ in 0..16 {
        let db = Arc::clone(&db);
        dup_tasks.push(tokio::spawn(async move {
            db.put(dup_id, key("dedup"), "same-value".into()).await
        }));
    }
    let mut revs = Vec::new();
    for task in dup_tasks {
        revs.push(task.await.unwrap().unwrap());
    }
    assert!(
        revs.windows(2).all(|w| w[0] == w[1]),
        "in-wave duplicate request IDs must return identical revision: {revs:?}"
    );
    assert_eq!(
        db.get(&key("dedup")).await.unwrap().unwrap().revision,
        revs[0]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn pages_are_ordered_bound_and_expiry_aware() {
    let db = store().await;
    let ops = [
        Mutation::put(key("aa"), "a"),
        Mutation::put(key("a"), "short"),
        Mutation::put(key("ab"), "expired").expires_at(1),
        Mutation::put(key("b"), "b"),
    ];
    db.write_batch(Uuid::new_v4(), &ops).await.unwrap();
    db.put(
        Uuid::new_v4(),
        Key::new(TABLE, 2, "route", "a"),
        "other".into(),
    )
    .await
    .unwrap();
    assert!(db.get(&key("ab")).await.unwrap().is_none());
    let limit = PageLimit {
        items: 1,
        bytes: 256,
    };
    let first = db.scan(rows(1, b"a"), limit, None).await.unwrap();
    assert_eq!(first.rows[0].0.row, "a");
    let token = first.next.unwrap();
    let second = db
        .scan(rows(1, b"a"), limit, Some(token.clone()))
        .await
        .unwrap();
    assert_eq!(second.rows[0].0.row, "aa");
    assert!(second.next.is_none());
    assert!(matches!(
        db.scan(rows(2, b"a"), limit, Some(token.clone())).await,
        Err(Error::StaleCursor { .. })
    ));
    let page = db
        .scan(
            Query {
                table: TABLE,
                scan: Scan::Range {
                    namespace: 1,
                    start: "route".into(),
                    end: "s".into(),
                },
            },
            PageLimit::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 3);
    assert_eq!(page.rows[2].0.row, "b");
    db.put_if_absent(Uuid::new_v4(), key("ab"), "fresh".into())
        .await
        .unwrap();
    assert!(matches!(
        db.scan(rows(1, b"a"), limit, Some(token)).await,
        Err(Error::StaleCursor { .. })
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn invalid_and_oversized_batches_leave_range_usable() {
    let db = store().await;
    let big = Bytes::from(vec![7; slatedb_wal::MAX_FRAME_BYTES]);
    for bad in [
        vec![Mutation::put(key("x"), big)],
        vec![Mutation::delete(key("x")), Mutation::put(key("x"), "ok")],
        vec![],
    ] {
        assert!(matches!(
            db.write_batch(Uuid::new_v4(), &bad).await,
            Err(Error::Invalid { .. })
        ));
    }
    assert_eq!(
        db.put(Uuid::new_v4(), key("x"), Bytes::new())
            .await
            .unwrap(),
        1
    );
    let tiny = PageLimit {
        items: 10,
        bytes: 1,
    };
    assert!(matches!(
        db.scan(rows(1, b""), tiny, None).await,
        Err(Error::Invalid { .. })
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn mixed_groups_are_rejected_and_receipts_are_group_local() {
    let db = store().await;
    let a = key("r");
    let b = Key::new(TABLE, 1, "route\0", "r");
    let id = Uuid::new_v4();
    for other in [
        b.clone(),
        Key::new(TABLE, 2, "route", "r"),
        Key::new(TableId(2), 1, "route", "r"),
    ] {
        let batch = [Mutation::put(a.clone(), "one"), Mutation::put(other, "two")];
        assert!(matches!(
            db.write_batch(id, &batch).await,
            Err(Error::MixedGroups { .. })
        ));
    }
    assert!(db.get(&a).await.unwrap().is_none());
    for (k, v, rev) in [(&a, "one", 1), (&b, "two", 2), (&a, "one", 1)] {
        assert_eq!(db.put(id, k.clone(), v.into()).await.unwrap(), rev);
        assert_eq!(db.get(k).await.unwrap().unwrap().value, v);
    }
    assert!(codec::decode(Bytes::from_static(b"bad"), 1).is_err());
    db.close().await.unwrap();
}

#[tokio::test]
async fn missing_manifest_never_creates_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = RangeConfig {
        mode: OpenMode::Open,
        object_store_url: url::Url::from_directory_path(dir.path())
            .unwrap()
            .to_string(),
        generation: Uuid::new_v4().to_string(),
        range: full(),
        replication_factor: 3,
        max_in_flight: 1,
        keepalive_ms: 200,
        storage_class: WalStorageClass::JournalS3,
        receipt_ttl_ms: 0,
        slatedb: SlateDbConfig::default(),
        db_cache: None,
    };
    let client = Arc::new(slatedb_wal::ClusterClient::new(vec!["127.0.0.1:1".into()]));
    assert!(matches!(
        PartitionStore::start(&cfg, "test", client).await,
        Err(Error::Invalid { .. })
    ));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn paginated_binary_scan_matches_ordered_model_after_mixed_writes() {
    use std::collections::BTreeMap;
    let db = store().await;
    let mut model = BTreeMap::new();
    for i in 0..96u8 {
        let raw = Bytes::from(vec![255, i.wrapping_mul(17) % 29, 0]);
        let key = Key::new(TABLE, u16::MAX, raw.clone(), "");
        let value = Bytes::from(vec![i; 1 + usize::from(i % 5)]);
        let op = match i % 6 {
            0 => {
                model.remove(&raw);
                Mutation::delete(key)
            }
            1 => {
                model.remove(&raw);
                Mutation::put(key, value).expires_at(1)
            }
            _ => {
                model.insert(raw, value.clone());
                Mutation::put(key, value)
            }
        };
        db.write_batch(Uuid::new_v4(), &[op]).await.unwrap();
    }
    let mut cursor = None;
    let mut actual = Vec::new();
    loop {
        let page = db
            .scan(
                Query {
                    table: TABLE,
                    scan: Scan::Prefix {
                        namespace: u16::MAX,
                        prefix: Bytes::from_static(&[255]),
                    },
                },
                PageLimit {
                    items: 4,
                    bytes: 55,
                },
                cursor,
            )
            .await
            .unwrap();
        actual.extend(
            page.rows
                .into_iter()
                .map(|(key, rec)| (key.partition.key, rec.value)),
        );
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(actual, model.into_iter().collect::<Vec<_>>());
    db.close().await.unwrap();
}

#[tokio::test]
async fn range_checks_cover_reads_writes_and_scans() {
    let db = open_range(RangePartition {
        lower: Some(PartitionKey::new(1, "a")),
        upper: Some(PartitionKey::new(1, "b")),
        ..full()
    })
    .await;
    let inside = Key::new(TABLE, 1, "a", "");
    db.put(Uuid::new_v4(), inside.clone(), "v".into())
        .await
        .unwrap();
    for k in [
        Key::new(TABLE, 1, "", ""),
        Key::new(TABLE, 1, "b", ""),
        Key::new(TableId(12), 1, "a", ""),
    ] {
        assert!(matches!(
            db.get(&k).await,
            Err(Error::WrongPartition { .. })
        ));
        assert!(matches!(
            db.multi_get(&[inside.clone(), k.clone()]).await,
            Err(Error::WrongPartition { .. })
        ));
        assert!(matches!(
            db.delete(Uuid::new_v4(), k).await,
            Err(Error::WrongPartition { .. })
        ));
    }
    let query = Query {
        table: TABLE,
        scan: Scan::Prefix {
            namespace: 1,
            prefix: Bytes::new(),
        },
    };
    let page = db.scan(query, PageLimit::default(), None).await.unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].0, inside);
    db.close().await.unwrap();
}

#[test]
fn wal_budget_counts_escaped_group_twice() {
    let k = Key::new(TABLE, 1, vec![0; MAX_COMPONENT_BYTES], "");
    let v = vec![0; slatedb_wal::MAX_FRAME_BYTES - 3 * MAX_COMPONENT_BYTES];
    assert!(matches!(
        codec::prepare(Uuid::new_v4(), &[Mutation::put(k, v)], &full()),
        Err(Error::Invalid { .. })
    ));
}

#[tokio::test]
async fn reopening_replays_group_receipts_and_rejects_old_cursors() {
    let objects = Arc::new(InMemory::new());
    let open = || {
        Db::builder("replay", objects.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: Some(Duration::from_millis(1)),
                ..Default::default()
            })
            .build()
    };
    let db = PartitionStore::from_db(open().await.unwrap(), full())
        .await
        .unwrap();
    let id = Uuid::new_v4();
    let ops = [
        Mutation::put(key("a"), "one"),
        Mutation::put(key("b"), "two"),
    ];
    let rev = db.write_batch(id, &ops).await.unwrap();
    let limit = PageLimit {
        items: 1,
        ..Default::default()
    };
    let cursor = db
        .scan(rows(1, b""), limit, None)
        .await
        .unwrap()
        .next
        .unwrap();
    db.close().await.unwrap();
    let db = PartitionStore::from_db(open().await.unwrap(), full())
        .await
        .unwrap();
    assert!(matches!(
        db.scan(rows(1, b""), limit, Some(cursor)).await,
        Err(Error::StaleCursor { .. })
    ));
    assert_eq!(db.write_batch(id, &ops).await.unwrap(), rev);
    assert_eq!(
        db.delete_if_version(Uuid::new_v4(), key("b"), rev)
            .await
            .unwrap(),
        rev + 1
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn mutation_check_fences_without_rewriting_parent_and_rejects_invalid_batches() {
    let db = store().await;
    let root = key("s");
    let child = key("c1");
    let root_rev = db
        .put(Uuid::new_v4(), root.clone(), Bytes::from_static(b"lease-1"))
        .await
        .unwrap();

    // Pure Check batch is rejected.
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[Mutation::check(root.clone(), Condition::Revision(root_rev))],
        )
        .await,
        Err(Error::Invalid { .. })
    ));

    // Check with Condition::Any is rejected.
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[
                Mutation::check(root.clone(), Condition::Any),
                Mutation::put(child.clone(), "v1"),
            ],
        )
        .await,
        Err(Error::Invalid { .. })
    ));

    // Check with expires_at_ms is rejected.
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[
                Mutation::check(root.clone(), Condition::Revision(root_rev)).expires_at(999_999),
                Mutation::put(child.clone(), "v1"),
            ],
        )
        .await,
        Err(Error::Invalid { .. })
    ));

    // Valid Check(root, Revision(root_rev)) + Put(child) succeeds WITHOUT bumping root's revision!
    let op_id = Uuid::new_v4();
    let ops = [
        Mutation::check(root.clone(), Condition::Revision(root_rev)),
        Mutation::put(child.clone(), "v1").when(Condition::Absent),
    ];
    let child_rev = db.write_batch(op_id, &ops).await.unwrap();
    assert!(child_rev > root_rev);
    let root_after = db.get(&root).await.unwrap().unwrap();
    assert_eq!(root_after.revision, root_rev);
    assert_eq!(root_after.value, Bytes::from_static(b"lease-1"));

    // Idempotent replay with same op_id returns child_rev; different action (Delete vs Check) -> RequestMismatch!
    assert_eq!(db.write_batch(op_id, &ops).await.unwrap(), child_rev);
    assert!(matches!(
        db.write_batch(
            op_id,
            &[
                Mutation::delete(root.clone()).when(Condition::Revision(root_rev)),
                Mutation::put(child.clone(), "v1").when(Condition::Absent),
            ],
        )
        .await,
        Err(Error::RequestMismatch { .. })
    ));

    // Conflict on index 1 (child Absent) vs index 0 (stale root revision).
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[
                Mutation::check(root.clone(), Condition::Revision(root_rev)),
                Mutation::put(child.clone(), "v2").when(Condition::Absent),
            ],
        )
        .await,
        Err(Error::Conflict { index: 1, .. })
    ));
    let new_root_rev = db
        .compare_and_set(
            Uuid::new_v4(),
            root.clone(),
            root_rev,
            Bytes::from_static(b"lease-2"),
        )
        .await
        .unwrap();
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[
                Mutation::check(root.clone(), Condition::Revision(root_rev)),
                Mutation::put(key("c2"), "v2"),
            ],
        )
        .await,
        Err(Error::Conflict { index: 0, .. })
    ));

    // Check against an expired record: Revision fails, Absent succeeds.
    let exp_key = key("exp");
    let exp_rev = db
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(exp_key.clone(), "tmp").expires_at(1)],
        )
        .await
        .unwrap();
    assert!(matches!(
        db.write_batch(
            Uuid::new_v4(),
            &[
                Mutation::check(exp_key.clone(), Condition::Revision(exp_rev)),
                Mutation::put(key("c3"), "x"),
            ],
        )
        .await,
        Err(Error::Conflict { index: 0, .. })
    ));
    db.write_batch(
        Uuid::new_v4(),
        &[
            Mutation::check(exp_key, Condition::Absent),
            Mutation::check(root, Condition::Revision(new_root_rev)),
            Mutation::put(key("c3"), "ok"),
        ],
    )
    .await
    .unwrap();
    db.close().await.unwrap();
}

#[tokio::test]
async fn scan_row_range_restarts_cleanly_after_stale_cursor() {
    let db = store().await;
    for r in ["g1S/a", "g1S/b", "g1S/c", "g1S/d", "g1T/z"] {
        db.put(Uuid::new_v4(), key(r), Bytes::from(r.to_string()))
            .await
            .unwrap();
    }
    let pk = PartitionKey::new(1, "route");
    let end = Bytes::from_static(b"g1T");
    let limit = PageLimit {
        items: 2,
        bytes: 1024 * 1024,
    };
    let page1 = db
        .scan(
            Query {
                table: TABLE,
                scan: Scan::RowRange {
                    partition: pk.clone(),
                    start: Bytes::from_static(b"g1S"),
                    end: end.clone(),
                },
            },
            limit,
            None,
        )
        .await
        .unwrap();
    assert_eq!(page1.rows.len(), 2);
    assert_eq!(page1.rows[0].0.row, Bytes::from_static(b"g1S/a"));
    assert_eq!(page1.rows[1].0.row, Bytes::from_static(b"g1S/b"));

    // Concurrent unrelated write bumps durable revision -> old cursor returns StaleCursor.
    db.put(Uuid::new_v4(), key("other"), Bytes::from_static(b"x"))
        .await
        .unwrap();
    assert!(matches!(
        db.scan(
            Query {
                table: TABLE,
                scan: Scan::RowRange {
                    partition: pk.clone(),
                    start: Bytes::from_static(b"g1S"),
                    end: end.clone(),
                },
            },
            limit,
            page1.next,
        )
        .await,
        Err(Error::StaleCursor { .. })
    ));

    // Restart cleanly from [last_seen_row, 0x00]..end with zero duplicates and zero misses.
    let mut resume = page1.rows.last().unwrap().0.row.to_vec();
    resume.push(0);
    let page2 = db
        .scan(
            Query {
                table: TABLE,
                scan: Scan::RowRange {
                    partition: pk,
                    start: Bytes::from(resume),
                    end,
                },
            },
            limit,
            None,
        )
        .await
        .unwrap();
    assert_eq!(page2.rows.len(), 2);
    assert_eq!(page2.rows[0].0.row, Bytes::from_static(b"g1S/c"));
    assert_eq!(page2.rows[1].0.row, Bytes::from_static(b"g1S/d"));
    assert!(page2.next.is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn receipt_ttl_expires_and_allows_conflict_guard_to_protect_newer_writes() {
    let objects = Arc::new(InMemory::new());
    let db_inner = Db::builder("receipt-ttl", objects)
        .with_settings(Settings {
            compactor_options: None,
            garbage_collector_options: None,
            flush_interval: Some(Duration::from_millis(1)),
            ..Default::default()
        })
        .build()
        .await
        .unwrap();
    let db = PartitionStore::from_db_with_receipt_ttl(db_inner, full(), 60)
        .await
        .unwrap();
    let id = Uuid::new_v4();
    let ops = [Mutation::put(key("k"), "v1").when(Condition::Absent)];
    let rev1 = db.write_batch(id, &ops).await.unwrap();
    // Immediate replay hits the unexpired receipt.
    assert_eq!(db.write_batch(id, &ops).await.unwrap(), rev1);

    // After TTL elapses, SlateDB no longer serves the expired receipt, and the conditional
    // write safely hits Conflict instead of overwriting the newer key state.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(matches!(
        db.write_batch(id, &ops).await,
        Err(Error::Conflict { index: 0, .. })
    ));

    // Validate RangeConfig receipt_ttl_ms defaults and minimum bounds.
    let mut cfg = RangeConfig {
        mode: OpenMode::Create,
        object_store_url: "memory:///test".into(),
        generation: Uuid::new_v4().to_string(),
        range: full(),
        replication_factor: 1,
        max_in_flight: 1,
        keepalive_ms: 200,
        storage_class: WalStorageClass::Memory,
        receipt_ttl_ms: 0,
        slatedb: SlateDbConfig::default(),
        db_cache: None,
    };
    assert_eq!(
        cfg.effective_receipt_ttl_ms().unwrap(),
        DEFAULT_RECEIPT_TTL_MS
    );
    cfg.receipt_ttl_ms = MIN_RECEIPT_TTL_MS - 1;
    assert!(matches!(
        cfg.effective_receipt_ttl_ms(),
        Err(Error::Invalid { .. })
    ));
    cfg.receipt_ttl_ms = MIN_RECEIPT_TTL_MS;
    assert_eq!(cfg.effective_receipt_ttl_ms().unwrap(), MIN_RECEIPT_TTL_MS);
    db.close().await.unwrap();
}

#[tokio::test]
async fn pipelined_group_commit_preserves_monotonic_revisions_and_scan_linearizability() {
    let os = Arc::new(InMemory::new());
    let db_inner = Db::builder("pipelined_gc", os).build().await.unwrap();
    let store = Arc::new(
        PartitionStore::from_db_with_options(db_inner, full(), DEFAULT_RECEIPT_TTL_MS, 4)
            .await
            .unwrap(),
    );

    let tbl = full().table;
    let pkey = |i: u32| Key {
        table: tbl,
        partition: PartitionKey::new(1, format!("p-{i:04}")),
        row: Bytes::from_static(b"r"),
    };

    // 1. Issue 64 concurrent pipelined writes; revisions must form a contiguous 1..=64 set
    //    and every durable key must be immediately readable after its write returns.
    let mut handles = Vec::with_capacity(64);
    for i in 0u32..64 {
        let s = Arc::clone(&store);
        let k = pkey(i);
        handles.push(tokio::spawn(async move {
            let val = Bytes::from(format!("v-{i:04}"));
            let rev = s
                .write_batch(Uuid::new_v4(), &[Mutation::put(k.clone(), val.clone())])
                .await
                .unwrap();
            let got = s.get(&k).await.unwrap().expect("durable read after write");
            assert_eq!(got.revision, rev);
            assert_eq!(got.value, val);
            rev
        }));
    }
    let mut revs = Vec::with_capacity(64);
    for h in handles {
        revs.push(h.await.unwrap());
    }
    revs.sort_unstable();
    assert_eq!(revs, (1u64..=64).collect::<Vec<_>>());

    // 2. Delete half the keys, scan to populate dead gaps, then concurrently re-insert
    //    under pipelining (`max_in_flight = 4`) while scanning: no newly committed Put may
    //    ever be skipped by a stale DeadGapIndex entry.
    for i in 0u32..32 {
        let k = pkey(i);
        store
            .write_batch(Uuid::new_v4(), &[Mutation::delete(k)])
            .await
            .unwrap();
    }
    let scan_query = Query {
        table: tbl,
        scan: Scan::Prefix {
            namespace: 1,
            prefix: Bytes::from_static(b"p-"),
        },
    };
    let page = store
        .scan(
            scan_query.clone(),
            PageLimit {
                items: 64,
                bytes: 1024 * 1024,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 32);

    let mut reinserts = Vec::new();
    for i in 0u32..32 {
        let s = Arc::clone(&store);
        let q = scan_query.clone();
        let k = pkey(i);
        reinserts.push(tokio::spawn(async move {
            let _ = s
                .scan(
                    q,
                    PageLimit {
                        items: 64,
                        bytes: 1024 * 1024,
                    },
                    None,
                )
                .await
                .unwrap();
            s.write_batch(
                Uuid::new_v4(),
                &[Mutation::put(k, Bytes::from_static(b"revived"))],
            )
            .await
            .unwrap()
        }));
    }
    for h in reinserts {
        h.await.unwrap();
    }
    let final_page = store
        .scan(
            scan_query,
            PageLimit {
                items: 128,
                bytes: 1024 * 1024,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(final_page.rows.len(), 64);

    store.close().await.unwrap();
}
