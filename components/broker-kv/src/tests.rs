use super::*;
use object_store::memory::InMemory;
use slatedb_wal::slatedb::{Db, config::Settings};
use std::{sync::Arc, time::Duration};

async fn shard() -> BrokerKvStore {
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
    BrokerKvStore::from_db(db, 0, 1).await.unwrap()
}
fn key(k: &'static str) -> Key {
    Key::new(1, "route", k)
}

#[tokio::test]
async fn conditional_batch_all_or_nothing_and_replay() {
    let db = shard().await;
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
        Err(Error::Conflict { index: 1 })
    ));
    assert_eq!(db.get(&key("a")).await.unwrap().unwrap().value, "first");
    db.compare_and_set(Uuid::new_v4(), key("a"), rev, "new".into())
        .await
        .unwrap();
    assert_eq!(db.write_batch(id, &batch).await.unwrap(), rev);
    assert!(matches!(
        db.delete(id, key("a")).await,
        Err(Error::RequestMismatch)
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
    assert!(matches!(db.get(&key("a")).await, Err(Error::Closed)));
}

#[tokio::test]
async fn only_one_cas_wins_and_recreate_rejects_old_revision() {
    let db = shard().await;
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
async fn pages_are_ordered_bound_and_expiry_aware() {
    let db = shard().await;
    let ops = [
        Mutation::put(key("aa"), "a"),
        Mutation::put(key("a"), "short"),
        Mutation::put(key("ab"), "expired").expires_at(1),
        Mutation::put(key("b"), "b"),
        Mutation::put(Key::new(2, "route", "a"), "other"),
    ];
    db.write_batch(Uuid::new_v4(), &ops).await.unwrap();
    assert!(db.get(&key("ab")).await.unwrap().is_none());
    let limit = PageLimit {
        items: 1,
        bytes: 256,
    };
    let first = db.scan_prefix(1, b"a", limit, None).await.unwrap();
    assert_eq!(first.rows[0].0, "a");
    let token = first.next.unwrap();
    let second = db
        .scan_prefix(1, b"a", limit, Some(token.clone()))
        .await
        .unwrap();
    assert_eq!(second.rows[0].0, "aa");
    assert!(second.next.is_none());
    assert!(matches!(
        db.scan_prefix(2, b"a", limit, Some(token.clone())).await,
        Err(Error::StaleCursor)
    ));
    let page = db
        .scan_range(1, b"aa", b"c", PageLimit::default(), None)
        .await
        .unwrap();
    assert_eq!(page.rows.len(), 2);
    assert_eq!(page.rows[1].0, "b");
    db.put_if_absent(Uuid::new_v4(), key("ab"), "fresh".into())
        .await
        .unwrap();
    assert!(matches!(
        db.scan_prefix(1, b"a", limit, Some(token)).await,
        Err(Error::StaleCursor)
    ));
    db.close().await.unwrap();
}

#[tokio::test]
async fn invalid_and_oversized_batches_leave_shard_usable() {
    let db = shard().await;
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
        db.scan_prefix(1, b"", tiny, None).await,
        Err(Error::Invalid { .. })
    ));
    db.close().await.unwrap();
}

#[test]
fn batch_rejects_mixed_shards_and_binary_keys_keep_order() {
    let a = key("first");
    let local = a.shard(2).unwrap();
    let b = (0..100)
        .map(|i| Key::new(1, i.to_string(), "other"))
        .find(|k| k.shard(2).unwrap() != local)
        .unwrap();
    assert!(matches!(
        codec::prepare(&[Mutation::delete(a), Mutation::put(b, "value")], local, 2),
        Err(Error::WrongShard { .. })
    ));
    let prefix = codec::physical(65535, &[255]);
    let end = codec::successor(prefix.to_vec());
    assert!(prefix < codec::physical(65535, &[255, 0]));
    assert!(codec::physical(65535, &[255, 255]) < end);
    assert!(codec::decode(Bytes::from_static(b"bad"), 1).is_err());
}

#[tokio::test]
async fn missing_manifest_never_creates_on_open() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = LocalConfig {
        mode: OpenMode::Open,
        object_store_url: url::Url::from_directory_path(dir.path())
            .unwrap()
            .to_string(),
        generation: Uuid::new_v4().to_string(),
        shard_id: 0,
        shard_count: 1,
        replication_factor: 3,
        max_in_flight: 1,
        keepalive_ms: 200,
    };
    let client = Arc::new(slatedb_wal::ClusterClient::new(vec!["127.0.0.1:1".into()]));
    assert!(matches!(
        BrokerKvStore::start(&cfg, "test", client).await,
        Err(Error::Invalid { .. })
    ));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[tokio::test]
async fn paginated_binary_scan_matches_ordered_model_after_mixed_writes() {
    use std::collections::BTreeMap;
    let db = shard().await;
    let mut model = BTreeMap::new();
    for i in 0..96u8 {
        let raw = Bytes::from(vec![255, i.wrapping_mul(17) % 29, 0]);
        let key = Key::new(u16::MAX, "same", raw.clone());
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
            .scan_prefix(
                u16::MAX,
                &[255],
                PageLimit {
                    items: 4,
                    bytes: 55,
                },
                cursor,
            )
            .await
            .unwrap();
        actual.extend(page.rows.into_iter().map(|(key, rec)| (key, rec.value)));
        cursor = page.next;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(actual, model.into_iter().collect::<Vec<_>>());
    db.close().await.unwrap();
}
