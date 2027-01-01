use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::memory::InMemory;
use partition_api::{
    Condition, Error, Key, Mutation, Partition, PartitionId, PartitionKey, RangePartition, TableId,
};
use slatedb_wal::slatedb::Db;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::timeout;
use uuid::Uuid;

use super::TestDurabilityHook;
use crate::PartitionStore;

fn test_range() -> RangePartition {
    RangePartition {
        id: PartitionId(1),
        table: TableId(11),
        lower: None,
        upper: None,
    }
}

fn test_key(name: &str) -> Key {
    Key {
        table: TableId(11),
        partition: PartitionKey::new(1, name.to_owned()),
        row: Bytes::from_static(b"r"),
    }
}

#[tokio::test]
async fn speculative_conflict_and_mismatch_wait_for_durability_and_fail_on_wal_error() {
    // Case A: Wave 1 succeeds -> deferred Conflict & RequestMismatch resolve ONLY AFTER wave 1.
    {
        let gate = Arc::new(Notify::new());
        let wave1_entered = Arc::new(Notify::new());
        let g_hook = Arc::clone(&gate);
        let e_hook = Arc::clone(&wave1_entered);
        let hook: TestDurabilityHook = Arc::new(move |rev| {
            let g = Arc::clone(&g_hook);
            let e = Arc::clone(&e_hook);
            Box::pin(async move {
                if rev == 1 {
                    e.notify_one();
                    g.notified().await;
                }
                Ok(())
            })
        });

        let db = Db::builder("defer_ok", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let store = Arc::new(
            PartitionStore::from_db_with_test_hook(db, test_range(), 4, hook)
                .await
                .unwrap(),
        );

        let req1_id = Uuid::new_v4();
        let s1 = Arc::clone(&store);
        let w1 =
            tokio::spawn(async move {
                s1.write_batch(
                    req1_id,
                    &[Mutation::put(test_key("k1"), Bytes::from_static(b"v1"))
                        .when(Condition::Absent)],
                )
                .await
            });
        wave1_entered.notified().await;

        // Submit dependent Condition::Absent (conflict) AND mismatched receipt retry while wave 1 is undurable.
        let s2 = Arc::clone(&store);
        let mut w_conflict =
            tokio::spawn(async move {
                s2.write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(test_key("k1"), Bytes::from_static(b"v2"))
                        .when(Condition::Absent)],
                )
                .await
            });
        let s3 = Arc::clone(&store);
        let mut w_mismatch = tokio::spawn(async move {
            s3.write_batch(
                req1_id,
                &[Mutation::put(test_key("k1"), Bytes::from_static(b"other"))],
            )
            .await
        });

        // Neither dependent error may resolve prematurely while wave 1 is still undurable.
        assert!(
            timeout(Duration::from_millis(50), &mut w_conflict)
                .await
                .is_err()
        );
        assert!(
            timeout(Duration::from_millis(50), &mut w_mismatch)
                .await
                .is_err()
        );

        gate.notify_one();
        assert_eq!(w1.await.unwrap().unwrap(), 1);
        assert!(matches!(
            w_conflict.await.unwrap(),
            Err(Error::Conflict { index: 0, .. })
        ));
        assert!(matches!(
            w_mismatch.await.unwrap(),
            Err(Error::RequestMismatch { .. })
        ));
        store.close().await.unwrap();
    }

    // Case B: Wave 1 fails WAL -> dependent Conflict, RequestMismatch, AND later pipelined wave 2
    // MUST all receive Storage error (never definitive Conflict/RequestMismatch or Ok).
    {
        let gate = Arc::new(Notify::new());
        let wave1_entered = Arc::new(Notify::new());
        let g_hook = Arc::clone(&gate);
        let e_hook = Arc::clone(&wave1_entered);
        let hook: TestDurabilityHook = Arc::new(move |rev| {
            let g = Arc::clone(&g_hook);
            let e = Arc::clone(&e_hook);
            Box::pin(async move {
                if rev == 1 {
                    e.notify_one();
                    g.notified().await;
                    return Err("injected wal failure".to_string());
                }
                Ok(())
            })
        });

        let db = Db::builder("defer_fail", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let store = Arc::new(
            PartitionStore::from_db_with_test_hook(db, test_range(), 4, hook)
                .await
                .unwrap(),
        );

        let req1_id = Uuid::new_v4();
        let s1 = Arc::clone(&store);
        let w1 =
            tokio::spawn(async move {
                s1.write_batch(
                    req1_id,
                    &[Mutation::put(test_key("k1"), Bytes::from_static(b"v1"))
                        .when(Condition::Absent)],
                )
                .await
            });
        wave1_entered.notified().await;

        let s2 = Arc::clone(&store);
        let w_conflict =
            tokio::spawn(async move {
                s2.write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(test_key("k1"), Bytes::from_static(b"v2"))
                        .when(Condition::Absent)],
                )
                .await
            });
        let s3 = Arc::clone(&store);
        let w_mismatch = tokio::spawn(async move {
            s3.write_batch(
                req1_id,
                &[Mutation::put(test_key("k1"), Bytes::from_static(b"other"))],
            )
            .await
        });
        let s4 = Arc::clone(&store);
        let w2 = tokio::spawn(async move {
            s4.write_batch(
                Uuid::new_v4(),
                &[Mutation::put(test_key("k2"), Bytes::from_static(b"v2"))],
            )
            .await
        });

        tokio::time::sleep(Duration::from_millis(40)).await;
        gate.notify_one();

        assert!(matches!(w1.await.unwrap(), Err(Error::Storage { .. })));
        assert!(matches!(
            w_conflict.await.unwrap(),
            Err(Error::Storage { .. })
        ));
        assert!(matches!(
            w_mismatch.await.unwrap(),
            Err(Error::Storage { .. })
        ));
        assert!(matches!(w2.await.unwrap(), Err(Error::Storage { .. })));
        assert_eq!(store.revision().await, 0);
        store.close().await.unwrap();
    }
}

#[tokio::test]
async fn fifo_reply_ordering_and_deterministic_close_under_full_pipeline() {
    let release_order = Arc::new(AsyncMutex::new(Vec::<u64>::new()));
    let (release_tx, release_rx) = tokio::sync::watch::channel(false);
    let wave1_entered = Arc::new(Notify::new());

    let e_hook = Arc::clone(&wave1_entered);
    let hook: TestDurabilityHook = Arc::new(move |rev| {
        let mut rx = release_rx.clone();
        let e = Arc::clone(&e_hook);
        Box::pin(async move {
            if rev == 1 {
                e.notify_one();
            }
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            Ok(())
        })
    });

    let db = Db::builder("fifo_close", Arc::new(InMemory::new()))
        .build()
        .await
        .unwrap();
    let store = Arc::new(
        PartitionStore::from_db_with_test_hook(db, test_range(), 4, hook)
            .await
            .unwrap(),
    );

    let mut tasks = Vec::new();
    for i in 0..3u64 {
        let s = Arc::clone(&store);
        let ord = Arc::clone(&release_order);
        tasks.push(tokio::spawn(async move {
            let rev = s
                .write_batch(
                    Uuid::new_v4(),
                    &[Mutation::put(
                        test_key(&format!("f-{i}")),
                        Bytes::from_static(b"x"),
                    )],
                )
                .await
                .unwrap();
            ord.lock().await.push(rev);
            rev
        }));
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    wave1_entered.notified().await;

    // Start close() while waves are actively pipelined; release gate and verify deterministic join.
    let s_close = Arc::clone(&store);
    let close_task = tokio::spawn(async move { s_close.close().await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    let _ = release_tx.send(true);
    timeout(Duration::from_secs(5), close_task)
        .await
        .expect("close must not hang")
        .unwrap()
        .unwrap();

    let mut revs = Vec::new();
    for t in tasks {
        revs.push(t.await.unwrap());
    }
    assert_eq!(revs, vec![1, 2, 3]);
    assert_eq!(*release_order.lock().await, vec![1, 2, 3]);

    // Any write submitted after close returns Closed immediately.
    let post_close = store
        .write_batch(
            Uuid::new_v4(),
            &[Mutation::put(test_key("after"), Bytes::from_static(b"no"))],
        )
        .await;
    assert!(matches!(post_close, Err(Error::Closed { .. })));
}
