use super::*;
use parking_lot::Mutex;
use slatedb::{
    Db, DbReader, DbReaderMode, RowEntry, ValueDeletable, WriteBatch,
    config::{CheckpointOptions, CheckpointScope, CloseOptions, Settings},
    object_store::memory::InMemory,
    wal::{WalEvent, WalFileRange, WalGc, WalReader, WalWriter},
};
use tokio::sync::Notify;

#[derive(Default)]
struct Fake {
    entries: Mutex<Vec<Bytes>>,
    gate: Option<Notify>,
    fail: bool,
}
#[async_trait]
impl Log for Fake {
    async fn tail(&self) -> Result<u64> {
        Ok(self.entries.lock().len() as u64)
    }
    async fn page(&self, start: u64, count: u32) -> Result<Vec<StreamRecord>> {
        Ok(self
            .entries
            .lock()
            .iter()
            .enumerate()
            .skip(start as usize)
            .take(count.min(2) as usize)
            .map(|(i, p)| StreamRecord {
                offset: Offset(i as u64),
                offset_span: 1,
                timestamp_ms: 0,
                payload: p.clone(),
            })
            .collect())
    }
    async fn append(
        &self,
        start: u64,
        _: i16,
        _: i32,
        frames: Vec<Bytes>,
        enqueued: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<()> {
        if let Some(signal) = enqueued {
            let _ = signal.send(());
        }
        if let Some(g) = &self.gate
            && start == 1
        {
            g.notified().await;
        }
        if self.fail && start == 1 {
            return Err(WalError::Fenced);
        }
        let mut e = self.entries.lock();
        if self.gate.is_some() {
            // Model a delayed ACK for the first RPC. Later RPCs can
            // complete first; retain their assigned offsets, not ACK order.
            let end = start as usize + frames.len();
            if e.len() < end {
                e.resize(end, Bytes::new());
            }
            e[start as usize..end].clone_from_slice(&frames);
        } else {
            assert_eq!(e.len() as u64, start);
            e.extend(frames);
        }
        Ok(())
    }
    async fn trim_offset(&self) -> Result<u64> {
        Ok(0)
    }
}
fn fixture(fake: Fake) -> (LakeWal, Arc<Fake>) {
    let config = Config::new("tests", 7);
    let log = Arc::new(fake);
    log.entries.lock().push(codec::header(&config, 1));
    (
        LakeWal {
            log: log.clone(),
            config,
            id: StreamId(1),
        },
        log,
    )
}
fn row(seq: u64) -> RowEntry {
    RowEntry {
        key: "key".into(),
        value: ValueDeletable::Value(Bytes::new()),
        seq,
        create_ts: Some(-42),
        expire_ts: None,
    }
}

#[test]
fn journal_default_and_explicit_volatile() {
    let mut c = Config::new("test", 5);
    assert_eq!(c.replication_factor, 3);
    assert!(c.storage_class.uses_journal());
    for class in [StorageClass::Memory, StorageClass::S3] {
        c.storage_class = class;
        c.allow_volatile = false;
        assert!(c.validate().is_err());
        c.allow_volatile = true;
        c.validate().unwrap();
    }
    c.replication_factor = 0;
    assert!(c.validate().is_err());
}
#[test]
fn complete_batch_or_error() {
    let mut rows = vec![row(9); 3];
    rows[1].value = ValueDeletable::Merge("add".into());
    rows[2].value = ValueDeletable::Tombstone;
    rows[2].expire_ts = Some(i64::MAX);
    let b = codec::encode(7, 1, 3, &rows).unwrap();
    assert_eq!(codec::decode(b.clone(), 7, 3).unwrap().rows, rows);
    for n in 0..b.len() {
        assert!(codec::decode(b.slice(..n), 7, 3).is_err());
    }
    assert!(codec::decode(b.clone(), 8, 3).is_err());
    assert!(codec::decode(b.clone(), 7, 4).is_err());
    let mut corrupt = b.to_vec();
    corrupt[53] ^= 1;
    assert!(codec::decode(corrupt.into(), 7, 3).is_err());
    rows[2].seq = 10;
    assert!(codec::encode(7, 1, 3, &rows).is_err());
    rows[0].key = vec![0; codec::MAX_FRAME].into();
    assert!(codec::encode(7, 1, 3, &rows[..1]).is_err());
}
#[tokio::test]
async fn ack_gates_observer_and_flush() {
    let (wal, log) = fixture(Fake {
        gate: Some(Notify::new()),
        ..Default::default()
    });
    let mut writer = writer::Writer::new(wal, 1, 0, 0);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    writer
        .observer()
        .subscribe(Arc::new(move |e| tx.send(e).unwrap()))
        .unwrap();
    writer.append(&[row(4)]).await.unwrap();
    let mut barrier = writer.flush().await.unwrap();
    assert_eq!(barrier.wal_id, 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut barrier.completion)
            .await
            .is_err()
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(writer.status().unwrap().last_flushed_wal_id, 0);
    log.gate.as_ref().unwrap().notify_one();
    barrier.completion.await.unwrap();
    assert!(matches!(rx.recv().await,Some(WalEvent::WalFlushed(s)) if s.last_flushed_seq==Some(4)));
    writer.close().await.unwrap();
    assert!(matches!(rx.recv().await, Some(WalEvent::WalClosed(_))));
}

#[tokio::test]
async fn failed_rpc_does_not_advance() {
    let (wal, _) = fixture(Fake {
        fail: true,
        ..Default::default()
    });
    let mut writer = writer::Writer::new(wal, 1, 0, 0);
    writer.append(&[row(1)]).await.unwrap();
    assert!(matches!(
        writer.flush().await.unwrap().completion.await,
        Err(WalError::Fenced)
    ));
    assert_eq!(writer.status().unwrap_err().last_flushed_wal_id, 0);
    assert!(writer.close().await.is_err());
}
#[tokio::test]
async fn fixed_boundary_and_gap_detection() {
    let (wal, log) = fixture(Fake::default());
    for id in 1..=5 {
        log.entries
            .lock()
            .push(codec::encode(7, 1, id, &[row(id * 2)]).unwrap());
    }
    let mut cursor = wal.iterator((2..5).into()).await.unwrap();
    for i in 2..5 {
        let r = cursor.next().await.unwrap().unwrap();
        assert_eq!(r.last_consumed_wal_file_id, i);
        assert_eq!(r.rows[0].seq, i * 2);
    }
    assert!(cursor.next().await.unwrap().is_none());
    log.entries.lock().remove(2);
    let mut bad = wal.iterator((2..4).into()).await.unwrap();
    assert!(bad.next().await.is_err());
    assert!(wal.iterator((1..6).into()).await.is_err());
}
#[tokio::test]
async fn checkpoint_keeps_old_wal_and_reopen_keeps_new_state() {
    let (wal, log) = fixture(Fake::default());
    let store = Arc::new(InMemory::new());
    let open = || {
        Db::builder("test", store.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                flush_interval: None,
                ..Settings::default()
            })
            .with_wal_writer(Box::new(wal.clone()))
            .build()
    };
    let db = open().await.unwrap();
    let mut batch = WriteBatch::new();
    batch.put(b"a", b"old");
    batch.put(b"b", b"paired");
    db.write(batch)
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    let cp = db
        .create_checkpoint(CheckpointScope::Durable, &CheckpointOptions::default())
        .await
        .unwrap();
    db.put(b"a", b"latest")
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    db.delete(b"b")
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    let ranges: Vec<WalFileRange> = vec![(1..3).into(), (4..).into()];
    let before = log.entries.lock().len();
    assert_eq!(unreferenced_through(&ranges, 10), 0);
    wal.collect(ranges, Duration::ZERO, false).await.unwrap();
    assert_eq!(log.entries.lock().len(), before);
    db.close_with_options(CloseOptions::default().with_flush_type(None))
        .await
        .unwrap();
    let reader = DbReader::builder("test", store.clone())
        .with_reader_mode(DbReaderMode::Checkpoint(cp.id))
        .with_wal_reader(Arc::new(wal.clone()))
        .build()
        .await
        .unwrap();
    assert_eq!(reader.get(b"a").await.unwrap().unwrap(), "old");
    assert_eq!(reader.get(b"b").await.unwrap().unwrap(), "paired");
    reader.close().await.unwrap();
    let db = open().await.unwrap();
    assert_eq!(db.get(b"a").await.unwrap().unwrap(), "latest");
    assert!(db.get(b"b").await.unwrap().is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn grouped_prefix_survives_close_and_cancelled_barrier() {
    let (wal, log) = fixture(Fake::default());
    let mut w = writer::Writer::new(wal.clone(), 1, 0, 0);
    let mut barriers = vec![];
    for i in 1..=23 {
        w.append(&[row(i * 3)]).await.unwrap();
        let flush = w.flush().await.unwrap();
        assert_eq!(flush.wal_id, i);
        if i % 2 == 0 {
            barriers.push(flush.completion);
        }
    }
    w.close().await.unwrap();
    for b in barriers {
        b.await.unwrap();
    }
    assert_eq!(log.tail().await.unwrap(), 24);
    let mut cursor = wal.iterator((1..24).into()).await.unwrap();
    for i in 1..=23 {
        assert_eq!(cursor.next().await.unwrap().unwrap().rows, vec![row(i * 3)]);
    }
    assert!(cursor.next().await.unwrap().is_none());
}

#[tokio::test]
async fn changed_binding_and_missing_checkpoint_fail_closed() {
    let (mut wal, _) = fixture(Fake::default());
    wal.verify().await.unwrap();
    assert!(
        wal.collect(vec![(1..4).into()], Duration::ZERO, true)
            .await
            .is_err()
    );
    wal.config.replication_factor = 2;
    assert!(wal.verify().await.is_err());
    wal.config.replication_factor = 3;
    wal.config.generation += 1;
    assert!(wal.verify().await.is_err());
}

#[tokio::test]
async fn pipeline_holds_credits_and_durability_behind_first_ack() {
    for fail in [false, true] {
        let (mut wal, log) = fixture(Fake {
            gate: Some(Notify::new()),
            fail,
            ..Default::default()
        });
        wal.config.max_in_flight = 5;
        let mut writer = writer::Writer::new(wal, 1, 0, 0);
        // Queue one at a time so the first five entries occupy five RPCs.
        for i in 1..=5 {
            writer.append(&[row(i)]).await.unwrap();
            tokio::task::yield_now().await;
            if i > 1 {
                tokio::time::timeout(Duration::from_secs(1), async {
                    while log.tail().await.unwrap() != i + 1 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("later RPC must complete before the first ACK");
            }
        }
        writer.append(&[row(6)]).await.unwrap();
        let mut flush = writer.flush().await.unwrap().completion;
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut flush)
                .await
                .is_err()
        );
        assert_eq!(writer.status().unwrap().last_flushed_wal_id, 0);
        assert_eq!(
            log.tail().await.unwrap(),
            6,
            "sixth entry must not evict the first"
        );
        log.gate.as_ref().unwrap().notify_one();
        let result = tokio::time::timeout(Duration::from_secs(1), flush)
            .await
            .unwrap();
        if fail {
            assert!(matches!(result, Err(WalError::Fenced)));
            assert_eq!(writer.status().unwrap_err().last_flushed_wal_id, 0);
            assert_eq!(log.tail().await.unwrap(), 6);
            assert!(writer.close().await.is_err());
        } else {
            result.unwrap();
            assert_eq!(writer.status().unwrap().last_flushed_seq, Some(6));
            writer.close().await.unwrap();
        }
    }
}

#[test]
fn reject_invalid_pipeline_limits() {
    let mut config = Config::new("pipeline", 123);
    for n in [0, 6] {
        config.max_in_flight = n;
        assert!(config.validate().is_err());
    }
}
