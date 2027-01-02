use super::*;
use parking_lot::Mutex;
use slatedb::{
    Db, DbReader, DbReaderMode, RowEntry, ValueDeletable, WriteBatch,
    config::{CheckpointOptions, CheckpointScope, CloseOptions, Settings},
    object_store::memory::InMemory,
    wal::{WalEvent, WalFileRange, WalGc, WalReader, WalWriter},
};
use tokio::sync::Notify;

#[tokio::test(start_paused = true)]
async fn idle_record_serializes_with_data_and_flush_without_advancing_user_seq() {
    let (mut wal, log) = fixture(Fake {
        gate: Some(Notify::new()),
        ..Default::default()
    });
    wal.config.producer_keepalive = Duration::from_secs(1);
    let mut writer = writer::Writer::new(wal.clone(), 3, 3, 0, 0);
    tokio::time::timeout(Duration::from_secs(2), log.started.notified())
        .await
        .unwrap();
    let heartbeat = writer.flush().await.unwrap();
    assert_eq!(heartbeat.wal_id, 1);
    assert_eq!(writer.status().unwrap().last_flushed_seq, None);
    writer.append(&[row(7)]).await.unwrap();
    let data = writer.flush().await.unwrap();
    assert_eq!(data.wal_id, 2);
    tokio::time::advance(Duration::from_secs(4)).await;
    assert_eq!(log.attempts.lock().len(), 1);
    log.gate.as_ref().unwrap().notify_one();
    heartbeat.completion.await.unwrap();
    data.completion.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let status = writer.status().unwrap();
    assert_eq!(status.last_flushed_wal_id, 3);
    assert_eq!(status.last_flushed_seq, Some(7));
    writer.close().await.unwrap();
    tokio::time::advance(Duration::from_secs(4)).await;
    let attempts: Vec<_> = log
        .attempts
        .lock()
        .iter()
        .map(|a| (a.0, a.1, a.2))
        .collect();
    assert_eq!(attempts, [(1, 3, 1), (2, 3, 2), (3, 3, 3)]);
    let mut replay = wal.iterator((1..4).into()).await.unwrap();
    assert!(replay.next().await.unwrap().unwrap().rows.is_empty());
    assert_eq!(replay.next().await.unwrap().unwrap().rows, [row(7)]);
    assert!(replay.next().await.unwrap().unwrap().rows.is_empty());
}

#[derive(Default)]
struct Fake {
    entries: Mutex<Vec<Bytes>>,
    trim_floor: std::sync::atomic::AtomicU64,
    gate: Option<Notify>,
    enqueue_third: Option<Notify>,
    gate_third: Option<Notify>,
    fail: bool,
    drop_signal: bool,
    race_fence: bool,
    reject_second: bool,
    stale_primary_tail: Option<u64>,
    attempts: Mutex<Vec<Attempt>>,
    started: Notify,
}
type Attempt = (u64, i16, i32, Vec<Bytes>);

#[tokio::test]
async fn racing_fence_replays_intervening_append_and_survives_reopen() {
    let (wal, log) = fixture(Fake {
        race_fence: true,
        ..Default::default()
    });
    let store = Arc::new(InMemory::new());
    let open = || {
        Db::builder("race", store.clone())
            .with_settings(Settings {
                compactor_options: None,
                garbage_collector_options: None,
                ..Default::default()
            })
            .with_wal_writer(Box::new(wal.clone()))
            .build()
    };
    let first = open().await.unwrap();
    first
        .close_with_options(CloseOptions::default().with_flush_type(None))
        .await
        .unwrap();
    let second = open().await.unwrap();
    assert_eq!(second.get(b"key").await.unwrap().unwrap(), "prior");
    second
        .put(b"later", b"after")
        .await
        .unwrap()
        .await_durable()
        .await
        .unwrap();
    assert_eq!(log.tail().await.unwrap(), 5); // header, fence, old data, fence, new data
    second
        .close_with_options(CloseOptions::default().with_flush_type(None))
        .await
        .unwrap();
    let third = open().await.unwrap();
    assert_eq!(third.get(b"key").await.unwrap().unwrap(), "prior");
    assert_eq!(third.get(b"later").await.unwrap().unwrap(), "after");
    third.close().await.unwrap();
}

#[test]
fn legacy_fence_accepts_stale_prediction_only_for_empty_frames() {
    let mut legacy = codec::fence(7, 2).to_vec();
    legacy[28..36].copy_from_slice(&10u64.to_be_bytes());
    let checksum = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, &legacy[..48]) as u32;
    legacy[48..].copy_from_slice(&checksum.to_be_bytes());
    let bytes = Bytes::from(legacy);
    assert!(codec::decode(bytes.clone(), 7, 11).unwrap().rows.is_empty());
    assert!(codec::decode(bytes, 7, 9).is_err());
    assert!(codec::decode(codec::encode(7, 2, 10, &[row(1)]).unwrap(), 7, 11).is_err());
}

#[test]
fn cold_read_limit_uses_sealed_end_not_replica_progress() {
    assert_eq!(
        read_limit(ExtentState::Mutable, 80, Offset(40)).unwrap(),
        40
    );
    for state in [ExtentState::Immutable, ExtentState::Flushed] {
        assert_eq!(read_limit(state, 80, Offset(40)).unwrap(), 80);
        assert_eq!(read_limit(state, 80, Offset(120)).unwrap(), 80);
    }
}

#[tokio::test]
async fn gc_validates_latest_manifest_even_without_checkpoints() {
    use std::ops::Bound::*;
    let (wal, _) = fixture(Fake::default());
    wal.collect(vec![(0..).into()], Duration::ZERO, true)
        .await
        .unwrap();
    for start in [Included(1), Excluded(1)] {
        let result = wal
            .collect(vec![WalFileRange(start, Unbounded)], Duration::ZERO, false)
            .await;
        assert!(matches!(result, Err(WalError::WalTruncated(1))));
    }
}

#[tokio::test]
async fn dropped_signal_drains_then_resumes_and_retry_waits_for_predecessor() {
    for drop_signal in [true, false] {
        let (mut wal, log) = fixture(Fake {
            drop_signal,
            reject_second: !drop_signal,
            gate: Some(Notify::new()),
            ..Default::default()
        });
        wal.config.max_in_flight = 5;
        let mut writer = writer::Writer::new(wal, 1, 1, 0, 0);
        writer.append(&[row(1)]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), log.started.notified())
            .await
            .unwrap();
        writer.append(&[row(2)]).await.unwrap();
        let mut barrier = writer.flush().await.unwrap().completion;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut barrier)
                .await
                .is_err()
        );
        assert_eq!(log.attempts.lock().len(), if drop_signal { 1 } else { 2 });
        log.gate.as_ref().unwrap().notify_one();
        tokio::time::timeout(Duration::from_secs(1), barrier)
            .await
            .unwrap()
            .unwrap();
        writer.close().await.unwrap();
        let calls = log.attempts.lock();
        if drop_signal {
            assert_eq!(calls.len(), 2);
        } else {
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[1], calls[2]);
        }
    }
}
#[async_trait]
impl Log for Fake {
    async fn tail(&self) -> Result<u64> {
        Ok(self.entries.lock().len() as u64)
    }
    async fn poll_tail(&self, primary: &mut Option<String>) -> Result<u64> {
        if let Some(stale) = self.stale_primary_tail {
            return match primary.as_deref() {
                None if self.attempts.lock().is_empty() => {
                    self.attempts.lock().push((0, 0, 0, vec![]));
                    *primary = Some("stale".into());
                    Ok(stale)
                }
                Some("stale") => Ok(stale),
                _ => {
                    *primary = Some("fresh".into());
                    self.tail().await
                }
            };
        }
        self.tail().await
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
        epoch: i16,
        sequence: i32,
        frames: Vec<Bytes>,
        enqueued: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<u64> {
        let attempt = {
            let mut attempts = self.attempts.lock();
            attempts.push((start, epoch, sequence, frames.clone()));
            attempts.len()
        };
        self.started.notify_one();
        if let Some(g) = &self.enqueue_third
            && start == 3
        {
            g.notified().await;
        }
        if let Some(signal) = enqueued
            && !self.drop_signal
        {
            let _ = signal.send(());
        }
        if self.reject_second && attempt == 2 {
            return Err(unavailable(
                common::errors::OutOfOrderSequenceSnafu {
                    stream_id: StreamId(1),
                    trim_offset: 0u64,
                    message: "reordered retry".to_string(),
                }
                .build(),
            ));
        }
        if let Some(g) = &self.gate
            && start == 1
        {
            g.notified().await;
        }
        if let Some(g) = &self.gate_third
            && start == 3
        {
            g.notified().await;
        }
        if self.fail && start == 1 {
            return Err(WalError::Fenced);
        }
        let mut e = self.entries.lock();
        if self.race_fence && epoch == 2 && sequence == 0 {
            assert_eq!(e.len() as u64, start);
            let mut prior = row(1);
            prior.value = ValueDeletable::Value("prior".into());
            e.push(codec::encode(7, 1, start, &[prior])?);
            e.extend(frames);
            return Ok(start + 1);
        }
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
        Ok(start)
    }
    async fn trim_offset(&self) -> Result<u64> {
        Ok(self.trim_floor.load(std::sync::atomic::Ordering::Relaxed))
    }
}
fn fixture(fake: Fake) -> (LakeWal, Arc<Fake>) {
    let config = Config::new("tests", 7);
    let log = Arc::new(fake);
    log.entries.lock().push(codec::header(&config, 1));
    (
        LakeWal {
            recovery_floor: 0,
            writer_token: 0,
            sealed_end: None,
            write_gate: None,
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
    let mut writer = writer::Writer::new(wal, 1, 1, 0, 0);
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
    assert!(
        matches!(rx.recv().await, Some(WalEvent::WalFlushed(s)) if s.last_flushed_seq == Some(4))
    );
    writer.close().await.unwrap();
    assert!(matches!(rx.recv().await, Some(WalEvent::WalClosed(_))));
    assert!(matches!(writer.flush().await, Err(WalError::Closed)));
}

#[tokio::test]
async fn failed_rpc_does_not_advance() {
    let (wal, _) = fixture(Fake {
        fail: true,
        ..Default::default()
    });
    let mut writer = writer::Writer::new(wal, 1, 1, 0, 0);
    writer.append(&[row(1)]).await.unwrap();
    assert!(matches!(
        writer.flush().await.unwrap().completion.await,
        Err(WalError::Fenced)
    ));
    assert_eq!(writer.status().unwrap_err().last_flushed_wal_id, 0);
    assert!(matches!(writer.flush().await, Err(WalError::Fenced)));
    assert!(matches!(
        writer.append(&[row(2)]).await,
        Err(WalError::Fenced)
    ));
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
    let mut w = writer::Writer::new(wal.clone(), 1, 1, 0, 0);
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
async fn trimmed_flushed_prefix_reopens_and_unflushed_truncation_fails_closed() {
    use slatedb::config::{FlushOptions, FlushType};

    let (wal, log) = fixture(Fake::default());
    let store = Arc::new(InMemory::new());
    let open = || {
        Db::builder("trim-test", store.clone())
            .with_settings(Settings {
                garbage_collector_options: None,
                flush_interval: None,
                ..Settings::default()
            })
            .with_wal_writer(Box::new(wal.clone()))
            .build()
    };

    // 1. Write 2 keys and eagerly flush memtable to L0 SST so replay_after_wal_id advances!
    let db = open().await.unwrap();
    db.put(b"k1", b"v1").await.unwrap();
    db.put(b"k2", b"v2").await.unwrap();
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await
    .unwrap();
    let flushed_tail = log.tail().await.unwrap();
    // Write k3 AFTER flush and drop `db` without graceful close (crash before L0 publication of k3).
    db.put(b"k3", b"v3").await.unwrap();
    let crash_tail = log.tail().await.unwrap();
    assert!(crash_tail > flushed_tail);
    drop(db);

    // 2. If age-based retention trims PAST the flushed boundary into unflushed k3, reopen MUST
    //    fail closed with WalTruncated instead of silently losing k3!
    log.trim_floor
        .store(crash_tail, std::sync::atomic::Ordering::Relaxed);
    assert!(open().await.is_err());

    // 3. Trimming ONLY the already-flushed prefix (including offset 0 header!) up to `flushed_tail`
    //    lets reopen recover k1/k2 from L0 SSTs and replay k3 from `replay_after_wal_id + 1`!
    log.trim_floor
        .store(flushed_tail, std::sync::atomic::Ordering::Relaxed);
    assert!(wal.iterator((1..flushed_tail).into()).await.is_err());
    assert!(
        wal.collect(vec![(1..flushed_tail).into()], Duration::ZERO, true)
            .await
            .is_err()
    );

    let db = open().await.unwrap();
    assert_eq!(db.get(b"k1").await.unwrap().as_deref(), Some(&b"v1"[..]));
    assert_eq!(db.get(b"k2").await.unwrap().as_deref(), Some(&b"v2"[..]));
    assert_eq!(db.get(b"k3").await.unwrap().as_deref(), Some(&b"v3"[..]));
    db.put(b"k4", b"v4").await.unwrap();
    db.close().await.unwrap();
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
        let mut writer = writer::Writer::new(wal, 1, 1, 0, 0);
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

#[tokio::test(start_paused = true)]
async fn live_tailer_refreshes_stale_primary_route_after_idle_polls() {
    let (wal, log) = fixture(Fake {
        stale_primary_tail: Some(1),
        ..Default::default()
    });
    log.entries
        .lock()
        .push(codec::encode(7, 1, 1, &[row(1)]).unwrap());
    let mut cursor = wal.iterator((1..).into()).await.unwrap();
    let item = tokio::time::timeout(Duration::from_secs(5), cursor.next())
        .await
        .expect("tailer must refresh stale route")
        .unwrap()
        .unwrap();
    assert_eq!(item.last_consumed_wal_file_id, 1);
    assert_eq!(item.rows, vec![row(1)]);
}

#[tokio::test(start_paused = true)]
async fn sequence_rejection_drains_remaining_pipeline_before_sending_next() {
    check_retry_drain(false).await;
}

#[tokio::test(start_paused = true)]
async fn late_enqueue_does_not_cancel_retry_drain() {
    check_retry_drain(true).await;
}

async fn check_retry_drain(delay_enqueue: bool) {
    let (mut wal, log) = fixture(Fake {
        gate: Some(Notify::new()),
        enqueue_third: delay_enqueue.then(Notify::new),
        gate_third: Some(Notify::new()),
        reject_second: true,
        ..Default::default()
    });
    wal.config.max_in_flight = 3;
    let mut writer = writer::Writer::new(wal, 1, 1, 0, 0);
    for i in 1..=3 {
        writer.append(&[row(i)]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), log.started.notified())
            .await
            .unwrap();
    }
    // Pipeline is full (3/3), so R4 queues in rx behind R1..R3.
    writer.append(&[row(4)]).await.unwrap();
    let mut barrier = writer.flush().await.unwrap().completion;
    // Release R1 so R2 retries and retires while R3 stays in flight.
    log.gate.as_ref().unwrap().notify_one();
    tokio::time::timeout(Duration::from_secs(1), async {
        while writer.status().unwrap().last_flushed_wal_id < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    // Release only the enqueue signal after R2 retires. R3 still lacks an ACK.
    if let Some(enqueue) = &log.enqueue_third {
        enqueue.notify_one();
    }
    // With paused time the timer fires only once runnable tasks have yielded.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        !log.attempts.lock().iter().any(|a| a.0 == 4),
        "must not dispatch R4 while R3 is still draining"
    );
    log.gate_third.as_ref().unwrap().notify_one();
    tokio::time::timeout(Duration::from_secs(1), &mut barrier)
        .await
        .unwrap()
        .unwrap();
    writer.close().await.unwrap();
    assert_eq!(log.tail().await.unwrap(), 5);
}

#[test]
fn reject_invalid_pipeline_limits() {
    let mut config = Config::new("pipeline", 123);
    for n in [0, 6] {
        config.max_in_flight = n;
        assert!(config.validate().is_err());
    }
    config.max_in_flight = 1;
    config.producer_keepalive = Duration::ZERO;
    assert!(config.validate().is_err());
    config.producer_keepalive = Duration::from_millis(1);
    config.validate().unwrap();
}

#[tokio::test]
async fn recovery_rejects_tail_below_sealed_boundary_before_append() {
    let (wal, log) = fixture(Fake::default());
    let result = Db::builder("floor", Arc::new(InMemory::new()))
        .with_wal_writer(Box::new(wal.with_recovery_floor(2)))
        .build()
        .await;
    assert!(result.is_err());
    assert_eq!(log.tail().await.unwrap(), 1);
}
