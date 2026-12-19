use std::collections::HashMap;
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::types::{EntrySequence, Epoch, ExtentId, ExtentPolicy, StreamId, TimestampType};

use crate::error::JournalError;
use crate::format::{
    BATCH_HEADER_SIZE, BATCH_MAGIC, BLOCK_SIZE, BatchHeader, JournalRecord, RING_DATA_OFFSET,
    Superblock,
};
use crate::{CompletionSink, JournalConfig, JournalEngine};

#[derive(Default)]
struct RecordingSink {
    durable: Mutex<HashMap<(u32, u32), u64>>,
    fatal_errors: Mutex<Vec<String>>,
    reclaim_requests: Mutex<Vec<(StreamId, ExtentId)>>,
    callbacks: AtomicU64,
}

impl CompletionSink for RecordingSink {
    fn on_stream_durable(
        &self,
        stream_id: StreamId,
        epoch: Epoch,
        _extent_id: ExtentId,
        max_offset: u64,
    ) {
        self.callbacks.fetch_add(1, Ordering::Relaxed);
        let mut map = self.durable.lock().unwrap();
        let entry = map.entry((stream_id.0, epoch.0)).or_insert(0);
        if max_offset > *entry {
            *entry = max_offset;
        }
    }

    fn on_fatal_io_error(&self, message: &str) {
        self.fatal_errors.lock().unwrap().push(message.to_string());
    }

    fn on_reclaim_needed(&self, extents: &[(StreamId, ExtentId)]) {
        self.reclaim_requests
            .lock()
            .unwrap()
            .extend_from_slice(extents);
    }
}

fn make_append(sid: u32, epoch: u32, eid: u32, offset: u64, payload_len: usize) -> JournalRecord {
    JournalRecord::AppendEntries {
        stream_id: StreamId(sid),
        epoch: Epoch(epoch),
        extent_id: ExtentId(eid),
        start_offset: offset,
        max_offset: offset,
        start_byte_pos: offset * (16 + payload_len as u64),
        entry_count: 1,
        offset_span: 1,
        sequences: vec![EntrySequence::NONE],
        raw_entries: Bytes::from(vec![(offset as u8).wrapping_add(0x41); 16 + payload_len]),
    }
}

fn marker(sid: u32) -> JournalRecord {
    JournalRecord::InitExtent {
        stream_id: StreamId(sid),
        epoch: Epoch(1),
        extent_id: ExtentId(1),
        start_offset: 0,
        extent_capacity: 65536,
        replication_factor: 1,
        timestamp_type: TimestampType::LogAppendTime,
        policy: ExtentPolicy::default(),
    }
}

#[test]
fn marker_relocation_waits_for_durability_and_orders_first_append() {
    let mut pins = crate::tracker::ExtentPinTracker::new();
    let mut queue = std::collections::VecDeque::new();
    let init = marker(1);
    pins.record(&init, 0, 4096);
    assert!(!pins.prepare_copy(&mut queue, 8192, 0));
    assert!(pins.prepare_copy(&mut queue, 8192, 8192));
    assert_eq!(queue.pop_front().unwrap().0, init);
    pins.track_submission(&init, 8192, true);
    pins.track_submission(&make_append(1, 1, 1, 0, 8), 12288, false);
    assert!(!pins.commit_copies(8192));
    assert_eq!(pins.reclaimable_tail_lsn(8192), 0);
    assert!(pins.commit_copies(12288));
    assert_eq!(pins.reclaimable_tail_lsn(16384), 8192);
    assert!(!pins.prepare_copy(&mut queue, 16384, 16384));
    // Never relocate past a record if a duplicate marker follows data.
    pins.record(&init, 16384, 20480);
    assert!(!pins.commit_copies(20480));
    assert_eq!(pins.reclaimable_tail_lsn(20480), 8192);
}

#[test]
fn retired_marker_cannot_be_resurrected_by_late_completion() {
    let mut pins = crate::tracker::ExtentPinTracker::new();
    let init = marker(1);
    pins.record(&init, 0, 4096);
    pins.track_submission(&init, 4096, true);
    pins.unpin_stream(StreamId(1), 4096);
    assert!(!pins.commit_copies(8192));
    assert_eq!(pins.reclaimable_tail_lsn(8192), 8192);
}

#[test]
fn marker_survives_repeated_wrap_and_first_append_on_both_engines() {
    for force_portable_engine in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let cfg = JournalConfig {
            path: dir.path().join("idle.ring"),
            size_bytes: 1024 * 1024 + RING_DATA_OFFSET,
            max_batch_bytes: 65536,
            force_portable_engine,
            ..JournalConfig::default()
        };
        let open = || {
            JournalEngine::open_and_replay(cfg.clone(), Arc::new(RecordingSink::default())).unwrap()
        };
        let (engine, _) = open();
        engine.submit(marker(1)).unwrap();
        engine.flush_sync().unwrap();
        for eid in 1..=100 {
            engine.submit(make_append(2, 1, eid, 0, 30000)).unwrap();
            engine.flush_sync().unwrap();
            engine.unpin_extent(StreamId(2), ExtentId(eid));
        }
        assert!(
            engine
                .stats()
                .relocated_markers_total
                .load(Ordering::Relaxed)
                >= 2
        );
        engine.submit(make_append(1, 1, 1, 0, 40)).unwrap();
        engine.flush_sync().unwrap();
        engine.shutdown();
        let (again, batches) = open();
        let records: Vec<_> = batches
            .iter()
            .flat_map(|b| &b.records)
            .filter(|r| r.stream_extent().0 == StreamId(1))
            .collect();
        assert_eq!(records, vec![&marker(1), &make_append(1, 1, 1, 0, 40)]);
        again.shutdown();
    }
}

#[test]
fn format_superblock_and_batch_header_round_trip() {
    // Verify canonical RFC 3720 CRC32C (Castagnoli / iSCSI) check value via crc-fast SIMD.
    assert_eq!(crate::format::crc32c_checksum(b"123456789"), 0xE306_9283);

    let sb = Superblock {
        ring_data_bytes: 16 * 1024 * 1024,
        superblock_seq: 7,
        tail_lsn: 8192,
    };
    let mut blk = vec![0u8; BLOCK_SIZE];
    sb.encode_into(&mut blk);
    assert_eq!(Superblock::decode(&blk), Some(sb));

    // Flip 1 bit -> CRC32C rejects.
    blk[40] ^= 0x01;
    assert_eq!(Superblock::decode(&blk), None);

    let hdr = BatchHeader {
        magic: BATCH_MAGIC,
        batch_lsn: 4096,
        payload_bytes: 128,
        aligned_bytes: 4096,
        record_count: 2,
        payload_crc32c: 0xDEAD_BEEF,
    };
    let mut hbuf = [0u8; BATCH_HEADER_SIZE];
    hdr.encode_into(&mut hbuf);
    assert_eq!(BatchHeader::decode(&hbuf), Some(hdr));
    hbuf[10] ^= 0x80;
    assert_eq!(BatchHeader::decode(&hbuf), None);
}

#[test]
fn high_qd_concurrent_group_commit_and_full_replay() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("journal.ring");
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 8 * 1024 * 1024, // 8 MiB ring
        io_depth: 64,
        max_batch_bytes: 256 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, initial) = JournalEngine::open_and_replay(cfg.clone(), Arc::clone(&sink)).unwrap();
    assert!(initial.is_empty());

    let engine = Arc::new(engine);
    let num_streams = 16u32;
    let records_per_stream = 64u64;

    // Submit InitExtent + concurrent appends from 16 threads simultaneously to drive high QD.
    let mut handles = Vec::new();
    for sid in 1..=num_streams {
        let eng = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            eng.submit(JournalRecord::InitExtent {
                stream_id: StreamId(sid),
                epoch: Epoch(1),
                extent_id: ExtentId(1),
                start_offset: 0,
                extent_capacity: 4 * 1024 * 1024,
                replication_factor: 3,
                timestamp_type: TimestampType::LogAppendTime,
                policy: ExtentPolicy::default(),
            })
            .unwrap();
            for off in 0..records_per_stream {
                eng.submit(make_append(sid, 1, 1, off, 512)).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    engine.flush_sync().unwrap();
    assert!(sink.fatal_errors.lock().unwrap().is_empty());

    {
        let durable = sink.durable.lock().unwrap();
        for sid in 1..=num_streams {
            assert_eq!(
                durable.get(&(sid, 1)).copied(),
                Some(records_per_stream - 1),
                "stream {sid} must be durable through last offset"
            );
        }
    }
    assert!(engine.stats().batches_total.load(Ordering::Relaxed) > 0);
    engine.shutdown();

    // Reopen and verify 100% of records replay cleanly.
    let sink2 = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg, sink2).unwrap();
    let mut replayed_appends = 0usize;
    let mut replayed_inits = 0usize;
    for b in &batches {
        for r in &b.records {
            match r {
                JournalRecord::InitExtent { .. } => replayed_inits += 1,
                JournalRecord::AppendEntries { .. } => replayed_appends += 1,
                JournalRecord::SealExtent { .. } => {}
            }
        }
    }
    assert_eq!(replayed_inits, num_streams as usize);
    assert_eq!(
        replayed_appends,
        (num_streams as usize) * (records_per_stream as usize)
    );
    engine2.shutdown();
}

#[test]
fn ring_wrap_around_tail_reclamation_and_ring_full_backpressure() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wrap.ring");
    // Small 2 MiB ring to exercise multiple wraps and tail reclamation rapidly.
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg.clone(), Arc::clone(&sink)).unwrap();

    // Write 300 x 32 KiB extents (~9.6 MiB > 4x ring size), unpinning each once synced.
    for eid in 1..=300u32 {
        engine
            .submit(make_append(1, 1, eid, eid as u64, 30 * 1024))
            .unwrap();
        engine.flush_sync().unwrap();
        if eid < 295 {
            engine.unpin_extent(StreamId(1), ExtentId(eid));
        }
    }
    engine.flush_sync().unwrap();
    engine.shutdown();

    // Reopen: superblock tail must have advanced so only the unpinned tail extents (>= 295) replay.
    let sink2 = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg.clone(), sink2).unwrap();
    let mut eids: Vec<u32> = batches
        .iter()
        .flat_map(|b| b.records.iter())
        .map(|r| r.stream_extent().1.0)
        .collect();
    eids.sort_unstable();
    eids.dedup();
    for expected in 295..=300u32 {
        assert!(
            eids.contains(&expected),
            "pinned extent {expected} must survive wrap-around replay (got {eids:?})"
        );
    }

    // Now fill the remaining ring WITHOUT unpinning -> must fail closed with RingFull!
    let mut saw_ring_full = false;
    for i in 1000..2000u32 {
        match engine2.submit(make_append(2, 1, i, i as u64, 30 * 1024)) {
            Ok(()) => {
                let _ = engine2.flush_sync();
            }
            Err(JournalError::RingFull { .. }) => {
                saw_ring_full = true;
                break;
            }
            Err(other) => panic!("unexpected error while filling ring: {other}"),
        }
    }
    assert!(
        saw_ring_full,
        "un-reclaimed ring must reject appends with RingFull"
    );
    engine2.shutdown();
}

#[test]
fn torn_write_crc_corruption_truncates_replay_cleanly_at_crash_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("torn.ring");
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg.clone(), sink).unwrap();
    for i in 0..5u64 {
        engine.submit(make_append(1, 1, 1, i, 2048)).unwrap();
        engine.flush_sync().unwrap();
    }
    engine.shutdown();

    // Corrupt a payload byte inside batch #3 (4 KiB per batch -> offset = RING_DATA_OFFSET + 3 * 4096 + 64).
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let corrupt_off = RING_DATA_OFFSET + (3 * BLOCK_SIZE as u64) + 64;
    let mut b = [0u8; 1];
    file.read_exact_at(&mut b, corrupt_off).unwrap();
    b[0] ^= 0xFF;
    file.write_all_at(&b, corrupt_off).unwrap();
    file.sync_all().unwrap();
    drop(file);

    // Replay must recover batches 0, 1, 2 cleanly and stop before torn batch #3.
    let sink2 = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg, sink2).unwrap();
    assert_eq!(batches.len(), 3, "must stop cleanly at corrupted batch #3");
    let offsets: Vec<u64> = batches
        .iter()
        .flat_map(|b| b.records.iter())
        .filter_map(|r| match r {
            JournalRecord::AppendEntries { max_offset, .. } => Some(*max_offset),
            _ => None,
        })
        .collect();
    assert_eq!(offsets, vec![0, 1, 2]);
    engine2.shutdown();
}

#[test]
fn tracker_collect_reclaim_candidates_orders_by_first_lsn_and_respects_cooldown() {
    use std::time::Duration;

    use crate::tracker::ExtentPinTracker;

    let mut tracker = ExtentPinTracker::new();
    // Pin out-of-order by StreamId so ordering must come strictly from `first_lsn`.
    tracker.pin(StreamId(30), ExtentId(1), 8192, 12288);
    tracker.pin(StreamId(10), ExtentId(1), 0, 4096);
    tracker.pin(StreamId(20), ExtentId(1), 4096, 8192);

    let t0 = quanta::Instant::now();
    let cooldown = Duration::from_secs(2);

    // Horizon 6000 covers (10,1) at 0 and (20,1) at 4096, but not (30,1) at 8192.
    let wave1 = tracker.collect_reclaim_candidates(6000, t0, cooldown, 32);
    assert_eq!(
        wave1,
        vec![(StreamId(10), ExtentId(1)), (StreamId(20), ExtentId(1))]
    );

    // Within cooldown: already-notified extents are skipped.
    let wave2 =
        tracker.collect_reclaim_candidates(6000, t0 + Duration::from_millis(500), cooldown, 32);
    assert!(wave2.is_empty());

    // After cooldown expires, max_items caps the returned wave and still orders oldest first.
    let wave3 =
        tracker.collect_reclaim_candidates(16384, t0 + Duration::from_millis(2100), cooldown, 1);
    assert_eq!(wave3, vec![(StreamId(10), ExtentId(1))]);

    // The remaining two entries are still eligible immediately because wave3 only marked (10,1).
    let wave4 =
        tracker.collect_reclaim_candidates(16384, t0 + Duration::from_millis(2100), cooldown, 8);
    assert_eq!(
        wave4,
        vec![(StreamId(20), ExtentId(1)), (StreamId(30), ExtentId(1))]
    );
}

#[test]
fn high_watermark_triggers_reclaim_callback_and_queued_bytes_caps_overqueueing() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reclaim-hwm.ring");
    let cfg = JournalConfig {
        path,
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        reclaim_high_watermark_ratio: 0.80,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg, Arc::clone(&sink)).unwrap();

    // Quiet Stream 1 pins LSN 0 at the very tail of the ring.
    engine.submit(make_append(1, 1, 1, 0, 1024)).unwrap();
    engine.flush_sync().unwrap();
    assert!(sink.reclaim_requests.lock().unwrap().is_empty());

    // Hot Stream 2 fills > 80% of the 2 MiB ring without unpinning (~1.75 MiB in 32 KiB chunks).
    for i in 0..56u64 {
        engine
            .submit(make_append(2, 1, (i + 1) as u32, i, 30 * 1024))
            .unwrap();
        engine.flush_sync().unwrap();
    }

    let reclaimed = sink.reclaim_requests.lock().unwrap().clone();
    assert!(
        !reclaimed.is_empty(),
        "crossing 80% high watermark must invoke CompletionSink::on_reclaim_needed"
    );
    assert_eq!(
        reclaimed[0],
        (StreamId(1), ExtentId(1)),
        "oldest tail-pinning stream must be signaled first"
    );
    assert!(
        engine
            .stats()
            .reclaim_triggers_total
            .load(Ordering::Relaxed)
            >= 1,
        "reclaim_triggers_total counter must increment"
    );

    // Rapidly submit without flush_sync to verify queued_bytes enforces RingFull before over-queueing.
    let mut hit_ring_full = false;
    for i in 100..250u64 {
        if engine.check_writable(30 * 1024).is_err() {
            hit_ring_full = true;
            break;
        }
        match engine.submit(make_append(2, 1, i as u32, i, 30 * 1024)) {
            Ok(()) => {}
            Err(JournalError::RingFull { .. }) => {
                hit_ring_full = true;
                break;
            }
            Err(other) => panic!("unexpected error: {other}"),
        }
    }
    assert!(
        hit_ring_full,
        "queued_bytes accounting in check_writable/submit must cap over-queueing with RingFull"
    );

    engine.shutdown();
}

#[test]
fn persisted_tail_blocks_wrap_overwrite_before_superblock_durable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("persisted-tail.ring");
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg.clone(), Arc::clone(&sink)).unwrap();

    // Write 120 x 32 KiB extents (~3.84 MiB > 1.9x ring), unpinning older extents
    // while keeping the newest 8 extents pinned — WITHOUT calling shutdown() before
    // simulating an abrupt crash read from the on-disk superblock.
    for eid in 1..=120u32 {
        loop {
            match engine.submit(make_append(1, 1, eid, eid as u64, 30 * 1024)) {
                Ok(()) => break,
                Err(JournalError::RingFull { .. }) => {
                    // Triggered while superblock checkpoint is in flight; brief yield lets it land.
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(other) => panic!("unexpected submit error: {other}"),
            }
        }
        engine.flush_sync().unwrap();
        if eid > 8 {
            engine.unpin_extent(StreamId(1), ExtentId(eid - 8));
        }
    }
    engine.flush_sync().unwrap();

    // Simulate crash by scanning directly from the CURRENT on-disk ping-pong superblock
    // BEFORE graceful shutdown writes a final superblock.
    let raw_file = OpenOptions::new().read(true).open(&path).unwrap();
    let sb = crate::replay::load_or_init_superblock(&raw_file, 2 * 1024 * 1024).unwrap();
    let outcome = crate::replay::scan_from_tail(&raw_file, sb, 64 * 1024).unwrap();
    let mut eids: Vec<u32> = outcome
        .batches
        .iter()
        .flat_map(|b| b.records.iter())
        .map(|r| r.stream_extent().1.0)
        .collect();
    eids.sort_unstable();
    eids.dedup();
    for expected in 113..=120u32 {
        assert!(
            eids.contains(&expected),
            "pinned extent {expected} must be visible from persisted superblock without shutdown (got {eids:?})"
        );
    }

    engine.shutdown();
}

#[test]
fn linked_fsync_fallback_without_rwf_dsync_completes_durably_and_replays() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("linked-fsync.ring");
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        force_disable_rwf_dsync: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg.clone(), Arc::clone(&sink)).unwrap();
    for eid in 1..=90u32 {
        loop {
            match engine.submit(make_append(7, 1, eid, eid as u64, 30 * 1024)) {
                Ok(()) => break,
                Err(JournalError::RingFull { .. }) => {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(other) => panic!("unexpected submit error: {other}"),
            }
        }
        engine.flush_sync().unwrap();
        if eid > 5 {
            engine.unpin_extent(StreamId(7), ExtentId(eid - 5));
        }
    }
    engine.flush_sync().unwrap();
    assert!(sink.fatal_errors.lock().unwrap().is_empty());
    assert_eq!(sink.durable.lock().unwrap().get(&(7, 1)).copied(), Some(90));
    engine.shutdown();

    // Reopen and verify tail extents survive wrap + superblock linked-fsync replay.
    let sink2 = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg, sink2).unwrap();
    let eids: Vec<u32> = batches
        .iter()
        .flat_map(|b| b.records.iter())
        .map(|r| r.stream_extent().1.0)
        .collect();
    for expected in 86..=90u32 {
        assert!(
            eids.contains(&expected),
            "extent {expected} must replay cleanly under linked Fsync fallback (got {eids:?})"
        );
    }
    engine2.shutdown();
}

#[test]
fn atomic_reserve_prevents_concurrent_ring_full_race() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("reserve-race.ring");
    let cfg = JournalConfig {
        path,
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 16,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg, sink).unwrap();

    // Fill ring until only ~1 x 32 KiB slot remains.
    let mut next_eid = 1u32;
    while engine.reserve(32 * 1024, 32 * 1024).is_ok() {
        if engine
            .submit(make_append(1, 1, next_eid, next_eid as u64, 30 * 1024))
            .is_err()
        {
            break;
        }
        engine.flush_sync().unwrap();
        next_eid += 1;
        // Stop once room for 2 x 32 KiB is gone but 1 x 32 KiB still fits.
        if engine.reserve(64 * 1024, 32 * 1024).is_err() {
            break;
        }
    }

    // Reserve the last 32 KiB slot: a second concurrent reserve MUST fail with RingFull.
    let res_a = engine
        .reserve(32 * 1024, 32 * 1024)
        .expect("single remaining 32 KiB slot must succeed");
    assert!(
        matches!(
            engine.reserve(32 * 1024, 32 * 1024),
            Err(JournalError::RingFull { .. })
        ),
        "second concurrent reserve must fail closed with RingFull while first holds reservation"
    );

    // Dropping reservation A releases queued_bytes so a subsequent reserve succeeds.
    drop(res_a);
    let res_b = engine
        .reserve(32 * 1024, 32 * 1024)
        .expect("dropping reservation must restore queued_bytes");
    drop(res_b);
    engine.shutdown();
}

#[test]
fn replay_rejects_mismatched_ring_size_and_recovers_larger_than_max_batch() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replay-config.ring");
    let cfg_large = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 8,
        max_batch_bytes: 256 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg_large, sink).unwrap();
    engine.submit(make_append(9, 1, 1, 0, 128 * 1024)).unwrap();
    engine.flush_sync().unwrap();
    engine.shutdown();

    // 1. Mismatched ring size must fail startup with InvalidConfig instead of silently scanning.
    let cfg_wrong_size = JournalConfig {
        path: path.clone(),
        size_bytes: 4 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 8,
        max_batch_bytes: 256 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let sink_wrong = Arc::new(RecordingSink::default());
    assert!(
        matches!(
            JournalEngine::open_and_replay(cfg_wrong_size, sink_wrong),
            Err(JournalError::InvalidConfig { .. })
        ),
        "mismatched superblock ring_data_bytes must fail closed"
    );

    // 2. Lowered max_batch_bytes (64 KiB < 128 KiB on-disk batch) must still replay cleanly.
    let cfg_smaller_batch = JournalConfig {
        path,
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };
    let sink_small = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg_smaller_batch, sink_small).unwrap();
    assert_eq!(
        batches.len(),
        1,
        "replay must dynamically grow read buffer instead of truncating on larger on-disk batch"
    );
    engine2.shutdown();
}

#[test]
fn portable_engine_fallback_wraps_and_replays_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("portable-fallback.ring");
    let cfg = JournalConfig {
        path,
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 8,
        max_batch_bytes: 64 * 1024,
        direct_io: true,
        force_portable_engine: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(RecordingSink::default());
    let (engine, _) = JournalEngine::open_and_replay(cfg.clone(), Arc::clone(&sink)).unwrap();
    for eid in 1..=100u32 {
        loop {
            match engine.submit(make_append(11, 1, eid, eid as u64, 30 * 1024)) {
                Ok(()) => break,
                Err(JournalError::RingFull { .. }) => {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
                Err(other) => panic!("unexpected submit error: {other}"),
            }
        }
        engine.flush_sync().unwrap();
        if eid > 6 {
            engine.unpin_extent(StreamId(11), ExtentId(eid - 6));
        }
    }
    engine.flush_sync().unwrap();
    assert!(sink.fatal_errors.lock().unwrap().is_empty());
    assert_eq!(
        sink.durable.lock().unwrap().get(&(11, 1)).copied(),
        Some(100)
    );
    engine.shutdown();

    let sink2 = Arc::new(RecordingSink::default());
    let (engine2, batches) = JournalEngine::open_and_replay(cfg, sink2).unwrap();
    let eids: Vec<u32> = batches
        .iter()
        .flat_map(|b| b.records.iter())
        .map(|r| r.stream_extent().1.0)
        .collect();
    for expected in 95..=100u32 {
        assert!(
            eids.contains(&expected),
            "portable fallback extent {expected} must survive wrap-around replay (got {eids:?})"
        );
    }
    engine2.shutdown();
}

#[test]
fn oversized_max_batch_bytes_config_and_on_disk_batch_fail_explicitly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oversized-limit.ring");

    // 1. Admission must reject max_batch_bytes above MAX_JOURNAL_BATCH_BYTES.
    let cfg_too_big = JournalConfig {
        path: path.clone(),
        size_bytes: 2 * 1024 * 1024 + RING_DATA_OFFSET,
        io_depth: 4,
        max_batch_bytes: crate::MAX_JOURNAL_BATCH_BYTES + BLOCK_SIZE,
        direct_io: false,
        force_portable_engine: true,
        ..JournalConfig::default()
    };
    let sink = Arc::new(RecordingSink::default());
    assert!(
        matches!(
            JournalEngine::open_and_replay(cfg_too_big, sink),
            Err(JournalError::InvalidConfig { .. })
        ),
        "max_batch_bytes exceeding format ceiling must be rejected upfront"
    );

    // 2. A valid-CRC on-disk header exceeding MAX_JOURNAL_BATCH_BYTES must return
    //    Err(InvalidConfig) during replay rather than silently truncating to 0 batches.
    let ring_data_bytes = 2 * 1024 * 1024u64 + (crate::MAX_JOURNAL_BATCH_BYTES as u64);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .unwrap();
    file.set_len(RING_DATA_OFFSET + ring_data_bytes).unwrap();
    let sb = Superblock {
        ring_data_bytes,
        superblock_seq: 0,
        tail_lsn: 0,
    };
    let mut sb_blk = vec![0u8; BLOCK_SIZE];
    sb.encode_into(&mut sb_blk);
    file.write_all_at(&sb_blk, 0).unwrap();

    let bad_aligned = (crate::MAX_JOURNAL_BATCH_BYTES + BLOCK_SIZE) as u32;
    let hdr = BatchHeader {
        magic: BATCH_MAGIC,
        batch_lsn: 0,
        payload_bytes: 64,
        aligned_bytes: bad_aligned,
        record_count: 1,
        payload_crc32c: 0,
    };
    let mut blk = vec![0u8; BLOCK_SIZE];
    hdr.encode_into(&mut blk[..BATCH_HEADER_SIZE]);
    file.write_all_at(&blk, RING_DATA_OFFSET).unwrap();
    file.sync_all().unwrap();

    let res = crate::replay::scan_from_tail(&file, sb, 64 * 1024);
    assert!(
        matches!(res, Err(JournalError::InvalidConfig { .. })),
        "valid-CRC on-disk batch exceeding MAX_JOURNAL_BATCH_BYTES must fail startup explicitly, got {res:?}"
    );
}
