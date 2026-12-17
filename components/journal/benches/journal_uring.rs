//! Standalone closed-loop high-QD `io_uring` ring-buffer journal benchmark.
//!
//! Each producer stream keeps up to `BENCH_PIPELINE` durable appends in flight
//! waiting for `CompletionSink::on_stream_durable` (matching real `ExtentNode`
//! client ACK semantics).
//!
//! Run with:
//! ```sh
//! JOURNAL_BENCH_PATH=/data/tmp/journal-bench.ring \
//!   cargo bench -p journal --bench journal_uring
//! ```

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::types::{EntrySequence, Epoch, ExtentId, StreamId};
use journal::{CompletionSink, JournalConfig, JournalEngine, JournalRecord};

struct StreamWaiter {
    durable: AtomicU64,
    lock: Mutex<()>,
    cv: Condvar,
}

impl StreamWaiter {
    fn new() -> Self {
        Self {
            durable: AtomicU64::new(0),
            lock: Mutex::new(()),
            cv: Condvar::new(),
        }
    }

    fn advance(&self, max_off: u64) {
        let prev = self.durable.fetch_max(max_off, Ordering::Release);
        if max_off > prev {
            let _g = self.lock.lock().unwrap();
            self.cv.notify_all();
        }
    }

    fn wait_for(&self, target: u64) {
        if self.durable.load(Ordering::Acquire) >= target {
            return;
        }
        let mut g = self.lock.lock().unwrap();
        while self.durable.load(Ordering::Acquire) < target {
            g = self.cv.wait(g).unwrap();
        }
    }
}

struct BenchSink {
    waiters: Vec<StreamWaiter>,
}

impl CompletionSink for BenchSink {
    fn on_stream_durable(
        &self,
        stream_id: StreamId,
        _epoch: Epoch,
        _extent_id: ExtentId,
        max_offset: u64,
    ) {
        if let Some(w) = self.waiters.get((stream_id.0 as usize).saturating_sub(1)) {
            w.advance(max_offset);
        }
    }

    fn on_fatal_io_error(&self, message: &str) {
        panic!("fatal journal I/O error: {message}");
    }
}

fn main() {
    let path = std::env::var("JOURNAL_BENCH_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/data/tmp/journal-uring-bench.ring"));
    let payload_bytes: usize = std::env::var("BENCH_PAYLOAD_BYTES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4096);
    let duration_secs: u64 = std::env::var("BENCH_DURATION_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5);
    let producers: usize = std::env::var("BENCH_PRODUCERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(64);
    let pipeline: u64 = std::env::var("BENCH_PIPELINE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);

    let _ = std::fs::remove_file(&path);
    let cfg = JournalConfig {
        path: path.clone(),
        size_bytes: 512 * 1024 * 1024, // 512 MiB ring
        io_depth: 64,
        max_batch_bytes: 512 * 1024,
        direct_io: true,
        ..JournalConfig::default()
    };

    let sink = Arc::new(BenchSink {
        waiters: (0..producers).map(|_| StreamWaiter::new()).collect(),
    });
    let (engine, _) = JournalEngine::open_and_replay(cfg, Arc::clone(&sink))
        .expect("open journal engine for bench");
    let engine = Arc::new(engine);
    let payload = Bytes::from(vec![0xABu8; 16 + payload_bytes]);

    let start = Instant::now();
    let deadline = start + Duration::from_secs(duration_secs);
    let acked_records = Arc::new(AtomicU64::new(0));

    let mut handles = Vec::with_capacity(producers);
    for tid in 0..producers {
        let eng = Arc::clone(&engine);
        let s = Arc::clone(&sink);
        let p = payload.clone();
        let acked = Arc::clone(&acked_records);
        handles.push(std::thread::spawn(move || {
            let sid = StreamId((tid + 1) as u32);
            let mut off = 1u64;
            let mut eid = 1u32;
            while Instant::now() < deadline {
                let rec = JournalRecord::AppendEntries {
                    stream_id: sid,
                    epoch: Epoch(1),
                    extent_id: ExtentId(eid),
                    start_offset: off,
                    max_offset: off,
                    start_byte_pos: off * p.len() as u64,
                    entry_count: 1,
                    offset_span: 1,
                    sequences: vec![EntrySequence::NONE],
                    raw_entries: p.clone(),
                };
                if eng.submit(rec).is_ok() {
                    if off >= pipeline {
                        s.waiters[tid].wait_for(off - pipeline + 1);
                    }
                    acked.fetch_add(1, Ordering::Relaxed);
                    off += 1;
                    if off.is_multiple_of(32) {
                        eng.unpin_extent(sid, ExtentId(eid));
                        eid += 1;
                    }
                } else {
                    std::thread::yield_now();
                }
            }
            if off > 1 {
                s.waiters[tid].wait_for(off - 1);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    let ops = acked_records.load(Ordering::Relaxed);
    let batches = engine.stats().batches_total.load(Ordering::Relaxed);
    let bytes = engine.stats().bytes_written_total.load(Ordering::Relaxed);
    eprintln!(
        "journal_uring (producers={producers}, pipe={pipeline}, payload={payload_bytes}B, direct_io={}): {:.0} durable rec/s, {:.2} MB/s on-disk, {:.0} batches/s (avg {:.1} rec/batch, max_sync={}us)",
        engine.is_direct_io(),
        ops as f64 / elapsed,
        (bytes as f64 / (1024.0 * 1024.0)) / elapsed,
        batches as f64 / elapsed,
        ops as f64 / batches.max(1) as f64,
        engine.stats().sync_duration_us_max.load(Ordering::Relaxed),
    );
    engine.shutdown();
    let _ = std::fs::remove_file(&path);
}
