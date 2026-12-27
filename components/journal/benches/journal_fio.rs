//! Compare the `journal` crate's durable write IOPS against `fio` configured
//! with the same `io_depth` and block size.
//!
//! `fio` runs with `--ioengine=io_uring --direct=1 --fdatasync=1 --rw=write`,
//! `--iodepth=BENCH_IO_DEPTH` and `--bs=BENCH_BLOCK_SIZE`. The journal is
//! configured with matching `io_depth` and `max_batch_bytes = BENCH_BLOCK_SIZE`,
//! so both issue the same-sized `O_DIRECT` + `RWF_DSYNC` writes at the same
//! queue depth. Producers wait for `CompletionSink::on_stream_durable` before
//! submitting more records (closed-loop, matching real `ExtentNode` ACK gating),
//! and the benchmark fails if journal disk IOPS or throughput falls below
//! `BENCH_MIN_FIO_RATIO` of the `fio` baseline.
//!
//! Run a single configuration with:
//! ```sh
//! cargo bench -p journal --bench journal_fio
//! BENCH_IO_DEPTH=32 BENCH_BLOCK_SIZE=65536 BENCH_DURATION_SECS=10 \
//!   cargo bench -p journal --bench journal_fio
//! ```
//!
//! Run the comparison matrix (io-depth 1, 4, 8, 16, 32, 64 x block-size
//! 8 KiB..128 KiB; 1 KiB/4 KiB are skipped because the journal format enforces
//! an 8 KiB minimum `max_batch_bytes`), defaulting to 5 s per cell:
//! ```sh
//! BENCH_MATRIX=1 cargo bench -p journal --bench journal_fio
//! ```
//!
//! Environment: `JOURNAL_BENCH_PATH` (raw block device or preallocated file),
//! `BENCH_FIO_PATH` (baseline file on the same disk), `BENCH_IO_DEPTH`,
//! `BENCH_BLOCK_SIZE`, `BENCH_PAYLOAD_BYTES`, `BENCH_PRODUCERS`,
//! `BENCH_DURATION_SECS`, `BENCH_RING_SIZE_MB`, `BENCH_MIN_FIO_RATIO`,
//! `BENCH_MATRIX`.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::types::{EntrySequence, Epoch, ExtentId, StreamId};
use journal::{
    BATCH_HEADER_SIZE, BLOCK_SIZE, CompletionSink, JournalConfig, JournalEngine, JournalRecord,
};

const MATRIX_IO_DEPTHS: [usize; 6] = [1, 4, 8, 16, 32, 64];
const MATRIX_BLOCK_SIZES: [usize; 5] = [8 * 1024, 16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024];

const fn align_up_4k(n: usize) -> usize {
    (n + (BLOCK_SIZE - 1)) & !(BLOCK_SIZE - 1)
}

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
    durable_records: AtomicU64,
    extent_records: u64,
    engine: OnceLock<Weak<JournalEngine>>,
}

impl CompletionSink for BenchSink {
    fn on_stream_durable(
        &self,
        stream_id: StreamId,
        _epoch: Epoch,
        _extent_id: ExtentId,
        max_offset: u64,
    ) {
        self.durable_records.fetch_add(1, Ordering::Relaxed);
        if let Some(w) = self.waiters.get((stream_id.0 as usize).saturating_sub(1)) {
            w.advance(max_offset);
        }
    }

    fn on_reclaim_needed(&self, extents: &[(StreamId, ExtentId)]) {
        let Some(engine) = self.engine.get().and_then(Weak::upgrade) else {
            return;
        };
        // Mirror `ExtentNode`'s proactive tail reclamation: only unpin an
        // extent once every record in it has been reported durable.
        for &(sid, eid) in extents {
            let Some(w) = self.waiters.get((sid.0 as usize).saturating_sub(1)) else {
                continue;
            };
            if w.durable.load(Ordering::Acquire) >= eid.0 as u64 * self.extent_records {
                engine.unpin_extent(sid, eid);
            }
        }
    }

    fn on_fatal_io_error(&self, message: &str) {
        panic!("fatal journal I/O error: {message}");
    }
}

struct FioResult {
    iops: f64,
    mb_per_sec: f64,
}

fn run_fio_baseline(
    path: &Path,
    block_size: usize,
    io_depth: usize,
    size_bytes: u64,
    duration_secs: u64,
) -> Result<FioResult, String> {
    let output = Command::new("fio")
        .args([
            "--name=journal-fio-baseline",
            "--ioengine=io_uring",
            "--direct=1",
            "--fdatasync=1",
            "--rw=write",
            "--group_reporting",
            "--time_based",
            "--output-format=json",
        ])
        .arg(format!("--filename={}", path.display()))
        .arg(format!("--bs={block_size}"))
        .arg(format!("--iodepth={io_depth}"))
        .arg(format!("--size={size_bytes}"))
        .arg(format!("--runtime={duration_secs}"))
        .arg("--numjobs=1")
        .output()
        .map_err(|e| format!("failed to launch fio (is it installed?): {e}"))?;
    if !output.status.success() {
        return Err(format!(
            "fio failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let json: serde_json::Value =
        serde_json::from_slice(&output.stdout).map_err(|e| format!("invalid fio JSON: {e}"))?;
    let write = &json["jobs"][0]["write"];
    let iops = write["iops"]
        .as_f64()
        .ok_or_else(|| "fio JSON missing write.iops".to_string())?;
    let bw_kib = write["bw"]
        .as_f64()
        .ok_or_else(|| "fio JSON missing write.bw".to_string())?;
    Ok(FioResult {
        iops,
        mb_per_sec: bw_kib / 1024.0,
    })
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn remove_if_regular_file(path: &Path) {
    if path.metadata().is_ok_and(|m| m.is_file()) {
        let _ = std::fs::remove_file(path);
    }
}

struct CaseConfig {
    path: PathBuf,
    fio_path: PathBuf,
    payload_bytes: usize,
    producers: usize,
    ring_size_mb: u64,
    min_ratio: f64,
    duration_secs: u64,
}

struct CaseResult {
    io_depth: usize,
    block_size: usize,
    fio_iops: f64,
    fio_mb_per_sec: f64,
    journal_iops: f64,
    journal_mb_per_sec: f64,
    durable_records: u64,
    submitted_records: u64,
    durable_rec_per_sec: f64,
    iops_ratio: f64,
    mb_ratio: f64,
    passed: bool,
    elapsed: f64,
    direct_io: bool,
}

fn run_case(cfg: &CaseConfig, io_depth: usize, block_size: usize) -> Result<CaseResult, String> {
    let block_size = align_up_4k(block_size);
    let size_bytes = cfg.ring_size_mb * 1024 * 1024;
    let rec_len = JournalRecord::append_entries_encoded_len(cfg.payload_bytes, 1);
    let batch_records = ((block_size - BATCH_HEADER_SIZE) / rec_len).max(1);
    let pipeline = ((io_depth * batch_records) / cfg.producers).max(1) as u64;
    let extent_records = (batch_records * 4).max(128) as u64;

    assert!(
        block_size >= 2 * BLOCK_SIZE,
        "BENCH_BLOCK_SIZE must be at least 8 KiB"
    );
    assert!(
        block_size <= journal::MAX_JOURNAL_BATCH_BYTES,
        "BENCH_BLOCK_SIZE exceeds journal format limit"
    );
    assert!(
        BATCH_HEADER_SIZE + rec_len <= block_size,
        "BENCH_PAYLOAD_BYTES too large for BENCH_BLOCK_SIZE"
    );
    assert!(
        size_bytes >= (io_depth * block_size) as u64 * 2,
        "BENCH_RING_SIZE_MB too small for io_depth * block_size"
    );

    remove_if_regular_file(&cfg.path);
    remove_if_regular_file(&cfg.fio_path);

    let fio = run_fio_baseline(
        &cfg.fio_path,
        block_size,
        io_depth,
        size_bytes,
        cfg.duration_secs,
    )?;

    let journal_cfg = JournalConfig {
        path: cfg.path.clone(),
        size_bytes,
        io_depth,
        max_batch_bytes: block_size,
        direct_io: true,
        reclaim_high_watermark_ratio: 0.80,
        ..JournalConfig::default()
    };
    let sink = Arc::new(BenchSink {
        waiters: (0..cfg.producers).map(|_| StreamWaiter::new()).collect(),
        durable_records: AtomicU64::new(0),
        extent_records,
        engine: OnceLock::new(),
    });
    let (engine, _) = JournalEngine::open_and_replay(journal_cfg, Arc::clone(&sink))
        .map_err(|e| format!("open journal engine: {e}"))?;
    let engine = Arc::new(engine);
    sink.engine.set(Arc::downgrade(&engine)).unwrap();
    let payload = Bytes::from(vec![0xABu8; cfg.payload_bytes]);

    let start = Instant::now();
    let deadline = start + Duration::from_secs(cfg.duration_secs);
    let mut handles = Vec::with_capacity(cfg.producers);
    for tid in 0..cfg.producers {
        let eng = Arc::clone(&engine);
        let s = Arc::clone(&sink);
        let p = payload.clone();
        handles.push(std::thread::spawn(move || {
            let sid = StreamId((tid + 1) as u32);
            let mut off = 1u64;
            while Instant::now() < deadline {
                let eid = ExtentId(((off - 1) / extent_records + 1) as u32);
                let rec = JournalRecord::AppendEntries {
                    stream_id: sid,
                    epoch: Epoch(1),
                    extent_id: eid,
                    start_offset: off,
                    max_offset: off,
                    start_byte_pos: off * p.len() as u64,
                    entry_count: 1,
                    offset_span: 1,
                    sequences: vec![EntrySequence::NONE],
                    raw_entries: p.clone(),
                };
                match eng.submit(rec) {
                    Ok(()) => {
                        if off >= pipeline {
                            s.waiters[tid].wait_for(off - pipeline + 1);
                        }
                        off += 1;
                    }
                    Err(journal::JournalError::RingFull { .. })
                    | Err(journal::JournalError::ReactorClosed { .. }) => {
                        std::thread::yield_now();
                    }
                    Err(e) => panic!("unexpected journal submit error: {e}"),
                }
            }
            if off > 1 {
                s.waiters[tid].wait_for(off - 1);
            }
            off - 1
        }));
    }
    let mut submitted_records = 0u64;
    for h in handles {
        submitted_records += h.join().unwrap();
    }
    engine
        .flush_sync()
        .map_err(|e| format!("flush journal: {e}"))?;
    let elapsed = start.elapsed().as_secs_f64();

    let batches = engine.stats().batches_total.load(Ordering::Relaxed);
    let bytes = engine.stats().bytes_written_total.load(Ordering::Relaxed);
    let durable_records = sink.durable_records.load(Ordering::Relaxed);
    let journal_iops = batches as f64 / elapsed;
    let journal_mb_per_sec = (bytes as f64 / (1024.0 * 1024.0)) / elapsed;
    let iops_ratio = journal_iops / fio.iops;
    let mb_ratio = journal_mb_per_sec / fio.mb_per_sec;
    let passed = durable_records == submitted_records
        && iops_ratio >= cfg.min_ratio
        && mb_ratio >= cfg.min_ratio;
    let direct_io = engine.is_direct_io();
    engine.shutdown();
    remove_if_regular_file(&cfg.path);
    remove_if_regular_file(&cfg.fio_path);

    Ok(CaseResult {
        io_depth,
        block_size,
        fio_iops: fio.iops,
        fio_mb_per_sec: fio.mb_per_sec,
        journal_iops,
        journal_mb_per_sec,
        durable_records,
        submitted_records,
        durable_rec_per_sec: durable_records as f64 / elapsed,
        iops_ratio,
        mb_ratio,
        passed,
        elapsed,
        direct_io,
    })
}

fn print_case(c: &CaseResult) {
    println!(
        "config: io_depth={}, block_size={}B, direct_io={}, duration={:.2}s",
        c.io_depth, c.block_size, c.direct_io, c.elapsed
    );
    println!(
        "fio (io_uring, O_DIRECT, RWF_DSYNC, write): {:.0} IOPS, {:.2} MB/s",
        c.fio_iops, c.fio_mb_per_sec
    );
    println!(
        "journal (durable batches):                  {:.0} IOPS, {:.2} MB/s, \
         {:.0} durable rec/s ({} durable / {} submitted)",
        c.journal_iops,
        c.journal_mb_per_sec,
        c.durable_rec_per_sec,
        c.durable_records,
        c.submitted_records
    );
}

fn main() {
    let path = std::env::var("JOURNAL_BENCH_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/data/tmp/journal-fio-bench.ring"));
    let fio_path = std::env::var("BENCH_FIO_PATH")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            let dir = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or_else(|| Path::new("/data/tmp"));
            dir.join("journal-fio-baseline.bin")
        });
    let matrix = std::env::var("BENCH_MATRIX")
        .map(|s| s == "1" || s.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    let duration_secs = env_u64("BENCH_DURATION_SECS", if matrix { 5 } else { 10 }).max(1);
    // Default payload makes one 4 KiB-aligned record occupy exactly one 4 KiB
    // block, so a batch of `BENCH_BLOCK_SIZE` fills completely with no padding.
    let payload_bytes = env_usize("BENCH_PAYLOAD_BYTES", 3997);
    let ring_size_mb = env_u64("BENCH_RING_SIZE_MB", 512);
    let producers = env_usize("BENCH_PRODUCERS", 32).max(1);
    let min_ratio: f64 = std::env::var("BENCH_MIN_FIO_RATIO")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.80);
    let cfg = CaseConfig {
        path,
        fio_path,
        payload_bytes,
        producers,
        ring_size_mb,
        min_ratio,
        duration_secs,
    };

    if matrix {
        println!(
            "matrix: io_depth={:?}, block_size={:?}, duration={}s/cell, min_ratio={:.0}%",
            MATRIX_IO_DEPTHS,
            MATRIX_BLOCK_SIZES
                .iter()
                .map(|b| b / 1024)
                .collect::<Vec<_>>(),
            duration_secs,
            min_ratio * 100.0
        );
        println!("skipping 1KiB/4KiB: journal max_batch_bytes minimum is 8KiB");
        let mut results = Vec::new();
        let mut total_cells = 0;
        let mut failures = 0;
        for &io_depth in &MATRIX_IO_DEPTHS {
            for &block_size in &MATRIX_BLOCK_SIZES {
                total_cells += 1;
                match run_case(&cfg, io_depth, block_size) {
                    Ok(c) => {
                        println!(
                            "  io_depth={io_depth:2} bs={:4}KiB: fio={:7.0} IOPS / {:6.2} MB/s, \
                             journal={:7.0} IOPS / {:6.2} MB/s, ratio={:5.1}% / {:5.1}% => {}",
                            block_size / 1024,
                            c.fio_iops,
                            c.fio_mb_per_sec,
                            c.journal_iops,
                            c.journal_mb_per_sec,
                            c.iops_ratio * 100.0,
                            c.mb_ratio * 100.0,
                            if c.passed { "PASS" } else { "FAIL" }
                        );
                        if !c.passed {
                            failures += 1;
                        }
                        results.push(c);
                    }
                    Err(e) => {
                        eprintln!(
                            "  io_depth={io_depth} bs={}KiB: ERROR {e}",
                            block_size / 1024
                        );
                        failures += 1;
                    }
                }
            }
        }
        println!();
        println!(
            "{:>8} {:>8} {:>10} {:>10} {:>8} {:>10} {:>10} {:>8} {:>12} {:>6}",
            "io_depth",
            "bs(KiB)",
            "fio IOPS",
            "jrn IOPS",
            "IOPS%",
            "fio MB/s",
            "jrn MB/s",
            "MB/s%",
            "jrn rec/s",
            "result"
        );
        for c in &results {
            println!(
                "{:>8} {:>8} {:>10.0} {:>10.0} {:>7.1}% {:>10.2} {:>10.2} {:>7.1}% {:>12.0} {:>6}",
                c.io_depth,
                c.block_size / 1024,
                c.fio_iops,
                c.journal_iops,
                c.iops_ratio * 100.0,
                c.fio_mb_per_sec,
                c.journal_mb_per_sec,
                c.mb_ratio * 100.0,
                c.durable_rec_per_sec,
                if c.passed { "PASS" } else { "FAIL" }
            );
        }
        println!(
            "matrix: {}/{} cells passed (min {:.0}%)",
            total_cells - failures,
            total_cells,
            min_ratio * 100.0
        );
        if failures > 0 {
            std::process::exit(1);
        }
    } else {
        let io_depth = env_usize("BENCH_IO_DEPTH", 64).clamp(1, 256);
        let block_size = align_up_4k(env_usize("BENCH_BLOCK_SIZE", 128 * 1024));
        let c = run_case(&cfg, io_depth, block_size).unwrap_or_else(|e| {
            eprintln!("benchmark error: {e}");
            std::process::exit(1);
        });
        print_case(&c);
        println!(
            "ratio vs fio: IOPS={:.1}%, MB/s={:.1}% (min {:.0}%) => {}",
            c.iops_ratio * 100.0,
            c.mb_ratio * 100.0,
            min_ratio * 100.0,
            if c.passed { "PASS" } else { "FAIL" }
        );
        if !c.passed {
            std::process::exit(1);
        }
    }
}
