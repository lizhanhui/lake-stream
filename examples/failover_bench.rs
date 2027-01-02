//! High-precision Failover & SLA Measurement Driver (`failover_bench`)
//!
//! Measures millisecond-accurate client-observed write failover time (Write RTO),
//! concurrent live-read availability (Read RTO), restart/rejoin disruption,
//! metadata continuity, S3 flush durability, and byte-for-byte RPO (`0` lost
//! acknowledged records) across multiple streams during ExtentNode outages and
//! restarts.
//!
//! Modes (`FAILOVER_MODE`):
//! - `active` (default): runs continuous paced `ClusterClient::append` writers
//!   plus concurrent `ClusterClient::read` tail readers on every stream while
//!   an external orchestrator injects faults and writes phase markers to
//!   `FAILOVER_PHASE_FILE` (`<unix_ms> OUTAGE_START|RESTART_START|STOP`).
//! - `idle`: creates streams, writes a small replicated warmup batch, then stops
//!   writing so StreamManager's proactive `StreamController` drives failover.
//!   Polls `DescribeStream` at 20 ms intervals after `OUTAGE_START` until every
//!   affected stream advances epoch and accepts a post-failover verification append.
//! - `power_loss`: appends a bounded `JournalS3` (or other `FAILOVER_STORAGE_CLASS`)
//!   batch, asserts every extent is still `Mutable`, then waits for the orchestrator
//!   to `SIGKILL` every ExtentNode (`OUTAGE_START`) and restart them on the same
//!   journal files (`RESTART_START`). Seals the initial epoch, waits for the
//!   recovered extent to flush to S3, appends a few post-recovery records, and
//!   verifies `0..=max_acked` (`RPO = 0`).

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, Bytes, BytesMut};
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId};
use hdrhistogram::Histogram;
use log::warn;
use tokio::time::sleep;

const MAGIC: u32 = 0x51A0_F011;
const HEADER_LEN: usize = 24;

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn parse_storage_class(raw: &str) -> StorageClass {
    match raw.trim().to_ascii_lowercase().as_str() {
        "memory" | "0" => StorageClass::Memory,
        "s3" | "1" => StorageClass::S3,
        "journal_s3" | "journals3" | "journal-s3" | "2" => StorageClass::JournalS3,
        other => {
            panic!("unknown FAILOVER_STORAGE_CLASS '{other}' (expected s3, memory, or journal_s3)")
        }
    }
}

fn storage_class_name(storage_class: StorageClass) -> &'static str {
    match storage_class {
        StorageClass::Memory => "memory",
        StorageClass::S3 => "s3",
        StorageClass::JournalS3 => "journal_s3",
    }
}

fn build_payload(stream_id: u32, seq: u64, total_len: usize) -> Bytes {
    let total_len = total_len.max(HEADER_LEN);
    let body_len = total_len - HEADER_LEN;
    let mut body = Vec::with_capacity(body_len);
    let seed = (stream_id as u64).wrapping_mul(31).wrapping_add(seq);
    for i in 0..body_len {
        body.push((seed.wrapping_add(i as u64) & 0xFF) as u8);
    }

    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    hasher.update(&MAGIC.to_be_bytes());
    hasher.update(&stream_id.to_be_bytes());
    hasher.update(&0u32.to_be_bytes());
    hasher.update(&seq.to_be_bytes());
    hasher.update(&body);
    let crc = hasher.finalize() as u32;

    let mut buf = BytesMut::with_capacity(total_len);
    buf.put_u32(MAGIC);
    buf.put_u32(stream_id);
    buf.put_u32(0);
    buf.put_u64(seq);
    buf.put_u32(crc);
    buf.extend_from_slice(&body);
    buf.freeze()
}

fn verify_payload(expected_stream_id: u32, raw: &[u8]) -> Result<u64, String> {
    if raw.len() < HEADER_LEN {
        return Err(format!("payload too short: {} bytes", raw.len()));
    }
    let magic = u32::from_be_bytes(raw[0..4].try_into().unwrap());
    if magic != MAGIC {
        return Err(format!("bad magic: {magic:#x}"));
    }
    let stream_id = u32::from_be_bytes(raw[4..8].try_into().unwrap());
    if stream_id != expected_stream_id {
        return Err(format!(
            "stream_id mismatch: got {stream_id}, expected {expected_stream_id}"
        ));
    }
    let seq = u64::from_be_bytes(raw[12..20].try_into().unwrap());
    let stored_crc = u32::from_be_bytes(raw[20..24].try_into().unwrap());
    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    hasher.update(&raw[0..20]);
    hasher.update(&raw[24..]);
    let computed = hasher.finalize() as u32;
    if computed != stored_crc {
        return Err(format!(
            "CRC32 mismatch for seq={seq}: stored={stored_crc:#x}, computed={computed:#x}"
        ));
    }
    Ok(seq)
}

#[derive(Clone, Debug)]
struct StreamMeta {
    stream_id: StreamId,
    name: String,
    initial_epoch: Epoch,
    initial_primary: String,
    initial_replicas: Vec<String>,
}

#[derive(Clone, Debug)]
struct WriteSample {
    prev_ok_ms: u64,
    ok_ms: u64,
    latency_us: u64,
    epoch: u32,
    errors_before: u32,
}

#[derive(Clone, Debug)]
struct ReadSample {
    prev_ok_ms: u64,
    ok_ms: u64,
    errors_before: u32,
}

#[derive(Default, Clone, Debug)]
struct PhaseMarkers {
    outage_start_ms: Option<u64>,
    restart_start_ms: Option<u64>,
    stop_ms: Option<u64>,
    victim_addr: Option<String>,
}

fn read_phase_markers(path: &str) -> PhaseMarkers {
    let mut m = PhaseMarkers::default();
    if path.is_empty() {
        return m;
    }
    let Ok(content) = fs::read_to_string(path) else {
        return m;
    };
    for line in content.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 2 {
            continue;
        }
        let Ok(ts) = parts[0].parse::<u64>() else {
            continue;
        };
        match parts[1] {
            "OUTAGE_START" => {
                m.outage_start_ms = Some(ts);
                if parts.len() >= 3 {
                    m.victim_addr = Some(parts[2].to_string());
                }
            }
            "RESTART_START" => m.restart_start_ms = Some(ts),
            "STOP" => m.stop_ms = Some(ts),
            _ => {}
        }
    }
    m
}

fn role_for_victim(meta: &StreamMeta, victim: Option<&str>) -> &'static str {
    let Some(v) = victim else {
        return "UNKNOWN";
    };
    if meta.initial_primary == v {
        "PRIMARY"
    } else if meta.initial_replicas.iter().any(|r| r == v) {
        "SECONDARY"
    } else {
        "UNAFFECTED"
    }
}

struct StreamRuntime {
    meta: StreamMeta,
    acked: Mutex<HashMap<u64, u64>>,
    dup_acked: AtomicU64,
    max_acked: AtomicU64,
    write_samples: Mutex<Vec<WriteSample>>,
    read_samples: Mutex<Vec<ReadSample>>,
    read_ok_records: AtomicU64,
    read_corrupt: AtomicU64,
    total_write_errors: AtomicU64,
    total_read_errors: AtomicU64,
}

impl StreamRuntime {
    fn new(meta: StreamMeta) -> Self {
        Self {
            meta,
            acked: Mutex::new(HashMap::with_capacity(16_384)),
            dup_acked: AtomicU64::new(0),
            max_acked: AtomicU64::new(0),
            write_samples: Mutex::new(Vec::with_capacity(16_384)),
            read_samples: Mutex::new(Vec::with_capacity(4_096)),
            read_ok_records: AtomicU64::new(0),
            read_corrupt: AtomicU64::new(0),
            total_write_errors: AtomicU64::new(0),
            total_read_errors: AtomicU64::new(0),
        }
    }
}

async fn setup_streams(
    sm_addr: &str,
    prefix: &str,
    num_streams: usize,
    rf: u8,
    storage_class: StorageClass,
) -> Vec<StreamMeta> {
    let sm = StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("connect to StreamManager");
    let policy = ExtentPolicy {
        cache: 4,
        min_capacity: 4 * 1024 * 1024,
        max_capacity: 16 * 1024 * 1024,
        scale_factor: 2,
        enable_extent_pool: true,
    };

    let mut metas = Vec::with_capacity(num_streams);
    for i in 0..num_streams {
        let name = format!("{prefix}-s{i}");
        let sid = sm
            .create_stream(
                &name,
                rf,
                storage_class,
                common::types::TimestampType::LogAppendTime,
                policy,
            )
            .await
            .unwrap_or_else(|e| panic!("create_stream({name}) failed: {e}"));
        let (_eid, epoch, primary) = sm
            .wait_stream_ready(sid, sm.request_timeout())
            .await
            .unwrap_or_else(|e| panic!("wait_stream_ready({name}) failed: {e}"));
        let extents = sm
            .describe_stream(sid, 1, sm.request_timeout())
            .await
            .expect("describe newly created stream");
        let active = extents.first().expect("created stream has active extent");
        let mut replicas: Vec<(u8, String)> = active
            .replicas
            .iter()
            .map(|r| (r.role, r.node_addr.clone()))
            .collect();
        replicas.sort_by_key(|(role, _)| *role);
        let replica_addrs: Vec<String> = replicas.into_iter().map(|(_, a)| a).collect();
        metas.push(StreamMeta {
            stream_id: sid,
            name,
            initial_epoch: epoch,
            initial_primary: primary,
            initial_replicas: replica_addrs,
        });
    }
    metas
}

fn write_topology_and_ready(metas: &[StreamMeta], topo_file: &str, ready_file: &str) {
    let mut lines = String::new();
    for m in metas {
        let line = format!(
            "{} {} {} {} {}\n",
            m.stream_id.0,
            m.name,
            m.initial_epoch.0,
            m.initial_primary,
            m.initial_replicas.join(",")
        );
        print!("TOPO {line}");
        lines.push_str(&line);
    }
    if !topo_file.is_empty() {
        fs::write(topo_file, &lines).expect("write topology file");
    }
    if !ready_file.is_empty() {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(ready_file)
            .expect("create ready file");
        writeln!(f, "{}", now_unix_ms()).expect("write ready file");
    }
}

async fn verify_all_streams(
    sm_addr: &str,
    runtimes: &[Arc<StreamRuntime>],
    post_settle_secs: u64,
) -> bool {
    if post_settle_secs > 0 {
        sleep(Duration::from_secs(post_settle_secs)).await;
    }

    let sm = StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("reconnect SM for verification");
    let cluster = ClusterClient::connect(sm_addr)
        .await
        .expect("ClusterClient for verification");

    let mut all_pass = true;
    let mut total_verified_acked = 0u64;
    let mut total_verified_unacked = 0u64;
    let mut total_missing = 0u64;
    let mut total_corrupt = 0u64;
    let mut total_gaps = 0u64;
    let mut total_sealed = 0u64;
    let mut total_flushed = 0u64;

    for rt in runtimes {
        let sid = rt.meta.stream_id;
        let dup = rt.dup_acked.load(Ordering::Relaxed);
        let live_corrupt = rt.read_corrupt.load(Ordering::Relaxed);

        let mut extents = sm
            .describe_stream(sid, 10_000, sm.request_timeout())
            .await
            .expect("describe_stream for verify");
        extents.sort_by_key(|e| e.extent_id);

        let mut gaps = 0u64;
        let mut sealed = 0u64;
        let mut flushed = 0u64;
        let mut prev_end: Option<u64> = None;
        for ext in &extents {
            if ext.state == ExtentState::Immutable || ext.state == ExtentState::Flushed {
                sealed += 1;
                if ext.state == ExtentState::Flushed && ext.s3_key.is_some() {
                    flushed += 1;
                }
            }
            if let Some(pe) = prev_end
                && ext.start_offset != pe
            {
                eprintln!(
                    "GAP stream={} extent={} start={} != prev_end={}",
                    sid, ext.extent_id, ext.start_offset, pe
                );
                gaps += 1;
            }
            if ext.state != ExtentState::Mutable {
                prev_end = Some(ext.end_offset);
            }
        }
        total_gaps += gaps;
        total_sealed += sealed;
        total_flushed += flushed;

        let acked_map = rt.acked.lock().unwrap().clone();
        let max_off = acked_map.keys().copied().max();
        let mut verified_acked = 0u64;
        let mut verified_unacked = 0u64;
        let mut missing_acked = 0u64;
        let mut corrupted = 0u64;

        if let Some(max_off) = max_off {
            let mut cursor = 0u64;
            let target_end = max_off + 1;
            let mut consecutive_empty = 0u32;

            while cursor < target_end {
                let want = ((target_end - cursor).min(512)) as u16;
                let mut batch = None;
                for attempt in 0..8u32 {
                    match cluster.read(sid, Offset(cursor), want).await {
                        Ok(m) => {
                            batch = Some(m);
                            break;
                        }
                        Err(e) => {
                            warn!(
                                "verify read stream={sid} off={cursor} attempt={attempt} err={e}"
                            );
                            sleep(Duration::from_millis(250)).await;
                        }
                    }
                }
                let Some(msgs) = batch else {
                    eprintln!("FAIL stream={sid} unreadable at offset {cursor}");
                    missing_acked = acked_map.len() as u64 - verified_acked;
                    all_pass = false;
                    break;
                };
                if msgs.is_empty() {
                    consecutive_empty += 1;
                    if consecutive_empty >= 6 {
                        missing_acked = acked_map.len() as u64 - verified_acked;
                        eprintln!(
                            "FAIL stream={sid} premature EOF at {cursor}/{target_end} missing={missing_acked}"
                        );
                        all_pass = false;
                        break;
                    }
                    sleep(Duration::from_millis(200)).await;
                    continue;
                }
                consecutive_empty = 0;
                for msg in msgs {
                    let off = cursor;
                    cursor += 1;
                    match verify_payload(sid.0, &msg.payload) {
                        Ok(seq) => {
                            if let Some(&expected_seq) = acked_map.get(&off) {
                                if seq != expected_seq {
                                    eprintln!(
                                        "FAIL stream={sid} off={off} seq mismatch expected={expected_seq} got={seq}"
                                    );
                                    corrupted += 1;
                                } else {
                                    verified_acked += 1;
                                }
                            } else {
                                verified_unacked += 1;
                            }
                        }
                        Err(err) => {
                            eprintln!("FAIL stream={sid} off={off} corrupt: {err}");
                            corrupted += 1;
                        }
                    }
                }
            }
            if verified_acked != acked_map.len() as u64 {
                missing_acked = acked_map.len() as u64 - verified_acked;
            }
        }

        total_verified_acked += verified_acked;
        total_verified_unacked += verified_unacked;
        total_missing += missing_acked;
        total_corrupt += corrupted + live_corrupt + dup;

        if gaps > 0 || missing_acked > 0 || corrupted > 0 || live_corrupt > 0 || dup > 0 {
            all_pass = false;
        }
    }

    println!(
        "VERIFY_SUMMARY verified_acked={total_verified_acked} verified_unacked={total_verified_unacked} missing_acked={total_missing} corrupted={total_corrupt} gaps={total_gaps} sealed={total_sealed} flushed={total_flushed}"
    );
    all_pass
}

struct BenchConfig {
    sm_addr: String,
    rf: u8,
    storage_class: StorageClass,
    payload_bytes: usize,
    pace_ms: u64,
    read_pace_ms: u64,
    record_count: u64,
    post_records: u64,
    seal_deadline_secs: u64,
    flush_deadline_secs: u64,
    topo_file: String,
    ready_file: String,
    phase_file: String,
    fallback_duration_secs: u64,
    post_settle_secs: u64,
}

async fn run_active_mode(cfg: BenchConfig, metas: Vec<StreamMeta>) {
    let BenchConfig {
        sm_addr,
        payload_bytes,
        pace_ms,
        read_pace_ms,
        topo_file,
        ready_file,
        phase_file,
        fallback_duration_secs,
        post_settle_secs,
        ..
    } = cfg;
    let runtimes: Vec<Arc<StreamRuntime>> = metas
        .into_iter()
        .map(|m| Arc::new(StreamRuntime::new(m)))
        .collect();

    // Warmup: write 20 records per stream so routes, connections, and initial state are hot.
    let warmup_cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("warmup ClusterClient");
    for rt in &runtimes {
        for seq in 0..20u64 {
            let payload = build_payload(rt.meta.stream_id.0, seq, payload_bytes);
            let res = warmup_cluster
                .append(rt.meta.stream_id, payload)
                .await
                .unwrap_or_else(|e| {
                    panic!("warmup append stream {} failed: {e}", rt.meta.stream_id)
                });
            rt.acked.lock().unwrap().insert(res.offset.0, seq);
            rt.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let mut writer_handles = Vec::with_capacity(runtimes.len());
    let mut reader_handles = Vec::with_capacity(runtimes.len());

    for rt in &runtimes {
        let rt_w = Arc::clone(rt);
        let sm_w = sm_addr.clone();
        let stop_w = Arc::clone(&stop);
        writer_handles.push(tokio::spawn(async move {
            let cluster = ClusterClient::connect(&sm_w)
                .await
                .expect("writer ClusterClient");
            let sid = rt_w.meta.stream_id;
            let mut seq = 20u64;
            let mut prev_ok_ms = now_unix_ms();
            let mut errors_before = 0u32;

            while !stop_w.load(Ordering::Relaxed) {
                let payload = build_payload(sid.0, seq, payload_bytes);
                let t0 = std::time::Instant::now();
                match cluster.append(sid, payload).await {
                    Ok(res) => {
                        let ok_ms = now_unix_ms();
                        let lat_us = (t0.elapsed().as_micros() as u64).max(1);
                        {
                            let mut map = rt_w.acked.lock().unwrap();
                            if let Some(prev) = map.insert(res.offset.0, seq)
                                && prev != seq
                            {
                                rt_w.dup_acked.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        rt_w.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);
                        rt_w.write_samples.lock().unwrap().push(WriteSample {
                            prev_ok_ms,
                            ok_ms,
                            latency_us: lat_us,
                            epoch: res.epoch.0,
                            errors_before,
                        });
                        prev_ok_ms = ok_ms;
                        errors_before = 0;
                        seq += 1;
                        if pace_ms > 0 {
                            sleep(Duration::from_millis(pace_ms)).await;
                        }
                    }
                    Err(_) => {
                        errors_before += 1;
                        rt_w.total_write_errors.fetch_add(1, Ordering::Relaxed);
                        // Tight retry so we capture recovery within ~10ms.
                        sleep(Duration::from_millis(10)).await;
                    }
                }
            }
        }));

        let rt_r = Arc::clone(rt);
        let sm_r = sm_addr.clone();
        let stop_r = Arc::clone(&stop);
        reader_handles.push(tokio::spawn(async move {
            let cluster = ClusterClient::connect(&sm_r)
                .await
                .expect("reader ClusterClient");
            let sid = rt_r.meta.stream_id;
            let mut prev_ok_ms = now_unix_ms();
            let mut errors_before = 0u32;

            while !stop_r.load(Ordering::Relaxed) {
                let tail = rt_r.max_acked.load(Ordering::Relaxed);
                let read_off = tail.saturating_sub(16);
                match cluster.read(sid, Offset(read_off), 16).await {
                    Ok(msgs) => {
                        let ok_ms = now_unix_ms();
                        for msg in msgs {
                            if verify_payload(sid.0, &msg.payload).is_err() {
                                rt_r.read_corrupt.fetch_add(1, Ordering::Relaxed);
                            } else {
                                rt_r.read_ok_records.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        rt_r.read_samples.lock().unwrap().push(ReadSample {
                            prev_ok_ms,
                            ok_ms,
                            errors_before,
                        });
                        prev_ok_ms = ok_ms;
                        errors_before = 0;
                        if read_pace_ms > 0 {
                            sleep(Duration::from_millis(read_pace_ms)).await;
                        }
                    }
                    Err(_) => {
                        errors_before += 1;
                        rt_r.total_read_errors.fetch_add(1, Ordering::Relaxed);
                        sleep(Duration::from_millis(15)).await;
                    }
                }
            }
        }));
    }

    // Let baseline run for 1s before signaling ready.
    sleep(Duration::from_secs(1)).await;
    let metas_snapshot: Vec<StreamMeta> = runtimes.iter().map(|r| r.meta.clone()).collect();
    write_topology_and_ready(&metas_snapshot, &topo_file, &ready_file);

    // Wait for STOP marker in phase_file or fallback duration.
    let deadline = now_unix_ms() + fallback_duration_secs * 1000;
    loop {
        let markers = read_phase_markers(&phase_file);
        if markers.stop_ms.is_some() || now_unix_ms() >= deadline {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    stop.store(true, Ordering::Relaxed);
    for h in writer_handles {
        let _ = h.await;
    }
    for h in reader_handles {
        let _ = h.await;
    }

    let markers = read_phase_markers(&phase_file);
    let outage_start = markers.outage_start_ms.unwrap_or(0);
    let restart_start = markers.restart_start_ms.unwrap_or(u64::MAX);
    let victim = markers.victim_addr.as_deref();

    // Query final primary & epoch for each stream.
    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("connect SM for final topology");

    println!(
        "PHASE_MARKERS outage_start={:?} restart_start={:?} stop={:?} victim={:?}",
        markers.outage_start_ms, markers.restart_start_ms, markers.stop_ms, markers.victim_addr
    );

    for rt in &runtimes {
        let role = role_for_victim(&rt.meta, victim);
        let mut base_hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
        let mut base_max_gap = 0u64;

        let mut outage_max_gap = 0u64;
        let mut outage_write_errs = 0u64;
        let mut outage_epoch_changes = 0u32;
        let mut outage_first_epoch = rt.meta.initial_epoch.0;
        let mut outage_last_epoch = rt.meta.initial_epoch.0;

        let mut restart_max_gap = 0u64;
        let mut restart_write_errs = 0u64;
        let mut restart_epoch_changes = 0u32;

        let mut prev_ep = rt.meta.initial_epoch.0;
        let mut outage_read_max_gap = 0u64;
        let mut outage_read_errs = 0u64;
        let mut restart_read_max_gap = 0u64;
        let mut restart_read_errs = 0u64;

        {
            let ws = rt.write_samples.lock().unwrap();
            for s in ws.iter() {
                let gap = s.ok_ms.saturating_sub(s.prev_ok_ms);
                let ep_bumped = s.epoch > prev_ep;
                if outage_start > 0 && s.ok_ms < outage_start {
                    let _ = base_hist.record(s.latency_us);
                    base_max_gap = base_max_gap.max(gap);
                } else if outage_start > 0
                    && s.prev_ok_ms < restart_start
                    && s.ok_ms >= outage_start
                {
                    if s.ok_ms < restart_start || s.prev_ok_ms < restart_start {
                        outage_max_gap = outage_max_gap.max(gap);
                        outage_write_errs += s.errors_before as u64;
                        if ep_bumped {
                            outage_epoch_changes += 1;
                        }
                        outage_last_epoch = s.epoch;
                    }
                } else if restart_start < u64::MAX && s.prev_ok_ms >= restart_start {
                    restart_max_gap = restart_max_gap.max(gap);
                    restart_write_errs += s.errors_before as u64;
                    if ep_bumped {
                        restart_epoch_changes += 1;
                    }
                }
                if s.ok_ms < outage_start {
                    outage_first_epoch = s.epoch;
                }
                prev_ep = s.epoch;
            }
        }

        {
            let rs = rt.read_samples.lock().unwrap();
            for s in rs.iter() {
                let gap = s.ok_ms.saturating_sub(s.prev_ok_ms);
                if outage_start > 0 && s.prev_ok_ms < restart_start && s.ok_ms >= outage_start {
                    outage_read_max_gap = outage_read_max_gap.max(gap);
                    outage_read_errs += s.errors_before as u64;
                } else if restart_start < u64::MAX && s.prev_ok_ms >= restart_start {
                    restart_read_max_gap = restart_read_max_gap.max(gap);
                    restart_read_errs += s.errors_before as u64;
                }
            }
        }

        let final_extents = sm
            .describe_stream(rt.meta.stream_id, 1, sm.request_timeout())
            .await
            .unwrap_or_default();
        let (final_ep, final_pri) = final_extents
            .first()
            .map(|e| {
                let p = e
                    .replicas
                    .iter()
                    .find(|r| r.role == 0)
                    .map(|r| r.node_addr.clone())
                    .unwrap_or_default();
                (e.epoch.0, p)
            })
            .unwrap_or((prev_ep, String::new()));

        let base_p50_ms = base_hist.value_at_quantile(0.50) as f64 / 1000.0;
        let base_p99_ms = base_hist.value_at_quantile(0.99) as f64 / 1000.0;

        println!(
            "STREAM_RESULT sid={} name={} role={} init_pri={} final_pri={} epoch={}->{}->{} base_p50_ms={:.2} base_p99_ms={:.2} base_max_gap_ms={} outage_write_rto_ms={} outage_write_errs={} outage_ep_bumps={} outage_read_rto_ms={} outage_read_errs={} restart_write_gap_ms={} restart_write_errs={} restart_ep_bumps={} restart_read_gap_ms={} restart_read_errs={} acked={} live_read_recs={} live_corrupt={}",
            rt.meta.stream_id.0,
            rt.meta.name,
            role,
            rt.meta.initial_primary,
            final_pri,
            outage_first_epoch,
            outage_last_epoch,
            final_ep,
            base_p50_ms,
            base_p99_ms,
            base_max_gap,
            outage_max_gap,
            outage_write_errs,
            outage_epoch_changes,
            outage_read_max_gap,
            outage_read_errs,
            restart_max_gap,
            restart_write_errs,
            restart_epoch_changes,
            restart_read_max_gap,
            restart_read_errs,
            rt.acked.lock().unwrap().len(),
            rt.read_ok_records.load(Ordering::Relaxed),
            rt.read_corrupt.load(Ordering::Relaxed),
        );
    }

    let ok = verify_all_streams(&sm_addr, &runtimes, post_settle_secs).await;
    if ok {
        println!("FAILOVER_BENCH_RESULT: PASS");
    } else {
        eprintln!("FAILOVER_BENCH_RESULT: FAIL");
        std::process::exit(1);
    }
}

async fn run_idle_mode(cfg: BenchConfig, metas: Vec<StreamMeta>) {
    let BenchConfig {
        sm_addr,
        rf,
        payload_bytes,
        topo_file,
        ready_file,
        phase_file,
        fallback_duration_secs,
        post_settle_secs,
        ..
    } = cfg;
    let runtimes: Vec<Arc<StreamRuntime>> = metas
        .into_iter()
        .map(|m| Arc::new(StreamRuntime::new(m)))
        .collect();

    let cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("idle ClusterClient");
    for rt in &runtimes {
        for seq in 0..64u64 {
            let payload = build_payload(rt.meta.stream_id.0, seq, payload_bytes);
            let res = cluster
                .append(rt.meta.stream_id, payload)
                .await
                .expect("idle warmup append");
            rt.acked.lock().unwrap().insert(res.offset.0, seq);
            rt.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);
        }
    }

    // Signal ready; NO writes occur while idle!
    let metas_snapshot: Vec<StreamMeta> = runtimes.iter().map(|r| r.meta.clone()).collect();
    write_topology_and_ready(&metas_snapshot, &topo_file, &ready_file);

    // Wait for OUTAGE_START marker with victim_addr.
    let deadline = now_unix_ms() + fallback_duration_secs * 1000;
    let (outage_start_ms, victim_addr) = loop {
        let m = read_phase_markers(&phase_file);
        if let (Some(ts), Some(v)) = (m.outage_start_ms, m.victim_addr) {
            break (ts, v);
        }
        if now_unix_ms() >= deadline {
            eprintln!("FAIL: timed out waiting for OUTAGE_START marker");
            std::process::exit(1);
        }
        sleep(Duration::from_millis(15)).await;
    };

    // Determine which streams SM `StreamController` MUST proactively fail over:
    // - Primary == victim (always)
    // - RF == 2 and Secondary == victim (alive_count 1 < quorum 2)
    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("idle SM poll client");
    let mut completed: HashMap<u32, (u64, u32, String)> = HashMap::new();
    let expected_failover_sids: Vec<u32> = runtimes
        .iter()
        .filter(|rt| {
            let role = role_for_victim(&rt.meta, Some(&victim_addr));
            role == "PRIMARY" || (rf == 2 && role == "SECONDARY")
        })
        .map(|rt| rt.meta.stream_id.0)
        .collect();

    let poll_deadline = now_unix_ms() + 30_000;
    while completed.len() < expected_failover_sids.len() && now_unix_ms() < poll_deadline {
        for rt in &runtimes {
            let sid = rt.meta.stream_id;
            if !expected_failover_sids.contains(&sid.0) || completed.contains_key(&sid.0) {
                continue;
            }
            if let Ok(extents) = sm.describe_stream(sid, 1, sm.request_timeout()).await
                && let Some(active) = extents.first()
                && active.epoch.0 > rt.meta.initial_epoch.0
            {
                let new_pri = active
                    .replicas
                    .iter()
                    .find(|r| r.role == 0)
                    .map(|r| r.node_addr.clone())
                    .unwrap_or_default();
                let detect_ms = now_unix_ms().saturating_sub(outage_start_ms);
                completed.insert(sid.0, (detect_ms, active.epoch.0, new_pri));
            }
        }
        if completed.len() < expected_failover_sids.len() {
            sleep(Duration::from_millis(20)).await;
        }
    }

    // Verify a post-failover write succeeds on every stream.
    let verify_cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("post-failover verify ClusterClient");
    for rt in &runtimes {
        let role = role_for_victim(&rt.meta, Some(&victim_addr));
        let payload = build_payload(rt.meta.stream_id.0, 64, payload_bytes);
        let t0 = std::time::Instant::now();
        let res = verify_cluster
            .append(rt.meta.stream_id, payload)
            .await
            .unwrap_or_else(|e| {
                panic!(
                    "post-failover append failed for stream {}: {e}",
                    rt.meta.stream_id
                )
            });
        let write_ms = t0.elapsed().as_millis();
        rt.acked.lock().unwrap().insert(res.offset.0, 64);
        rt.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);

        if let Some((proactive_ms, new_ep, new_pri)) = completed.get(&rt.meta.stream_id.0) {
            println!(
                "IDLE_RESULT sid={} name={} role={} init_pri={} final_pri={} epoch={}->{} proactive_failover_ms={} post_write_ms={}",
                rt.meta.stream_id.0,
                rt.meta.name,
                role,
                rt.meta.initial_primary,
                new_pri,
                rt.meta.initial_epoch.0,
                new_ep,
                proactive_ms,
                write_ms
            );
        } else {
            println!(
                "IDLE_RESULT sid={} name={} role={} init_pri={} final_pri={} epoch={}->{} proactive_failover_ms=0 post_write_ms={}",
                rt.meta.stream_id.0,
                rt.meta.name,
                role,
                rt.meta.initial_primary,
                rt.meta.initial_primary,
                rt.meta.initial_epoch.0,
                res.epoch.0,
                write_ms
            );
        }
    }

    if completed.len() < expected_failover_sids.len() {
        eprintln!(
            "FAIL: only {}/{} expected idle streams failed over within 30s",
            completed.len(),
            expected_failover_sids.len()
        );
        std::process::exit(1);
    }

    let ok = verify_all_streams(&sm_addr, &runtimes, post_settle_secs).await;
    if ok {
        println!("FAILOVER_BENCH_RESULT: PASS");
    } else {
        eprintln!("FAILOVER_BENCH_RESULT: FAIL");
        std::process::exit(1);
    }
}

async fn wait_phase_marker(phase_file: &str, kind: &str, timeout_secs: u64) {
    let deadline = now_unix_ms().saturating_add(timeout_secs.saturating_mul(1000));
    loop {
        let markers = read_phase_markers(phase_file);
        let ready = match kind {
            "OUTAGE_START" => markers.outage_start_ms.is_some(),
            "RESTART_START" => markers.restart_start_ms.is_some(),
            _ => false,
        };
        if ready {
            return;
        }
        if now_unix_ms() >= deadline {
            eprintln!("FAIL: timed out waiting for {kind} marker");
            std::process::exit(1);
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// Every extent must still be `Mutable` so recovery cannot be explained by an
/// earlier size- or time-based S3 flush.
async fn assert_extents_still_mutable(sm: &StreamClient, metas: &[StreamMeta]) -> bool {
    let mut ok = true;
    for meta in metas {
        let extents = sm
            .describe_stream(meta.stream_id, 10_000, sm.request_timeout())
            .await
            .unwrap_or_else(|e| {
                panic!("describe_stream({}) before power loss: {e}", meta.stream_id)
            });
        for ext in &extents {
            if ext.state != ExtentState::Mutable {
                eprintln!(
                    "FAIL stream={} extent={} state={:?} before power loss (expected Mutable)",
                    meta.stream_id, ext.extent_id, ext.state
                );
                ok = false;
            }
        }
    }
    ok
}

async fn seal_initial_epoch(sm: &StreamClient, meta: &StreamMeta, deadline_secs: u64) -> bool {
    let deadline = now_unix_ms().saturating_add(deadline_secs.saturating_mul(1000));
    loop {
        match sm.seal(meta.stream_id, meta.initial_epoch).await {
            Ok((new_epoch, primary)) if new_epoch.0 > meta.initial_epoch.0 => {
                println!(
                    "JOURNAL_SEAL sid={} name={} epoch={}->{} primary={}",
                    meta.stream_id.0, meta.name, meta.initial_epoch.0, new_epoch.0, primary
                );
                return true;
            }
            Ok((new_epoch, _)) => {
                warn!(
                    "seal stream {} returned epoch {} (initial {}); retrying",
                    meta.stream_id, new_epoch.0, meta.initial_epoch.0
                );
            }
            Err(err) => {
                warn!("seal stream {} retry: {err}", meta.stream_id);
            }
        }
        if now_unix_ms() >= deadline {
            eprintln!(
                "FAIL: seal stream {} epoch {} did not advance",
                meta.stream_id, meta.initial_epoch.0
            );
            return false;
        }
        sleep(Duration::from_millis(200)).await;
    }
}

async fn wait_prekill_extent_flushed(
    sm: &StreamClient,
    stream_id: StreamId,
    min_end_offset: u64,
    deadline_secs: u64,
) -> bool {
    let deadline = now_unix_ms().saturating_add(deadline_secs.saturating_mul(1000));
    loop {
        match sm
            .describe_stream(stream_id, 10_000, sm.request_timeout())
            .await
        {
            Ok(extents) => {
                let flushed = extents.iter().any(|ext| {
                    ext.state == ExtentState::Flushed
                        && ext.s3_key.is_some()
                        && ext.start_offset == 0
                        && ext.end_offset >= min_end_offset
                });
                if flushed {
                    return true;
                }
            }
            Err(err) => warn!("describe_stream({stream_id}) during flush wait: {err}"),
        }
        if now_unix_ms() >= deadline {
            eprintln!(
                "FAIL stream={stream_id} recovered extent did not flush with end_offset>={min_end_offset}"
            );
            return false;
        }
        sleep(Duration::from_millis(200)).await;
    }
}

/// Record a post-recovery append without replacing a pre-kill expectation.
///
/// A reused offset leaves the pre-kill sequence in place and returns false so
/// `verify_all_streams` still checks the original payload.
fn accept_post_recovery_offset(
    acked: &mut HashMap<u64, u64>,
    offset: u64,
    seq: u64,
    record_count: u64,
) -> bool {
    if offset < record_count || acked.contains_key(&offset) {
        return false;
    }
    acked.insert(offset, seq);
    true
}

async fn run_power_loss_mode(cfg: BenchConfig, metas: Vec<StreamMeta>) {
    let BenchConfig {
        sm_addr,
        rf,
        storage_class,
        payload_bytes,
        record_count,
        post_records,
        seal_deadline_secs,
        flush_deadline_secs,
        topo_file,
        ready_file,
        phase_file,
        fallback_duration_secs,
        post_settle_secs,
        ..
    } = cfg;

    if record_count == 0 {
        eprintln!("FAIL: FAILOVER_RECORDS must be > 0");
        std::process::exit(1);
    }

    let runtimes: Vec<Arc<StreamRuntime>> = metas
        .into_iter()
        .map(|meta| Arc::new(StreamRuntime::new(meta)))
        .collect();

    let cluster = ClusterClient::connect(&sm_addr)
        .await
        .expect("power-loss ClusterClient");
    for rt in &runtimes {
        for seq in 0..record_count {
            let payload = build_payload(rt.meta.stream_id.0, seq, payload_bytes);
            let res = cluster
                .append(rt.meta.stream_id, payload)
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "pre-kill append stream {} seq {seq} failed: {e}",
                        rt.meta.stream_id
                    )
                });
            if res.offset.0 != seq {
                panic!(
                    "pre-kill append stream {} seq {seq} offset {} (expected {seq})",
                    rt.meta.stream_id, res.offset.0
                );
            }
            rt.acked.lock().unwrap().insert(res.offset.0, seq);
            rt.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);
        }
    }

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("power-loss StreamClient");
    let metas_snapshot: Vec<StreamMeta> = runtimes.iter().map(|rt| rt.meta.clone()).collect();
    if !assert_extents_still_mutable(&sm, &metas_snapshot).await {
        eprintln!("FAILOVER_BENCH_RESULT: FAIL");
        std::process::exit(1);
    }
    write_topology_and_ready(&metas_snapshot, &topo_file, &ready_file);

    wait_phase_marker(&phase_file, "OUTAGE_START", fallback_duration_secs).await;
    wait_phase_marker(&phase_file, "RESTART_START", fallback_duration_secs).await;

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("reconnect StreamClient after restart");
    let mut seal_ok = true;
    for rt in &runtimes {
        if !seal_initial_epoch(&sm, &rt.meta, seal_deadline_secs).await {
            seal_ok = false;
        }
    }

    let mut flush_ok = seal_ok;
    if seal_ok {
        for rt in &runtimes {
            if !wait_prekill_extent_flushed(
                &sm,
                rt.meta.stream_id,
                record_count,
                flush_deadline_secs,
            )
            .await
            {
                flush_ok = false;
            }
        }
    }

    let pre_kill_acked: u64 = runtimes
        .iter()
        .map(|rt| rt.acked.lock().unwrap().len() as u64)
        .sum();

    let mut append_ok = seal_ok && flush_ok;
    let mut post_recovery_appends = 0u64;
    if append_ok {
        let cluster = ClusterClient::connect(&sm_addr)
            .await
            .expect("post-recovery ClusterClient");
        for rt in &runtimes {
            for seq in record_count..record_count.saturating_add(post_records) {
                let payload = build_payload(rt.meta.stream_id.0, seq, payload_bytes);
                let mut appended = None;
                for attempt in 0..8u32 {
                    match cluster.append(rt.meta.stream_id, payload.clone()).await {
                        Ok(res) => {
                            appended = Some(res);
                            break;
                        }
                        Err(err) => {
                            warn!(
                                "post-recovery append stream {} seq {seq} attempt {attempt}: {err}",
                                rt.meta.stream_id
                            );
                            sleep(Duration::from_millis(200)).await;
                        }
                    }
                }
                let Some(res) = appended else {
                    eprintln!(
                        "FAIL post-recovery append stream {} seq {seq}",
                        rt.meta.stream_id
                    );
                    append_ok = false;
                    break;
                };
                let accepted = {
                    let mut acked = rt.acked.lock().unwrap();
                    accept_post_recovery_offset(&mut acked, res.offset.0, seq, record_count)
                };
                if !accepted {
                    eprintln!(
                        "FAIL stream={} post-recovery offset {} seq {seq} reuses a pre-kill offset",
                        rt.meta.stream_id, res.offset.0
                    );
                    append_ok = false;
                    break;
                }
                post_recovery_appends += 1;
                rt.max_acked.fetch_max(res.offset.0, Ordering::Relaxed);
            }
        }
    }

    println!(
        "JOURNAL_RPO storage_class={} rf={rf} streams={} pre_kill_acked={pre_kill_acked} post_recovery_appends={post_recovery_appends}",
        storage_class_name(storage_class),
        runtimes.len()
    );

    let verified = verify_all_streams(&sm_addr, &runtimes, post_settle_secs).await;
    if seal_ok && flush_ok && append_ok && verified {
        println!("FAILOVER_BENCH_RESULT: PASS");
    } else {
        eprintln!("FAILOVER_BENCH_RESULT: FAIL");
        std::process::exit(1);
    }
}

#[tokio::main]
async fn main() {
    lake_stream::telemetry::init_logging("warn");

    let sm_addr = env_str("STREAM_MANAGER_ADDR", "9.134.132.135:9800");
    let prefix = env_str("FAILOVER_PREFIX", "sla-test");
    let rf = env_u64("FAILOVER_RF", 3) as u8;
    let num_streams = env_u64("FAILOVER_STREAMS", 6) as usize;
    let payload_bytes = env_u64("FAILOVER_PAYLOAD_BYTES", 1024) as usize;
    let pace_ms = env_u64("FAILOVER_PACE_MS", 2);
    let read_pace_ms = env_u64("FAILOVER_READ_PACE_MS", 15);
    let mode = env_str("FAILOVER_MODE", "active");
    let topo_file = env_str("FAILOVER_TOPO_FILE", "");
    let ready_file = env_str("FAILOVER_READY_FILE", "");
    let phase_file = env_str("FAILOVER_PHASE_FILE", "");
    let fallback_duration_secs = env_u64("FAILOVER_DURATION_SECS", 30);
    let post_settle_secs = env_u64("FAILOVER_POST_SETTLE_SECS", 3);
    let storage_class = parse_storage_class(&env_str("FAILOVER_STORAGE_CLASS", "s3"));
    let record_count = env_u64("FAILOVER_RECORDS", 128);
    let post_records = env_u64("FAILOVER_POST_RECORDS", 5);
    let seal_deadline_secs = env_u64("FAILOVER_SEAL_DEADLINE_SECS", 45);
    let flush_deadline_secs = env_u64("FAILOVER_FLUSH_DEADLINE_SECS", 60);

    let metas = setup_streams(&sm_addr, &prefix, num_streams, rf, storage_class).await;
    let cfg = BenchConfig {
        sm_addr,
        rf,
        storage_class,
        payload_bytes,
        pace_ms,
        read_pace_ms,
        record_count,
        post_records,
        seal_deadline_secs,
        flush_deadline_secs,
        topo_file,
        ready_file,
        phase_file,
        fallback_duration_secs,
        post_settle_secs,
    };

    match mode.as_str() {
        "idle" => run_idle_mode(cfg, metas).await,
        "power_loss" => run_power_loss_mode(cfg, metas).await,
        _ => run_active_mode(cfg, metas).await,
    }
}

#[cfg(test)]
mod tests {
    use super::accept_post_recovery_offset;
    use std::collections::HashMap;

    #[test]
    fn post_recovery_offset_reuse_keeps_pre_kill_sequence() {
        let mut acked: HashMap<u64, u64> = HashMap::from([(0, 0), (1, 1), (2, 2)]);
        assert!(!accept_post_recovery_offset(&mut acked, 1, 3, 3));
        assert_eq!(acked.get(&1), Some(&1));
        assert!(accept_post_recovery_offset(&mut acked, 3, 3, 3));
        assert_eq!(acked.get(&3), Some(&3));
        assert_eq!(acked.len(), 4);
    }
}
