//! Deterministic Chaos Verification Driver (`chaos_verify`)
//!
//! Runs a sustained pipelined write workload against a Lake Stream cluster
//! while ChaosBlade injects infrastructure faults (network delay, packet loss,
//! partitions, S3 outages, CPU saturation, `SIGSTOP` freezes).
//!
//! Correctness oracle:
//! - Every payload carries `[magic: u32][stream_id: u32][sender_id: u32][seq: u64][crc32: u32]`
//!   followed by deterministic pattern bytes.
//! - Every client-ACKed `(offset -> (sender_id, seq))` is recorded.
//! - On completion, reads back the entire log from `offset 0 ..= max_acked` via
//!   `ClusterClient::read` (spanning both hot in-memory replicas and cold S3 extents)
//!   and asserts:
//!   1. **Zero acknowledged data loss** (every ACKed offset is readable and matches
//!      its exact `(sender_id, seq)` and CRC32).
//!   2. **Zero corruption** on any record (including in-flight records whose ACK
//!      was lost during failover).
//!   3. **Zero offset gaps** across StreamManager extent metadata (`prev.end == next.start`).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use client::{ClusterClient, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT, StreamClient};
use common::errors::StorageError;
use common::types::{Epoch, ExtentPolicy, ExtentState, Offset, StorageClass, StreamId};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use hdrhistogram::Histogram;
use log::{info, warn};
use tokio::time::sleep;

const MAGIC: u32 = 0xC4A0_5123;
const HEADER_LEN: usize = 24;

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn pack_id(sender_id: u32, seq: u64) -> u64 {
    ((sender_id as u64) << 44) | (seq & ((1u64 << 44) - 1))
}

fn build_payload(stream_id: u32, sender_id: u32, seq: u64, total_len: usize) -> Bytes {
    let total_len = total_len.max(HEADER_LEN);
    let body_len = total_len - HEADER_LEN;
    let mut body = Vec::with_capacity(body_len);
    let seed = (stream_id as u64)
        .wrapping_mul(31)
        .wrapping_add((sender_id as u64).wrapping_mul(131))
        .wrapping_add(seq);
    for i in 0..body_len {
        body.push((seed.wrapping_add(i as u64) & 0xFF) as u8);
    }

    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    hasher.update(&MAGIC.to_be_bytes());
    hasher.update(&stream_id.to_be_bytes());
    hasher.update(&sender_id.to_be_bytes());
    hasher.update(&seq.to_be_bytes());
    hasher.update(&body);
    let crc = hasher.finalize() as u32;

    let mut buf = BytesMut::with_capacity(total_len);
    buf.put_u32(MAGIC);
    buf.put_u32(stream_id);
    buf.put_u32(sender_id);
    buf.put_u64(seq);
    buf.put_u32(crc);
    buf.extend_from_slice(&body);
    buf.freeze()
}

fn verify_payload(expected_stream_id: u32, raw: &[u8]) -> Result<(u32, u64), String> {
    if raw.len() < HEADER_LEN {
        return Err(format!("payload too short: {} bytes", raw.len()));
    }
    let magic = u32::from_be_bytes(raw[0..4].try_into().unwrap());
    if magic != MAGIC {
        return Err(format!("bad magic: {magic:#x} (expected {MAGIC:#x})"));
    }
    let stream_id = u32::from_be_bytes(raw[4..8].try_into().unwrap());
    if stream_id != expected_stream_id {
        return Err(format!(
            "stream_id mismatch: got {stream_id}, expected {expected_stream_id}"
        ));
    }
    let sender_id = u32::from_be_bytes(raw[8..12].try_into().unwrap());
    let seq = u64::from_be_bytes(raw[12..20].try_into().unwrap());
    let stored_crc = u32::from_be_bytes(raw[20..24].try_into().unwrap());
    let body = &raw[24..];

    let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    hasher.update(&raw[0..20]);
    hasher.update(body);
    let computed = hasher.finalize() as u32;
    if computed != stored_crc {
        return Err(format!(
            "CRC32 mismatch for sender={sender_id} seq={seq}: stored={stored_crc:#x}, computed={computed:#x}"
        ));
    }
    Ok((sender_id, seq))
}

struct SharedState {
    acked: Mutex<HashMap<u64, u64>>,
    duplicate_acked_offsets: AtomicU64,
    interval_appends: AtomicU64,
    interval_errors: AtomicU64,
    interval_seals: AtomicU64,
    total_appends: AtomicU64,
    total_errors: AtomicU64,
    total_seals: AtomicU64,
    max_acked_offset: AtomicU64,
    current_epoch: AtomicU32,
    current_primary: Mutex<String>,
    histogram: Mutex<Histogram<u64>>,
}

impl SharedState {
    fn new(initial_epoch: Epoch, initial_primary: String) -> Self {
        Self {
            acked: Mutex::new(HashMap::with_capacity(262_144)),
            duplicate_acked_offsets: AtomicU64::new(0),
            interval_appends: AtomicU64::new(0),
            interval_errors: AtomicU64::new(0),
            interval_seals: AtomicU64::new(0),
            total_appends: AtomicU64::new(0),
            total_errors: AtomicU64::new(0),
            total_seals: AtomicU64::new(0),
            max_acked_offset: AtomicU64::new(0),
            current_epoch: AtomicU32::new(initial_epoch.0),
            current_primary: Mutex::new(initial_primary),
            histogram: Mutex::new(Histogram::new_with_bounds(1, 60_000_000, 3).unwrap()),
        }
    }

    fn record_ack(&self, offset: u64, sender_id: u32, seq: u64, latency: Duration) {
        let packed = pack_id(sender_id, seq);
        {
            let mut map = self.acked.lock().unwrap();
            if let Some(prev) = map.insert(offset, packed)
                && prev != packed
            {
                self.duplicate_acked_offsets.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.max_acked_offset.fetch_max(offset, Ordering::Relaxed);
        self.interval_appends.fetch_add(1, Ordering::Relaxed);
        self.total_appends.fetch_add(1, Ordering::Relaxed);
        let us = (latency.as_micros() as u64).max(1);
        let _ = self.histogram.lock().unwrap().record(us);
    }

    fn record_error(&self) {
        self.interval_errors.fetch_add(1, Ordering::Relaxed);
        self.total_errors.fetch_add(1, Ordering::Relaxed);
    }

    fn record_seal(&self, epoch: Epoch, primary: &str) {
        self.interval_seals.fetch_add(1, Ordering::Relaxed);
        self.total_seals.fetch_add(1, Ordering::Relaxed);
        self.current_epoch.fetch_max(epoch.0, Ordering::Relaxed);
        *self.current_primary.lock().unwrap() = primary.to_string();
    }
}

fn is_refresh_only_error(e: &StorageError) -> bool {
    matches!(
        e,
        StorageError::EpochStale { .. } | StorageError::NotPrimary { .. }
    )
}

async fn resolve_latest_primary(
    sm_addr: &str,
    stream_id: StreamId,
) -> Result<(Epoch, String), StorageError> {
    let sm =
        StreamClient::connect(sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT).await?;
    let extents = sm
        .describe_stream(stream_id, 1, sm.request_timeout())
        .await?;
    let active = extents
        .iter()
        .find(|e| e.state == ExtentState::Mutable)
        .or_else(|| extents.first())
        .ok_or_else(|| {
            common::errors::InternalSnafu {
                message: format!("describe_stream returned no extents for stream {stream_id}"),
            }
            .build()
        })?;
    let primary = active
        .replicas
        .iter()
        .find(|r| r.role == 0)
        .or_else(|| active.replicas.first())
        .map(|r| r.node_addr.clone())
        .ok_or_else(|| {
            common::errors::InternalSnafu {
                message: format!("extent {} has no replicas", active.extent_id),
            }
            .build()
        })?;
    Ok((active.epoch, primary))
}

#[tokio::main]
async fn main() {
    lake_stream::telemetry::init_logging("warn");

    let sm_addr = env_str("STREAM_MANAGER_ADDR", "9.134.132.135:9800");
    let stream_name = env_str("CHAOS_STREAM_NAME", "chaos-verify-stream");
    let rf = env_u64("CHAOS_RF", 3) as u8;
    let num_senders = env_u64("CHAOS_SENDERS", 4) as usize;
    let pipeline_depth = env_u64("CHAOS_PIPELINE", 8) as usize;
    let payload_bytes = env_u64("CHAOS_PAYLOAD_BYTES", 1024) as usize;
    let min_extent_mb = env_u64("CHAOS_MIN_EXTENT_MB", 4) as u32;
    let max_extent_mb = env_u64("CHAOS_MAX_EXTENT_MB", 16) as u32;
    let cache_extents = env_u64("CHAOS_CACHE_EXTENTS", 3) as u16;
    let duration_secs = env_u64("CHAOS_DURATION_SECS", 45);
    let post_settle_secs = env_u64("CHAOS_POST_SETTLE_SECS", 3);
    let verify_read = env_u64("CHAOS_VERIFY_READ", 1) != 0;
    let live_reader_enabled = env_u64("CHAOS_LIVE_READER", 0) != 0;

    let policy = ExtentPolicy {
        cache: cache_extents,
        min_capacity: min_extent_mb * 1024 * 1024,
        max_capacity: max_extent_mb * 1024 * 1024,
        scale_factor: 2,
        enable_extent_pool: true,
    };

    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("connect to StreamManager");

    let stream_id = match sm
        .create_stream(
            &stream_name,
            rf,
            StorageClass::S3,
            common::types::TimestampType::LogAppendTime,
            policy,
        )
        .await
    {
        Ok(sid) => sid,
        Err(_) => {
            let (sid, _) = sm
                .describe_stream_by_name(&stream_name, 1)
                .await
                .expect("describe existing stream");
            sid
        }
    };
    let (_eid, initial_epoch, initial_primary) = sm
        .wait_stream_ready(stream_id, sm.request_timeout())
        .await
        .expect("wait for stream ready");

    println!(
        "CHAOS_START stream={stream_name} stream_id={stream_id} rf={rf} epoch={initial_epoch} primary={initial_primary} senders={num_senders} pipeline={pipeline_depth} payload={payload_bytes}B duration={duration_secs}s"
    );

    let state = Arc::new(SharedState::new(initial_epoch, initial_primary.clone()));
    let stop = Arc::new(AtomicBool::new(false));
    let seal_lock = Arc::new(tokio::sync::Mutex::new(()));

    // Optional concurrent live reader exercising hot hedged reads + cold S3 reads during faults.
    let live_reader_handle = if live_reader_enabled {
        let reader_sm = sm_addr.clone();
        let reader_state = Arc::clone(&state);
        let reader_stop = Arc::clone(&stop);
        Some(tokio::spawn(async move {
            let mut ok_reads = 0u64;
            let mut ok_records = 0u64;
            let mut err_reads = 0u64;
            let mut corrupt_records = 0u64;
            let mut cold_cursor = 0u64;
            let mut tick = 0u64;
            let Ok(cluster) = ClusterClient::connect(&reader_sm).await else {
                return (0u64, 0u64, 1u64, 0u64);
            };
            while !reader_stop.load(Ordering::Relaxed) {
                let max_off = reader_state.max_acked_offset.load(Ordering::Relaxed);
                if max_off < 64 {
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }
                // Alternate between hot tail reads and historical/cold S3 reads.
                let read_off = if tick.is_multiple_of(2) {
                    max_off.saturating_sub(64)
                } else {
                    let off = cold_cursor % max_off.max(1);
                    cold_cursor = cold_cursor.wrapping_add(128);
                    off
                };
                tick += 1;
                match cluster.read(stream_id, Offset(read_off), 64).await {
                    Ok(msgs) => {
                        ok_reads += 1;
                        for msg in msgs {
                            if verify_payload(stream_id.0, &msg.payload).is_err() {
                                corrupt_records += 1;
                            } else {
                                ok_records += 1;
                            }
                        }
                    }
                    Err(_) => {
                        err_reads += 1;
                        sleep(Duration::from_millis(50)).await;
                    }
                }
            }
            (ok_reads, ok_records, err_reads, corrupt_records)
        }))
    } else {
        None
    };

    let mut handles = Vec::with_capacity(num_senders);
    for sender_id in 0..num_senders as u32 {
        let sm_addr = sm_addr.clone();
        let state = Arc::clone(&state);
        let stop = Arc::clone(&stop);
        let seal_lock = Arc::clone(&seal_lock);
        let mut primary = initial_primary.clone();
        let mut epoch = initial_epoch;

        handles.push(tokio::spawn(async move {
            let mut client: Option<Arc<StreamClient>> =
                StreamClient::connect(&primary, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
                    .await
                    .ok()
                    .map(Arc::new);
            let mut seq: u64 = 0;

            while !stop.load(Ordering::Relaxed) {
                let c = match client {
                    Some(ref c) => Arc::clone(c),
                    None => {
                        match StreamClient::connect(
                            &primary,
                            DEFAULT_CONNECT_TIMEOUT,
                            DEFAULT_REQUEST_TIMEOUT,
                        )
                        .await
                        {
                            Ok(nc) => {
                                let arc = Arc::new(nc);
                                client = Some(Arc::clone(&arc));
                                arc
                            }
                            Err(_) => {
                                state.record_error();
                                // Trigger seal / refresh after failed connect.
                                let _guard = seal_lock.lock().await;
                                if let Ok(sm_c) = StreamClient::connect(
                                    &sm_addr,
                                    DEFAULT_CONNECT_TIMEOUT,
                                    DEFAULT_REQUEST_TIMEOUT,
                                )
                                .await
                                {
                                    match sm_c.seal(stream_id, epoch).await {
                                        Ok((new_ep, new_pri)) => {
                                            epoch = new_ep;
                                            primary = new_pri;
                                            state.record_seal(epoch, &primary);
                                        }
                                        Err(e) => {
                                            warn!("sender {sender_id} seal failed: {e}");
                                            if let Ok((cur_ep, cur_pri)) =
                                                resolve_latest_primary(&sm_addr, stream_id).await
                                            {
                                                epoch = cur_ep;
                                                primary = cur_pri;
                                            }
                                        }
                                    }
                                }
                                sleep(Duration::from_millis(100)).await;
                                continue;
                            }
                        }
                    }
                };

                let mut in_flight = FuturesUnordered::new();
                let mut need_recovery: Option<bool> = None; // Some(true)=seal, Some(false)=refresh

                while !stop.load(Ordering::Relaxed) && need_recovery.is_none() {
                    while in_flight.len() < pipeline_depth
                        && !stop.load(Ordering::Relaxed)
                        && need_recovery.is_none()
                    {
                        let my_seq = seq;
                        seq += 1;
                        let payload = build_payload(stream_id.0, sender_id, my_seq, payload_bytes);
                        let cli = Arc::clone(&c);
                        let t0 = Instant::now();
                        in_flight.push(async move {
                            let res = cli.append(stream_id, epoch, payload).await;
                            (my_seq, t0.elapsed(), res)
                        });
                    }

                    let Some((done_seq, lat, res)) = in_flight.next().await else {
                        break;
                    };
                    match res {
                        Ok(app) => {
                            state.record_ack(app.offset.0, sender_id, done_seq, lat);
                        }
                        Err(e) => {
                            state.record_error();
                            need_recovery = Some(!is_refresh_only_error(&e));
                        }
                    }
                }

                // Drain remaining in-flight responses cleanly so no ACK is lost from our oracle!
                while let Some((done_seq, lat, res)) = in_flight.next().await {
                    match res {
                        Ok(app) => {
                            state.record_ack(app.offset.0, sender_id, done_seq, lat);
                        }
                        Err(_) => {
                            state.record_error();
                        }
                    }
                }

                if let Some(should_seal) = need_recovery {
                    client = None;
                    let _guard = seal_lock.lock().await;
                    // Re-check if another sender already bumped the epoch while we waited.
                    if let Ok((cur_ep, cur_pri)) = resolve_latest_primary(&sm_addr, stream_id).await
                        && cur_ep.0 > epoch.0
                    {
                        epoch = cur_ep;
                        primary = cur_pri;
                        state.current_epoch.fetch_max(epoch.0, Ordering::Relaxed);
                        *state.current_primary.lock().unwrap() = primary.clone();
                        continue;
                    }
                    if should_seal {
                        if let Ok(sm_c) = StreamClient::connect(
                            &sm_addr,
                            DEFAULT_CONNECT_TIMEOUT,
                            DEFAULT_REQUEST_TIMEOUT,
                        )
                        .await
                        {
                            match sm_c.seal(stream_id, epoch).await {
                                Ok((new_ep, new_pri)) => {
                                    epoch = new_ep;
                                    primary = new_pri;
                                    state.record_seal(epoch, &primary);
                                }
                                Err(e) => {
                                    warn!("sender {sender_id} seal(epoch={epoch}) failed: {e}");
                                    sleep(Duration::from_millis(150)).await;
                                }
                            }
                        } else {
                            sleep(Duration::from_millis(150)).await;
                        }
                    } else if let Ok((cur_ep, cur_pri)) =
                        resolve_latest_primary(&sm_addr, stream_id).await
                    {
                        epoch = cur_ep;
                        primary = cur_pri;
                        state.current_epoch.fetch_max(epoch.0, Ordering::Relaxed);
                        *state.current_primary.lock().unwrap() = primary.clone();
                    }
                }
            }
        }));
    }

    // 1-second reporter loop
    let start = Instant::now();
    let mut zero_sec_streak = 0u64;
    let mut max_zero_sec_streak = 0u64;
    println!("  sec    ops/s   errors  seals  epoch  p99(ms)  max(ms)  primary");
    for sec in 1..=duration_secs {
        sleep(Duration::from_secs(1)).await;
        let ops = state.interval_appends.swap(0, Ordering::Relaxed);
        let errs = state.interval_errors.swap(0, Ordering::Relaxed);
        let seals = state.interval_seals.swap(0, Ordering::Relaxed);
        let ep = state.current_epoch.load(Ordering::Relaxed);
        let pri = state.current_primary.lock().unwrap().clone();
        let (p99_ms, max_ms) = {
            let mut h = state.histogram.lock().unwrap();
            let p99 = h.value_at_quantile(0.99) as f64 / 1000.0;
            let mx = h.max() as f64 / 1000.0;
            h.reset();
            (p99, mx)
        };
        if ops == 0 {
            zero_sec_streak += 1;
            max_zero_sec_streak = max_zero_sec_streak.max(zero_sec_streak);
        } else {
            zero_sec_streak = 0;
        }
        println!(
            "  {:3}s  {:7}  {:7}  {:5}  {:5}  {:7.2}  {:7.2}  {}",
            sec, ops, errs, seals, ep, p99_ms, max_ms, pri
        );
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles {
        let _ = h.await;
    }
    if let Some(rh) = live_reader_handle {
        let (ok_reads, ok_records, err_reads, corrupt_records) = rh.await.unwrap_or((0, 0, 1, 0));
        println!(
            "LIVE_READ_DONE ok_reads={ok_reads} ok_records={ok_records} err_reads={err_reads} corrupt_records={corrupt_records}"
        );
        if corrupt_records > 0 || ok_reads == 0 {
            eprintln!("FAIL: live reader failed (ok_reads={ok_reads}, corrupt={corrupt_records})");
            std::process::exit(1);
        }
    }

    let elapsed = start.elapsed().as_secs_f64();
    let total_acked = state.total_appends.load(Ordering::Relaxed);
    let total_errors = state.total_errors.load(Ordering::Relaxed);
    let total_seals = state.total_seals.load(Ordering::Relaxed);
    let dup_acked = state.duplicate_acked_offsets.load(Ordering::Relaxed);
    let acked_map = state.acked.lock().unwrap().clone();
    let max_acked = acked_map.keys().copied().max();

    println!(
        "WRITE_DONE elapsed={elapsed:.1}s acked={} unique_acked={} dup_acked={dup_acked} errors={total_errors} seals={total_seals} max_zero_streak={}s max_acked={:?}",
        total_acked,
        acked_map.len(),
        max_zero_sec_streak,
        max_acked,
    );

    if dup_acked > 0 {
        eprintln!("FAIL: duplicate ACKed offsets with differing payloads: {dup_acked}");
        std::process::exit(1);
    }

    if post_settle_secs > 0 {
        sleep(Duration::from_secs(post_settle_secs)).await;
    }

    // 1. Metadata continuity check across all extents
    let sm = StreamClient::connect(&sm_addr, DEFAULT_CONNECT_TIMEOUT, DEFAULT_REQUEST_TIMEOUT)
        .await
        .expect("reconnect SM for verification");
    let mut extents = sm
        .describe_stream(stream_id, 10_000, sm.request_timeout())
        .await
        .expect("describe_stream for verification");
    extents.sort_by_key(|e| e.extent_id);

    let mut metadata_gaps = 0u64;
    let mut sealed_total = 0u64;
    let mut flushed_total = 0u64;
    let mut prev_end: Option<u64> = None;
    for ext in &extents {
        if ext.state == ExtentState::Immutable || ext.state == ExtentState::Flushed {
            sealed_total += 1;
            if ext.state == ExtentState::Flushed && ext.s3_key.is_some() {
                flushed_total += 1;
            }
        }
        if let Some(pe) = prev_end
            && ext.start_offset != pe
        {
            eprintln!(
                "GAP: extent {} start_offset={} != prev end_offset={}",
                ext.extent_id, ext.start_offset, pe
            );
            metadata_gaps += 1;
        }
        // Only advance prev_end on non-empty or closed extents.
        if ext.state != ExtentState::Mutable {
            prev_end = Some(ext.end_offset);
        }
    }
    println!(
        "METADATA_CHECK extents={} sealed_or_flushed={} flushed_with_s3_key={} gaps={}",
        extents.len(),
        sealed_total,
        flushed_total,
        metadata_gaps,
    );

    if metadata_gaps > 0 {
        eprintln!("FAIL: detected {metadata_gaps} extent metadata offset gap(s)");
        std::process::exit(1);
    }

    // 2. Full byte-for-byte read-back verification across 0 ..= max_acked
    if verify_read && let Some(max_off) = max_acked {
        let cluster = ClusterClient::connect(&sm_addr)
            .await
            .expect("ClusterClient::connect for verification");
        let mut cursor = 0u64;
        let target_end = max_off + 1;
        let mut verified_acked = 0u64;
        let mut verified_unacked = 0u64;
        let mut missing_acked = 0u64;
        let mut corrupted = 0u64;
        let mut consecutive_empty = 0u32;

        while cursor < target_end {
            let batch_want = ((target_end - cursor).min(512)) as u16;
            let mut msgs = None;
            for attempt in 0..5u32 {
                match cluster.read(stream_id, Offset(cursor), batch_want).await {
                    Ok(m) => {
                        msgs = Some(m);
                        break;
                    }
                    Err(e) => {
                        warn!("read verification at offset {cursor} attempt {attempt} failed: {e}");
                        sleep(Duration::from_millis(500)).await;
                    }
                }
            }
            let Some(batch) = msgs else {
                eprintln!("FAIL: unreadable offset {cursor} after 5 attempts");
                std::process::exit(1);
            };
            if batch.is_empty() {
                consecutive_empty += 1;
                if consecutive_empty >= 5 {
                    for off in cursor..target_end {
                        if acked_map.contains_key(&off) {
                            missing_acked += 1;
                        }
                    }
                    eprintln!(
                        "FAIL: read hit EOF at offset {cursor} before target_end={target_end} (missing_acked={missing_acked})"
                    );
                    break;
                }
                sleep(Duration::from_millis(300)).await;
                continue;
            }
            consecutive_empty = 0;

            for msg in batch {
                let off = cursor;
                cursor += 1;
                match verify_payload(stream_id.0, &msg.payload) {
                    Ok((sid, seq)) => {
                        let actual_packed = pack_id(sid, seq);
                        if let Some(&expected_packed) = acked_map.get(&off) {
                            if actual_packed != expected_packed {
                                eprintln!(
                                    "FAIL: offset {off} payload mismatch (expected packed={expected_packed:#x}, got={actual_packed:#x})"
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
                        eprintln!("FAIL: offset {off} corrupt payload: {err}");
                        corrupted += 1;
                    }
                }
            }
        }

        // Check if any ACKed offset wasn't seen.
        if verified_acked != acked_map.len() as u64 {
            missing_acked = acked_map.len() as u64 - verified_acked;
        }

        println!(
            "READ_VERIFY scanned={cursor} verified_acked={verified_acked}/{} verified_unacked={verified_unacked} missing_acked={missing_acked} corrupted={corrupted}",
            acked_map.len()
        );
        info!("read verification complete");

        if missing_acked > 0 || corrupted > 0 {
            eprintln!(
                "CHAOS_VERIFY_RESULT: FAIL (missing_acked={missing_acked}, corrupted={corrupted})"
            );
            std::process::exit(1);
        }
    }

    println!("CHAOS_VERIFY_RESULT: PASS");
}
