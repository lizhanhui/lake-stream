//! High-Density Multi-Stream Capacity Benchmark (`stream_density_bench`)
//!
//! Creates `DENSITY_STREAMS` S3 streams with configurable `ExtentPolicy`
//! (`min_capacity`, `max_capacity`, `cache`, `scale_factor`) and drives all of
//! them concurrently over a bounded pool of multiplexed `StreamClient` TCP
//! connections per Primary ExtentNode (`DENSITY_CONNS_PER_NODE`).
//!
//! Designed to empirically validate sustainable stream counts, memory
//! footprints (`allocated_arena_bytes` vs physical RSS), VMA counts, CPU usage,
//! and S3 flush behavior on constrained (e.g. `3 x 4C16G`) clusters.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use client::StreamClient;
use common::types::{Epoch, ExtentPolicy, StorageClass, StreamId};
use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use hdrhistogram::Histogram;
use tokio::sync::Mutex;
use tokio::time::sleep;

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

fn env_str(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

#[derive(Clone, Copy)]
struct StreamTarget {
    stream_id: StreamId,
    epoch: Epoch,
}

#[tokio::main]
async fn main() {
    lake_stream::telemetry::init_logging("warn");

    let sm_addr = env_str("STREAM_MANAGER_ADDR", "9.134.132.135:9800");
    let prefix = env_str("DENSITY_PREFIX", "density");
    let n_streams = env_u64("DENSITY_STREAMS", 120) as usize;
    let rf = env_u64("DENSITY_RF", 3) as u8;
    let min_mb = env_u64("DENSITY_MIN_EXTENT_MB", 4) as u32;
    let max_mb = env_u64("DENSITY_MAX_EXTENT_MB", 32) as u32;
    let cache = env_u64("DENSITY_CACHE_EXTENTS", 2) as u16;
    let scale = env_u64("DENSITY_SCALE_FACTOR", 2) as u8;
    let payload_bytes = env_u64("DENSITY_PAYLOAD_BYTES", 1024) as usize;
    let conns_per_node = env_u64("DENSITY_CONNS_PER_NODE", 8) as usize;
    let in_flight_per_conn = env_u64("DENSITY_IN_FLIGHT_PER_CONN", 32) as usize;
    let duration_secs = env_u64("DENSITY_DURATION_SECS", 25);
    // Optional per-connection sleep (microseconds) between batches for "warm" trickle workloads.
    let pace_us = env_u64("DENSITY_PACE_US", 0);
    let enable_extent_pool = env_u64("DENSITY_EXTENT_POOL", 0) != 0;

    let policy = ExtentPolicy {
        cache,
        min_capacity: min_mb * 1024 * 1024,
        max_capacity: max_mb * 1024 * 1024,
        scale_factor: scale,
        enable_extent_pool,
    };

    println!(
        "DENSITY_CONFIG streams={n_streams} rf={rf} policy=min:{min_mb}MiB/max:{max_mb}MiB/cache:{cache}/scale:{scale}x/pool:{enable_extent_pool} payload={payload_bytes}B conns/node={conns_per_node} inflight/conn={in_flight_per_conn} pace_us={pace_us} duration={duration_secs}s"
    );

    // 1. Create streams concurrently (8 SM connections) so creating 3,000+ streams is fast.
    let t_create = Instant::now();
    let create_workers = 8usize;
    let next_idx = Arc::new(AtomicU64::new(0));
    let created_ok = Arc::new(AtomicU64::new(0));
    let created_err = Arc::new(AtomicU64::new(0));
    let first_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let by_primary: Arc<Mutex<BTreeMap<String, Vec<StreamTarget>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));

    let mut create_handles = Vec::with_capacity(create_workers);
    for _ in 0..create_workers {
        let sm_addr = sm_addr.clone();
        let prefix = prefix.clone();
        let next_idx = Arc::clone(&next_idx);
        let created_ok = Arc::clone(&created_ok);
        let created_err = Arc::clone(&created_err);
        let first_err = Arc::clone(&first_err);
        let by_primary = Arc::clone(&by_primary);

        create_handles.push(tokio::spawn(async move {
            let sm = StreamClient::connect(&sm_addr)
                .await
                .expect("connect to SM for creation");
            loop {
                let idx = next_idx.fetch_add(1, Ordering::Relaxed) as usize;
                if idx >= n_streams {
                    break;
                }
                let name = format!("{prefix}-{idx}");
                match sm.create_stream(&name, rf, StorageClass::S3, policy).await {
                    Ok((sid, _eid, epoch, primary)) => {
                        created_ok.fetch_add(1, Ordering::Relaxed);
                        by_primary
                            .lock()
                            .await
                            .entry(primary)
                            .or_default()
                            .push(StreamTarget {
                                stream_id: sid,
                                epoch,
                            });
                    }
                    Err(e) => {
                        created_err.fetch_add(1, Ordering::Relaxed);
                        let mut fe = first_err.lock().await;
                        if fe.is_none() {
                            *fe = Some(e.to_string());
                        }
                    }
                }
            }
        }));
    }
    for h in create_handles {
        let _ = h.await;
    }

    let ok_cnt = created_ok.load(Ordering::Relaxed);
    let err_cnt = created_err.load(Ordering::Relaxed);
    let primary_map = by_primary.lock().await.clone();
    let dist: BTreeMap<String, usize> = primary_map
        .iter()
        .map(|(k, v)| (k.clone(), v.len()))
        .collect();
    println!(
        "CREATE_DONE elapsed={:.2}s created={ok_cnt}/{n_streams} failed={err_cnt} dist={dist:?} first_err={:?}",
        t_create.elapsed().as_secs_f64(),
        first_err.lock().await.as_deref(),
    );

    if ok_cnt == 0 {
        eprintln!("No streams created; exiting");
        std::process::exit(1);
    }

    // 2. Drive all created streams concurrently over multiplexed connections per Primary EN.
    let stop = Arc::new(AtomicBool::new(false));
    let interval_ops = Arc::new(AtomicU64::new(0));
    let interval_errs = Arc::new(AtomicU64::new(0));
    let interval_bp = Arc::new(AtomicU64::new(0));
    let total_ops = Arc::new(AtomicU64::new(0));
    let total_errs = Arc::new(AtomicU64::new(0));
    let total_bp = Arc::new(AtomicU64::new(0));
    let hist = Arc::new(std::sync::Mutex::new(
        Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap(),
    ));
    let payload = Bytes::from(vec![0x5Au8; payload_bytes]);

    let mut worker_handles = Vec::new();
    for (primary_addr, streams) in primary_map {
        let streams = Arc::new(streams);
        let n_conns = conns_per_node.min(streams.len()).max(1);
        for conn_idx in 0..n_conns {
            let primary_addr = primary_addr.clone();
            let streams = Arc::clone(&streams);
            let stop = Arc::clone(&stop);
            let interval_ops = Arc::clone(&interval_ops);
            let interval_errs = Arc::clone(&interval_errs);
            let interval_bp = Arc::clone(&interval_bp);
            let total_ops = Arc::clone(&total_ops);
            let total_errs = Arc::clone(&total_errs);
            let total_bp = Arc::clone(&total_bp);
            let hist = Arc::clone(&hist);
            let payload = payload.clone();

            worker_handles.push(tokio::spawn(async move {
                let mut client = match StreamClient::connect(&primary_addr).await {
                    Ok(c) => Arc::new(c),
                    Err(_) => return,
                };
                // Partition streams across connections on this Primary so every stream is driven evenly.
                let my_streams: Vec<StreamTarget> = streams
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| i % n_conns == conn_idx)
                    .map(|(_, s)| StreamTarget {
                        stream_id: s.stream_id,
                        epoch: s.epoch,
                    })
                    .collect();
                if my_streams.is_empty() {
                    return;
                }

                let mut rr = 0usize;
                let mut in_flight = FuturesUnordered::new();

                while !stop.load(Ordering::Relaxed) {
                    while in_flight.len() < in_flight_per_conn && !stop.load(Ordering::Relaxed) {
                        let target = &my_streams[rr % my_streams.len()];
                        rr = rr.wrapping_add(1);
                        let sid = target.stream_id;
                        let ep = target.epoch;
                        let cli = Arc::clone(&client);
                        let p = payload.clone();
                        let t0 = Instant::now();
                        in_flight.push(async move {
                            let res = cli.append(sid, ep, p).await;
                            (t0.elapsed(), res)
                        });
                        if pace_us > 0 {
                            sleep(Duration::from_micros(pace_us)).await;
                        }
                    }

                    let Some((lat, res)) = in_flight.next().await else {
                        break;
                    };
                    match res {
                        Ok(_) => {
                            interval_ops.fetch_add(1, Ordering::Relaxed);
                            total_ops.fetch_add(1, Ordering::Relaxed);
                            let us = (lat.as_micros() as u64).max(1);
                            let _ = hist.lock().unwrap().record(us);
                        }
                        Err(e) => {
                            let is_bp =
                                matches!(e, common::errors::StorageError::ExtentSealed { .. });
                            if is_bp {
                                interval_bp.fetch_add(1, Ordering::Relaxed);
                                total_bp.fetch_add(1, Ordering::Relaxed);
                            } else {
                                interval_errs.fetch_add(1, Ordering::Relaxed);
                                total_errs.fetch_add(1, Ordering::Relaxed);
                                if matches!(
                                    e,
                                    common::errors::StorageError::Network { .. }
                                        | common::errors::StorageError::Io { .. }
                                ) && let Ok(nc) = StreamClient::connect(&primary_addr).await
                                {
                                    client = Arc::new(nc);
                                }
                            }
                        }
                    }
                }
                while let Some((lat, res)) = in_flight.next().await {
                    if res.is_ok() {
                        interval_ops.fetch_add(1, Ordering::Relaxed);
                        total_ops.fetch_add(1, Ordering::Relaxed);
                        let us = (lat.as_micros() as u64).max(1);
                        let _ = hist.lock().unwrap().record(us);
                    }
                }
            }));
        }
    }

    println!("  sec     ops/s      MB/s   errors  bp_sealed    avg(ms)   p99(ms)  p99.9(ms)");
    let report_step = 5u64;
    let mut elapsed = 0u64;
    while elapsed < duration_secs {
        let step = report_step.min(duration_secs - elapsed);
        sleep(Duration::from_secs(step)).await;
        elapsed += step;
        let ops = interval_ops.swap(0, Ordering::Relaxed);
        let errs = interval_errs.swap(0, Ordering::Relaxed);
        let bp = interval_bp.swap(0, Ordering::Relaxed);
        let ops_s = ops as f64 / step as f64;
        let mb_s = (ops_s * payload_bytes as f64) / (1024.0 * 1024.0);
        let (avg_ms, p99_ms, p999_ms) = {
            let mut h = hist.lock().unwrap();
            let avg = h.mean() / 1000.0;
            let p99 = h.value_at_quantile(0.99) as f64 / 1000.0;
            let p999 = h.value_at_quantile(0.999) as f64 / 1000.0;
            h.reset();
            (avg, p99, p999)
        };
        println!(
            "  {:3}s  {:8.0}  {:8.2}  {:7}  {:9}  {:8.2}  {:8.2}  {:9.2}",
            elapsed, ops_s, mb_s, errs, bp, avg_ms, p99_ms, p999_ms
        );
    }

    stop.store(true, Ordering::Relaxed);
    for h in worker_handles {
        let _ = h.await;
    }

    let t_ops = total_ops.load(Ordering::Relaxed);
    let t_errs = total_errs.load(Ordering::Relaxed);
    let t_bp = total_bp.load(Ordering::Relaxed);
    let avg_ops = t_ops as f64 / duration_secs as f64;
    let avg_mb = (avg_ops * payload_bytes as f64) / (1024.0 * 1024.0);
    println!(
        "DENSITY_SUMMARY streams_created={ok_cnt}/{n_streams} avg_ops={avg_ops:.0} avg_mb={avg_mb:.2} total_appends={t_ops} errors={t_errs} bp_sealed={t_bp}"
    );
}
